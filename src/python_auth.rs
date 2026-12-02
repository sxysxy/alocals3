use super::http_error;
use chrono::{DateTime, TimeDelta, Utc};
use hmac::{Hmac, Mac};
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE, HOST};
use reqwest::{Method, Url};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Read;
use std::sync::{Arc, Mutex};

const AWS_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
const MAX_STS_RESPONSE_BYTES: usize = 16 * 1024;
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

pub(super) struct ServiceAuth {
    endpoint: Url,
    issuer: Credentials,
    region: String,
    role: String,
}

struct Credentials {
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

struct Session {
    credentials: Credentials,
    expiration: DateTime<Utc>,
}

impl Session {
    fn needs_refresh(&self) -> bool {
        self.expiration.signed_duration_since(Utc::now()) <= TimeDelta::seconds(60)
    }
}

impl ServiceAuth {
    pub(super) fn from_env(base_url: &str) -> PyResult<Option<Self>> {
        const VARIABLES: [&str; 4] = [
            "ALOCALS3_STS_ACCESS_KEY_ID",
            "ALOCALS3_STS_SECRET_ACCESS_KEY",
            "ALOCALS3_STS_ROLE_ARN",
            "ALOCALS3_STS_REGION",
        ];
        let values = VARIABLES.map(std::env::var_os);
        if values.iter().all(Option::is_none) {
            return Ok(None);
        }
        let [Some(access_key), Some(secret_key), Some(role), Some(region)] = values.map(|value| {
            value
                .and_then(|value| value.into_string().ok())
                .filter(|value| !value.trim().is_empty())
        }) else {
            return Err(PyValueError::new_err(
                "STS requires ALOCALS3_STS_ACCESS_KEY_ID, ALOCALS3_STS_SECRET_ACCESS_KEY, ALOCALS3_STS_ROLE_ARN and ALOCALS3_STS_REGION",
            ));
        };
        let endpoint = Url::parse(base_url)
            .map_err(|_| PyValueError::new_err("invalid alocals3 STS endpoint"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || endpoint.path() != "/"
        {
            return Err(PyValueError::new_err(
                "alocals3 STS endpoint must be an HTTP(S) origin",
            ));
        }
        Ok(Some(Self {
            endpoint,
            issuer: Credentials {
                access_key,
                secret_key,
                session_token: None,
            },
            region,
            role,
        }))
    }

    fn issue_request(&self) -> PyResult<(Url, HeaderMap, String)> {
        let body = format!(
            "Action=AssumeRole&Version=2011-06-15&RoleArn={}&RoleSessionName=alocals3-sdk",
            utf8_percent_encode(&self.role, AWS_ENCODE)
        );
        let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
        let mut url = self.endpoint.clone();
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        sign(
            &Method::POST,
            &mut url,
            &mut headers,
            &self.region,
            "sts",
            &self.issuer,
            &digest,
        )?;
        Ok((url, headers, body))
    }

    fn check_endpoint(&self, url: &Url) -> PyResult<()> {
        if url.origin() != self.endpoint.origin()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(PyValueError::new_err(
                "invalid alocals3 STS request endpoint",
            ));
        }
        Ok(())
    }

    fn sign_data_request(
        &self,
        method: &Method,
        url: &mut Url,
        headers: &mut HeaderMap,
        session: &Session,
    ) -> PyResult<()> {
        sign(
            method,
            url,
            headers,
            &self.region,
            "s3",
            &session.credentials,
            UNSIGNED_PAYLOAD,
        )
    }
}

pub(super) fn legacy_headers(
    service_token: Option<&str>,
    sts_enabled: bool,
) -> PyResult<HeaderMap> {
    let mut headers = HeaderMap::new();
    if !sts_enabled {
        let token = service_token
            .filter(|value| !value.trim().is_empty())
            .map(str::to_owned)
            .or_else(|| std::env::var("ALOCALS3_SERVICE_TOKEN").ok());
        if let Some(token) = token
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| PyValueError::new_err("invalid alocals3 service token"))?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
    }
    Ok(headers)
}

#[derive(Clone)]
pub(super) struct BlockingAuth(Option<Arc<BlockingSession>>);

struct BlockingSession {
    settings: ServiceAuth,
    client: reqwest::blocking::Client,
    session: Mutex<Option<Session>>,
}

impl BlockingAuth {
    pub(super) fn new(settings: Option<ServiceAuth>, client: reqwest::blocking::Client) -> Self {
        Self(settings.map(|settings| {
            Arc::new(BlockingSession {
                settings,
                client,
                session: Mutex::new(None),
            })
        }))
    }

    pub(super) fn prepare(
        &self,
        builder: reqwest::blocking::RequestBuilder,
    ) -> PyResult<(reqwest::blocking::Client, reqwest::blocking::Request)> {
        let (client, request) = builder.build_split();
        let mut request = request.map_err(http_error)?;
        if let Some(auth) = &self.0 {
            auth.settings.check_endpoint(request.url())?;
            if !is_health(request.url()) {
                let mut cached = auth.session.lock().map_err(|_| {
                    PyRuntimeError::new_err("failed to access alocals3 STS session")
                })?;
                if cached.as_ref().is_none_or(Session::needs_refresh) {
                    let (url, headers, body) = auth.settings.issue_request()?;
                    let response = auth
                        .client
                        .post(url)
                        .headers(headers)
                        .body(body)
                        .send()
                        .map_err(http_error)?;
                    check_issue_status(response.status())?;
                    let mut bytes = Vec::new();
                    response
                        .take(MAX_STS_RESPONSE_BYTES as u64 + 1)
                        .read_to_end(&mut bytes)
                        .map_err(super::io_error)?;
                    *cached = Some(parse_session(&bytes)?);
                }
                let session = cached.as_ref().ok_or_else(invalid_issue_response)?;
                let method = request.method().clone();
                let mut url = request.url().clone();
                auth.settings.sign_data_request(
                    &method,
                    &mut url,
                    request.headers_mut(),
                    session,
                )?;
                *request.url_mut() = url;
            }
        }
        Ok((client, request))
    }

    pub(super) fn send(
        &self,
        builder: reqwest::blocking::RequestBuilder,
    ) -> PyResult<reqwest::blocking::Response> {
        let (client, request) = self.prepare(builder)?;
        client.execute(request).map_err(http_error)
    }
}

#[derive(Clone)]
pub(super) struct AsyncAuth(Option<Arc<AsyncSession>>);

struct AsyncSession {
    settings: ServiceAuth,
    client: reqwest::Client,
    session: tokio::sync::Mutex<Option<Session>>,
}

impl AsyncAuth {
    pub(super) fn new(settings: Option<ServiceAuth>, client: reqwest::Client) -> Self {
        Self(settings.map(|settings| {
            Arc::new(AsyncSession {
                settings,
                client,
                session: tokio::sync::Mutex::new(None),
            })
        }))
    }

    pub(super) async fn prepare(
        &self,
        builder: reqwest::RequestBuilder,
    ) -> PyResult<(reqwest::Client, reqwest::Request)> {
        let (client, request) = builder.build_split();
        let mut request = request.map_err(http_error)?;
        if let Some(auth) = &self.0 {
            auth.settings.check_endpoint(request.url())?;
            if !is_health(request.url()) {
                let mut cached = auth.session.lock().await;
                if cached.as_ref().is_none_or(Session::needs_refresh) {
                    let (url, headers, body) = auth.settings.issue_request()?;
                    let mut response = auth
                        .client
                        .post(url)
                        .headers(headers)
                        .body(body)
                        .send()
                        .await
                        .map_err(http_error)?;
                    check_issue_status(response.status())?;
                    let mut bytes = Vec::new();
                    while let Some(chunk) = response.chunk().await.map_err(http_error)? {
                        if chunk.len() > MAX_STS_RESPONSE_BYTES.saturating_sub(bytes.len()) {
                            return Err(invalid_issue_response());
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    *cached = Some(parse_session(&bytes)?);
                }
                let session = cached.as_ref().ok_or_else(invalid_issue_response)?;
                let method = request.method().clone();
                let mut url = request.url().clone();
                auth.settings.sign_data_request(
                    &method,
                    &mut url,
                    request.headers_mut(),
                    session,
                )?;
                *request.url_mut() = url;
            }
        }
        Ok((client, request))
    }

    pub(super) async fn send(
        &self,
        builder: reqwest::RequestBuilder,
    ) -> PyResult<reqwest::Response> {
        let (client, request) = self.prepare(builder).await?;
        client.execute(request).await.map_err(http_error)
    }
}

fn is_health(url: &Url) -> bool {
    matches!(url.path(), "/healthz" | "/readyz")
}

fn check_issue_status(status: reqwest::StatusCode) -> PyResult<()> {
    if status.is_success() {
        Ok(())
    } else {
        Err(PyRuntimeError::new_err(format!(
            "alocals3 STS AssumeRole returned HTTP {}",
            status.as_u16()
        )))
    }
}

fn invalid_issue_response() -> PyErr {
    PyRuntimeError::new_err("invalid alocals3 STS AssumeRole response")
}

fn parse_session(bytes: &[u8]) -> PyResult<Session> {
    if bytes.len() > MAX_STS_RESPONSE_BYTES {
        return Err(invalid_issue_response());
    }
    let xml = std::str::from_utf8(bytes).map_err(|_| invalid_issue_response())?;
    let options = roxmltree::ParsingOptions {
        nodes_limit: 128,
        ..roxmltree::ParsingOptions::default()
    };
    let doc = roxmltree::Document::parse_with_options(xml, options)
        .map_err(|_| invalid_issue_response())?;
    let root = doc.root_element();
    if !root.has_tag_name((
        "https://sts.amazonaws.com/doc/2011-06-15/",
        "AssumeRoleResponse",
    )) {
        return Err(invalid_issue_response());
    }
    let result = root
        .children()
        .find(|node| node.has_tag_name("AssumeRoleResult"))
        .ok_or_else(invalid_issue_response)?;
    let credentials = result
        .children()
        .find(|node| node.has_tag_name("Credentials"))
        .ok_or_else(invalid_issue_response)?;
    let field = |name| {
        let node = credentials
            .children()
            .find(|node| node.has_tag_name(name))
            .ok_or_else(invalid_issue_response)?;
        node.text()
            .filter(|value| !value.is_empty())
            .ok_or_else(invalid_issue_response)
    };
    let expiration = DateTime::parse_from_rfc3339(field("Expiration")?)
        .map_err(|_| invalid_issue_response())?
        .with_timezone(&Utc);
    if expiration <= Utc::now() {
        return Err(invalid_issue_response());
    }
    Ok(Session {
        credentials: Credentials {
            access_key: field("AccessKeyId")?.to_owned(),
            secret_key: field("SecretAccessKey")?.to_owned(),
            session_token: Some(field("SessionToken")?.to_owned()),
        },
        expiration,
    })
}

fn sign(
    method: &Method,
    url: &mut Url,
    headers: &mut HeaderMap,
    region: &str,
    service: &str,
    credentials: &Credentials,
    payload: &str,
) -> PyResult<()> {
    let bad_request = || PyValueError::new_err("invalid alocals3 SigV4 request");
    let host = url.host_str().ok_or_else(bad_request)?;
    let host = url
        .port()
        .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
    let timestamp = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let day = timestamp.get(..8).ok_or_else(bad_request)?;
    headers.insert(
        HOST,
        HeaderValue::from_str(&host).map_err(|_| bad_request())?,
    );
    for (name, value) in [
        ("x-amz-date", timestamp.as_str()),
        ("x-amz-content-sha256", payload),
    ] {
        headers.insert(
            name,
            HeaderValue::from_str(value).map_err(|_| bad_request())?,
        );
    }
    if let Some(token) = &credentials.session_token {
        let mut value = HeaderValue::from_str(token).map_err(|_| invalid_issue_response())?;
        value.set_sensitive(true);
        headers.insert("x-amz-security-token", value);
    }

    // Reqwest serializes Query form spaces as '+'. Sign and transmit the AWS
    // spelling '%20' so authentication and the server's legacy handler agree.
    let mut query = url
        .query_pairs()
        .map(|(key, value)| {
            (
                utf8_percent_encode(&key, AWS_ENCODE).to_string(),
                utf8_percent_encode(&value, AWS_ENCODE).to_string(),
            )
        })
        .collect::<Vec<_>>();
    query.sort_unstable();
    let query = query
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    url.set_query((!query.is_empty()).then_some(&query));

    let mut canonical = BTreeMap::new();
    for name in headers.keys() {
        let name = name.as_str();
        if name.starts_with("x-amz-")
            || matches!(
                name,
                "host"
                    | "content-type"
                    | "content-md5"
                    | "content-length"
                    | "range"
                    | "if-match"
                    | "if-none-match"
                    | "if-modified-since"
                    | "if-unmodified-since"
            )
        {
            let mut values = headers.get_all(name).iter();
            let value = values
                .next()
                .ok_or_else(bad_request)?
                .to_str()
                .map_err(|_| bad_request())?;
            if values.next().is_some() {
                return Err(bad_request());
            }
            canonical.insert(
                name,
                value.split_ascii_whitespace().collect::<Vec<_>>().join(" "),
            );
        }
    }
    let signed_headers = canonical.keys().copied().collect::<Vec<_>>().join(";");
    let canonical_headers = canonical
        .into_iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect::<String>();
    let request = format!(
        "{method}\n{}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload}",
        url.path()
    );
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let message = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{:x}",
        Sha256::digest(request)
    );
    let key = hmac(format!("AWS4{}", credentials.secret_key).as_bytes(), day)?;
    let key = hmac(&key, region)?;
    let key = hmac(&key, service)?;
    let key = hmac(&key, "aws4_request")?;
    let signature = hmac(&key, &message)?;
    let signature = signature
        .iter()
        .map(|value| format!("{value:02x}"))
        .collect::<String>();
    let mut authorization = HeaderValue::from_str(&format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key,
    )).map_err(|_| bad_request())?;
    authorization.set_sensitive(true);
    headers.insert(AUTHORIZATION, authorization);
    Ok(())
}

fn hmac(key: &[u8], message: &str) -> PyResult<[u8; 32]> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key)
        .map_err(|_| PyRuntimeError::new_err("failed to sign alocals3 request"))?;
    mac.update(message.as_bytes());
    Ok(mac.finalize().into_bytes().into())
}
