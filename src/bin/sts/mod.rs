mod policy;
mod s3;
mod sigv4;

use super::{escape_xml, AppState};
use anyhow::Context;
use axum::body::{to_bytes, Body};
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use hmac::{Hmac, Mac};
use policy::{Action, Policy};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use sigv4::{Service, SigError, SignedRequest};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Duration;
use uuid::Uuid;

const MIN_DURATION: i64 = 900;
const DEFAULT_DURATION: i64 = 3600;
const MAX_DURATION: i64 = 43200;
const MAX_POLICY_BYTES: usize = 2048;
const MAX_STS_FORM_BYTES: usize = 16 * 1024;
const MAX_SESSION_TOKEN_BYTES: usize = 4096;
const STS_NAMESPACE: &str = "https://sts.amazonaws.com/doc/2011-06-15/";

type HmacSha256 = Hmac<Sha256>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    region: String,
    session_signing_key: String,
    service_accounts: Vec<ServiceAccount>,
    roles: Vec<RoleConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceAccount {
    access_key_id: String,
    secret_access_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleConfig {
    arn: String,
    trusted_access_key_ids: Vec<String>,
    max_session_duration: Option<i64>,
    #[serde(default)]
    internal_service_access: bool,
    policy: Box<RawValue>,
}

pub(super) struct Config {
    region: String,
    signing_key: [u8; 32],
    service_accounts: HashMap<String, String>,
    roles: HashMap<String, Role>,
}

struct Role {
    trusted_access_key_ids: HashSet<String>,
    max_session_duration: i64,
    policy: Policy,
    policy_revision: String,
    internal_service_access: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionClaims {
    access_key_id: String,
    issuer: String,
    role_arn: String,
    policy_revision: String,
    expiration: i64,
    policy: Option<Box<RawValue>>,
}

struct Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
    expiration: DateTime<Utc>,
}

struct Session<'a> {
    role: &'a Role,
    policy: Option<Policy>,
}

impl Session<'_> {
    fn allows(&self, action: Action, bucket: &str, target: &str) -> bool {
        self.role.policy.allows(action, bucket, target)
            && self
                .policy
                .as_ref()
                .is_none_or(|policy| policy.allows(action, bucket, target))
    }
}

impl Config {
    pub(super) fn load(path: &Path) -> anyhow::Result<Self> {
        let input = std::fs::read(path)
            .with_context(|| format!("Cannot read STS configuration at {}", path.display()))?;
        // Serde errors may include a configured value. Keep secrets out of startup output.
        let file = serde_json::from_slice::<ConfigFile>(&input).map_err(|error| {
            anyhow::anyhow!(
                "Invalid STS configuration JSON at line {}, column {}",
                error.line(),
                error.column()
            )
        })?;
        Self::from_file(file)
    }

    fn from_file(file: ConfigFile) -> anyhow::Result<Self> {
        let region = file.region;
        anyhow::ensure!(
            !region.is_empty()
                && region.len() <= 64
                && region
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'),
            "Invalid STS region"
        );
        let signing_key = URL_SAFE_NO_PAD
            .decode(file.session_signing_key)
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .context(
                "STS session_signing_key must encode 32 random bytes as base64url without padding",
            )?;
        let mut service_accounts = HashMap::new();
        for account in file.service_accounts {
            anyhow::ensure!(
                (16..=128).contains(&account.access_key_id.len())
                    && !account.access_key_id.starts_with("ASIA")
                    && account
                        .access_key_id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric())
                    && (32..=128).contains(&account.secret_access_key.len())
                    && account
                        .secret_access_key
                        .bytes()
                        .all(|byte| byte.is_ascii_graphic()),
                "Invalid STS service account credential"
            );
            anyhow::ensure!(
                service_accounts
                    .insert(account.access_key_id, account.secret_access_key)
                    .is_none(),
                "Duplicate STS service account"
            );
        }
        let mut roles = HashMap::new();
        for configured in file.roles {
            anyhow::ensure!(
                role_parts(&configured.arn).is_some(),
                "Invalid STS role ARN"
            );
            let max_session_duration = configured.max_session_duration.unwrap_or(DEFAULT_DURATION);
            anyhow::ensure!(
                (MIN_DURATION..=MAX_DURATION).contains(&max_session_duration),
                "STS role duration limit must be between {MIN_DURATION} and {MAX_DURATION} seconds"
            );
            let mut trusted_access_key_ids = HashSet::new();
            for key in configured.trusted_access_key_ids {
                anyhow::ensure!(
                    service_accounts.contains_key(&key) && trusted_access_key_ids.insert(key),
                    "STS role refers to an unknown or duplicate trusted service account"
                );
            }
            anyhow::ensure!(
                !trusted_access_key_ids.is_empty(),
                "STS role has no trusted account"
            );
            let raw_policy = configured.policy.get();
            let policy = Policy::parse(raw_policy)
                .map_err(|reason| anyhow::anyhow!("Invalid STS role policy: {reason}"))?;
            let mut revision = Sha256::new();
            revision.update(raw_policy.as_bytes());
            if configured.internal_service_access {
                revision.update(b"\0internal-service-access");
            }
            let role = Role {
                trusted_access_key_ids,
                max_session_duration,
                policy,
                policy_revision: URL_SAFE_NO_PAD.encode(revision.finalize()),
                internal_service_access: configured.internal_service_access,
            };
            anyhow::ensure!(
                roles.insert(configured.arn, role).is_none(),
                "Duplicate STS role"
            );
        }
        anyhow::ensure!(!roles.is_empty(), "STS configuration must define a role");
        Ok(Self {
            region,
            signing_key,
            service_accounts,
            roles,
        })
    }

    fn issue(
        &self,
        issuer: &str,
        arn: &str,
        duration: Option<i64>,
        policy: Option<String>,
        now: DateTime<Utc>,
    ) -> Result<Credentials, AwsError> {
        let role = self
            .roles
            .get(arn)
            .filter(|role| role.trusted_access_key_ids.contains(issuer))
            .ok_or_else(AwsError::denied)?;
        if role.internal_service_access && policy.is_some() {
            return Err(AwsError::invalid(
                "Internal service roles cannot be combined with a session policy",
            ));
        }
        let duration = duration.unwrap_or(DEFAULT_DURATION.min(role.max_session_duration));
        if !(MIN_DURATION..=role.max_session_duration).contains(&duration) {
            return Err(AwsError::invalid(
                "DurationSeconds is outside the configured role range",
            ));
        }
        let policy = policy.map(parse_session_policy).transpose()?;

        let expiration = now + TimeDelta::seconds(duration);
        let claims = SessionClaims {
            access_key_id: format!(
                "ASIA{}",
                Uuid::new_v4().simple().to_string().to_ascii_uppercase()
            ),
            issuer: issuer.to_owned(),
            role_arn: arn.to_owned(),
            policy_revision: role.policy_revision.clone(),
            expiration: expiration.timestamp(),
            policy,
        };
        let json = serde_json::to_vec(&claims).map_err(|_| AwsError::internal())?;
        let payload = URL_SAFE_NO_PAD.encode(json);
        let mac = self.session_mac(&claims.issuer, b"alocals3/sts/token/v1\0", &payload)?;
        let session_token = format!(
            "{payload}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );
        if session_token.len() > MAX_SESSION_TOKEN_BYTES {
            return Err(AwsError::new(
                StatusCode::BAD_REQUEST,
                "PackedPolicyTooLarge",
                "Policy exceeds the session token size limit",
            ));
        }
        let secret_access_key = self.session_secret(&claims.issuer, &payload)?;
        Ok(Credentials {
            access_key_id: claims.access_key_id,
            secret_access_key,
            session_token,
            expiration,
        })
    }

    fn authenticate_s3(
        &self,
        signed: &SignedRequest,
        now: DateTime<Utc>,
    ) -> Result<(Session<'_>, Option<[u8; 32]>), AwsError> {
        let token = signed
            .token
            .as_deref()
            .ok_or_else(AwsError::invalid_token)?;
        let (payload, claims, role) = self.verify_token(&signed.access_key, token, now)?;
        let secret = self.session_secret(&claims.issuer, payload)?;
        let expected_digest = signed.verify(&secret, None)?;
        let policy = claims
            .policy
            .as_deref()
            .map(|value| Policy::parse(value.get()))
            .transpose()
            .map_err(|_| AwsError::invalid_token())?;
        Ok((Session { role, policy }, expected_digest))
    }

    pub(super) fn enables_internal_service(&self) -> bool {
        self.roles.values().any(|role| role.internal_service_access)
    }

    pub(super) fn authorize_internal_service(&self, parts: &axum::http::request::Parts) -> bool {
        // Internal service operations are signed with an HTTP Authorization
        // header. Their bodies retain the existing streamed wire protocol.
        if !parts.headers.contains_key(header::AUTHORIZATION)
            || parts
                .headers
                .get("x-amz-content-sha256")
                .is_none_or(|value| value != "UNSIGNED-PAYLOAD")
            || parts.uri.query().is_some_and(|query| query.contains('+'))
        {
            return false;
        }
        let now = Utc::now();
        let Ok(signed) = SignedRequest::parse(parts, Service::S3, &self.region, now) else {
            return false;
        };
        self.authenticate_s3(&signed, now)
            .is_ok_and(|(session, _)| {
                session.role.internal_service_access && session.policy.is_none()
            })
    }

    fn verify_token<'a>(
        &self,
        access_key: &str,
        token: &'a str,
        now: DateTime<Utc>,
    ) -> Result<(&'a str, SessionClaims, &Role), AwsError> {
        if token.len() > MAX_SESSION_TOKEN_BYTES {
            return Err(AwsError::invalid_token());
        }
        let (payload, supplied_mac) = token.split_once('.').ok_or_else(AwsError::invalid_token)?;
        let supplied_mac = URL_SAFE_NO_PAD
            .decode(supplied_mac)
            .map_err(|_| AwsError::invalid_token())?;
        let json = URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|_| AwsError::invalid_token())?;
        let claims: SessionClaims =
            serde_json::from_slice(&json).map_err(|_| AwsError::invalid_token())?;
        self.session_mac(&claims.issuer, b"alocals3/sts/token/v1\0", payload)?
            .verify_slice(&supplied_mac)
            .map_err(|_| AwsError::invalid_token())?;
        if claims.access_key_id != access_key {
            return Err(AwsError::invalid_token());
        }
        let role = self
            .roles
            .get(&claims.role_arn)
            .filter(|role| {
                role.policy_revision == claims.policy_revision
                    && role.trusted_access_key_ids.contains(&claims.issuer)
            })
            .ok_or_else(AwsError::invalid_token)?;
        if now.timestamp() >= claims.expiration {
            return Err(AwsError::new(
                StatusCode::BAD_REQUEST,
                "ExpiredToken",
                "The security token has expired",
            ));
        }
        Ok((payload, claims, role))
    }

    fn session_mac(
        &self,
        issuer: &str,
        domain: &[u8],
        payload: &str,
    ) -> Result<HmacSha256, AwsError> {
        let issuer_secret = self
            .service_accounts
            .get(issuer)
            .ok_or_else(AwsError::invalid_token)?;
        let mut mac =
            HmacSha256::new_from_slice(&self.signing_key).map_err(|_| AwsError::internal())?;
        mac.update(domain);
        mac.update(self.region.as_bytes());
        mac.update(b"\0");
        mac.update(issuer_secret.as_bytes());
        mac.update(b"\0");
        mac.update(payload.as_bytes());
        Ok(mac)
    }

    fn session_secret(&self, issuer: &str, payload: &str) -> Result<String, AwsError> {
        let mac = self.session_mac(issuer, b"alocals3/sts/secret/v1\0", payload)?;
        let mut secret = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        secret.truncate(40);
        Ok(secret)
    }
}

fn parse_session_policy(policy: String) -> Result<Box<RawValue>, AwsError> {
    if policy.len() > MAX_POLICY_BYTES {
        return Err(AwsError::new(
            StatusCode::BAD_REQUEST,
            "PackedPolicyTooLarge",
            "Policy exceeds 2048 bytes",
        ));
    }
    Policy::parse(&policy).map_err(AwsError::malformed_policy)?;
    RawValue::from_string(policy).map_err(|_| AwsError::malformed_policy("Invalid policy JSON"))
}

struct AssumeRole {
    role_arn: String,
    session_name: String,
    duration: Option<i64>,
    policy: Option<String>,
}

impl AssumeRole {
    fn parse(body: &[u8]) -> Result<Self, AwsError> {
        let mut fields = HashMap::new();
        for field in body.split(|byte| *byte == b'&') {
            let equals = field
                .iter()
                .position(|byte| *byte == b'=')
                .ok_or_else(|| AwsError::invalid("Malformed STS form"))?;
            let name = decode_form(&field[..equals])?;
            let value = decode_form(&field[equals + 1..])?;
            if !matches!(
                name.as_str(),
                "Action" | "Version" | "RoleArn" | "RoleSessionName" | "DurationSeconds" | "Policy"
            ) {
                return Err(AwsError::invalid("Unsupported STS parameter"));
            }
            if fields.insert(name, value).is_some() {
                return Err(AwsError::invalid("Duplicate STS parameter"));
            }
        }
        if fields.remove("Action").as_deref() != Some("AssumeRole") {
            return Err(AwsError::new(
                StatusCode::BAD_REQUEST,
                "InvalidAction",
                "Only AssumeRole is supported",
            ));
        }
        if fields.remove("Version").as_deref() != Some("2011-06-15") {
            return Err(AwsError::invalid("Version must be 2011-06-15"));
        }
        let role_arn = fields
            .remove("RoleArn")
            .filter(|value| role_parts(value).is_some())
            .ok_or_else(|| AwsError::invalid("RoleArn must be an IAM role ARN"))?;
        let session_name = fields
            .remove("RoleSessionName")
            .filter(|name| (2..=64).contains(&name.len()) && name.bytes().all(role_name_byte))
            .ok_or_else(|| AwsError::invalid("Invalid RoleSessionName"))?;
        let duration = fields
            .remove("DurationSeconds")
            .map(|value| {
                value
                    .parse()
                    .ok()
                    .filter(|_| value.bytes().all(|byte| byte.is_ascii_digit()))
                    .ok_or_else(|| AwsError::invalid("DurationSeconds must be an integer"))
            })
            .transpose()?;
        Ok(Self {
            role_arn,
            session_name,
            duration,
            policy: fields.remove("Policy"),
        })
    }
}

fn decode_form(field: &[u8]) -> Result<String, AwsError> {
    let mut decoded = Vec::with_capacity(field.len());
    let mut field = field.iter().copied();
    while let Some(byte) = field.next() {
        let value = match byte {
            b'+' => b' ',
            b'%' => {
                let high = field.next().and_then(|byte| char::from(byte).to_digit(16));
                let low = field.next().and_then(|byte| char::from(byte).to_digit(16));
                match (high, low) {
                    (Some(high), Some(low)) => ((high << 4) | low) as u8,
                    _ => return Err(AwsError::invalid("Malformed STS form encoding")),
                }
            }
            _ => byte,
        };
        decoded.push(value);
    }
    String::from_utf8(decoded).map_err(|_| AwsError::invalid("STS form must be UTF-8"))
}

fn role_parts(arn: &str) -> Option<(&str, &str)> {
    let (account, path) = arn.strip_prefix("arn:aws:iam::")?.split_once(":role/")?;
    (account.len() == 12
        && account.bytes().all(|byte| byte.is_ascii_digit())
        && path.len() <= 512
        && path.split('/').all(|segment| {
            !segment.is_empty()
                && segment != "."
                && segment != ".."
                && segment.bytes().all(role_name_byte)
        })
        && path.rsplit('/').next().is_some_and(|name| name.len() <= 64))
    .then_some((account, path))
}

fn role_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"_+=,.@-".contains(&byte)
}

pub(super) async fn route(State(state): State<AppState>, request: Request<Body>) -> Response {
    let Some(config) = &state.sts else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if request
        .uri()
        .path()
        .split('/')
        .nth(1)
        .is_some_and(s3::reserved_bucket_name)
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let request_id = Uuid::new_v4().simple().to_string();
    let is_sts = request.method() == Method::POST && request.uri().path() == "/";
    let mut response = if is_sts {
        match assume_role(config, request, &request_id).await {
            Ok(response) => response,
            Err(error) => error.sts_response(&request_id),
        }
    } else {
        let head = request.method() == Method::HEAD;
        match s3::handle(state.clone(), config, request).await {
            Ok(response) => response,
            Err(error) => error.s3_response(&request_id, head),
        }
    };
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert("x-amz-request-id", value);
    }
    let cache_control = if is_sts {
        "no-store"
    } else {
        "private, no-store"
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(cache_control),
    );
    response
}

async fn assume_role(
    config: &Config,
    request: Request<Body>,
    request_id: &str,
) -> Result<Response, AwsError> {
    let now = Utc::now();
    if request.uri().query().is_some() || !is_form(request.headers()) {
        return Err(AwsError::invalid(
            "Use a POST form at / without a query string",
        ));
    }
    let (parts, body) = request.into_parts();
    let signed = SignedRequest::parse(&parts, Service::Sts, &config.region, now)?;
    let secret = config
        .service_accounts
        .get(&signed.access_key)
        .ok_or_else(|| {
            AwsError::new(
                StatusCode::FORBIDDEN,
                "InvalidClientTokenId",
                "Unknown STS service account",
            )
        })?;
    let body = tokio::time::timeout(Duration::from_secs(10), to_bytes(body, MAX_STS_FORM_BYTES))
        .await
        .map_err(|_| {
            AwsError::new(
                StatusCode::REQUEST_TIMEOUT,
                "RequestTimeout",
                "STS form read timed out",
            )
        })?
        .map_err(|_| AwsError::invalid("Unable to read STS form or form exceeds size limit"))?;
    signed.verify(secret, Some(&body))?;
    let form = AssumeRole::parse(&body)?;
    let credentials = config.issue(
        &signed.access_key,
        &form.role_arn,
        form.duration,
        form.policy,
        Utc::now(),
    )?;
    Ok(assume_role_response(
        &form.role_arn,
        &form.session_name,
        credentials,
        request_id,
    ))
}

fn is_form(headers: &HeaderMap) -> bool {
    headers.get_all(header::CONTENT_TYPE).iter().count() == 1
        && headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .eq_ignore_ascii_case("application/x-www-form-urlencoded")
            })
}

fn assume_role_response(
    role_arn: &str,
    session_name: &str,
    credentials: Credentials,
    request_id: &str,
) -> Response {
    let Some((account, path)) = role_parts(role_arn) else {
        return AwsError::internal().sts_response(request_id);
    };
    let digest = Sha256::digest(role_arn.as_bytes());
    let role_id: String = digest[..8]
        .iter()
        .map(|byte| format!("{byte:02X}"))
        .collect();
    let role_name = escape_xml(path.rsplit('/').next().unwrap_or(path));
    let session_name = escape_xml(session_name);
    let credentials_xml = format!(
        "<AccessKeyId>{}</AccessKeyId><SecretAccessKey>{}</SecretAccessKey><SessionToken>{}</SessionToken><Expiration>{}</Expiration>",
        credentials.access_key_id, credentials.secret_access_key, credentials.session_token,
        credentials.expiration.to_rfc3339_opts(SecondsFormat::Secs, true)
    );
    let xml = format!(
        "<AssumeRoleResponse xmlns=\"{STS_NAMESPACE}\"><AssumeRoleResult><Credentials>{credentials_xml}</Credentials><AssumedRoleUser><AssumedRoleId>AROA{role_id}:{session_name}</AssumedRoleId><Arn>arn:aws:sts::{account}:assumed-role/{role_name}/{session_name}</Arn></AssumedRoleUser></AssumeRoleResult><ResponseMetadata><RequestId>{request_id}</RequestId></ResponseMetadata></AssumeRoleResponse>"
    );
    xml_response(StatusCode::OK, xml)
}

fn xml_response(status: StatusCode, xml: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/xml")], xml).into_response()
}

#[derive(Debug)]
struct AwsError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl AwsError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    fn denied() -> Self {
        Self::new(StatusCode::FORBIDDEN, "AccessDenied", "Access denied")
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "ValidationError", message)
    }

    fn invalid_token() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "InvalidToken",
            "The security token is missing or invalid",
        )
    }

    fn malformed_policy(message: &'static str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "MalformedPolicyDocument", message)
    }

    fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            "An internal error occurred",
        )
    }

    fn sts_response(self, request_id: &str) -> Response {
        let kind = if self.status.is_server_error() {
            "Receiver"
        } else {
            "Sender"
        };
        xml_response(self.status, format!(
            "<ErrorResponse xmlns=\"{STS_NAMESPACE}\"><Error><Type>{kind}</Type><Code>{}</Code><Message>{}</Message></Error><RequestId>{request_id}</RequestId></ErrorResponse>",
            self.code, escape_xml(&self.message)
        ))
    }

    fn s3_response(self, request_id: &str, head: bool) -> Response {
        let xml = if head {
            String::new()
        } else {
            format!(
                "<Error><Code>{}</Code><Message>{}</Message><RequestId>{request_id}</RequestId></Error>",
                self.code, escape_xml(&self.message)
            )
        };
        xml_response(self.status, xml)
    }
}

impl From<SigError> for AwsError {
    fn from(error: SigError) -> Self {
        match error {
            SigError::Invalid => Self::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationHeaderMalformed",
                "Invalid SigV4 authentication parameters",
            ),
            SigError::Expired => Self::new(
                StatusCode::FORBIDDEN,
                "RequestTimeTooSkewed",
                "The signed request has expired or its timestamp is outside the accepted window",
            ),
            SigError::Mismatch => Self::new(
                StatusCode::FORBIDDEN,
                "SignatureDoesNotMatch",
                "The request signature does not match",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ISSUER: &str = "AKIATEST000000000001";
    const ARN: &str = "arn:aws:iam::123456789012:role/test";
    const POLICY: &str = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::example/project/*"}}"#;

    fn config() -> anyhow::Result<Config> {
        Config::from_file(ConfigFile {
            region: "us-east-1".into(),
            session_signing_key: URL_SAFE_NO_PAD.encode([7; 32]),
            service_accounts: vec![ServiceAccount {
                access_key_id: ISSUER.into(),
                secret_access_key: "test-issuer-secret-not-for-production-01".into(),
            }],
            roles: vec![RoleConfig {
                arn: ARN.into(),
                trusted_access_key_ids: vec![ISSUER.into()],
                max_session_duration: Some(MIN_DURATION),
                internal_service_access: false,
                policy: RawValue::from_string(POLICY.into())?,
            }],
        })
    }

    #[test]
    fn session_expires_at_the_advertised_second() -> anyhow::Result<()> {
        let config = config()?;
        let now = DateTime::from_timestamp(1_800_000_000, 321_000_000)
            .context("invalid test timestamp")?;
        let credentials = config
            .issue(ISSUER, ARN, None, None, now)
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let expiration = DateTime::from_timestamp(credentials.expiration.timestamp(), 0)
            .context("invalid expiration timestamp")?;
        assert_eq!(expiration.timestamp() - now.timestamp(), MIN_DURATION);
        assert!(config
            .verify_token(
                &credentials.access_key_id,
                &credentials.session_token,
                expiration - TimeDelta::seconds(1)
            )
            .is_ok());
        let expired = config.verify_token(
            &credentials.access_key_id,
            &credentials.session_token,
            expiration,
        );
        assert!(matches!(expired, Err(error) if error.code == "ExpiredToken"));
        Ok(())
    }

    #[test]
    fn independent_servers_verify_a_session_until_policy_or_keys_change() -> anyhow::Result<()> {
        let original = config()?;
        let now = Utc::now();
        let credentials = original
            .issue(ISSUER, ARN, None, Some(POLICY.into()), now)
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let mut replica = config()?;
        let (payload, claims, _) = replica
            .verify_token(&credentials.access_key_id, &credentials.session_token, now)
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let derived = replica
            .session_secret(&claims.issuer, payload)
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        assert_eq!(derived, credentials.secret_access_key);
        let role = replica.roles.get_mut(ARN).context("missing test role")?;
        role.policy_revision = "different-policy".into();
        assert!(replica
            .verify_token(&credentials.access_key_id, &credentials.session_token, now)
            .is_err());
        let mut replica = config()?;
        replica
            .service_accounts
            .insert(ISSUER.into(), "rotated-issuer-key".into());
        assert!(replica
            .verify_token(&credentials.access_key_id, &credentials.session_token, now)
            .is_err());
        Ok(())
    }
}
