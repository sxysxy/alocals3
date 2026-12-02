use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use hmac::{Hmac, Mac};
use http::header::{HeaderMap, HeaderName};
use http::request::Parts;
use http::Method;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use subtle::ConstantTimeEq;

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const TERMINATOR: &str = "aws4_request";
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
const DATE: &str = "x-amz-date";
const TOKEN: &str = "x-amz-security-token";
const CONTENT_SHA256: &str = "x-amz-content-sha256";
const QUERY_SIGNATURE: &str = "X-Amz-Signature";
const QUERY_PAYLOAD: &str = "X-Amz-Content-Sha256";
const CLOCK_SKEW: TimeDelta = TimeDelta::minutes(15);
const MAX_PRESIGN_SECONDS: i64 = 7 * 24 * 60 * 60;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Service {
    Sts,
    S3,
}

impl Service {
    fn name(self) -> &'static str {
        match self {
            Self::Sts => "sts",
            Self::S3 => "s3",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SigError {
    Invalid,
    Expired,
    Mismatch,
}

enum Payload {
    Sts(Option<[u8; 32]>),
    S3 {
        canonical: String,
        expected: Option<[u8; 32]>,
    },
}

struct AuthFields<'a> {
    credential: &'a str,
    signed_headers: &'a str,
    signature: &'a str,
    date: &'a str,
    token: Option<&'a str>,
    expires: Option<i64>,
}

pub(super) struct SignedRequest {
    pub(super) access_key: String,
    pub(super) token: Option<String>,
    service: Service,
    region: String,
    date: String,
    canonical_prefix: String,
    signature: [u8; 32],
    payload: Payload,
}

impl SignedRequest {
    pub(super) fn parse(
        parts: &Parts,
        service: Service,
        region: &str,
        now: DateTime<Utc>,
    ) -> Result<Self, SigError> {
        if service == Service::Sts
            && (parts.method != Method::POST
                || parts.uri.path() != "/"
                || parts.uri.query().is_some())
        {
            return Err(SigError::Invalid);
        }

        let query = query_pairs(parts.uri.query())?;
        let authorization = one_header(&parts.headers, "authorization")?;
        let query_auth = query.iter().any(|(name, _)| {
            matches!(
                name.as_str(),
                "X-Amz-Algorithm"
                    | "X-Amz-Credential"
                    | "X-Amz-Date"
                    | "X-Amz-Expires"
                    | "X-Amz-Security-Token"
                    | "X-Amz-SignedHeaders"
                    | QUERY_SIGNATURE
                    | QUERY_PAYLOAD
            )
        });
        let (fields, presigned) = match (authorization, query_auth) {
            (Some(value), false) => (parse_header_auth(&parts.headers, value)?, false),
            (None, true) if service == Service::S3 => {
                if parts.headers.contains_key(DATE) || parts.headers.contains_key(TOKEN) {
                    return Err(SigError::Invalid);
                }
                (parse_query_auth(&query)?, true)
            }
            _ => return Err(SigError::Invalid),
        };

        if fields.token == Some("") || (service == Service::Sts && fields.token.is_some()) {
            return Err(SigError::Invalid);
        }
        let access_key = validate_scope(fields.credential, fields.date, service, region)?;
        validate_time(fields.date, fields.expires, now)?;
        let signature = decode_sha256(fields.signature)?;
        let headers = canonical_headers(parts, fields.signed_headers, presigned)?;
        let query_string = canonical_query(&query, presigned);
        // S3 uses the path as it appeared on the wire, including repeated slashes
        // and existing percent escapes. The only supported STS path is "/".
        let canonical_prefix = format!(
            "{}\n{}\n{}\n{}\n{}\n",
            parts.method,
            parts.uri.path(),
            query_string,
            headers,
            fields.signed_headers
        );

        let payload_header = one_header(&parts.headers, CONTENT_SHA256)?;
        let payload = match (service, presigned) {
            (Service::Sts, _) => Payload::Sts(payload_header.map(decode_sha256).transpose()?),
            (Service::S3, false) => {
                let canonical = payload_header.ok_or(SigError::Invalid)?;
                Payload::S3 {
                    canonical: canonical.to_owned(),
                    expected: payload_digest(canonical)?,
                }
            }
            (Service::S3, true) => {
                if let Some(value) = query_value(&query, QUERY_PAYLOAD) {
                    if value != UNSIGNED_PAYLOAD || payload_header.is_some() {
                        return Err(SigError::Invalid);
                    }
                }
                Payload::S3 {
                    canonical: UNSIGNED_PAYLOAD.to_owned(),
                    expected: payload_header.map(payload_digest).transpose()?.flatten(),
                }
            }
        };
        Ok(Self {
            access_key: access_key.to_owned(),
            token: fields.token.map(str::to_owned),
            service,
            region: region.to_owned(),
            date: fields.date.to_owned(),
            canonical_prefix,
            signature,
            payload,
        })
    }

    pub(super) fn verify(
        &self,
        secret: &str,
        body: Option<&[u8]>,
    ) -> Result<Option<[u8; 32]>, SigError> {
        let (payload, expected_digest) = match &self.payload {
            Payload::Sts(header_digest) => {
                let actual = Sha256::digest(body.ok_or(SigError::Invalid)?);
                if header_digest.is_some_and(|expected| actual[..] != expected) {
                    return Err(SigError::Mismatch);
                }
                (format!("{actual:x}"), None)
            }
            Payload::S3 {
                canonical,
                expected,
            } => (canonical.clone(), *expected),
        };

        let mut canonical_hash = Sha256::new();
        canonical_hash.update(self.canonical_prefix.as_bytes());
        canonical_hash.update(payload.as_bytes());
        let canonical_hash = canonical_hash.finalize();

        let day = &self.date[..8];
        let scope = format!("{day}/{}/{}/{TERMINATOR}", self.region, self.service.name());
        let string_to_sign = format!("{ALGORITHM}\n{}\n{scope}\n{canonical_hash:x}", self.date);

        let date_key = hmac(format!("AWS4{secret}").as_bytes(), day)?;
        let region_key = hmac(&date_key, &self.region)?;
        let service_key = hmac(&region_key, self.service.name())?;
        let signing_key = hmac(&service_key, TERMINATOR)?;
        let calculated = hmac(&signing_key, &string_to_sign)?;
        if !bool::from(calculated.ct_eq(&self.signature)) {
            return Err(SigError::Mismatch);
        }
        Ok(expected_digest)
    }
}

fn one_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, SigError> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(SigError::Invalid);
    }
    value
        .map(|item| item.to_str().map_err(|_| SigError::Invalid))
        .transpose()
}

fn parse_header_auth<'a>(
    headers: &'a HeaderMap,
    value: &'a str,
) -> Result<AuthFields<'a>, SigError> {
    let (algorithm, fields) = value.split_once(' ').ok_or(SigError::Invalid)?;
    if algorithm != ALGORITHM {
        return Err(SigError::Invalid);
    }
    let mut fields_by_name = BTreeMap::new();
    for field in fields.split(',') {
        let (name, value) = field.trim().split_once('=').ok_or(SigError::Invalid)?;
        if !matches!(name, "Credential" | "SignedHeaders" | "Signature")
            || fields_by_name.insert(name, value).is_some()
        {
            return Err(SigError::Invalid);
        }
    }
    Ok(AuthFields {
        credential: fields_by_name
            .remove("Credential")
            .ok_or(SigError::Invalid)?,
        signed_headers: fields_by_name
            .remove("SignedHeaders")
            .ok_or(SigError::Invalid)?,
        signature: fields_by_name
            .remove("Signature")
            .ok_or(SigError::Invalid)?,
        date: one_header(headers, DATE)?.ok_or(SigError::Invalid)?,
        token: one_header(headers, TOKEN)?,
        expires: None,
    })
}

fn parse_query_auth(query: &[(String, String)]) -> Result<AuthFields<'_>, SigError> {
    let required = |name| query_value(query, name).ok_or(SigError::Invalid);
    if required("X-Amz-Algorithm")? != ALGORITHM {
        return Err(SigError::Invalid);
    }
    let expires = required("X-Amz-Expires")?;
    if expires.is_empty() || !expires.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(SigError::Invalid);
    }
    let expires = expires.parse::<i64>().map_err(|_| SigError::Invalid)?;
    if !(1..=MAX_PRESIGN_SECONDS).contains(&expires) {
        return Err(SigError::Invalid);
    }
    Ok(AuthFields {
        credential: required("X-Amz-Credential")?,
        signed_headers: required("X-Amz-SignedHeaders")?,
        signature: required(QUERY_SIGNATURE)?,
        date: required("X-Amz-Date")?,
        token: query_value(query, "X-Amz-Security-Token"),
        expires: Some(expires),
    })
}

fn query_value<'a>(query: &'a [(String, String)], name: &str) -> Option<&'a str> {
    query
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

fn validate_scope<'a>(
    credential: &'a str,
    date: &str,
    service: Service,
    region: &str,
) -> Result<&'a str, SigError> {
    let fields = credential.split('/').collect::<Vec<_>>();
    let [access_key, scope_date, scope_region, scope_service, scope_end] = fields.as_slice() else {
        return Err(SigError::Invalid);
    };
    if access_key.is_empty()
        || access_key.len() > 128
        || !access_key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
        || Some(*scope_date) != date.get(..8)
        || *scope_region != region
        || *scope_service != service.name()
        || *scope_end != TERMINATOR
    {
        return Err(SigError::Invalid);
    }
    Ok(access_key)
}

fn validate_time(raw: &str, expires: Option<i64>, now: DateTime<Utc>) -> Result<(), SigError> {
    if raw.len() != 16
        || raw.as_bytes()[8] != b'T'
        || raw.as_bytes()[15] != b'Z'
        || !raw.as_bytes()[..8]
            .iter()
            .chain(&raw.as_bytes()[9..15])
            .all(u8::is_ascii_digit)
    {
        return Err(SigError::Invalid);
    }
    let signed = NaiveDateTime::parse_from_str(raw, "%Y%m%dT%H%M%SZ")
        .map_err(|_| SigError::Invalid)?
        .and_utc();
    let age = now.signed_duration_since(signed);
    let too_old = match expires {
        Some(seconds) => age >= TimeDelta::seconds(seconds),
        None => age > CLOCK_SKEW,
    };
    if age < -CLOCK_SKEW || too_old {
        return Err(SigError::Expired);
    }
    Ok(())
}

fn canonical_headers(parts: &Parts, names: &str, presigned: bool) -> Result<String, SigError> {
    let mut previous = "";
    let mut canonical = String::new();
    let mut present = HashSet::new();
    for name in names.split(';') {
        if name <= previous
            || name.bytes().any(|byte| byte.is_ascii_uppercase())
            || HeaderName::from_bytes(name.as_bytes()).is_err()
            || name == "authorization"
        {
            return Err(SigError::Invalid);
        }
        let value = one_header(&parts.headers, name)?;
        let value = if name == "host" {
            let authority = parts.uri.authority().map(|value| value.as_str());
            if value
                .zip(authority)
                .is_some_and(|(header, uri)| header != uri)
            {
                return Err(SigError::Invalid);
            }
            value.or(authority)
        } else {
            value
        };
        let value = value.ok_or(SigError::Invalid)?;
        let normalized = value.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
        if name == "host" && normalized.is_empty() {
            return Err(SigError::Invalid);
        }
        canonical.push_str(name);
        canonical.push(':');
        canonical.push_str(&normalized);
        canonical.push('\n');
        present.insert(name);
        previous = name;
    }
    if !present.contains("host") || (!presigned && !present.contains(DATE)) {
        return Err(SigError::Invalid);
    }
    for name in parts.headers.keys().map(HeaderName::as_str) {
        // For header authentication the canonical payload line already binds its hash.
        let payload_already_bound = name == CONTENT_SHA256 && !presigned;
        if name.starts_with("x-amz-")
            && name != "x-amz-user-agent"
            && !payload_already_bound
            && !present.contains(name)
        {
            return Err(SigError::Invalid);
        }
    }
    Ok(canonical)
}

fn canonical_query(query: &[(String, String)], presigned: bool) -> String {
    let mut encoded = query
        .iter()
        .filter(|(name, _)| !presigned || name != QUERY_SIGNATURE)
        .map(|(name, value)| (uri_encode(name), uri_encode(value)))
        .collect::<Vec<_>>();
    encoded.sort_unstable();
    encoded
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

pub(super) fn query_pairs(query: Option<&str>) -> Result<Vec<(String, String)>, SigError> {
    let Some(query) = query.filter(|value| !value.is_empty()) else {
        return Ok(Vec::new());
    };
    let mut entries = Vec::new();
    let mut names = HashSet::new();
    for part in query.split('&') {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        let name = uri_decode(name)?;
        if name.is_empty() || !names.insert(name.clone()) {
            return Err(SigError::Invalid);
        }
        entries.push((name, uri_decode(value)?));
    }
    Ok(entries)
}

pub(super) fn uri_decode(input: &str) -> Result<String, SigError> {
    let mut decoded = Vec::with_capacity(input.len());
    let mut bytes = input.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let high = bytes.next().and_then(hex_nibble).ok_or(SigError::Invalid)?;
            let low = bytes.next().and_then(hex_nibble).ok_or(SigError::Invalid)?;
            decoded.push(high << 4 | low);
        } else {
            decoded.push(byte);
        }
    }
    String::from_utf8(decoded).map_err(|_| SigError::Invalid)
}

fn uri_encode(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    encoded
}

fn payload_digest(value: &str) -> Result<Option<[u8; 32]>, SigError> {
    if value == UNSIGNED_PAYLOAD {
        return Ok(None);
    }
    decode_sha256(value).map(Some)
}

fn decode_sha256(value: &str) -> Result<[u8; 32], SigError> {
    let mut digest = [0; 32];
    if value.len() != digest.len() * 2 || value.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(SigError::Invalid);
    }
    for (out, pair) in digest.iter_mut().zip(value.as_bytes().chunks_exact(2)) {
        let high = hex_nibble(pair[0]).ok_or(SigError::Invalid)?;
        let low = hex_nibble(pair[1]).ok_or(SigError::Invalid)?;
        *out = high << 4 | low;
    }
    Ok(digest)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn hmac(key: &[u8], data: &str) -> Result<[u8; 32], SigError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| SigError::Invalid)?;
    mac.update(data.as_bytes());
    Ok(mac.finalize().into_bytes().into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderValue, Request};

    const EXAMPLE_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const ZERO_DIGEST: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const REGION: &str = "us-east-1";

    fn example_time() -> Result<DateTime<Utc>, chrono::ParseError> {
        "2013-05-24T00:00:00Z".parse()
    }

    #[test]
    fn verifies_aws_s3_header_signature_and_detects_changed_range() -> anyhow::Result<()> {
        // AWS S3 documentation, Signature Calculations for the Authorization Header, GET Object.
        let (mut parts, ()) = Request::get("/test.txt")
            .header("host", "examplebucket.s3.amazonaws.com")
            .header(DATE, "20130524T000000Z")
            .header(CONTENT_SHA256, ZERO_DIGEST)
            .header("range", "bytes=0-9")
            .header("authorization", concat!(
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,",
                "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,",
                "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
            ))
            .body(())?
            .into_parts();
        let now = example_time()?;
        let signed = SignedRequest::parse(&parts, Service::S3, REGION, now)
            .map_err(|error| anyhow::anyhow!("Invalid signature metadata: {error:?}"))?;
        let empty_digest: [u8; 32] = Sha256::digest([]).into();
        assert_eq!(signed.verify(EXAMPLE_SECRET, None), Ok(Some(empty_digest)));
        parts
            .headers
            .insert("range", HeaderValue::from_static("bytes=0-99"));
        let signed = SignedRequest::parse(&parts, Service::S3, REGION, now)
            .map_err(|error| anyhow::anyhow!("Invalid signature metadata: {error:?}"))?;
        assert_eq!(signed.verify(EXAMPLE_SECRET, None), Err(SigError::Mismatch));
        Ok(())
    }

    #[test]
    fn verifies_aws_s3_presigned_url_and_enforces_url_expiry() -> anyhow::Result<()> {
        // AWS S3 documentation, Authenticating Requests Using Query Parameters.
        let (parts, ()) = Request::get(concat!(
            "/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request",
            "&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host",
            "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
        ))
        .header("host", "examplebucket.s3.amazonaws.com")
        .body(())?
        .into_parts();
        let now = example_time()?;
        let signed = SignedRequest::parse(&parts, Service::S3, REGION, now)
            .map_err(|error| anyhow::anyhow!("Invalid signature metadata: {error:?}"))?;
        assert_eq!(signed.verify(EXAMPLE_SECRET, None), Ok(None));
        assert!(matches!(
            SignedRequest::parse(&parts, Service::S3, REGION, now + TimeDelta::days(1)),
            Err(SigError::Expired)
        ));
        Ok(())
    }

    #[test]
    fn verifies_aws_query_sts_body_and_rejects_an_issuer_session_token() -> anyhow::Result<()> {
        let (mut parts, ()) = Request::post("/")
            .header("host", "127.0.0.1:8000")
            .header("content-type", "application/x-www-form-urlencoded; charset=utf-8")
            .header(DATE, "20260524T000000Z")
            .header("authorization", concat!(
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260524/us-east-1/sts/aws4_request, ",
                "SignedHeaders=content-type;host;x-amz-date, ",
                "Signature=cb54574db27d4d3e519d9c99c483ac40412a247d3a367a8c16dd1276b60acd73",
            ))
            .body(())?
            .into_parts();
        let now = "2026-05-24T00:00:00Z".parse()?;
        let signed = SignedRequest::parse(&parts, Service::Sts, REGION, now)
            .map_err(|error| anyhow::anyhow!("Invalid signature metadata: {error:?}"))?;
        let body = b"Action=AssumeRole&Version=2011-06-15&RoleArn=arn%3Aaws%3Aiam%3A%3A000000000000%3Arole%2Fproject&RoleSessionName=sample";
        assert_eq!(signed.verify(EXAMPLE_SECRET, Some(body)), Ok(None));
        assert_eq!(
            signed.verify(EXAMPLE_SECRET, Some(b"Action=AssumeRole")),
            Err(SigError::Mismatch)
        );
        assert_eq!(signed.verify(EXAMPLE_SECRET, None), Err(SigError::Invalid));
        assert!(matches!(
            SignedRequest::parse(&parts, Service::Sts, "eu-west-1", now),
            Err(SigError::Invalid)
        ));
        parts
            .headers
            .insert(TOKEN, HeaderValue::from_static("unexpected-session"));
        assert!(matches!(
            SignedRequest::parse(&parts, Service::Sts, REGION, now),
            Err(SigError::Invalid)
        ));
        Ok(())
    }

    #[test]
    fn refuses_unsigned_session_and_semantic_headers() -> anyhow::Result<()> {
        let (mut parts, ()) = Request::get("/bucket/file")
            .header("host", "example.net")
            .header(DATE, "20130524T000000Z")
            .header(CONTENT_SHA256, ZERO_DIGEST)
            .header(TOKEN, "test-session-token")
            .header("authorization", concat!(
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,",
                "SignedHeaders=host;x-amz-date,",
                "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
            ))
            .body(())?
            .into_parts();
        let now = example_time()?;
        assert!(matches!(
            SignedRequest::parse(&parts, Service::S3, REGION, now),
            Err(SigError::Invalid)
        ));
        parts.headers.remove(TOKEN);
        parts.headers.insert(
            "x-amz-copy-source",
            HeaderValue::from_static("/bucket/another-file"),
        );
        assert!(matches!(
            SignedRequest::parse(&parts, Service::S3, REGION, now),
            Err(SigError::Invalid)
        ));
        Ok(())
    }

    #[test]
    fn decodes_query_once_and_rejects_ambiguous_names() -> Result<(), SigError> {
        let query = query_pairs(Some("z=%2F&prefix=example%2F%2520%2BA+%E4%B8%AD&x"))?;
        assert_eq!(query_value(&query, "prefix"), Some("example/%20+A+中"));
        assert_eq!(
            canonical_query(&query, false),
            "prefix=example%2F%2520%2BA%2B%E4%B8%AD&x=&z=%2F"
        );
        assert_eq!(
            query_pairs(Some("prefix=a&pr%65fix=b")),
            Err(SigError::Invalid)
        );
        assert_eq!(query_pairs(Some("prefix=%")), Err(SigError::Invalid));
        assert_eq!(query_pairs(Some("prefix=%FF")), Err(SigError::Invalid));
        Ok(())
    }
}
