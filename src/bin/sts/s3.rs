use super::super::{
    copy_object_result_xml, extract_user_metadata, file_starts_with_gzip,
    list_objects_v2_xml_with_options, normalize_key, object_head_response, parse_content_md5,
    public_content_type, stage_upload_with_checksums, stream_object_response, validate_bucket,
    validate_content_length, ApiError, AppState, WriteConditions,
};
use super::policy::Action;
use super::sigv4::{query_pairs, uri_decode, Service, SignedRequest};
use super::{xml_response, AwsError, Config, Session};
use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::Utc;
use roxmltree::{Document, ParsingOptions};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::net::Ipv4Addr;

const CREATE_BUCKET_BODY_LIMIT: usize = 4096;

pub(super) async fn handle(
    state: AppState,
    config: &Config,
    request: Request<Body>,
) -> Result<Response, AwsError> {
    let (mut parts, body) = request.into_parts();
    let now = Utc::now();
    let signed = SignedRequest::parse(&parts, Service::S3, &config.region, now)?;
    let (session, digest) = config.authenticate_s3(&signed, now)?;
    let path = parts
        .uri
        .path()
        .strip_prefix('/')
        .ok_or_else(invalid_path)?;
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    let bucket = decode_bucket(bucket)?;
    let mut query = query_pairs(parts.uri.query())?
        .into_iter()
        .filter(|(name, _)| !is_auth_query(name))
        .collect::<HashMap<_, _>>();

    if key.is_empty() {
        if parts.method == Method::PUT {
            validate_operation_query(&mut query, "CreateBucket")?;
            if !query.is_empty() {
                return Err(unsupported());
            }
            validate_headers(&parts.headers, Operation::CreateBucket)?;
            authorize(&session, Action::CreateBucket, &bucket, "")?;
            return create_bucket(&state, &bucket, &config.region, body, digest).await;
        }
        if parts.method != Method::GET || query.remove("list-type").as_deref() != Some("2") {
            return Err(unsupported());
        }
        validate_operation_query(&mut query, "ListObjectsV2")?;
        validate_headers(&parts.headers, Operation::List)?;
        empty_payload(body, digest).await?;
        return list(&state, &session, &bucket, query).await;
    }
    let key = decode_key(key)?;
    let (operation, action, name) = match parts.method {
        Method::GET => (Operation::Read, Action::GetObject, "GetObject"),
        Method::HEAD => (Operation::Read, Action::GetObject, "HeadObject"),
        Method::PUT if parts.headers.contains_key("x-amz-copy-source") => {
            (Operation::Copy, Action::PutObject, "CopyObject")
        }
        Method::PUT => (Operation::Put, Action::PutObject, "PutObject"),
        Method::DELETE => (Operation::Delete, Action::DeleteObject, "DeleteObject"),
        _ => return Err(unsupported()),
    };
    validate_operation_query(&mut query, name)?;
    let browser_format = match query.remove("x-lauraycs-object-format").as_deref() {
        Some("browser")
            if matches!(operation, Operation::Read)
                && !parts.headers.contains_key(header::AUTHORIZATION) =>
        {
            true
        }
        None => false,
        _ => return Err(unsupported()),
    };
    if !parts.headers.contains_key(header::AUTHORIZATION) {
        apply_query_checksums(&mut query, &mut parts.headers, operation)?;
    }
    if !query.is_empty() {
        return Err(unsupported());
    }
    let headers = &parts.headers;
    validate_headers(headers, operation)?;
    authorize(&session, action, &bucket, &key)?;

    if matches!(operation, Operation::Put) {
        return put(&state, &bucket, &key, headers, body, digest).await;
    }
    empty_payload(body, digest).await?;
    match parts.method {
        Method::GET => {
            let mut object = state.storage.get_object_source(&bucket, &key).await?;
            let mut terrain_gzip = false;
            if browser_format {
                let lower_key = key.to_ascii_lowercase();
                object.info.content_type =
                    public_content_type(&lower_key, &object.info.content_type).to_owned();
                terrain_gzip =
                    lower_key.ends_with(".terrain") && file_starts_with_gzip(&object.path).await;
            }
            let mut response = stream_object_response(object, headers).await?;
            if terrain_gzip {
                response
                    .headers_mut()
                    .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            }
            Ok(response)
        }
        Method::HEAD => {
            let mut info = state
                .storage
                .get_object_info(&bucket, &key)
                .await?
                .ok_or_else(no_such_key)?;
            if browser_format {
                info.content_type =
                    public_content_type(&key.to_ascii_lowercase(), &info.content_type).to_owned();
            }
            Ok(object_head_response(info, headers)?)
        }
        Method::PUT => copy(&state, &session, &bucket, &key, headers).await,
        Method::DELETE => delete(&state, &bucket, &key).await,
        _ => Err(unsupported()),
    }
}

fn decode_bucket(value: &str) -> Result<String, AwsError> {
    let bucket = uri_decode(value).map_err(|_| invalid_path())?;
    validate_bucket(&bucket).map_err(|_| invalid_path())?;
    if !valid_xml_text(&bucket) || reserved_bucket_name(&bucket) {
        return Err(invalid_path());
    }
    Ok(bucket)
}

pub(super) fn reserved_bucket_name(bucket: &str) -> bool {
    matches!(
        bucket,
        "s3" | "s3-admin"
            | "s3-multipart"
            | "s3-uploads"
            | "api"
            | "healthz"
            | "readyz"
            | "metrics"
    )
}

fn decode_key(value: &str) -> Result<String, AwsError> {
    let key = uri_decode(value).map_err(|_| invalid_path())?;
    let canonical = normalize_key(&key).map_err(|_| invalid_path())?;
    // Legacy storage trims end slashes. Reject aliases so authorization always
    // sees the exact key that storage uses, including when a policy denies it.
    if key != canonical || key.len() > 1024 || key.contains('\0') {
        return Err(invalid_path());
    }
    Ok(key)
}

fn valid_xml_text(value: &str) -> bool {
    value
        .chars()
        .all(|ch| matches!(ch, '\t' | '\n' | '\r' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}'))
}

fn is_auth_query(name: &str) -> bool {
    matches!(
        name,
        "X-Amz-Algorithm"
            | "X-Amz-Credential"
            | "X-Amz-Date"
            | "X-Amz-Expires"
            | "X-Amz-Security-Token"
            | "X-Amz-SignedHeaders"
            | "X-Amz-Signature"
            | "X-Amz-Content-Sha256"
    )
}

fn validate_operation_query(
    query: &mut HashMap<String, String>,
    name: &str,
) -> Result<(), AwsError> {
    // Some AWS SDKs attach their operation name as a signed query parameter.
    if query.remove("x-id").is_some_and(|value| value != name) {
        return Err(unsupported());
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Operation {
    CreateBucket,
    List,
    Read,
    Put,
    Copy,
    Delete,
}

fn apply_query_checksums(
    query: &mut HashMap<String, String>,
    headers: &mut HeaderMap,
    operation: Operation,
) -> Result<(), AwsError> {
    // An SDK may place these fields in a presigned URL. Signature validation
    // covers the query values before they are used like the equivalent headers.
    let fields: &[&str] = match operation {
        Operation::Read => &["x-amz-checksum-mode"],
        Operation::Put => &["x-amz-checksum-crc32", "x-amz-sdk-checksum-algorithm"],
        _ => return Ok(()),
    };
    for &name in fields {
        if let Some(value) = query.remove(name) {
            if headers.contains_key(name) {
                return Err(invalid_argument(
                    "Checksum field appears in both query and headers",
                ));
            }
            let value = HeaderValue::from_str(&value)
                .map_err(|_| invalid_argument("Malformed checksum field"))?;
            headers.insert(name, value);
        }
    }
    Ok(())
}

fn validate_headers(headers: &HeaderMap, operation: Operation) -> Result<(), AwsError> {
    use Operation::{Copy, Put, Read};
    for name in headers.keys() {
        let name = name.as_str();
        let recognized = match name {
            "x-amz-date" | "x-amz-security-token" | "x-amz-content-sha256" | "x-amz-user-agent" => {
                true
            }
            "x-amz-checksum-mode" => {
                matches!(operation, Read) && one_value(headers, name)? == Some("ENABLED")
            }
            "x-amz-copy-source" | "x-amz-metadata-directive" => matches!(operation, Copy),
            "x-amz-sdk-checksum-algorithm" | "x-amz-checksum-crc32" | "content-md5" => {
                matches!(operation, Put)
            }
            "if-match" | "if-none-match" => matches!(operation, Read | Put),
            "range" => matches!(operation, Read),
            "content-type" => true,
            "if-modified-since" | "if-unmodified-since" | "if-range" | "trailer" => false,
            "cache-control"
            | "content-disposition"
            | "content-encoding"
            | "content-language"
            | "expires" => !matches!(operation, Put | Copy | Operation::CreateBucket),
            name if name.starts_with("x-amz-meta-") => matches!(operation, Put | Copy),
            name if name.starts_with("x-amz-") => false,
            _ => continue,
        };
        if !recognized {
            return Err(unsupported());
        }
        one_value(headers, name)?;
    }
    Ok(())
}

fn one_value<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, AwsError> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .map(HeaderValue::to_str)
        .transpose()
        .map_err(|_| invalid_argument("Malformed header value"))?;
    if values.next().is_some() {
        return Err(invalid_argument("Duplicate header value"));
    }
    Ok(value)
}

fn authorize(
    session: &Session<'_>,
    action: Action,
    bucket: &str,
    target: &str,
) -> Result<(), AwsError> {
    if !session.allows(action, bucket, target) {
        return Err(AwsError::denied());
    }
    Ok(())
}

async fn empty_payload(body: Body, expected: Option<[u8; 32]>) -> Result<(), AwsError> {
    let empty_digest: [u8; 32] = Sha256::digest([]).into();
    if expected.is_some_and(|expected| expected != empty_digest) {
        return Err(digest_mismatch());
    }
    to_bytes(body, 0)
        .await
        .map_err(|_| invalid_argument("This operation requires an empty body"))?;
    Ok(())
}

async fn create_bucket(
    state: &AppState,
    bucket: &str,
    region: &str,
    body: Body,
    expected: Option<[u8; 32]>,
) -> Result<Response, AwsError> {
    let is_label_end = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    if !(3..=63).contains(&bucket.len())
        || !bucket.split('.').all(|label| {
            label.bytes().next().is_some_and(is_label_end)
                && label.bytes().last().is_some_and(is_label_end)
                && label.bytes().all(|byte| is_label_end(byte) || byte == b'-')
        })
        || bucket.parse::<Ipv4Addr>().is_ok()
    {
        return Err(AwsError::new(
            StatusCode::BAD_REQUEST,
            "InvalidBucketName",
            "The bucket name is invalid",
        ));
    }

    let bytes = to_bytes(body, CREATE_BUCKET_BODY_LIMIT)
        .await
        .map_err(|_| {
            invalid_argument(
                "Unable to read the CreateBucket configuration or it exceeds the size limit",
            )
        })?;
    let actual: [u8; 32] = Sha256::digest(&bytes).into();
    match expected {
        Some(expected) if expected != actual => return Err(digest_mismatch()),
        None if !bytes.is_empty() => {
            return Err(invalid_argument(
                "CreateBucket configuration requires a signed SHA-256 digest",
            ));
        }
        _ => {}
    }
    validate_create_bucket_location(&bytes, region)?;
    state.storage.create_bucket(bucket).await?;
    Ok((StatusCode::OK, [(header::LOCATION, format!("/{bucket}"))]).into_response())
}

fn validate_create_bucket_location(body: &[u8], region: &str) -> Result<(), AwsError> {
    const S3_XML_NAMESPACE: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
    let invalid_location = || {
        AwsError::new(
            StatusCode::BAD_REQUEST,
            "IllegalLocationConstraintException",
            "LocationConstraint must match the configured region",
        )
    };
    if body.is_empty() {
        return if region == "us-east-1" {
            Ok(())
        } else {
            Err(invalid_location())
        };
    }
    let malformed = || {
        AwsError::new(
            StatusCode::BAD_REQUEST,
            "MalformedXML",
            "CreateBucketConfiguration must contain only one LocationConstraint",
        )
    };
    let xml = std::str::from_utf8(body).map_err(|_| malformed())?;
    let options = ParsingOptions {
        nodes_limit: 64,
        ..ParsingOptions::default()
    };
    let document = Document::parse_with_options(xml, options).map_err(|_| malformed())?;
    let root = document.root_element();
    let namespace = root.tag_name().namespace();
    let mut children = root.children().filter(|child| {
        !child.is_comment()
            && (!child.is_text() || child.text().is_none_or(|text| !text.trim().is_empty()))
    });
    let (Some(location), None) = (children.next(), children.next()) else {
        return Err(malformed());
    };
    if root.tag_name().name() != "CreateBucketConfiguration"
        || !matches!(namespace, None | Some(S3_XML_NAMESPACE))
        || root.attributes().len() != 0
        || !location.is_element()
        || location.tag_name().name() != "LocationConstraint"
        || location.tag_name().namespace() != namespace
        || location.attributes().len() != 0
    {
        return Err(malformed());
    }
    let mut location_content = location.children();
    let (Some(text), None) = (location_content.next(), location_content.next()) else {
        return Err(malformed());
    };
    let value = text
        .text()
        .filter(|_| text.is_text())
        .ok_or_else(malformed)?;
    if value.trim() != region {
        return Err(invalid_location());
    }
    Ok(())
}

async fn list(
    state: &AppState,
    session: &Session<'_>,
    bucket: &str,
    mut query: HashMap<String, String>,
) -> Result<Response, AwsError> {
    let prefix = query.remove("prefix").unwrap_or_default();
    let delimiter = query.remove("delimiter").unwrap_or_default();
    let continuation = query.remove("continuation-token");
    let max_keys = query.remove("max-keys").map_or(Ok(1000), |value| {
        value
            .parse::<i64>()
            .ok()
            .filter(|value| (0..=1000).contains(value))
            .ok_or_else(|| invalid_argument("max-keys must be between 0 and 1000"))
    })?;
    let encode_keys = match query.remove("encoding-type").as_deref() {
        Some("url") => true,
        None => false,
        _ => return Err(invalid_argument("encoding-type must be url")),
    };
    if query
        .remove("fetch-owner")
        .is_some_and(|value| value != "false")
        || !query.is_empty()
    {
        return Err(unsupported());
    }
    if prefix.contains('\0') || delimiter.contains('\0') {
        return Err(invalid_argument("prefix and delimiter cannot contain NUL"));
    }
    authorize(session, Action::ListBucket, bucket, &prefix)?;
    let result = state
        .storage
        .list_objects_v2(
            bucket,
            &prefix,
            &delimiter,
            max_keys,
            continuation.as_deref(),
        )
        .await?;
    if !encode_keys
        && (!valid_xml_text(&result.prefix)
            || !valid_xml_text(&result.delimiter)
            || result
                .contents
                .iter()
                .any(|item| !valid_xml_text(&item.key))
            || result
                .common_prefixes
                .iter()
                .any(|prefix| !valid_xml_text(prefix)))
    {
        return Err(invalid_argument(
            "Use encoding-type=url for keys that cannot be represented in XML",
        ));
    }
    let xml = list_objects_v2_xml_with_options(&result, continuation.as_deref(), encode_keys);
    Ok(xml_response(StatusCode::OK, xml))
}

async fn put(
    state: &AppState,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    body: Body,
    digest: Option<[u8; 32]>,
) -> Result<Response, AwsError> {
    validate_content_length(headers, state.max_upload_size)?;
    let expected_md5 = parse_content_md5(headers)?;
    let expected_crc32 = parse_crc32(headers)?;
    let conditions = WriteConditions::from_headers(headers);
    let metadata = extract_user_metadata(headers)?;
    let content_type = one_value(headers, header::CONTENT_TYPE.as_str())?;
    let _upload_permit = state.upload_semaphore.acquire().await.map_err(|_| {
        AwsError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            "Upload service unavailable",
        )
    })?;
    let staged = stage_upload_with_checksums(
        &state.storage.objects_root(),
        body,
        state.max_upload_size,
        expected_md5,
        expected_crc32,
        Some(&state.capacity),
    )
    .await?;
    if let Some(expected) = digest {
        let expected = format!("{:x}", sha2::digest::Output::<Sha256>::from(expected));
        if staged.sha256 != expected {
            return Err(digest_mismatch());
        }
    }
    let (info, _, retired) = state
        .storage
        .put_staged_object(bucket, key, staged, content_type, metadata, &conditions)
        .await?;
    if let (Some(gc), Some(path)) = (&state.gc, retired) {
        gc.reclaim_path(path);
    }
    let mut response = (
        StatusCode::OK,
        [(header::ETAG, format!("\"{}\"", info.etag))],
    )
        .into_response();
    if let Some(checksum) = expected_crc32 {
        let encoded = STANDARD.encode(checksum.to_be_bytes());
        let value = HeaderValue::from_str(&encoded).map_err(|_| AwsError::internal())?;
        response.headers_mut().insert("x-amz-checksum-crc32", value);
    }
    Ok(response)
}

fn parse_crc32(headers: &HeaderMap) -> Result<Option<u32>, AwsError> {
    let algorithm = one_value(headers, "x-amz-sdk-checksum-algorithm")?;
    let checksum = one_value(headers, "x-amz-checksum-crc32")?;
    if algorithm.is_some_and(|value| value != "CRC32") {
        return Err(unsupported());
    }
    if algorithm.is_some() && checksum.is_none() {
        return Err(invalid_argument(
            "A CRC32 checksum header is required for CRC32",
        ));
    }
    checksum
        .map(|value| {
            STANDARD
                .decode(value)
                .ok()
                .and_then(|bytes| bytes.try_into().ok())
                .map(u32::from_be_bytes)
                .ok_or_else(|| invalid_argument("Invalid CRC32 checksum header"))
        })
        .transpose()
}

fn copy_source(header: &str) -> Result<(String, String), AwsError> {
    if header.contains('?') {
        // Copy-source version IDs are unsupported. Keys containing '?' must be URL encoded.
        return Err(unsupported());
    }
    if header
        .bytes()
        .any(|byte| byte.is_ascii_whitespace() || byte == b'#')
    {
        // SigV4 collapses header whitespace. Require the URL-encoded value so
        // this normalization cannot identify a different copy source.
        return Err(invalid_path());
    }
    let path = header.strip_prefix('/').unwrap_or(header);
    let (bucket, key) = path.split_once('/').ok_or_else(invalid_path)?;
    Ok((decode_bucket(bucket)?, decode_key(key)?))
}

async fn copy(
    state: &AppState,
    session: &Session<'_>,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
) -> Result<Response, AwsError> {
    let source = one_value(headers, "x-amz-copy-source")?.ok_or_else(invalid_path)?;
    let (source_bucket, source_key) = copy_source(source)?;
    authorize(session, Action::GetObject, &source_bucket, &source_key)?;
    let (content_type, metadata) = match one_value(headers, "x-amz-metadata-directive")? {
        Some("REPLACE") => (
            one_value(headers, header::CONTENT_TYPE.as_str())?,
            Some(extract_user_metadata(headers)?),
        ),
        None | Some("COPY") => {
            if headers
                .keys()
                .any(|name| name.as_str().starts_with("x-amz-meta-"))
                || headers.contains_key(header::CONTENT_TYPE)
            {
                return Err(invalid_argument(
                    "Metadata replacement requires x-amz-metadata-directive: REPLACE",
                ));
            }
            (None, None)
        }
        _ => return Err(invalid_argument("Invalid metadata directive")),
    };
    let (info, retired) = state
        .storage
        .copy_object(
            &source_bucket,
            &source_key,
            bucket,
            key,
            content_type,
            metadata,
        )
        .await?;
    if let (Some(gc), Some(path)) = (&state.gc, retired) {
        gc.reclaim_path(path);
    }
    Ok(xml_response(StatusCode::OK, copy_object_result_xml(&info)))
}

async fn delete(state: &AppState, bucket: &str, key: &str) -> Result<Response, AwsError> {
    match state.storage.delete_object(bucket, key).await {
        Ok(path) => {
            if let Some(gc) = &state.gc {
                gc.reclaim_path(path);
            }
        }
        // A nonversioned S3 deletion is idempotent when the object is absent.
        Err(err) if err.status == StatusCode::NOT_FOUND && err.detail == "Object not found" => {}
        Err(err) => return Err(err.into()),
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

fn invalid_argument(message: &'static str) -> AwsError {
    AwsError::new(StatusCode::BAD_REQUEST, "InvalidArgument", message)
}

fn invalid_path() -> AwsError {
    AwsError::new(
        StatusCode::BAD_REQUEST,
        "InvalidURI",
        "Invalid S3 bucket or object path",
    )
}

fn unsupported() -> AwsError {
    AwsError::new(
        StatusCode::NOT_IMPLEMENTED,
        "NotImplemented",
        "Unsupported S3 operation or option",
    )
}

fn digest_mismatch() -> AwsError {
    AwsError::new(
        StatusCode::BAD_REQUEST,
        "XAmzContentSHA256Mismatch",
        "The request body does not match the SHA-256 digest",
    )
}

fn no_such_key() -> AwsError {
    AwsError::new(
        StatusCode::NOT_FOUND,
        "NoSuchKey",
        "The specified key does not exist",
    )
}

impl From<ApiError> for AwsError {
    fn from(error: ApiError) -> Self {
        let status = error.status;
        match (status, error.detail.as_str()) {
            (StatusCode::NOT_FOUND, "Bucket not found") => Self::new(
                status,
                "NoSuchBucket",
                "The specified bucket does not exist",
            ),
            (StatusCode::NOT_FOUND, _) => no_such_key(),
            (StatusCode::CONFLICT, "Bucket already exists") => Self::new(
                status,
                "BucketAlreadyExists",
                "The requested bucket already exists",
            ),
            (StatusCode::BAD_REQUEST, "BadDigest") => Self::new(
                status,
                "BadDigest",
                "The request body does not match the supplied checksum",
            ),
            (StatusCode::PRECONDITION_FAILED, _) => {
                Self::new(status, "PreconditionFailed", "A precondition failed")
            }
            (StatusCode::RANGE_NOT_SATISFIABLE, _) => Self::new(
                status,
                "InvalidRange",
                "The requested range cannot be satisfied",
            ),
            (StatusCode::PAYLOAD_TOO_LARGE, _) => Self::new(
                status,
                "EntityTooLarge",
                "The request body exceeds the allowed size",
            ),
            (StatusCode::INSUFFICIENT_STORAGE, _) => {
                Self::new(status, "InsufficientStorage", "Insufficient storage")
            }
            _ if status.is_server_error() => Self::internal(),
            _ => Self::new(
                status,
                "InvalidRequest",
                "The request was rejected by storage",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_object_paths_and_copy_sources() {
        for path in [
            "%2Fallowed/a",
            "allowed/a%2F",
            "allowed/a/",
            "allowed/%2e%2e/b",
            "allowed/%zz",
            "allowed/%00",
        ] {
            assert!(decode_key(path).is_err(), "{path}");
        }
        assert_eq!(
            decode_key("allow/%252F+%3F").ok().as_deref(),
            Some("allow/%2F+?")
        );
        assert_eq!(
            copy_source("/data/allow/%252F%2B%3F").ok(),
            Some(("data".into(), "allow/%2F+?".into()))
        );
        assert!(copy_source("/data/allow/a?versionId=1").is_err());
        assert!(copy_source("/data/allow/a%2F").is_err());
        assert!(copy_source("/data/allow/a  b").is_err());
        assert!(decode_bucket("%733").is_err());
        assert!(decode_bucket("s3-uploads").is_err());
        assert!(decode_bucket("s3backups").is_ok());
    }

    #[test]
    fn crc32_and_semantic_header_validation() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-amz-sdk-checksum-algorithm",
            HeaderValue::from_static("CRC32"),
        );
        assert!(parse_crc32(&headers).is_err());
        headers.insert("x-amz-checksum-crc32", HeaderValue::from_static("8AdzLQ=="));
        assert_eq!(parse_crc32(&headers).ok(), Some(Some(0xf007732d)));
        headers.append("x-amz-checksum-crc32", HeaderValue::from_static("8AdzLQ=="));
        assert!(validate_headers(&headers, Operation::Put).is_err());
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-acl", HeaderValue::from_static("public-read"));
        assert!(validate_headers(&headers, Operation::Put).is_err());
    }

    #[test]
    fn presigned_checksum_fields_are_operation_specific_and_unambiguous() -> Result<(), AwsError> {
        let mut query = HashMap::from([
            ("x-amz-checksum-mode".into(), "ENABLED".into()),
            ("x-amz-checksum-crc32".into(), "8AdzLQ==".into()),
        ]);
        let mut headers = HeaderMap::new();
        apply_query_checksums(&mut query, &mut headers, Operation::Put)?;
        assert_eq!(parse_crc32(&headers).ok(), Some(Some(0xf007732d)));
        assert!(query.contains_key("x-amz-checksum-mode"));
        headers.insert("x-amz-checksum-mode", HeaderValue::from_static("ENABLED"));
        assert!(apply_query_checksums(&mut query, &mut headers, Operation::Read).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn staged_crc32_checks_bytes_and_cleans_up_on_error() -> anyhow::Result<()> {
        let directory =
            std::env::temp_dir().join(format!("alocals3-crc32-{}", uuid::Uuid::new_v4()));
        let bad = stage_upload_with_checksums(
            &directory,
            Body::from("bbb"),
            0,
            None,
            Some(0xf007732d),
            None,
        )
        .await;
        assert!(matches!(bad, Err(ApiError { detail, .. }) if detail == "BadDigest"));
        assert!(std::fs::read_dir(&directory)?.next().is_none());
        let good = stage_upload_with_checksums(
            &directory,
            Body::from("aaa"),
            0,
            None,
            Some(0xf007732d),
            None,
        )
        .await?;
        drop(good);
        std::fs::remove_dir(&directory)?;
        Ok(())
    }
}
