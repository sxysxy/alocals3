[简体中文](README.zh-CN.md)

# alocals3

`alocals3` is a local S3-like object store focused on fast local development and internal workloads.

The current `main` branch is Rust-first:

- Server: pure Rust binary, no Python runtime required.
- Metadata backend: SQLite or PostgreSQL.
- Object payloads: local filesystem with SHA-256 based sharding.
- Python client: wheel package backed by Rust networking through `reqwest`.
- Python target: Python 3.12+ with PyO3 `abi3-py312` limited API.

The project implements an S3-compatible subset, not the full AWS S3 API surface.

## Quick Start

Build and run the Rust server:

```bash
PYO3_NO_PYTHON=1 cargo build --release --no-default-features --features server,server-binary --bin alocals3-server

target/release/alocals3-server \
  --host 127.0.0.1 \
  --port 8000 \
  --database-url "sqlite:///./alocals3.db" \
  --storage-root ./data
```

Background garbage collection is enabled by default. It periodically removes object files that are no longer referenced by the database and removes database records whose files are missing. Candidates must be older than the GC grace period before they are deleted.

```bash
target/release/alocals3-server \
  --gc-interval-secs 300 \
  --gc-grace-secs 300 \
  --gc-start-delay-secs 30
```

Set `--disable-gc` to disable background GC. `--gc-interval-secs 0` and `ALOCALS3_GC_INTERVAL_SECS=0` are equivalent.

Run the reproducible GC correctness suite:

```bash
./examples/gc_correctness.sh
```

It covers orphan files, missing-file records, stale temp files, live/shared object retention, grace-period behavior, GC disable modes, and orphan-path reuse races. Latest local result:

```text
GC correctness and race scenarios passed
orphan_files_deleted=1 missing_records_deleted=1 stale_tmp_files_deleted=1
remaining_objects: grace=1 disable_flag=1 interval_zero=1 race=30
```

Use PostgreSQL instead of SQLite:

```bash
target/release/alocals3-server \
  --host 127.0.0.1 \
  --port 8000 \
  --database-url "postgresql://user:password@127.0.0.1:5432/alocals3" \
  --storage-root ./data
```

Install the Python client from source:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -U pip maturin
python -m pip install -e .
```

## Build Artifacts

Release helper scripts live in [scripts](scripts/README.md):

```bash
# Linux static server plus Python 3.12+ ABI3 wheel
scripts/build-linux-release.sh

# macOS arm64, macOS 11 deployment baseline
scripts/build-macos-release.sh

# Windows 10+ PowerShell
.\scripts\build-windows-release.ps1
```

Linux server builds default to `x86_64-unknown-linux-musl`; Linux wheels default to `manylinux_2_28`. macOS builds default to `aarch64-apple-darwin` with `MACOSX_DEPLOYMENT_TARGET=11.0`.

The wheel is configured as Python 3.12+ ABI3 via PyO3 `abi3-py312`. It is not a `cp312-cp312` wheel unless the ABI3 feature is removed.

Platform wheels include the Rust server executable and install an `alocals3-server` command. Standalone server artifacts are also named `alocals3-server` on Unix-like platforms and `alocals3-server.exe` on Windows.

## Configuration

Server CLI flags:

- `--host`: bind host, default `127.0.0.1`
- `--port`: bind port, default `8000`
- `--database-url`: SQLite or PostgreSQL URL
- `--storage-root`: object payload root directory
- `--log-level`: log level or `tracing_subscriber` filter directive, default `info`
- `--max-upload-size`: maximum upload body size in bytes, enforced while streaming; default `0` means unlimited
- `--max-concurrent-uploads`: maximum number of request bodies concurrently streaming to disk, default `16`
- `--auth-enabled <true|false>`: require legacy Bearer and HMAC credentials, default `false`
- `--service-token`: bearer token for the internal `/s3` API; empty by default
- `--user-auth-secret`: HMAC secret for the read-only `/api/object` API; empty by default
- `--object-auth-cookie`: browser access-token cookie name, default `alocals3-auth-cookie`
- `--sts-config`: JSON configuration file enabling AWS-compatible STS and path-style S3
- `--version`: print server version and author information

Environment variables:

- `ALOCALS3_DATABASE_URL`: default `sqlite:///./alocals3.db`
- `ALOCALS3_STORAGE_ROOT`: default `./data`
- `ALOCALS3_LOG_LEVEL`: default `info`
- `ALOCALS3_MAX_UPLOAD_SIZE`: default `0`
- `ALOCALS3_MAX_CONCURRENT_UPLOADS`: default `16`
- `ALOCALS3_AUTH_ENABLED`: legacy authentication switch, default `false`. The CLI flag takes precedence.
- `ALOCALS3_SERVICE_TOKEN`: bearer token required by `/s3` when authentication is enabled
- `ALOCALS3_USER_AUTH_SECRET`: HMAC secret used to validate Lauraycs access tokens on `/api/object`
- `ALOCALS3_OBJECT_AUTH_COOKIE`: access-token cookie name, default `alocals3-auth-cookie`
- `ALOCALS3_STS_CONFIG`: path to the STS configuration file

### Authentication

The server selects its authentication mode from `--sts-config` and
`--auth-enabled` (or `ALOCALS3_AUTH_ENABLED`).

- With `--auth-enabled true`, `/s3` requires
  `Authorization: Bearer <service-token>`, while
  `/api/object/{bucket}/{key}` requires a valid HMAC user token. Both
  `--service-token` and `--user-auth-secret` are required; the server refuses to
  start if either is empty.
- Without an STS config, `--auth-enabled false` (the default) serves the legacy
  APIs without credentials.
- With an STS config, `--auth-enabled false` selects STS-only mode. The server
  registers the AWS-compatible APIs and leaves the legacy `/s3*`,
  `/api/object/*`, and `/metrics` endpoints disabled by default. Use `--auth-enabled true`
  and both legacy secrets to serve the protected legacy APIs alongside STS.
- `/healthz` and `/readyz` are available in all modes.

The switch and credentials can all be supplied directly on the command line:

```bash
SERVICE_TOKEN="$(openssl rand -hex 32)"
USER_AUTH_SECRET="$(openssl rand -hex 32)"

target/release/alocals3-server \
  --auth-enabled true \
  --service-token "$SERVICE_TOKEN" \
  --user-auth-secret "$USER_AUTH_SECRET" \
  --object-auth-cookie "alocals3-auth-cookie" \
  --database-url "sqlite:///./alocals3.db" \
  --storage-root ./data
```

Environment variables are also supported. For the remaining examples, export
the same values before starting the server and clients:

```bash
export ALOCALS3_AUTH_ENABLED=true
export ALOCALS3_SERVICE_TOKEN="$SERVICE_TOKEN"
export ALOCALS3_USER_AUTH_SECRET="$USER_AUTH_SECRET"
export ALOCALS3_OBJECT_AUTH_COOKIE="alocals3-auth-cookie" # optional
```

Use the protected `/s3` API with curl or the Python client:

```bash
curl -H "Authorization: Bearer ${ALOCALS3_SERVICE_TOKEN}" \
  http://127.0.0.1:8000/s3

# The CLI and Python client also read ALOCALS3_SERVICE_TOKEN automatically.
python -m alocals3.client --endpoint http://127.0.0.1:8000 LIST_BUCKETS
```

```python
from alocals3.client import ALocalS3Client

with ALocalS3Client(
    "http://127.0.0.1:8000",
    service_token="the-same-service-token-as-the-server",
) as client:
    print(client.list_buckets())
```

A user access token has the form `<payload>.<signature>`. `payload` is the
unpadded URL-safe Base64 encoding of
`<username>|<access>|<expires-unix-seconds>|<nonce>`, and `signature` is the
lowercase hex HMAC-SHA256 of the encoded payload using
`ALOCALS3_USER_AUTH_SECRET`. The server requires a non-empty username and nonce,
checks the expiry and signature, and currently carries the `access` field
without interpreting it as an authorization rule. Lauraycs normally issues
this token; the following standalone example shows the exact wire format:

```bash
USER_TOKEN="$(python - <<'PY'
import base64, hashlib, hmac, os, secrets, time

raw = f"demo-user|read|{int(time.time()) + 3600}|{secrets.token_hex(16)}"
payload = base64.urlsafe_b64encode(raw.encode()).rstrip(b"=").decode()
signature = hmac.new(
    os.environ["ALOCALS3_USER_AUTH_SECRET"].encode(),
    payload.encode(),
    hashlib.sha256,
).hexdigest()
print(f"{payload}.{signature}")
PY
)"

curl -H "Authorization: Bearer ${USER_TOKEN}" \
  http://127.0.0.1:8000/api/object/demo/file.bin
```

Browsers may send the same token in the cookie configured by
`ALOCALS3_OBJECT_AUTH_COOKIE`; for example,
`Cookie: alocals3-auth-cookie=<user-token>`. A Bearer header takes precedence
when both are present. Amazon S3 does not define an authentication cookie name;
its SigV4 authentication uses the `Authorization` header, query parameters, or
browser POST fields. `alocals3-auth-cookie` is therefore an alocals3-specific
name, not an `x-amz-*` protocol field. CloudFront signed-cookie names are not
used because CloudFront's three-cookie signature format is a different protocol.

To disable authentication explicitly, restart with the CLI switch set to
`false` (this overrides `ALOCALS3_AUTH_ENABLED=true`):

```bash
target/release/alocals3-server \
  --auth-enabled false \
  --database-url "sqlite:///./alocals3.db" \
  --storage-root ./data
```

Run an unauthenticated deployment only on a trusted development machine.

Database URL examples:

- SQLite: `sqlite:///./alocals3.db`
- PostgreSQL: `postgresql://user:password@127.0.0.1:5432/alocals3`

Use an absolute SQLite path in scripts and services to avoid accidentally writing to different database files from different working directories. PostgreSQL is recommended for sustained concurrent workloads.

Logging is written to stderr. Common levels are `debug`, `info`, `warn`, and `error`; full `EnvFilter` directives such as `warn,alocals3_server=debug` are also accepted.

PUT request bodies are streamed to temporary files while MD5 and SHA-256 are calculated incrementally, so memory use does not grow with object size. Completed uploads are synced and atomically moved into the content-addressed blob layout before metadata is committed. `--max-concurrent-uploads` bounds active upload streams, and `--max-upload-size` is enforced for both fixed-length and chunked requests.

### Temporary S3 credentials with STS

The Web Service authenticates its users and builds a session policy from their
project permissions. It calls `AssumeRole` using a dedicated service account and
returns the temporary credentials and S3 endpoint to the authorized client.
Object operations go directly from the client to alocals3.

Start the server with `--sts-config /path/to/sts.json` for STS-only mode.
Pass `--auth-enabled false` if `ALOCALS3_AUTH_ENABLED` is already set to `true`.
Restrict access to the configuration file and use HTTPS outside
local development. Generate `session_signing_key` as 32 random bytes encoded
with unpadded base64url, and generate a separate random service-account secret
of 32–128 printable ASCII characters. Keep both out of source control. The Web
Service needs only its service-account access key and secret.

```json
{
  "region": "us-east-1",
  "session_signing_key": "<base64url of 32 random bytes>",
  "service_accounts": [
    {
      "access_key_id": "AKIAEXAMPLE012345678",
      "secret_access_key": "<independently generated secret>"
    }
  ],
  "roles": [
    {
      "arn": "arn:aws:iam::123456789012:role/storage-broker",
      "trusted_access_key_ids": ["AKIAEXAMPLE012345678"],
      "max_session_duration": 3600,
      "policy": {
        "Version": "2012-10-17",
        "Statement": [
          {
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
            "Resource": "arn:aws:s3:::simulation/projects/*"
          },
          {
            "Effect": "Allow",
            "Action": "s3:ListBucket",
            "Resource": "arn:aws:s3:::simulation",
            "Condition": {"StringLike": {"s3:prefix": "projects/*"}}
          }
        ]
      }
    }
  ]
}
```

In the Web Service, derive the project prefix and actions from authenticated
business permissions. Return only `result["Credentials"]` and the endpoint
and region the client should use.

```python
import json
import os

import boto3
from botocore.config import Config

endpoint = "https://s3.example.com"
region = "us-east-1"
sts = boto3.client(
    "sts", endpoint_url=endpoint, region_name=region,
    aws_access_key_id=os.environ["WEB_STS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["WEB_STS_SECRET_ACCESS_KEY"],
)
# This scope is derived by the Web Service after authorizing the current user.
policy = {"Version": "2012-10-17", "Statement": [{
    "Effect": "Allow",
    "Action": ["s3:GetObject", "s3:PutObject"],
    "Resource": "arn:aws:s3:::simulation/projects/project-123/*",
}]}
result = sts.assume_role(
    RoleArn="arn:aws:iam::123456789012:role/storage-broker",
    RoleSessionName="project-123",
    DurationSeconds=900,
    Policy=json.dumps(policy),
)

# In the API client, use the temporary credentials returned by the Web Service.
credentials = result["Credentials"]
s3 = boto3.client(
    "s3", endpoint_url=endpoint, region_name=region,
    aws_access_key_id=credentials["AccessKeyId"],
    aws_secret_access_key=credentials["SecretAccessKey"],
    aws_session_token=credentials["SessionToken"],
    config=Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
    ),
)
s3.put_object(Bucket="simulation", Key="projects/project-123/result.bin", Body=b"result")
```

For a fresh deployment, give a provisioning role `s3:CreateBucket` on the exact
bucket ARN, such as `arn:aws:s3:::simulation`. Use credentials from that role to
call `s3.create_bucket(Bucket="simulation")` in `us-east-1`. For another region,
pass `CreateBucketConfiguration={"LocationConstraint": region}` matching the
configured region. Keep this permission out of object-access sessions.

- STS accepts SigV4-signed AWS Query `POST /` for `AssumeRole` with version
  `2011-06-15`. Role ARNs are local configuration identifiers. The duration
  must be 900 seconds or more and within the role limit, which defaults to 3600
  and can be set up to 43200. The requested duration defaults to 3600 seconds
  or the role limit, whichever is lower. The optional inline policy is limited
  to 2048 UTF-8 bytes.
- A request must be allowed by the role policy and by the inline policy when
  one was supplied. Deny takes precedence in each policy. Both use version
  `2012-10-17`, a statement or statement array, and named actions
  `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`, and
  `s3:CreateBucket`.
  Use an exact bucket ARN and exact object keys or a final `*` for an object
  prefix. For `ListBucket`, use the bucket ARN and optionally one
  `StringEquals` or `StringLike` condition on `s3:prefix`. `StringLike` supports
  literals and a final `*`. A list Deny blocks intersecting prefixes, including
  parent prefixes that could expose denied names. Unsupported policy constructs
  and STS parameters are rejected, including action wildcards, policy variables,
  `Not*`, principals, other conditions, managed policy ARNs, external IDs,
  tags, and MFA parameters.
- A trusted runtime role can explicitly enable `internal_service_access` for
  alocals3's internal JSON, multipart, and administrative protocols. In STS-only
  mode those routes require header-signed service sessions. Internal service
  access is an administrative grant independent of S3 policies, so internal
  roles reject inline policies and should have dedicated trusted accounts.
  The bundled native SDK selects STS with `ALOCALS3_STS_ACCESS_KEY_ID`,
  `ALOCALS3_STS_SECRET_ACCESS_KEY`, `ALOCALS3_STS_ROLE_ARN`, and
  `ALOCALS3_STS_REGION`. Keep the browser's read-only signer on a separate role.
- Path-style S3 supports `GetObject` (including ranges), `HeadObject`,
  `PutObject`, `DeleteObject`, `CopyObject`, `ListObjectsV2`, and `CreateBucket`.
  Copies require `GetObject` on the source and `PutObject` on the destination.
  The session token is required in SigV4 headers or the presigned URL, and
  presigned access ends when the session expires. Temporary credentials cannot
  assume roles or authenticate to the legacy APIs.
- This endpoint accepts ordinary uploads with `put_object`, including streamed
  bodies with a known length. It rejects AWS chunked/trailer uploads and S3
  operations outside the supported set, including multipart uploads, bucket
  deletion, versioning, ACLs, tagging, and multi-object delete.
  boto3's `upload_file` can switch to multipart automatically. Set path-style
  addressing in SDKs and keep the signed host, URI, and query intact if using a
  reverse proxy. The names `s3`, `s3-admin`, `s3-multipart`, `s3-uploads`,
  `api`, `healthz`, `readyz`, and `metrics` are reserved for server routes.
- Replicas that serve the same credentials need the same STS configuration and
  synchronized clocks. Sessions survive restarts with that configuration.
  Rotating the signing key or issuer secret, removing issuer trust, or editing
  the role's policy invalidates affected sessions once all replicas have
  restarted with the new configuration. Individual Web Service permission
  changes take effect on the next issuance. Existing sessions last until
  expiration unless invalidated by a configuration change.

See the AWS references for [AssumeRole](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html)
and [SigV4 presigned requests](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-query-string-auth.html).

## Storage Layout

- Bucket and object metadata is stored in SQLite or PostgreSQL.
- Object bytes are stored on local disk.
- Blob paths are content-addressed and sharded:
  - `sha256(<object bytes>) = <digest>`
  - `{storage_root}/objects/{digest[:2]}/{digest[2:4]}/{digest}`

Object keys, bucket names, prefixes, delimiters, and continuation tokens are UTF-8 text. Client path parameters are UTF-8 percent-encoded automatically; pass raw strings such as `logs/data.txt` or `logs/数据.txt`, not pre-encoded URL fragments.

## HTTP API

- `GET /healthz`: health check
- `GET /s3`: list buckets
- `PUT /s3/{bucket}`: create bucket
- `DELETE /s3/{bucket}`: delete empty bucket
- `GET /s3/{bucket}/objects`: list objects
- `GET /s3/{bucket}?list-type=2`: S3-style ListObjectsV2
- `PUT /s3/{bucket}/{key}`: upload object
- `GET /s3/{bucket}/{key}`: download object
- `HEAD /s3/{bucket}/{key}`: object metadata
- `DELETE /s3/{bucket}/{key}`: delete object
- `GET|HEAD /api/object/{bucket}/{key}`: authenticated, read-only browser object access

Supported object features:

- `ETag` is the MD5 hex digest of the object body.
- `GET` streams object data from disk in 1 MiB chunks. The server does not
  buffer the complete object, and dropping a disconnected client's response
  also drops its file stream.
- Range requests seek directly to the requested offset and stream only the
  selected byte count.
- `Range` requests return `206` or `416`.
- `If-None-Match` and `If-Match` are supported for `PUT`.
- `Content-MD5` is validated on `PUT`.
- `If-None-Match` is supported for `GET` and `HEAD`.
- Object responses use `private, no-cache` with ETag revalidation and return
  `304` when unchanged. This permits private browser caching without treating a
  mutable bucket/key path as a permanent object identity.
- `/api/object` redirects an unversioned path to
  `/api/object/{bucket}/{key}?version={etag}` with `private, no-store`. A request
  whose version matches the current object receives
  `private, max-age=31536000, immutable`; a missing or stale version redirects
  to the current version. The query string is part of the browser cache key, so
  overwriting an object produces a new cache entry instead of reusing stale
  bytes. `private` prevents shared-proxy caching of authenticated objects, and
  `Vary: Authorization, Cookie` separates private cache entries by credential.

Clients upgrading from a release that cached the path-only URL as `immutable`
should change the requested URL once (for example, append `?cache-version=2`)
or clear the old browser cache. An already-cached immutable response cannot be
revoked by new server headers; the changed URL reaches the server and is then
redirected to the canonical `?version={etag}` URL.

The browser-facing endpoint normally uses the same streaming path. Only
`*/3dtiles/tileset.json` and `*/terrain/layer.json` are buffered because their
legacy compatibility fields may be rewritten; this buffer is capped at 16 MiB.

`PUT /s3/{bucket}/{key}` returns:

- `201`: new object created
- `200`: existing object overwritten
- `400`: invalid `Content-MD5`
- `412`: conditional request failed

## Client Usage

The Python runtime dependency list is intentionally empty. HTTP networking is implemented in Rust, not `httpx`.

```python
import asyncio
from pathlib import Path

from alocals3.client import ALocalS3Client, ALocalS3ClientAsync

with ALocalS3Client(
    "http://127.0.0.1:8000",
    disable_proxy=True,
    service_token="the-internal-service-token",
) as client:
    client.create_bucket("demo")
    info = client.put_object("demo", "logs/数据.txt", Path("data.txt"))
    print(info["etag"])
    copied = client.copy_object(
        "demo", "logs/数据.txt", "demo", "logs/copied.txt",
        metadata={"foo": "bar"},
    )

    data, headers = client.get_object_range("demo", "logs/数据.txt", "bytes=0-99")
    print(len(data), headers.get("content-range"))

    with client.open("s3://demo/logs/数据.txt", "r") as f:
        print(f.read())

    with client.open("s3://demo/logs/from-open.txt", "wb") as f:
        f.write(b"hello from file-like API\n")

    client.get_object_to_file("demo", "logs/数据.txt", Path("copy.txt"))


async def main() -> None:
    async with ALocalS3ClientAsync("http://127.0.0.1:8000", disable_proxy=True) as client:
        print(await client.list_buckets())
        async with client.open("s3://demo/logs/from-async-open.txt", "wb") as f:
            await f.write(b"hello from async file-like API\n")
        async with client.open("s3://demo/logs/from-async-open.txt", "rb") as f:
            print(await f.read())


asyncio.run(main())
```

CLI:

```bash
python -m alocals3.client --endpoint http://127.0.0.1:8000 CREATE_BUCKET demo
python -m alocals3.client --endpoint http://127.0.0.1:8000 PUT demo file.bin ./file.bin
python -m alocals3.client --endpoint http://127.0.0.1:8000 COPY demo file.bin demo copy.bin --metadata foo=bar
python -m alocals3.client --endpoint http://127.0.0.1:8000 GET demo file.bin ./copy.bin
python -m alocals3.client --endpoint http://127.0.0.1:8000 LIST_OBJECTS_V2 demo --prefix logs/ --delimiter /
```

`CopyObject` is also available through the S3-compatible `PUT` form using
`x-amz-copy-source`. It reuses the source content-addressed blob, so it performs
no object-byte copy and remains O(1) with respect to object size. User metadata
headers (`x-amz-meta-*`) are persisted; use `x-amz-metadata-directive: REPLACE`
to replace metadata during a copy (the default is `COPY`).

## Migrate SQLite to PostgreSQL

Stop writers or take a SQLite snapshot first, then run:

```bash
alocals3-migrate2pg \
  --source sqlite:///./alocals3.db \
  --target postgresql://user:password@127.0.0.1:5432/alocals3
```

The command migrates metadata only. Keep the same `--storage-root` (or move the
storage directory separately), because object blobs are referenced by relative
content-addressed paths. The migration is idempotent and commits all migrated
bucket/object rows in one PostgreSQL transaction.

Set `disable_proxy=True` or pass `--disable-proxy` to ignore proxy environment variables such as `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, and `NO_PROXY`.

`client.open()` is file-like but not an in-memory object wrapper:

- Read modes (`"rb"` / `"r"`) create a Rust-backed streaming HTTP reader. `open()` sends the request and reads response headers, but object bytes are pulled from the network when the returned file object's `read()` path runs.
- Write modes (`"wb"` / `"w"`) spool writes to a Rust-owned temporary file. The HTTP `PUT` is sent when the file is closed or the `with` block exits successfully. If the `with` block exits with an exception, the upload is discarded.
- `cache_path=` is best-effort and is populated as bytes pass through the file-like object; cache write failures do not fail the network operation.
- `ALocalS3ClientAsync` is backed by native Tokio/reqwest futures exposed through PyO3; it does not dispatch the synchronous client through `asyncio.to_thread()`. Its `open()` method returns an async file-like object for `async with` with awaitable `read()`, `readline()`, `readinto()`, `write()`, `flush()`, `close()`, and `discard()` methods.

Benchmark the Python file-like API with a large object:

```bash
./examples/benchmark_file_like.sh
```

Validate stream multiplexing and Range-based resume reads:

```bash
./examples/benchmark_stream_multiplex.sh
```

Stress the native async client itself:

```bash
python examples/bench_async_client.py --duration 30 --concurrency 50 --disable-proxy
```

The current file-like API supports resume reads through `range_header="bytes=N-"`. Upload resume is not implemented yet; write modes spool to a Rust-owned temporary file and use one HTTP `PUT` on close.

## Curl Examples

```bash
curl -i -X PUT http://127.0.0.1:8000/s3/demo
curl -i -X PUT --data-binary @file.bin http://127.0.0.1:8000/s3/demo/file.bin
curl -i http://127.0.0.1:8000/s3/demo/file.bin
curl -i -H "Range: bytes=0-99" http://127.0.0.1:8000/s3/demo/file.bin
curl -sS "http://127.0.0.1:8000/s3/demo?list-type=2&prefix=logs/&delimiter=/&max-keys=100"
```

Conditional PUT:

```bash
curl -i -X PUT -H "If-None-Match: *" --data-binary @file.bin \
  http://127.0.0.1:8000/s3/demo/file.bin

curl -i -X PUT -H 'If-Match: "d41d8cd98f00b204e9800998ecf8427e"' --data-binary @file.bin \
  http://127.0.0.1:8000/s3/demo/file.bin

MD5_B64=$(openssl md5 -binary file.bin | openssl base64)
curl -i -X PUT -H "Content-MD5: ${MD5_B64}" --data-binary @file.bin \
  http://127.0.0.1:8000/s3/demo/file.bin
```

## Consistency Notes

- Object bytes are written through a temporary file and atomic rename.
- Metadata updates are committed through the selected database backend.
- This is not a single distributed transaction across database and filesystem.
- Under process or machine failure, orphan blob files may exist. The Python package no longer ships an alternate storage backend or Python server path; operational cleanup should be handled outside the request path.

## Updates

[updates.md](updates.md)

## License

[The MIT License](LICENSE)

### Async object metadata (HEAD)

```python
headers = await client.head_object("my-bucket", "folder/object.arrow")
size = int(headers["content-length"])
etag = headers["etag"]
```

`ALocalS3ClientAsync.head_object` returns lowercase HTTP response headers,
including object size, ETag, last-modified, content-type and custom
`x-amz-meta-*` fields. It uses the native async connection pool, authentication,
proxy and timeout settings, without downloading the body or listing the bucket.
Empty objects return `content-length: 0`. HTTP failures raise `RuntimeError`
with the existing `ALOCALS3_HTTP_STATUS:<code>` marker, including 404.

### Multipart uploads

Both `ALocalS3Client` and the native `ALocalS3ClientAsync` support
`create_multipart_upload`, `upload_part`, `list_parts`,
`complete_multipart_upload`, and `abort_multipart_upload`.

```python
upload = await client.create_multipart_upload("bucket", "result.arrow")
upload_id = upload["upload_id"]  # persist this to resume after restart
first = await client.upload_part(upload_id, 1, b"first batch")
second = await client.upload_part(upload_id, 2, b"second batch")
result = await client.complete_multipart_upload(upload_id, [first, second])
await client.abort_multipart_upload(upload_id)  # release receipt; object stays
```

Unpublished sessions/parts use separate `pending_uploads` and
`pending_upload_parts` tables. No upload-state columns are added to `objects`.
Completion validates every part, assembles with bounded memory, then atomically
publishes the object, deletes pending records, and writes a retry receipt in
`completed_uploads`. Failed transactions preserve the old object and pending
parts. Identical completion retries return the original receipt without
replacing newer object versions. Database connections are not held during
upload reception or file assembly.

Part numbers must be consecutive from 1 and the completion manifest must match
all stored parts and their ETags. Re-uploading a number replaces that part;
different parts may upload concurrently. Sessions survive server restarts.
There is no minimum part size, 16 MiB limit, or policy limit on part count;
an explicitly configured server `max_upload_size` also applies to aggregate
size (default 0: unlimited). Pending sessions are retained until explicitly
aborted unless optional idle cleanup is enabled; persist upload IDs and abort abandoned uploads. An empty manifest can
publish an empty object. Both SQLite and PostgreSQL are supported; new tables
are created on server startup. Filesystem locks coordinate servers sharing
the same storage directory; building requires Rust 1.89+.

This is an alocals3 JSON protocol, not the AWS XML multipart API:
`POST /s3-multipart/<bucket>/<key>`, `PUT /s3-uploads/<id>/<part_number>`,
and GET/POST/DELETE on `/s3-uploads/<id>` for list/complete/abort respectively.
All endpoints require the usual service credentials. Update **both** server
and client builds before using this API.

Run `python tests/test_multipart.py` after building/installing. Tests create
an isolated SQLite database by default. Set `ALOCALS3_TEST_POSTGRES_URL` to use
an isolated temporary PostgreSQL schema instead (requires psycopg for tests).

`GET /healthz` returns `status`, `system` (default `alocals3`) and `module: "alocals3"`. Embedding applications may set `--health-system` / `ALOCALS3_HEALTH_SYSTEM` to their public system identity. This is identification, not authentication.


## 0.10.0: conditional writes, maintenance, and resumable downloads

PUT and multipart completion now check `If-Match` / `If-None-Match` in the same
short database transaction that publishes the object. Copy, deletion and GC
metadata removal participate in bucket write coordination across server processes.
Uploads and assembly happen outside SQL transactions. Failed conditions return
412 without changing the object; write conditions use strong ETags. GET/HEAD also
support `If-Match`. Completed multipart retries return their original receipt,
including when a precondition would no longer match.

```python
await client.put_object_bytes("bucket", "manifest.json", b"{}", if_none_match="*")
headers = await client.head_object("bucket", "manifest.json")
await client.put_object_bytes("bucket", "manifest.json", b'{"done":true}', if_match=headers["etag"])
await client.complete_multipart_upload(upload_id, parts, if_none_match="*")
```

ListObjectsV2 uses bounded SQL range queries and fixes skipped objects and repeated
common prefixes across pages. `max-keys=0` returns an empty page. Tokens are opaque
and bound to the bucket, prefix and delimiter. Restart listings after upgrading;
old tokens are not accepted. Listings do not provide a snapshot across pages.

List and cancel incomplete uploads with either client (remove `await` for sync):

```python
page = await client.list_multipart_uploads("bucket", limit=100)
# Next page: continuation_token=page["next_continuation_token"]
# Each upload includes upload_id, key, size, part_count and last_activity.
result = await client.abort_multipart_uploads([u["upload_id"] for u in page["uploads"]])
# result["results"] contains upload_id/status; at most 100 IDs per batch.
```

HTTP endpoints are `GET /s3-uploads?bucket=<name>&limit=100&continuation_token=<token>`
and `POST /s3-uploads/abort` with `{"upload_ids":["..."]}`. Both require the service
credential when authentication is enabled. Listings include only incomplete
sessions and bytes from committed parts, excluding in-flight temporary data.
Completed receipts can still be explicitly aborted by ID without deleting objects.

Automatic cleanup is **disabled by default**. Opt in with
`--multipart-idle-secs 604800 --multipart-cleanup-interval-secs 60` to expire idle
incomplete sessions after seven days, checking once a minute. Environment variables:
`ALOCALS3_MULTIPART_IDLE_SECS` (default 0) and
`ALOCALS3_MULTIPART_CLEANUP_INTERVAL_SECS` (default 60, effective minimum 1).
Part receive start and completion refresh activity; cross-process locks protect
receivers, admission waits and assembly. Legacy sessions become eligible after
their next part upload. Completed receipts are never automatically expired.

Read-only inspection runs without starting HTTP or GC or applying migrations:

```bash
alocals3-server --database-url sqlite:///./alocals3.db --storage-root ./data --verify
alocals3-server --database-url sqlite:///./alocals3.db --storage-root ./data --verify-full
```

Both SQLite and PostgreSQL are supported. Quick mode checks file existence and
length; full mode also checks SHA-256 content addresses and MD5 ETags in bounded
chunks. JSON stdout contains `checked_objects`, `full`, and `issues` with
bucket/key/file_path/problem. Exit status is 0 when clean and 1 when issues exist.
No records or files are repaired or removed. Pause writers for a stable audit;
concurrent overwrites/GC can affect an online inspection.

### 0.11.4: acknowledged asynchronous download cancellation

For `ALocalS3ClientAsync.get_object_to_file()` and `get_object()`, awaiting a
cancelled task now waits for the downloader to finish its current filesystem
operations and release its handles and destination lock. Network waits are
interrupted; it does not finish downloading the remaining object. Repeated
cancellation preserves this cleanup and the original `CancelledError`.

Resumable partials remain by default. After cancellation has been acknowledged,
an owner may safely remove its private download directory or start a new resume.
Keep shared destination lock files in place for cross-process coordination.
Cancellation racing the final atomic rename can leave a complete new target;
the guarantee is that no downloader file I/O remains after acknowledgment.
`supports_download_cancellation_drain` identifies this client capability.

File downloads now stream into a sibling partial file, pin the HEAD ETag with
`If-Match`, resume interrupted transfers using Range, validate length and MD5 ETag,
and atomically replace the destination on success:

```python
await client.get_object_to_file("bucket", "large.bin", Path("large.bin"), resume=True, max_retries=3)
```

Sync clients accept the same options. A matching partial resumes across calls;
changed URL, ETag or size triggers a restart. Errors preserve the previous output.
Use `resume=False` to discard a partial, including after a checksum failure.
Partial/state files use `.alocals3.part` and `.alocals3.json` suffixes next to the
output; `.alocals3.lock` remains on disk to coordinate concurrent processes and its
OS lock is released on exit. Explicit Range downloads stream and replace atomically
but do not resume or validate the full-object digest. Upgrade client and server together.

## 0.11.0: bulk deletion, expiration, capacity and monitoring

Both Python clients support the following methods (remove `await` for sync):

```python
# Iterables are sent in batches of 1000 keys, each using one SQL transaction
# and set-based SELECT/DELETE, rather than a request or commit per object.
result = await client.delete_objects("bucket", keys, quiet=True)
print(result["deleted_count"], result["errors"])
# Entries may also be {"key": "tmp/result", "if_match": expected_etag}.

# Save disabled rules, preview their effect, then enable them.
rules = [{"id": "temp", "prefix": "tmp/", "expire_after_secs": 604800, "enabled": False}]
await client.set_lifecycle("bucket", rules)
page = await client.preview_expiration("bucket", include_disabled=True)
# Further pages: after_id=page["next_after_id"], include_disabled=True.
rules[0]["enabled"] = True
await client.set_lifecycle("bucket", rules)

await client.set_bucket_quota("bucket", 10 * 1024**3)  # 0 disables
print(await client.bucket_usage("bucket"))
print(await client.storage_stats())
print(await client.metrics())
print(await client.ready())
```

Bulk responses contain `deleted`, `errors`, `deleted_count` and `success_count`.
Missing keys succeed idempotently; `deleted_count` counts actual removed rows,
while `success_count` includes missing keys. Non-quiet successes contain key/existed;
errors contain key/status/error. Invalid keys or mismatched ETags do not prevent
other valid entries in the batch from succeeding. Database errors roll back the
batch; earlier successful batches remain committed if a later client request fails.
Blob reclamation runs in the background, respects GC grace and shared references,
and is disabled by `--disable-gc`.

Expiration rules are persisted per bucket. Each has a unique nonempty id, literal
prefix (empty matches all), retention of 1 second to 100 years, and enabled flag
(default true). Up to 100 rules are accepted. Any matching enabled rule may expire
an object. Retention starts at the last publication/overwrite, including copies and
multipart completion; reads do not refresh it. Rules apply to existing objects too.
`get_lifecycle`, `set_lifecycle` and `clear_lifecycle` inspect, replace and clear rules.
Previews are read-only, include enabled rules by default, and can include disabled
rules explicitly. Paging uses `next_after_id`; it is not a cross-page snapshot.

The default sweep interval is 60 seconds. Set `--lifecycle-interval-secs` /
`ALOCALS3_LIFECYCLE_INTERVAL_SECS` to 0 to pause automatic expiration while retaining
configuration/preview access. No objects expire without configured rules. Each sweep
processes up to 10000 expired objects per bucket in bounded transactions; subsequent
sweeps catch up. Expiration is asynchronous: objects remain readable until removed.
A bucket write transaction protects selection/deletion against concurrent overwrites.
Disabling rules does not recover previously deleted objects.

Bucket usage returns object_count/logical_bytes/max_bytes/pending_part_bytes. Quotas
are unlimited by default and count published logical bytes per key, including each
reference to a deduplicated blob. Pending parts are separate from published quota
and remain subject to disk protection. Transactional database triggers maintain
counts without a per-write bucket scan and enforce quotas on PUT, overwrite, copy
and multipart publication. Violations return 507 and roll back publication/counters.
Shrinking objects and deleting data remain possible after lowering a quota below usage.

`--min-free-bytes` / `ALOCALS3_MIN_FREE_BYTES` defaults to 256 MiB (0 disables).
Upload reception, part reception and assembly coordinate chunk writes across
processes sharing the storage root, checking the free-space floor before writing.
Assembly requires temporary space in addition to its existing parts; failure preserves
retriable parts. Use consistent reserve settings across processes. Other programs
can still consume the same disk. Physical bytes are not the same as logical quota:
orphan blobs, temporary files and uncollected deletions still occupy disk.

On first upgrade, usage/lifecycle tables, indexes and accounting triggers are added;
existing metadata is read to initialize counters. PostgreSQL briefly blocks object
writes while installing triggers.

HTTP endpoints use the alocals3 JSON protocol and service authentication:

| Endpoint | Body / result |
| --- | --- |
| `POST /s3-admin/{bucket}/delete` | `{"objects":["key",{"key":"other","if_match":"etag"}],"quiet":true}`; up to 1000 entries |
| `GET/PUT/DELETE /s3-admin/{bucket}/lifecycle` | PUT `{"rules":[...]}` |
| `POST /s3-admin/{bucket}/lifecycle/preview?limit=100&after_id=0&include_disabled=true` | objects, is_truncated, next_after_id |
| `GET/PUT /s3-admin/{bucket}/usage` | PUT `{"max_bytes":10737418240}` |
| `GET /s3-admin/stats` | Immediate global usage, pending bytes, filesystem space and sample timestamp |
| `GET /metrics` | Prometheus text; Bearer service credential when authentication is enabled |
| `GET /readyz` | Public DB/free-space readiness; 503 when unavailable |

`/healthz` retains its public liveness/identity behavior even when low space prevents
uploads. Every HTTP response includes `x-request-id`. Metrics include request counts,
response-header latency histograms, actual streaming body bytes, pending-header
requests, bulk/expiration counters and storage gauges. Labels use method, matched
route template and status, never object keys or credentials. Header latency does not
measure complete large-file transfer time.

Storage gauges are cached every 15 seconds (`--metrics-interval-secs` /
`ALOCALS3_METRICS_INTERVAL_SECS`, effective minimum 1); `storage_stats()` refreshes
immediately. Filesystem capacity/free bytes cover the whole filesystem, including
other applications. Request counters belong to the current process and reset on
restart; do not sum shared-storage gauges across server processes.
