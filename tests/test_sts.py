"""Boto3 integration tests against the isolated Rust server.

Build with cargo build --features server --bin alocals3-server.
Install boto3 and pytest, then run python -m pytest tests/test_sts.py.
"""

import base64
from contextlib import contextmanager
import datetime
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import time
from urllib.error import HTTPError
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit
from urllib.request import Request, urlopen

import pytest

boto3 = pytest.importorskip("boto3")
from botocore.auth import S3SigV4Auth, SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

SERVER = Path(os.environ.get(
    "ALOCALS3_TEST_SERVER",
    Path(__file__).resolve().parents[1] / "target/debug/alocals3-server",
))
REGION = "us-east-1"
ROLE = "arn:aws:iam::123456789012:role/web/storage-broker"
OTHER_ROLE = "arn:aws:iam::123456789012:role/other"
PROVISION_ROLE = "arn:aws:iam::123456789012:role/storage-provisioner"
ISSUER = "AKIATEST000000000001"
ISSUER_SECRET = "TestOnlyServiceAccountSecret000000000000"
OTHER_ISSUER = "AKIATEST000000000002"
OTHER_SECRET = "TestOnlyServiceAccountSecret000000000002"
BUCKET = "simulation"
PREFIX = "projects/a/"
KEY = PREFIX + "resources + %2F 数据.txt"
OBJECT_ACTIONS = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]


def policy(prefix=PREFIX, *, actions=None, list_prefix=False):
    object_rule = {
        "Effect": "Allow",
        "Action": actions or OBJECT_ACTIONS,
        "Resource": f"arn:aws:s3:::{BUCKET}/{prefix}*",
    }
    list_rule = {
        "Effect": "Allow",
        "Action": "s3:ListBucket",
        "Resource": f"arn:aws:s3:::{BUCKET}",
    }
    if list_prefix:
        list_rule["Condition"] = {"StringLike": {"s3:prefix": prefix + "*"}}
    return {"Version": "2012-10-17", "Statement": [object_rule, list_rule]}


@contextmanager
def start_server(tmp_path, *, legacy_auth, region=REGION):
    if not SERVER.is_file():
        pytest.skip("build alocals3-server with --features server")
    config_path = tmp_path / "sts.json"
    config_path.write_text(json.dumps({
        "region": region,
        "session_signing_key": base64.urlsafe_b64encode(bytes(range(32))).decode().rstrip("="),
        "service_accounts": [
            {"access_key_id": ISSUER, "secret_access_key": ISSUER_SECRET},
            {"access_key_id": OTHER_ISSUER, "secret_access_key": OTHER_SECRET},
        ],
        "roles": [
            {"arn": ROLE, "trusted_access_key_ids": [ISSUER],
             "max_session_duration": 900, "policy": policy(list_prefix=True)},
            {"arn": OTHER_ROLE, "trusted_access_key_ids": [OTHER_ISSUER], "policy": policy()},
            {"arn": PROVISION_ROLE, "trusted_access_key_ids": [ISSUER],
             "policy": {"Version": "2012-10-17", "Statement": {
                 "Effect": "Allow", "Action": "s3:CreateBucket",
                 "Resource": f"arn:aws:s3:::{BUCKET}",
             }}},
        ],
    }))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    address = f"http://127.0.0.1:{port}"
    args = [
        str(SERVER), "--port", str(port),
        "--database-url", f"sqlite:///{tmp_path / 'db.sqlite'}",
        "--storage-root", str(tmp_path / "objects"),
        "--disable-gc", "--min-free-bytes", "0",
        "--sts-config", str(config_path),
    ]
    if legacy_auth is not None:
        args.extend(["--auth-enabled", legacy_auth])
    if legacy_auth == "true":
        args.extend(["--service-token", "legacy-sts-regression-token",
                     "--user-auth-secret", "legacy-sts-regression-hmac"])
    env = os.environ.copy()
    for key in ("ALOCALS3_AUTH_ENABLED", "ALOCALS3_SERVICE_TOKEN", "ALOCALS3_USER_AUTH_SECRET"):
        env.pop(key, None)
    with (tmp_path / "server.log").open("w+") as log:
        process = subprocess.Popen(args, env=env, stdout=log, stderr=log)
        try:
            for _ in range(100):
                if process.poll() is not None:
                    break
                try:
                    with urlopen(address + "/healthz", timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                pytest.fail("alocals3-server did not start")
            if process.poll() is not None:
                log.seek(0)
                pytest.fail(log.read())
            yield address
        finally:
            process.terminate()
            process.wait(timeout=10)


@pytest.fixture
def endpoint(tmp_path):
    with start_server(tmp_path, legacy_auth="true") as address:
        legacy_put(address, f"/s3/{BUCKET}")
        legacy_put(address, f"/s3/{BUCKET}/projects/b/private.txt", b"private")
        yield address


def legacy_put(endpoint, path, body=b""):
    request = Request(endpoint + path, data=body, method="PUT",
                      headers={"Authorization": "Bearer legacy-sts-regression-token"})
    with urlopen(request, timeout=5) as response:
        return response.read()


def client(endpoint, service, *, access_key=ISSUER, secret=ISSUER_SECRET, token=None, region=REGION):
    return boto3.client(
        service, endpoint_url=endpoint, region_name=region,
        aws_access_key_id=access_key, aws_secret_access_key=secret, aws_session_token=token,
        config=Config(
            signature_version="s3v4" if service == "s3" else "v4",
            s3={"addressing_style": "path"},
            retries={"total_max_attempts": 1}, proxies={},
        ),
    )


def assume(sts, **params):
    return sts.assume_role(RoleArn=ROLE, RoleSessionName="project-a", **params)


def s3_client(endpoint, credentials, *, token=None, secret=None, region=REGION):
    return client(endpoint, "s3", access_key=credentials["AccessKeyId"],
                  secret=secret or credentials["SecretAccessKey"],
                  token=credentials["SessionToken"] if token is None else token, region=region)


def result_code(fn, *args, **kwargs):
    with pytest.raises(ClientError) as error:
        fn(*args, **kwargs)
    return error.value.response["Error"]["Code"]


def test_boto3_assume_role_and_direct_s3(endpoint):
    sts = client(endpoint, "sts")
    result = assume(sts, Policy=json.dumps(policy(list_prefix=True)), DurationSeconds=900)
    assert result["AssumedRoleUser"]["Arn"] == (
        "arn:aws:sts::123456789012:assumed-role/storage-broker/project-a"
    )
    credentials = result["Credentials"]
    assert timedelta_seconds(credentials["Expiration"]) == pytest.approx(900, abs=5)
    assert credentials["AccessKeyId"].startswith("ASIA")
    assert result["ResponseMetadata"]["HTTPHeaders"]["cache-control"] == "no-store"
    s3 = s3_client(endpoint, credentials)
    content = b"direct content"
    upload = s3.put_object(Bucket=BUCKET, Key=KEY, Body=content, Metadata={"source": "sdk"})
    assert s3.head_object(Bucket=BUCKET, Key=KEY)["ETag"] == upload["ETag"]
    received = s3.get_object(Bucket=BUCKET, Key=KEY, Range="bytes=0-5")
    assert received["Body"].read() == b"direct"
    assert received["Metadata"] == {"source": "sdk"}
    copied = PREFIX + "copy.txt"
    s3.copy_object(Bucket=BUCKET, Key=copied, CopySource={"Bucket": BUCKET, "Key": KEY})
    pages = list(s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET, Prefix=PREFIX, PaginationConfig={"PageSize": 1},
    ))
    assert [obj["Key"] for page in pages for obj in page["Contents"]] == [copied, KEY]
    url = s3.generate_presigned_url("get_object", Params={"Bucket": BUCKET, "Key": KEY}, ExpiresIn=60)
    with urlopen(url, timeout=5) as response:
        assert response.read() == content
    s3.delete_object(Bucket=BUCKET, Key=copied)
    assert result_code(s3.get_object, Bucket=BUCKET, Key=copied) == "NoSuchKey"


def timedelta_seconds(date):
    return (date - datetime.datetime.now(datetime.timezone.utc)).total_seconds()


def test_role_and_session_intersection_and_copy_source(endpoint):
    sts = client(endpoint, "sts")
    broad = assume(sts, Policy=json.dumps(policy(prefix="")))["Credentials"]
    s3 = s3_client(endpoint, broad)
    denied = "projects/b/private.txt"
    assert result_code(s3.get_object, Bucket=BUCKET, Key=denied) == "AccessDenied"
    assert result_code(s3.put_object, Bucket=BUCKET, Key=denied, Body=b"no") == "AccessDenied"
    assert result_code(s3.list_objects_v2, Bucket=BUCKET) == "AccessDenied"
    assert result_code(s3.list_objects_v2, Bucket=BUCKET, Prefix="projects/") == "AccessDenied"
    assert result_code(s3.copy_object, Bucket=BUCKET, Key=KEY,
                       CopySource={"Bucket": BUCKET, "Key": denied}) == "AccessDenied"
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=b"old")
    read_only = policy(actions=["s3:GetObject"])
    read_only["Statement"].append({
        "Effect": "Deny", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{BUCKET}/{KEY}",
    })
    narrow = s3_client(endpoint, assume(sts, Policy=json.dumps(read_only))["Credentials"])
    assert result_code(narrow.get_object, Bucket=BUCKET, Key=KEY) == "AccessDenied"
    assert result_code(narrow.put_object, Bucket=BUCKET, Key=KEY, Body=b"new") == "AccessDenied"
    assert result_code(narrow.delete_object, Bucket=BUCKET, Key=KEY) == "AccessDenied"
    assert s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read() == b"old"
    assert result_code(s3.create_multipart_upload, Bucket=BUCKET, Key=KEY) == "NotImplemented"


def test_invalid_credentials_and_no_role_chaining(endpoint):
    sts = client(endpoint, "sts")
    first = assume(sts)["Credentials"]
    second = assume(sts)["Credentials"]
    assert first["AccessKeyId"] != second["AccessKeyId"]
    assert first["SecretAccessKey"] != second["SecretAccessKey"]
    assert result_code(s3_client(endpoint, first, token=second["SessionToken"]).get_object,
                       Bucket=BUCKET, Key=KEY) == "InvalidToken"
    assert result_code(s3_client(endpoint, first, token="invalid").get_object,
                       Bucket=BUCKET, Key=KEY) == "InvalidToken"
    missing = client(endpoint, "s3", access_key=first["AccessKeyId"], secret=first["SecretAccessKey"])
    assert result_code(missing.get_object, Bucket=BUCKET, Key=KEY) == "InvalidToken"
    assert result_code(s3_client(endpoint, first, secret=second["SecretAccessKey"]).get_object,
                       Bucket=BUCKET, Key=KEY) == "SignatureDoesNotMatch"
    temporary_sts = client(endpoint, "sts", access_key=first["AccessKeyId"],
                           secret=first["SecretAccessKey"], token=first["SessionToken"])
    assert result_code(assume, temporary_sts) == "AuthorizationHeaderMalformed"
    assert result_code(assume, client(endpoint, "sts", secret=OTHER_SECRET)) == "SignatureDoesNotMatch"
    assert result_code(sts.assume_role, RoleArn=OTHER_ROLE,
                       RoleSessionName="project-a") == "AccessDenied"
    assert result_code(client(endpoint, "s3").get_object,
                       Bucket=BUCKET, Key=KEY) == "InvalidToken"
    s3 = s3_client(endpoint, first)
    legacy_aws = s3.generate_presigned_url(
        "get_object", Params={"Bucket": "s3", "Key": f"{BUCKET}/{KEY}"},
    )
    with pytest.raises(HTTPError) as error:
        urlopen(legacy_aws, timeout=5)
    assert error.value.code == 401


def test_invalid_inputs_and_signed_form_integrity(endpoint):
    sts = client(endpoint, "sts")
    assert result_code(assume, sts, DurationSeconds=901) == "ValidationError"
    assert result_code(assume, sts, ExternalId="tenant-selected") == "ValidationError"
    assert result_code(assume, sts, PolicyArns=[{"arn": "arn:aws:iam::123456789012:policy/a"}]) == "ValidationError"
    unsupported = policy(list_prefix=True)
    unsupported["Statement"][1]["Condition"] = {"StringNotLike": {"s3:prefix": "denied/*"}}
    assert result_code(assume, sts, Policy=json.dumps(unsupported)) == "MalformedPolicyDocument"
    duplicate = '{"Version":"2012-10-17","Version":"2012-10-17","Statement":[]}'
    assert result_code(assume, sts, Policy=duplicate) == "MalformedPolicyDocument"
    assert result_code(assume, sts, Policy=" " * 2049) == "PackedPolicyTooLarge"

    form = urlencode({
        "Action": "AssumeRole", "Version": "2011-06-15", "RoleArn": ROLE,
        "RoleSessionName": "original-name",
    })
    request = AWSRequest(method="POST", url=endpoint + "/", data=form,
                         headers={"Content-Type": "application/x-www-form-urlencoded"})
    SigV4Auth(Credentials(ISSUER, ISSUER_SECRET), "sts", REGION).add_auth(request)
    tampered = Request(endpoint + "/", method="POST", headers=dict(request.headers),
                       data=form.replace("original-name", "tampered-name").encode())
    with pytest.raises(HTTPError) as error:
        urlopen(tampered, timeout=5)
    assert b"<Code>SignatureDoesNotMatch</Code>" in error.value.read()


def test_presigned_query_is_bound_to_signature(endpoint):
    s3 = s3_client(endpoint, assume(client(endpoint, "sts"))["Credentials"])
    url = s3.generate_presigned_url("put_object", Params={"Bucket": BUCKET, "Key": KEY}, ExpiresIn=60)
    with urlopen(Request(url, data=b"presigned content", method="PUT"), timeout=5) as response:
        assert response.status == 200
    assert s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read() == b"presigned content"
    parts = urlsplit(url)
    query = [(key, "30" if key == "X-Amz-Expires" else value)
             for key, value in parse_qsl(parts.query, keep_blank_values=True)]
    tampered = urlunsplit(parts._replace(query=urlencode(query)))
    with pytest.raises(HTTPError) as error:
        urlopen(Request(tampered, data=b"tampered content", method="PUT"), timeout=5)
    assert b"<Code>SignatureDoesNotMatch</Code>" in error.value.read()


@pytest.mark.parametrize("checksum", ["sha256", "crc32"])
def test_put_integrity_failure_preserves_existing_object(endpoint, checksum):
    credentials = assume(client(endpoint, "sts"))["Credentials"]
    s3 = s3_client(endpoint, credentials)
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=b"old object")
    url = f"{endpoint}/{BUCKET}/{quote(KEY)}"
    headers = {"Content-Type": "application/octet-stream"}
    if checksum == "sha256":
        headers["X-Amz-Content-Sha256"] = hashlib.sha256(b"signed body").hexdigest()
    else:
        headers["X-Amz-Checksum-Crc32"] = base64.b64encode(bytes(4)).decode()
    request = AWSRequest(method="PUT", url=url, data=b"signed body", headers=headers)
    signing_credentials = Credentials(credentials["AccessKeyId"], credentials["SecretAccessKey"],
                                      credentials["SessionToken"])
    S3SigV4Auth(signing_credentials, "s3", REGION).add_auth(request)
    body = b"wrong byte" if checksum == "sha256" else b"signed body"
    with pytest.raises(HTTPError) as error:
        urlopen(Request(url, method="PUT", headers=dict(request.headers), data=body), timeout=5)
    expected = b"XAmzContentSHA256Mismatch" if checksum == "sha256" else b"BadDigest"
    assert b"<Code>" + expected + b"</Code>" in error.value.read()
    assert s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read() == b"old object"


def test_invalid_stored_object_metadata_returns_an_s3_error(endpoint, tmp_path):
    s3 = s3_client(endpoint, assume(client(endpoint, "sts"))["Credentials"])
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=b"content")
    connection = sqlite3.connect(tmp_path / "db.sqlite")
    try:
        with connection:
            connection.execute(
                "UPDATE objects SET content_type = ? WHERE key = ?",
                (b"\xff", KEY),
            )
    finally:
        connection.close()

    assert result_code(s3.get_object, Bucket=BUCKET, Key=KEY) == "InternalError"
    s3.put_object(Bucket=BUCKET, Key=PREFIX + "other.txt", Body=b"available")


@pytest.mark.parametrize(("legacy_auth", "region"), [(None, "us-east-1"), ("false", "us-west-2")])
def test_sts_only_bootstraps_empty_storage_and_disables_legacy_routes(tmp_path, legacy_auth, region):
    with start_server(tmp_path, legacy_auth=legacy_auth, region=region) as address:
        sts = client(address, "sts", region=region)
        normal = s3_client(address, assume(sts)["Credentials"], region=region)
        grant = sts.assume_role(RoleArn=PROVISION_ROLE, RoleSessionName="provision-bucket")
        provisioner = s3_client(address, grant["Credentials"], region=region)
        options = {} if region == "us-east-1" else {
            "CreateBucketConfiguration": {"LocationConstraint": region},
        }
        assert result_code(normal.create_bucket, Bucket=BUCKET, **options) == "AccessDenied"
        assert result_code(provisioner.create_bucket, Bucket="other-bucket", **options) == "AccessDenied"
        assert result_code(provisioner.create_bucket, Bucket=BUCKET, ACL="public-read", **options) == "NotImplemented"
        if region != "us-east-1":
            error = result_code(
                provisioner.create_bucket, Bucket=BUCKET,
                CreateBucketConfiguration={"LocationConstraint": "eu-west-1"},
            )
            assert error == "IllegalLocationConstraintException"
        assert provisioner.create_bucket(Bucket=BUCKET, **options)["Location"] == f"/{BUCKET}"
        assert result_code(provisioner.create_bucket, Bucket=BUCKET, **options) == "BucketAlreadyExists"
        key = PREFIX + "sts-only.txt"
        assert result_code(provisioner.put_object, Bucket=BUCKET, Key=key, Body=b"no") == "AccessDenied"
        normal.put_object(Bucket=BUCKET, Key=key, Body=b"private")
        assert normal.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"private"

        legacy_url = normal.generate_presigned_url(
            "get_object", Params={"Bucket": "s3", "Key": f"{BUCKET}/{key}"},
        )
        with pytest.raises(HTTPError) as error:
            urlopen(legacy_url, timeout=5)
        assert error.value.code == 404

        for method, path in [
            ("GET", "/s3"),
            ("GET", f"/s3/{BUCKET}/{key}"),
            ("PUT", f"/s3/{BUCKET}/{key}"),
            ("GET", f"/api/object/{BUCKET}/{key}"),
            ("GET", "/s3-admin/stats"),
            ("GET", "/s3-uploads"),
            ("POST", f"/s3-multipart/{BUCKET}/{key}"),
            ("GET", "/metrics"),
        ]:
            request = Request(address + path, method=method, headers={"Authorization": "Bearer legacy"})
            with pytest.raises(HTTPError) as error:
                urlopen(request, timeout=5)
            assert error.value.code == 404, path
        assert normal.get_object(Bucket=BUCKET, Key=key)["Body"].read() == b"private"
