# alocals3

`alocals3` 是一个面向本地开发和内部场景的 S3 风格对象存储。

当前 `main` 分支是 Rust 优先版本：

- Server：纯 Rust 二进制，不需要 Python 运行时。
- 元数据后端：SQLite 或 PostgreSQL。
- 对象内容：本地文件系统，按 SHA-256 分片落盘。
- Python client：wheel 包，底层 HTTP 网络由 Rust `reqwest` 实现。
- Python 目标版本：Python 3.12+，PyO3 使用 `abi3-py312` limited API。

项目实现的是 S3 兼容子集，不是完整 AWS S3 API。

## 快速启动

构建并运行 Rust server：

```bash
PYO3_NO_PYTHON=1 cargo build --release --no-default-features --features server,server-binary --bin alocals3-server

target/release/alocals3-server \
  --host 127.0.0.1 \
  --port 8000 \
  --database-url "sqlite:///./alocals3.db" \
  --storage-root ./data
```

后台垃圾回收默认开启，会定期清理数据库不再引用的对象文件，以及文件已经不存在的数据库记录。候选项必须超过 GC grace period 才会被删除。

```bash
target/release/alocals3-server \
  --gc-interval-secs 300 \
  --gc-grace-secs 300 \
  --gc-start-delay-secs 30
```

设置 `--disable-gc` 可以关闭后台 GC。`--gc-interval-secs 0` 和 `ALOCALS3_GC_INTERVAL_SECS=0` 与它等效。

运行可复现的 GC 正确性测试：

```bash
./examples/gc_correctness.sh
```

该测试覆盖 orphan 文件、missing-file 记录、过期临时文件、活跃/共享对象保留、grace period、GC 禁用方式，以及 orphan content path 被新 PUT 复用时的竞态。最近一次本机验证结果：

```text
GC correctness and race scenarios passed
orphan_files_deleted=1 missing_records_deleted=1 stale_tmp_files_deleted=1
remaining_objects: grace=1 disable_flag=1 interval_zero=1 race=30
```

使用 PostgreSQL：

```bash
target/release/alocals3-server \
  --host 127.0.0.1 \
  --port 8000 \
  --database-url "postgresql://user:password@127.0.0.1:5432/alocals3" \
  --storage-root ./data
```

从源码安装 Python client：

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -U pip maturin
python -m pip install -e .
```

## 构建产物

发布构建脚本在 [scripts](scripts/README.md)：

```bash
# Linux 静态 server + Python 3.12+ ABI3 wheel
scripts/build-linux-release.sh

# macOS arm64，macOS 11 ABI 基线
scripts/build-macos-release.sh

# Windows 10+ PowerShell
.\scripts\build-windows-release.ps1
```

Linux server 默认目标是 `x86_64-unknown-linux-musl`；Linux wheel 默认目标 tag 是 `manylinux_2_28`。macOS 默认目标是 `aarch64-apple-darwin`，并设置 `MACOSX_DEPLOYMENT_TARGET=11.0`。

wheel 现在配置为 Python 3.12+ ABI3，也就是 PyO3 `abi3-py312`。它通常不是 `cp312-cp312` wheel；如果要构建严格绑定 CPython 3.12 的 wheel，需要移除 `abi3-py312`。

平台 wheel 会内置 Rust server 可执行文件，并安装 `alocals3-server` 命令。独立 server 构建产物在类 Unix 平台也命名为 `alocals3-server`，Windows 平台命名为 `alocals3-server.exe`。

## 配置

Server CLI 参数：

- `--host`：监听地址，默认 `127.0.0.1`
- `--port`：监听端口，默认 `8000`
- `--database-url`：SQLite 或 PostgreSQL 连接串
- `--storage-root`：对象内容落盘目录
- `--log-level`：日志级别或 `tracing_subscriber` 过滤 directive，默认 `info`
- `--max-upload-size`：上传 body 最大字节数，在流式接收过程中执行；默认 `0` 表示不限制
- `--max-concurrent-uploads`：同时流式写盘的上传请求数上限，默认 `16`
- `--auth-enabled <true|false>`：要求旧接口使用 Bearer 和 HMAC 鉴权，默认 `false`
- `--service-token`：内部 `/s3` API 使用的 Bearer Token，默认为空
- `--user-auth-secret`：只读 `/api/object` API 使用的 HMAC 密钥，默认为空
- `--object-auth-cookie`：浏览器访问令牌的 Cookie 名称，默认 `alocals3-auth-cookie`
- `--sts-config`：启用 AWS 兼容 STS 和路径式 S3 的 JSON 配置文件
- `--version`：输出 server 版本号和作者信息

环境变量：

- `ALOCALS3_DATABASE_URL`：默认 `sqlite:///./alocals3.db`
- `ALOCALS3_STORAGE_ROOT`：默认 `./data`
- `ALOCALS3_LOG_LEVEL`：默认 `info`
- `ALOCALS3_MAX_UPLOAD_SIZE`：默认 `0`
- `ALOCALS3_MAX_CONCURRENT_UPLOADS`：默认 `16`
- `ALOCALS3_AUTH_ENABLED`：旧接口鉴权开关，默认 `false`，命令行参数优先
- `ALOCALS3_SERVICE_TOKEN`：开启鉴权后 `/s3` 所需的 Bearer Token
- `ALOCALS3_USER_AUTH_SECRET`：用于校验 `/api/object` Lauraycs 访问令牌的 HMAC 密钥
- `ALOCALS3_OBJECT_AUTH_COOKIE`：访问令牌 Cookie 名称，默认 `alocals3-auth-cookie`
- `ALOCALS3_STS_CONFIG`：STS 配置文件路径

### 鉴权机制

服务端根据 `--sts-config` 与 `--auth-enabled`（或 `ALOCALS3_AUTH_ENABLED`）
选择鉴权模式。

- 设置 `--auth-enabled true` 后，`/s3` 要求
  `Authorization: Bearer <service-token>`，`/api/object/{bucket}/{key}` 要求有效的
  HMAC 用户令牌。此时 `--service-token` 和 `--user-auth-secret` 都是必填项，任一
  为空时服务端会拒绝启动。
- 未配置 STS 时，`--auth-enabled false`（默认值）保留旧接口的匿名访问行为。
- 配置 STS 时，`--auth-enabled false` 会进入纯 STS 模式。服务端只注册 AWS
  兼容 API，默认关闭旧版 `/s3*`、`/api/object/*` 和 `/metrics` 接口。需要并行
  提供旧接口时，设置 `--auth-enabled true` 并提供两项旧接口密钥。
- `/healthz` 和 `/readyz` 在各模式下都可用。

开关与密钥都可以直接通过命令行参数设置：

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

也可以继续使用环境变量。后续示例假定启动服务和客户端前已导出相同的值：

```bash
export ALOCALS3_AUTH_ENABLED=true
export ALOCALS3_SERVICE_TOKEN="$SERVICE_TOKEN"
export ALOCALS3_USER_AUTH_SECRET="$USER_AUTH_SECRET"
export ALOCALS3_OBJECT_AUTH_COOKIE="alocals3-auth-cookie" # 可选
```

开启后，可通过 curl 或 Python client 调用 `/s3`：

```bash
curl -H "Authorization: Bearer ${ALOCALS3_SERVICE_TOKEN}" \
  http://127.0.0.1:8000/s3

# CLI 和 Python client 也会自动读取 ALOCALS3_SERVICE_TOKEN。
python -m alocals3.client --endpoint http://127.0.0.1:8000 LIST_BUCKETS
```

```python
from alocals3.client import ALocalS3Client

with ALocalS3Client(
    "http://127.0.0.1:8000",
    service_token="与服务端相同的-service-token",
) as client:
    print(client.list_buckets())
```

用户访问令牌格式为 `<payload>.<signature>`。`payload` 是
`<username>|<access>|<expires-unix-seconds>|<nonce>` 的无填充 URL-safe Base64
编码；`signature` 是使用 `ALOCALS3_USER_AUTH_SECRET` 对编码后 payload 计算的
HMAC-SHA256 小写十六进制摘要。服务端要求 username 和 nonce 非空，并校验过期
时间与签名；当前仅透传 `access` 字段，不会把它解释为授权规则。该令牌通常由
Lauraycs 签发；下面的独立示例展示了准确的生成和调用格式：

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

浏览器也可以把同一个令牌放入 `ALOCALS3_OBJECT_AUTH_COOKIE` 指定的 Cookie，
例如 `Cookie: alocals3-auth-cookie=<user-token>`。Bearer Header 与 Cookie 同时
存在时，优先使用 Bearer Header。Amazon S3 没有定义鉴权 Cookie 名；SigV4 使用
`Authorization` Header、查询参数或浏览器 POST 字段。因此
`alocals3-auth-cookie` 是 alocals3 自定义名称，不属于 `x-amz-*` 协议字段。
CloudFront 的签名 Cookie 需要三枚配套 Cookie，属于另一套协议，因此不复用其名称。

如需关闭鉴权，用 `false` 重启服务即可；即使环境变量设置了
`ALOCALS3_AUTH_ENABLED=true`，命令行参数也会覆盖它：

```bash
target/release/alocals3-server \
  --auth-enabled false \
  --database-url "sqlite:///./alocals3.db" \
  --storage-root ./data
```

无鉴权模式只应在可信的本地开发环境中使用。

连接串示例：

- SQLite：`sqlite:///./alocals3.db`
- PostgreSQL：`postgresql://user:password@127.0.0.1:5432/alocals3`

脚本和服务里建议给 SQLite 使用绝对路径，避免因为工作目录不同写到不同数据库。持续并发写入场景建议使用 PostgreSQL。

日志输出到 stderr。常用级别包括 `debug`、`info`、`warn`、`error`；也支持完整 `EnvFilter` directive，例如 `warn,alocals3_server=debug`。

PUT 请求体会直接流式写入临时文件，同时增量计算 MD5 和 SHA-256，因此内存占用不会随对象大小增长。上传完成后先同步文件并原子移动到内容寻址目录，再提交数据库元数据。`--max-concurrent-uploads` 限制同时进行的上传流数量，`--max-upload-size` 对固定长度和 chunked 请求都会在流式接收过程中生效。

### 通过 STS 获取 S3 临时凭证

Web Service 沿用现有用户鉴权，按用户的项目权限生成会话策略，再用独立的服务账号
调用 `AssumeRole`。授权后，Web Service 返回临时凭证、S3 endpoint 和 region。
客户端使用这些凭证直接执行 S3 对象操作，Web Service 只参与签发。

使用 `--sts-config /path/to/sts.json` 启动纯 STS 模式。如果环境变量
`ALOCALS3_AUTH_ENABLED` 已设为 `true`，则显式传入 `--auth-enabled false`。
请限制配置文件的读取权限，
部署时通过 HTTPS 传输凭证和请求。
`session_signing_key` 使用 32 个随机字节的无填充 base64url 编码。服务账号使用
独立生成的 32–128 个可打印 ASCII 字符作为密钥。Web Service 只需要服务账号的
AccessKeyId 和 SecretAccessKey。

```json
{
  "region": "us-east-1",
  "session_signing_key": "<32 个随机字节的无填充 base64url 编码>",
  "service_accounts": [
    {
      "access_key_id": "AKIAEXAMPLE012345678",
      "secret_access_key": "<单独生成的服务账号密钥>"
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
# Web Service 根据已验证的用户权限生成前缀和操作范围。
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

# API 客户端使用 Web Service 返回的 result["Credentials"]。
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

新部署可以为单独的桶创建角色授予 `s3:CreateBucket`，资源指定精确的桶 ARN，例如
`arn:aws:s3:::simulation`。使用该角色的临时凭证创建桶。在 `us-east-1` 可直接
调用 `s3.create_bucket(Bucket="simulation")`。其他区域需传入
`CreateBucketConfiguration={"LocationConstraint": region}`，且区域须与服务端配置一致。
对象访问会话可以继续只包含读写和列举权限。

- STS 接受 SigV4 签名的 AWS Query `POST /` 请求，支持
  `AssumeRole` 和版本 `2011-06-15`。角色 ARN 由本地配置定义。有效期至少
  900 秒，且不能超过角色上限。角色上限默认 3600 秒，最高可设为 43200 秒。
  省略有效期时取 3600 秒与角色上限中的较小值。可选的内联会话策略最多
  2048 个 UTF-8 字节。
- 授权同时检查角色策略和已提供的会话策略。每份策略中，显式 Deny 优先。
  支持版本 `2012-10-17`、单条或多条语句，及 `s3:GetObject`、
  `s3:PutObject`、`s3:DeleteObject`、`s3:ListBucket` 和 `s3:CreateBucket`。资源使用精确的桶 ARN
  或对象键，对象键末尾可以用 `*` 表示前缀。列表可使用单个 `s3:prefix`
  条件，操作符为 `StringEquals` 或 `StringLike`，后者支持字面值及末尾
  `*`。列表 Deny 会拒绝相交的前缀，包括可能泄露被拒绝对象名的父前缀。
  服务会拒绝动作通配符、策略变量、`Not*`、Principal、其他条件、托管策略
  ARN、ExternalId、标签和 MFA 等未支持的策略语义或 STS 参数。
- 受信任的运行时角色可显式开启 `internal_service_access`，通过请求头 SigV4 使用
  alocals3 的内部 JSON、分片和管理协议。该权限独立于 AWS S3 角色策略，属于
  服务端管理权限，应配置独立服务账号，并且该角色拒绝内联会话策略。原生 SDK
  使用 `ALOCALS3_STS_ACCESS_KEY_ID`、`ALOCALS3_STS_SECRET_ACCESS_KEY`、
  `ALOCALS3_STS_ROLE_ARN` 和 `ALOCALS3_STS_REGION` 启用 STS。
- 路径式 S3 支持 `GetObject`（含 Range）、`HeadObject`、`PutObject`、
  `DeleteObject`、`CopyObject`、`ListObjectsV2` 和 `CreateBucket`。复制需要对源对象有读取权限、
  对目标有写入权限。SigV4 请求头或预签名 URL 必须携带会话令牌，预签名
  URL 也随会话到期失效。临时凭证不能继续申请角色或调用旧版接口。
- 已知长度的普通请求体可使用 `put_object` 流式上传。AWS chunked/trailer
  上传、分片上传、删除桶、版本管理、ACL、标签和多对象删除会被拒绝。
  boto3 的 `upload_file` 可能自动切换到分片上传。SDK 需启用路径式寻址，
  反向代理需保留签名覆盖的 Host、URI 和查询串。`s3`、`s3-admin`、
  `s3-multipart`、`s3-uploads`、`api`、`healthz`、`readyz` 和 `metrics`
  是服务端路由保留的桶名。
- 验证同一批凭证的副本需配置相同并同步时钟。配置一致时，重启不会使凭证
  失效。所有副本载入新配置后，轮换签发密钥或服务账号密钥、撤销服务账号
  的角色信任、修改角色策略都会使受影响的会话失效。Web Service 的单个用户
  权限变更在下次签发时生效。已发会话在有效期内仍可使用，除非相关服务
  配置变更使其失效。

协议参考 [AWS AssumeRole](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html)
和 [S3 SigV4 预签名请求](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-query-string-auth.html)。

## 存储布局

- Bucket 和对象元数据存储在 SQLite 或 PostgreSQL。
- 对象字节内容存储在本地磁盘。
- Blob 路径按内容寻址并分片：
  - `sha256(<object bytes>) = <digest>`
  - `{storage_root}/objects/{digest[:2]}/{digest[2:4]}/{digest}`

Bucket 名称、对象 key、prefix、delimiter、continuation token 都按 UTF-8 文本处理。客户端会自动对路径参数做 UTF-8 percent-encoding；调用时传 `logs/data.txt` 或 `logs/数据.txt` 这样的原始字符串，不要传已经 URL 编码过的片段。

## HTTP API

- `GET /healthz`：健康检查
- `GET /s3`：列出 buckets
- `PUT /s3/{bucket}`：创建 bucket
- `DELETE /s3/{bucket}`：删除空 bucket
- `GET /s3/{bucket}/objects`：列出对象
- `GET /s3/{bucket}?list-type=2`：S3 风格 ListObjectsV2
- `PUT /s3/{bucket}/{key}`：上传对象
- `GET /s3/{bucket}/{key}`：下载对象
- `HEAD /s3/{bucket}/{key}`：获取对象元信息
- `DELETE /s3/{bucket}/{key}`：删除对象
- `GET|HEAD /api/object/{bucket}/{key}`：需用户鉴权的只读浏览器对象访问

支持的对象能力：

- `ETag` 是对象内容的 MD5 hex 摘要。
- `GET` 以 1 MiB 分块从磁盘流式读取，不再把完整对象缓存在服务端内存中；
  客户端断开并丢弃响应时，对应文件流也会被释放。
- Range 请求会直接 seek 到指定偏移，只流式读取请求的字节数。
- `Range` 请求返回 `206` 或 `416`。
- `PUT` 支持 `If-None-Match` 和 `If-Match`。
- `PUT` 支持 `Content-MD5` 校验。
- `GET` 和 `HEAD` 支持 `If-None-Match`。
- 对象响应使用 `private, no-cache` 配合 ETag 条件请求，内容未变化时返回 `304`；
  这样既允许浏览器私有缓存，也不会把可覆盖的 bucket/key 路径误认为永久不变。
- `/api/object` 会用 `private, no-store` 把无版本路径重定向到
  `/api/object/{bucket}/{key}?version={etag}`。版本与当前对象一致时返回
  `private, max-age=31536000, immutable`；版本缺失或过期时重定向到当前版本。
  查询参数属于浏览器缓存键，因此覆盖同路径对象会生成新缓存项，不会复用旧内容。
  `private` 会阻止共享代理缓存已鉴权的对象，`Vary: Authorization, Cookie` 则按凭据
  隔离浏览器私有缓存项。

从曾把纯路径 URL 标记为 `immutable` 的版本升级时，客户端需要至少修改一次请求 URL
（例如追加 `?cache-version=2`），或者清理旧浏览器缓存。服务端的新响应头无法撤销已经
缓存的 immutable 响应；修改 URL 后请求会到达服务端，再被重定向到规范的
`?version={etag}` URL。

面向浏览器的接口通常复用同一流式路径。只有 `*/3dtiles/tileset.json` 和
`*/terrain/layer.json` 因为需要改写旧版兼容字段而进行内存缓冲，且缓冲上限为
16 MiB。

`PUT /s3/{bucket}/{key}` 返回：

- `201`：新建对象
- `200`：覆盖已有对象
- `400`：`Content-MD5` 无效或不匹配
- `412`：条件请求失败

## Client 用法

Python runtime 依赖列表刻意保持为空。HTTP 网络功能在 Rust 里实现，不依赖 `httpx`。

```python
import asyncio
from pathlib import Path

from alocals3.client import ALocalS3Client, ALocalS3ClientAsync

with ALocalS3Client("http://127.0.0.1:8000", disable_proxy=True) as client:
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

CLI：

```bash
python -m alocals3.client --endpoint http://127.0.0.1:8000 CREATE_BUCKET demo
python -m alocals3.client --endpoint http://127.0.0.1:8000 PUT demo file.bin ./file.bin
python -m alocals3.client --endpoint http://127.0.0.1:8000 COPY demo file.bin demo copy.bin --metadata foo=bar
python -m alocals3.client --endpoint http://127.0.0.1:8000 GET demo file.bin ./copy.bin
python -m alocals3.client --endpoint http://127.0.0.1:8000 LIST_OBJECTS_V2 demo --prefix logs/ --delimiter /
```

也可以通过兼容 S3 的 `PUT` + `x-amz-copy-source` 调用 `CopyObject`。复制只会新增一条指向源内容寻址 blob 的数据库引用，不复制对象字节，因此相对于对象大小是 O(1)。服务端会持久化 `x-amz-meta-*` 用户元数据；复制时默认使用 `COPY`，传 `x-amz-metadata-directive: REPLACE` 可替换元数据。

## 从 SQLite 迁移到 PostgreSQL

先停止写入或制作 SQLite 快照，然后执行：

```bash
alocals3-migrate2pg \
  --source sqlite:///./alocals3.db \
  --target postgresql://user:password@127.0.0.1:5432/alocals3
```

该命令只迁移数据库元数据。请继续使用相同的 `--storage-root`（或单独迁移存储目录），因为对象 blob 由数据库中的相对内容寻址路径引用。迁移可重复执行，所有 bucket/object 数据行会在一个 PostgreSQL 事务中提交。

设置 `disable_proxy=True` 或传 `--disable-proxy` 可以忽略 `HTTP_PROXY`、`HTTPS_PROXY`、`ALL_PROXY`、`NO_PROXY` 等代理环境变量。

`client.open()` 是 file-like API，但不是简单的内存对象包装：

- 读模式（`"rb"` / `"r"`）会创建 Rust 持有的流式 HTTP reader。`open()` 会发起请求并读取响应头，但对象 body 会在返回文件对象的 `read()` 路径中按需从网络读取。
- 写模式（`"wb"` / `"w"`）会把 `write()` 数据写入 Rust 持有的临时文件；正常 `close()` 或正常退出 `with` 时才发送 HTTP `PUT`。如果 `with` 块内抛异常，则丢弃上传。
- `cache_path=` 是 best-effort，会在数据经过 file-like 对象时同步写入；cache 写失败不会导致网络读写失败。
- `ALocalS3ClientAsync` 由 Tokio/异步 reqwest 的原生 Future 通过 PyO3 暴露，不再用 `asyncio.to_thread()` 调度同步客户端。它的 `open()` 返回可用于 `async with` 的 async file-like 对象，提供可 `await` 的 `read()`、`readline()`、`readinto()`、`write()`、`flush()`、`close()`、`discard()` 方法。

可以用大对象 benchmark 验证 Python file-like API：

```bash
./examples/benchmark_file_like.sh
```

可以用下面的脚本验证 stream 多路复用和基于 Range 的断点续读：

```bash
./examples/benchmark_stream_multiplex.sh
```

可以直接对原生异步客户端做并发压力测试：

```bash
python examples/bench_async_client.py --duration 30 --concurrency 50 --disable-proxy
```

当前 file-like API 支持通过 `range_header="bytes=N-"` 断点续读。上传断点续传尚未实现；写模式会先写入 Rust 持有的临时文件，并在 `close()` 时用一次 HTTP `PUT` 上传。

## Curl 示例

```bash
curl -i -X PUT http://127.0.0.1:8000/s3/demo
curl -i -X PUT --data-binary @file.bin http://127.0.0.1:8000/s3/demo/file.bin
curl -i http://127.0.0.1:8000/s3/demo/file.bin
curl -i -H "Range: bytes=0-99" http://127.0.0.1:8000/s3/demo/file.bin
curl -sS "http://127.0.0.1:8000/s3/demo?list-type=2&prefix=logs/&delimiter=/&max-keys=100"
```

条件 PUT：

```bash
curl -i -X PUT -H "If-None-Match: *" --data-binary @file.bin \
  http://127.0.0.1:8000/s3/demo/file.bin

curl -i -X PUT -H 'If-Match: "d41d8cd98f00b204e9800998ecf8427e"' --data-binary @file.bin \
  http://127.0.0.1:8000/s3/demo/file.bin

MD5_B64=$(openssl md5 -binary file.bin | openssl base64)
curl -i -X PUT -H "Content-MD5: ${MD5_B64}" --data-binary @file.bin \
  http://127.0.0.1:8000/s3/demo/file.bin
```

## 一致性说明

- 对象字节内容通过临时文件和原子 rename 写入。
- 元数据通过所选数据库后端提交。
- 数据库和文件系统之间不是一个跨存储的全局事务。
- 进程或机器异常退出时，可能产生孤儿 blob 文件。Python 包不再提供备用 storage backend 或 Python server 路径；运维清理应在请求路径之外处理。

## 更新记录

[updates.md](updates.md)

## License

[The MIT License](LICENSE)

### 异步对象元数据（HEAD）

```python
headers = await client.head_object("my-bucket", "folder/object.arrow")
size = int(headers["content-length"])
etag = headers["etag"]
```

`ALocalS3ClientAsync.head_object` 返回小写键名的 HTTP 响应头，包括文件大小、
ETag、最后修改时间、内容类型和 `x-amz-meta-*` 自定义元数据。
该接口复用原生异步连接池、认证、代理和超时设置，不下载正文、不列举 bucket。
空文件的 `content-length` 为 `0`；包括 404 在内的 HTTP 错误沿用
`RuntimeError` 和 `ALOCALS3_HTTP_STATUS:<状态码>` 标记。

### 分批上传单个对象（Multipart Upload）

同步 `ALocalS3Client` 与原生异步 `ALocalS3ClientAsync` 都提供以下接口；
同步调用去掉示例中的 `await` 即可。客户端和服务端都需要包含此补丁的构建。

```python
upload = await client.create_multipart_upload(
    "my-bucket", "results/data.arrow", "application/vnd.apache.arrow.file"
)
upload_id = upload["upload_id"]  # 持久化此 ID，进程重启后可继续上传
first = await client.upload_part(upload_id, 1, b"first batch")
second = await client.upload_part(upload_id, 2, b"second batch")
# 同一个编号重传会替换该分片；不同编号可以并发上传。
parts = (await client.list_parts(upload_id))["parts"]
result = await client.complete_multipart_upload(upload_id, parts)
# 确认提交结果已持久化后，可释放提交回执；不会删除已发布的对象。
await client.abort_multipart_upload(upload_id)
```

- `pending_uploads` 保存上传会话，`pending_upload_parts` 保存逐片记录；
  分片文件保存在存储根目录的 `multipart/`，不进入已发布对象的 GC 范围。
  主对象表 **不增加上传状态字段**，上传中的内容不可通过 GET/HEAD/List 读取。
- 完成时按编号流式合并，校验每片长度及 MD5。提交清单必须包含全部已上传分片、
  编号从 1 连续递增且 ETag 匹配，缺片、重复、乱序或旧清单均报错，绝不静默丢片。
- 文件安装成功后，在同一个短事务内写入主对象表、移除 pending 数据，并保存
  `completed_uploads` 回执。覆盖旧对象时，提交前仍可读取旧对象；事务失败可重试。
  重复提交同一清单返回原回执，不会覆盖之后写入的新版本。空清单可创建空对象。
- 上传接收和文件合并不持有 SQL 连接；SQLite 和 PostgreSQL 均支持。
  使用非阻塞 OS 文件锁协调同一存储目录上的多个服务进程，服务重启后可以续传。
  构建工具链要求 Rust 1.89 或更新版本。
- 不设最小分片大小、16 MiB 分片上限或业务分片数量上限。
  服务端已有的 `max_upload_size` 若明确设为非零，则同时检查总大小；默认 0 表示不限。
  服务端合并采用固定缓冲区，客户端 `upload_part` 只需要提供当前分片的字节数据。
- `abort_multipart_upload` 可取消未完成上传并删除分片，也可释放完成回执。
  未完成会话默认不会自动过期；可显式启用下述闲置清理。调用方应保存 ID 并在放弃时取消。
- 这是 alocals3 的 JSON 分片协议，不是 AWS S3 的 XML multipart 协议：
  `POST /s3-multipart/<bucket>/<key>` 创建；`PUT /s3-uploads/<id>/<part_number>` 上传；
  `GET /s3-uploads/<id>` 查询；`POST /s3-uploads/<id>` 提交；`DELETE /s3-uploads/<id>` 取消。
  所有路由复用服务凭据认证；数据库新表由服务启动时自动创建。

测试：先构建服务端并安装新客户端，再运行 `python tests/test_multipart.py`。
默认使用隔离的 SQLite 临时数据库；设置 `ALOCALS3_TEST_POSTGRES_URL` 后使用指定
PostgreSQL 数据库中的临时 schema，测试完成后删除，不使用业务表。

`GET /healthz` 返回 `status`、`system`（默认 `alocals3`）及 `module: "alocals3"`。集成到其他平台时，可通过 `--health-system` 或 `ALOCALS3_HEALTH_SYSTEM` 设置所属系统的公开身份。这些字段用于识别，不是认证。


## 0.10.0：并发、维护和可靠下载

### 原子条件写入与分页

普通 PUT 和分片完成支持 `If-Match` / `If-None-Match`，条件检查和对象发布在同一
短数据库事务内完成。复制、删除和 GC 的缺失记录清理也参与 bucket 写入协调。
文件上传及分片合并在事务外进行；支持共享同一数据库和存储目录的多个服务进程。
写条件使用强 ETag 比较，弱 ETag（`W/`）不匹配；失败返回 `412`，不修改原对象。
GET/HEAD 也支持 `If-Match`，用于固定下载的对象内容。

```python
await client.put_object_bytes("my-bucket", "manifest.json", b"{}", if_none_match="*")
headers = await client.head_object("my-bucket", "manifest.json")
await client.put_object_bytes("my-bucket", "manifest.json", b'{"done":true}', if_match=headers["etag"])
await client.complete_multipart_upload(upload_id, parts, if_none_match="*")
```

同步客户端使用相同参数。已成功完成的 multipart 重试仍返回原回执，不会重新判断
写条件或覆盖后续对象。

ListObjectsV2 改为数据库范围分页，修复翻页漏对象，并正确跳过已返回的目录。
`max-keys=0` 返回空页。continuation token 是不透明游标，与 bucket、prefix 和
delimiter 绑定；调用方应原样传回。升级后须从第一页重新获取 token，旧版 token
不能继续使用。翻页期间并发变更不提供跨页快照。

### 分片管理与可选清理

```python
page = await client.list_multipart_uploads("my-bucket", limit=100)
for upload in page["uploads"]:
    print(upload["upload_id"], upload["key"], upload["size"], upload["part_count"], upload["last_activity"])
# 翻页：传入 continuation_token=page["next_continuation_token"]
result = await client.abort_multipart_uploads([upload["upload_id"] for upload in page["uploads"]])
# result["results"] 包含每个 upload_id 的 status；单批最多 100 个。
```

HTTP：`GET /s3-uploads?bucket=<name>&limit=100&continuation_token=<token>`，
`POST /s3-uploads/abort`，JSON body 为 `{"upload_ids":["..."]}`。
两者均复用服务凭据鉴权。列表仅包含未完成会话；完成回执可按 ID 手动取消。
列表包含已落库分片的字节数，不计尚在接收的临时文件。

自动清理默认关闭。示例：每分钟检查，删除闲置超过七天的未完成上传。

```bash
alocals3-server --multipart-idle-secs 604800 --multipart-cleanup-interval-secs 60
```

对应环境变量是 `ALOCALS3_MULTIPART_IDLE_SECS`（默认 `0`）和
`ALOCALS3_MULTIPART_CLEANUP_INTERVAL_SECS`（默认 `60`，最小按 `1` 执行）。
开始和完成分片接收会刷新闲置时间；跨进程文件锁保护接收、等待上传名额及合并中的会话。
升级前创建的旧会话在下一次上传分片前不参与自动过期。完成回执不会自动删除。

### 只读完整性巡检

```bash
# 文件存在性及长度检查
alocals3-server --database-url sqlite:///./alocals3.db --storage-root ./data --verify
# 额外逐块校验 SHA-256 内容地址和 MD5 ETag
alocals3-server --database-url sqlite:///./alocals3.db --storage-root ./data --verify-full
```

PostgreSQL 同样支持。命令仅连接现有数据库，不建库、不迁移、不启动 HTTP/GC，
也不删除或修复记录。stdout 输出 JSON，包含 `checked_objects`、`full` 和 `issues`；
每个问题包含 bucket、key、file_path 和 problem。正常退出码为 `0`，检测到问题为 `1`。
在线巡检可能观察到并发覆盖/GC，稳定审计应在暂停写入后运行。

### 0.11.4：异步下载取消完成确认

`ALocalS3ClientAsync.get_object_to_file()` 与 `get_object()` 的任务被取消时，
等待该任务会先确认本次正在执行的文件 I/O 结束、文件句柄与目标锁已释放，再抛出原始
`CancelledError`；重复取消不会中断清理。网络等待会及时停止，不会等待整个剩余对象下载。

默认仍保留续传半成品。收到取消完成后，所有者可安全清理自己独占的下载目录或重新续传；
共享目标的锁文件仍应保留以协调其他进程。若取消恰逢最后的原子替换，可能已留下完整的新目标；
保证的是完成确认之后不再有本次下载的在途文件 I/O。
客户端通过 `supports_download_cancellation_drain` 声明这一能力。

### 下载续传与原子替换

```python
await client.get_object_to_file("my-bucket", "large.bin", Path("large.bin"), resume=True, max_retries=3)
# 忽略已有半成品，重新下载：resume=False
```

同步接口参数相同。完整文件下载默认通过 HEAD 获取 ETag 和长度，使用 `If-Match`
固定版本，断线后按 Range 续传；跨调用也可复用半成品。对象 ETag、长度或 URL 改变时
从头下载。完成后校验长度及 MD5 ETag，再原子替换目标文件；失败保留原目标文件。
显式 `range_header` 下载同样流式写入并在成功后替换，但不执行续传或完整对象摘要校验。

半成品与状态位于目标旁的 `.alocals3.part`、`.alocals3.json` 后缀文件。
`.alocals3.lock` 防止多个进程同时下载到同一目标；锁文件保留，OS 锁在结束时释放。
取消或中断后可再次调用继续下载；校验失败可用 `resume=False` 重新开始。
客户端与服务端需一并升级至 0.10.0。

## 0.11.0：批量删除、对象过期、容量保护与监控

### 高效批量删除

```python
# 同步客户端去掉 await；objects 也可以是生成器。
result = await client.delete_objects("my-bucket", keys, quiet=True)
print(result["deleted_count"], result["errors"])
# 可按 ETag 防止删除已被别人更新的内容：
result = await client.delete_objects("my-bucket", [
    {"key": "tmp/result.bin", "if_match": expected_etag},
    "tmp/another.bin",
])
```

客户端自动按每批 1000 项发送请求。每批使用一次 bucket 写事务、集合查询和集合删除，
不会逐对象发 HTTP 或逐对象提交事务。`POST /s3-admin/{bucket}/delete` 的 JSON 为
`{"objects":["key", {"key":"another","if_match":"etag"}],"quiet":true}`。
这是 alocals3 的 JSON 协议。

返回 `deleted`、`errors`、`deleted_count` 和 `success_count`。缺失 key 按幂等删除成功
处理；`deleted_count` 只统计实际删除的行，`success_count` 包含已不存在的 key。
非 quiet 模式的 `deleted` 包含 key 和 existed；错误包含 key、status、error。
无效 key 和条件不匹配不会阻止同批其他有效条目。数据库错误会回滚整批。
客户端跨多批执行时，已经成功的批次不会因后续网络或数据库错误而回滚。

对象元数据删除后立即不可见，blob 清理由后台处理，保留已有 GC grace period 并检查
其他 key 的共享引用。`--disable-gc` 也会关闭批量删除和过期删除后的物理回收。

### 持久化对象过期规则

规则按 bucket 保存，prefix 为原样文本前缀，`%` 和 `_` 不作为通配符。
对象从最后一次发布/覆盖的 `updated_at` 起计算保留时间；读取不会续期。
复制到目标 key 和 multipart 完成会重新开始计时。规则也作用于配置前已有的对象。
重叠规则中只要有一个已启用规则满足过期条件，对象即可被删除。

```python
rules = [{"id": "temporary-results", "prefix": "tmp/", "expire_after_secs": 7 * 86400, "enabled": False}]
await client.set_lifecycle("my-bucket", rules)
# 先查看停用规则将影响哪些对象，不修改任何内容。
page = await client.preview_expiration("my-bucket", include_disabled=True, limit=100)
# 后续页：after_id=page["next_after_id"]，保留 include_disabled=True。
print(page["objects"])
rules[0]["enabled"] = True
await client.set_lifecycle("my-bucket", rules)
# 暂停可将 enabled 改回 False；清除所有规则：
# await client.clear_lifecycle("my-bucket")
```

`get_lifecycle` 查看规则，`set_lifecycle` 替换整个配置。每个 bucket 最多 100 条规则，
ID 非空且唯一，保留时间为 1 秒至 100 年。省略 enabled 时为 true，空 prefix 匹配整个
bucket。预览默认只查看已启用规则，`include_disabled=True` 可检查停用规则。

HTTP 为 `GET|PUT|DELETE /s3-admin/{bucket}/lifecycle`；PUT body 为 `{"rules":[...]}`。
预览：`POST /s3-admin/{bucket}/lifecycle/preview?limit=100&after_id=0&include_disabled=true`。
分页返回 `objects`、`is_truncated`、`next_after_id`；预览不提供跨页快照。

后台默认每 60 秒检查，`--lifecycle-interval-secs` / `ALOCALS3_LIFECYCLE_INTERVAL_SECS`
设为 0 可暂停自动过期，仍可预览和配置。未配置规则时不会过期任何对象。
每轮每 bucket 最多删除 10000 个对象，分批提交，后续轮次继续处理积压。
过期是异步删除：对象在实际清理前仍可读取。检查与删除使用同一 bucket 写事务，
不会根据旧扫描结果误删刚覆盖的新对象。停用规则不会恢复已经删除的对象。

### 逻辑配额与磁盘余量

```python
await client.set_bucket_quota("my-bucket", 10 * 1024**3)
print(await client.bucket_usage("my-bucket"))
print(await client.storage_stats())
# 关闭 bucket 配额：await client.set_bucket_quota("my-bucket", 0)
```

Bucket usage 返回 `object_count`、`logical_bytes`、`max_bytes`、`pending_part_bytes`。
配额默认 0（不限），按已发布 key 的逻辑大小计费：共享同一 blob 的多个 key 分别计数。
分片上传前的数据不占已发布逻辑配额，其磁盘占用受余量保护控制。
PUT、覆盖、CopyObject 和分片完成都执行配额检查，超限返回 `507` 并回滚对象和计数。
计数通过数据库触发器维护，覆盖、单删、批删、过期和缺失记录 GC 都会同步更新，
不在每次写入时扫描整个 bucket。降低配额到现有用量以下后仍允许缩小对象或删除。

HTTP：`GET|PUT /s3-admin/{bucket}/usage`，PUT body 为 `{"max_bytes":10737418240}`；
全局统计为 `GET /s3-admin/stats`。全局统计还包含 pending_uploads、pending_part_bytes、
filesystem_available_bytes、filesystem_total_bytes、min_free_bytes 和采样时间。
文件系统容量指整个所在文件系统，包含其他程序的数据；不是本服务目录的独占占用。
已删除但未 GC 的 blob 和临时文件仍占物理磁盘空间。

磁盘保护默认预留 **256 MiB**，用 `--min-free-bytes` / `ALOCALS3_MIN_FREE_BYTES` 调整，
0 为关闭。普通上传、分片接收和合并均逐块检查可用空间并协调写盘，空间不足返回 507，
不发布半成品。分片合并需要额外临时空间；失败会保留可重试的分片。
同目录的多个服务进程应使用一致的余量配置。此保护不能阻止其他程序占用同一磁盘。

首次升级会增加 usage/lifecycle 表、索引和触发器，并从已有对象初始化容量计数；
首次初始化需要读取已有元数据，PostgreSQL 安装触发器期间会短暂阻塞对象写入。

### 监控接口

- `GET /metrics`：Prometheus 文本，开启鉴权时需要服务 Bearer Token。
- `GET /s3-admin/stats` 和 bucket usage：开启鉴权时同样需要服务凭据。
- `GET /readyz`：公开就绪探针，检查数据库连接与磁盘余量，不就绪返回 503。
- `GET /healthz`：保留原有公开存活与身份信息，低磁盘空间时仍可存活并处理读/删。

同步/异步客户端提供 `metrics()`、`storage_stats()`、`bucket_usage()` 和 `ready()`。
每个 HTTP 响应包含 `x-request-id`。Prometheus 指标包括：

- 请求次数和响应头耗时直方图，标签仅使用 method、匹配路由模板和状态码。
- 实际流过的请求/响应 body 字节数、等待响应头的请求数。
- 批量删除数、过期删除数、过期任务失败数和统计采样失败数。
- 对象数、逻辑字节数、未完成分片占用、文件系统容量与余量、采样时间。

指标不使用对象 key 或用户令牌作标签。耗时统计截至响应头就绪，不代表完整大文件
下载耗时；字节数随流式传输更新。存储 gauges 默认每 15 秒采样，可通过
`--metrics-interval-secs` / `ALOCALS3_METRICS_INTERVAL_SECS` 调整（最小 1 秒）。
`storage_stats()` 获取即时统计并刷新缓存。请求指标属于当前进程，重启会清零；
多进程共享的存储 gauges 不应在监控端简单求和。
