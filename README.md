# S3 & Qiniu Render Storage Driver

Lumichera 托管式 Storage 插件，为应用提供 S3 兼容对象存储，并可选使用七牛云 Kodo 的 `imageMogr2` 服务端生成缩略图。

## 插件信息

| 项目 | 值 |
| --- | --- |
| 插件 ID | `lumichera_storage_s3` |
| 类型 | `Storage`（存储类型：`s3`） |
| 版本 | `1.0.0` |
| 最低服务版本 | `1.5.0` |
| 协议 | Storage protocol v1；gRPC v1，mTLS |
| 清单 | [manifest.json](./manifest.json) |
| 配置 schema | [config.schema.json](./config.schema.json) |
| 图标 | [icon.png](./icon.png) |

插件版本、运行入口和兼容性声明以 [manifest.json](./manifest.json) 为准。

## 能力与兼容性

- 连接 AWS S3，以及实现 S3 协议的服务，例如 MinIO、阿里云 OSS、腾讯云 COS、Cloudflare R2 和 Backblaze B2。
- 支持对象上传、读取、范围读取、查询和删除；支持流式及分片上传，并提供分片续传接口。
- 范围读取可用；追加写入、原子移动和本地文件路径能力不适用。需要本地文件路径的处理由宿主先将对象暂存到本地。
- 可选的服务端缩略图目前使用七牛 Kodo `imageMogr2`，不适用于一般 S3 端点。
- 清单声明支持 Windows、Linux，以及 amd64、arm64。默认构建目标为 Windows/amd64、Linux/amd64 和 Linux/arm64；实际可下载的平台以对应发布包为准。

## 配置

连接参数放在宿主传入的 `settings` 中；`root` 是对象键的公共前缀。字段定义和界面提示见 [config.schema.json](./config.schema.json)。

### 连接与认证

| 字段 | 必需 | 说明 |
| --- | --- | --- |
| `bucket` | 是 | S3 bucket 名称。 |
| `endpoint` | 否 | S3 兼容服务端点；AWS 官方服务可留空。可使用 `url` 或 `host` 别名。 |
| `region` | 通常需要 | 签名区域；部分服务要求填写，即使该服务不使用真实区域名。可使用 `location` 别名。 |
| `access_key`、`secret_key` | 否 | 静态凭据，建议成对填写；支持 `access_key_id` / `ak` 和 `secret_access_key` / `sk` 别名。两者均留空时使用 AWS SDK 默认凭据链，例如环境变量或 IAM 角色。 |
| `session_token` | 否 | 临时凭据的 session token；可使用 `token` 别名。 |
| `path_style` | 否 | 是否使用 path-style 寻址，默认关闭；MinIO 和部分自建网关通常需要开启。别名：`force_path_style`、`use_path_style`。 |
| `insecure` | 否 | 跳过 TLS 证书校验，仅用于自签证书等受控环境。别名：`skip_tls_verify`。 |
| `disable_ssl` | 否 | 使用 HTTP 而非 HTTPS。仅建议用于可信内网。别名：`plain_http`。 |

如果配置了不带 scheme 的 `endpoint` 主机名，默认使用 HTTPS；设置 `disable_ssl` 后使用 HTTP。已带 `http://` 或 `https://` 的 endpoint 按原值使用。

### 对象键前缀与传输

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `root` | 空 | 所有对象键使用的公共前缀。 |
| `settings.key_prefix` | 空 | 配置后覆盖 `root`。前缀会规范化；包含 `..` 路径段或 NUL 字符的值无效。 |
| `storage_class` | 服务端默认 | 上传时指定 S3 存储类别，例如 `STANDARD` 或 `STANDARD_IA`。 |
| `part_size` | `0`（内部默认 16 MiB） | 分片大小，单位为字节；非零值按 S3 限制调整到 5 MiB–5 GiB。 |
| `concurrency` | `0`（顺序上传） | 流式分片上传的并发数，上限为 16，并受 256 MiB 缓冲预算限制。 |

### 七牛服务端缩略图（可选）

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `render_domain` | 空 | 七牛 Kodo 原生访问域名，需包含 `http://` 或 `https://`；不要填写 S3 兼容 endpoint。可使用 `render_endpoint` 别名。 |
| `render_thumb` | 关闭 | 启用服务端缩略图。设置了 `render_domain` 且没有显式设置此项时会自动启用；显式设为 `false` 可关闭。别名：`server_thumb`。 |
| `render_private` | `false` | 私有空间签名渲染；需要同时提供 `access_key` 和 `secret_key`。别名：`render_need_token`。 |
| `render_ttl` | `0`（内部默认 300 秒） | 私有渲染链接的有效期，单位为秒。 |

缩略图默认输出 AVIF。渲染使用七牛 Kodo 原生域名和七牛签名流程，与 S3 请求签名分开处理。

## 构建与打包

在仓库根目录运行对应脚本。脚本会执行项目测试、构建所选平台二进制，并生成 ZIP 发布包和 `release-assets.json` 到 `dist/`。

Windows PowerShell：

```powershell
.\build.ps1
```

Linux 或 macOS shell：

```bash
./build.sh
```

默认构建目标是 Windows/amd64、Linux/amd64 和 Linux/arm64。PowerShell 可通过 `-Targets` 指定目标，例如：

```powershell
.\build.ps1 -Targets @('linux/amd64')
```

打包器实现见 [cmd/pack/main.go](./cmd/pack/main.go)。

