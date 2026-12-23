# S3 存储插件

English: [README.en.md](./README.en.md) | **简体中文**

这是一个给 Lumichera 用的 S3 存储插件，用来把文件存到 AWS S3 或其他兼容 S3 的云存储服务里。

## 基本信息

| 项目 | 内容 |
| --- | --- |
| 插件 ID | `lumichera_storage_s3` |
| 类型 | `Storage`（存储类型：`s3`） |
| 版本 | `1.0.0` |
| 最低 Lumichera 版本 | `1.5.0` |
| 通信方式 | Storage 协议 v1（基于加密的 gRPC v1） |
| 插件信息文件 | [manifest.json](./manifest.json) |
| 配置说明文件 | [config.schema.json](./config.schema.json) |
| 图标 | [icon.png](./icon.png) |

版本、启动方式和支持的系统，以 [manifest.json](./manifest.json) 为准。

## 能做什么 / 不支持什么

- 支持 AWS S3，以及常见兼容 S3 的服务，比如 MinIO、阿里云 OSS、腾讯云 COS、Cloudflare R2、Backblaze B2。
- 支持上传、下载、只读文件的一部分、查看文件信息、删除文件。
- 支持边读边传（流式上传）和把大文件切块上传（分片上传），也支持中途断开后接着传。
- 不支持往已有文件末尾追加内容、直接改名/移动、直接当作本地文件路径使用，也不提供服务端生成缩略图的功能。如果某个操作需要本地文件，Lumichera 会先把它临时下载到本地再处理。
- 支持 Windows 和 Linux（amd64、arm64）。默认会打 Windows/amd64、Linux/amd64 和 Linux/arm64 三个安装包，具体有哪些可以下载，以实际发布的安装包为准。

## 怎么配置

连接信息写在 `settings` 里；`root` 用来给所有文件加一个统一的目录前缀。完整字段和界面提示见 [config.schema.json](./config.schema.json)。

### 连接与账号信息

| 字段 | 是否必填 | 说明 |
| --- | --- | --- |
| `bucket` | 必填 | 存储桶（Bucket）的名字。也可以写成 `bucket_name`。 |
| `endpoint` | 可选 | 服务地址。用 AWS 官方 S3 时可以留空；用其他服务时需要填写。也可以写成 `url` 或 `host`。 |
| `region` | 建议填写 | 区域名。留空时默认用 `us-east-1`。有些服务即使不用真实区域名也要求填写；如果用的是 AWS 其他区域的存储桶，请填写实际区域，否则可能访问失败。也可以写成 `location`。 |
| `access_key`、`secret_key` | 可选 | 访问密钥，建议成对填写。`access_key` 也可以写成 `access_key_id` 或 `ak`；`secret_key` 也可以写成 `secret_access_key` 或 `sk`。两个都留空时，会自动尝试读取系统环境变量或运行环境的默认账号。 |
| `session_token` | 可选 | 临时账号的令牌（Session Token）。也可以写成 `token`。 |
| `path_style` | 可选 | 是否把存储桶名放在网址路径里（例如 `域名/桶名/文件`），默认关闭。MinIO 和很多自建服务通常需要打开。也可以写成 `force_path_style` 或 `use_path_style`。 |
| `insecure` | 可选 | 是否跳过 HTTPS 证书检查，默认关闭。仅建议在测试环境或自签证书环境下开启。也可以写成 `skip_tls_verify`。 |
| `disable_ssl` | 可选 | 是否改用 HTTP（不加密），默认关闭。仅建议在可信的局域网内使用。也可以写成 `plain_http`。 |

如果 `endpoint` 只填了域名或 IP（没写 `http://` 或 `https://`），默认走 HTTPS；打开 `disable_ssl` 后会走 HTTP。如果已经写了 `http://` 或 `https://`，就按你写的来。

### 目录前缀与上传设置

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `root` | 空 | 所有文件共用的目录前缀，比如 `photos/2026`。 |
| `settings.key_prefix` | 空 | 填了之后会覆盖 `root`。前缀会自动整理格式，不能包含 `..` 或空字符。 |
| `storage_class` | 服务默认 | 上传时指定的存储类型（比如 `STANDARD`、`STANDARD_IA`），不填就用服务端默认设置。 |
| `part_size` | `0`（默认 16 MiB） | 大文件切块上传时每块的大小（单位：字节）。填了非零值时，会自动限制在 5 MiB 到 5 GiB 之间。 |
| `concurrency` | `0`（逐块上传） | 边读边传时同时上传几块。最大为 16，并且会根据内存上限（256 MiB）自动调小，避免占用过多内存。 |

## 如何编译和打包

在项目根目录运行对应脚本。脚本会自动跑完测试、编译对应平台的程序，并把 ZIP 安装包和清单文件 `release-assets.json` 生成到 `dist/` 目录里。

Windows PowerShell：

```powershell
.\build.ps1
```

Linux 或 macOS：

```bash
./build.sh
```

默认生成 Windows/amd64、Linux/amd64 和 Linux/arm64 三个安装包。在 PowerShell 里也可以用 `-Targets` 只打包指定平台，例如：

```powershell
.\build.ps1 -Targets @('linux/amd64')
```

打包工具代码在 [cmd/pack/main.go](./cmd/pack/main.go)。
