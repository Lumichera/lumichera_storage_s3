# Lumichera S3 存储插件对齐实施记录

- **实施日期**：2026-12-23（含初审意见整改更新）
- **当前状态**：**本地候选（Local Candidate）** — 计划审阅与修正、代码与 SDK 对齐修复、单元测试、竞态检测、Windows 本地子进程夹具测试、Linux 测试交叉编译、全量 1,813 项源码输入清单与三平台两次独立干净确定性构建（`REPRO_MISMATCH=0`）已完成；**尚未完成**独立 Git 仓库初始化与远端推送封板（`G-01`）、固定提交 Control CLI 静态验包（`G-02`）、真实 Windows/Linux 宿主联调与 Linux 原生 `./build.sh`（`G-03`）、真实 S3-compatible 测试桶与七牛渲染验收（`G-04`）及官方 Registry / TUF 签名发布（`G-05` / `G-06`），**不可**作为正式发布通过凭据。
- **插件标识**：`lumichera_storage_s3`（`storage_type: "s3"`，`version: "1.0.0"`）
- **目标独立仓库与清单主页**：[manifest.json](./manifest.json) 已将 `homepage` 更新为 `https://github.com/Lumichera/lumichera_storage_s3`。当前工作目录尚未包含 `.git` 元数据（三个 staging 二进制当前不含 `vcs.revision`）；待在提交前生成并核对源码清单、初始化独立 Git 仓库并推送至远端锁定干净提交后，**必须在该干净提交上重跑两次 `.\build.ps1` / `./build.sh` 并同步刷新本文 §5 与 §6 的全部摘要**，再将 `G-01` 标记为 `PASS`。
- **目标平台与宿主基线**：`windows/amd64`、`linux/amd64`、`linux/arm64`，声明最低宿主版本 `1.5.0`
- **对照文档**：[对齐计划](./lumichera-s3-alignment-plan.md) · [实施流程](./lumichera-s3-alignment-implementation.md) · [审阅意见](./lumichera-s3-alignment-implementation-review.md) · [插件开发与调试指南](file:///F:/git/lumichera_plugin_registry/docs/lumichera-plugin-development-debugging-guide.md)（本地提交 `7be8e5f8e581e6c8b449b794a0998527df073249`，2026-12-23）

---

## 1. 计划审阅与代码审阅新增发现闭环

对照《插件开发与调试指南》（`7be8e5f8`）、宿主源码（`lumichera_service` 基线 `d0efaf88` + 工作树）与 `lumichera_storage_s3` 现状，在实施前审阅并修复了以下计划原稿遗漏或待决策的关键问题：

| 级别 | 审阅发现 | 处理结论 |
| --- | --- | --- |
| **P0** | `newClient` 将裸 `*http.Client` 传入 `config.WithHTTPClient`，当环境存在 `AWS_CA_BUNDLE` 时 `aws-sdk-go-v2` 直接报错 `unable to add custom RootCAs HTTPClient, has no WithTransportOptions, *http.Client`，导致 S3 驱动初始化失败（本机基线测试已 100% 复现）。 | 改用 vendored `awshttp.NewBuildableClient()`，通过 `WithTransportOptions` 注入配置并在 `LoadDefaultConfig` 后提取带自定义根证书与连接回收能力的 `*http.Transport`。 |
| **P0** | `cfg.Insecure`（`skip_tls_verify`）从未配置 `TLSClientConfig.InsecureSkipVerify = true`，仅在端点缺 scheme 时错误降级为 `http://`，导致 HTTPS 自签证书配置失效。 | 在 S3 客户端与七牛渲染客户端均正确落实 `TLSClientConfig.InsecureSkipVerify = true`；`endpointURL` 仅在 `cfg.DisableSSL` 时退回 `http://`；新增 `httptest.NewTLSServer` 回归测试。 |
| **P0** | `DriverCaps.AtomicMove` 声明为 `true`，但 S3 不具备原子移动/改名原语且 `Storage` 接口无改名方法，与宿主契约冲突。 | 将 `DriverCaps.AtomicMove` 修正为 `false`，并在驱动单测和子进程 `GetCapabilities` 测试中强制断言。 |
| **P0** | `internal/s3/render.go` 的 `doRenderRequest` 直接包装 `http.Client.Do` 返回的 `*url.Error`，会把带 `?imageMogr2/...&e=...&token=<AK>:<sig>` 的私有签名 URL 完整写入错误与日志。 | 新增 `sanitizeRenderTransportErr` 剥离 `*url.Error.URL` 并按 `remote.ErrUnreachable` 包装；同步加固 SDK `sanitizeWireMessage` 脱敏 `Bearer`、`access_key`/`secret_key`/`session_token`/`&token=`/`X-Amz-*`；新增哨兵凭据泄露回归测试。 |
| **P1** | `part_size` 与 `concurrency` 仅解析未生效，上传路径写死 `16 MiB` 与顺序上传。 | 兑现向后兼容语义：`part_size=0` 默认 `16 MiB`，非零值钳制至 `[5 MiB, 5 GiB]`（保持旧配置可读），并同步到 `MultipartStrategy()`、`MultipartPartSize` 与 `PutStream`；`concurrency=0` 默认 `1`，非零值在 `PutStream`/`writeMultipart` 启用有界并发上传（上限 `16`，受 `256 MiB` 单次内存预算保护）。 |
| **P1** | 缺少路径穿越校验、`size==0` 空对象走临时文件、`size>5GiB` 未切 multipart、越界 Range `416` 报错、缺少 `FieldError` 及 `401`/`403`/`5xx`/网络错误分类。 | 新增 `resolveObjectKey` 与 `normalizeKeyPrefix` 拒绝 `..` 与 `\x00`；`Put` 支持 `size==0` 零落盘与 `size>5GiB` 自动分片；`Get` 对存在对象 `416` 返回空 EOF；配置与入参错误包装 `ErrInvalidRequest` + `FieldError`；`normalizeErr` 映射 `401`/`403`/`502-504`/网络故障与上下文取消/超时。 |
| **P1** | `manifest.json` 原为 Windows-only、`build.ps1` 用 `Compress-Archive` 无确定性打包、无 Linux `build.sh` 与 `release-assets.json`。 | 升级为三平台模板 `manifest.json`，新增纯 Go 确定性打包器 `cmd/pack`、`build.ps1`、`build.sh`、`.gitattributes`、`.gitignore`、`main_unix_test.go` 与扩展版子进程 E2E。 |

### 1.1 实施记录初审意见整改闭环

对照 [lumichera-s3-alignment-implementation-review.md](./lumichera-s3-alignment-implementation-review.md) 完成全部 3 项整改（仅修订文档与外部验收流程/闸门定义，未改动任何 1,813 项构建输入文件或候选制品）：

1. **P1 · `G-04` `linux/arm64` 验收范围与原计划严格对齐**：撤销此前收窄的“arm64 架构回归集”表述，在 [实施流程](./lumichera-s3-alignment-implementation.md) §6.1 与本记录 §6 `G-04` 中与 [计划](./lumichera-s3-alignment-plan.md) 保持一致，要求 `windows/amd64`、`linux/amd64`、`linux/arm64` **全部拟发布平台各自独立执行同等全项 E2E**（含 `part_size`/`concurrency` 并发、取消、离线与升级/回滚、七牛渲染启用含 >20 MiB 拦截及关闭能力校验）；若缺少 `linux/arm64` 真机无法执行全项验收，须将 `linux/arm64` 移出本次发布目标并重打包。
2. **P1 · `G-06` 覆盖全部拟发布架构**：撤销“Windows + 至少一个 Linux 目标”表述，在 [实施流程](./lumichera-s3-alignment-implementation.md) §8 与本记录 §6 `G-06` 中与 [计划](./lumichera-s3-alignment-plan.md) 保持一致，要求 `windows/amd64`、`linux/amd64`、`linux/arm64` **全部拟发布平台分别独立执行并记录**签名目录选包安装、显式启用、绑定读写、升级/回滚与撤销阻断（含宿主重启后保持阻断）；未完成 `G-06` 的架构不得进入本次发布附件。
3. **P2 · `G-01` 源码清单更新顺序与干净树保证**：重排 [实施流程](./lumichera-s3-alignment-implementation.md) §3 与本记录 `G-01` 步骤，明确 `repro/source-manifest.sha256` 必须在首次 `git add`/提交**之前**生成并核对入库；若提交后需修改清单或任意构建输入，必须提交为新的候选提交并在该提交的干净工作树重跑两次构建、刷新全部摘要，确保 `vcs.modified=false`。
4. **P2（复审）· 计划文件头、目标段落与基线快照状态对齐**：更新 [对齐计划](./lumichera-s3-alignment-plan.md) 文件头为当前 **Local Candidate** 状态（同步标明 `G-01`–`G-06` 仍为 `PENDING`），将 §1 目标句改为历史起点表述并标明三平台本地候选已完成、剩余目标为 `G-01`–`G-06` 外部验收与发布闭环，并将第 2 节明确标注为“计划编写时项目基线（实施前历史快照）”，消除与实施流程和本记录之间的状态歧义。

---

## 2. 源码输入基线、SDK 补丁与构建环境

### 2.1 源码快照与 SDK 来源

| 项目 | 值 / 路径 | 说明 |
| --- | --- | --- |
| 目标独立插件仓库 | `https://github.com/Lumichera/lumichera_storage_s3.git`（待初始化并推送） | 当前工作目录尚未含 `.git`；建库提交并推送后须在干净提交重跑构建并刷新摘要。 |
| 构建输入文件清单 | [repro/source-manifest.sha256](./repro/source-manifest.sha256) | 共 **1,813** 个文件（根目录 `.gitattributes`、`build.ps1`、`build.sh`、`config.schema.json`、`go.mod`、`go.sum`、`main.go`、`main_test.go`、`main_unix_test.go`、`manifest.json` 及 `cmd/**`、`internal/**`、`vendor/**` 全量，UTF-8 无 BOM、LF、按路径排序；核对结果 0 缺失 / 0 不符）。 |
| 构建输入清单 SHA-256 | `5230c130f44be1440ae603577192729412a9a1606b515402ba3c28955c3c371b` | 不包含 `dist/`、本实施记录文档与计划文档。 |
| SDK 宿主基线 | `lumichera_service` `1.5.0`（`d0efaf88bb57542250f035024adc14a1b4bdba30`，2026-12-10 + 本地宿主工作树 Schema 强制校验对齐） | 见 [internal/sdk/README.md](./internal/sdk/README.md)。 |
| SDK 本地差异补丁 | [repro/sdk-local-changes.patch](./repro/sdk-local-changes.patch) | SHA-256：`5b034535334df7b13cbac171ef54a429d3e35dbfd238b7fc4e3398e2f297cfdf`。 |

全部相对宿主基线有本地加固或新增的 SDK 文件 SHA-256：

| SDK 文件 | SHA-256 |
| --- | --- |
| [internal/sdk/core/storage/plugin_grpc_server.go](./internal/sdk/core/storage/plugin_grpc_server.go) | `6e03d85894926fb8d1088a9aba94c0d6477b54fbf1873cec63876c5226a895cd` |
| [internal/sdk/core/storage/plugin_protocol.go](./internal/sdk/core/storage/plugin_protocol.go) | `286ea6077bda982602b36ca62b5e9d7ffd53f9f76c32b2e501b9cf34db5e8864` |
| [internal/sdk/core/storage/plugin_oauth_provider.go](./internal/sdk/core/storage/plugin_oauth_provider.go) | `f6c54d304235b582200d645e0115a689e094faf4c4b1a1d04fdc035cc2983177` |
| [internal/sdk/core/storage/plugin_session_validate.go](./internal/sdk/core/storage/plugin_session_validate.go) | `ea464c55a0d44bc774c1fd0a85a0fb455ca3a12d9bab3f191471713449d1c146` |
| [internal/sdk/core/storage/plugin_grpc_server_test.go](./internal/sdk/core/storage/plugin_grpc_server_test.go) | `ecc4364f5e9b814ea00d450063094f5e4bd58ad12554dd01e1a1513cfda403b9` |

### 2.2 构建环境与工具链版本

| 项 | 实际记录值 |
| --- | --- |
| 本次构建宿主机操作系统 | `Microsoft Windows NT 10.0.26300.0` |
| Go 工具链 | `go version go1.26.5 windows/amd64` |
| 编排脚本运行时 | Windows：`PowerShell 5.1.26100.10248`（[build.ps1](./build.ps1)）；Linux：`bash`（[build.sh](./build.sh)） |
| ZIP 打包器 | Go `1.26.5` 标准库 `archive/zip`（[cmd/pack/main.go](./cmd/pack/main.go)，纯 Go 跨平台一致实现，不依赖 .NET 或外部 `zip` 工具） |
| 构建命令 | Windows：`.\build.ps1`；Linux：`./build.sh`（默认目标 `windows/amd64`、`linux/amd64`、`linux/arm64`，均启用 `CGO_ENABLED=0`、`-mod=vendor -trimpath -ldflags '-s -w'`） |
| ZIP 确定性参数 | 条目顺序固定为 `config.schema.json`（`0644`）→ `manifest.json`（`0644`）→ 目标二进制（Linux `0755` 且 `CreatorVersion=Unix (3)`、`S_IFREG`，Windows `0644`），压缩方式 `Deflate`，所有条目 `Modified` 固定为 `2026-01-01T00:00:00Z` |

---

## 3. 代码与配置变更明细

| 文件 | 变更内容 |
| --- | --- |
| [internal/s3/s3.go](./internal/s3/s3.go) | 改用 `awshttp.NewBuildableClient()` 兼容 `AWS_CA_BUNDLE` 并落实 `cfg.Insecure` TLS 跳过校验；`DriverCaps.AtomicMove = false`；`endpointURL` 仅 `disable_ssl` 降级 `http://`；新增 `effectivePartSize` / `effectiveConcurrency`；新增 `resolveObjectKey` 拒绝 `..` 与 `\x00`；`Put` 支持 `size==0` 零落盘与 `size>5GiB` 自动分片；`Get` 处理存在对象 `416` 为空 EOF；`asReadSeeker` 与 `Materialize` 接入 `ctxReader` 和幂等 `sync.Once` 清理；`Close()` 同步回收 S3 与渲染客户端空闲连接；`normalizeErr` 完整分类 `ErrNotExist`、`unauthorized`、`permission_denied`、`remote.ErrUnreachable` 与上下文取消/超时并脱敏 `*url.Error`。 |
| [internal/s3/config.go](./internal/s3/config.go) | 新增 `normalizeKeyPrefix` 校验 `root`/`key_prefix` 禁止 `..` 与 `\x00`；`key_prefix` 优先于 `root`；全部配置校验错误统一附加 `storage.ErrInvalidRequest` 与 `storage.FieldError`。 |
| [internal/s3/stream.go](./internal/s3/stream.go) | 按实例 `effectivePartSize()` 计算分片；`PutStream` / `writeMultipart` 依据 `effectiveConcurrency` 实现顺序与有界并发分片上传（上限 `16`、单次 `256 MiB` 内存预算保护），出错或取消时立即终止其他分片并用独立超时清理未完成 multipart；参数校验包装 `storage.ErrInvalidRequest`。 |
| [internal/s3/resume.go](./internal/s3/resume.go) | `MultipartPartSize` 改用实例 `d.streamPartSize`；所有操作改用 `resolveObjectKey` 并为非法入参包装 `storage.ErrInvalidRequest`；`mapUploadErr` 脱敏 `ErrUploadSessionGone` 消息；`readSeeker` 接入 `ctxReader`。 |
| [internal/s3/render.go](./internal/s3/render.go) | 新增每实例 `newRenderHTTPClient(cfg)` 尊重 `cfg.Insecure` 并由 `Close()` 回收；新增 `MultipartStrategy()` 回传实例配置片长；新增 `sanitizeRenderTransportErr` 彻底剥离 `*url.Error` 中的签名 URL 与凭据；入参错误包装 `storage.ErrInvalidRequest` / `FieldError`。 |
| [main.go](./main.go) & [config.schema.json](./config.schema.json) | `buildInstance` 改用 `typed.MultipartStrategy()`；`config.schema.json` 补充 `part_size` 与 `concurrency` 生效范围与默认值说明（保持 UTF-8 无 BOM、LF、`validation.min: 0` 向后兼容）。 |
| [internal/sdk/core/storage/](./internal/sdk/core/storage/) | `plugin_protocol.go` 增强 `sanitizeWireMessage` 敏感键值与查询参数脱敏；`plugin_oauth_provider.go` 统一 `PluginStatusError`；`plugin_session_validate.go` 对齐宿主强制 `wantVersion > 0`；新增 `plugin_grpc_server_test.go`。 |
| [manifest.json](./manifest.json)、[cmd/pack/](./cmd/pack/)、[build.ps1](./build.ps1)、[build.sh](./build.sh)、[.gitattributes](./.gitattributes)、[.gitignore](./.gitignore) | 升级三平台模板 Manifest（`homepage` 指向 `https://github.com/Lumichera/lumichera_storage_s3`），新增纯 Go 确定性打包与校验工具 `cmd/pack`、双端构建脚本与 LF 行尾锁定。 |
| [main_test.go](./main_test.go) & [main_unix_test.go](./main_unix_test.go) | 扩展已打包二进制真实子进程夹具 E2E（覆盖 `--check`、`Describe`、无效令牌拒绝、非受信 CA mTLS 拒绝、Capabilities/Schema 校验、双实例 Root 隔离、`part_size` 策略传递、`testconfig` TTL 候选、Range/空对象、七牛渲染开关、跨子进程重启 multipart 续传、`CloseInstance` 幂等与 `BEFORE_DRIVER`、退出码 `2`/`1`、stdin 关闭与 `Shutdown(force=false/true)`），并新增 Linux/Unix `SIGTERM` 与进程组隔离测试。 |

---

## 4. 本地测试覆盖与验证记录（夹具环境，非真实宿主）

> **测试边界声明**：本节全部测试均在本地隔离环境下运行，对端 S3 与七牛渲染端点为本地 `httptest.Server` 替身，宿主 mTLS 控制面由本地夹具（`plugintransport`）扮演；**尚未覆盖真实 `lumichera_service` 宿主进程、真实宿主配置（`app.toml` / `/storage/*` API）、真实 S3-compatible 桶与真实七牛云测试账号**。

### 4.1 本地执行命令与结果

| 验证命令 | 结果 | 说明 |
| --- | --- | --- |
| `.\build.ps1`（两次清空 `dist/` 的独立干净构建） | **PASS**（exit 0，双次构建全部产物逐字节一致，`REPRO_MISMATCH=0`） | 通过 `internal/...`、`cmd/pack` 与 Windows 真实子进程 E2E（含 `--check`），生成并自检三平台 ZIP 与 `dist/release-assets.json`。 |
| `go test -mod=vendor -race -count=1 ./internal/s3 ./internal/qiniu ./internal/sdk/core/storage ./cmd/pack` | **PASS**（exit 0） | 无数据竞争（含并发 `PutStream` 分片上传竞态测试）。 |
| Linux 测试交叉编译（`GOOS=linux GOARCH=amd64/arm64 go test -mod=vendor -c`） | **PASS**（exit 0） | 含 `main_unix_test.go`（`SIGTERM` 与 Unix 进程组测试）与 `cmd/pack` 均通过 `linux/amd64` 与 `linux/arm64` 编译；真机 Linux 运行待 `G-03` 实测。 |
| `go version -m`（三目标 staging 二进制） | **PASS** | 三个目标均满足 `CGO_ENABLED=0`、`-trimpath=true`、对应 `GOOS`/`GOARCH`；因尚未初始化 `.git`，当前二进制尚未嵌入 `vcs.revision`，待建库提交后须重构建以补齐 `vcs.revision` 与 `vcs.modified=false`。 |
| `repro/source-manifest.sha256` 逐项校验 | **PASS** | 1,813 项构建输入文件全部核对通过（`missing=0`、`mismatch=0`）。 |

---

## 5. 候选制品完整性摘要与重复构建核对

> **摘要语义说明**：下表 SHA-256 为当前本地候选制品（基于 `repro/source-manifest.sha256` = `5230c130f44be1440ae603577192729412a9a1606b515402ba3c28955c3c371b` 在 §2.2 工具链下两次独立干净构建，`REPRO_MISMATCH=0`）的完整性摘要。在初始化独立 Git 仓库并提交后，因 Go 会嵌入 `vcs.revision`，**必须**在干净提交上重跑 `.\build.ps1` 并刷新下表与 §6 的全部摘要后再执行外部验收与发布。

| 候选制品 / 配套文件 | 大小（字节） | 编码 / 结构校验 | 完整性摘要（SHA-256） |
| --- | --- | --- | --- |
| [lumichera_storage_s3-1.0.0-windows-amd64.zip](./dist/lumichera_storage_s3-1.0.0-windows-amd64.zip) | `7,605,898` | 根目录仅含 `config.schema.json`、`manifest.json`（`windows`/`amd64`）、`storage-plugin-s3.exe`，固定时间戳，包内 Schema 摘要一致 | `9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01` |
| [lumichera_storage_s3-1.0.0-linux-amd64.zip](./dist/lumichera_storage_s3-1.0.0-linux-amd64.zip) | `7,400,141` | 根目录仅含 `config.schema.json`、`manifest.json`（`linux`/`amd64`）、`storage-plugin-s3`（ELF、`0755`、`CreatorVersion=Unix`），固定时间戳，包内 Schema 摘要一致 | `488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d` |
| [lumichera_storage_s3-1.0.0-linux-arm64.zip](./dist/lumichera_storage_s3-1.0.0-linux-arm64.zip) | `6,647,976` | 根目录仅含 `config.schema.json`、`manifest.json`（`linux`/`arm64`）、`storage-plugin-s3`（ELF、`0755`、`CreatorVersion=Unix`），固定时间戳，包内 Schema 摘要一致 | `913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060` |
| `dist/staging/windows-amd64/storage-plugin-s3.exe` | `22,522,880` | `windows/amd64`、`CGO_ENABLED=0`、`-trimpath=true`、`--check` 返回 0 | `3bb09accefeb232a742278f48f03d73bbabd0bd0971ae01c599c543fd25e99b3` |
| `dist/staging/linux-amd64/storage-plugin-s3` | `21,880,994` | `linux/amd64`、`CGO_ENABLED=0`、`-trimpath=true`、ELF 可执行文件 | `f8073e9caa6993b5f6816a85ebb9f0c36a04890d225aadb7a04300a4e008f3b2` |
| `dist/staging/linux-arm64/storage-plugin-s3` | `19,923,106` | `linux/arm64`、`CGO_ENABLED=0`、`-trimpath=true`、ELF 可执行文件 | `cde5f64eea9b632a7126dc42f94884e4b28ce9f92f1f2c414cce472fb5f60f6a` |
| [config.schema.json](./config.schema.json) | `6,350` | UTF-8 无 BOM、LF、与编译期内嵌及全部 ZIP 内字节完全一致 | `ddde59fb13265525d69755805144fb010f4767a714de6b10aaac777fa11fd03f` |
| [release-assets.json](./dist/release-assets.json) | `612` | UTF-8 无 BOM、LF，V1 格式，声明 `windows/amd64`、`linux/amd64`、`linux/arm64`（`min_service_version: "1.5.0"`、`max_service_version: ""`） | `a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c` |

---

## 6. 外部验收与发布闸门记录表（Release Gate）

> **发布退出条件（硬闸门）**：以下 `G-01` 至 `G-06` 均为正式发布**必需（Required）**项。任一闸门未达到 `PASS`、缺少可追溯证据、或所验收候选 ZIP / `release-assets.json` SHA-256 与实际发布附件不一致时，本版本严格保持 **Local Candidate** 状态，不得标记为完成官方目录验收或提交正式签名发布。
>
> **当前本地候选集合（未含 Git `vcs.revision`，待 `G-01` 建库封板后重建刷新）**：
> - `windows/amd64` ZIP：`9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01`
> - `linux/amd64` ZIP：`488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d`
> - `linux/arm64` ZIP：`913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060`
> - `release-assets.json`：`a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c`

| 闸门 | 验收项目 | 必需 | 执行日期 | 工具 / 环境基线（不含凭据） | 候选制品 SHA-256（三平台 ZIP + `release-assets.json`） | 状态 | 证据位置 | 失败处置与复测结果 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `G-01` | 独立插件仓库建库封板与 `homepage` 闭环：在首次 `git add`/提交**之前**生成并核对 `repro/source-manifest.sha256` 随候选提交入库（若后续修改清单须提交为新候选提交），推送至 `https://github.com/Lumichera/lumichera_storage_s3.git`，在干净工作树重跑两次 `.\build.ps1` 确认三平台二进制嵌入一致 `vcs.revision` 且 `vcs.modified=false`、`REPRO_MISMATCH=0`，刷新全部摘要 | 是 | _待执行_ | 仓库：`Lumichera/lumichera_storage_s3`；固定提交：`TBD`；Go `go1.26.5` | win/amd64: `9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01`<br>linux/amd64: `488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d`<br>linux/arm64: `913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060`<br>release-assets: `a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c` | `PENDING` | _待补充（远端 commit URL、重构建摘要与 `go version -m`）_ | _无_ |
| `G-02` | `lumichera_plugins_control` 静态验包：对全部拟发布平台执行 `inspect` 与整版 `verify-release --plugin-id lumichera_storage_s3 --tag v1.0.0 --no-prerelease` | 是 | _待执行_ | Control CLI 固定提交：`34221bda67cca3add57b5dafe0b6e2ca7d696b0d` | win/amd64: `9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01`<br>linux/amd64: `488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d`<br>linux/arm64: `913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060`<br>release-assets: `a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c` | `PENDING` | _待补充（CLI 完整输出日志）_ | _无_ |
| `G-03` | 真实三平台宿主接入验收：Linux 端运行 `./build.sh`（覆盖 `--check`、`SIGTERM` 与进程组回收）；各拟发布平台解包至 `<app_dir>/expand/lumichera_storage_s3/`、重启扫描、显式启用进入 `ready`、核对 `/storage/support` & `/storage/schema`（`ETag`/304/摘要漂移拒绝）与 mTLS 正反向校验 | 是 | _待执行_ | 目标宿主版本：`TBD`（>= `1.5.0`）；必验平台：`windows/amd64`、`linux/amd64`、`linux/arm64`（缺真机则移出正式发布） | win/amd64: `9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01`<br>linux/amd64: `488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d`<br>linux/arm64: `913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060`<br>release-assets: `a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c` | `PENDING` | _待补充（三平台宿主日志、Linux `./build.sh` 日志与 API 响应）_ | _无_ |
| `G-04` | 真实宿主 + 隔离 S3-compatible 测试桶与七牛渲染端到端验收：`windows/amd64`、`linux/amd64`、`linux/arm64` **全部拟发布平台各自独立执行同等全项 E2E**（`testconfig`、绑定、CRUD/空对象/Range/前缀、multipart 跨重启恢复、`part_size`/`concurrency` 并发流上传、取消、离线与升级/回滚、七牛渲染启用含 >20 MiB 拦截与关闭能力校验）；若某平台缺真机无法完成全项验收，须移出本次发布并重打包 | 是 | _待执行_ | 目标宿主版本：`TBD`（>= `1.5.0`）；必验平台：`windows/amd64`、`linux/amd64`、`linux/arm64`（均全项 E2E）；隔离 S3 桶与七牛测试环境标识：`TBD`（禁止记录凭据） | win/amd64: `9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01`<br>linux/amd64: `488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d`<br>linux/arm64: `913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060`<br>release-assets: `a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c` | `PENDING` | _待补充（三平台各自完整的测试记录与回读校验）_ | _无_ |
| `G-05` | Registry 首次登记与 GitHub Release 审核：提交 `registry/plugins/lumichera_storage_s3.yaml` 并递增 `catalog_revision`；发布 `v1.0.0`（指向候选提交）并上传同版 ZIP + `release-assets.json`；审核日志明确通过全部附件的真实 `asset_id` 与 `download_url` 核验 | 是 | _待执行_ | `lumichera_plugin_registry` 基线：`origin/main`；插件仓库：`Lumichera/lumichera_storage_s3`；Tag：`v1.0.0` | win/amd64: `9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01`<br>linux/amd64: `488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d`<br>linux/arm64: `913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060`<br>release-assets: `a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c` | `PENDING` | _待补充（登记 PR、Release URL、审核日志）_ | _无_ |
| `G-06` | 受保护环境 TUF 签名发布与终端安装/撤销验收：`sign-publish` 上线、商店刷新、在 `windows/amd64`、`linux/amd64`、`linux/arm64` **全部拟发布平台分别独立执行并记录**按版本与摘要自动选包安装、显式启用、绑定读写、升级/回滚、撤销规则阻止安装/启用且宿主重启后仍保持阻断（未验架构不得进入正式发布附件） | 是 | _待执行_ | `sign-publish` Run ID：`TBD`；必验平台：`windows/amd64`、`linux/amd64`、`linux/arm64`（各自独立记录） | win/amd64: `9f4b83cd2d976f4975b71a9b3284800b5d1de948cc53162b8db943c10d964f01`<br>linux/amd64: `488e24a26506110cfde4ff566b575507de141bfade9357df869dc1ba67e8475d`<br>linux/arm64: `913cef4079bf4c1f27c408da468858bb0d397019def1d94ed6265e0f7e142060`<br>release-assets: `a0cb2b9a764d899082b7081b091fb48e7c1c6a17b4acaf1b43f445666be9ea3c` | `PENDING` | _待补充（`sign-publish` Run、在线验签及三平台各自的安装/升级回滚/撤销阻断日志）_ | _无_ |

### 6.1 外部命令参考（供本机宿主终端执行 `G-02` 使用）

在检出提交 `34221bda67cca3add57b5dafe0b6e2ca7d696b0d` 的 `lumichera_plugins_control` 仓库根目录运行：

```powershell
python -m app.cli inspect C:\Users\Mazel\OneDrive\lumichera_storage_s3\dist\lumichera_storage_s3-1.0.0-windows-amd64.zip --os windows
python -m app.cli inspect C:\Users\Mazel\OneDrive\lumichera_storage_s3\dist\lumichera_storage_s3-1.0.0-linux-amd64.zip --os linux
python -m app.cli inspect C:\Users\Mazel\OneDrive\lumichera_storage_s3\dist\lumichera_storage_s3-1.0.0-linux-arm64.zip --os linux
python -m app.cli verify-release --plugin-id lumichera_storage_s3 --release-assets C:\Users\Mazel\OneDrive\lumichera_storage_s3\dist\release-assets.json --tag v1.0.0 --no-prerelease
```
