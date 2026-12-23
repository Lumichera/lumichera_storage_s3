# Lumichera S3 存储插件对齐计划

- **计划日期**：2026-12-23
- **计划状态**：**本地候选（Local Candidate）** — 本地代码/SDK 对齐、单元测试与竞态检测、Windows 本地子进程夹具测试、Linux 测试交叉编译及三平台确定性构建已完成（详见[实施流程](./lumichera-s3-alignment-implementation.md)与[实施记录](./lumichera-s3-alignment-implementation-record.md)）；`G-01` 至 `G-06` 外部验收与发布闸门仍为 `PENDING`，未完成全部闸门前不进入正式发布。
- **目标插件**：`lumichera_storage_s3`（`Storage` / `managed`，`storage_type: s3`）
- **目标平台**：`windows/amd64`、`linux/amd64`、`linux/arm64`

## 1. 规范基线与目标

本计划以 Lumichera《插件开发与调试指南》为规范基线，读取版本为 `7be8e5f8e581e6c8b449b794a0998527df073249`（2026-12-23；本机路径：`F:\git\lumichera_plugin_registry\docs\lumichera-plugin-development-debugging-guide.md`）。主要对照第 2、3、6、8 章及附录 A 的 Manifest、Managed Storage、数据面、打包、Registry 和验收要求。Google Drive 复审意见作为多平台证据和发布闸门的流程参考；其中 OAuth、Drive 分段续传等专属要求不直接套用到 S3。

本计划起草时，S3 插件为 Windows-only 本地候选；目标是在保留 Managed Storage v1 / gRPC mTLS 契约的前提下将其整理到可审计的三平台候选，生成每个平台独立的 ZIP 和 `release-assets.json`，验证实际 Linux 进程行为，并以可追溯源码、制品摘要和真实宿主证据完成 Registry 发布闭环。当前本地代码/SDK 对齐与三平台确定性 Local Candidate 构建已完成，剩余目标是完成 `G-01` 至 `G-06` 外部验收与发布闭环。

平台列入清单前必须先通过对应平台的构建、进程级和真实宿主验收。`linux/amd64` 与 `linux/arm64` 均属于本计划目标；若缺少 arm64 真机或等效宿主，arm64 不得仅凭交叉编译结果标为已支持，也不得进入正式附件清单。

## 2. 计划编写时项目基线（实施前历史快照）

> 本节保留 2026-12-23 计划编写时的原始项目基线作为历史差距对照；本地代码对齐、三平台确定性构建产物及最新 SHA-256 摘要见[实施记录](./lumichera-s3-alignment-implementation-record.md)。

| 项目 | 计划编写时观察 | 对齐要求 |
| --- | --- | --- |
| 插件身份 | `lumichera_storage_s3`，版本 `1.0.0`，类型 `Storage`，驱动类型 `s3`；最低宿主版本为 `1.5.0`。 | 保持 Manifest、入口 `pluginID` / `pluginVersion`、`GetCapabilities` 与 Registry 身份完全一致。若 `1.0.0` 已成为不可变的已批准版本，修复必须递增版本。 |
| Managed 协议 | 入口调用 SDK 的 `RunManagedPlugin`，嵌入 `config.schema.json`；Manifest 声明 `grpc/1/mtls`、stdin bootstrap 和 `--check`。 | 保持 `protocol_version: "1"`、`storage_protocol_version: "1"`、唯一 `storage_type`、Schema 内嵌摘要与包内 Schema 字节一致。 |
| 平台声明 | [manifest.json](./manifest.json) 目前仅声明 `windows/amd64`。 | 经逐平台验收后声明 Windows、Linux amd64 和 Linux arm64；清单与三份包及 `release-assets.json` 一致。 |
| 构建 | [build.ps1](./build.ps1) 只接受 Windows/amd64 主机，构建 Windows EXE、跑本地测试与已打包子进程测试，再用 `Compress-Archive` 生成 ZIP。 | 增加可复现的 Windows/Linux 构建入口和跨平台打包器；交叉编译通过不替代目标平台上的进程验收。 |
| 当前制品 | `dist` 当前有 `lumichera_storage_s3-1.0.0-windows-amd64.zip`（7,378,244 字节，2026-12-21）及 `storage-plugin-s3.exe`（22,494,208 字节）；未发现 `release-assets.json`。 | 当前 ZIP 作为旧候选记录，不作为新计划验收证据。变更 Manifest、构建输入或打包逻辑后统一重建并更新所有摘要。 |
| 源码来源 | 当前工作目录没有 Git 元数据；`go.mod` 使用 Go `1.26.0` 和仓库内 `vendor/`。 | 建立或确认独立 Git 仓库，记录远端、固定 commit、Go 工具链、SDK 来源、SDK 本地差异及构建输入清单。 |
| SDK 基线 | [internal/sdk/README.md](./internal/sdk/README.md) 记录 `lumichera_service` `1.5.0`、基线提交 `d0efaf88bb57542250f035024adc14a1b4bdba30`，同步日期为 2026-12-20。 | 按目标宿主源码和当前指南逐文件复核 SDK；记录实际来源和差异，协议 `.proto` 与生成代码成套核对，不整体覆盖本地补丁。 |
| 数据面能力 | [internal/s3/s3.go](./internal/s3/s3.go) 声明 `RangeRead=true`、`AtomicMove=true`、`Append=false`、`LocalPath=false`；提供 multipart 上传和可选七牛缩略图。 | 声明的能力须与实例能力和实际接口一致；各目标平台都验证 Range、对象操作、multipart 恢复和可选渲染。 |
| 配置行为 | Schema 暴露 `part_size`、`concurrency`；生产代码解析这两个值，但当前上传策略使用固定 `16 MiB` 分片并按顺序上传，未在生产路径使用配置值。 | 实施前确定配置契约：建议让非零配置真实控制分片策略和并发，零值使用明确默认值；若暂不支持，应兼容旧配置并在 Schema/文档中明确弃用或无效语义。不得保留看似生效的静默空配置。 |
| 测试基础 | 有驱动 fake 测试、插件子进程/代理测试、multipart 跨插件重启恢复测试、Qiniu mock 测试及环境变量控制的 Qiniu live 测试。 | 现有用例作为基线，不将测试文件存在视为已通过；计划执行时记录结果。真实 S3/Qiniu 凭据只通过受控环境注入，不写入仓库或日志。 |

## 3. 差距与优先级

### P0：发布身份和源码可追溯性

- 为 S3 源码建立独立 Git 仓库，记录固定 commit、远端 URL、干净工作树状态和版本标签。
- 决定 `manifest.json` 的 `homepage` 是否改为独立插件仓库。该字段变更必须触发三平台重建，并刷新 ZIP、`release-assets.json`、源码清单及所有闸门记录中的摘要。
- 生成可复核的构建输入 SHA-256 清单；记录 Go 版本、OS/架构、构建参数、SDK 基线与本地差异补丁。生成物 `dist/` 不作为源码输入。
- 只有在制品与固定 commit 对应后才进入静态验包和宿主联调。

### P0：三平台构建、打包和清单

- 将构建入口拆成原生 Windows PowerShell 与 Linux shell 两种；支持默认三目标矩阵，也允许显式指定目标。
- Windows 输出 `storage-plugin-s3.exe`；Linux 输出无 `.exe` 后缀的 `storage-plugin-s3`。每个 ZIP 根目录至少含该平台二进制、`manifest.json` 和 `config.schema.json`。
- 用 Go `archive/zip` 实现稳定的条目顺序、权限位和时间戳；Linux 二进制在 ZIP 中保留可执行权限。打包器校验 ZIP 路径安全、平台二进制格式、包内 Schema 与嵌入字节一致，并生成 V1 `release-assets.json`。
- `release-assets.json` 每条记录分别声明 `windows/amd64`、`linux/amd64`、`linux/arm64` 和 `min_service_version: "1.5.0"`；禁止 `managed` Storage 使用 `any/any`。
- 对每个平台运行独立 `--check`、校验精确输出、Manifest 必需文件、Schema UTF-8/LF 和 SHA-256；构建同一输入两次，确认 EXE、ZIP、附件清单可重复。
- Linux 发布前需在原生 Linux 环境验证启动、SIGTERM、stdin 关闭、进程组回收和优雅停机。Windows 构建机上的 Linux 交叉编译只作为编译证据。

### P1：配置与数据面契约

- 对齐 `part_size` / `concurrency` 的 Schema、配置解析、`MultipartStrategy`、流式上传实现和测试。明确零值默认、最小/最大值、S3 multipart 限制及并发资源上限；旧配置保持可读。
- 验证 `root` 与 `key_prefix` 的优先级及前缀只应用一次；错误路径不能越出配置前缀。
- 用错误响应测试验证无桶、无对象、权限拒绝、请求超时/取消、multipart 失效和不确定副作用的错误映射；日志不得包含 AK/SK、session token 或签名 URL。
- 保持声明能力与实际行为一致：Range 读取只取目标区间；核实原实现 `AtomicMove=true` 是否符合宿主契约（已确认 S3 不满足原子改名语义，须撤下为 `AtomicMove=false`）；Append 不声明；`LocalPath=false` 的消费者通过 Materialize 工作。
- 七牛缩略图作为 S3 插件的可选能力单独验收：默认关闭时不暴露 `ThumbRenderer`；启用时检查私有签名、尺寸限制、Root 前缀和失败回退。

### P1：测试证据与 SDK/宿主兼容

- 本地基线：`go test -mod=vendor -count=1 ./...`；驱动和 SDK 关键包再运行 race 检查。
- Windows 原生测试覆盖打包后的 EXE、bootstrap stdin、mTLS、Health、Capabilities、Schema 摘要、实例创建/关闭和 Shutdown。
- Linux amd64/arm64 分别执行原生测试二进制与打包子进程 E2E；增加 Unix 信号/进程组测试，确认退出码和资源回收符合宿主要求。
- 三个平台都通过对应的目标宿主启动、mTLS 正反向认证、Schema API 和存储绑定验收；目标宿主必须 `>=1.5.0`。
- 使用本地 fake 做快速回归；再用隔离 S3-compatible 测试桶完成真实服务验收。Qiniu live test 单独验证服务端签名及 imageMogr2 结果。

### P1：Registry 和外部发布闭环

- 在固定提交的 `lumichera_plugins_control` 根目录，对三份 ZIP 分别运行 `inspect`，对附件清单运行 `verify-release`；CLI 的静态通过不能代替宿主运行验收。
- GitHub Release 上传三份 ZIP 和同一版本的 `release-assets.json`；禁止原地替换已批准版本附件。
- Registry 首次登记需绑定独立代码仓库并递增 `catalog_revision`。候选审核须有真实 `asset_id` 与 `download_url` 身份核验通过证据，不接受降级警告。
- 受保护环境完成 TUF 签名发布后，验证宿主刷新、按版本与摘要安装、首次显式启用、绑定读写、升级回滚及撤销阻断。

## 4. 建议实施路线

### 阶段 1：固定来源和发布身份

- [ ] 确认独立仓库远端、主页和首个候选版本策略。
- [ ] 入库并固定 commit；保存源码输入 SHA-256 清单、SDK 差异、Go 工具链和构建环境记录。
- [ ] 对照当前指南和目标宿主源码复核 Manifest、Schema、启动参数、错误语义与 SDK 快照；形成实现前差距清单。

**退出条件**：来源可追溯；主页决策落定；目标宿主基线和最低版本 `1.5.0` 已核对。

### 阶段 2：收敛配置和构建行为

- [ ] 决定并实现 `part_size`、`concurrency` 的有效语义和向后兼容规则。
- [ ] 增加 Linux 原生测试适配（含信号与进程组退出）；将 build 脚本重组为可指定三目标的平台流程。
- [ ] 增加 Go 确定性 ZIP 打包器和测试；按目标平台渲染 Manifest 与附件清单。
- [ ] 只在三平台的静态构建与 `--check` 可通过后更新 Manifest 的 `compatibility`。

**退出条件**：每个平台都能构建；包内文件和 Schema 摘要通过校验；同一输入重复打包结果一致。

### 阶段 3：本地测试和原生平台验收

- [ ] 运行完整 Go 测试、race 检查和打包后 Windows 子进程 E2E。
- [ ] 在 Linux/amd64、Linux/arm64 原生主机分别运行子进程 E2E，覆盖 stdin bootstrap、mTLS、Health、Capabilities、Schema、SIGTERM 和关闭回收。
- [ ] 在三平台分别验证对象 CRUD、Range、前缀、取消、错误映射、multipart 跨进程恢复；核对完整对象大小与内容。
- [ ] 在三平台对每个候选 ZIP 执行静态包结构与 Manifest 检查；记录命令、环境、commit 和摘要。

**退出条件**：所有目标平台的本地进程级证据齐全；未完成平台不得进入 Registry 附件清单。

### 阶段 4：真实宿主和后端联调

- [ ] 将对应平台候选包放入 `<app_dir>/expand/lumichera_storage_s3/`，重启并显式启用；确认状态为 `ready`。
- [ ] 三个平台分别检查 `/storage/support`、`/storage/schema`、ETag/304、Schema 摘要和有效/无效 mTLS 客户端认证。
- [ ] 三个平台分别绑定隔离 S3-compatible 测试桶，运行 `testconfig` 和真实对象读写、区间读取、multipart 上传、中断后重启续传、删除及宿主重启恢复。
- [ ] 三个平台分别执行 Qiniu live 渲染验收（有效凭据只在安全环境提供）；若本次候选不启用渲染，仍验证能力关闭时宿主不暴露该能力。
- [ ] 测试插件离线、重启、升级/回滚时宿主诊断、原绑定和远端对象状态。

**退出条件**：三平台真实宿主启动与数据面均通过；证据中记录平台、宿主版本、插件 commit、包摘要和结果，不记录凭据。

### 阶段 5：静态发布、签名与安装验证

- [ ] 在 Control CLI 固定提交上执行 Windows、Linux amd64、Linux arm64 三份 `inspect` 和 `verify-release`，保存完整输出。
- [ ] 提交 Registry 登记或版本候选变更；确认 Release 标签、ZIP、附件清单与三平台摘要一致。
- [ ] 核验真实 Release asset 身份，通过审核和受保护环境 TUF 签名发布。
- [ ] 从签名目录安装候选，显式启用并绑定读写；验证升级、回滚和撤销行为。

**退出条件**：所有发布闸门 PASS 且每个平台的验收摘要与实际 Release 附件摘要一致，方可从 Local Candidate 标记为正式验收完成。

## 5. 发布验收闸门

| 闸门 | 必需证据 | 平台范围 | 初始状态 |
| --- | --- | --- | --- |
| G-01 来源与身份 | 独立仓库 URL、固定 commit、源码输入清单、SDK 基线/差异、`homepage` 决策和版本策略 | 全部 | PENDING |
| G-02 构建与静态验包 | 三个平台 ZIP、`release-assets.json`、构建日志、重复构建对比、三个 `--check` 输出、Control CLI `inspect` / `verify-release` 输出和 SHA-256 | Windows/amd64、Linux/amd64、Linux/arm64 | PENDING |
| G-03 宿主运行 | 目标宿主版本、安装路径、显式启用、`ready`、bootstrap、mTLS 正反向认证、Health、Capabilities、Schema/ETag 证据 | 每个平台独立执行 | PENDING |
| G-04 存储端到端 | `testconfig`、绑定、真实 S3-compatible endpoint CRUD/Range/multipart/进程重启恢复/对象内容校验；Qiniu live 渲染或关闭能力验证 | 每个平台独立执行 | PENDING |
| G-05 Registry / Release | 登记 PR、Release URL/tag、三份真实 `asset_id` / `download_url` 核验、附件大小和摘要、审批记录 | 三平台附件整体核对 | PENDING |
| G-06 签名与安装 | TUF `sign-publish` Run、在线目录验签、摘要安装、显式启用、读写、升级/回滚/撤销阻断记录 | Windows/amd64、Linux/amd64、Linux/arm64 分别记录 | PENDING |

**摘要更新规则**：所有闸门引用同一版本的三平台 ZIP SHA-256 和 `release-assets.json` SHA-256。任何清单、Schema、源码、版本或打包器变化都必须重建制品，并同步刷新全部受影响摘要；不使用“同上”代替摘要集合。

## 6. 执行命令参考

以下为三平台构建命令参考（Control CLI 固定提交 `34221bda` 静态验包命令见[实施流程](./lumichera-s3-alignment-implementation.md)与[实施记录](./lumichera-s3-alignment-implementation-record.md)）。

```powershell
$env:CGO_ENABLED = '0'
.\build.ps1 -Targets windows/amd64,linux/amd64,linux/arm64
```

```sh
CGO_ENABLED=0 ./build.sh --targets windows/amd64,linux/amd64,linux/arm64
```

目标包名：

- `lumichera_storage_s3-<version>-windows-amd64.zip`
- `lumichera_storage_s3-<version>-linux-amd64.zip`
- `lumichera_storage_s3-<version>-linux-arm64.zip`
- `dist/release-assets.json`

上述构建命令接口已在 [build.ps1](./build.ps1)、[build.sh](./build.sh) 与 [cmd/pack/main.go](./cmd/pack/main.go) 中落地；跨平台 `go build` 成功仍不等于目标平台真实进程与宿主验收通过（仍须逐平台通过 `G-03` 至 `G-06`）。

## 7. 变更边界与待确认事项

- 保持插件 ID、Storage v1、gRPC/1/mTLS 和 S3 对象键契约稳定；不在本次对齐中加入 Drive OAuth、Drive folder 模型或其他存储协议。
- [manifest.json](./manifest.json) 已将 `homepage` 更新为 `https://github.com/Lumichera/lumichera_storage_s3`；当前工作区仍无 Git 元数据，待 `G-01` 初始化推送并在干净提交重建后再锁定 commit 与远端状态。
- Linux arm64 纳入目标矩阵，但必须有 arm64 原生运行环境或等效真实宿主证据。未取得该证据时只保留为待验目标，不进入发布 Manifest。
- `part_size` / `concurrency` 已按字段名兑现并对既有配置保持兼容（`part_size=0` 默认 `16 MiB`、非零值钳制在 `[5 MiB, 5 GiB]`；`concurrency=0` 默认 `1`、非零值启用并发上限 `16` 并受 `256 MiB` 单次流上传内存预算保护）。
- 真实 S3-compatible 测试服务和隔离桶、Qiniu 测试对象及授权由执行环境提供；文档、构建日志和测试报告不得包含凭据。

## 8. 参考文件

- [Manifest](./manifest.json)
- [配置 Schema](./config.schema.json)
- [构建脚本（Windows）](./build.ps1)
- [构建脚本（Linux）](./build.sh)
- [确定性打包器](./cmd/pack/main.go)
- [插件入口](./main.go)
- [实施流程](./lumichera-s3-alignment-implementation.md)
- [实施记录](./lumichera-s3-alignment-implementation-record.md)
- [复审意见](./lumichera-s3-alignment-implementation-review.md)
- [SDK 快照说明](./internal/sdk/README.md)
- [S3 驱动](./internal/s3/s3.go)
- [流式上传](./internal/s3/stream.go)
- [multipart 恢复](./internal/s3/resume.go)
- [插件进程端到端测试](./internal/s3/plugin_e2e_test.go)
- [S3 驱动测试](./internal/s3/s3_test.go)
- [Qiniu live 测试](./internal/qiniu/live_test.go)
- [Google Drive 对齐复审参考](../lumichera_storage_googledrive/lumichera-googledrive-alignment-implementation-review.md)
