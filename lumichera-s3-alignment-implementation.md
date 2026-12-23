# Lumichera S3 存储插件对齐实施流程

- **文档日期**：2026-12-23
- **目标插件**：`lumichera_storage_s3`（`Storage` / `managed`，`storage_type: s3`，`version: 1.0.0`）
- **目标平台**：`windows/amd64`、`linux/amd64`、`linux/arm64`（最低宿主版本 `1.5.0`）
- **当前阶段**：本地对齐与三平台候选构建已完成（`Local Candidate`）；待按本流程依次完成 `G-01` 至 `G-06` 外部封板、验包、真实宿主/后端联调与发布闭环。
- **配套文档**：
  - 规范与范围定义：[lumichera-s3-alignment-plan.md](./lumichera-s3-alignment-plan.md)
  - 变更明细与闸门台账：[lumichera-s3-alignment-implementation-record.md](./lumichera-s3-alignment-implementation-record.md)
  - 规范基线：[插件开发与调试指南](file:///F:/git/lumichera_plugin_registry/docs/lumichera-plugin-development-debugging-guide.md)（提交 `7be8e5f8e581e6c8b449b794a0998527df073249`）

---

## 1. 实施总览流程

```mermaid
flowchart TD
    S0["阶段 0：规范审阅与基线核对<br/>(已完成)"] --> S1["阶段 1：代码/SDK 对齐与本地构建测试<br/>(已完成 · Local Candidate)"]
    S1 --> S2["阶段 2 (G-01)：独立 Git 建库推送与干净树重建<br/>锁定 commit_sha、vcs.revision 与源码清单"]
    S2 --> S3["阶段 3 (G-02)：Control CLI 静态验包<br/>固定提交 34221bda inspect + verify-release"]
    S3 --> S4["阶段 4 (G-03)：真实宿主接入与 Linux 原生运行<br/>./build.sh + 扫描启用 + Schema/mTLS 验收"]
    S4 --> S5["阶段 5 (G-04)：隔离 S3 桶与七牛渲染端到端<br/>CRUD/Range/multipart 续传/并发/渲染开关"]
    S5 --> S6["阶段 6 (G-05)：GitHub Release 与 Registry 登记审核<br/>Tag 对齐 + asset_id/download_url 核验"]
    S6 --> S7["阶段 7 (G-06)：TUF 签名发布与终端安装/撤销验收<br/>商店刷新/摘要安装/读写/升级回滚/撤销阻断"]
    S7 --> DONE["全部闸门 PASS<br/>结束 Local Candidate 状态"]
```

### 硬性流程约束

1. **摘要单源同步**：任意源码、`manifest.json`、`config.schema.json`、版本、打包器或 Git 提交变化，都必须清空 `dist/` 重新构建，并同步刷新 [lumichera-s3-alignment-implementation-record.md](./lumichera-s3-alignment-implementation-record.md) §5 与 §6 全部闸门中的三平台 ZIP 与 `release-assets.json` SHA-256（禁止用“同上”省略）。
2. **平台准入红线**：未在对应原生平台通过 `G-03`、`G-04` 全项与 `G-06` 验收的架构，不得进入正式发布的 `release-assets.json` 与 GitHub Release 附件；若缺少 `linux/arm64` 真机，须按阶段 3 的剪裁步骤以 `-Targets windows/amd64,linux/amd64` 重新打包后再执行 `G-02`–`G-06`。
3. **版本不可变原则**：已批准发布的版本附件不得原地替换；任何发布后修复必须递增 `manifest.json` 与 `main.go` 中的 `version` 后全流程重走。
4. **凭据零落盘原则**：S3 `access_key` / `secret_key` / `session_token`、七牛签名 URL、mTLS 私钥与会话令牌严禁写入仓库、实施记录、构建日志或截图。

---

## 2. 阶段 1：本地代码/SDK 对齐与确定性构建（已完成基线）

本阶段已完成全部代码修复与本地验证，作为后续外部闸门的输入基线：

1. **SDK 对齐**：完成 [plugin_protocol.go](./internal/sdk/core/storage/plugin_protocol.go) 脱敏加固、[plugin_oauth_provider.go](./internal/sdk/core/storage/plugin_oauth_provider.go) 统一 `PluginStatusError`、[plugin_session_validate.go](./internal/sdk/core/storage/plugin_session_validate.go) 强制 `wantVersion > 0` 与 [plugin_grpc_server_test.go](./internal/sdk/core/storage/plugin_grpc_server_test.go) 回归测试，差异补丁存档于 [repro/sdk-local-changes.patch](./repro/sdk-local-changes.patch)。
2. **S3 驱动与配置对齐**：完成 `awshttp.NewBuildableClient()`（兼容 `AWS_CA_BUNDLE`）与 `insecure` TLS 配置、`DriverCaps.AtomicMove = false`、七牛渲染错误脱敏、`part_size` / `concurrency` 生效与向后兼容、路径穿越校验、空对象/大对象/`416` 边界与错误映射。
3. **三平台确定性打包与测试**：完成 [manifest.json](./manifest.json) 多平台模板、`cmd/pack` 纯 Go 打包器、[build.ps1](./build.ps1) / [build.sh](./build.sh)、[main_test.go](./main_test.go) 与 [main_unix_test.go](./main_unix_test.go)，通过全量测试、`-race` 检测、Linux `amd64`/`arm64` 测试交叉编译与两次干净构建核验（`REPRO_MISMATCH=0`）。

> **当前本地复跑命令**（如需在修改后重验本地基线）：
> ```powershell
> Remove-Item -Recurse -Force .\dist -ErrorAction SilentlyContinue
> .\build.ps1
> go test -mod=vendor -race -count=1 ./internal/s3 ./internal/qiniu ./internal/sdk/core/storage ./cmd/pack
> ```

---

## 3. 阶段 2（`G-01`）：独立 Git 仓库封板与干净树重建

**前置条件**：已在 GitHub 组织 `Lumichera` 下创建空仓库 `https://github.com/Lumichera/lumichera_storage_s3.git`（或确认最终独立仓库 URL，若 URL 变更须先更新 [manifest.json](./manifest.json) 的 `homepage`）。

### 执行步骤

1. **初始化本地 Git 仓库并确认行尾规则生效**（在 `c:\Users\Mazel\OneDrive\lumichera_storage_s3` 根目录执行）：
   ```powershell
   git init -b master
   git remote add origin https://github.com/Lumichera/lumichera_storage_s3.git
   git status
   ```
   确认 `dist/` 已被 [.gitignore](./.gitignore) 忽略，且 `config.schema.json`、`manifest.json`、`build.sh` 受 [.gitattributes](./.gitattributes) 保护保持 LF 换行。

2. **在首次 `git add` / 提交之前，先生成并核对 `repro/source-manifest.sha256`**：
   - 核对所有 1,813 项构建输入文件（根目录 `.gitattributes`、`build.ps1`、`build.sh`、`config.schema.json`、`go.mod`、`go.sum`、`main.go`、`main_test.go`、`main_unix_test.go`、`manifest.json` 及 `cmd/**`、`internal/**`、`vendor/**`）已全部定稿；
   - 若提交前对构建输入文件做过任何调整，须**在提交前**重新生成 [repro/source-manifest.sha256](./repro/source-manifest.sha256) 并逐项校验 `missing=0`、`mismatch=0`，确保该清单文件随同一候选提交一起入库，避免提交后更新清单导致工作树变脏。

3. **提交候选基线并推送至远端**：
   ```powershell
   git add .
   git commit -m "chore: align lumichera_storage_s3 with managed storage v1 and multi-platform build"
   git push -u origin master
   git rev-parse HEAD
   git status --short
   ```
   确认工作区完全干净（`git status --short` 无任何输出），记录固定候选提交 `<CANDIDATE_SHA>`。

4. **在干净提交 `<CANDIDATE_SHA>` 上执行两次独立构建并校验可复现性与 VCS 元数据**：
   ```powershell
   Remove-Item -Recurse -Force .\dist -ErrorAction SilentlyContinue
   .\build.ps1
   $run1 = Get-FileHash .\dist\lumichera_storage_s3-1.0.0-*.zip, .\dist\release-assets.json -Algorithm SHA256

   Remove-Item -Recurse -Force .\dist -ErrorAction SilentlyContinue
   .\build.ps1
   $run2 = Get-FileHash .\dist\lumichera_storage_s3-1.0.0-*.zip, .\dist\release-assets.json -Algorithm SHA256

   Compare-Object ($run1 | Sort-Object Path) ($run2 | Sort-Object Path) -Property Path, Hash
   go version -m .\dist\staging\windows-amd64\storage-plugin-s3.exe | Select-String 'vcs|CGO_ENABLED|trimpath|GOOS|GOARCH'
   go version -m .\dist\staging\linux-amd64\storage-plugin-s3       | Select-String 'vcs|CGO_ENABLED|trimpath|GOOS|GOARCH'
   go version -m .\dist\staging\linux-arm64\storage-plugin-s3       | Select-String 'vcs|CGO_ENABLED|trimpath|GOOS|GOARCH'
   ```

5. **回填摘要并严守干净树重建规则**：
   - 将嵌入了 `vcs.revision=<CANDIDATE_SHA>`、`vcs.modified=false` 的最新三平台 ZIP、staging 二进制与 `release-assets.json` SHA-256 同步回填到 [lumichera-s3-alignment-implementation-record.md](./lumichera-s3-alignment-implementation-record.md) §2.1、§5 与 §6，并将 `G-01` 更新为 `PASS`。
   - **提交后变更处理规则**：若在 `<CANDIDATE_SHA>` 之后发现任意构建输入或 `repro/source-manifest.sha256` 需要更新，**禁止**带着未提交修改直接构建；必须先更新清单并提交为新的候选提交 `<NEW_CANDIDATE_SHA>`，确认 `git status --short` 为空后再重跑步骤 4 刷新全部摘要。
   - 仅文档回填提交不改变构建输入文件；后续阶段 6 打 `v1.0.0` Tag 时须指向 `<CANDIDATE_SHA>`（若在更新的提交上打 Tag，须在该 Tag 对应的干净提交上重跑步骤 4 并刷新全部摘要）。

### 通过判据

- `repro/source-manifest.sha256` 已在 `<CANDIDATE_SHA>` 内提交入库，逐项核验 `missing=0`、`mismatch=0`；
- 远端 `origin/master` 包含 `<CANDIDATE_SHA>`，构建时工作区干净；
- 两次构建对比输出为空（`REPRO_MISMATCH=0`）；
- 三个 staging 二进制均包含 `vcs.revision=<CANDIDATE_SHA>`、`vcs.modified=false`、`CGO_ENABLED=0`、`-trimpath=true`。

---

## 4. 阶段 3（`G-02`）：Control CLI 静态验包

**前置条件**：已完成阶段 2 的干净提交构建；本机已检出 `lumichera_plugins_control` 并切换至固定提交 `34221bda67cca3add57b5dafe0b6e2ca7d696b0d`。

### 执行步骤

1. **核对 Control CLI 提交基线**（在 `lumichera_plugins_control` 根目录执行）：
   ```powershell
   git rev-parse HEAD
   # 期望输出：34221bda67cca3add57b5dafe0b6e2ca7d696b0d
   ```

2. **对三平台 ZIP 分别执行 `inspect`，对整版执行 `verify-release`**：
   ```powershell
   $dist = "C:\Users\Mazel\OneDrive\lumichera_storage_s3\dist"
   python -m app.cli inspect "$dist\lumichera_storage_s3-1.0.0-windows-amd64.zip" --os windows
   python -m app.cli inspect "$dist\lumichera_storage_s3-1.0.0-linux-amd64.zip" --os linux
   python -m app.cli inspect "$dist\lumichera_storage_s3-1.0.0-linux-arm64.zip" --os linux
   python -m app.cli verify-release --plugin-id lumichera_storage_s3 --release-assets "$dist\release-assets.json" --tag v1.0.0 --no-prerelease
   ```

3. **无 arm64 真机时的剪裁分支（仅在确认本次不发布 `linux/arm64` 时执行）**：
   ```powershell
   Remove-Item -Recurse -Force .\dist -ErrorAction SilentlyContinue
   .\build.ps1 -Targets windows/amd64,linux/amd64
   ```
   剪裁后只保留 `windows/amd64` 与 `linux/amd64` 两份 ZIP 及对应 `release-assets.json`，同步刷新全部摘要后再执行上述两平台 `inspect` 与 `verify-release`。

### 通过判据

- 全部拟发布目标的 `inspect` 退出码为 `0`；
- `verify-release` 退出码为 `0`，无版本、标签、Schema、图标、权限位或清单一致性告警；
- 完整 CLI 输出存档并回填至实施记录 `G-02`（标记 `PASS`）。

---

## 5. 阶段 4（`G-03`）：真实宿主接入与 Linux 原生运行验收

**前置条件**：具备目标版本 `>= 1.5.0` 的真实 `lumichera_service` 宿主（若本地源码编译宿主，须先确保 `CGO_ENABLED=1` 或取消 `CGO_ENABLED` 环境变量）以及各拟发布平台的原生运行主机。

### 执行步骤

1. **Linux 原生构建与进程信号验收**（在 `linux/amd64` 与 `linux/arm64` 原生主机分别执行）：
   ```sh
   git checkout <CANDIDATE_SHA>
   ./build.sh
   ```
   确认该命令在原生 Linux 上通过：
   - 全部 `internal/...` 与 `cmd/...` 单元测试；
   - 原生 `storage-plugin-s3 --check` 精确输出 `ok plugin=lumichera_storage_s3 version=1.0.0 storage_protocol=1 transport=grpc/1/mtls config_schema_version=1`；
   - `main_test.go` 与 `main_unix_test.go`（覆盖 stdin bootstrap、mTLS 正反向认证、`SIGTERM` 优雅退出与 Unix 进程组隔离回收）。

2. **解包至宿主本地扩展目录并重启扫描**（三平台各自执行）：
   - 将对应平台候选 ZIP 的根目录文件（`manifest.json`、`config.schema.json`、平台二进制）解压至 `<app_dir>/expand/lumichera_storage_s3/`（确保目录名严格等于 `lumichera_storage_s3`，非符号链接；Linux 下确认二进制保留 `0755` 可执行位）。
   - 重启 `lumichera_service` 触发启动扫描。

3. **显式启用并检查运行态、Schema 与日志**：
   ```http
   PATCH /appstore/expand/active
   Content-Type: application/x-www-form-urlencoded

   id=lumichera_storage_s3&active=true
   ```
   依次核对：
   - `GET /appstore/expand/status?id=lumichera_storage_s3`：`Status == "ready"`、`Online == true`、`Transport == "grpc/1/mtls"`；
   - `GET /appstore/expand/logs/lumichera_storage_s3`：有正常启动日志，且无会话令牌、私钥或凭据；
   - `GET /storage/support`：列出 `s3` 驱动与对应能力（`RangeRead: true`、`AtomicMove: false`、`Append: false`、`LocalPath: false`）；
   - `GET /storage/schema`：返回 S3 Schema 与 `ETag`，带 `If-None-Match` 复查返回 `304 Not Modified`。

4. **负向安全与完整性验收（至少在 Windows 与 Linux 各验证一次）**：
   - **Schema 摘要漂移拒绝**：停止插件后临时修改磁盘 `config.schema.json` 一字节（或转为 CRLF），重启宿主/启动插件，确认宿主拒绝进入 `ready` 并上报 `config_schema_mismatch`；随后恢复原版 LF 文件并确认恢复 `ready`。
   - **mTLS 双向认证正反向**：确认有效客户端证书通过 `Health.Check`，缺失或非受信 CA 证书被拒绝。

### 通过判据

- 全部拟发布平台均在真实宿主（`>= 1.5.0`）上进入 `ready`；
- Linux 原生 `./build.sh` 全量通过（含 `SIGTERM` 与进程组回收）；
- Schema/ETag/304、摘要漂移拒绝与 mTLS 正反向均留存日志/响应证据并回填 `G-03`。

---

## 6. 阶段 5（`G-04`）：隔离 S3-compatible 测试桶与七牛渲染端到端验收

**前置条件**：阶段 4 通过；准备隔离的 S3-compatible 测试桶（MinIO / AWS S3 / 七牛 S3 等）及受控环境中的七牛原生渲染测试配置（凭据仅通过测试环境表单或临时环境变量注入，不写入仓库）。

### 6.1 平台覆盖矩阵

| 目标平台 | 覆盖级别 | 必测项目 |
| --- | --- | --- |
| `windows/amd64` | **全项 E2E** | 全部 6.2 验收项（`testconfig`、绑定、CRUD/空对象/Range/前缀、大对象 multipart 跨重启续传、`part_size`/`concurrency` 并发流上传、取消、插件离线与升级/回滚、七牛渲染启用/关闭能力校验与 >20 MiB 拦截） |
| `linux/amd64` | **全项 E2E** | 与 `windows/amd64` 完全一致的全部 6.2 验收项，外加 Linux 进程重启与信号停机恢复 |
| `linux/arm64` | **全项 E2E** | 与 `windows/amd64` / `linux/amd64` 完全一致的全部 6.2 验收项（含并发、取消、离线/升级回滚及七牛渲染启用与关闭校验）；若缺少 `linux/arm64` 真机无法执行全项，须将 `linux/arm64` 移出本次发布目标并重打包 |

### 6.2 端到端操作步骤

1. **候选探测（`testconfig`，不落盘）**：
   ```http
   POST /storage/drivers/s3_e2e/testconfig
   Content-Type: application/x-www-form-urlencoded

   Type=s3&PluginID=lumichera_storage_s3&Root=e2e-prefix&Settings.endpoint=<ENDPOINT>&Settings.region=<REGION>&Settings.bucket=<BUCKET>&Settings.access_key=<AK>&Settings.secret_key=<SK>&Settings.path_style=true&Settings.part_size=8388608&Settings.concurrency=2
   ```
   同时验证错误字段（如缺失 `bucket`、非法 `part_size`、含 `..` 的 `key_prefix`）返回 HTTP `400 InvalidSetting` 并带准确 `Field` 定位。

2. **保存绑定与健康探测**：
   ```http
   PUT /storage/drivers/s3_e2e
   GET /storage/drivers/s3_e2e
   POST /storage/drivers/s3_e2e/test
   ```
   确认已保存配置中 `access_key` / `secret_key` / `session_token` 均按 `secret: true` 脱敏，`test` 返回成功。

3. **数据面与恢复验收**：
   - **基础 CRUD 与边界**：空文件（0 字节）、小文件、含中文/空格路径上传 → `Stat`/`Exists` → 全量下载逐字节校验 → Range 分段读取校验 → 越界读取确认 → 删除及幂等复删。
   - **前缀优先级**：验证同时配置 `Root` 与 `settings.key_prefix` 时以 `key_prefix` 为准，且远端对象键前缀仅拼接一次。
   - **`part_size` / `concurrency` 与跨重启续传**：发起大文件（> 20 MiB）multipart 上传，在完成部分分片后执行 `POST /appstore/expand/restart`（或重启宿主），确认同一 `uploadId` 成功续传剩余分片并完成合并，回读完整对象 SHA-256 与源文件一致。
   - **离线与升级/回滚**：验证停用/离线状态下宿主四维诊断准确上报、原绑定与远端对象不受破坏，重新启用或升级/回滚后数据可读。

4. **七牛服务端缩略图渲染双路径验收**：
   - **关闭路径（必验）**：不配置 `render_domain` 或显式设置 `render_thumb=false`，确认宿主不暴露 `ThumbRenderer` 能力，缩略图走本地生成无报错。
   - **开启路径（受控环境执行）**：启用 `render_domain`、`render_thumb=true`（私有桶设 `render_private=true`），验证：
     - 小于 20 MiB 图片经七牛返回有效 AVIF 缩略图；
     - 大于 20 MiB 原图在本地预检被拦截（`ErrThumbTooLarge`）并回退本地生成；
     - 可选同步执行独立真机冒烟测试验证签名与多档位分辨率：
       ```powershell
       # 仅在受控终端临时注入环境变量，结束后立即清除
       $env:QINIU_LIVE = "1"; $env:QINIU_RENDER_LIVE = "1"
       go test -mod=vendor -count=1 -v ./internal/s3 -run TestQiniuLive
       go test -mod=vendor -count=1 -v ./internal/qiniu -run TestLiveRender
       ```

### 通过判据

- 覆盖矩阵中各平台全部必测项通过，对象内容校验无偏差，且所有测试日志与记录不含任何凭据；
- 按平台回填结果至实施记录 `G-04`（标记 `PASS`）。

---

## 7. 阶段 6（`G-05`）：GitHub Release 与 Registry 登记审核

**前置条件**：`G-01` 至 `G-04` 全部为 `PASS`，且所有验收使用的制品摘要一致。

### 执行步骤

1. **创建 Release Tag 并发布 GitHub Release**：
   ```powershell
   git tag -a v1.0.0 <CANDIDATE_SHA> -m "Release lumichera_storage_s3 v1.0.0"
   git push origin v1.0.0
   ```
   在 `Lumichera/lumichera_storage_s3` 创建正式 GitHub Release（Tag 为 `v1.0.0`，**非 Draft、非 Pre-release**），上传同一次干净构建产出的全部已验收平台 ZIP 与 `dist/release-assets.json`。

2. **提交 Registry 首次登记 PR**（在 `lumichera_plugin_registry` 仓库）：
   - 更新本地 `origin/main` 基线；
   - 新增 `registry/plugins/lumichera_storage_s3.yaml`（绑定 `plugin_id: lumichera_storage_s3`、`repo: Lumichera/lumichera_storage_s3`、`type: Storage`、`versions: []`），并递增 `catalog_revision`；
   - 运行 Registry 本地校验脚本（`scripts/check_registration.py`、`scripts/check_revision.py` 及对应单测）确认通过后提交并合并登记 PR。

3. **触发自动发现与候选 PR 审核**：
   - 等待或手动触发 `lumichera_plugin_registry` 的 `discover` 工作流，生成/更新 `v1.0.0` 候选 PR；
   - 核对候选 PR 中记录的 `commit_sha`、每个附件的 `sha256`、`size`、`os`、`arch`、`min_service_version` 与实施记录 §5 完全一致；
   - 审核 CI 日志：**必须明确显示全部附件的真实 `asset_id` 与 `download_url` 核验通过**，若出现降级警告或跳过身份核验则禁止合并。

### 通过判据

- 登记 PR 与候选 PR 均已通过完整身份核验并合并；
- Release URL、Tag、PR 链接与审核日志记录回填至实施记录 `G-05`（标记 `PASS`）。

---

## 8. 阶段 7（`G-06`）：TUF 签名发布与终端安装/撤销验收

**前置条件**：`G-05` 候选 PR 已合并。

### 执行步骤

1. **受保护环境执行 TUF 签名发布**：由目录维护者运行 `sign-publish` 工作流发布签名 `catalog.json` 与 TUF 元数据，记录 Run ID。
2. **终端宿主从官方目录安装与读写验收**（在全部拟发布平台——`windows/amd64`、`linux/amd64`、`linux/arm64`——各自独立执行并分别记录；未完成本步验收的架构不得进入本次发布附件）：
   ```http
   POST /appstore/registry/refresh
   GET  /appstore/registry/status
   GET  /appstore/expands/lumichera_storage_s3?version=1.0.0
   POST /appstore/expands/lumichera_storage_s3/install
   PATCH /appstore/expand/active
   GET  /appstore/expand/status?id=lumichera_storage_s3
   ```
   确认每个目标平台的宿主均按当前 OS/Arch 与 `artifactSha256` 自动选中对应平台 ZIP 完成安装、首次安装默认未启用、手动启用后进入 `ready`，并完成一次绑定读写。
3. **升级、回滚与撤销阻断验收**（在全部拟发布平台分别执行并记录）：
   - 验证版本升级与回滚后原有远端存储数据及 `LUMICHERA_PLUGIN_DATA_DIR` 可正常读取；
   - 在验证环境通过 `revocations.json` 下发撤销规则，确认目标版本被阻止安装/启用，且**宿主重启后仍保持 `registry_blocked` 阻断状态**。

### 通过判据

- `sign-publish` Run、在线目录验签及全部拟发布平台（`windows/amd64`、`linux/amd64`、`linux/arm64`）各自的目录选包安装、读写、升级回滚及撤销阻断证据齐全；
- 回填至实施记录 `G-06`（标记 `PASS`）；
- 当且仅当 `G-01` 至 `G-06` 全部为 `PASS` 且摘要集合完全一致时，将 [lumichera-s3-alignment-implementation-record.md](./lumichera-s3-alignment-implementation-record.md) 状态由 **Local Candidate** 更新为正式验收完成。
