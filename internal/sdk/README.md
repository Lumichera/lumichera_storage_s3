# 本地 SDK 快照

- 来源宿主：`lumichera_service`（工作区 `C:\Users\Mazel\OneDrive\lumichera_service`）
- 宿主版本：`1.5.0`
- 宿主源码修订：`d0efaf88bb57542250f035024adc14a1b4bdba30`（2026-12-10）+ 本地宿主工作树 Schema 强制校验对齐
- 同步日期：2026-12-23

## 同步清单

- `core/storage/`：`plugin_errors.go`、`plugin_grpc_server.go`、`plugin_protocol.go`、`plugin_runner.go`、`plugin_server.go`、`plugin_session_validate.go`、`plugin_oauth_provider.go`、`registry.go`、`token.go` 及其余无实质差异文件；已同步配置 Schema 握手、`WireCodedError.Field` 映射，以及单值 `StorageType` / `Caps` / `OAuthProvider` 能力握手和 `TokenSnapshot.Extra`。
- `core/storageschema/`：仅保留纯解析与校验实现 `schema.go` 与 `location_contract.go`（仅依赖 Go 标准库），未引入宿主内置驱动 Schema，避免与根目录 `config.schema.json` 形成双源。
- `core/plugintransport/`、`core/remote/`、`proto/`、`utils/proc/`：与宿主一致（仅本地化导入路径）；`HostSessionConfig` 使用 `ExpectedStorageType`。
- 本地 `internal/plugintest/plugintest.go` 为测试替身扩展，透传 `ConfigSchemaRaw`。

## 相对宿主 1.5.0 基线的本地加固与差异

差异补丁保存在 [repro/sdk-local-changes.patch](../../repro/sdk-local-changes.patch)，对应逐文件 SHA-256：

| 文件 | 本地加固 / 差异说明 | SHA-256 |
| --- | --- | --- |
| `internal/sdk/core/storage/plugin_grpc_server.go` | `putObjectReader` / `uploadPartReader` 短发直接返回 `ErrInvalidRequest`；驱动已调用后即使用户零字节短发或正文前重复 header，也标记 `ErrPostCommit` + `ErrSideEffectUncertain`（`AFTER_DRIVER` + `side_effect_uncertain=true`）。 | `6e03d85894926fb8d1088a9aba94c0d6477b54fbf1873cec63876c5226a895cd` |
| `internal/sdk/core/storage/plugin_protocol.go` | `sanitizeWireMessage` 增加 `Bearer`、S3/OAuth 凭据键值（`access_key`/`secret_key`/`session_token` 等）与查询参数 `&token=` 脱敏兜底，不误伤 `token_version` 等正常字段。 | `286ea6077bda982602b36ca62b5e9d7ffd53f9f76c32b2e501b9cf34db5e8864` |
| `internal/sdk/core/storage/plugin_oauth_provider.go` | `BuildAuthorizeURL` / `ExchangeCode` / `RefreshToken` 服务端错误统一经 `PluginStatusError` 编码返回，避免透传裸 gRPC 状态码。 | `f6c54d304235b582200d645e0115a689e094faf4c4b1a1d04fdc035cc2983177` |
| `internal/sdk/core/storage/plugin_session_validate.go` | 与宿主工作树对齐，`ValidateConfigSchemaCapabilities` 强制要求 `wantVersion > 0`。 | `ea464c55a0d44bc774c1fd0a85a0fb455ca3a12d9bab3f191471713449d1c146` |
| `internal/sdk/core/storage/plugin_grpc_server_test.go` | 新增 SDK 协议回归测试（空对象、PutObject/UploadPart 短发与重复 header、4 MiB 单帧限制 vs 256 KiB 分帧、Schema 强校验与脱敏）。 | `ecc4364f5e9b814ea00d450063094f5e4bd58ad12554dd01e1a1513cfda403b9` |

## 同步约定

1. 以宿主 git 修订与版本为基线逐文件对照，不整体覆盖本地导入路径与测试扩展；
2. 协议 `.proto` 与生成代码必须成套检查；
3. 同步后执行 `go test -mod=vendor -count=1 ./...` 与 `.\build.ps1` / `./build.sh`，确认离线构建与 Schema 摘要握手一致。
