# S3 Storage Plugin

**English** | [简体中文](./README.md)

This is an S3 storage plugin for Lumichera. It lets you store files on AWS S3 or other S3-compatible cloud storage services.

## Overview

| Item | Value |
| --- | --- |
| Plugin ID | `lumichera_storage_s3` |
| Type | `Storage` (storage type: `s3`) |
| Version | `1.0.0` |
| Minimum Lumichera Version | `1.5.0` |
| Communication | Storage protocol v1 (encrypted gRPC v1) |
| Plugin manifest | [manifest.json](./manifest.json) |
| Configuration schema | [config.schema.json](./config.schema.json) |
| Icon | [icon.png](./icon.png) |

For the exact version, startup command, and supported platforms, see [manifest.json](./manifest.json).

## What It Supports

- Works with AWS S3 and common S3-compatible services such as MinIO, Alibaba Cloud OSS, Tencent Cloud COS, Cloudflare R2, and Backblaze B2.
- Supports uploading, downloading, reading part of a file, checking file info, and deleting files.
- Supports streaming uploads, splitting large files into parts (multipart upload), and resuming interrupted uploads.
- Does not support appending to an existing file, renaming/moving a file directly, acting as a local file path, or generating thumbnails on the server. When a feature needs a local file, Lumichera temporarily downloads it first.
- Supports Windows and Linux (amd64, arm64). The default build creates packages for Windows/amd64, Linux/amd64, and Linux/arm64; check the release page for the files actually published.

## Configuration

Put connection settings inside `settings`. Use `root` to add a shared folder prefix to all files. For full field definitions and UI hints, see [config.schema.json](./config.schema.json).

### Connection and Credentials

| Field | Required | Description |
| --- | --- | --- |
| `bucket` | Yes | The bucket name. You can also use `bucket_name`. |
| `endpoint` | No | The service address. Leave empty for official AWS S3; fill it in for other services. You can also use `url` or `host`. |
| `region` | Recommended | The region name. Defaults to `us-east-1` if left empty. Some services still require a value even if they do not use real region names. If you use an AWS bucket in another region, enter its actual region or requests may fail. You can also use `location`. |
| `access_key`, `secret_key` | No | Access credentials (best set together). `access_key` also accepts `access_key_id` or `ak`; `secret_key` also accepts `secret_access_key` or `sk`. If both are left empty, the plugin falls back to default environment or IAM credentials. |
| `session_token` | No | Temporary session token. You can also use `token`. |
| `path_style` | No | Put the bucket name in the URL path (for example `host/bucket/file`). Off by default; MinIO and many self-hosted services usually need this turned on. Also accepts `force_path_style` or `use_path_style`. |
| `insecure` | No | Skip HTTPS certificate checks. Off by default; only use this in testing or with self-signed certificates. Also accepts `skip_tls_verify`. |
| `disable_ssl` | No | Use plain HTTP instead of HTTPS. Off by default; only recommended on trusted private networks. Also accepts `plain_http`. |

If `endpoint` is just a hostname or IP (without `http://` or `https://`), HTTPS is used by default; turning on `disable_ssl` switches it to HTTP. If you already include `http://` or `https://`, it is used as written.

### Folder Prefix and Upload Settings

| Field | Default | Description |
| --- | --- | --- |
| `root` | Empty | Shared folder prefix for all files, such as `photos/2026`. |
| `settings.key_prefix` | Empty | Overrides `root` when set. The prefix is cleaned up automatically and cannot contain `..` or null bytes. |
| `storage_class` | Service default | Storage class used on upload (for example `STANDARD` or `STANDARD_IA`). Leave empty to use the service default. |
| `part_size` | `0` (16 MiB default) | Part size in bytes for multipart uploads. Non-zero values are automatically kept between 5 MiB and 5 GiB. |
| `concurrency` | `0` (sequential) | Number of parts uploaded in parallel during streaming uploads. Capped at 16 and lowered automatically if needed to stay within a 256 MiB memory limit. |

## Building and Packaging

Run the script below from the repository root. It runs tests, builds programs for the chosen platforms, and writes ZIP packages and `release-assets.json` into `dist/`.

Windows PowerShell:

```powershell
.\build.ps1
```

Linux or macOS:

```bash
./build.sh
```

The default targets are Windows/amd64, Linux/amd64, and Linux/arm64. In PowerShell, you can use `-Targets` to build a specific target, for example:

```powershell
.\build.ps1 -Targets @('linux/amd64')
```

The packager code is in [cmd/pack/main.go](./cmd/pack/main.go).
