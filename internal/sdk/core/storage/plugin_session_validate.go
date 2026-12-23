package storage

import (
	"context"
	"fmt"
	"strings"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
)

// ValidateSessionCapabilities 在启动握手阶段核对存储协议版本与规范化后的存储类型（不期望声明配置 Schema）。
// 校验失败时宿主绝不发布 Ready。
func ValidateSessionCapabilities(
	ctx context.Context,
	conn *grpc.ClientConn,
	sessionToken string,
	stabilizedStorageProtocol string,
	expectedStorageType string,
) error {
	return ValidateSessionCapabilitiesWithSchema(ctx, conn, sessionToken, stabilizedStorageProtocol, expectedStorageType, 0, "")
}

// ValidateSessionCapabilitiesWithSchema 在启动握手阶段核对存储协议版本、规范化存储类型，
// 以及配置 Schema 的版本号与原始字节 SHA-256 摘要。校验失败时宿主绝不发布 Ready。
func ValidateSessionCapabilitiesWithSchema(
	ctx context.Context,
	conn *grpc.ClientConn,
	sessionToken string,
	stabilizedStorageProtocol string,
	expectedStorageType string,
	expectedSchemaVersion uint32,
	expectedSchemaSHA256 string,
) error {
	_, err := ValidateSessionCapabilitiesWithSchemaResponse(ctx, conn, sessionToken, stabilizedStorageProtocol, expectedStorageType, expectedSchemaVersion, expectedSchemaSHA256)
	return err
}

// ValidateSessionCapabilitiesWithSchemaResponse 与 ValidateSessionCapabilitiesWithSchema 相同，
// 并返回校验通过的 GetCapabilities 响应供宿主缓存插件能力。
func ValidateSessionCapabilitiesWithSchemaResponse(
	ctx context.Context,
	conn *grpc.ClientConn,
	sessionToken string,
	stabilizedStorageProtocol string,
	expectedStorageType string,
	expectedSchemaVersion uint32,
	expectedSchemaSHA256 string,
) (*storagev1.GetCapabilitiesResponse, error) {
	return ValidateSessionCapabilitiesWithSchemaAndCallback(ctx, conn, sessionToken, stabilizedStorageProtocol, expectedStorageType, expectedSchemaVersion, expectedSchemaSHA256, true)
}

// ValidateSessionCapabilitiesWithSchemaAndCallback 额外核对 oauth_provider=true 时必须已开启 OAuth 回调通道，
// 否则启动握手直接失败，避免问题延迟到 CreateInstance 才暴露。
func ValidateSessionCapabilitiesWithSchemaAndCallback(
	ctx context.Context,
	conn *grpc.ClientConn,
	sessionToken string,
	stabilizedStorageProtocol string,
	expectedStorageType string,
	expectedSchemaVersion uint32,
	expectedSchemaSHA256 string,
	needsOAuthCallback bool,
) (*storagev1.GetCapabilitiesResponse, error) {
	if conn == nil {
		return nil, fmt.Errorf("%w: connection is required", ErrPluginUnavailable)
	}
	callCtx := plugintransport.WithSessionToken(ctx, sessionToken)
	resp, err := storagev1.NewStorageInstanceClient(conn).GetCapabilities(callCtx, &storagev1.GetCapabilitiesRequest{})
	if err != nil {
		return nil, fmt.Errorf("%w: get capabilities: %v", ErrPluginUnavailable, err)
	}
	wantProto := strings.TrimSpace(stabilizedStorageProtocol)
	if wantProto == "" {
		wantProto = PluginProtocolVersion
	}
	if got := resp.GetStorageProtocolVersion(); got != wantProto {
		return nil, fmt.Errorf("%w: storage_protocol_version %q, want %q", ErrUnsupported, got, wantProto)
	}
	gotType := strings.ToLower(strings.TrimSpace(resp.GetStorageType()))
	wantType := strings.ToLower(strings.TrimSpace(expectedStorageType))
	if wantType == "" {
		return nil, fmt.Errorf("%w: manifest declares no storage_type", ErrInvalidRequest)
	}
	if gotType != wantType {
		return nil, fmt.Errorf("%w: storage_type %q, want %q", ErrUnsupported, gotType, wantType)
	}
	if err := ValidateConfigSchemaCapabilities(
		expectedSchemaVersion,
		expectedSchemaSHA256,
		resp.GetConfigSchemaVersion(),
		resp.GetConfigSchemaSha256(),
	); err != nil {
		return nil, err
	}
	if resp.GetOauthProvider() && !needsOAuthCallback {
		return nil, fmt.Errorf("%w: plugin reports oauth_provider=true but session has no OAuth callback channel", ErrUnsupported)
	}
	return resp, nil
}

// ValidateConfigSchemaCapabilities 强制校验清单期望与插件运行时申报的 Schema 版本与摘要严格一致。
// 托管存储插件必须声明合法的 config_schema（version > 0 且非空 sha256），不再放行 version=0 的旧版无 Schema 路径。
func ValidateConfigSchemaCapabilities(wantVersion uint32, wantSHA256 string, gotVersion uint32, gotSHA256 string) error {
	wantSHA := strings.ToLower(strings.TrimSpace(wantSHA256))
	gotSHA := strings.ToLower(strings.TrimSpace(gotSHA256))
	if wantVersion == 0 {
		return fmt.Errorf("%w: expected config_schema_version must be > 0", ErrInvalidRequest)
	}
	if wantSHA == "" {
		return fmt.Errorf("%w: expected config_schema_sha256 is empty for version %d", ErrInvalidRequest, wantVersion)
	}
	if gotVersion != wantVersion {
		return fmt.Errorf("%w: config_schema_version %d, want %d", ErrUnsupported, gotVersion, wantVersion)
	}
	if gotSHA == "" || gotSHA != wantSHA {
		return fmt.Errorf("%w: config_schema_sha256 mismatch: got %q, want %q", ErrUnsupported, gotSHA, wantSHA)
	}
	return nil
}
