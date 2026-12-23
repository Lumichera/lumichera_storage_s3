package storage

import (
	"context"
	"fmt"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
)

// FetchCapabilitiesGRPC 读取插件声明的存储协议版本与驱动集合。
func FetchCapabilitiesGRPC(ctx context.Context, conn *grpc.ClientConn, sessionToken string) (*storagev1.GetCapabilitiesResponse, error) {
	if conn == nil {
		return nil, fmt.Errorf("%w: connection is required", ErrPluginUnavailable)
	}
	resp, err := storagev1.NewStorageInstanceClient(conn).GetCapabilities(
		plugintransport.WithSessionToken(ctx, sessionToken), &storagev1.GetCapabilitiesRequest{})
	if err != nil {
		return nil, fmt.Errorf("%w: get capabilities: %v", ErrPluginUnavailable, err)
	}
	return resp, nil
}

// oauthLeaseToWire 把宿主的回写租约映射为线上消息，包含共享回调监听器端点。
func oauthLeaseToWire(cfg *OAuthCallbackConfig) *storagev1.OAuthCallbackLease {
	if cfg == nil {
		return nil
	}
	return &storagev1.OAuthCallbackLease{
		CallbackToken:  cfg.Token,
		AuthGeneration: cfg.AuthGeneration,
		TokenVersion:   cfg.TokenVersion,
		Endpoint:       cfg.Endpoint,
	}
}

// CreateInstanceGRPC 在插件进程内创建实例，返回与 HTTP 原型等价的初始化快照。
func CreateInstanceGRPC(
	ctx context.Context,
	conn *grpc.ClientConn,
	sessionToken string,
	req InstanceInitRequest,
) (InstanceInitResponse, error) {
	if conn == nil {
		return InstanceInitResponse{}, fmt.Errorf("%w: connection is required", ErrPluginUnavailable)
	}
	settings, err := SettingsToWire(req.Settings)
	if err != nil {
		return InstanceInitResponse{}, err
	}
	pb := &storagev1.CreateInstanceRequest{
		InstanceHandle:    req.Handle,
		DriverName:        req.DriverName,
		DriverType:        req.DriverType,
		Root:              req.Root,
		Settings:          settings,
		BindingGeneration: req.BindingGeneration,
		RuntimeGeneration: req.RuntimeGeneration,
		Ephemeral:         req.Ephemeral,
		TtlSeconds:        int32(req.TTLSeconds),
	}
	if cfg := req.OAuthCallback; cfg != nil {
		pb.OauthCallback = oauthLeaseToWire(cfg)
	}
	resp, err := storagev1.NewStorageInstanceClient(conn).CreateInstance(
		plugintransport.WithSessionToken(ctx, sessionToken), pb)
	if err != nil {
		return InstanceInitResponse{}, DecodePluginError(err)
	}
	return InstanceInitResponse{
		Handle:            resp.GetInstanceHandle(),
		DriverType:        resp.GetDriverType(),
		Caps:              capsFromWire(resp.GetCaps()),
		Optional:          optionalFromWire(resp.GetOptional()),
		MultipartStrategy: strategyFromWire(resp.GetMultipartStrategy()),
		FragmentStrategy:  strategyFromWire(resp.GetFragmentStrategy()),
	}, nil
}
