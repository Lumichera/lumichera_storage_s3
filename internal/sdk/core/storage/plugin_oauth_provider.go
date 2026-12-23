package storage

import (
	"context"
	"fmt"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
)

// OAuthProviderHandler 是插件侧可选实现的 OAuth provider 处理器。
// 插件声明 oauth_provider=true 时必须在服务端注册 StorageOAuthProvider 并实现全部方法。
type OAuthProviderHandler interface {
	BuildAuthorizeURL(driverType string, settings map[string]any, redirectURI, state string) (url string, providerState string, err error)
	ExchangeCode(driverType string, settings map[string]any, code, redirectURI, providerState string) (TokenSnapshot, error)
	RefreshToken(driverType string, settings map[string]any, refreshToken string) (TokenSnapshot, error)
}

// BuildAuthorizeURLGRPC 调用插件 StorageOAuthProvider.BuildAuthorizeURL。
func BuildAuthorizeURLGRPC(ctx context.Context, conn *grpc.ClientConn, sessionToken, driverType string, settings map[string]any, redirectURI, state string) (string, string, error) {
	wireSettings, err := SettingsToWire(settings)
	if err != nil {
		return "", "", err
	}
	callCtx := plugintransport.WithSessionToken(ctx, sessionToken)
	resp, err := storagev1.NewStorageOAuthProviderClient(conn).BuildAuthorizeURL(callCtx, &storagev1.BuildAuthorizeURLRequest{
		DriverType:  driverType,
		Settings:    wireSettings,
		RedirectUri: redirectURI,
		State:       state,
	})
	if err != nil {
		return "", "", err
	}
	return resp.GetUrl(), resp.GetProviderState(), nil
}

// ExchangeCodeGRPC 调用插件 StorageOAuthProvider.ExchangeCode。
func ExchangeCodeGRPC(ctx context.Context, conn *grpc.ClientConn, sessionToken, driverType string, settings map[string]any, code, redirectURI, providerState string) (TokenSnapshot, error) {
	wireSettings, err := SettingsToWire(settings)
	if err != nil {
		return TokenSnapshot{}, err
	}
	callCtx := plugintransport.WithSessionToken(ctx, sessionToken)
	resp, err := storagev1.NewStorageOAuthProviderClient(conn).ExchangeCode(callCtx, &storagev1.ExchangeCodeRequest{
		DriverType:    driverType,
		Settings:      wireSettings,
		Code:          code,
		RedirectUri:   redirectURI,
		ProviderState: providerState,
	})
	if err != nil {
		return TokenSnapshot{}, err
	}
	return tokenFromWire(resp), nil
}

// RefreshTokenGRPC 调用插件 StorageOAuthProvider.RefreshToken。
func RefreshTokenGRPC(ctx context.Context, conn *grpc.ClientConn, sessionToken, driverType string, settings map[string]any, refreshToken string) (TokenSnapshot, error) {
	wireSettings, err := SettingsToWire(settings)
	if err != nil {
		return TokenSnapshot{}, err
	}
	callCtx := plugintransport.WithSessionToken(ctx, sessionToken)
	resp, err := storagev1.NewStorageOAuthProviderClient(conn).RefreshToken(callCtx, &storagev1.RefreshTokenRequest{
		DriverType:   driverType,
		Settings:     wireSettings,
		RefreshToken: refreshToken,
	})
	if err != nil {
		return TokenSnapshot{}, err
	}
	return tokenFromWire(resp), nil
}

// BuildAuthorizeURL 实现 StorageOAuthProvider 服务端 RPC。
func (s *GRPCPluginServer) BuildAuthorizeURL(ctx context.Context, req *storagev1.BuildAuthorizeURLRequest) (*storagev1.AuthorizeURLResult, error) {
	if s.cfg.OAuthProviderHandler == nil {
		return nil, PluginStatusError(ErrUnsupported)
	}
	settings, err := SettingsFromWire(req.GetSettings())
	if err != nil {
		return nil, PluginStatusError(fmt.Errorf("%w: %v", ErrInvalidRequest, err))
	}
	url, providerState, err := s.cfg.OAuthProviderHandler.BuildAuthorizeURL(req.GetDriverType(), settings, req.GetRedirectUri(), req.GetState())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.AuthorizeURLResult{Url: url, ProviderState: providerState}, nil
}

// ExchangeCode 实现 StorageOAuthProvider 服务端 RPC。
func (s *GRPCPluginServer) ExchangeCode(ctx context.Context, req *storagev1.ExchangeCodeRequest) (*storagev1.TokenSnapshot, error) {
	if s.cfg.OAuthProviderHandler == nil {
		return nil, PluginStatusError(ErrUnsupported)
	}
	settings, err := SettingsFromWire(req.GetSettings())
	if err != nil {
		return nil, PluginStatusError(fmt.Errorf("%w: %v", ErrInvalidRequest, err))
	}
	tok, err := s.cfg.OAuthProviderHandler.ExchangeCode(req.GetDriverType(), settings, req.GetCode(), req.GetRedirectUri(), req.GetProviderState())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return tokenToWire(tok), nil
}

// RefreshToken 实现 StorageOAuthProvider 服务端 RPC。
func (s *GRPCPluginServer) RefreshToken(ctx context.Context, req *storagev1.RefreshTokenRequest) (*storagev1.TokenSnapshot, error) {
	if s.cfg.OAuthProviderHandler == nil {
		return nil, PluginStatusError(ErrUnsupported)
	}
	settings, err := SettingsFromWire(req.GetSettings())
	if err != nil {
		return nil, PluginStatusError(fmt.Errorf("%w: %v", ErrInvalidRequest, err))
	}
	tok, err := s.cfg.OAuthProviderHandler.RefreshToken(req.GetDriverType(), settings, req.GetRefreshToken())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return tokenToWire(tok), nil
}
