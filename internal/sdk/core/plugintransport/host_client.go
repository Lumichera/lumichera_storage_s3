package plugintransport

import (
	"context"
	"fmt"
	"strings"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// HostDialOptions 是宿主建立到插件业务服务端的 mTLS 连接参数。
type HostDialOptions struct {
	Address string
	// ClientLeaf 是宿主调用客户端叶证书（由会话临时根签发）。
	ClientLeaf *Leaf
	// ServerRootsPEM 是验证插件服务端所需的信任锚。
	ServerRootsPEM []byte
	// ServerIdentity 是期望的插件服务端身份。
	ServerIdentity Identity
	// SessionToken 附加到每一步 RPC 的受保护 metadata。
	SessionToken string
	ExtraOptions []grpc.DialOption
}

// DialPlugin 显式回环拨号，禁用环境代理，仅允许 TLS 1.3 + ALPN h2。
func DialPlugin(opts HostDialOptions) (*grpc.ClientConn, error) {
	if strings.TrimSpace(opts.Address) == "" {
		return nil, fmt.Errorf("plugintransport: plugin address is required")
	}
	if opts.ClientLeaf == nil {
		return nil, fmt.Errorf("plugintransport: host client credential missing")
	}
	roots, err := ParseRootsPEM(opts.ServerRootsPEM)
	if err != nil {
		return nil, err
	}
	tlsCfg, err := NewClientTLSConfig(ClientTLSOptions{
		Certificate:    opts.ClientLeaf.TLS,
		ServerRoots:    roots,
		ExpectedServer: &opts.ServerIdentity,
	})
	if err != nil {
		return nil, err
	}
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		// 显式回环拨号，禁用环境代理，避免经本地代理转发明文流量。
		grpc.WithNoProxy(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(MaxMessageSize),
			grpc.MaxCallSendMsgSize(MaxMessageSize),
		),
		grpc.WithInitialWindowSize(1 << 20),
		grpc.WithInitialConnWindowSize(16 << 20),
		ClientKeepaliveDialOption(),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
			return invoker(withTokenIfAbsent(ctx, opts.SessionToken), method, req, reply, cc, callOpts...)
		}),
		grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, callOpts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(withTokenIfAbsent(ctx, opts.SessionToken), desc, cc, method, callOpts...)
		}),
	}
	dialOpts = append(dialOpts, opts.ExtraOptions...)
	conn, err := grpc.NewClient(opts.Address, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: dial plugin: %w", err)
	}
	return conn, nil
}

// withTokenIfAbsent 仅在出站 metadata 尚无会话令牌时附加，避免同一 RPC 携带重复令牌。
func withTokenIfAbsent(ctx context.Context, token string) context.Context {
	if token == "" {
		return ctx
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok && len(md.Get(MetadataSessionToken)) > 0 {
		return ctx
	}
	return WithSessionToken(ctx, token)
}

// PluginServerIdentity 由启动帧材料推导插件服务端身份。
func PluginServerIdentity(pluginID, sessionID string) Identity {
	return Identity{PluginID: pluginID, SessionID: sessionID, Role: RolePluginServer}
}

// HostClientIdentity 推导宿主调用客户端身份。
func HostClientIdentity(pluginID, sessionID string) Identity {
	return Identity{PluginID: pluginID, SessionID: sessionID, Role: RoleHostClient}
}

// VerifyRotationTransport 以新客户端身份对插件临时验证监听器执行只读握手验证。
func VerifyRotationTransport(ctx context.Context, conn *grpc.ClientConn, rotationID string, generation uint64) error {
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
	}
	resp, err := commonv1.NewPluginControlClient(conn).VerifyTransport(ctx, &commonv1.VerifyTransportRequest{
		RotationId: rotationID,
		Generation: generation,
	})
	if err != nil {
		return err
	}
	if !resp.GetVerified() {
		return fmt.Errorf("plugintransport: rotation verification rejected: %s", resp.GetMessage())
	}
	return nil
}
