// Package plugintest 提供基于真实 mTLS 的进程内存储插件 gRPC 测试替身，
// 供 core/storage 之外的服务与驱动测试替换历史 HTTP 测试替身。
package plugintest

import (
	"context"
	"net"
	"sync"
	"testing"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	"lumichera_storage_s3/internal/sdk/core/storage"
	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
)

// Config 是测试替身插件服务配置。
type Config struct {
	PluginID   string
	SessionID  string
	Version    string
	Token      string
	StorageType     string
	Caps            storage.Caps
	OAuthProvider   bool
	OAuthProviderHandler storage.OAuthProviderHandler
	// DriverCaps 仅作测试便捷字段：未显式设置 StorageType 时取唯一键值推导单值类型与能力。
	DriverCaps      map[string]storage.Caps
	Builders        map[string]storage.PluginDriverBuilder
	ConfigSchemaRaw []byte
	Hooks           *storage.GRPCPluginServerHooks
	// CallbackWriter 可选；默认使用无副作用的内存写回，避免测试替身因缺少宿主回调监听器而被租约端点校验拒绝。
	CallbackWriter storage.CallbackTokenWriter
}

type memoryCallbackWriter struct{}

func (memoryCallbackWriter) PersistCallbackToken(context.Context, *storagev1.PersistTokenRequest) (*storagev1.PersistTokenResponse, error) {
	return &storagev1.PersistTokenResponse{Accepted: true, TokenVersion: 1}, nil
}

// Server 是一个监听回环端口的进程内托管存储插件（真实 mTLS + 会话鉴权）。
type Server struct {
	PluginID   string
	SessionID  string
	Token      string
	Address    string
	Authority  *plugintransport.Authority
	ClientLeaf *plugintransport.Leaf
	Session    *plugintransport.ServerSession
	Plugin     *storage.GRPCPluginServer

	ln     net.Listener
	closed chan struct{}
	once   sync.Once
}

// Start 启动测试替身插件；所有资源在测试结束时自动清理。
func Start(t testing.TB, cfg Config) *Server {
	t.Helper()
	if cfg.PluginID == "" {
		cfg.PluginID = "storage-plugin-test"
	}
	if cfg.SessionID == "" {
		cfg.SessionID = "sess-plugintest-1"
	}
	if cfg.Version == "" {
		cfg.Version = "1.0.0"
	}
	if cfg.Token == "" {
		cfg.Token = "test-session-token"
	}
	root, err := plugintransport.NewAuthority(1, plugintransport.DefaultRootTTL)
	if err != nil {
		t.Fatalf("plugintest: authority: %v", err)
	}
	serverLeaf, err := root.IssueLeaf(plugintransport.PluginServerIdentity(cfg.PluginID, cfg.SessionID), plugintransport.DefaultLeafTTL)
	if err != nil {
		t.Fatalf("plugintest: server leaf: %v", err)
	}
	clientLeaf, err := root.IssueLeaf(plugintransport.HostClientIdentity(cfg.PluginID, cfg.SessionID), plugintransport.DefaultLeafTTL)
	if err != nil {
		t.Fatalf("plugintest: client leaf: %v", err)
	}
	session, err := plugintransport.NewServerSession(plugintransport.ServerSessionConfig{
		PluginID:               cfg.PluginID,
		SessionID:              cfg.SessionID,
		PluginType:             "Storage",
		PackageVersion:         cfg.Version,
		ProtocolVersion:        "1",
		StorageProtocolVersion: storage.PluginProtocolVersion,
		Services:               []string{"StorageInstance", "StorageObject", "StorageMultipart", "StorageFragment", "StorageOAuth"},
		TransportProtocol:      "grpc",
		TransportVersion:       "1",
		TransportSecurity:      "mtls",
	}, &commonv1.BootstrapInit{
		TransportVersion: 1,
		ServerCredential: serverLeaf.Material(root.RootPEM()),
		SessionToken:     cfg.Token,
	})
	if err != nil {
		t.Fatalf("plugintest: session: %v", err)
	}
	storageType, caps := cfg.StorageType, cfg.Caps
	if storageType == "" && len(cfg.DriverCaps) == 1 {
		for name, c := range cfg.DriverCaps {
			storageType, caps = name, c
		}
	} else if storageType == "" && len(cfg.DriverCaps) > 0 {
		for name := range cfg.DriverCaps {
			storageType = name
			break
		}
	}
	pluginSrv, err := storage.NewGRPCPluginServer(storage.GRPCPluginServerConfig{
		PluginID:        cfg.PluginID,
		Version:         cfg.Version,
		StorageType:          storageType,
		Caps:                 caps,
		OAuthProvider:        cfg.OAuthProvider || cfg.OAuthProviderHandler != nil,
		OAuthProviderHandler: cfg.OAuthProviderHandler,
		Builders:        cfg.Builders,
		ConfigSchemaRaw: cfg.ConfigSchemaRaw,
		Session:         session,
		Hooks:           cfg.Hooks,
		CallbackWriter:  callbackWriterOrDefault(cfg.CallbackWriter),
	})
	if err != nil {
		t.Fatalf("plugintest: grpc server: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("plugintest: listen: %v", err)
	}
	s := &Server{
		PluginID:   cfg.PluginID,
		SessionID:  cfg.SessionID,
		Token:      cfg.Token,
		Address:    ln.Addr().String(),
		Authority:  root,
		ClientLeaf: clientLeaf,
		Session:    session,
		Plugin:     pluginSrv,
		ln:         ln,
		closed:     make(chan struct{}),
	}
	go func() { _ = pluginSrv.GRPC().Serve(ln) }()
	t.Cleanup(s.Close)
	return s
}

// callbackWriterOrDefault 返回配置的写回通道；未配置时使用内存写回。
func callbackWriterOrDefault(w storage.CallbackTokenWriter) storage.CallbackTokenWriter {
	if w == nil {
		return memoryCallbackWriter{}
	}
	return w
}

// Close 停止服务端并释放会话与实例资源（幂等）。
func (s *Server) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		_ = s.ln.Close()
		s.Plugin.GRPC().Stop()
		s.Plugin.Close()
		s.Session.Close()
		close(s.closed)
	})
}

// Dial 以宿主客户端身份建立 mTLS 连接；连接在测试结束时自动关闭。
func (s *Server) Dial(t testing.TB) *grpc.ClientConn {
	t.Helper()
	conn, err := plugintransport.DialPlugin(plugintransport.HostDialOptions{
		Address:        s.Address,
		ClientLeaf:     s.ClientLeaf,
		ServerRootsPEM: s.Authority.RootPEM(),
		ServerIdentity: plugintransport.PluginServerIdentity(s.PluginID, s.SessionID),
		SessionToken:   s.Token,
	})
	if err != nil {
		t.Fatalf("plugintest: dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
