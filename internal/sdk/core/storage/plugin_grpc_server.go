package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	"lumichera_storage_s3/internal/sdk/core/storageschema"
	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// GRPCPluginServerHooks 仅测试使用：在关键 RPC 入口注入观测/暂停钩子（生产恒为 nil）。
type GRPCPluginServerHooks struct {
	BeforeGetCapabilities func(ctx context.Context)
	BeforeCreateInstance  func(ctx context.Context, handle string)
	AfterCreateInstance   func(ctx context.Context, handle string)
	AfterCloseInstance    func(handle string)
	// BeforePushTokenUpdate 在令牌推送应用前调用；返回错误时以该错误结束 RPC（测试可注入暂停或失败）。
	BeforePushTokenUpdate func(ctx context.Context, push OAuthUpdatePushRequest) error
}

// GRPCPluginServerConfig 配置托管存储插件 gRPC 服务端。
// 兼容旧 HTTP 原型的所有业务行为，但只暴露 gRPC 服务。
type GRPCPluginServerConfig struct {
	PluginID      string
	Version       string
	StorageType   string
	Caps          Caps
	OAuthProvider bool
	// OAuthProviderHandler 非空时注册 StorageOAuthProvider 服务；必须与 OAuthProvider 标志严格一致。
	OAuthProviderHandler OAuthProviderHandler
	Builders             map[string]PluginDriverBuilder
	ConfigSchemaRaw      []byte
	// Session 提供 mTLS 材料、会话令牌与轮换状态。
	Session *plugintransport.ServerSession
	// CallbackWriter 把 OAuth 令牌写回宿主；为 nil 时使用 Session 的 mTLS 回调通道。
	CallbackWriter CallbackTokenWriter
	// Hooks 仅测试使用，生产必须为 nil。
	Hooks *GRPCPluginServerHooks
}

// GRPCPluginServer 实现托管存储插件 v1 gRPC 契约。
type GRPCPluginServer struct {
	storagev1.UnimplementedStorageInstanceServer
	storagev1.UnimplementedStorageObjectServer
	storagev1.UnimplementedStorageMultipartServer
	storagev1.UnimplementedStorageFragmentServer
	storagev1.UnimplementedStorageOAuthServer
	storagev1.UnimplementedStorageOAuthProviderServer

	cfg           GRPCPluginServerConfig
	store         *pluginInstanceStore
	health        *health.Server
	grpcSrv       *grpc.Server
	schemaVersion uint32
	schemaSHA256  string
}

// NewGRPCPluginServer 创建 gRPC 服务端并注册全部服务。
// 服务端仅绑定 mTLS + TLS 1.3 + ALPN h2，未通过证书身份与令牌校验的调用一律拒绝。
func NewGRPCPluginServer(cfg GRPCPluginServerConfig) (*GRPCPluginServer, error) {
	if cfg.Session == nil {
		return nil, errors.New("storage: plugin session is required")
	}
	if cfg.OAuthProvider != (cfg.OAuthProviderHandler != nil) {
		return nil, errors.New("storage: oauth_provider capability must match StorageOAuthProvider service registration")
	}
	tlsCfg, err := cfg.Session.TLSConfig()
	if err != nil {
		return nil, err
	}
	var schemaVersion uint32
	var schemaSHA256 string
	if len(cfg.ConfigSchemaRaw) > 0 {
		expectedDriver := strings.ToLower(strings.TrimSpace(cfg.StorageType))
		if expectedDriver == "" && len(cfg.Builders) == 1 {
			for k := range cfg.Builders {
				expectedDriver = k
			}
		}
		compiled, perr := storageschema.Parse(cfg.ConfigSchemaRaw, expectedDriver)
		if perr != nil {
			return nil, fmt.Errorf("storage: invalid plugin config schema: %w", perr)
		}
		schemaVersion = compiled.Version
		schemaSHA256 = compiled.SHA256
	}
	s := &GRPCPluginServer{
		cfg:           cfg,
		store:         newPluginInstanceStore(),
		health:        health.NewServer(),
		schemaVersion: schemaVersion,
		schemaSHA256:  schemaSHA256,
	}
	if s.cfg.CallbackWriter == nil {
		// 默认经会话专属 mTLS 分区凭据写回宿主共享回调监听器（Managed 唯一允许路径）。
		s.cfg.CallbackWriter = sessionCallbackWriter{session: cfg.Session}
	}
	opts := append([]grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(tlsCfg)),
		grpc.MaxRecvMsgSize(MaxGRPCMessageSize),
		grpc.MaxSendMsgSize(MaxGRPCMessageSize),
		// 大文件流与控制 RPC 分离：显式流控窗口避免默认值限制吞吐。
		grpc.InitialWindowSize(1 << 20),
		grpc.InitialConnWindowSize(16 << 20),
		grpc.UnaryInterceptor(plugintransport.UnarySessionAuth(cfg.Session)),
		grpc.StreamInterceptor(plugintransport.StreamSessionAuth(cfg.Session)),
	}, plugintransport.ServerKeepaliveOptions()...)
	gs := grpc.NewServer(opts...)
	s.grpcSrv = gs
	storagev1.RegisterStorageInstanceServer(gs, s)
	storagev1.RegisterStorageObjectServer(gs, s)
	storagev1.RegisterStorageMultipartServer(gs, s)
	storagev1.RegisterStorageFragmentServer(gs, s)
	storagev1.RegisterStorageOAuthServer(gs, s)
	if cfg.OAuthProviderHandler != nil {
		storagev1.RegisterStorageOAuthProviderServer(gs, s)
	}
	commonv1.RegisterPluginControlServer(gs, cfg.Session.ControlService())
	healthpb.RegisterHealthServer(gs, s.health)
	go s.store.reapLoop()
	s.health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	return s, nil
}

// GRPC 返回底层服务器（用于 Serve）。
func (s *GRPCPluginServer) GRPC() *grpc.Server { return s.grpcSrv }

// InstanceCount 返回当前持有的实例数量。
func (s *GRPCPluginServer) InstanceCount() int { return s.store.InstanceCount() }

// SetNotServing 标记进程不再接受新业务（停机流程）。
func (s *GRPCPluginServer) SetNotServing() {
	s.health.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
}

// Close 停止 TTL 回收并释放全部实例。
func (s *GRPCPluginServer) Close() { s.store.Close() }

// ---------------------------------------------------------------------------
// StorageInstance
// ---------------------------------------------------------------------------

func (s *GRPCPluginServer) GetCapabilities(ctx context.Context, _ *storagev1.GetCapabilitiesRequest) (*storagev1.GetCapabilitiesResponse, error) {
	if s.cfg.Hooks != nil && s.cfg.Hooks.BeforeGetCapabilities != nil {
		s.cfg.Hooks.BeforeGetCapabilities(ctx)
	}
	storageType := strings.ToLower(strings.TrimSpace(s.cfg.StorageType))
	if storageType == "" && len(s.cfg.Builders) == 1 {
		for k := range s.cfg.Builders {
			storageType = strings.ToLower(k)
		}
	}
	return &storagev1.GetCapabilitiesResponse{
		PluginId:               s.cfg.PluginID,
		Version:                s.cfg.Version,
		StorageProtocolVersion: PluginProtocolVersion,
		StorageType:            storageType,
		Caps:                   capsToWire(s.cfg.Caps),
		OauthProvider:          s.cfg.OAuthProvider,
		ConfigSchemaVersion:    s.schemaVersion,
		ConfigSchemaSha256:     s.schemaSHA256,
	}, nil
}

// validateOAuthLeaseEndpoint 核对租约回调端点与会话已认证的回调端点（地址 + 服务端身份）一致。
// 使用默认会话通道（sessionCallbackWriter）时才会经过 mTLS HostOAuth，因此必须提前校验。
func (s *GRPCPluginServer) validateOAuthLeaseEndpoint(ep *commonv1.CallbackEndpoint) error {
	if s == nil || s.cfg.Session == nil {
		return nil
	}
	if _, isSession := s.cfg.CallbackWriter.(sessionCallbackWriter); !isSession {
		// 注入的自定义写回通道自行负责端点约定。
		return nil
	}
	if ep == nil {
		return fmt.Errorf("%w: oauth lease callback endpoint is required", ErrInvalidRequest)
	}
	if err := s.cfg.Session.ValidateCallbackEndpoint(ep); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return nil
}

// sessionCallbackWriter 用插件会话的 mTLS 分区凭据把令牌写回宿主共享回调监听器。
type sessionCallbackWriter struct {
	session *plugintransport.ServerSession
}

func (w sessionCallbackWriter) PersistCallbackToken(ctx context.Context, req *storagev1.PersistTokenRequest) (*storagev1.PersistTokenResponse, error) {
	if w.session == nil {
		return nil, plugintransport.ErrCallbackNotConfigured
	}
	return w.session.CallbackPersistToken(ctx, req)
}

// CreateInstance 创建实例；只有非临时句柄才会获得 OAuth 回调凭据/写回租约。
func (s *GRPCPluginServer) CreateInstance(ctx context.Context, req *storagev1.CreateInstanceRequest) (*storagev1.CreateInstanceResponse, error) {
	settings, err := SettingsFromWire(req.GetSettings())
	if err != nil {
		return nil, PluginStatusError(fmt.Errorf("%w: %v", ErrInvalidRequest, err))
	}
	init := InstanceInitRequest{
		Handle:            req.GetInstanceHandle(),
		DriverName:        req.GetDriverName(),
		DriverType:        req.GetDriverType(),
		Root:              req.GetRoot(),
		Settings:          settings,
		BindingGeneration: req.GetBindingGeneration(),
		RuntimeGeneration: req.GetRuntimeGeneration(),
		Ephemeral:         req.GetEphemeral(),
		TTLSeconds:        int(req.GetTtlSeconds()),
	}
	if lease := req.GetOauthCallback(); lease != nil {
		if init.Ephemeral {
			return nil, PluginStatusError(fmt.Errorf("%w: temporary instance must not receive oauth lease", ErrInvalidRequest))
		}
		if strings.TrimSpace(lease.GetCallbackToken()) == "" {
			return nil, PluginStatusError(fmt.Errorf("%w: oauth lease callback_token is required", ErrInvalidRequest))
		}
		// 复核目标端点与身份：租约必须与会话已认证的回调端点一致，
		// 否则把配置错误推迟到首次令牌刷新才爆发。
		if err := s.validateOAuthLeaseEndpoint(lease.GetEndpoint()); err != nil {
			return nil, PluginStatusError(errors.Join(ErrPreCommit, err))
		}
		endpoint := ""
		if lease.GetEndpoint() != nil {
			endpoint = lease.GetEndpoint().GetAddress()
		}
		init.OAuthCallback = &OAuthCallbackConfig{
			URL:            endpoint,
			Token:          lease.GetCallbackToken(),
			Endpoint:       lease.GetEndpoint(),
			AuthGeneration: lease.GetAuthGeneration(),
			TokenVersion:   lease.GetTokenVersion(),
		}
		init.CallbackWriter = s.cfg.CallbackWriter
	}

	if s.cfg.Hooks != nil && s.cfg.Hooks.BeforeCreateInstance != nil {
		s.cfg.Hooks.BeforeCreateInstance(ctx, init.Handle)
	}
	inst, err := buildInstance(init, s.cfg.Builders)
	if err != nil {
		return nil, PluginStatusError(err)
	}
	stored, _, insErr := s.store.InsertOrExisting(inst)
	if insErr != nil {
		return nil, PluginStatusError(insErr)
	}
	if s.cfg.Hooks != nil && s.cfg.Hooks.AfterCreateInstance != nil {
		s.cfg.Hooks.AfterCreateInstance(ctx, stored.handle)
	}
	snapshot := instanceInitResponse(stored)
	return &storagev1.CreateInstanceResponse{
		InstanceHandle:    snapshot.Handle,
		DriverType:        snapshot.DriverType,
		Caps:              capsToWire(snapshot.Caps),
		Optional:          optionalToWire(snapshot.Optional),
		MultipartStrategy: strategyToWire(snapshot.MultipartStrategy),
		FragmentStrategy:  strategyToWire(snapshot.FragmentStrategy),
	}, nil
}

func (s *GRPCPluginServer) CloseInstance(_ context.Context, req *storagev1.CloseInstanceRequest) (*storagev1.CloseInstanceResponse, error) {
	// 未知句柄按幂等成功处理。
	handle := strings.TrimSpace(req.GetInstanceHandle())
	s.store.Delete(handle)
	if s.cfg.Hooks != nil && s.cfg.Hooks.AfterCloseInstance != nil {
		s.cfg.Hooks.AfterCloseInstance(handle)
	}
	return &storagev1.CloseInstanceResponse{}, nil
}

func (s *GRPCPluginServer) CheckInstance(ctx context.Context, req *storagev1.CheckInstanceRequest) (*storagev1.CheckInstanceResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	if err := inst.driver.Health(ctx); err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.CheckInstanceResponse{}, nil
}

func (s *GRPCPluginServer) instance(handle string) (*pluginServerInstance, error) {
	inst, ok := s.store.Get(strings.TrimSpace(handle))
	if !ok {
		return nil, PluginStatusError(errors.Join(ErrPreCommit, fmt.Errorf("%w: instance %q not found", ErrInstanceNotFound, handle)))
	}
	return inst, nil
}

// ---------------------------------------------------------------------------
// StorageObject
// ---------------------------------------------------------------------------

func (s *GRPCPluginServer) PutObject(stream storagev1.StorageObject_PutObjectServer) error {
	first, err := stream.Recv()
	if err != nil {
		return PluginStatusError(fmt.Errorf("%w: put header missing", ErrInvalidRequest))
	}
	hdr := first.GetHeader()
	if hdr == nil {
		return PluginStatusError(fmt.Errorf("%w: first put frame must be header", ErrInvalidRequest))
	}
	inst, err := s.instance(hdr.GetInstanceHandle())
	if err != nil {
		return err
	}
	mode := hdr.GetMode()
	if mode == storagev1.PutMode_PUT_MODE_UNSPECIFIED {
		// 枚举零值表示未指定，禁止静默猜测写入模式。
		return PluginStatusError(fmt.Errorf("%w: put mode is required", ErrInvalidRequest))
	}
	size, hasSize := int64(-1), false
	if hdr.Size != nil {
		size = hdr.GetSize()
		hasSize = true
		if size < 0 {
			return PluginStatusError(fmt.Errorf("%w: size must not be negative", ErrInvalidRequest))
		}
	}

	reader := &putObjectReader{stream: stream, limit: -1}
	if hasSize {
		reader.limit = size
	}
	var opErr error
	switch mode {
	case storagev1.PutMode_PUT_MODE_PUT_STREAM:
		sp, ok := inst.driver.(StreamPutter)
		if !ok {
			return PluginStatusError(fmt.Errorf("%w: stream put not supported", ErrUnsupported))
		}
		if !hasSize {
			return PluginStatusError(fmt.Errorf("%w: stream put requires size", ErrInvalidRequest))
		}
		opErr = sp.PutStream(stream.Context(), hdr.GetKey(), reader, size)
	default:
		opErr = inst.driver.Put(stream.Context(), hdr.GetKey(), reader, size)
	}

	// 即使驱动已读满声明长度，也要确认客户端正常结束发送。
	// 驱动已失败时不读取剩余正文：客户端仍在发送，读取只会误判超长/短读。
	if opErr != nil {
		// 驱动已经被调用；即使尚未交付字节，流帧违约也发生在驱动调用之后，远端可能已有副作用。
		if reader.count > 0 || reader.invalidFrame {
			return PluginStatusError(errors.Join(opErr, ErrPostCommit, ErrSideEffectUncertain))
		}
		return PluginStatusError(opErr)
	}
	if drainErr := reader.drain(); drainErr != nil {
		return PluginStatusError(errors.Join(drainErr, ErrPostCommit, ErrSideEffectUncertain))
	}
	if err := stream.SendAndClose(&storagev1.PutObjectResponse{Size: reader.count}); err != nil {
		return err
	}
	return nil
}

// putObjectReader 把客户端流适配为 io.Reader，并拒绝重复 header 与非法帧。
// limit >= 0 时严格把交给驱动的字节数限制在声明长度内，超长与提前结束都不得成功。
type putObjectReader struct {
	stream storagev1.StorageObject_PutObjectServer
	buf    []byte
	err    error
	done   bool
	limit  int64
	count  int64
	// invalidFrame 标记 reader 自身因客户端流帧违约（短发/重复 header）产生的错误。
	invalidFrame bool
}

func (r *putObjectReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		if r.done || r.err != nil {
			if r.err != nil {
				return 0, r.err
			}
			return 0, io.EOF
		}
		msg, err := r.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				r.done = true
				if r.limit >= 0 && r.count < r.limit {
					r.err = fmt.Errorf("%w: client ended after %d of %d declared bytes", ErrInvalidRequest, r.count, r.limit)
					r.invalidFrame = true
					return 0, r.err
				}
				return 0, io.EOF
			}
			r.err = normalizeStreamReadError(r.stream.Context(), err)
			return 0, r.err
		}
		if msg.GetHeader() != nil {
			r.err = fmt.Errorf("%w: duplicate header frame", ErrInvalidRequest)
			r.invalidFrame = true
			return 0, r.err
		}
		r.buf = msg.GetChunk()
		if len(r.buf) == 0 {
			continue
		}
	}
	if r.limit >= 0 {
		remaining := r.limit - r.count
		if remaining <= 0 {
			// 已读满声明长度：后续任何数据都视为客户端超长发送。
			return 0, io.EOF
		}
		if int64(len(p)) > remaining {
			p = p[:remaining]
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	r.count += int64(n)
	return n, nil
}

// drain 读取剩余帧，任何额外数据都表示客户端超长发送；提前结束同样不得成功。
func (r *putObjectReader) drain() error {
	if r.err != nil {
		return r.err
	}
	if r.limit >= 0 && r.count < r.limit {
		return fmt.Errorf("%w: client ended after %d of %d declared bytes", ErrInvalidRequest, r.count, r.limit)
	}
	if len(r.buf) > 0 {
		return fmt.Errorf("%w: client sent more bytes than declared", ErrInvalidRequest)
	}
	for !r.done {
		msg, err := r.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				r.done = true
				return nil
			}
			if nErr := normalizeStreamReadError(r.stream.Context(), err); isStreamAbort(nErr) {
				return nErr
			}
			return fmt.Errorf("%w: read trailing frame: %v", ErrInvalidRequest, err)
		}
		if msg.GetHeader() != nil {
			return fmt.Errorf("%w: duplicate header frame", ErrInvalidRequest)
		}
		if len(msg.GetChunk()) > 0 {
			return fmt.Errorf("%w: client sent more bytes than declared", ErrInvalidRequest)
		}
	}
	return nil
}

func (s *GRPCPluginServer) GetObject(req *storagev1.GetObjectRequest, stream storagev1.StorageObject_GetObjectServer) error {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return err
	}
	// 不额外 Stat：Get 在首帧前返回的错误本身就是同步失败边界，避免每下载一次多打一次云端。
	rc, err := inst.driver.Get(stream.Context(), req.GetKey(), req.GetOffset(), req.GetLength())
	if err != nil {
		return PluginStatusError(err)
	}
	defer rc.Close()
	// 首帧固定返回 header，即使对象为空也先发 header 再正常结束流。
	if err := stream.Send(&storagev1.GetObjectResponse{
		Frame: &storagev1.GetObjectResponse_Header{Header: &storagev1.GetObjectHeader{}},
	}); err != nil {
		return err
	}
	return streamChunks(stream.Context(), rc, stream.Send)
}

func streamChunks(ctx context.Context, rc io.Reader, send func(*storagev1.GetObjectResponse) error) error {
	buf := make([]byte, TransferChunkSize)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := rc.Read(buf)
		if n > 0 {
			if sendErr := send(&storagev1.GetObjectResponse{
				Frame: &storagev1.GetObjectResponse_Chunk{Chunk: append([]byte(nil), buf[:n]...)},
			}); sendErr != nil {
				return sendErr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return PluginStatusError(err)
		}
	}
}

// TransferChunkSize 是下载流单条消息的字节数（256 KiB）。
// 必须明显低于 gRPC 单消息上限：4 MiB 正文加上 Protobuf 开销会超出默认 4 MiB 限额。
const TransferChunkSize = UploadChunkSize

// MaxGRPCMessageSize 是单条 gRPC 消息上限（4 MiB），与方案 §5.2 一致。
const MaxGRPCMessageSize = plugintransport.MaxMessageSize

func (s *GRPCPluginServer) Stat(ctx context.Context, req *storagev1.StatObjectRequest) (*storagev1.StatObjectResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	info, err := inst.driver.Stat(ctx, req.GetKey())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.StatObjectResponse{Info: objectInfoToWire(info)}, nil
}

func (s *GRPCPluginServer) Exists(ctx context.Context, req *storagev1.ExistsObjectRequest) (*storagev1.ExistsObjectResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	exists, err := inst.driver.Exists(ctx, req.GetKey())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.ExistsObjectResponse{Exists: exists}, nil
}

func (s *GRPCPluginServer) Size(ctx context.Context, req *storagev1.SizeObjectRequest) (*storagev1.SizeObjectResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	sz, ok := inst.driver.(Sizer)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	n, err := sz.Size(ctx, req.GetKey())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.SizeObjectResponse{Size: n}, nil
}

func (s *GRPCPluginServer) DeleteObject(ctx context.Context, req *storagev1.DeleteObjectRequest) (*storagev1.DeleteObjectResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	if err := inst.driver.Delete(ctx, req.GetKey()); err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.DeleteObjectResponse{}, nil
}

func (s *GRPCPluginServer) RenderThumbnail(req *storagev1.RenderThumbnailRequest, stream storagev1.StorageObject_RenderThumbnailServer) error {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return err
	}
	if !inst.optional.ThumbRenderer {
		return PluginStatusError(ErrThumbUnsupported)
	}
	tr, ok := inst.driver.(ThumbRenderer)
	if !ok {
		return PluginStatusError(ErrThumbUnsupported)
	}
	rc, err := tr.RenderThumb(stream.Context(), req.GetKey(), int(req.GetWidth()), req.GetFormat())
	if err != nil {
		return PluginStatusError(err)
	}
	defer rc.Close()
	if err := stream.Send(&storagev1.GetObjectResponse{
		Frame: &storagev1.GetObjectResponse_Header{Header: &storagev1.GetObjectHeader{
			ContentType: req.GetFormat(),
		}},
	}); err != nil {
		return err
	}
	return streamChunks(stream.Context(), rc, stream.Send)
}

// MaxFragmentBytes 是单个可恢复分片的硬安全上限（1 GiB）。// 驱动可公布更小的策略上限；该值只用于阻止按不可信请求无限分配内存。
const MaxFragmentBytes = 1 << 30

// normalizeStreamReadError 保留取消/超时语义：这类读取失败不得冒充 INVALID_ARGUMENT。
func normalizeStreamReadError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	switch status.Code(err) {
	case codes.Canceled:
		return context.Canceled
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	}
	return err
}

// isStreamAbort 报告错误是否来自取消或超时。
func isStreamAbort(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// maxFragmentBytes 返回实例分片策略允许的最大单次区间字节数。
func (inst *pluginServerInstance) maxFragmentBytes() int64 {
	limit := int64(0)
	if s := inst.fragmentStrategy; s != nil {
		if s.MaxPartSize > limit {
			limit = s.MaxPartSize
		}
		if s.DefaultPartSize > limit {
			limit = s.DefaultPartSize
		}
		if s.MinPartSize > limit {
			limit = s.MinPartSize
		}
	}
	if limit <= 0 || limit > MaxFragmentBytes {
		limit = MaxFragmentBytes
	}
	return limit
}

// ---------------------------------------------------------------------------
// StorageMultipart
// ---------------------------------------------------------------------------

func (s *GRPCPluginServer) CreateMultipart(ctx context.Context, req *storagev1.CreateMultipartRequest) (*storagev1.CreateMultipartResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	mp, ok := inst.driver.(MultipartUploader)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	id, err := mp.CreateMultipart(ctx, req.GetKey())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.CreateMultipartResponse{UploadId: id}, nil
}

func (s *GRPCPluginServer) UploadPart(stream storagev1.StorageMultipart_UploadPartServer) error {
	first, err := stream.Recv()
	if err != nil {
		return PluginStatusError(fmt.Errorf("%w: upload part header missing", ErrInvalidRequest))
	}
	hdr := first.GetHeader()
	if hdr == nil {
		return PluginStatusError(fmt.Errorf("%w: first upload part frame must be header", ErrInvalidRequest))
	}
	inst, err := s.instance(hdr.GetInstanceHandle())
	if err != nil {
		return err
	}
	mp, ok := inst.driver.(MultipartUploader)
	if !ok {
		return PluginStatusError(ErrUnsupported)
	}
	size := int64(-1)
	if hdr.Size != nil {
		size = hdr.GetSize()
		if size < 0 {
			return PluginStatusError(fmt.Errorf("%w: size must not be negative", ErrInvalidRequest))
		}
	}
	reader := &uploadPartReader{stream: stream, limit: size}
	etag, opErr := mp.UploadMultipartPart(stream.Context(), hdr.GetKey(), hdr.GetUploadId(), hdr.GetPartNumber(), reader, size)
	if opErr != nil {
		if reader.count > 0 || reader.invalidFrame {
			return PluginStatusError(errors.Join(opErr, ErrPostCommit, ErrSideEffectUncertain))
		}
		return PluginStatusError(opErr)
	}
	if drainErr := reader.drain(); drainErr != nil {
		return PluginStatusError(errors.Join(drainErr, ErrPostCommit, ErrSideEffectUncertain))
	}
	return stream.SendAndClose(&storagev1.UploadPartResponse{Etag: etag})
}

type uploadPartReader struct {
	stream storagev1.StorageMultipart_UploadPartServer
	buf    []byte
	err    error
	done   bool
	limit  int64
	count  int64
	// invalidFrame 标记 reader 自身因客户端流帧违约（短发/重复 header）产生的错误。
	invalidFrame bool
}

func (r *uploadPartReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		if r.done || r.err != nil {
			if r.err != nil {
				return 0, r.err
			}
			return 0, io.EOF
		}
		msg, err := r.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				r.done = true
				if r.limit >= 0 && r.count < r.limit {
					r.err = fmt.Errorf("%w: client ended after %d of %d declared bytes", ErrInvalidRequest, r.count, r.limit)
					r.invalidFrame = true
					return 0, r.err
				}
				return 0, io.EOF
			}
			r.err = normalizeStreamReadError(r.stream.Context(), err)
			return 0, r.err
		}
		if msg.GetHeader() != nil {
			r.err = fmt.Errorf("%w: duplicate header frame", ErrInvalidRequest)
			r.invalidFrame = true
			return 0, r.err
		}
		r.buf = msg.GetChunk()
	}
	if r.limit >= 0 {
		remaining := r.limit - r.count
		if remaining <= 0 {
			return 0, io.EOF
		}
		if int64(len(p)) > remaining {
			p = p[:remaining]
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	r.count += int64(n)
	return n, nil
}

func (r *uploadPartReader) drain() error {
	if r.err != nil {
		return r.err
	}
	if r.limit >= 0 && r.count < r.limit {
		return fmt.Errorf("%w: client ended after %d of %d declared bytes", ErrInvalidRequest, r.count, r.limit)
	}
	if len(r.buf) > 0 {
		return fmt.Errorf("%w: client sent more bytes than declared", ErrInvalidRequest)
	}
	for !r.done {
		msg, err := r.stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				r.done = true
				return nil
			}
			if nErr := normalizeStreamReadError(r.stream.Context(), err); isStreamAbort(nErr) {
				return nErr
			}
			return fmt.Errorf("%w: read trailing frame: %v", ErrInvalidRequest, err)
		}
		if msg.GetHeader() != nil {
			return fmt.Errorf("%w: duplicate header frame", ErrInvalidRequest)
		}
		if len(msg.GetChunk()) > 0 {
			return fmt.Errorf("%w: client sent more bytes than declared", ErrInvalidRequest)
		}
	}
	return nil
}

func (s *GRPCPluginServer) ListParts(ctx context.Context, req *storagev1.ListPartsRequest) (*storagev1.ListPartsResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	mp, ok := inst.driver.(MultipartUploader)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	parts, err := mp.ListMultipartParts(ctx, req.GetKey(), req.GetUploadId())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.ListPartsResponse{Parts: uploadPartsToWire(parts)}, nil
}

func (s *GRPCPluginServer) CompleteMultipart(ctx context.Context, req *storagev1.CompleteMultipartRequest) (*storagev1.CompleteMultipartResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	mp, ok := inst.driver.(MultipartUploader)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	if err := mp.CompleteMultipart(ctx, req.GetKey(), req.GetUploadId(), uploadPartsFromWire(req.GetParts())); err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.CompleteMultipartResponse{}, nil
}

func (s *GRPCPluginServer) AbortMultipart(ctx context.Context, req *storagev1.AbortMultipartRequest) (*storagev1.AbortMultipartResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	mp, ok := inst.driver.(MultipartUploader)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	if err := mp.AbortMultipart(ctx, req.GetKey(), req.GetUploadId()); err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.AbortMultipartResponse{}, nil
}

// ---------------------------------------------------------------------------
// StorageFragment
// ---------------------------------------------------------------------------

func (s *GRPCPluginServer) CreateFragment(ctx context.Context, req *storagev1.CreateFragmentRequest) (*storagev1.CreateFragmentResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	fg, ok := inst.driver.(FragmentUploader)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	url, expire, err := fg.CreateFragmentSession(ctx, req.GetKey())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.CreateFragmentResponse{UploadUrl: url, ExpireUnix: expire}, nil
}

func (s *GRPCPluginServer) QueryOffset(ctx context.Context, req *storagev1.QueryFragmentOffsetRequest) (*storagev1.QueryFragmentOffsetResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	fg, ok := inst.driver.(FragmentUploader)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	next, expire, err := fg.QueryFragmentOffset(ctx, req.GetUploadUrl())
	if err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.QueryFragmentOffsetResponse{Next: next, ExpireUnix: expire}, nil
}

func (s *GRPCPluginServer) UploadRange(stream storagev1.StorageFragment_UploadRangeServer) error {
	first, err := stream.Recv()
	if err != nil {
		return PluginStatusError(fmt.Errorf("%w: upload range header missing", ErrInvalidRequest))
	}
	hdr := first.GetHeader()
	if hdr == nil {
		return PluginStatusError(fmt.Errorf("%w: first upload range frame must be header", ErrInvalidRequest))
	}
	start, end, total := hdr.GetStart(), hdr.GetEnd(), hdr.GetTotal()
	if total < 0 || start < 0 || end < start || end >= total {
		return PluginStatusError(fmt.Errorf("%w: invalid range [%d,%d] total=%d", ErrInvalidRequest, start, end, total))
	}
	want := end - start + 1
	inst, err := s.instance(hdr.GetInstanceHandle())
	if err != nil {
		return err
	}
	fg, ok := inst.driver.(FragmentUploader)
	if !ok {
		return PluginStatusError(ErrUnsupported)
	}
	// 声明长度必须落在实例分片策略允许的上限内，禁止按请求自报大小预分配内存。
	if limit := inst.maxFragmentBytes(); want > limit {
		return PluginStatusError(&PluginFieldError{
			Field: "fragment_size",
			Err:   fmt.Errorf("%w: fragment range %d bytes exceeds instance limit %d", ErrInvalidRequest, want, limit),
		})
	}

	// 容量按安全上限渐进增长，避免一次性按远端声明分配。
	initial := want
	if initial > 1<<20 {
		initial = 1 << 20
	}
	data := make([]byte, 0, initial)
	for {
		msg, recvErr := stream.Recv()
		if recvErr != nil {
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if nErr := normalizeStreamReadError(stream.Context(), recvErr); isStreamAbort(nErr) {
				return PluginStatusError(nErr)
			}
			return PluginStatusError(fmt.Errorf("%w: read fragment data: %v", ErrInvalidRequest, recvErr))
		}
		if msg.GetHeader() != nil {
			return PluginStatusError(fmt.Errorf("%w: duplicate header frame", ErrInvalidRequest))
		}
		chunk := msg.GetChunk()
		if int64(len(data))+int64(len(chunk)) > want {
			return PluginStatusError(fmt.Errorf("%w: fragment bytes exceed declared range", ErrInvalidRequest))
		}
		data = append(data, chunk...)
	}
	if int64(len(data)) != want {
		return PluginStatusError(fmt.Errorf("%w: fragment bytes %d != %d", ErrInvalidRequest, len(data), want))
	}
	done, expire, err := fg.PutFragmentRange(stream.Context(), hdr.GetUploadUrl(), data, start, end, total)
	if err != nil {
		return PluginStatusError(err)
	}
	return stream.SendAndClose(&storagev1.UploadRangeResponse{Done: done, ExpireUnix: expire})
}

func (s *GRPCPluginServer) AbortFragment(ctx context.Context, req *storagev1.AbortFragmentRequest) (*storagev1.AbortFragmentResponse, error) {
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	fg, ok := inst.driver.(FragmentUploader)
	if !ok {
		return nil, PluginStatusError(ErrUnsupported)
	}
	if err := fg.AbortFragmentSession(ctx, req.GetUploadUrl()); err != nil {
		return nil, PluginStatusError(err)
	}
	return &storagev1.AbortFragmentResponse{}, nil
}

// ---------------------------------------------------------------------------
// StorageOAuth
// ---------------------------------------------------------------------------

func (s *GRPCPluginServer) PushTokenUpdate(ctx context.Context, req *storagev1.PushTokenUpdateRequest) (*storagev1.PushTokenUpdateResponse, error) {
	var action string
	switch req.GetAction() {
	case storagev1.OAuthUpdateAction_OAUTH_UPDATE_ACTION_REFRESH:
		action = "refresh"
	case storagev1.OAuthUpdateAction_OAUTH_UPDATE_ACTION_CLEAR:
		action = "clear"
	default:
		return nil, PluginStatusError(fmt.Errorf("%w: oauth update action is required", ErrInvalidRequest))
	}
	push := OAuthUpdatePushRequest{
		Action:         action,
		AuthGeneration: req.GetAuthGeneration(),
		TokenVersion:   req.GetTokenVersion(),
	}
	if snap := req.GetToken(); snap != nil {
		tok := tokenFromWire(snap)
		push.Token = &tok
	}
	if s.cfg.Hooks != nil && s.cfg.Hooks.BeforePushTokenUpdate != nil {
		if err := s.cfg.Hooks.BeforePushTokenUpdate(ctx, push); err != nil {
			return nil, err
		}
	}
	inst, err := s.instance(req.GetInstanceHandle())
	if err != nil {
		return nil, err
	}
	updater, ok := inst.driver.(PluginOAuthUpdater)
	if !ok {
		// 未实现更新器时保持旧空操作成功语义。
		return &storagev1.PushTokenUpdateResponse{}, nil
	}
	if err := updater.ApplyOAuthUpdate(push); err != nil {
		return nil, PluginStatusError(err)
	}
	_ = ctx
	return &storagev1.PushTokenUpdateResponse{}, nil
}
