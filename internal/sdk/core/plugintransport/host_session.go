package plugintransport

import (
	"context"
	"crypto/rand"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strings"
	"sync"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	"lumichera_storage_s3/internal/sdk/utils/proc"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// 传输标识必须与清单准入矩阵保持一致。
const (
	// TransportGRPC 是唯一允许的托管传输协议。
	TransportGRPC = "grpc"
	// TransportV1 是第一版 gRPC 绑定。
	TransportV1 = "1"
	// SecurityMTLS 是唯一允许的托管传输安全模式。
	SecurityMTLS = "mtls"
	// PortPlaceholder 是清单运行参数中的监听端口占位符。
	PortPlaceholder = "${PORT}"
)

func listenLoopback() (net.Listener, error) {
	return net.Listen("tcp", "127.0.0.1:0")
}

func pkixNameCallbackServer() pkix.Name {
	return pkix.Name{CommonName: "lumichera host callback server", Organization: []string{"lumichera"}}
}

func pkixNameCallbackClient(pluginID string) pkix.Name {
	return pkix.Name{CommonName: "lumichera callback client " + pluginID, Organization: []string{"lumichera"}}
}

var (
	// ErrSessionHandshake 表示启动握手（Describe/Health/能力校验）失败。
	ErrSessionHandshake = errors.New("plugintransport: managed session handshake failed")
	// ErrSessionStopped 表示会话已关闭。
	ErrSessionStopped = errors.New("plugintransport: managed session stopped")
	// ErrSessionNoReady 表示握手未通过，不得发布 Ready。
	ErrSessionNoReady = errors.New("plugintransport: managed session not ready")
)

const (
	// DefaultReadyTimeout 是启动握手总期限。
	DefaultReadyTimeout = 120 * time.Second
	// DefaultHealthTimeout 是单次健康检查期限。
	DefaultHealthTimeout = 5 * time.Second
	// DefaultShutdownGrace 是有界优雅停机期限。
	DefaultShutdownGrace = 5 * time.Second
)

// SessionRequest 是宿主启动一个托管插件进程会话所需的全部输入。
// 清单本身已由准入阶段完成 gRPC + mTLS 校验，这里只接收已解析的运行参数。
type SessionRequest struct {
	PluginID               string
	PluginType             string
	PackageVersion         string
	ProtocolVersion        string
	StorageProtocolVersion string
	// ExpectedStorageType 是清单声明的规范化存储类型（仅 Storage）。
	ExpectedStorageType string

	// RequiredServices 是必须由 Describe 申报的服务全限定名集合。
	RequiredServices []string

	Command string
	Args    []string
	Dir     string
	Env     []string

	// ReadyTimeout 覆盖默认握手总期限。
	ReadyTimeout time.Duration
	// RotationDrainTimeout 是会话轮换切换新连接后等待旧连接存量流排空的上限（0 表示不额外等待）。
	RotationDrainTimeout time.Duration
	// WriteTimeout 覆盖首帧写入期限。
	WriteTimeout time.Duration
	// ShutdownGrace 覆盖优雅停机期限。
	ShutdownGrace time.Duration

	Stdout io.Writer
	Stderr io.Writer

	// ValidateCapabilities 在健康检查通过后执行能力握手校验（如 GetCapabilities 驱动集合）。
	// 返回错误时绝不发布会话。
	ValidateCapabilities func(ctx context.Context, sess *ManagedSession) error
	// NeedsCallback 表示该会话需要反向 OAuth 写回能力（OneDrive / Google Drive）。
	NeedsCallback bool
	// CallbackServer 是宿主共享回调监听器；NeedsCallback 时必须提供。
	CallbackServer *CallbackServer
	// NewJob 允许测试注入进程树隔离实现。
	NewJob func() (ProcessJob, error)
	// PrepareCommand 注入平台相关设置（如隐藏窗口）。
	PrepareCommand func(*exec.Cmd)
	// Now 仅测试使用。
	Now func() time.Time
}

// ManagedSession 是宿主持有的一个托管插件进程会话：进程树、连接、信任材料与握手结果。
// 连接凭据与会话令牌不序列化到任何对外诊断。
type ManagedSession struct {
	Request SessionRequest

	sessionID  string
	generation uint64
	address    string
	token      string

	root       *Authority
	clientLeaf *Leaf
	serverLeaf *Leaf
	// callbackRoot 是会话专用回调客户端根（仅 NeedsCallback 时非空）。
	callbackRoot *CallbackClientRoot
	// activeCertGeneration 是当前活动证书代次（初始 1，轮换激活后递增）。
	activeCertGeneration uint64
	serverID     Identity
	clientID     Identity

	conn       *grpc.ClientConn
	controlConn *grpc.ClientConn
	control    commonv1.PluginControlClient
	process    *ManagedProcess

	mu        sync.RWMutex
	rotationMu sync.Mutex
	pendingRotation *hostRotationPlan
	connObserversMu sync.RWMutex
	connObservers []connObserverEntry
	nextConnObserverID uint64
	closed    bool
	describe  *commonv1.DescribeResponse
	startedAt time.Time
}

// SessionID 返回本次进程会话标识。
func (s *ManagedSession) SessionID() string { return s.sessionID }

// Generation 返回运行代次。
func (s *ManagedSession) Generation() uint64 { return s.generation }

// Address 返回回环监听地址（不含 scheme）。
func (s *ManagedSession) Address() string { return s.address }

// Describe 返回握手时核验过的插件身份。
func (s *ManagedSession) Describe() *commonv1.DescribeResponse {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.describe
}

// Connection 返回业务连接，供存储层构造生成客户端。并发关闭后返回 nil。
func (s *ManagedSession) Connection() *grpc.ClientConn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.conn
}

// SessionToken 返回受保护 metadata 所需的会话令牌。
func (s *ManagedSession) SessionToken() string { return s.token }

// PluginServerIdentity 返回期望的插件服务端身份。
func (s *ManagedSession) PluginServerIdentity() Identity { return s.serverID }

// AddConnectionObserver 注册业务数据连接热切换观察者（现有代理持有者据此平滑迁移到新连接）。
// 返回幂等注销函数；代理关闭或客户端被替换时应调用以释放观察者引用。
func (s *ManagedSession) AddConnectionObserver(fn func(*grpc.ClientConn)) func() {
	if s == nil || fn == nil {
		return func() {}
	}
	id := uint64(0)
	s.connObserversMu.Lock()
	s.nextConnObserverID++
	id = s.nextConnObserverID
	s.connObservers = append(s.connObservers, connObserverEntry{id: id, fn: fn})
	s.connObserversMu.Unlock()
	return func() {
		s.connObserversMu.Lock()
		for i, entry := range s.connObservers {
			if entry.id == id {
				s.connObservers = append(s.connObservers[:i], s.connObservers[i+1:]...)
				break
			}
		}
		s.connObserversMu.Unlock()
	}
}

type connObserverEntry struct {
	id uint64
	fn func(*grpc.ClientConn)
}

func (s *ManagedSession) notifyConnectionObservers(conn *grpc.ClientConn) {
	if s == nil || conn == nil {
		return
	}
	s.connObserversMu.RLock()
	entries := append([]connObserverEntry(nil), s.connObservers...)
	s.connObserversMu.RUnlock()
	for _, entry := range entries {
		entry.fn(conn)
	}
}

// PluginID 返回会话绑定的插件标识。
func (s *ManagedSession) PluginID() string { return s.Request.PluginID }

// NeedsCallback 报告该会话是否持有反向 OAuth 回调能力。
func (s *ManagedSession) NeedsCallback() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.callbackRoot != nil
}

// ActiveCertificateGeneration 返回当前活动证书代次。
func (s *ManagedSession) ActiveCertificateGeneration() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.activeCertGeneration == 0 {
		return 1
	}
	return s.activeCertGeneration
}

// StartedAt 返回启动时间。
func (s *ManagedSession) StartedAt() time.Time { return s.startedAt }

// PID 返回插件进程 ID（已关闭时为 0）。
func (s *ManagedSession) PID() int {
	s.mu.RLock()
	process := s.process
	s.mu.RUnlock()
	if process == nil {
		return 0
	}
	return process.PID()
}

// Done 返回进程退出信号；进程已释放时返回已关闭通道。
func (s *ManagedSession) Done() <-chan struct{} {
	s.mu.RLock()
	process := s.process
	s.mu.RUnlock()
	if process == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return process.Done()
}

// NewSessionID 生成随机会话标识。
func NewSessionID() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("plugintransport: generate session id: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
}

func (s *ManagedSession) now() time.Time {
	if s.Request.Now != nil {
		return s.Request.Now()
	}
	return time.Now()
}

// StartManagedSession 创建会话、挂起启动进程、写入启动帧、建立 mTLS 连接并完成启动握手。
// 任一步骤失败都会关闭连接、撤销会话并回收进程树，绝不返回半就绪会话。
// 进程在握手完成前就退出（常见于端口抢占）时，重新分配端口、会话 ID 与证书材料并有界重试。
func StartManagedSession(ctx context.Context, req SessionRequest) (_ *ManagedSession, err error) {
	if strings.TrimSpace(req.PluginID) == "" {
		return nil, fmt.Errorf("%w: plugin id is required", ErrSessionHandshake)
	}
	if strings.TrimSpace(req.Command) == "" {
		return nil, fmt.Errorf("%w: runtime command is required", ErrSessionHandshake)
	}
	const maxAttempts = 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		s, startErr := startManagedSessionOnce(ctx, req)
		if startErr == nil {
			return s, nil
		}
		// 只在"进程握手前即退出"（端口抢占/启动即崩）时重试，避免污染正常崩溃熔断计数。
		if !errors.Is(startErr, ErrSessionExitedEarly) || attempt == maxAttempts {
			return nil, startErr
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("%w: exhausted start attempts", ErrSessionHandshake)
}

// ErrSessionExitedEarly 表示插件进程在完成启动握手前退出（可能为端口抢占或启动即崩）。
var ErrSessionExitedEarly = errors.New("plugintransport: plugin exited before handshake completed")

func startManagedSessionOnce(ctx context.Context, req SessionRequest) (_ *ManagedSession, err error) {
	sessionID, err := NewSessionID()
	if err != nil {
		return nil, err
	}
	root, err := NewAuthority(1, DefaultRootTTL)
	if err != nil {
		return nil, err
	}
	serverID := PluginServerIdentity(req.PluginID, sessionID)
	clientID := HostClientIdentity(req.PluginID, sessionID)
	serverLeaf, err := root.IssueLeaf(serverID, DefaultLeafTTL)
	if err != nil {
		return nil, err
	}
	clientLeaf, err := root.IssueLeaf(clientID, DefaultLeafTTL)
	if err != nil {
		return nil, err
	}
	token, err := NewSessionID()
	if err != nil {
		return nil, err
	}

	s := &ManagedSession{
		Request:    req,
		sessionID:  sessionID,
		generation: NextSessionGeneration(),
		token:      token,
		root:       root,
		clientLeaf: clientLeaf,
		serverLeaf: serverLeaf,
		serverID:   serverID,
		clientID:   clientID,
		activeCertGeneration: 1,
		startedAt:  time.Now(),
	}

	if req.NeedsCallback {
		if req.CallbackServer == nil || req.CallbackServer.Address() == "" {
			return nil, fmt.Errorf("%w: callback server is required and must be started for callback sessions", ErrSessionHandshake)
		}
		cbRoot, err := NewCallbackClientRoot(req.PluginID, sessionID, 1)
		if err != nil {
			return nil, err
		}
		s.callbackRoot = cbRoot
		if err := req.CallbackServer.RegisterSession(CallbackSession{
			PluginID:   req.PluginID,
			SessionID:  sessionID,
			RootPEM:    cbRoot.RootPEM(),
			Generation: cbRoot.Generation(),
		}); err != nil {
			return nil, err
		}
	}

	defer func() {
		if err != nil {
			s.ForceClose()
		}
	}()

	if err := s.startProcess(ctx); err != nil {
		return nil, err
	}
	if err := s.dial(ctx); err != nil {
		return nil, err
	}
	if err := s.handshake(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

var sessionGenCounter uint64
var sessionGenMu sync.Mutex

// NextSessionGeneration 返回单调递增的托管会话代次。
func NextSessionGeneration() uint64 {
	sessionGenMu.Lock()
	defer sessionGenMu.Unlock()
	sessionGenCounter++
	return sessionGenCounter
}

func (s *ManagedSession) startProcess(ctx context.Context) error {
	listener, err := listenLoopback()
	if err != nil {
		return fmt.Errorf("%w: allocate port: %v", ErrSessionHandshake, err)
	}
	s.address = listener.Addr().String()
	// 只用于分配端口，立即释放；插件进程随后绑定同一端口。
	if err := listener.Close(); err != nil {
		return fmt.Errorf("%w: release port: %v", ErrSessionHandshake, err)
	}
	port := s.address[strings.LastIndex(s.address, ":")+1:]

	newJob := s.Request.NewJob
	if newJob == nil {
		newJob = func() (ProcessJob, error) { return proc.NewKillOnCloseJob() }
	}
	job, err := newJob()
	if err != nil {
		return fmt.Errorf("%w: create process job: %v", ErrSessionHandshake, err)
	}

	args := make([]string, 0, len(s.Request.Args))
	for _, a := range s.Request.Args {
		a = strings.ReplaceAll(a, PortPlaceholder, port)
		args = append(args, a)
	}
	// 环境变量同样支持 ${PORT}，便于子进程从环境读取监听端口。
	env := make([]string, 0, len(s.Request.Env))
	for _, e := range s.Request.Env {
		env = append(env, strings.ReplaceAll(e, PortPlaceholder, port))
	}

	initEnv := &commonv1.BootstrapEnvelope{
		Version:   BootstrapVersion,
		Action:    commonv1.BootstrapAction_BOOTSTRAP_ACTION_INIT,
		SessionId: s.sessionID,
		PluginId:  s.Request.PluginID,
		Init: &commonv1.BootstrapInit{
			TransportVersion: 1,
			ServerCredential: s.serverLeaf.Material(s.root.RootPEM()),
			SessionToken:     s.token,
		},
	}
	if s.callbackRoot != nil && s.Request.CallbackServer != nil {
		initEnv.Init.CallbackClientCredential = s.callbackRoot.Leaf().Material(s.callbackRoot.RootPEM())
		initEnv.Init.CallbackEndpoint = s.Request.CallbackServer.CallbackEndpointFor()
	}

	process, err := StartWithBootstrap(ProcessStartOptions{
		Command:        s.Request.Command,
		Args:           args,
		Dir:            s.Request.Dir,
		Env:            env,
		Job:            job,
		Ctx:            ctx,
		Bootstrap:      initEnv,
		WriteTimeout:   s.Request.WriteTimeout,
		Stdout:         s.Request.Stdout,
		Stderr:         s.Request.Stderr,
		PrepareCommand: s.Request.PrepareCommand,
	})
	if err != nil {
		return fmt.Errorf("%w: start plugin process: %v", ErrSessionHandshake, err)
	}
	s.mu.Lock()
	s.process = process
	s.mu.Unlock()
	return nil
}

// dial 建立控制连接与数据连接：控制 RPC 与大文件流分离，避免流占满控制流额度。
func (s *ManagedSession) dial(ctx context.Context) error {
	controlConn, err := DialPlugin(HostDialOptions{
		Address:        s.address,
		ClientLeaf:     s.clientLeaf,
		ServerRootsPEM: s.root.RootPEM(),
		ServerIdentity: s.serverID,
		SessionToken:   s.token,
	})
	if err != nil {
		return fmt.Errorf("%w: dial control connection: %v", ErrSessionHandshake, err)
	}
	dataConn, err := DialPlugin(HostDialOptions{
		Address:        s.address,
		ClientLeaf:     s.clientLeaf,
		ServerRootsPEM: s.root.RootPEM(),
		ServerIdentity: s.serverID,
		SessionToken:   s.token,
	})
	if err != nil {
		_ = controlConn.Close()
		return fmt.Errorf("%w: dial data connection: %v", ErrSessionHandshake, err)
	}
	s.mu.Lock()
	s.conn = dataConn
	s.controlConn = controlConn
	s.control = commonv1.NewPluginControlClient(controlConn)
	s.mu.Unlock()
	return nil
}

// handshake 依次核验身份、健康状态与能力，全部通过才算就绪。
func (s *ManagedSession) handshake(ctx context.Context) error {
	timeout := s.Request.ReadyTimeout
	if timeout <= 0 {
		timeout = DefaultReadyTimeout
	}
	readyCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	desc, err := s.controlDescribe(readyCtx)
	if err != nil {
		return err
	}
	if err := s.verifyDescribe(desc); err != nil {
		return err
	}
	if err := s.waitHealthy(readyCtx); err != nil {
		return err
	}
	if s.Request.ValidateCapabilities != nil {
		if err := s.Request.ValidateCapabilities(readyCtx, s); err != nil {
			return fmt.Errorf("%w: %v", ErrSessionHandshake, err)
		}
	}
	s.mu.Lock()
	s.describe = desc
	s.mu.Unlock()
	return nil
}

// controlWait 在等待重试时同时监听进程退出与上下文取消。
// 进程在握手前退出时立即失败，避免空等整个 ready_timeout。
func (s *ManagedSession) controlWait(ctx context.Context) error {
	procDone := s.processDone()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-procDone:
		return ErrSessionExitedEarly
	case <-time.After(100 * time.Millisecond):
		return nil
	}
}

// processDone 返回当前进程退出信号（无进程时返回已关闭通道）。
func (s *ManagedSession) processDone() <-chan struct{} {
	s.mu.RLock()
	process := s.process
	s.mu.RUnlock()
	if process == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return process.Done()
}

func (s *ManagedSession) controlDescribe(ctx context.Context) (*commonv1.DescribeResponse, error) {
	var lastErr error
	for {
		desc, err := s.control.Describe(ctx, &commonv1.DescribeRequest{})
		if err == nil {
			return desc, nil
		}
		lastErr = err
		if waitErr := s.controlWait(ctx); waitErr != nil {
			if errors.Is(waitErr, ErrSessionExitedEarly) {
				return nil, fmt.Errorf("%w: describe: %v", ErrSessionExitedEarly, lastErr)
			}
			return nil, fmt.Errorf("%w: describe: %v", ErrSessionHandshake, lastErr)
		}
	}
}

func (s *ManagedSession) verifyDescribe(desc *commonv1.DescribeResponse) error {
	if desc.GetPluginId() != s.Request.PluginID {
		return fmt.Errorf("%w: plugin_id %q, want %q", ErrSessionHandshake, desc.GetPluginId(), s.Request.PluginID)
	}
	if desc.GetSessionId() != s.sessionID {
		return fmt.Errorf("%w: session_id mismatch", ErrSessionHandshake)
	}
	if want := strings.TrimSpace(s.Request.PluginType); want != "" && desc.GetPluginType() != want {
		return fmt.Errorf("%w: plugin_type %q, want %q", ErrSessionHandshake, desc.GetPluginType(), want)
	}
	if want := strings.TrimSpace(s.Request.PackageVersion); want != "" && desc.GetPackageVersion() != want {
		return fmt.Errorf("%w: package_version %q, want %q", ErrSessionHandshake, desc.GetPackageVersion(), want)
	}
	if want := strings.TrimSpace(s.Request.ProtocolVersion); want != "" && desc.GetProtocolVersion() != want {
		return fmt.Errorf("%w: protocol_version %q, want %q", ErrSessionHandshake, desc.GetProtocolVersion(), want)
	}
	if want := strings.TrimSpace(s.Request.StorageProtocolVersion); want != "" && desc.GetStorageProtocolVersion() != want {
		return fmt.Errorf("%w: storage_protocol_version %q, want %q", ErrSessionHandshake, desc.GetStorageProtocolVersion(), want)
	}
	if desc.GetTransportProtocol() != TransportGRPC ||
		desc.GetTransportVersion() != TransportV1 ||
		desc.GetTransportSecurity() != SecurityMTLS {
		return fmt.Errorf("%w: transport %s/%s/%s",
			ErrSessionHandshake, desc.GetTransportProtocol(), desc.GetTransportVersion(), desc.GetTransportSecurity())
	}
	// 按类型适配器核对必需服务，缺失即视为协议不兼容。
	declared := make(map[string]struct{}, len(desc.GetServices()))
	for _, svc := range desc.GetServices() {
		declared[strings.TrimSpace(svc)] = struct{}{}
	}
	for _, want := range s.Request.RequiredServices {
		want = strings.TrimSpace(want)
		if want == "" {
			continue
		}
		if _, ok := declared[want]; !ok {
			return fmt.Errorf("%w: required service %q is not declared", ErrSessionHandshake, want)
		}
	}
	return nil
}

func (s *ManagedSession) waitHealthy(ctx context.Context) error {
	health := newHealthProbe(s.controlConn)
	var lastErr error
	for {
		if err := health.check(ctx); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if waitErr := s.controlWait(ctx); waitErr != nil {
			if errors.Is(waitErr, ErrSessionExitedEarly) {
				return fmt.Errorf("%w: health check: %v", ErrSessionExitedEarly, lastErr)
			}
			return fmt.Errorf("%w: health check: %v", ErrSessionHandshake, lastErr)
		}
	}
}

// Health 执行一次健康探活（周期探活与手动 Ping 共用）；固定走控制连接，避免被大文件流挤占。
func (s *ManagedSession) Health(ctx context.Context) error {
	s.mu.RLock()
	closed, controlConn := s.closed, s.controlConn
	s.mu.RUnlock()
	if closed {
		return ErrSessionStopped
	}
	if controlConn == nil {
		return ErrSessionNoReady
	}
	timeout := DefaultHealthTimeout
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
		defer cancel()
	}
	return newHealthProbe(controlConn).check(ctx)
}

// TransportStatus 返回插件侧轮换与信任集诊断摘要。
func (s *ManagedSession) TransportStatus(ctx context.Context) (*commonv1.TransportStatus, error) {
	s.mu.RLock()
	control := s.control
	s.mu.RUnlock()
	if control == nil {
		return nil, ErrSessionNoReady
	}
	return control.GetTransportStatus(ctx, &commonv1.GetTransportStatusRequest{})
}

// Shutdown 经控制通道请求插件关闭。控制通道不可用时由调用方回收进程树。
func (s *ManagedSession) Shutdown(ctx context.Context, force bool) error {
	s.mu.RLock()
	control := s.control
	s.mu.RUnlock()
	if control == nil {
		return ErrSessionNoReady
	}
	_, err := control.Shutdown(ctx, &commonv1.ShutdownRequest{Force: force})
	return err
}

// Close 执行有界优雅停机并回收进程树，幂等且并发安全。
func (s *ManagedSession) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	// 取本地副本：关闭在锁外执行，避免与 ForceClose 重复关闭同一资源。
	control, process := s.control, s.process
	s.mu.Unlock()

	grace := s.Request.ShutdownGrace
	if grace <= 0 {
		grace = DefaultShutdownGrace
	}
	if control != nil {
		ctx, cancel := context.WithTimeout(context.Background(), grace)
		_, _ = control.Shutdown(ctx, &commonv1.ShutdownRequest{})
		cancel()
	}
	if process != nil {
		_ = process.WaitTimeout(grace)
	}
	return s.ForceClose()
}

// ForceClose 立即取消在途调用、终止进程树并释放连接，幂等且并发安全。
// 资源在锁内原子摘除（swap-to-nil），关闭动作在锁外执行，确保每个资源最多被关闭一次。
func (s *ManagedSession) ForceClose() error {
	s.mu.Lock()
	s.closed = true
	conn, controlConn, process, root := s.conn, s.controlConn, s.process, s.root
	s.conn, s.controlConn, s.control, s.process, s.root = nil, nil, nil, nil, nil
	callbackRoot := s.callbackRoot
	s.callbackRoot = nil
	plan := s.pendingRotation
	s.pendingRotation = nil
	s.mu.Unlock()
	s.connObserversMu.Lock()
	s.connObservers = nil
	s.connObserversMu.Unlock()

	if plan != nil {
		s.closePlanOldConnections(plan)
		if cb := s.Request.CallbackServer; cb != nil {
			cb.ClearVerifyTarget(s.sessionID)
			cb.AbortSessionRotation(s.sessionID, plan.generation)
		}
	}

	// 撤销回调会话登记：连接关闭后该会话不得再调用共享监听器。
	if callbackRoot != nil && s.Request.CallbackServer != nil {
		s.Request.CallbackServer.UnregisterSession(s.sessionID)
	}

	var errs []error
	if conn != nil {
		errs = append(errs, conn.Close())
	}
	if controlConn != nil {
		errs = append(errs, controlConn.Close())
	}
	if process != nil {
		errs = append(errs, process.Terminate())
	}
	if root != nil {
		// 会话临时根仅存在于内存，关闭即销毁。
		root = nil
	}
	return errors.Join(errs...)
}

// RootPEM 返回会话根证书 PEM（供诊断，不含私钥）。
func (s *ManagedSession) RootPEM() []byte {
	s.mu.RLock()
	root := s.root
	s.mu.RUnlock()
	if root == nil {
		return nil
	}
	return root.RootPEM()
}

// healthProbe 封装 grpc health 客户端。
type healthProbe struct {
	client healthpb.HealthClient
}

func newHealthProbe(conn *grpc.ClientConn) *healthProbe {
	return &healthProbe{client: healthpb.NewHealthClient(conn)}
}

func (h *healthProbe) check(ctx context.Context) error {
	resp, err := h.client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("plugin health status %s", resp.GetStatus())
	}
	return nil
}
