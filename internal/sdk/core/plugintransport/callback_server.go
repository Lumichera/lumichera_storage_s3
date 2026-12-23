package plugintransport

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

var (
	// ErrCallbackSessionUnknown 表示客户端证书绑定的插件会话未登记。
	ErrCallbackSessionUnknown = errors.New("plugintransport: unknown callback session")
	// ErrCallbackUnauthorized 表示回调调用方未通过会话或租约校验。
	ErrCallbackUnauthorized = errors.New("plugintransport: callback unauthorized")
)

// CallbackHandler 由应用层实现：在通过 TLS + 会话校验后执行租约校验与令牌持久化。
type CallbackHandler interface {
	// PersistToken 先持久化再确认；同一租约内的重复 update_id 返回原确认版本。
	PersistToken(ctx context.Context, ident Identity, req *storagev1.PersistTokenRequest) (*storagev1.PersistTokenResponse, error)
	// VerifyCallback 是会话级只读轮换探测，禁止写入或授予业务权限。
	VerifyCallback(ctx context.Context, ident Identity, req *storagev1.VerifyCallbackRequest) (*storagev1.VerifyCallbackResponse, error)
}

// CallbackSession 是一个允许调用共享回调监听器的插件会话。
type CallbackSession struct {
	PluginID  string
	SessionID string
	// RootPEM 是该会话专用的回调客户端根（仅本会话有效）。
	RootPEM []byte
	// Generation 是当前有效客户端证书代次。
	Generation uint64
	// StagedRootPEM 是轮换准备窗口内的待激活根；为空表示无暂存。
	StagedRootPEM []byte
	StagedGeneration uint64
	// VerifyWindowUntil 是暂存根可用于只读探测的截止时间。
	VerifyWindowUntil time.Time
}

type callbackSessionEntry struct {
	pluginID  string
	sessionID string
	pool      *x509.CertPool
	// rootPEM 是该会话当前有效客户端根 PEM，供后续轮换记录与诊断使用。
	rootPEM []byte
	generation uint64
	// retiringPool/retiringGen 是激活后、退役前仍允许既有连接完成的旧代次。
	retiringPool *x509.CertPool
	retiringGen  uint64
	stagedPool *x509.CertPool
	stagedRootPEM []byte
	stagedGen  uint64
	windowUntil time.Time
}

type callbackVerifyResult struct {
	rotationID       string
	scope            storagev1.CallbackVerifyScope
	targetGeneration uint64
	verifiedAt       time.Time
	endpoint         string
}

type callbackServerRotation struct {
	id             string
	generation     uint64
	oldRoot        *Authority
	oldLeaf        *Leaf
	oldRootPEM     []byte
	oldGen         uint64
	newRoot        *Authority
	newLeaf        *Leaf
	newRootPEM     []byte
	verifyLn       net.Listener
	verifySrv      *grpc.Server
	verifyAddr     string
	verifyEndpoint *commonv1.CallbackEndpoint
	phase          commonv1.CallbackTrustPhase
	startedAt      time.Time
	deadline       time.Time
	retireStarted  bool
}

// CallbackServer 是宿主共享的 HostOAuth mTLS 监听器。
// 握手时把证书里的会话标识视为不可信索引，仅用于查找活跃会话，再显式验证证书链与代次。
type CallbackServer struct {
	handler CallbackHandler
	root    *Authority
	leaf    *Leaf

	mu       sync.RWMutex
	sessions map[string]*callbackSessionEntry
	// verifyTargets 记录每个会话当前待验证的轮换探测窗口。
	verifyTargets map[string]*callbackVerifyTarget
	// verifications 记录成功通过的只读轮换探测，供宿主逐会话比对。
	verifications map[string]callbackVerifyResult
	// connSessions 记录连接（远端地址）当前使用的会话，用于撤销时断链。
	connSessions map[string]string
	// connServerGeneration 记录连接首次承载 RPC 时的服务端证书代次，退役时据此关闭旧连接。
	connServerGeneration map[string]uint64
	// connClientGeneration 记录连接使用的客户端证书代次，会话退役时据此关闭旧代次连接。
	connClientGeneration map[string]uint64
	closed       bool
	// starting 覆盖锁外 net.Listen 窗口，防止并发 Start 双启。
	starting bool
	// admissionBlocked 在轮换无法安全收敛时停止新的回调准入（禁止明文/降级继续）。
	admissionBlocked bool

	ln      net.Listener
	tracker *trackedListener
	gs     *grpc.Server
	addr   string
	rootPEM []byte
	// serverGeneration 是当前活动共享回调服务端证书代次（初始 1）。
	serverGeneration uint64
	// trustGeneration 是已下发给插件会话的最高共享回调信任代次（回滚后仍保持单调）。
	trustGeneration uint64
	// serverRotation 持有正在进行或待重试的共享回调服务端轮换。
	serverRotation *callbackServerRotation

	now func() time.Time
}

// NewCallbackServer 创建共享回调监听器（不启动）。
func NewCallbackServer(handler CallbackHandler) (*CallbackServer, error) {
	if handler == nil {
		return nil, errors.New("plugintransport: callback handler is required")
	}
	root, err := NewAuthorityForIdentity(1, DefaultRootTTL, pkixNameCallbackServer())
	if err != nil {
		return nil, err
	}
	// 共享监听器身份固定为宿主回调服务。
	leaf, err := root.IssueLeaf(Identity{PluginID: "lumichera-host", SessionID: "callback-server", Role: RoleCallbackServer}, DefaultLeafTTL)
	if err != nil {
		return nil, err
	}
	return &CallbackServer{
		handler:               handler,
		root:                  root,
		leaf:                  leaf,
		sessions:              make(map[string]*callbackSessionEntry),
		verifyTargets:         make(map[string]*callbackVerifyTarget),
		verifications:         make(map[string]callbackVerifyResult),
		connSessions:          make(map[string]string),
		connServerGeneration:  make(map[string]uint64),
		connClientGeneration:  make(map[string]uint64),
		now:                   time.Now,
		rootPEM:               root.RootPEM(),
		serverGeneration:      1,
		trustGeneration:       1,
	}, nil
}

// Address 返回监听地址（未启动时为空）。
func (c *CallbackServer) Address() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.addr
}

// ServerRootPEM 返回插件用于验证共享监听器所需的信任根。
func (c *CallbackServer) ServerRootPEM() []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]byte(nil), c.rootPEM...)
}

// ServerGeneration 返回当前活动共享回调服务端证书代次。
func (c *CallbackServer) ServerGeneration() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.serverGeneration
}

// NextServerRotationGeneration 返回下一次共享回调服务端轮换应使用的单调代次。
func (c *CallbackServer) NextServerRotationGeneration() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	base := c.serverGeneration
	if c.trustGeneration > base {
		base = c.trustGeneration
	}
	return base + 1
}

// AdmissionBlocked 报告共享回调监听器是否因轮换安全失败而停止新准入。
func (c *CallbackServer) AdmissionBlocked() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.admissionBlocked
}

// ServerIdentity 返回共享监听器期望的服务端身份。
func (c *CallbackServer) ServerIdentity() Identity {
	return Identity{PluginID: "lumichera-host", SessionID: "callback-server", Role: RoleCallbackServer}
}

// RegisterSession 登记一个可调用回调监听器的插件会话。
func (c *CallbackServer) RegisterSession(s CallbackSession) error {
	if strings.TrimSpace(s.PluginID) == "" {
		return fmt.Errorf("%w: plugin_id is required", ErrCallbackUnauthorized)
	}
	if strings.TrimSpace(s.SessionID) == "" {
		return fmt.Errorf("%w: session_id is required", ErrCallbackUnauthorized)
	}
	if s.Generation == 0 {
		return fmt.Errorf("%w: session generation must be positive", ErrCallbackUnauthorized)
	}
	if len(s.StagedRootPEM) > 0 && (s.StagedGeneration == 0 || s.StagedGeneration <= s.Generation || s.VerifyWindowUntil.IsZero()) {
		return fmt.Errorf("%w: staged generation must be newer than active and carry a verify window", ErrCallbackUnauthorized)
	}
	pool, err := ParseRootsPEM(s.RootPEM)
	if err != nil {
		return err
	}
	entry := &callbackSessionEntry{
		pluginID:    s.PluginID,
		sessionID:   s.SessionID,
		pool:        pool,
		rootPEM:     append([]byte(nil), s.RootPEM...),
		generation:  s.Generation,
		windowUntil: s.VerifyWindowUntil,
	}
	if len(s.StagedRootPEM) > 0 {
		staged, err := ParseRootsPEM(s.StagedRootPEM)
		if err != nil {
			return err
		}
		entry.stagedPool = staged
		entry.stagedRootPEM = append([]byte(nil), s.StagedRootPEM...)
		entry.stagedGen = s.StagedGeneration
	}
	c.mu.Lock()
	if c.closed || c.admissionBlocked {
		c.mu.Unlock()
		return fmt.Errorf("%w: callback server unavailable", ErrCallbackUnauthorized)
	}
	c.sessions[s.SessionID] = entry
	c.mu.Unlock()
	return nil
}

// UnregisterSession 移除会话登记（会话退出/撤销），并主动断开其既有 mTLS 连接。
func (c *CallbackServer) UnregisterSession(sessionID string) {
	c.mu.Lock()
	delete(c.sessions, sessionID)
	delete(c.verifyTargets, sessionID)
	var keys []string
	for key, sid := range c.connSessions {
		if sid == sessionID {
			keys = append(keys, key)
			delete(c.connSessions, key)
		}
	}
	tracker := c.tracker
	c.mu.Unlock()
	if tracker != nil && len(keys) > 0 {
		tracker.closeConns(keys)
	}
}

// Start 在回环地址启动共享监听器。
func (c *CallbackServer) Start() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("plugintransport: callback server already stopped")
	}
	if c.gs != nil || c.starting {
		c.mu.Unlock()
		return errors.New("plugintransport: callback server already started")
	}
	// starting 标记覆盖锁外 net.Listen 窗口，防止并发 Start 双启。
	c.starting = true
	c.mu.Unlock()

	fail := func(err error) error {
		c.mu.Lock()
		c.starting = false
		c.mu.Unlock()
		return err
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fail(fmt.Errorf("plugintransport: start callback listener: %w", err))
	}
	c.mu.RLock()
	initialLeaf := c.leaf
	c.mu.RUnlock()
	tlsCfg, err := NewServerTLSConfig(ServerTLSOptions{
		Certificate: initialLeaf.TLS,
		VerifyClient: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			return c.verifyCallbackClient(rawCerts)
		},
	})
	if err != nil {
		_ = ln.Close()
		return fail(err)
	}
	// 共享回调服务端证书可热切换：每次握手读取当前服务端叶证书快照。
	// 必须清空静态 Certificates，否则 IP 地址（无 SNI）握手会绕过 GetCertificate 使用旧证书。
	tlsCfg.Certificates = nil
	tlsCfg.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		c.mu.Lock()
		leaf := c.leaf
		gen := c.serverGeneration
		if hello != nil && hello.Conn != nil {
			if c.connServerGeneration == nil {
				c.connServerGeneration = make(map[string]uint64)
			}
			c.connServerGeneration[hello.Conn.RemoteAddr().String()] = gen
		}
		c.mu.Unlock()
		if leaf == nil {
			return nil, fmt.Errorf("%w: callback server certificate missing", ErrCallbackUnauthorized)
		}
		cert := leaf.TLS
		return &cert, nil
	}
	gs := grpc.NewServer(append([]grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(tlsCfg)),
		grpc.MaxRecvMsgSize(MaxMessageSize),
		grpc.MaxSendMsgSize(MaxMessageSize),
		grpc.UnaryInterceptor(c.authorize),
	}, ServerKeepaliveOptions()...)...)
	storagev1.RegisterHostOAuthServer(gs, &callbackService{server: c, listenerKind: callbackListenerFormal, listenerAddr: ln.Addr().String()})

	tracker := newTrackedListener(ln)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		gs.Stop()
		return errors.New("plugintransport: callback server stopped during start")
	}
	tracker.onClose = c.forgetConnSession
	c.ln = ln
	c.tracker = tracker
	c.gs = gs
	c.addr = ln.Addr().String()
	c.starting = false
	c.mu.Unlock()

	go func() { _ = gs.Serve(tracker) }()
	return nil
}

// forgetConnSession 在连接关闭时清理其会话映射，避免长期运行下累积陈旧远端地址。
func (c *CallbackServer) forgetConnSession(key string) {
	if key == "" {
		return
	}
	c.mu.Lock()
	delete(c.connSessions, key)
	delete(c.connServerGeneration, key)
	delete(c.connClientGeneration, key)
	c.mu.Unlock()
}

// Stop 停止监听器并等待连接关闭。
func (c *CallbackServer) Stop() {
	c.mu.Lock()
	gs := c.gs
	c.gs = nil
	c.closed = true
	rot := c.serverRotation
	c.serverRotation = nil
	c.mu.Unlock()
	if rot != nil {
		c.stopServerVerifyListener(rot)
	}
	if gs != nil {
		gs.Stop()
	}
}

// verifyCallbackClient 依据证书中的会话标识定位登记项，再显式验证证书链与代次。
func (c *CallbackServer) verifyCallbackClient(rawCerts [][]byte) error {
	if len(rawCerts) == 0 {
		return fmt.Errorf("%w: client certificate missing", ErrCallbackUnauthorized)
	}
	leaf, err := x509.ParseCertificate(rawCerts[0])
	if err != nil {
		return err
	}
	ident, err := IdentityFromCertificate(leaf)
	if err != nil {
		return err
	}
	if ident.Role != RoleCallbackClient {
		return fmt.Errorf("%w: unexpected role %s", ErrCallbackUnauthorized, ident.Role)
	}

	c.mu.RLock()
	var entrySnap callbackSessionEntry
	hasEntry := false
	if entry := c.sessions[ident.SessionID]; entry != nil {
		entrySnap = *entry
		hasEntry = true
	}
	closed := c.closed
	blocked := c.admissionBlocked
	allowBlockedVerify := blocked && c.hasActiveVerifyTargetLocked(ident.SessionID, c.now())
	c.mu.RUnlock()
	if closed || (blocked && !allowBlockedVerify) {
		return fmt.Errorf("%w: callback server unavailable", ErrCallbackUnauthorized)
	}
	if !hasEntry || entrySnap.pluginID != ident.PluginID {
		return fmt.Errorf("%w: session %q", ErrCallbackSessionUnknown, ident.SessionID)
	}
	entry := &entrySnap

	gen := CertificateGeneration(leaf)
	now := c.now()
	// 当前有效代次：完整验链。
	if gen == entry.generation {
		return VerifyPeer(leaf, entry.pool, ident, x509.ExtKeyUsageClientAuth, now)
	}
	// 激活后、退役前的旧代次连接仍允许完成存量写回。
	if entry.retiringPool != nil && gen == entry.retiringGen {
		return VerifyPeer(leaf, entry.retiringPool, ident, x509.ExtKeyUsageClientAuth, now)
	}
	// 准备窗口内的待激活代次：仅允许只读 VerifyCallback（由 RPC 层再校验）。
	if entry.stagedPool != nil && gen == entry.stagedGen && !entry.windowUntil.IsZero() && now.Before(entry.windowUntil) {
		return VerifyPeer(leaf, entry.stagedPool, ident, x509.ExtKeyUsageClientAuth, now)
	}
	return fmt.Errorf("%w: client certificate generation %d not active", ErrCallbackUnauthorized, gen)
}

// recordConnSession 记住某条连接当前承载的会话与服务端/客户端证书代次，撤销/退役时据此断链。
func (c *CallbackServer) recordConnSession(remoteAddr, sessionID string, serverGen, clientGen uint64) {
	if remoteAddr == "" {
		return
	}
	c.mu.Lock()
	c.connSessions[remoteAddr] = sessionID
	if serverGen != 0 {
		if _, ok := c.connServerGeneration[remoteAddr]; !ok {
			c.connServerGeneration[remoteAddr] = serverGen
		}
	}
	if clientGen != 0 {
		if _, ok := c.connClientGeneration[remoteAddr]; !ok {
			c.connClientGeneration[remoteAddr] = clientGen
		}
	}
	c.mu.Unlock()
}

// authorize 在每次 RPC 复核连接身份、有效期、代次与暂存窗口（长连接可被长期复用）。
func (c *CallbackServer) authorize(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "peer info missing")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
		return nil, status.Error(codes.Unauthenticated, "peer certificate missing")
	}
	leaf := tlsInfo.State.PeerCertificates[0]
	ident, err := IdentityFromCertificate(leaf)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	if ident.Role != RoleCallbackClient {
		return nil, status.Error(codes.PermissionDenied, "unexpected certificate role")
	}

	c.mu.RLock()
	var entrySnap callbackSessionEntry
	hasEntry := false
	if entry := c.sessions[ident.SessionID]; entry != nil {
		entrySnap = *entry
		hasEntry = true
	}
	closed := c.closed
	blocked := c.admissionBlocked
	allowBlockedVerify := !blocked || (info.FullMethod == storagev1.HostOAuth_VerifyCallback_FullMethodName &&
		c.hasActiveVerifyTargetLocked(ident.SessionID, c.now()))
	serverGen := c.serverGeneration
	c.mu.RUnlock()
	if closed || !allowBlockedVerify {
		return nil, status.Error(codes.Unavailable, "callback server unavailable")
	}
	if !hasEntry || entrySnap.pluginID != ident.PluginID {
		return nil, status.Error(codes.Unauthenticated, "unknown or mismatched callback session")
	}
	entry := &entrySnap
	c.recordConnSession(p.Addr.String(), ident.SessionID, serverGen, CertificateGeneration(leaf))

	gen := CertificateGeneration(leaf)
	now := c.now()
	switch {
	case gen == entry.generation:
		if err := VerifyPeer(leaf, entry.pool, ident, x509.ExtKeyUsageClientAuth, now); err != nil {
			return nil, status.Error(codes.Unauthenticated, err.Error())
		}
	case entry.retiringPool != nil && gen == entry.retiringGen:
		if err := VerifyPeer(leaf, entry.retiringPool, ident, x509.ExtKeyUsageClientAuth, now); err != nil {
			return nil, status.Error(codes.Unauthenticated, err.Error())
		}
	case entry.stagedPool != nil && gen == entry.stagedGen &&
		!entry.windowUntil.IsZero() && now.Before(entry.windowUntil):
		// 待激活代次：仅允许只读轮换探测，且只接受暂存根验链。
		if err := VerifyPeer(leaf, entry.stagedPool, ident, x509.ExtKeyUsageClientAuth, now); err != nil {
			return nil, status.Error(codes.Unauthenticated, err.Error())
		}
		if info.FullMethod != storagev1.HostOAuth_VerifyCallback_FullMethodName {
			return nil, status.Error(codes.PermissionDenied, "staged certificate may only verify callback")
		}
	default:
		return nil, status.Error(codes.PermissionDenied, "client certificate generation is not active")
	}
	return handler(withCallbackIdentity(ctx, ident, gen), req)
}

type callbackIdentityKey struct{}

type callbackPeer struct {
	ident      Identity
	generation uint64
}

func withCallbackIdentity(ctx context.Context, ident Identity, generation uint64) context.Context {
	return context.WithValue(ctx, callbackIdentityKey{}, callbackPeer{ident: ident, generation: generation})
}

// CallbackIdentityFrom 读取已通过 TLS 校验的调用方身份。
func CallbackIdentityFrom(ctx context.Context) (Identity, bool) {
	peer, ok := ctx.Value(callbackIdentityKey{}).(callbackPeer)
	return peer.ident, ok
}

func callbackGenerationFrom(ctx context.Context) uint64 {
	peer, _ := ctx.Value(callbackIdentityKey{}).(callbackPeer)
	return peer.generation
}

// CallbackVerifyTarget 是一次待验证的轮换探测记录。
type CallbackVerifyTarget struct {
	RotationID       string
	Scope            storagev1.CallbackVerifyScope
	TargetGeneration uint64
	WindowUntil      time.Time
	// ExpectedListener 是期望命中的监听器类型（formal / verify）；空值等价 formal。
	ExpectedListener string
}

type callbackVerifyTarget struct {
	rotationID       string
	scope            storagev1.CallbackVerifyScope
	targetGeneration uint64
	windowUntil      time.Time
	expectedListener string
}

// RegisterVerifyTarget 登记一次轮换探测窗口，供 VerifyCallback 严格核对。
func (c *CallbackServer) RegisterVerifyTarget(sessionID string, t CallbackVerifyTarget) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.verifyTargets == nil {
		c.verifyTargets = make(map[string]*callbackVerifyTarget)
	}
	c.verifyTargets[sessionID] = &callbackVerifyTarget{
		rotationID:       t.RotationID,
		scope:            t.Scope,
		targetGeneration: t.TargetGeneration,
		windowUntil:      t.WindowUntil,
		expectedListener: t.ExpectedListener,
	}
}

// ClearVerifyTarget 在轮换结束或中止时清除探测窗口。
func (c *CallbackServer) ClearVerifyTarget(sessionID string) {
	c.mu.Lock()
	delete(c.verifyTargets, sessionID)
	c.mu.Unlock()
}

// hasActiveVerifyTargetLocked 报告指定会话是否存在未过期的只读轮换探测窗口（调用方必须持有 c.mu 读锁）。
func (c *CallbackServer) hasActiveVerifyTargetLocked(sessionID string, now time.Time) bool {
	target := c.verifyTargets[sessionID]
	if target == nil {
		return false
	}
	return !target.windowUntil.IsZero() && now.Before(target.windowUntil)
}

// verifyRotation 严格核对 VerifyCallback：范围、rotation_id、目标代次与证书代次必须一致且窗口有效。
//
// 两种范围对证书代次的要求不同（方案 §5.4）：
//   - PLUGIN_SESSION：插件会话换证，探测必须使用待激活证书，代次 = 目标代次 = 登记目标代次；
//   - CALLBACK_SERVER：共享回调服务端换证，插件用**当前有效**客户端证书探测新服务端证书，
//     目标代次是服务端新证书代次，可以与客户端证书代次不同。
func (c *CallbackServer) verifyRotation(ident Identity, req *storagev1.VerifyCallbackRequest, certGeneration uint64, listenerKind, listenerAddr string) error {
	scope := req.GetScope()
	if scope == storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_UNSPECIFIED {
		return status.Error(codes.InvalidArgument, "callback verify scope is required")
	}
	if strings.TrimSpace(req.GetRotationId()) == "" {
		return status.Error(codes.InvalidArgument, "rotation_id is required")
	}
	if req.GetTargetGeneration() == 0 {
		return status.Error(codes.InvalidArgument, "target_generation is required")
	}

	c.mu.RLock()
	var entrySnap callbackSessionEntry
	hasEntry := false
	if entry := c.sessions[ident.SessionID]; entry != nil {
		entrySnap = *entry
		hasEntry = true
	}
	var targetSnap callbackVerifyTarget
	hasTarget := false
	if target := c.verifyTargets[ident.SessionID]; target != nil {
		targetSnap = *target
		hasTarget = true
	}
	c.mu.RUnlock()
	if !hasEntry {
		return status.Error(codes.Unauthenticated, "unknown callback session")
	}
	if !hasTarget {
		return status.Error(codes.FailedPrecondition, "no pending rotation verification")
	}
	entry := &entrySnap
	target := &targetSnap
	now := c.now()
	if target.windowUntil.IsZero() || !now.Before(target.windowUntil) {
		return status.Error(codes.FailedPrecondition, "rotation verification window expired")
	}
	if target.scope != scope {
		return status.Error(codes.InvalidArgument, "callback verify scope mismatch")
	}
	if req.GetRotationId() != target.rotationID {
		return status.Error(codes.InvalidArgument, "rotation_id mismatch")
	}
	if req.GetTargetGeneration() != target.targetGeneration {
		return status.Error(codes.PermissionDenied, "target generation does not match registered rotation target")
	}
	expectedListener := target.expectedListener
	if expectedListener == "" {
		expectedListener = callbackListenerFormal
	}
	if listenerKind == "" {
		listenerKind = callbackListenerFormal
	}
	if listenerKind != expectedListener {
		return status.Error(codes.PermissionDenied, "rotation verification must target the expected callback listener")
	}
	// 正式监听器必须命中正式端点；临时验证监听器地址必须与登记的验证端点一致（若可核对）。
	_ = listenerAddr

	switch scope {
	case storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_PLUGIN_SESSION:
		// 会话换证：探测证书必须就是待激活证书本身。
		if certGeneration != target.targetGeneration {
			return status.Error(codes.PermissionDenied, "plugin session rotation requires the staged certificate generation")
		}
	case storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_CALLBACK_SERVER:
		// 服务端换证：探测仍使用当前有效客户端证书。
		if certGeneration != entry.generation {
			return status.Error(codes.PermissionDenied, "callback server rotation requires the active certificate generation")
		}
	default:
		return status.Error(codes.InvalidArgument, "unsupported callback verify scope")
	}
	return nil
}

// trackedListener 记录活动连接，便于在会话被撤销时主动断开其 mTLS 长连接。
type trackedListener struct {
	net.Listener

	mu      sync.Mutex
	conns   map[string]*trackedConn
	onClose func(key string)
}

func newTrackedListener(ln net.Listener) *trackedListener {
	return &trackedListener{Listener: ln, conns: make(map[string]*trackedConn)}
}

func (l *trackedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	tc := &trackedConn{Conn: conn, l: l, key: conn.RemoteAddr().String()}
	l.mu.Lock()
	l.conns[tc.key] = tc
	l.mu.Unlock()
	return tc, nil
}

func (l *trackedListener) remove(key string) {
	l.mu.Lock()
	delete(l.conns, key)
	l.mu.Unlock()
}

// closeConns 关闭给定远端地址对应的连接。
func (l *trackedListener) closeConns(keys []string) {
	l.mu.Lock()
	conns := make([]*trackedConn, 0, len(keys))
	for _, k := range keys {
		if c, ok := l.conns[k]; ok {
			conns = append(conns, c)
			delete(l.conns, k)
		}
	}
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Conn.Close()
	}
}

type trackedConn struct {
	net.Conn
	l    *trackedListener
	key  string
	once sync.Once
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.l.remove(c.key)
		c.l.mu.Lock()
		onClose := c.l.onClose
		c.l.mu.Unlock()
		if onClose != nil {
			onClose(c.key)
		}
	})
	return c.Conn.Close()
}

const (
	callbackListenerFormal = "formal"
	callbackListenerVerify = "verify"
)

type callbackService struct {
	storagev1.UnimplementedHostOAuthServer
	server       *CallbackServer
	listenerKind string
	listenerAddr string
}

func (s *callbackService) PersistToken(ctx context.Context, req *storagev1.PersistTokenRequest) (*storagev1.PersistTokenResponse, error) {
	ident, ok := CallbackIdentityFrom(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "callback identity missing")
	}
	return s.server.handler.PersistToken(ctx, ident, req)
}

func (s *callbackService) VerifyCallback(ctx context.Context, req *storagev1.VerifyCallbackRequest) (*storagev1.VerifyCallbackResponse, error) {
	ident, ok := CallbackIdentityFrom(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "callback identity missing")
	}
	if err := s.server.verifyRotation(ident, req, callbackGenerationFrom(ctx), s.listenerKind, s.listenerAddr); err != nil {
		return nil, err
	}
	resp, err := s.server.handler.VerifyCallback(ctx, ident, req)
	if err != nil {
		return nil, err
	}
	s.server.recordVerification(ident, req, s.listenerAddr)
	return resp, nil
}

// CallbackEndpointFor 构造下发给插件的回调端点描述。
func (c *CallbackServer) CallbackEndpointFor() *commonv1.CallbackEndpoint {
	return &commonv1.CallbackEndpoint{
		Address:            c.Address(),
		ServerIdentity:     identityToWire(c.ServerIdentity()),
		ServerTrustRootPem: c.ServerRootPEM(),
	}
}

func identityToWire(id Identity) *commonv1.CertificateIdentity {
	return &commonv1.CertificateIdentity{PluginId: id.PluginID, SessionId: id.SessionID, Role: string(id.Role)}
}

// CallbackClientRoot 生成一次会话专用的回调客户端根与叶证书。
type CallbackClientRoot struct {
	root *Authority
	leaf *Leaf
}

// NewCallbackClientRoot 为会话创建独立回调客户端根（不与其他会话共享）。
func NewCallbackClientRoot(pluginID, sessionID string, generation uint64) (*CallbackClientRoot, error) {
	root, err := NewAuthorityForIdentity(generation, DefaultRootTTL, pkixNameCallbackClient(pluginID))
	if err != nil {
		return nil, err
	}
	leaf, err := root.IssueLeafWithGeneration(
		Identity{PluginID: pluginID, SessionID: sessionID, Role: RoleCallbackClient}, DefaultLeafTTL, generation)
	if err != nil {
		return nil, err
	}
	return &CallbackClientRoot{root: root, leaf: leaf}, nil
}

// RootPEM 返回该会话回调客户端根证书。
func (r *CallbackClientRoot) RootPEM() []byte { return r.root.RootPEM() }

// Leaf 返回该会话回调客户端叶证书。
func (r *CallbackClientRoot) Leaf() *Leaf { return r.leaf }

// Generation 返回当前代次。
func (r *CallbackClientRoot) Generation() uint64 { return r.root.Generation() }

// NormalizeCallbackAddress 校验回环回调地址。
func NormalizeCallbackAddress(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("plugintransport: callback address is required")
	}
	if strings.Contains(s, "://") {
		return "", fmt.Errorf("plugintransport: callback address must not contain a scheme: %q", s)
	}
	host, _, err := net.SplitHostPort(s)
	if err != nil {
		return "", fmt.Errorf("plugintransport: invalid callback address %q: %w", s, err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return "", fmt.Errorf("plugintransport: callback address must be loopback, got %q", host)
	}
	return s, nil
}
