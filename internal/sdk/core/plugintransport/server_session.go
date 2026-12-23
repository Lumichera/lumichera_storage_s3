package plugintransport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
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
	"google.golang.org/protobuf/proto"
)

// normalizeCallbackEndpoint 校验并规范化下发的回调端点地址（必须是回环 host:port，且不得带 scheme）。
func normalizeCallbackEndpoint(ep *commonv1.CallbackEndpoint) (*commonv1.CallbackEndpoint, error) {
	if ep == nil {
		return nil, nil
	}
	addr, err := NormalizeCallbackAddress(ep.GetAddress())
	if err != nil {
		return nil, err
	}
	clone := proto.Clone(ep).(*commonv1.CallbackEndpoint)
	clone.Address = addr
	return clone, nil
}

// poolFromPEMs 把多份 PEM 信任锚（重叠期双根）严格合并为一个证书池。
func poolFromPEMs(pems ...[]byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	added := 0
	for _, pemBytes := range pems {
		if len(bytes.TrimSpace(pemBytes)) == 0 {
			continue
		}
// 任一非空 PEM 中出现损坏段都必须报错，避免信任锚被静默忽略或部分生效。
		certs, err := parseRootCerts(pemBytes)
		if err != nil {
			return nil, err
		}
		for _, cert := range certs {
			pool.AddCert(cert)
		}
		added++
	}
	if added == 0 {
		return nil, fmt.Errorf("plugintransport: no root certificates parsed")
	}
	return pool, nil
}

var (
// ErrSessionNotReady 表示会话尚未收到 INIT 启动帧。
	ErrSessionNotReady = errors.New("plugintransport: session not initialized")
// ErrSessionClosed 表示会话已关闭。
	ErrSessionClosed = errors.New("plugintransport: session closed")
	// ErrUnknownRotation 表示轮换 ID 未知或不属于该会话。
	ErrUnknownRotation = errors.New("plugintransport: unknown rotation")
// ErrRotationConflict 表示同一 rotation_id 的材料与首次下发不一致。
	ErrRotationConflict = errors.New("plugintransport: rotation material conflict")
// ErrUnauthorized 表示会话令牌或调用方身份校验失败。
	ErrUnauthorized = errors.New("plugintransport: unauthorized")
)

// ServerSessionConfig 是插件进程侧会话的静态身份与启停回调。
type ServerSessionConfig struct {
	PluginID               string
	SessionID              string
	PluginType             string
	PackageVersion         string
	ProtocolVersion        string
	StorageProtocolVersion string
	Services               []string
	TransportProtocol      string
	TransportVersion       string
	TransportSecurity      string
// InitSequence 是 INIT 启动帧序号；用于拒绝重放的 INIT 之后帧。
	InitSequence uint64
// OnShutdown 由 PluginControl.Shutdown 触发；禁止在 RPC 内等待自身退出。
	OnShutdown func(force bool)
	Now        func() time.Time
}

type stagedRotation struct {
	id           string
	generation   uint64
	digest       string
	leaf         *Leaf
	clientPool   *x509.CertPool
// verifyPool 仅含新根，用于临时验证监听器（旧根不得用于待激活代次）。
	verifyPool   *x509.CertPool
	clientPEM    [][]byte
	callbackLeaf *Leaf
	callbackEP   *commonv1.CallbackEndpoint
	verifyLn     net.Listener
	verifySrv    *grpc.Server
	phase        commonv1.RotationPhase
	errMsg       string
	callbackDone bool
	callbackErr  string
// retiringGen 是激活后仍允许完成确认与排空的旧代次（退役时清零）。
	retiringGen uint64
}

// ServerSession 是插件进程侧信任材料、旋转状态与会话令牌的唯一持有者。
// 业务服务端与临时验证监听器共用其 TLS 配置，禁止把私钥写入日志或快照。
type ServerSession struct {
	cfg ServerSessionConfig

	mu               sync.RWMutex
	sessionID        string
	sessionToken     string
	activeLeaf       *Leaf
	activeClientPool *x509.CertPool
	activeClientPEM  [][]byte
	activeGeneration uint64
// retiringGen 在 activate 到 retire 之间保留旧代次，允许其既有连接完成激活确认与存量排空。
	retiringGen      uint64
	callbackLeaf     *Leaf
	callbackEP       *commonv1.CallbackEndpoint
	callbackVerifyEP *commonv1.CallbackEndpoint
	callbackRootPEM  []byte
	callbackGen      uint64
	callbackDigest   string
	callbackPhase    commonv1.CallbackTrustPhase
	lastSeq          uint64
	rotations        map[string]*stagedRotation
	errs             []string
	closed           bool

// callbackCliMu 串行化回调客户端缓存；与 mu 分开，避免拨号期间持会话锁。
	callbackCliMu  sync.Mutex
	callbackEntry  *callbackTransportEntry
	callbackCliKey string
}

// NewServerSession 由 INIT 启动帧创建会话。
func NewServerSession(cfg ServerSessionConfig, init *commonv1.BootstrapInit) (*ServerSession, error) {
	if strings.TrimSpace(cfg.PluginID) == "" {
		return nil, fmt.Errorf("%w: plugin_id is required", ErrInvalidEnvelope)
	}
	s := &ServerSession{
		cfg:       cfg,
		sessionID: strings.TrimSpace(cfg.SessionID),
		lastSeq:   cfg.InitSequence,
		rotations: make(map[string]*stagedRotation),
	}
	if err := s.applyInit(init); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *ServerSession) applyInit(init *commonv1.BootstrapInit) error {
	if init == nil {
		return fmt.Errorf("%w: init payload is required", ErrInvalidEnvelope)
	}
	if init.GetTransportVersion() != 1 {
		return fmt.Errorf("%w: unsupported transport version %d", ErrInvalidEnvelope, init.GetTransportVersion())
	}
	leaf, err := LeafFromMaterial(init.GetServerCredential())
	if err != nil {
		return err
	}
	if err := s.validateLeafBinding(leaf, RolePluginServer, init.GetServerCredential().GetGeneration()); err != nil {
		return err
	}
	pool, err := ParseRootsPEM(init.GetServerCredential().GetTrustRootPem())
	if err != nil {
		return err
	}
	if strings.TrimSpace(init.GetSessionToken()) == "" {
		return fmt.Errorf("%w: session_token is required", ErrInvalidEnvelope)
	}

	var callbackLeaf *Leaf
	var callbackEP *commonv1.CallbackEndpoint
	if init.GetCallbackClientCredential() != nil {
		callbackLeaf, err = LeafFromMaterial(init.GetCallbackClientCredential())
		if err != nil {
			return err
		}
		if err := s.validateLeafBinding(callbackLeaf, RoleCallbackClient, init.GetCallbackClientCredential().GetGeneration()); err != nil {
			return err
		}
		callbackEP = init.GetCallbackEndpoint()
		if callbackEP == nil || strings.TrimSpace(callbackEP.GetAddress()) == "" {
			return fmt.Errorf("%w: callback endpoint is required with callback credential", ErrInvalidEnvelope)
		}
		callbackEP, err = normalizeCallbackEndpoint(callbackEP)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessionToken = init.GetSessionToken()
	s.activeLeaf = leaf
	s.activeClientPool = pool
	s.activeClientPEM = [][]byte{append([]byte(nil), init.GetServerCredential().GetTrustRootPem()...)}
	s.activeGeneration = init.GetServerCredential().GetGeneration()
	s.callbackLeaf = callbackLeaf
	s.callbackEP = callbackEP
	if callbackEP != nil {
		s.callbackRootPEM = append([]byte(nil), callbackEP.GetServerTrustRootPem()...)
	}
	return nil
}

// TLSConfig 返回带动态证书与动态信任锚的服务端配置。
// 信任根在轮换准备期包含新旧两根，激活后仅保留新根。
func (s *ServerSession) TLSConfig() (*tls.Config, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrSessionClosed
	}
	if s.activeLeaf == nil {
		s.mu.RUnlock()
		return nil, ErrSessionNotReady
	}
	s.mu.RUnlock()

	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: []string{ALPNH2},
		ClientAuth: tls.RequireAnyClientCert,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			s.mu.RLock()
			defer s.mu.RUnlock()
			if s.activeLeaf == nil {
				return nil, ErrSessionNotReady
			}
			cert := s.activeLeaf.TLS
			return &cert, nil
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			if cs.NegotiatedProtocol != ALPNH2 {
				return fmt.Errorf("plugintransport: unexpected ALPN %q", cs.NegotiatedProtocol)
			}
			return s.verifyPeer(cs.PeerCertificates, RoleHostClient)
		},
	}
	return cfg, nil
}

func (s *ServerSession) verifyPeer(certs []*x509.Certificate, want Role) error {
	if len(certs) == 0 {
		return fmt.Errorf("%w: peer certificate missing", ErrUnauthorized)
	}
	leaf := certs[0]
	id, err := IdentityFromCertificate(leaf)
	if err != nil {
		return err
	}
	s.mu.RLock()
	pool := s.activeClientPool
	pluginID, sessionID := s.cfg.PluginID, s.sessionID
	activeGen, stagedGen, retiringGen := s.activeGeneration, s.stagedGenerationLocked(), s.retiringGen
	s.mu.RUnlock()
	if id.Role != want {
		return fmt.Errorf("%w: unexpected role %s", ErrIdentityMismatch, id.Role)
	}
	if id.PluginID != pluginID || (sessionID != "" && id.SessionID != sessionID) {
		return fmt.Errorf("%w: certificate bound to another session", ErrIdentityMismatch)
	}
	gen := CertificateGeneration(leaf)
	if gen != activeGen && (stagedGen == 0 || gen != stagedGen) && (retiringGen == 0 || gen != retiringGen) {
		return fmt.Errorf("%w: certificate generation %d not active", ErrIdentityMismatch, gen)
	}
	return VerifyPeer(leaf, pool, id, x509.ExtKeyUsageClientAuth, s.Now())
}

// stagedGenerationLocked 返回准备窗口内待激活代次（无则 0），调用方必须持有读锁。
func (s *ServerSession) stagedGenerationLocked() uint64 {
	for _, rot := range s.rotations {
		if rot.phase == commonv1.RotationPhase_ROTATION_PHASE_STAGED {
			return rot.generation
		}
	}
	return 0
}

// SessionID 返回启动帧绑定的会话标识。
func (s *ServerSession) SessionID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sessionID
}

// PluginID 返回插件标识。
func (s *ServerSession) PluginID() string { return s.cfg.PluginID }

// Now 返回会话时钟。
func (s *ServerSession) Now() time.Time {
	if s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

// ApplyEnvelope 处理一帧启动指令。重复帧按 action、rotation_id 与阶段幂等收敛。
func (s *ServerSession) ApplyEnvelope(env *commonv1.BootstrapEnvelope) error {
	if env == nil {
		return ErrInvalidEnvelope
	}
	if err := s.validateEnvelope(env); err != nil {
		return err
	}
	s.mu.Lock()
	closed := s.closed
	if closed {
		s.mu.Unlock()
		return ErrSessionClosed
	}
	if env.GetSequence() <= s.lastSeq {
		s.mu.Unlock()
		return fmt.Errorf("%w: stale sequence %d (last %d)", ErrRotationConflict, env.GetSequence(), s.lastSeq)
	}
	s.lastSeq = env.GetSequence()
	s.mu.Unlock()
	switch env.GetAction() {
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_INIT:
		return fmt.Errorf("%w: init frame already consumed", ErrInvalidEnvelope)
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_PREPARE:
		return s.prepareRotation(env.GetRotation())
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_ACTIVATE:
		return s.activateRotation(env.GetRotation())
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_RETIRE:
		return s.retireRotation(env.GetRotation())
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_ABORT:
		return s.abortRotation(env.GetRotation())
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_UPDATE_CALLBACK_TRUST:
		return s.updateCallbackTrust(env.GetCallbackTrust())
	default:
		return fmt.Errorf("%w: unsupported action %s", ErrInvalidEnvelope, env.GetAction())
	}
}

// validateEnvelope 核对帧版本、会话归属与插件身份；信封字段一律不得自报授权。
func (s *ServerSession) validateEnvelope(env *commonv1.BootstrapEnvelope) error {
	if v := env.GetVersion(); v != 0 && v != BootstrapVersion {
		return fmt.Errorf("%w: unsupported bootstrap version %d", ErrInvalidEnvelope, v)
	}
	s.mu.RLock()
	pluginID, sessionID := s.cfg.PluginID, s.sessionID
	s.mu.RUnlock()
	if env.GetPluginId() != pluginID {
		return fmt.Errorf("%w: plugin_id %q does not match %q", ErrIdentityMismatch, env.GetPluginId(), pluginID)
	}
	if env.GetSessionId() != sessionID {
		return fmt.Errorf("%w: session_id %q does not match %q", ErrIdentityMismatch, env.GetSessionId(), sessionID)
	}
	return nil
}

func (s *ServerSession) recordError(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, msg)
	if len(s.errs) > 20 {
		s.errs = s.errs[len(s.errs)-20:]
	}
}

func (s *ServerSession) prepareRotation(dir *commonv1.RotationDirective) error {
	if dir == nil || strings.TrimSpace(dir.GetRotationId()) == "" {
		return fmt.Errorf("%w: rotation_id is required", ErrInvalidEnvelope)
	}
	computeDigest, err := RotationMaterialDigest(dir)
	if err != nil {
		return err
	}
// 首次下发可携带摘要；重发必须与材料一致，避免同 ID 换材料。
	if dir.GetMaterialDigest() != "" && dir.GetMaterialDigest() != computeDigest {
		s.recordError("rotation material digest mismatch for " + dir.GetRotationId())
		return fmt.Errorf("%w: rotation %q material digest mismatch", ErrRotationConflict, dir.GetRotationId())
	}
	dir.MaterialDigest = computeDigest

	s.mu.Lock()
	if existing, ok := s.rotations[dir.GetRotationId()]; ok {
		s.mu.Unlock()
		if existing.digest != computeDigest {
			s.recordError("rotation reload with different material: " + dir.GetRotationId())
			return fmt.Errorf("%w: rotation %q reloaded with different material", ErrRotationConflict, dir.GetRotationId())
		}
// 幂等重发：保持既有阶段，不重复启动临时监听器。
		return nil
	}
	if dir.GetGeneration() <= s.activeGeneration {
		active := s.activeGeneration
		s.mu.Unlock()
		s.recordError(fmt.Sprintf("rotation %s generation %d not newer than active %d", dir.GetRotationId(), dir.GetGeneration(), active))
		return fmt.Errorf("%w: rotation %q generation %d is not newer than active %d", ErrRotationConflict, dir.GetRotationId(), dir.GetGeneration(), active)
	}
// 不创建第三套材料：已有暂存或尚未退役的轮换时拒绝并发准备。
	for _, rot := range s.rotations {
		switch rot.phase {
		case commonv1.RotationPhase_ROTATION_PHASE_STAGED, commonv1.RotationPhase_ROTATION_PHASE_ACTIVE:
			blocking := rot.id
			s.mu.Unlock()
			s.recordError("rotation still in progress: " + blocking)
			return fmt.Errorf("%w: rotation %q still in progress", ErrRotationConflict, blocking)
		}
	}
	activePEM := append([][]byte(nil), s.activeClientPEM...)
	s.mu.Unlock()

	leaf, err := LeafFromMaterial(dir.GetServerCredential())
	if err != nil {
		return err
	}
	if err := s.validateLeafBinding(leaf, RolePluginServer, dir.GetGeneration()); err != nil {
		return err
	}
	newPEM := []byte(dir.GetServerCredential().GetTrustRootPem())
	verifyPool, err := ParseRootsPEM(newPEM)
	if err != nil {
		return err
	}
	var callbackLeaf *Leaf
	if dir.GetCallbackClientCredential() != nil {
		callbackLeaf, err = LeafFromMaterial(dir.GetCallbackClientCredential())
		if err != nil {
			return err
		}
		if err := s.validateLeafBinding(callbackLeaf, RoleCallbackClient, dir.GetGeneration()); err != nil {
			return err
		}
	}
	combinedPEM := append(append([][]byte(nil), activePEM...), newPEM)
	combinedPool, err := poolFromPEMs(combinedPEM...)
	if err != nil {
		return err
	}
	rotationEP, err := normalizeCallbackEndpoint(dir.GetCallbackEndpoint())
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
	}

	rot := &stagedRotation{
		id:           dir.GetRotationId(),
		generation:   dir.GetGeneration(),
		digest:       computeDigest,
		leaf:         leaf,
		clientPool:   combinedPool,
		verifyPool:   verifyPool,
		clientPEM:    [][]byte{append([]byte(nil), newPEM...)},
		callbackLeaf: callbackLeaf,
		callbackEP:   rotationEP,
		phase:        commonv1.RotationPhase_ROTATION_PHASE_STAGED,
	}
	if err := s.startVerifyListener(rot); err != nil {
// 暂存失败不得改变当前信任锚，否则主服务端会立即拒绝全部宿主调用。
		rot.phase = commonv1.RotationPhase_ROTATION_PHASE_FAILED
		rot.errMsg = err.Error()
		s.recordError("rotation verify listener failed: " + err.Error())
		s.mu.Lock()
		s.rotations[rot.id] = rot
		s.mu.Unlock()
		return nil
	}

	s.mu.Lock()
	// 准备窗口内同时信任新旧客户端根，避免待激活身份无法完成正向探测。
	s.activeClientPool = combinedPool
	s.rotations[rot.id] = rot
	s.mu.Unlock()
	return nil
}

// validateLeafBinding 核对叶证书绑定的插件、会话、角色与代次。
func (s *ServerSession) validateLeafBinding(leaf *Leaf, want Role, generation uint64) error {
	if leaf == nil {
		return fmt.Errorf("%w: certificate material missing", ErrInvalidEnvelope)
	}
	s.mu.RLock()
	pluginID, sessionID := s.cfg.PluginID, s.sessionID
	s.mu.RUnlock()
	if leaf.Identity.Role != want {
		return fmt.Errorf("%w: role %s, want %s", ErrIdentityMismatch, leaf.Identity.Role, want)
	}
	if leaf.Identity.PluginID != pluginID || leaf.Identity.SessionID != sessionID {
		return fmt.Errorf("%w: certificate bound to another session", ErrIdentityMismatch)
	}
	if generation != 0 {
		if got := CertificateGeneration(leaf.Certificate); got != generation {
			return fmt.Errorf("%w: certificate generation %d, want %d", ErrIdentityMismatch, got, generation)
		}
	}
	return nil
}

// startVerifyListener 在仅注册 VerifyTransport 的临时回环监听器上使用新证书。
func (s *ServerSession) startVerifyListener(rot *stagedRotation) error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("plugintransport: start rotation verify listener: %w", err)
	}
	expected := Identity{PluginID: s.PluginID(), SessionID: s.SessionID(), Role: RoleHostClient}
	clientRoots := rot.verifyPool
	if clientRoots == nil {
		clientRoots = rot.clientPool
	}
	srvCfg, err := NewServerTLSConfig(ServerTLSOptions{
		Certificate:    rot.leaf.TLS,
		ClientRoots:    clientRoots,
		ExpectedClient: &expected,
		Now:            s.cfg.Now,
	})
	if err != nil {
		_ = ln.Close()
		return err
	}
	gs := grpc.NewServer(append([]grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(srvCfg)),
		grpc.MaxRecvMsgSize(MaxMessageSize),
		grpc.MaxSendMsgSize(MaxMessageSize),
		grpc.UnaryInterceptor(verifyAuthInterceptor(s, rot.generation)),
	}, ServerKeepaliveOptions()...)...)
	commonv1.RegisterPluginControlServer(gs, &verifyOnlyControl{session: s, rotationID: rot.id, generation: rot.generation})
	go func() {
		_ = gs.Serve(ln)
	}()
	rot.verifyLn = ln
	rot.verifySrv = gs
	return nil
}

// verifyAuthInterceptor 要求临时监听器的调用方同时通过会话令牌与待激活证书代次校验。
func verifyAuthInterceptor(session *ServerSession, generation uint64) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, ok := metadataFrom(ctx)
		session.mu.RLock()
		token := session.sessionToken
		session.mu.RUnlock()
		if token != "" {
			if !ok || len(md.Get(MetadataSessionToken)) == 0 {
				return nil, status.Error(codes.Unauthenticated, "session token missing")
			}
			got := md.Get(MetadataSessionToken)[0]
			if subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
				return nil, status.Error(codes.Unauthenticated, "invalid session token")
			}
		}
		p, ok := peer.FromContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "peer info missing")
		}
		tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
			return nil, status.Error(codes.Unauthenticated, "peer certificate missing")
		}
		if got := CertificateGeneration(tlsInfo.State.PeerCertificates[0]); got != generation {
			return nil, status.Error(codes.PermissionDenied, "client certificate generation mismatch")
		}
		return handler(ctx, req)
	}
}

func (s *ServerSession) activateRotation(dir *commonv1.RotationDirective) error {
	if dir == nil {
		return fmt.Errorf("%w: rotation payload is required", ErrInvalidEnvelope)
	}
	s.mu.Lock()
	rot, ok := s.rotations[dir.GetRotationId()]
	if !ok {
		s.mu.Unlock()
		s.recordError("activate unknown rotation " + dir.GetRotationId())
		return fmt.Errorf("%w: %q", ErrUnknownRotation, dir.GetRotationId())
	}
	if rot.generation != dir.GetGeneration() {
		s.mu.Unlock()
		s.recordError("rotation generation mismatch on activate: " + dir.GetRotationId())
		return fmt.Errorf("%w: rotation %q generation mismatch", ErrRotationConflict, dir.GetRotationId())
	}
	if rot.phase == commonv1.RotationPhase_ROTATION_PHASE_ACTIVE {
		s.mu.Unlock()
		return nil
	}
	if rot.phase != commonv1.RotationPhase_ROTATION_PHASE_STAGED {
		phase := rot.phase
		s.mu.Unlock()
		s.recordError(fmt.Sprintf("rotation %s activate in phase %s", dir.GetRotationId(), phase))
		return fmt.Errorf("%w: rotation %q is %s", ErrRotationConflict, dir.GetRotationId(), phase)
	}
// 原子切换：先替换服务端叶证书与客户端信任锚，再关闭临时监听器。
// 旧代次在 retire 之前仍有资格完成激活确认与存量排空。
	oldGen := s.activeGeneration
	s.activeLeaf = rot.leaf
	s.activeClientPool = rot.clientPool
	s.activeClientPEM = rot.clientPEM
	s.activeGeneration = rot.generation
	s.retiringGen = oldGen
	rot.retiringGen = oldGen
	if rot.callbackLeaf != nil {
		s.callbackLeaf = rot.callbackLeaf
	}
	if rot.callbackEP != nil {
		s.callbackEP = rot.callbackEP
		s.callbackRootPEM = append([]byte(nil), rot.callbackEP.GetServerTrustRootPem()...)
	}
	rot.phase = commonv1.RotationPhase_ROTATION_PHASE_ACTIVE
	s.mu.Unlock()

	s.stopVerifyListener(rot)
	return nil
}

func (s *ServerSession) retireRotation(dir *commonv1.RotationDirective) error {
	if dir == nil {
		return fmt.Errorf("%w: rotation payload is required", ErrInvalidEnvelope)
	}
	s.mu.Lock()
	rot, ok := s.rotations[dir.GetRotationId()]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrUnknownRotation, dir.GetRotationId())
	}
	if rot.generation != dir.GetGeneration() {
		s.mu.Unlock()
		return fmt.Errorf("%w: rotation %q generation mismatch", ErrRotationConflict, dir.GetRotationId())
	}
	switch rot.phase {
	case commonv1.RotationPhase_ROTATION_PHASE_ACTIVE:
		rot.phase = commonv1.RotationPhase_ROTATION_PHASE_RETIRED
	case commonv1.RotationPhase_ROTATION_PHASE_RETIRED:
// 幂等重发：保持已退役状态，仅确保临时监听器已关闭。
	default:
		phase := rot.phase
		s.mu.Unlock()
		s.recordError(fmt.Sprintf("rotation %s retire in phase %s", dir.GetRotationId(), phase))
		return fmt.Errorf("%w: rotation %q is %s, retire requires ACTIVE", ErrRotationConflict, dir.GetRotationId(), phase)
	}
// 退役后旧代次既不能建立新连接，也不能继续调用。
	if rot.retiringGen != 0 && s.retiringGen == rot.retiringGen {
		s.retiringGen = 0
	}
// 退役后仅保留当前活动代次的客户端根，旧根不得再建立新连接。
	if pool, err := poolFromPEMs(s.activeClientPEM...); err == nil {
		s.activeClientPool = pool
	}
	s.mu.Unlock()
	s.stopVerifyListener(rot)
	return nil
}

func (s *ServerSession) abortRotation(dir *commonv1.RotationDirective) error {
	if dir == nil {
		return fmt.Errorf("%w: rotation payload is required", ErrInvalidEnvelope)
	}
	s.mu.Lock()
	rot, ok := s.rotations[dir.GetRotationId()]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrUnknownRotation, dir.GetRotationId())
	}
	switch rot.phase {
	case commonv1.RotationPhase_ROTATION_PHASE_STAGED, commonv1.RotationPhase_ROTATION_PHASE_FAILED:
		rot.phase = commonv1.RotationPhase_ROTATION_PHASE_ABORTED
// 撤销暂存信任：回到仅信任当前活动客户端根。
		if pool, err := poolFromPEMs(s.activeClientPEM...); err == nil {
			s.activeClientPool = pool
		}
	case commonv1.RotationPhase_ROTATION_PHASE_ACTIVE, commonv1.RotationPhase_ROTATION_PHASE_RETIRED:
// 已激活代次不允许回退。
		err := fmt.Errorf("%w: rotation %q already activated", ErrRotationConflict, dir.GetRotationId())
		s.mu.Unlock()
		return err
	}
	s.mu.Unlock()
	s.stopVerifyListener(rot)
	return nil
}

func (s *ServerSession) stopVerifyListener(rot *stagedRotation) {
	if rot == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if rot.verifySrv != nil {
		rot.verifySrv.Stop()
		rot.verifySrv = nil
	}
	if rot.verifyLn != nil {
		_ = rot.verifyLn.Close()
		rot.verifyLn = nil
	}
}

func (s *ServerSession) updateCallbackTrust(upd *commonv1.CallbackTrustUpdate) error {
	if upd == nil || strings.TrimSpace(upd.GetRotationId()) == "" {
		return fmt.Errorf("%w: callback trust rotation_id is required", ErrInvalidEnvelope)
	}
	switch upd.GetPhase() {
	case commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE,
		commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE,
		commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_RETIRE:
	default:
		return fmt.Errorf("%w: invalid callback trust phase %s", ErrInvalidEnvelope, upd.GetPhase())
	}
	digest, err := CallbackTrustDigest(upd)
	if err != nil {
		return err
	}
	if upd.GetMaterialDigest() != "" && upd.GetMaterialDigest() != digest {
		return fmt.Errorf("%w: callback trust digest mismatch", ErrRotationConflict)
	}
// 逐段校验信任锚，损坏的 PEM 不得被静默忽略。
	parts := upd.GetTrustRootsPem()
	if _, err := poolFromPEMs(parts...); err != nil {
		return fmt.Errorf("%w: callback trust roots invalid: %v", ErrInvalidEnvelope, err)
	}
	var roots []byte
	for i, pemBytes := range parts {
		if i > 0 {
			roots = append(roots, '\n')
		}
		roots = append(roots, pemBytes...)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	newRank := callbackPhaseRank(upd.GetPhase())
// 迟到帧不得回退已接受的信任集代次或阶段。
	if upd.GetGeneration() < s.callbackGen {
		return fmt.Errorf("%w: stale callback trust generation %d (current %d)", ErrRotationConflict, upd.GetGeneration(), s.callbackGen)
	}
	if upd.GetGeneration() == s.callbackGen {
		curRank := callbackPhaseRank(s.callbackPhase)
		if newRank < curRank {
			return fmt.Errorf("%w: callback trust phase %s regresses from %s", ErrRotationConflict, upd.GetPhase(), s.callbackPhase)
		}
		if newRank == curRank && s.callbackDigest != "" && s.callbackDigest != digest {
			return fmt.Errorf("%w: callback trust material changed within phase %s", ErrRotationConflict, upd.GetPhase())
		}
	}
	if s.callbackDigest == digest && s.callbackGen == upd.GetGeneration() {
		return nil
	}
	ep, err := normalizeCallbackEndpoint(upd.GetEndpoint())
	if err != nil {
		return fmt.Errorf("%w: callback trust endpoint invalid: %v", ErrInvalidEnvelope, err)
	}
	s.callbackRootPEM = roots
	s.callbackGen = upd.GetGeneration()
	s.callbackDigest = digest
	s.callbackPhase = upd.GetPhase()
	if ep != nil {
		switch upd.GetPhase() {
		case commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE:
			// 准备阶段端点指向宿主临时验证监听器；正式业务连接仍使用当前正式端点。
			s.callbackVerifyEP = ep
			if s.callbackEP == nil {
				s.callbackEP = ep
			}
		case commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE:
			s.callbackEP = ep
			s.callbackVerifyEP = ep
		case commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_RETIRE:
			s.callbackEP = ep
			s.callbackVerifyEP = nil
		}
	}
	return nil
}

// callbackPhaseRank 给出共享回调信任集的阶段顺序（PREPARE → ACTIVATE → RETIRE）。
func callbackPhaseRank(p commonv1.CallbackTrustPhase) int {
	switch p {
	case commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE:
		return 1
	case commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE:
		return 2
	case commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_RETIRE:
		return 3
	default:
		return 0
	}
}

// CallbackCredentials 返回插件写回宿主所需的客户端叶证书、回调根与端点。
func (s *ServerSession) CallbackCredentials() (*Leaf, []byte, *commonv1.CallbackEndpoint) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.callbackLeaf, append([]byte(nil), s.callbackRootPEM...), s.callbackEP
}

// ErrCallbackNotConfigured 表示该会话未获得反向回调能力（宿主未下发回调凭据与端点）。
var ErrCallbackNotConfigured = errors.New("plugintransport: callback capability is not configured")

// identityFromWire 解析下发的证书身份，并校验角色合法。
func identityFromWire(id *commonv1.CertificateIdentity) (Identity, error) {
	if id == nil {
		return Identity{}, fmt.Errorf("%w: callback endpoint server identity missing", ErrInvalidEnvelope)
	}
	role := Role(strings.TrimSpace(id.GetRole()))
	switch role {
	case RoleCallbackServer, RoleHostClient, RolePluginServer, RoleCallbackClient:
	default:
		return Identity{}, fmt.Errorf("%w: unexpected callback server identity role %q", ErrInvalidEnvelope, role)
	}
	if strings.TrimSpace(id.GetPluginId()) == "" || strings.TrimSpace(id.GetSessionId()) == "" {
		return Identity{}, fmt.Errorf("%w: callback endpoint server identity is incomplete", ErrInvalidEnvelope)
	}
	return Identity{PluginID: id.GetPluginId(), SessionID: id.GetSessionId(), Role: role}, nil
}

// callbackTransportKey 以「端点 + 服务器身份 + 客户端叶证书 + 信任根」标识一条复用中的回调连接。
func callbackTransportKey(ep *commonv1.CallbackEndpoint, leaf *Leaf, rootPEM []byte) string {
	digest := sha256.New()
	digest.Write([]byte(ep.GetAddress()))
	digest.Write([]byte("|"))
	digest.Write([]byte(ep.GetServerIdentity().GetPluginId()))
	digest.Write([]byte("|"))
	digest.Write([]byte(ep.GetServerIdentity().GetSessionId()))
	digest.Write([]byte("|"))
	digest.Write([]byte(ep.GetServerIdentity().GetRole()))
	digest.Write([]byte("|"))
	if leaf != nil && len(leaf.TLS.Certificate) > 0 {
		digest.Write(leaf.TLS.Certificate[0])
	}
	digest.Write([]byte("|"))
	digest.Write(rootPEM)
	return hex.EncodeToString(digest.Sum(nil))
}

// callbackTransportEntry 是带引用计数的回调连接：切换新连接时旧连接延迟到在途 RPC 全部结束才关闭。
type callbackTransportEntry struct {
	client *CallbackClient
	key    string

	mu      sync.Mutex
	refs    int
	retired bool
}

func (e *callbackTransportEntry) acquire() {
	e.mu.Lock()
	e.refs++
	e.mu.Unlock()
}

// release 归还引用；若连接已从缓存退休且无在途引用则关闭。
func (e *callbackTransportEntry) release() {
	e.mu.Lock()
	e.refs--
	closeNow := e.retired && e.refs <= 0
	e.mu.Unlock()
	if closeNow {
		_ = e.client.Close()
	}
}

// retire 标记连接不再复用，并在无在途引用时立即关闭。
func (e *callbackTransportEntry) retire() {
	e.mu.Lock()
	e.retired = true
	closeNow := e.refs <= 0
	e.mu.Unlock()
	if closeNow {
		_ = e.client.Close()
	}
}

// acquireCallbackTransport 借出已缓存的回调连接（引用计数 +1）。
// 新建连接前会在持锁状态下复核会话未关闭，避免与 Close 的竞态导致连接泄漏。
func (s *ServerSession) acquireCallbackTransport() (*callbackTransportEntry, error) {
	leaf, rootPEM, ep, closed := s.callbackSnapshot()
	if closed {
		return nil, ErrSessionClosed
	}
	if leaf == nil || ep == nil || strings.TrimSpace(ep.GetAddress()) == "" || len(rootPEM) == 0 {
		return nil, ErrCallbackNotConfigured
	}
	serverID, err := identityFromWire(ep.GetServerIdentity())
	if err != nil {
		return nil, err
	}
	key := callbackTransportKey(ep, leaf, rootPEM)

	s.callbackCliMu.Lock()
	defer s.callbackCliMu.Unlock()
	if s.callbackEntry != nil && s.callbackEntry.key == key && !s.callbackEntry.isRetired() {
		s.callbackEntry.acquire()
		return s.callbackEntry, nil
	}
// 新建连接前复核会话未关闭：关闭流程会在置位 closed 后回收缓存，此后再建连接必然泄漏。
	if _, _, _, nowClosed := s.callbackSnapshot(); nowClosed {
		return nil, ErrSessionClosed
	}
	client, err := NewCallbackClient(leaf, rootPEM, ep.GetAddress(), serverID)
	if err != nil {
		return nil, err
	}
	entry := &callbackTransportEntry{client: client, key: key}
	entry.acquire()
	if old := s.callbackEntry; old != nil {
		old.retire()
	}
	s.callbackEntry, s.callbackCliKey = entry, key
	return entry, nil
}

// isRetired 报告该连接是否已被退休（调用方无需持锁，内部加锁）。
func (e *callbackTransportEntry) isRetired() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.retired
}

// callbackSnapshot 一次性读取回调凭据、信任根、端点与会话关闭标记。
func (s *ServerSession) callbackSnapshot() (*Leaf, []byte, *commonv1.CallbackEndpoint, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.callbackLeaf, append([]byte(nil), s.callbackRootPEM...), s.callbackEP, s.closed
}

// CallbackPersistToken 通过会话专属 mTLS 回调客户端把令牌写回宿主共享回调监听器。
func (s *ServerSession) CallbackPersistToken(ctx context.Context, req *storagev1.PersistTokenRequest) (*storagev1.PersistTokenResponse, error) {
	entry, err := s.acquireCallbackTransport()
	if err != nil {
		return nil, err
	}
	defer entry.release()
	return entry.client.PersistToken(ctx, req)
}

// CallbackVerifyRotation 以只读方式执行轮换探测。
//
// 两类探测器都必须使用「一次性新握手连接」（不得复用业务长连接）：
//   - PLUGIN_SESSION：用待激活的暂存回调叶证书连接正式回调端点；
//   - CALLBACK_SERVER：用当前有效客户端证书连接最新回调端点与信任根（服务端换证后的新握手）。
func (s *ServerSession) CallbackVerifyRotation(ctx context.Context, req *storagev1.VerifyCallbackRequest) (*storagev1.VerifyCallbackResponse, error) {
	leaf, rootPEM, ep, err := s.rotationVerifyMaterial(req.GetScope(), req.GetRotationId())
	if err != nil {
		return nil, err
	}
	if _, _, _, closed := s.callbackSnapshot(); closed {
		return nil, ErrSessionClosed
	}
	serverID, err := identityFromWire(ep.GetServerIdentity())
	if err != nil {
		return nil, err
	}
	client, err := NewCallbackClient(leaf, rootPEM, ep.GetAddress(), serverID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Close() }()
	return client.VerifyCallback(ctx, req)
}

// rotationVerifyMaterial 选出本次轮换探测应使用的一次性凭据、信任根与端点。
// PLUGIN_SESSION 探测只对待激活（STAGED）轮换有效；已激活、退役或中止的历史记录不得再用暂存凭据探测。
func (s *ServerSession) rotationVerifyMaterial(scope storagev1.CallbackVerifyScope, rotationID string) (*Leaf, []byte, *commonv1.CallbackEndpoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, nil, nil, ErrSessionClosed
	}
	switch scope {
	case storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_PLUGIN_SESSION:
		rot, ok := s.rotations[rotationID]
		if !ok {
			return nil, nil, nil, fmt.Errorf("%w: %q", ErrUnknownRotation, rotationID)
		}
		if rot.phase != commonv1.RotationPhase_ROTATION_PHASE_STAGED {
			return nil, nil, nil, fmt.Errorf("%w: rotation %q is %s, verify requires STAGED", ErrRotationConflict, rotationID, rot.phase)
		}
		if rot.callbackLeaf == nil {
			return nil, nil, nil, fmt.Errorf("%w: rotation %q has no callback credential", ErrInvalidEnvelope, rotationID)
		}
		ep := rot.callbackEP
		if ep == nil {
			ep = s.callbackEP
		}
		if ep == nil {
			return nil, nil, nil, ErrCallbackNotConfigured
		}
// 暂存窗口内同时信任新旧根，便于用待激活证书完成探测。
		roots := append([]byte(nil), s.callbackRootPEM...)
		return rot.callbackLeaf, roots, ep, nil
	case storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_CALLBACK_SERVER:
		if s.callbackLeaf == nil || s.callbackEP == nil || len(s.callbackRootPEM) == 0 {
			return nil, nil, nil, ErrCallbackNotConfigured
		}
		ep := s.callbackEP
		if s.callbackPhase == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE && s.callbackVerifyEP != nil {
			ep = s.callbackVerifyEP
		} else if s.callbackPhase == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE && s.callbackVerifyEP != nil {
			ep = s.callbackVerifyEP
		}
		return s.callbackLeaf, append([]byte(nil), s.callbackRootPEM...), ep, nil
	default:
		return nil, nil, nil, fmt.Errorf("%w: unsupported callback verify scope %s", ErrInvalidEnvelope, scope)
	}
}

// ValidateCallbackEndpoint 核对宿主下发的回调端点与会话已认证的回调端点一致（地址 + 服务端身份）。
// 用于实例创建阶段提前拒绝配置错误，而不是推迟到首次令牌刷新。
func (s *ServerSession) ValidateCallbackEndpoint(ep *commonv1.CallbackEndpoint) error {
	leaf, _, current, closed := s.callbackSnapshot()
	if closed {
		return ErrSessionClosed
	}
	if leaf == nil || current == nil || strings.TrimSpace(current.GetAddress()) == "" {
		return ErrCallbackNotConfigured
	}
	if ep == nil {
		return fmt.Errorf("%w: oauth lease callback endpoint is required", ErrInvalidEnvelope)
	}
	want, err := NormalizeCallbackAddress(current.GetAddress())
	if err != nil {
		return err
	}
	got, err := NormalizeCallbackAddress(ep.GetAddress())
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
	}
	if want != got {
		return fmt.Errorf("%w: oauth lease callback address %q does not match session endpoint %q",
			ErrIdentityMismatch, got, want)
	}
	curID, err := identityFromWire(current.GetServerIdentity())
	if err != nil {
		return err
	}
	gotID, err := identityFromWire(ep.GetServerIdentity())
	if err != nil {
		return fmt.Errorf("%w: %v", ErrIdentityMismatch, err)
	}
	if curID != gotID {
		return fmt.Errorf("%w: oauth lease callback identity does not match session endpoint", ErrIdentityMismatch)
	}
	return nil
}

// CloseCallbackTransport 关闭并清理缓存的回调连接（信任集更新或会话结束时调用）。
func (s *ServerSession) CloseCallbackTransport() {
	s.callbackCliMu.Lock()
	entry := s.callbackEntry
	s.callbackEntry, s.callbackCliKey = nil, ""
	s.callbackCliMu.Unlock()
	if entry != nil {
// 在途 RPC 结束后自动关闭，避免切断并发写回。
		entry.retire()
	}
}

// SessionToken 返回受保护 metadata 所需的会话令牌。
func (s *ServerSession) SessionToken() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sessionToken
}

// ActiveGeneration 返回当前活动证书代次。
func (s *ServerSession) ActiveGeneration() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.activeGeneration
}

// Status 返回轮换与信任集诊断摘要（不含任何密钥）。
func (s *ServerSession) Status() *commonv1.TransportStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := &commonv1.TransportStatus{
		SessionId:              s.sessionID,
		PluginId:               s.cfg.PluginID,
		ActiveGeneration:       s.activeGeneration,
		CallbackTrustGeneration: s.callbackGen,
		CallbackTrustDigest:    s.callbackDigest,
		Errors:                 append([]string(nil), s.errs...),
	}
	for _, rot := range s.rotations {
		st := &commonv1.RotationState{
			RotationId:     rot.id,
			Generation:     rot.generation,
			MaterialDigest: rot.digest,
			Phase:          rot.phase,
			Error:          rot.errMsg,
			Scope:          "session",
		}
		if rot.phase == commonv1.RotationPhase_ROTATION_PHASE_STAGED && rot.verifyLn != nil {			st.VerifyAddress = rot.verifyLn.Addr().String()
		}
		out.Rotations = append(out.Rotations, st)
	}
	return out
}

// Rotation 返回指定轮换的只读快照。
func (s *ServerSession) Rotation(id string) (*commonv1.RotationState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rot, ok := s.rotations[id]
	if !ok {
		return nil, false
	}
	return &commonv1.RotationState{
		RotationId:     rot.id,
		Generation:     rot.generation,
		MaterialDigest: rot.digest,
		Phase:          rot.phase,
		Error:          rot.errMsg,
		Scope:          "session",
	}, true
}

// PerformStagedCallbackVerification 由插件在收到 ROTATE_PREPARE 后以新回调客户端身份对共享回调监听器执行只读 VerifyCallback。
// 无回调能力的会话跳过；失败记录诊断，宿主根据共享监听器探测记录判定是否继续激活。
func (s *ServerSession) PerformStagedCallbackVerification(ctx context.Context, rotationID string) error {
	s.mu.RLock()
	rot := s.rotations[rotationID]
	hasCallback := s.callbackLeaf != nil && s.callbackEP != nil
	s.mu.RUnlock()
	if !hasCallback {
		return nil
	}
	if rot == nil || rot.phase != commonv1.RotationPhase_ROTATION_PHASE_STAGED {
		return fmt.Errorf("%w: rotation %q is not staged", ErrRotationConflict, rotationID)
	}
	if rot.callbackLeaf == nil {
		return nil
	}
	resp, err := s.CallbackVerifyRotation(ctx, &storagev1.VerifyCallbackRequest{
		RotationId:       rotationID,
		TargetGeneration: rot.generation,
		Scope:            storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_PLUGIN_SESSION,
	})
	if err != nil {
		s.mu.Lock()
		rot.callbackErr = err.Error()
		s.mu.Unlock()
		return err
	}
	if !resp.GetVerified() {
		err := fmt.Errorf("plugintransport: callback rotation verification not verified for %q", rotationID)
		s.mu.Lock()
		rot.callbackErr = err.Error()
		s.mu.Unlock()
		return err
	}
	s.mu.Lock()
	rot.callbackDone = true
	rot.callbackErr = ""
	s.mu.Unlock()
	return nil
}

// PerformCallbackTrustVerification 由插件在收到共享回调信任集更新后以当前有效回调客户端身份执行只读 VerifyCallback。
func (s *ServerSession) PerformCallbackTrustVerification(ctx context.Context, rotationID string, targetGeneration uint64) error {
	s.mu.RLock()
	hasCallback := s.callbackLeaf != nil && s.callbackEP != nil
	s.mu.RUnlock()
	if !hasCallback {
		return nil
	}
	resp, err := s.CallbackVerifyRotation(ctx, &storagev1.VerifyCallbackRequest{
		RotationId:       rotationID,
		TargetGeneration: targetGeneration,
		Scope:            storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_CALLBACK_SERVER,
	})
	if err != nil {
		return err
	}
	if !resp.GetVerified() {
		return fmt.Errorf("plugintransport: callback trust verification not verified for %q", rotationID)
	}
	return nil
}

// Close 关闭会话并释放临时监听器。
func (s *ServerSession) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	rots := s.rotations
	s.rotations = map[string]*stagedRotation{}
	s.mu.Unlock()
	for _, rot := range rots {
		s.stopVerifyListener(rot)
	}
	s.CloseCallbackTransport()
}

// verifyOnlyControl 仅在轮换准备窗口内提供 VerifyTransport。
type verifyOnlyControl struct {
	commonv1.UnimplementedPluginControlServer
	session    *ServerSession
	rotationID string
	generation uint64
}

func (v *verifyOnlyControl) VerifyTransport(_ context.Context, req *commonv1.VerifyTransportRequest) (*commonv1.VerifyTransportResponse, error) {
	if req.GetRotationId() != v.rotationID || req.GetGeneration() != v.generation {
		return &commonv1.VerifyTransportResponse{
			Verified:   false,
			RotationId: req.GetRotationId(),
			Generation: req.GetGeneration(),
			Message:    "rotation mismatch",
		}, nil
	}
	return &commonv1.VerifyTransportResponse{
		Verified:   true,
		RotationId: req.GetRotationId(),
		Generation: req.GetGeneration(),
	}, nil
}

// ControlService 返回生产用 PluginControl 实现。
func (s *ServerSession) ControlService() commonv1.PluginControlServer {
	return &sessionControl{session: s}
}

type sessionControl struct {
	commonv1.UnimplementedPluginControlServer
	session *ServerSession
}

func (c *sessionControl) Describe(context.Context, *commonv1.DescribeRequest) (*commonv1.DescribeResponse, error) {
	s := c.session
	return &commonv1.DescribeResponse{
		PluginId:               s.cfg.PluginID,
		PluginType:             s.cfg.PluginType,
		PackageVersion:         s.cfg.PackageVersion,
		ProtocolVersion:        s.cfg.ProtocolVersion,
		StorageProtocolVersion: s.cfg.StorageProtocolVersion,
		TransportProtocol:      s.cfg.TransportProtocol,
		TransportVersion:       s.cfg.TransportVersion,
		TransportSecurity:      s.cfg.TransportSecurity,
		Services:               append([]string(nil), s.cfg.Services...),
		SessionId:              c.session.statusSessionID(),
	}, nil
}

func (s *ServerSession) statusSessionID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sessionID
}

func (c *sessionControl) GetTransportStatus(context.Context, *commonv1.GetTransportStatusRequest) (*commonv1.TransportStatus, error) {
	return c.session.Status(), nil
}

func (c *sessionControl) VerifyTransport(_ context.Context, req *commonv1.VerifyTransportRequest) (*commonv1.VerifyTransportResponse, error) {
// 正式服务端不开放临时验证；只有轮换准备窗口的临时监听器返回 verified。
	return &commonv1.VerifyTransportResponse{
		Verified:   false,
		RotationId: req.GetRotationId(),
		Generation: req.GetGeneration(),
		Message:    "verify transport is only available on the temporary rotation listener",
	}, nil
}

func (c *sessionControl) Shutdown(_ context.Context, req *commonv1.ShutdownRequest) (*commonv1.ShutdownResponse, error) {
// 应答前同步停止对外服务；优雅关闭由插件主协程异步执行，禁止在 RPC 内等待自身退出。
	if c.session.cfg.OnShutdown != nil {
		c.session.cfg.OnShutdown(req.GetForce())
	}
	return &commonv1.ShutdownResponse{}, nil
}

// UnarySessionAuth 校验会话令牌与调用方证书身份。
func UnarySessionAuth(session *ServerSession) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := session.authorize(ctx); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// StreamSessionAuth 校验流式 RPC 的会话令牌与调用方证书身份。
func StreamSessionAuth(session *ServerSession) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := session.authorize(ss.Context()); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func (s *ServerSession) authorize(ctx context.Context) error {
	s.mu.RLock()
	closed := s.closed
	token := s.sessionToken
	pluginID, sessionID := s.cfg.PluginID, s.sessionID
	pool := s.activeClientPool
	activeGen := s.activeGeneration
	stagedGen := s.stagedGenerationLocked()
	retiringGen := s.retiringGen
	s.mu.RUnlock()
	if closed {
		return status.Error(codes.Unavailable, "plugin session closed")
	}
	if token != "" {
		md, ok := metadataFrom(ctx)
		if !ok || len(md.Get(MetadataSessionToken)) == 0 {
			return status.Error(codes.Unauthenticated, "session token missing")
		}
		got := md.Get(MetadataSessionToken)[0]
		if subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
			return status.Error(codes.Unauthenticated, "invalid session token")
		}
	}
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "peer info missing")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
		return status.Error(codes.Unauthenticated, "peer certificate missing")
	}
	leaf := tlsInfo.State.PeerCertificates[0]
	id, err := IdentityFromCertificate(leaf)
	if err != nil {
		return status.Error(codes.Unauthenticated, err.Error())
	}
	if id.Role != RoleHostClient || id.PluginID != pluginID || (sessionID != "" && id.SessionID != sessionID) {
		return status.Error(codes.PermissionDenied, "caller identity not allowed")
	}
	gen := CertificateGeneration(leaf)
	if gen != activeGen && (stagedGen == 0 || gen != stagedGen) && (retiringGen == 0 || gen != retiringGen) {
		return status.Error(codes.PermissionDenied, "client certificate generation is not active")
	}
	if err := VerifyPeer(leaf, pool, id, x509.ExtKeyUsageClientAuth, s.Now()); err != nil {
		return status.Error(codes.Unauthenticated, err.Error())
	}
	return nil
}

// CallbackClient 由插件调用宿主共享回调监听器。
type CallbackClient struct {
	conn   *grpc.ClientConn
	client storagev1.HostOAuthClient
}

// NewCallbackClient 建立到宿主回调监听器的 mTLS 连接。
func NewCallbackClient(leaf *Leaf, rootPEM []byte, address string, serverID Identity) (*CallbackClient, error) {
	if leaf == nil {
		return nil, errors.New("plugintransport: callback credential missing")
	}
	if strings.TrimSpace(address) == "" {
		return nil, errors.New("plugintransport: callback endpoint missing")
	}
	address, err := NormalizeCallbackAddress(address)
	if err != nil {
		return nil, err
	}
	roots, err := ParseRootsPEM(rootPEM)
	if err != nil {
		return nil, err
	}
	cfg, err := NewClientTLSConfig(ClientTLSOptions{
		Certificate:    leaf.TLS,
		ServerRoots:    roots,
		ExpectedServer: &serverID,
	})
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(address,
		grpc.WithTransportCredentials(credentials.NewTLS(cfg)),
		// 显式回环拨号，禁用环境代理，避免回调流量经本地代理转发。
		grpc.WithNoProxy(),
		ClientKeepaliveDialOption(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(MaxMessageSize),
			grpc.MaxCallSendMsgSize(MaxMessageSize),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: dial callback listener: %w", err)
	}
	return &CallbackClient{conn: conn, client: storagev1.NewHostOAuthClient(conn)}, nil
}

// PersistToken 写回令牌（供测试与内部调用）。
func (c *CallbackClient) PersistToken(ctx context.Context, req *storagev1.PersistTokenRequest) (*storagev1.PersistTokenResponse, error) {
	return c.client.PersistToken(ctx, req)
}

// VerifyCallback 以当前（或暂存）客户端身份执行只读轮换验证。
func (c *CallbackClient) VerifyCallback(ctx context.Context, req *storagev1.VerifyCallbackRequest) (*storagev1.VerifyCallbackResponse, error) {
	return c.client.VerifyCallback(ctx, req)
}

// Close 关闭回调连接。
func (c *CallbackClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}
