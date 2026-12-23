package plugintransport

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func joinPEMs(parts ...[]byte) []byte {
	var out []byte
	for _, part := range parts {
		if len(strings.TrimSpace(string(part))) == 0 {
			continue
		}
		if len(out) > 0 {
			out = append(out, '\n')
		}
		out = append(out, part...)
	}
	return out
}

func (c *CallbackServer) recordVerification(ident Identity, req *storagev1.VerifyCallbackRequest, listenerAddr string) {
	c.mu.Lock()
	if strings.TrimSpace(listenerAddr) == "" {
		listenerAddr = c.addr
	}
	if c.verifications == nil {
		c.verifications = make(map[string]callbackVerifyResult)
	}
	key := ident.SessionID + "|" + req.GetRotationId()
	c.verifications[key] = callbackVerifyResult{
		rotationID:       req.GetRotationId(),
		scope:            req.GetScope(),
		targetGeneration: req.GetTargetGeneration(),
		verifiedAt:       c.now(),
		endpoint:         listenerAddr,
	}
	c.mu.Unlock()
}

// WasRotationVerified 报告指定会话轮换探测是否已在宿主共享回调监听器成功完成。
func (c *CallbackServer) WasRotationVerified(sessionID, rotationID string, scope storagev1.CallbackVerifyScope, targetGeneration uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	res, ok := c.verifications[sessionID+"|"+rotationID]
	if !ok {
		return false
	}
	return res.scope == scope && res.targetGeneration == targetGeneration
}

// ClearRotationVerifications 清除指定轮换 ID 的探测记录（切换后要求重新以新连接复核）。
func (c *CallbackServer) ClearRotationVerifications(rotationID string) {
	c.mu.Lock()
	for key, res := range c.verifications {
		if res.rotationID == rotationID {
			delete(c.verifications, key)
		}
	}
	c.mu.Unlock()
}

// StageSessionRotation 在共享回调监听器暂存会话待激活回调客户端根。
func (c *CallbackServer) StageSessionRotation(sessionID string, rootPEM []byte, generation uint64, windowUntil time.Time) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("%w: session_id is required", ErrCallbackUnauthorized)
	}
	if generation == 0 || windowUntil.IsZero() {
		return fmt.Errorf("%w: staged generation and verify window are required", ErrCallbackUnauthorized)
	}
	pool, err := ParseRootsPEM(rootPEM)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.admissionBlocked {
		return fmt.Errorf("%w: callback server unavailable", ErrCallbackUnauthorized)
	}
	entry := c.sessions[sessionID]
	if entry == nil {
		return fmt.Errorf("%w: session %q", ErrCallbackSessionUnknown, sessionID)
	}
	if generation <= entry.generation || generation <= entry.retiringGen {
		return fmt.Errorf("%w: staged generation must be newer than active", ErrCallbackUnauthorized)
	}
	entry.stagedPool = pool
	entry.stagedRootPEM = append([]byte(nil), rootPEM...)
	entry.stagedGen = generation
	entry.windowUntil = windowUntil
	return nil
}

// ActivateSessionRotation 在会话轮换激活后把暂存根晋升为活动根，旧根进入退役重叠窗。
func (c *CallbackServer) ActivateSessionRotation(sessionID string, generation uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.sessions[sessionID]
	if entry == nil {
		return fmt.Errorf("%w: session %q", ErrCallbackSessionUnknown, sessionID)
	}
	if entry.generation == generation {
		// 幂等：同一代次已晋升完成，直接返回成功。
		return nil
	}
	if entry.stagedPool == nil || entry.stagedGen != generation {
		return fmt.Errorf("%w: no staged generation %d for session %q", ErrCallbackUnauthorized, generation, sessionID)
	}
	entry.retiringPool = entry.pool
	entry.retiringGen = entry.generation
	entry.pool = entry.stagedPool
	entry.rootPEM = entry.stagedRootPEM
	entry.generation = generation
	entry.stagedPool = nil
	entry.stagedRootPEM = nil
	entry.stagedGen = 0
	entry.windowUntil = time.Time{}
	return nil
}

// AbortSessionRotation 撤销尚未激活的暂存根（不影响当前活动根）。
func (c *CallbackServer) AbortSessionRotation(sessionID string, generation uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.sessions[sessionID]
	if entry == nil {
		return
	}
	if entry.stagedGen == generation || generation == 0 {
		entry.stagedPool = nil
		entry.stagedRootPEM = nil
		entry.stagedGen = 0
		entry.windowUntil = time.Time{}
	}
}

// RetireSessionRotation 在会话轮换退役后清除旧根，并关闭旧代次的既有回调连接。
func (c *CallbackServer) RetireSessionRotation(sessionID string, generation uint64) {
	var keys []string
	c.mu.Lock()
	if entry := c.sessions[sessionID]; entry != nil && entry.generation == generation {
		oldGen := entry.retiringGen
		entry.retiringPool = nil
		entry.retiringGen = 0
		for key, sid := range c.connSessions {
			if sid != sessionID {
				continue
			}
			if oldGen != 0 && c.connClientGeneration[key] == oldGen {
				keys = append(keys, key)
				delete(c.connSessions, key)
				delete(c.connServerGeneration, key)
				delete(c.connClientGeneration, key)
			}
		}
	}
	tracker := c.tracker
	c.mu.Unlock()
	if tracker != nil && len(keys) > 0 {
		tracker.closeConns(keys)
	}
}

// PrepareServerRotation 生成并暂存共享回调服务端新代次证书，启动仅用于探测的临时回环监听器。
// 正式监听器当前证书保持不变；期间 ServerRootPEM 返回新旧重叠信任根，保证新会话也能验证当前证书。
func (c *CallbackServer) PrepareServerRotation(rotationID string, generation uint64, deadline time.Time) error {
	if strings.TrimSpace(rotationID) == "" {
		return errors.New("plugintransport: server rotation id is required")
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("plugintransport: callback server unavailable")
	}
	if c.serverRotation != nil {
		c.mu.Unlock()
		return fmt.Errorf("%w: callback server rotation already in progress", ErrRotationConflict)
	}
	if generation <= c.serverGeneration {
		c.mu.Unlock()
		return fmt.Errorf("%w: callback server generation %d must exceed %d", ErrRotationConflict, generation, c.serverGeneration)
	}
	oldRoot, oldLeaf, oldPEM := c.root, c.leaf, append([]byte(nil), c.rootPEM...)
	oldGen := c.serverGeneration
	c.mu.Unlock()

	newRoot, err := NewAuthorityForIdentity(generation, DefaultRootTTL, pkixNameCallbackServer())
	if err != nil {
		return err
	}
	newLeaf, err := newRoot.IssueLeafWithGeneration(
		Identity{PluginID: "lumichera-host", SessionID: "callback-server", Role: RoleCallbackServer},
		DefaultLeafTTL, generation)
	if err != nil {
		return err
	}
	newPEM := newRoot.RootPEM()
	overlapPEM := joinPEMs(oldPEM, newPEM)

	rot := &callbackServerRotation{
		id:         rotationID,
		generation: generation,
		oldRoot:    oldRoot,
		oldLeaf:    oldLeaf,
		oldRootPEM: oldPEM,
		oldGen:     oldGen,
		newRoot:    newRoot,
		newLeaf:    newLeaf,
		newRootPEM: newPEM,
		phase:      commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE,
		startedAt:  c.now(),
		deadline:   deadline,
	}
	// 先启动临时验证监听器，再发布重叠信任集（失败不得污染当前状态）。
	if err := c.startServerVerifyListener(rot); err != nil {
		return err
	}
	rot.verifyEndpoint = &commonv1.CallbackEndpoint{
		Address:            rot.verifyAddr,
		ServerIdentity:     identityToWire(c.ServerIdentity()),
		ServerTrustRootPem: append([]byte(nil), overlapPEM...),
	}

	c.mu.Lock()
	if c.closed || c.serverRotation != nil {
		c.mu.Unlock()
		c.stopServerVerifyListener(rot)
		return errors.New("plugintransport: callback server rotation changed concurrently")
	}
	rot.oldRoot = oldRoot
	rot.oldLeaf = oldLeaf
	rot.oldRootPEM = oldPEM
	rot.oldGen = oldGen
	c.rootPEM = overlapPEM
	if generation > c.trustGeneration {
		c.trustGeneration = generation
	}
	c.serverRotation = rot
	c.mu.Unlock()
	return nil
}

func (c *CallbackServer) startServerVerifyListener(rot *callbackServerRotation) error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("plugintransport: start callback verify listener: %w", err)
	}
	tlsCfg, err := NewServerTLSConfig(ServerTLSOptions{
		Certificate: rot.newLeaf.TLS,
		VerifyClient: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			return c.verifyCallbackClient(rawCerts)
		},
	})
	if err != nil {
		_ = ln.Close()
		return err
	}
	gs := grpc.NewServer(append([]grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(tlsCfg)),
		grpc.MaxRecvMsgSize(MaxMessageSize),
		grpc.MaxSendMsgSize(MaxMessageSize),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if info.FullMethod != storagev1.HostOAuth_VerifyCallback_FullMethodName {
				return nil, status.Error(codes.PermissionDenied, "callback server verify listener only accepts VerifyCallback")
			}
			return c.authorize(ctx, req, info, handler)
		}),
	}, ServerKeepaliveOptions()...)...)
	storagev1.RegisterHostOAuthServer(gs, &callbackService{server: c, listenerKind: callbackListenerVerify, listenerAddr: ln.Addr().String()})
	go func() { _ = gs.Serve(ln) }()
	rot.verifyLn = ln
	rot.verifySrv = gs
	rot.verifyAddr = ln.Addr().String()
	return nil
}

func (c *CallbackServer) stopServerVerifyListener(rot *callbackServerRotation) {
	if rot == nil {
		return
	}
	if rot.verifySrv != nil {
		rot.verifySrv.Stop()
		rot.verifySrv = nil
	}
	if rot.verifyLn != nil {
		_ = rot.verifyLn.Close()
		rot.verifyLn = nil
	}
}

// ServerRotationDue 报告共享回调服务端证书是否需要轮换，或存在待收敛/重试的共享回调轮换。
func (c *CallbackServer) ServerRotationDue(now time.Time) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return false
	}
	if c.serverRotation != nil {
		// 已有未完成状态（如重叠期取消、RETIRE 失败）：必须由调度器续推收敛。
		return true
	}
	if c.root != nil && c.root.RotationDue(now) {
		return true
	}
	return c.leaf != nil && certRotationDue(c.leaf.Certificate, now)
}

// CurrentServerRotation 返回当前未完成的共享回调服务端轮换状态（供调度器续推收敛）。
func (c *CallbackServer) CurrentServerRotation() (rotationID string, generation uint64, phase commonv1.CallbackTrustPhase, deadline time.Time, verifyEndpoint *commonv1.CallbackEndpoint, retireStarted bool, ok bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	rot := c.serverRotation
	if rot == nil {
		return "", 0, 0, time.Time{}, nil, false, false
	}
	var ep *commonv1.CallbackEndpoint
	if rot.verifyEndpoint != nil {
		ep = &commonv1.CallbackEndpoint{
			Address:            rot.verifyEndpoint.GetAddress(),
			ServerIdentity:     rot.verifyEndpoint.GetServerIdentity(),
			ServerTrustRootPem: append([]byte(nil), rot.verifyEndpoint.GetServerTrustRootPem()...),
		}
	}
	return rot.id, rot.generation, rot.phase, rot.deadline, ep, rot.retireStarted, true
}

// MarkServerRotationRetireStarted 记录已开始退役阶段，续推时不得回退到 ACTIVATE 阶段（插件可能已只保留新根）。
func (c *CallbackServer) MarkServerRotationRetireStarted(generation uint64) {
	c.mu.Lock()
	if c.serverRotation != nil && c.serverRotation.generation == generation {
		c.serverRotation.retireStarted = true
	}
	c.mu.Unlock()
}

// ServerRotationRoots 返回当前共享回调根、暂存新根与重叠期信任根。
func (c *CallbackServer) ServerRotationRoots() (oldRoot, newRoot, overlap []byte) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.serverRotation != nil {
		return append([]byte(nil), c.serverRotation.oldRootPEM...),
			append([]byte(nil), c.serverRotation.newRootPEM...),
			append([]byte(nil), c.rootPEM...)
	}
	r := append([]byte(nil), c.rootPEM...)
	return r, nil, r
}

// ServerRotationEndpoint 返回共享回调服务端正式监听端点描述。
func (c *CallbackServer) ServerRotationEndpoint() *commonv1.CallbackEndpoint {
	return c.CallbackEndpointFor()
}

// ServerRotationPrepared 返回当前暂存共享回调轮换的只读描述。
func (c *CallbackServer) ServerRotationPrepared() (rotationID string, generation uint64, verifyEndpoint *commonv1.CallbackEndpoint, overlapRoots []byte, ok bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.serverRotation == nil || c.serverRotation.phase != commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE {
		return "", 0, nil, nil, false
	}
	rot := c.serverRotation
	ep := &commonv1.CallbackEndpoint{
		Address:            rot.verifyEndpoint.GetAddress(),
		ServerIdentity:     rot.verifyEndpoint.GetServerIdentity(),
		ServerTrustRootPem: append([]byte(nil), rot.verifyEndpoint.GetServerTrustRootPem()...),
	}
	return rot.id, rot.generation, ep, append([]byte(nil), c.rootPEM...), true
}

// ServerRotationOverlapRoots 返回当前重叠期信任根（无重叠时返回当前根）。
func (c *CallbackServer) ServerRotationOverlapRoots() []byte {
	return c.ServerRootPEM()
}

// ActivateServerRotation 在活动会话全部确认信任集后原子提交新服务端证书。
func (c *CallbackServer) ActivateServerRotation(generation uint64) error {
	c.mu.Lock()
	rot := c.serverRotation
	if rot == nil || rot.generation != generation {
		c.mu.Unlock()
		return fmt.Errorf("%w: no prepared callback server rotation generation %d", ErrRotationConflict, generation)
	}
	c.root = rot.newRoot
	c.leaf = rot.newLeaf
	c.serverGeneration = generation
	rot.phase = commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE
	// 切换后不再需要临时验证端点。
	c.mu.Unlock()
	c.stopServerVerifyListener(rot)
	return nil
}

// RollbackServerRotation 在切换后验证失败且旧身份仍有效时恢复旧服务端证书，保留双根重试。
func (c *CallbackServer) RollbackServerRotation(generation uint64) error {
	c.mu.Lock()
	rot := c.serverRotation
	if rot == nil || rot.generation != generation {
		c.mu.Unlock()
		return fmt.Errorf("%w: no callback server rotation generation %d", ErrRotationConflict, generation)
	}
	c.root = rot.oldRoot
	c.leaf = rot.oldLeaf
	c.serverGeneration = rot.oldGen
	if rot.oldGen == 0 {
		c.serverGeneration = 1
	}
	// 保留双根，允许新连接验证旧证书并等待下一次重试；信任代次保持单调不下降。
	c.rootPEM = joinPEMs(rot.oldRootPEM, rot.newRootPEM)
	if rot.generation > c.trustGeneration {
		c.trustGeneration = rot.generation
	}
	rotationID := rot.id
	c.serverRotation = nil
	c.mu.Unlock()
	c.stopServerVerifyListener(rot)
	c.ClearRotationVerifications(rotationID)
	return nil
}

// FinishServerRotation 在重叠期与旧根退役确认后仅保留新根并关闭旧服务端代次连接。
func (c *CallbackServer) FinishServerRotation(generation uint64) error {
	c.mu.Lock()
	rot := c.serverRotation
	if rot == nil || rot.generation != generation {
		c.mu.Unlock()
		return fmt.Errorf("%w: no callback server rotation generation %d", ErrRotationConflict, generation)
	}
	c.rootPEM = append([]byte(nil), rot.newRootPEM...)
	rotationID := rot.id
	c.serverRotation = nil
	var keys []string
	for key, gen := range c.connServerGeneration {
		if gen < generation {
			keys = append(keys, key)
		}
	}
	for _, key := range keys {
		delete(c.connSessions, key)
		delete(c.connServerGeneration, key)
		delete(c.connClientGeneration, key)
	}
	tracker := c.tracker
	c.mu.Unlock()
	if tracker != nil && len(keys) > 0 {
		tracker.closeConns(keys)
	}
	c.ClearRotationVerifications(rotationID)
	return nil
}

// AbortServerRotation 清除尚未完成的共享回调服务端轮换并恢复旧身份/旧信任集。
func (c *CallbackServer) AbortServerRotation(generation uint64) {
	c.mu.Lock()
	rot := c.serverRotation
	if rot == nil || (generation != 0 && rot.generation != generation) {
		c.mu.Unlock()
		return
	}
	if rot.phase == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE {
		c.root = rot.oldRoot
		c.leaf = rot.oldLeaf
		if rot.oldGen != 0 {
			c.serverGeneration = rot.oldGen
		} else {
			c.serverGeneration = 1
		}
		c.rootPEM = append([]byte(nil), rot.oldRootPEM...)
	}
	rotationID := rot.id
	c.serverRotation = nil
	c.mu.Unlock()
	c.stopServerVerifyListener(rot)
	c.ClearRotationVerifications(rotationID)
}

// SetAdmissionBlocked 在轮换无法安全收敛时停止新的回调准入（禁止明文或过期证书降级继续）。
func (c *CallbackServer) SetAdmissionBlocked(blocked bool) {
	c.mu.Lock()
	c.admissionBlocked = blocked
	c.mu.Unlock()
}
