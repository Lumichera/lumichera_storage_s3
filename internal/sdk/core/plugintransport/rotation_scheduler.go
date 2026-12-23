package plugintransport

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"
)

var errRotationDeadline = errors.New("plugintransport: callback server rotation deadline exceeded")

// RotationSchedulerConfig 配置宿主侧证书轮换调度器。
type RotationSchedulerConfig struct {
	TickInterval    time.Duration
	Now             func() time.Time
	CallbackServer  *CallbackServer
	VerifyWindow    time.Duration
	StepTimeout     time.Duration
	OverlapDuration  time.Duration
	// RotationDeadline 是共享回调服务端轮换从准备到退役的截止期限（缺省为根证书寿命 2/3）。
	RotationDeadline time.Duration
	BackoffMax       time.Duration
	// ServerRotationDue 仅测试覆盖服务端轮换触发判定。
	ServerRotationDue func(*CallbackServer, time.Time) bool
	// OnIsolateSession 在共享回调服务端轮换中隔离无法确认的会话时调用（停止业务、撤销租约、回收进程）。
	OnIsolateSession func(pluginID, sessionID string, cause error) error
}

// SessionRotationScheduler 负责管理托管会话叶/根轮换与共享 HostOAuth 服务端证书轮换。
type SessionRotationScheduler struct {
	cfg RotationSchedulerConfig

	mu       sync.RWMutex
	sessions map[string]*ManagedSession
	backoff  map[string]time.Time
	// serverRetryAt 记录共享回调服务端轮换失败后的下一次有界重试时间。
	serverRetryAt time.Time

	rotMu sync.Mutex

	startMu sync.Mutex
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	started bool
}

// NewSessionRotationScheduler 构造轮换调度器（不启动后台循环）。
func NewSessionRotationScheduler(cfg RotationSchedulerConfig) *SessionRotationScheduler {
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.VerifyWindow <= 0 {
		cfg.VerifyWindow = DefaultRotationVerifyWindow
	}
	if cfg.StepTimeout <= 0 {
		cfg.StepTimeout = DefaultRotationStepTimeout
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = 5 * time.Minute
	}
	return &SessionRotationScheduler{
		cfg:      cfg,
		sessions: make(map[string]*ManagedSession),
		backoff:  make(map[string]time.Time),
	}
}

// RegisterSession 登记托管会话参与周期检查与轮换。
func (s *SessionRotationScheduler) RegisterSession(sess *ManagedSession) {
	if s == nil || sess == nil {
		return
	}
	s.mu.Lock()
	s.sessions[sess.SessionID()] = sess
	delete(s.backoff, sess.SessionID())
	s.mu.Unlock()
}

// UnregisterSession 移除会话，不再参与后续轮换。
func (s *SessionRotationScheduler) UnregisterSession(sessionID string) {
	if s == nil || sessionID == "" {
		return
	}
	s.mu.Lock()
	delete(s.sessions, sessionID)
	delete(s.backoff, sessionID)
	s.mu.Unlock()
}

func (s *SessionRotationScheduler) snapshotSessions() []*ManagedSession {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*ManagedSession, 0, len(s.sessions))
	for _, sess := range s.sessions {
		out = append(out, sess)
	}
	return out
}

func (s *SessionRotationScheduler) snapshotCallbackSessions() []*ManagedSession {
	all := s.snapshotSessions()
	out := make([]*ManagedSession, 0, len(all))
	for _, sess := range all {
		if sess.NeedsCallback() {
			out = append(out, sess)
		}
	}
	return out
}

// Start 启动后台周期检查协程。
func (s *SessionRotationScheduler) Start(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.startMu.Lock()
	defer s.startMu.Unlock()
	if s.started {
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.started = true
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.run(loopCtx)
	}()
}

// Stop 停止后台周期检查并等待在途检查退出。
func (s *SessionRotationScheduler) Stop() {
	if s == nil {
		return
	}
	s.startMu.Lock()
	cancel := s.cancel
	started := s.started
	s.cancel = nil
	s.started = false
	s.startMu.Unlock()
	if !started {
		return
	}
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
}

func (s *SessionRotationScheduler) run(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()
	s.tick(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.tick(ctx)
		}
	}
}

func (s *SessionRotationScheduler) tick(ctx context.Context) {
	now := s.cfg.Now()
	// 先检查共享 HostOAuth 服务端证书轮换。
	if s.cfg.CallbackServer != nil {
		due := s.cfg.CallbackServer.ServerRotationDue(now)
		if s.cfg.ServerRotationDue != nil {
			due = s.cfg.ServerRotationDue(s.cfg.CallbackServer, now)
		}
		s.mu.RLock()
		retryAt := s.serverRetryAt
		s.mu.RUnlock()
		if !retryAt.IsZero() && !now.Before(retryAt) {
			due = true
		}
		if due {
			if err := s.RotateCallbackServerNow(ctx); err != nil {
				return
			}
		}
	}
	for _, sess := range s.snapshotSessions() {
		if sess == nil || ctx.Err() != nil {
			return
		}
		s.mu.RLock()
		next := s.backoff[sess.SessionID()]
		s.mu.RUnlock()
		if !next.IsZero() && now.Before(next) {
			continue
		}
		if !sess.RotationDue(now) {
			continue
		}
		if err := s.rotateSession(ctx, sess); err != nil {
			s.mu.Lock()
			s.backoff[sess.SessionID()] = now.Add(s.cfg.BackoffMax)
			s.mu.Unlock()
		}
	}
}

func (s *SessionRotationScheduler) rotateSession(ctx context.Context, sess *ManagedSession) error {
	s.rotMu.Lock()
	defer s.rotMu.Unlock()
	if sess == nil || ctx.Err() != nil {
		return nil
	}
	// 单步超时由 RotateOnceWithStepTimeout 内部逐阶段应用，避免总超时打断排空或退役确认。
	return sess.RotateOnceWithStepTimeout(ctx, s.stepTimeout())
}

func (s *SessionRotationScheduler) stepTimeout() time.Duration {
	if s.cfg.StepTimeout <= 0 {
		return DefaultRotationStepTimeout
	}
	return s.cfg.StepTimeout
}

// RotateSessionNow 立即对指定会话执行一次轮换（用于管理操作与测试）。
func (s *SessionRotationScheduler) RotateSessionNow(ctx context.Context, sessionID string) error {
	s.mu.RLock()
	sess := s.sessions[sessionID]
	s.mu.RUnlock()
	if sess == nil {
		return fmt.Errorf("%w: session %q is not registered", ErrSessionHandshake, sessionID)
	}
	return s.rotateSession(ctx, sess)
}

func buildCallbackTrustUpdate(id string, gen uint64, phase commonv1.CallbackTrustPhase, roots [][]byte, endpoint *commonv1.CallbackEndpoint) (*commonv1.CallbackTrustUpdate, error) {
	upd := &commonv1.CallbackTrustUpdate{
		RotationId:    id,
		Generation:    gen,
		TrustRootsPem: roots,
		Endpoint:      endpoint,
		Phase:         phase,
	}
	digest, err := CallbackTrustDigest(upd)
	if err != nil {
		return nil, err
	}
	upd.MaterialDigest = digest
	return upd, nil
}

func (s *ManagedSession) sendCallbackTrustUpdate(ctx context.Context, upd *commonv1.CallbackTrustUpdate) error {
	return s.sendBootstrapEnvelope(ctx, &commonv1.BootstrapEnvelope{
		Version:       BootstrapVersion,
		Action:        commonv1.BootstrapAction_BOOTSTRAP_ACTION_UPDATE_CALLBACK_TRUST,
		SessionId:     s.sessionID,
		PluginId:      s.Request.PluginID,
		CallbackTrust: upd,
	})
}

func (s *ManagedSession) waitCallbackTrustStatus(ctx context.Context, gen uint64, digest string) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		status, err := s.TransportStatus(ctx)
		if err == nil {
			if status.GetCallbackTrustGeneration() >= gen && status.GetCallbackTrustDigest() == digest {
				return nil
			}
			if status.GetCallbackTrustGeneration() > gen {
				return fmt.Errorf("callback trust generation advanced past %d", gen)
			}
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("wait callback trust status: %w", lastErr)
			}
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *SessionRotationScheduler) waitCallbackServerVerified(ctx context.Context, cb *CallbackServer, sess *ManagedSession, id string, gen uint64) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if cb.WasRotationVerified(sess.SessionID(), id, storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_CALLBACK_SERVER, gen) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait callback server verification for session %q: %w", sess.SessionID(), ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *SessionRotationScheduler) isolateSession(ctx context.Context, cb *CallbackServer, sess *ManagedSession, cause error) error {
	if sess == nil {
		return nil
	}
	if cb != nil {
		cb.UnregisterSession(sess.SessionID())
		cb.ClearVerifyTarget(sess.SessionID())
	}
	var hookErr error
	if s.cfg.OnIsolateSession != nil {
		hookErr = s.cfg.OnIsolateSession(sess.PluginID(), sess.SessionID(), cause)
	}
	// 即使隔离回调返回错误（例如排空超时），也必须强制回收故障会话并移除登记，防止拖垮其余健康会话。
	_ = sess.ForceClose()
	done := sess.Done()
	var waitErr error
	select {
	case <-done:
	case <-time.After(s.stepTimeout()):
		waitErr = fmt.Errorf("isolated session %q did not exit", sess.SessionID())
	}
	s.UnregisterSession(sess.SessionID())
	if hookErr != nil || waitErr != nil {
		return errors.Join(hookErr, waitErr)
	}
	return nil
}

// RotateCallbackServerNow 执行一次共享 HostOAuth 服务端证书/信任根四阶段轮换。
func (s *SessionRotationScheduler) RotateCallbackServerNow(ctx context.Context) error {
	s.rotMu.Lock()
	defer s.rotMu.Unlock()
	err := s.rotateCallbackServer(ctx)
	s.mu.Lock()
	if err != nil {
		s.serverRetryAt = s.cfg.Now().Add(s.cfg.BackoffMax)
	} else {
		s.serverRetryAt = time.Time{}
	}
	s.mu.Unlock()
	return err
}

func (s *SessionRotationScheduler) rotateCallbackServer(ctx context.Context) error {
	cb := s.cfg.CallbackServer
	if cb == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		rotationID     string
		gen            uint64
		deadline       time.Time
		verifyEP       *commonv1.CallbackEndpoint
		existingPhase  commonv1.CallbackTrustPhase
		retireStarted  bool
		resumed        bool
	)
	if id, g, phase, dl, ep, rs, ok := cb.CurrentServerRotation(); ok {
		resumed = true
		rotationID, gen, deadline, verifyEP, existingPhase, retireStarted = id, g, dl, ep, phase, rs
	} else {
		var err error
		rotationID, err = NewSessionID()
		if err != nil {
			return err
		}
		gen = cb.NextServerRotationGeneration()
		deadlineWindow := s.cfg.RotationDeadline
		if deadlineWindow == 0 {
			deadlineWindow = DefaultRootTTL * 2 / 3
		}
		deadline = s.cfg.Now().Add(deadlineWindow)
		if err := cb.PrepareServerRotation(rotationID, gen, deadline); err != nil {
			return err
		}
		if id, g, phase, dl, ep, rs, ok := cb.CurrentServerRotation(); ok {
			rotationID, gen, deadline, verifyEP, existingPhase, retireStarted = id, g, dl, ep, phase, rs
			resumed = true
		}
	}
	oldRoot, newRoot, _ := cb.ServerRotationRoots()
	if len(oldRoot) == 0 || len(newRoot) == 0 {
		if !resumed {
			cb.AbortServerRotation(gen)
		}
		return errors.New("plugintransport: callback server rotation roots missing")
	}
	formalEP := cb.ServerRotationEndpoint()

	// 仅当新发起或仍处于 PREPARE 阶段时执行准备/切换；若已有 ACTIVATE/退役状态则直接续推收敛。
	if !resumed || existingPhase == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE {
		if verifyEP == nil {
			if _, _, _, _, ep, _, ok := cb.CurrentServerRotation(); ok {
				verifyEP = ep
			}
		}
		if verifyEP == nil {
			if !resumed {
				cb.AbortServerRotation(gen)
			}
			return errors.New("plugintransport: callback server verify endpoint missing")
		}
		// 阶段 1：向全部具有回调能力的活动会话预分发旧+新根并逐会话确认。
		if err := s.distributeCallbackTrust(ctx, cb, rotationID, gen, commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE,
			[][]byte{oldRoot, newRoot}, verifyEP, true, deadline); err != nil {
			cb.AbortServerRotation(gen)
			return err
		}
		if !s.cfg.Now().Before(deadline) {
			s.blockCallbackAdmission(cb)
			cb.AbortServerRotation(gen)
			return errRotationDeadline
		}
		// 阶段 2：原子提交新服务端证书，清除旧探测记录后要求逐会话以新连接复核正式端点。
		if err := cb.ActivateServerRotation(gen); err != nil {
			cb.AbortServerRotation(gen)
			return err
		}
		cb.ClearRotationVerifications(rotationID)
		existingPhase = commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE
	}

	if existingPhase == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE && !retireStarted {
		if err := s.distributeCallbackTrust(ctx, cb, rotationID, gen, commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE,
			[][]byte{oldRoot, newRoot}, formalEP, true, deadline); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// 切换后复核失败：旧证书仍有效且未被撤销时恢复旧服务端身份，保留双根等待重试。
			_ = cb.RollbackServerRotation(gen)
			return err
		}
		if !s.cfg.Now().Before(deadline) {
			s.blockCallbackAdmission(cb)
			_ = cb.RollbackServerRotation(gen)
			return errRotationDeadline
		}

		// 重叠期：保持双根，允许存量连接完成；期间新加入的会话也必须接收当前信任集。
		// 重叠期取消不清理 serverRotation，后续重试沿用同一轮换 ID/代次续推。
		if s.cfg.OverlapDuration > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s.cfg.OverlapDuration):
			}
		}
		if err := s.ensureCallbackTrustCurrent(ctx, cb, rotationID, gen, commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE,
			[][]byte{oldRoot, newRoot}, formalEP, deadline); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			_ = cb.RollbackServerRotation(gen)
			return err
		}
		if !s.cfg.Now().Before(deadline) {
			s.blockCallbackAdmission(cb)
			_ = cb.RollbackServerRotation(gen)
			return errRotationDeadline
		}
	}

	// 阶段 3：重叠期结束，请求插件仅保留新根并逐会话确认；失败后保留状态供后续仅续推退役。
	cb.MarkServerRotationRetireStarted(gen)
	if err := s.distributeCallbackTrust(ctx, cb, rotationID, gen, commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_RETIRE,
		[][]byte{newRoot}, formalEP, false, deadline); err != nil {
		return err
	}
	if err := cb.FinishServerRotation(gen); err != nil {
		return err
	}
	cb.SetAdmissionBlocked(false)
	return nil
}

func (s *SessionRotationScheduler) blockCallbackAdmission(cb *CallbackServer) {
	cb.SetAdmissionBlocked(true)
	// 严格按基线：截止前无法收敛时隔离受影响会话（停止新业务/撤销租约/回收进程）。
	for _, sess := range s.snapshotCallbackSessions() {
		_ = s.isolateSession(context.Background(), cb, sess, errors.New("callback server rotation deadline exceeded"))
	}
}

func (s *SessionRotationScheduler) distributeCallbackTrust(
	ctx context.Context,
	cb *CallbackServer,
	rotationID string,
	generation uint64,
	phase commonv1.CallbackTrustPhase,
	roots [][]byte,
	endpoint *commonv1.CallbackEndpoint,
	requireVerify bool,
	deadline time.Time,
) error {
	upd, err := buildCallbackTrustUpdate(rotationID, generation, phase, roots, endpoint)
	if err != nil {
		return err
	}
	// 循环至快照稳定：轮换期间新加入的会话也必须接收当前信任集。
	for round := 0; round < 8; round++ {
		sessions := s.snapshotCallbackSessions()
		// 先为所有会话注册本轮探测窗口。
		windowUntil := s.cfg.Now().Add(s.verifyWindow())
		expectedListener := callbackListenerFormal
		if phase == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE {
			expectedListener = callbackListenerVerify
		}
		for _, sess := range sessions {
			cb.RegisterVerifyTarget(sess.SessionID(), CallbackVerifyTarget{
				RotationID:       rotationID,
				Scope:            storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_CALLBACK_SERVER,
				TargetGeneration: generation,
				WindowUntil:      windowUntil,
				ExpectedListener: expectedListener,
			})
		}
		var failed []*ManagedSession
		for _, sess := range sessions {
			if ctx.Err() != nil {
					return ctx.Err()
			}
			if err := s.convergeOneCallbackSession(ctx, cb, sess, rotationID, generation, phase, upd, requireVerify, deadline); err != nil {
					if ctx.Err() != nil {
						// 上层取消（停机/调用方取消）保留轮换状态供续推，不将正常会话误判为故障隔离。
						return ctx.Err()
					}
					if errors.Is(err, errRotationDeadline) {
						s.blockCallbackAdmission(cb)
						return err
					}
				failed = append(failed, sess)
				// 严格按基线：无法确认/拒绝/离线/管道阻塞的会话立即隔离，不能继续以在线状态留存。
				if isoErr := s.isolateSession(ctx, cb, sess, err); isoErr != nil {
					cb.SetAdmissionBlocked(true)
					return errors.Join(err, isoErr)
				}
			}
		}
		if len(failed) == 0 {
			// 再次核对快照，确认期间没有新会话遗漏。
			next := s.snapshotCallbackSessions()
			if sameSessionSet(sessions, next) {
				return nil
			}
			continue
		}
		// 已隔离故障会话，继续下一轮核验剩余会话。
	}
	cb.SetAdmissionBlocked(true)
	return errors.New("plugintransport: callback server rotation session set did not converge")
}

func (s *SessionRotationScheduler) ensureCallbackTrustCurrent(
	ctx context.Context,
	cb *CallbackServer,
	rotationID string,
	generation uint64,
	phase commonv1.CallbackTrustPhase,
	roots [][]byte,
	endpoint *commonv1.CallbackEndpoint,
	deadline time.Time,
) error {
	upd, err := buildCallbackTrustUpdate(rotationID, generation, phase, roots, endpoint)
	if err != nil {
		return err
	}
	sessions := s.snapshotCallbackSessions()
	windowUntil := s.cfg.Now().Add(s.verifyWindow())
	for _, sess := range sessions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		status, err := sess.TransportStatus(ctx)
		if err == nil && status.GetCallbackTrustGeneration() >= generation && status.GetCallbackTrustDigest() == upd.GetMaterialDigest() {
			continue
		}
		// 新会话或尚未确认的会话必须补发同一阶段信任集，并登记本轮只读探测窗口。
		cb.RegisterVerifyTarget(sess.SessionID(), CallbackVerifyTarget{
			RotationID:       rotationID,
			Scope:            storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_CALLBACK_SERVER,
			TargetGeneration: generation,
			WindowUntil:      windowUntil,
			ExpectedListener: callbackListenerFormal,
		})
		if err := s.convergeOneCallbackSession(ctx, cb, sess, rotationID, generation, phase, upd, true, deadline); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, errRotationDeadline) {
				s.blockCallbackAdmission(cb)
				return err
			}
			if isoErr := s.isolateSession(ctx, cb, sess, err); isoErr != nil {
				cb.SetAdmissionBlocked(true)
				return errors.Join(err, isoErr)
			}
		}
	}
	return nil
}

func (s *SessionRotationScheduler) convergeOneCallbackSession(
	ctx context.Context,
	cb *CallbackServer,
	sess *ManagedSession,
	rotationID string,
	generation uint64,
	phase commonv1.CallbackTrustPhase,
	upd *commonv1.CallbackTrustUpdate,
	requireVerify bool,
	deadline time.Time,
) error {
	if !deadline.IsZero() && !s.cfg.Now().Before(deadline) {
		return errRotationDeadline
	}
	// 状态已与目标一致且（若需探测）探测已成功，可重复重发也不破坏幂等。
	stepCtx, cancel := context.WithTimeout(ctx, s.stepTimeout())
	defer cancel()
	if err := sess.sendCallbackTrustUpdate(stepCtx, upd); err != nil {
		return err
	}
	if err := sess.waitCallbackTrustStatus(stepCtx, generation, upd.GetMaterialDigest()); err != nil {
		return err
	}
	if requireVerify {
		if err := s.waitCallbackServerVerified(stepCtx, cb, sess, rotationID, generation); err != nil {
			return err
		}
	}
	return nil
}

func (s *SessionRotationScheduler) verifyWindow() time.Duration {
	if s.cfg.VerifyWindow > 0 {
		return s.cfg.VerifyWindow
	}
	return DefaultRotationVerifyWindow
}

func sameSessionSet(a, b []*ManagedSession) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string]struct{}, len(a))
	for _, sess := range a {
		m[sess.SessionID()] = struct{}{}
	}
	for _, sess := range b {
		if _, ok := m[sess.SessionID()]; !ok {
			return false
		}
	}
	return true
}
