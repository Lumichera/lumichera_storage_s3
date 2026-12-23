package plugintransport

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
)

const (
	// DefaultRotationVerifyWindow 是暂存材料可用于只读探测的默认窗口。
	DefaultRotationVerifyWindow = 2 * time.Minute
	// DefaultRotationStepTimeout 是单个轮换阶段确认/拨号的默认上限。
	DefaultRotationStepTimeout = 15 * time.Second
	// DefaultRetireDrainTimeout 是退役前等待存量流排空的上限。
	DefaultRetireDrainTimeout = 5 * time.Second
)

type hostRotationPhase int

const (
	hostRotationNew hostRotationPhase = iota
	hostRotationPrepared
	hostRotationActivateSent
	hostRotationActiveConfirmed
)

type hostRotationPlan struct {
	id             string
	generation     uint64
	digest         string
	newRoot        *Authority
	newServerLeaf  *Leaf
	newClientLeaf  *Leaf
	newCallbackRoot *CallbackClientRoot
	directive      *commonv1.RotationDirective
	windowUntil    time.Time
	phase          hostRotationPhase

	oldControlConn *grpc.ClientConn
	oldConn        *grpc.ClientConn
	oldRoot        *Authority
	oldServerLeaf  *Leaf
	oldClientLeaf  *Leaf
	oldCallbackRoot *CallbackClientRoot
}

func certRotationDue(cert *x509.Certificate, now time.Time) bool {
	if cert == nil {
		return true
	}
	total := cert.NotAfter.Sub(cert.NotBefore)
	if total <= 0 {
		return true
	}
	return !now.Before(cert.NotBefore.Add(time.Duration(float64(total) * rotationLeadRatio)))
}

// RotationDue 报告会话证书是否到达轮换启动点，或有尚未完成的轮换需要继续收敛。
func (s *ManagedSession) RotationDue(now time.Time) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return false
	}
	if s.pendingRotation != nil {
		return true
	}
	if s.root != nil && s.root.RotationDue(now) {
		return true
	}
	if certRotationDue(s.serverLeaf.Certificate, now) || certRotationDue(s.clientLeaf.Certificate, now) {
		return true
	}
	if s.callbackRoot != nil && certRotationDue(s.callbackRoot.Leaf().Certificate, now) {
		return true
	}
	return false
}

// buildHostRotationPlan 为一次会话轮换生成新的正向/反向材料与指令。
func (s *ManagedSession) buildHostRotationPlan(now time.Time) (*hostRotationPlan, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrSessionStopped
	}
	root := s.root
	serverID, clientID := s.serverID, s.clientID
	activeGen := s.activeCertGeneration
	callbackRoot := s.callbackRoot
	cbServer := s.Request.CallbackServer
	s.mu.RUnlock()
	if root == nil {
		return nil, ErrSessionNoReady
	}
	if activeGen == 0 {
		activeGen = 1
	}
	gen := activeGen + 1
	rotationID, err := NewSessionID()
	if err != nil {
		return nil, err
	}
	newRoot := root
	if root.RotationDue(now) || root.NotAfter().Before(now.Add(DefaultRootTTL/6)) {
		newRoot, err = NewAuthority(gen, DefaultRootTTL)
		if err != nil {
			return nil, err
		}
	}
	newServerLeaf, err := newRoot.IssueLeafWithGeneration(serverID, DefaultLeafTTL, gen)
	if err != nil {
		return nil, err
	}
	newClientLeaf, err := newRoot.IssueLeafWithGeneration(clientID, DefaultLeafTTL, gen)
	if err != nil {
		return nil, err
	}
	var newCallbackRoot *CallbackClientRoot
	var callbackEndpoint *commonv1.CallbackEndpoint
	if callbackRoot != nil {
		if cbServer == nil {
			return nil, errors.New("plugintransport: callback server missing for callback session rotation")
		}
		newCallbackRoot, err = NewCallbackClientRoot(s.Request.PluginID, s.sessionID, gen)
		if err != nil {
			return nil, err
		}
		callbackEndpoint = cbServer.CallbackEndpointFor()
	}
	dir := &commonv1.RotationDirective{
		RotationId:       rotationID,
		Generation:       gen,
		ServerCredential: newServerLeaf.Material(newRoot.RootPEM()),
		CallbackEndpoint: callbackEndpoint,
	}
	if newCallbackRoot != nil {
		dir.CallbackClientCredential = newCallbackRoot.Leaf().Material(newCallbackRoot.RootPEM())
	}
	digest, err := RotationMaterialDigest(dir)
	if err != nil {
		return nil, err
	}
	dir.MaterialDigest = digest
	return &hostRotationPlan{
		id:              rotationID,
		generation:      gen,
		digest:          digest,
		newRoot:         newRoot,
		newServerLeaf:   newServerLeaf,
		newClientLeaf:   newClientLeaf,
		newCallbackRoot: newCallbackRoot,
		directive:       dir,
		windowUntil:     now.Add(DefaultRotationVerifyWindow),
		phase:           hostRotationNew,
	}, nil
}

func (s *ManagedSession) sendBootstrapEnvelope(ctx context.Context, env *commonv1.BootstrapEnvelope) error {
	s.mu.RLock()
	closed := s.closed
	process := s.process
	s.mu.RUnlock()
	if closed {
		return ErrSessionStopped
	}
	if process == nil {
		return ErrWriterClosed
	}
	return process.SendBootstrap(ctx, env)
}

func (s *ManagedSession) rotationEnvelope(action commonv1.BootstrapAction, dir *commonv1.RotationDirective) *commonv1.BootstrapEnvelope {
	return &commonv1.BootstrapEnvelope{
		Version:   BootstrapVersion,
		Action:    action,
		SessionId: s.sessionID,
		PluginId:  s.Request.PluginID,
		Rotation:  dir,
	}
}

func rotationStateByID(status *commonv1.TransportStatus, id string) *commonv1.RotationState {
	if status == nil {
		return nil
	}
	for _, rot := range status.GetRotations() {
		if rot.GetRotationId() == id {
			return rot
		}
	}
	return nil
}

func (s *ManagedSession) waitRotationStatus(ctx context.Context, id string, accept func(*commonv1.TransportStatus, *commonv1.RotationState) bool) (*commonv1.TransportStatus, error) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		status, err := s.TransportStatus(ctx)
		if err == nil {
			rot := rotationStateByID(status, id)
			if accept(status, rot) {
				return status, nil
			}
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return nil, fmt.Errorf("wait rotation %q status: %w", id, lastErr)
			}
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *ManagedSession) waitCallbackRotationVerified(ctx context.Context, plan *hostRotationPlan, scope storagev1.CallbackVerifyScope) error {
	cb := s.Request.CallbackServer
	if plan.newCallbackRoot == nil || cb == nil {
		return nil
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if cb.WasRotationVerified(s.sessionID, plan.id, scope, plan.generation) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait callback verification for rotation %q: %w", plan.id, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *ManagedSession) verifyForwardRotation(ctx context.Context, plan *hostRotationPlan, verifyAddress string) error {
	conn, err := DialPlugin(HostDialOptions{
		Address:        verifyAddress,
		ClientLeaf:     plan.newClientLeaf,
		ServerRootsPEM: plan.newRoot.RootPEM(),
		ServerIdentity: s.serverID,
		SessionToken:   s.token,
	})
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return VerifyRotationTransport(ctx, conn, plan.id, plan.generation)
}

func (s *ManagedSession) dialRotatedConnections(ctx context.Context, plan *hostRotationPlan, timeout time.Duration) (*grpc.ClientConn, *grpc.ClientConn, error) {
	opts := HostDialOptions{
		Address:        s.address,
		ClientLeaf:     plan.newClientLeaf,
		ServerRootsPEM: plan.newRoot.RootPEM(),
		ServerIdentity: s.serverID,
		SessionToken:   s.token,
	}
	controlConn, err := DialPlugin(opts)
	if err != nil {
		return nil, nil, err
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	desc, err := commonv1.NewPluginControlClient(controlConn).Describe(probeCtx, &commonv1.DescribeRequest{})
	cancel()
	if err != nil {
		_ = controlConn.Close()
		return nil, nil, fmt.Errorf("verify rotated control connection: %w", err)
	}
	if desc.GetSessionId() != s.sessionID || desc.GetPluginId() != s.Request.PluginID {
		_ = controlConn.Close()
		return nil, nil, fmt.Errorf("%w: rotated control connection identity mismatch", ErrIdentityMismatch)
	}
	dataConn, err := DialPlugin(opts)
	if err != nil {
		_ = controlConn.Close()
		return nil, nil, err
	}
	return controlConn, dataConn, nil
}

func (s *ManagedSession) abortRotationPlan(ctx context.Context, plan *hostRotationPlan) {
	if plan == nil {
		return
	}
	abortSent := false
	if plan.phase != hostRotationNew {
		abortCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		abortSent = s.sendBootstrapEnvelope(abortCtx, s.rotationEnvelope(commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_ABORT, &commonv1.RotationDirective{
			RotationId: plan.id,
			Generation: plan.generation,
		})) == nil
		cancel()
	}
	if cb := s.Request.CallbackServer; cb != nil {
		cb.ClearVerifyTarget(s.sessionID)
		cb.ClearRotationVerifications(plan.id)
		cb.AbortSessionRotation(s.sessionID, plan.generation)
	}
	if abortSent {
		// 确认插件已清除暂存材料并关闭临时监听器；失败时仍清理本地状态并按退避重试。
		waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = s.waitRotationStatus(waitCtx, plan.id, func(_ *commonv1.TransportStatus, rot *commonv1.RotationState) bool {
			if rot == nil {
				return true
			}
			return rot.GetPhase() == commonv1.RotationPhase_ROTATION_PHASE_ABORTED ||
				rot.GetPhase() == commonv1.RotationPhase_ROTATION_PHASE_FAILED
		})
		cancel()
	}
	s.mu.Lock()
	if s.pendingRotation == plan {
		s.pendingRotation = nil
	}
	s.mu.Unlock()
	_ = ctx
}

func (s *ManagedSession) closePlanOldConnections(plan *hostRotationPlan) {
	if plan == nil {
		return
	}
	if plan.oldConn != nil {
		_ = plan.oldConn.Close()
		plan.oldConn = nil
	}
	if plan.oldControlConn != nil {
		_ = plan.oldControlConn.Close()
		plan.oldControlConn = nil
	}
}

// RotateOnce 串行执行一次会话证书轮换（或继续收敛尚未完成的轮换）。
func (s *ManagedSession) RotateOnce(ctx context.Context) error {
	return s.RotateOnceWithStepTimeout(ctx, 0)
}

// RotateOnceWithStepTimeout 以给定单步超时执行一次会话证书轮换（或继续收敛尚未完成的轮换）。
// 激活前失败会发送 rotate_abort 并清理暂存；激活指令发出后只查询/幂等重发收敛，绝不创建第三套材料。
func (s *ManagedSession) RotateOnceWithStepTimeout(ctx context.Context, stepTimeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	step := stepTimeout
	if step <= 0 {
		step = DefaultRotationStepTimeout
	}
	s.rotationMu.Lock()
	defer s.rotationMu.Unlock()

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return ErrSessionStopped
	}
	plan := s.pendingRotation
	s.mu.RUnlock()

	if plan == nil {
		now := s.now()
		var err error
		plan, err = s.buildHostRotationPlan(now)
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.pendingRotation = plan
		s.mu.Unlock()
	}

	if plan.phase == hostRotationNew {
		if plan.newCallbackRoot != nil && s.Request.CallbackServer != nil {
			cb := s.Request.CallbackServer
			if err := cb.StageSessionRotation(s.sessionID, plan.newCallbackRoot.RootPEM(), plan.generation, plan.windowUntil); err != nil {
				s.abortRotationPlan(ctx, plan)
				return err
			}
			cb.RegisterVerifyTarget(s.sessionID, CallbackVerifyTarget{
				RotationID:       plan.id,
				Scope:            storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_PLUGIN_SESSION,
				TargetGeneration: plan.generation,
				WindowUntil:      plan.windowUntil,
			})
		}
		prepareCtx, cancel := context.WithTimeout(ctx, step)
		err := s.sendBootstrapEnvelope(prepareCtx, s.rotationEnvelope(commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_PREPARE, plan.directive))
		cancel()
		if err != nil {
			s.abortRotationPlan(ctx, plan)
			return err
		}
		plan.phase = hostRotationPrepared
	}

	if plan.phase == hostRotationPrepared {
		waitCtx, cancel := context.WithTimeout(ctx, step)
		status, err := s.waitRotationStatus(waitCtx, plan.id, func(_ *commonv1.TransportStatus, rot *commonv1.RotationState) bool {
			if rot == nil {
				return false
			}
			switch rot.GetPhase() {
			case commonv1.RotationPhase_ROTATION_PHASE_STAGED:
				return rot.GetVerifyAddress() != "" && rot.GetMaterialDigest() == plan.digest
			case commonv1.RotationPhase_ROTATION_PHASE_FAILED, commonv1.RotationPhase_ROTATION_PHASE_ABORTED:
				return true
			default:
				return false
			}
		})
		cancel()
		if err != nil {
			s.abortRotationPlan(ctx, plan)
			return err
		}
		rot := rotationStateByID(status, plan.id)
		if rot == nil || rot.GetPhase() != commonv1.RotationPhase_ROTATION_PHASE_STAGED || rot.GetMaterialDigest() != plan.digest {
			s.abortRotationPlan(ctx, plan)
			if rot != nil && rot.GetError() != "" {
				return fmt.Errorf("rotation %q prepare failed: %s", plan.id, rot.GetError())
			}
			return fmt.Errorf("rotation %q did not reach STAGED", plan.id)
		}
		verifyCtx, verifyCancel := context.WithTimeout(ctx, step)
		verifyErr := s.verifyForwardRotation(verifyCtx, plan, rot.GetVerifyAddress())
		verifyCancel()
		if verifyErr == nil {
			cbCtx, cbCancel := context.WithTimeout(ctx, step)
			verifyErr = s.waitCallbackRotationVerified(cbCtx, plan, storagev1.CallbackVerifyScope_CALLBACK_VERIFY_SCOPE_PLUGIN_SESSION)
			cbCancel()
		}
		if verifyErr != nil {
			s.abortRotationPlan(ctx, plan)
			return verifyErr
		}
		// 在通知插件切换新回调客户端证书前先晋升共享监听器暂存根，关闭旧证书到新证书之间的拒写空窗。
		if cb := s.Request.CallbackServer; cb != nil && plan.newCallbackRoot != nil {
			if err := cb.ActivateSessionRotation(s.sessionID, plan.generation); err != nil {
				return err
			}
		}
		plan.phase = hostRotationActivateSent
		actCtx, actCancel := context.WithTimeout(ctx, step)
		err = s.sendBootstrapEnvelope(actCtx, s.rotationEnvelope(commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_ACTIVATE, &commonv1.RotationDirective{
			RotationId: plan.id,
			Generation: plan.generation,
		}))
		actCancel()
		if err != nil {
			// 激活指令发送失败无法确认是否送达：已推进 phase=ActivateSent，下一轮只查询/幂等重发收敛，不发送 abort。
			return err
		}
	}

	if plan.phase == hostRotationActivateSent {
		// 先查询实际状态：仅当插件尚未达到 ACTIVE 时才幂等重发同一轮换，禁止盲目取消或另起一轮。
		queryCtx, queryCancel := context.WithTimeout(ctx, step)
		status, queryErr := s.TransportStatus(queryCtx)
		queryCancel()
		if queryErr != nil {
			return queryErr
		}
		isActive := func(st *commonv1.TransportStatus, rot *commonv1.RotationState) bool {
			return st.GetActiveGeneration() >= plan.generation &&
				rot != nil && rot.GetPhase() == commonv1.RotationPhase_ROTATION_PHASE_ACTIVE
		}
		if !isActive(status, rotationStateByID(status, plan.id)) {
			resendCtx, resendCancel := context.WithTimeout(ctx, step)
			err := s.sendBootstrapEnvelope(resendCtx, s.rotationEnvelope(commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_ACTIVATE, &commonv1.RotationDirective{
				RotationId: plan.id,
				Generation: plan.generation,
			}))
			resendCancel()
			if err != nil {
				return err
			}
			confirmCtx, cancel := context.WithTimeout(ctx, step)
			_, err = s.waitRotationStatus(confirmCtx, plan.id, isActive)
			cancel()
			if err != nil {
				// 激活确认丢失：保持 pending，下一轮继续查询/幂等重发同一轮换。
				return err
			}
		}

		newControlConn, newDataConn, err := s.dialRotatedConnections(ctx, plan, step)
		if err != nil {
			return err
		}
		s.mu.Lock()
		plan.oldControlConn = s.controlConn
		plan.oldConn = s.conn
		plan.oldRoot = s.root
		plan.oldServerLeaf = s.serverLeaf
		plan.oldClientLeaf = s.clientLeaf
		plan.oldCallbackRoot = s.callbackRoot
		s.controlConn = newControlConn
		s.control = commonv1.NewPluginControlClient(newControlConn)
		s.conn = newDataConn
		s.root = plan.newRoot
		s.serverLeaf = plan.newServerLeaf
		s.clientLeaf = plan.newClientLeaf
		s.callbackRoot = plan.newCallbackRoot
		s.activeCertGeneration = plan.generation
		s.mu.Unlock()
		plan.phase = hostRotationActiveConfirmed
		s.notifyConnectionObservers(newDataConn)

		if cb := s.Request.CallbackServer; cb != nil {
			cb.ClearVerifyTarget(s.sessionID)
		}
	}

	if plan.phase == hostRotationActiveConfirmed {
		if drain := s.Request.RotationDrainTimeout; drain > 0 {
			// 已切换新连接承接新业务；等待旧连接存量流排空或达到上限后再退役旧代次。
			timer := time.NewTimer(drain)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		retireCtx, cancel := context.WithTimeout(ctx, step)
		err := s.sendBootstrapEnvelope(retireCtx, s.rotationEnvelope(commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_RETIRE, &commonv1.RotationDirective{
			RotationId: plan.id,
			Generation: plan.generation,
		}))
		cancel()
		if err != nil {
			return err
		}
		retireWaitCtx, retireCancel := context.WithTimeout(ctx, step)
		_, err = s.waitRotationStatus(retireWaitCtx, plan.id, func(_ *commonv1.TransportStatus, rot *commonv1.RotationState) bool {
			return rot != nil && rot.GetPhase() == commonv1.RotationPhase_ROTATION_PHASE_RETIRED
		})
		retireCancel()
		if err != nil {
			return err
		}
		if cb := s.Request.CallbackServer; cb != nil {
			if plan.newCallbackRoot != nil {
				cb.RetireSessionRotation(s.sessionID, plan.generation)
			}
			cb.ClearRotationVerifications(plan.id)
		}
		s.closePlanOldConnections(plan)
		s.mu.Lock()
		if s.pendingRotation == plan {
			s.pendingRotation = nil
		}
		s.mu.Unlock()
	}
	return nil
}
