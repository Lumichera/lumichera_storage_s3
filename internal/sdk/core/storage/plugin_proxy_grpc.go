package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
)

// IsGRPCPluginProxy 报告该代理是否使用托管 gRPC 生成客户端。
func (p *PluginProxyCore) IsGRPCPluginProxy() bool {
	if p == nil {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.grpc != nil
}

// GRPCClient 返回当前生效的生成客户端（非 gRPC 代理返回 nil）。
func (p *PluginProxyCore) GRPCClient() *GRPCPluginClient {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.grpc
}

// UpdateGRPCClient 在实例重建后就地切换新运行代次的客户端并恢复就绪。
// 在代理锁内核验门控状态（已关闭/策略阻断/被取代/离线）与端点、诊断双记录的代次单调性，
// 拒绝过期或并发门控后的重建结果写回。
func (p *PluginProxyCore) UpdateGRPCClient(client *GRPCPluginClient, runtimeGen, bindingGen, authGen uint64) bool {
	if client == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.policyBlocked || p.bindingSuperseded || !p.ready {
		return false
	}
	if authGen < p.endpoint.AuthGeneration || authGen < p.diag.AuthGeneration {
		return false
	}
	if bindingGen < p.endpoint.BindingGeneration || bindingGen < p.diag.BindingGeneration {
		return false
	}
	if runtimeGen < p.endpoint.RuntimeGeneration || runtimeGen < p.diag.RuntimeGeneration {
		return false
	}
	oldClient := p.grpc
	p.grpc = client
	if oldClient != nil && oldClient != client {
		oldClient.RunCleanup()
	}
	p.endpoint.InstanceHandle = client.Handle()
	p.endpoint.RuntimeGeneration = runtimeGen
	p.endpoint.BindingGeneration = bindingGen
	p.endpoint.AuthGeneration = authGen
	if !p.draining {
		p.ready = true
		p.gateErr = nil
		p.diag.ProcessState = ProcessStateReady
		p.diag.BindingState = BindingStateBound
		p.diag.InstanceState = InstanceStateReady
		p.diag.ErrorCode = ""
		p.diag.Message = ""
	}
	p.diag.RuntimeGeneration = runtimeGen
	p.diag.BindingGeneration = bindingGen
	p.diag.AuthGeneration = authGen
	return true
}

// enterGRPC 执行就绪门控与在途登记，并返回受根上下文约束的请求上下文。
func (p *PluginProxyCore) enterGRPC(ctx context.Context) (context.Context, *GRPCPluginClient, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.RLock()
	if err := p.checkGateLocked(); err != nil {
		p.mu.RUnlock()
		return nil, nil, nil, err
	}
	client := p.grpc
	rootCtx := p.rootCtx
	p.inflightMu.Lock()
	p.inflight++
	p.inflightMu.Unlock()
	p.mu.RUnlock()
	if client == nil {
		p.inflightMu.Lock()
		p.inflight--
		if p.inflight == 0 && p.drainWait != nil {
			close(p.drainWait)
			p.drainWait = nil
		}
		p.inflightMu.Unlock()
		return nil, nil, nil, ErrPluginOffline
	}

	reqCtx, cancel := context.WithCancel(ctx)
	stopAfter := context.AfterFunc(rootCtx, cancel)

	var once sync.Once
	release := func() {
		once.Do(func() {
			stopAfter()
			cancel()
			p.inflightMu.Lock()
			p.inflight--
			if p.inflight == 0 && p.drainWait != nil {
				close(p.drainWait)
				p.drainWait = nil
			}
			p.inflightMu.Unlock()
		})
	}
	return reqCtx, client, release, nil
}

// isPreDriverInstanceNotFound 仅当错误确认为"调用驱动前"的句柄缺失时，才允许自动重建并重试一次。
func isPreDriverInstanceNotFound(err error) bool {
	if err == nil || !errors.Is(err, ErrInstanceNotFound) {
		return false
	}
	var we *WireCodedError
	if !errors.As(err, &we) {
		// 无类型化元信息时按保守策略允许一次重试（句柄缺失本身即前置失败）。
		return true
	}
	if we.Stage == commonv1.ExecutionStage_EXECUTION_STAGE_AFTER_DRIVER {
		return false
	}
	return we.Stage == commonv1.ExecutionStage_EXECUTION_STAGE_BEFORE_DRIVER ||
		we.Stage == commonv1.ExecutionStage_EXECUTION_STAGE_UNSPECIFIED
}

// grpcCall 执行一次 gRPC 调用，并在确认句柄失效时按规则去重重建并重试一次。
// replayable 为 false 时不做自动重试（已交付字节的流式写入）。
func (p *PluginProxyCore) grpcCall(ctx context.Context, replayable bool, fn func(ctx context.Context, c *GRPCPluginClient) error) error {
	reqCtx, client, release, err := p.enterGRPC(ctx)
	if err != nil {
		return err
	}
	callErr := fn(reqCtx, client)
	release()
	if callErr == nil || !replayable || !isPreDriverInstanceNotFound(callErr) {
		return callErr
	}
	next, reinitErr := p.reinitGRPCOnce(ctx, client)
	if reinitErr != nil {
		return reinitErr
	}
	reqCtx2, client2, release2, err := p.enterGRPC(ctx)
	if err != nil {
		return err
	}
	defer release2()
	if client2 == nil {
		client2 = next
	}
	return fn(reqCtx2, client2)
}

// reinitGRPCOnce 按会话去重执行一次实例重建。
// 必须使用调用方未取消的 ctx（不能用已 release 的请求上下文），否则重建必然以 Canceled 失败。
func (p *PluginProxyCore) reinitGRPCOnce(ctx context.Context, failed *GRPCPluginClient) (*GRPCPluginClient, error) {
	if p.grpcReinit == nil {
		return nil, ErrInstanceNotFound
	}
	reinitCtx, cancel := p.reinitContext(ctx)
	defer cancel()

	p.reinitMu.Lock()
	p.mu.RLock()
	gateErr := p.checkGateLocked()
	cur := p.grpc
	p.mu.RUnlock()
	if gateErr != nil {
		p.reinitMu.Unlock()
		return nil, gateErr
	}
	if cur != nil && cur != failed {
		p.reinitMu.Unlock()
		return cur, nil
	}
	if p.reinitIn != nil {
		call := p.reinitIn
		p.reinitMu.Unlock()
		select {
		case <-call.done:
			// 并发等待方读取领导协程已发布的客户端与错误，而不是复用失败实例。
			if call.err != nil {
				return nil, call.err
			}
			if call.client != nil {
				return call.client, nil
			}
			p.mu.RLock()
			next := p.grpc
			p.mu.RUnlock()
			if next == nil {
				return nil, ErrPluginOffline
			}
			return next, nil
		case <-reinitCtx.Done():
			return nil, reinitCtx.Err()
		}
	}
	call := &reinitCall{done: make(chan struct{})}
	p.reinitIn = call
	p.reinitMu.Unlock()

	handle := ""
	if failed != nil {
		handle = failed.Handle()
	}
	result, err := p.grpcReinit(reinitCtx, handle, 0)
	var next *GRPCPluginClient
	if err == nil {
		// 先完成发布（或按门控拒绝并释放新句柄），再唤醒并发等待方，
		// 确保等待方读到的 call.client 一定是已发布的客户端。
		if !p.UpdateGRPCClient(result.Client, result.RuntimeGeneration, result.BindingGeneration, result.AuthGeneration) {
			if result.Client != nil {
				relCtx, relCancel := context.WithTimeout(context.Background(), 3*time.Second)
				_ = result.Client.CloseInstance(relCtx)
				relCancel()
				result.Client.RunCleanup()
			}
			if gateErr := p.DeferError(); gateErr != nil {
				err = gateErr
			} else {
				err = ErrClosed
			}
		} else {
			next = result.Client
		}
	}
	call.client = next
	call.err = err
	p.reinitMu.Lock()
	if p.reinitIn == call {
		p.reinitIn = nil
	}
	p.reinitMu.Unlock()
	close(call.done)
	if err != nil {
		return nil, err
	}
	return next, nil
}

// reinitContext 从调用方 ctx 派生重建上下文，同时受根上下文（策略吊销/主服务退出）约束。
func (p *PluginProxyCore) reinitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.RLock()
	rootCtx := p.rootCtx
	p.mu.RUnlock()
	reinitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	if rootCtx == nil {
		return reinitCtx, cancel
	}
	stop := context.AfterFunc(rootCtx, cancel)
	return reinitCtx, func() {
		stop()
		cancel()
	}
}

// grpcPut 写入对象；仅当宿主持有可回绕暂存文件时，句柄失效才去重重建并重试一次。
func (p *PluginProxyCore) grpcPut(ctx context.Context, key string, r io.Reader, size int64, rewind *os.File) error {
	reqCtx, client, release, err := p.enterGRPC(ctx)
	if err != nil {
		return err
	}
	callErr := client.Put(reqCtx, key, r, size)
	release()
	if callErr == nil || rewind == nil || !isPreDriverInstanceNotFound(callErr) {
		return callErr
	}
	if _, seekErr := rewind.Seek(0, io.SeekStart); seekErr != nil {
		return callErr
	}
	if _, reinitErr := p.reinitGRPCOnce(ctx, client); reinitErr != nil {
		return reinitErr
	}
	return p.grpcCall(ctx, false, func(ctx context.Context, c *GRPCPluginClient) error {
		return c.Put(ctx, key, r, size)
	})
}

// grpcGet 读取对象并为调用方保留在途登记，直到 ReadCloser 关闭。
func (p *PluginProxyCore) grpcGet(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	reqCtx, client, release, err := p.enterGRPC(ctx)
	if err != nil {
		return nil, err
	}
	rc, err := client.Get(reqCtx, key, offset, length)
	if err != nil {
		release()
		if !isPreDriverInstanceNotFound(err) {
			return nil, err
		}
		if _, reinitErr := p.reinitGRPCOnce(ctx, client); reinitErr != nil {
			return nil, reinitErr
		}
		reqCtx, client, release, err = p.enterGRPC(ctx)
		if err != nil {
			return nil, err
		}
		rc, err = client.Get(reqCtx, key, offset, length)
		if err != nil {
			release()
			return nil, err
		}
	}
	return &trackedReadCloser{rc: rc, release: release}, nil
}

// CloseGRPCSessionClient 释放生成客户端（有界超时，避免停机无限等待）。
func (p *PluginProxyCore) CloseGRPCSessionClient() error {
	p.mu.Lock()
	client := p.grpc
	p.grpc = nil
	p.mu.Unlock()
	if client == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := client.CloseInstance(ctx)
	client.RunCleanup()
	return err
}

