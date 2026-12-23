package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// 离线基础句柄（不实现任何可选能力接口）
// ---------------------------------------------------------------------------

// OfflinePluginDriver 是已绑定插件实例在冷启动/缺失/停用/不兼容/策略阻断时发布的基础离线句柄。
// 刻意只实现 Storage 与 InstanceStatusProvider，不暴露任何可选能力接口。
type OfflinePluginDriver struct {
	mu       sync.RWMutex
	diag     InstanceDiagnostics
	deferErr error
}

// NewOfflinePluginDriver 构造离线诊断句柄。
func NewOfflinePluginDriver(diag InstanceDiagnostics, deferErr error) *OfflinePluginDriver {
	if deferErr == nil {
		deferErr = ErrPluginOffline
	}
	return &OfflinePluginDriver{
		diag:     diag,
		deferErr: deferErr,
	}
}

// UpdateDiagnostics 原子刷新离线句柄的诊断状态与错误原因。
func (d *OfflinePluginDriver) UpdateDiagnostics(diag InstanceDiagnostics, deferErr error) {
	if deferErr == nil {
		deferErr = ErrPluginOffline
	}
	d.mu.Lock()
	d.diag = diag
	d.deferErr = deferErr
	d.mu.Unlock()
}

func (d *OfflinePluginDriver) Name() string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.diag.DriverType != "" {
		return d.diag.DriverType
	}
	return d.diag.DriverName
}

func (d *OfflinePluginDriver) Caps() Caps { return Caps{} }

func (d *OfflinePluginDriver) InstanceDiagnostics() InstanceDiagnostics {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.diag
}

func (d *OfflinePluginDriver) IsReady() bool { return false }

func (d *OfflinePluginDriver) DeferError() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.opErrLocked()
}

func (d *OfflinePluginDriver) opErrLocked() error {
	if d.diag.Message != "" {
		return fmt.Errorf("%w: %s", d.deferErr, d.diag.Message)
	}
	return fmt.Errorf("%w: driver %q (plugin %q, state=%s)", d.deferErr, d.diag.DriverName, d.diag.PluginID, d.diag.InstanceState)
}

func (d *OfflinePluginDriver) opErr() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.opErrLocked()
}

func (d *OfflinePluginDriver) Health(context.Context) error                             { return d.opErr() }
func (d *OfflinePluginDriver) Put(context.Context, string, io.Reader, int64) error     { return d.opErr() }
func (d *OfflinePluginDriver) Get(context.Context, string, int64, int64) (io.ReadCloser, error) {
	return nil, d.opErr()
}
func (d *OfflinePluginDriver) Stat(context.Context, string) (ObjectInfo, error) {
	return ObjectInfo{}, d.opErr()
}
func (d *OfflinePluginDriver) Exists(context.Context, string) (bool, error) { return false, d.opErr() }
func (d *OfflinePluginDriver) Delete(context.Context, string) error         { return d.opErr() }
func (d *OfflinePluginDriver) Materialize(context.Context, string, string) (string, func(), error) {
	return "", nil, d.opErr()
}
func (d *OfflinePluginDriver) Close() error { return nil }

// ---------------------------------------------------------------------------
// 跨进程托管插件代理核心（PluginProxyCore）
// ---------------------------------------------------------------------------

// PluginSessionEndpoint 描述当前插件运行代次与实例句柄。
type PluginSessionEndpoint struct {
	InstanceHandle    string
	RuntimeGeneration uint64
	BindingGeneration uint64
	AuthGeneration    uint64
}


// PluginProxyConfig 是构造已握手存储插件代理所需的完整不可变能力快照与端点信息。
type PluginProxyConfig struct {
	DriverName        string
	DriverType        string
	PluginID          string
	Endpoint          PluginSessionEndpoint
	Caps              Caps
	Optional          OptionalCapabilities
	MultipartStrategy *UploadStrategy
	FragmentStrategy  *UploadStrategy
	// GRPCClient 非空时该代理走托管 gRPC 连接，不使用回环 HTTP 端点。
	GRPCClient *GRPCPluginClient
	// GRPCReinit 在远端句柄失效时重建实例并返回新客户端与代次。
	GRPCReinit GRPCReinitFunc
}

// GRPCReinitResult 是一次 gRPC 实例重建的结果，携带新客户端与代次用于原子切换。
type GRPCReinitResult struct {
	Client            *GRPCPluginClient
	InstanceHandle    string
	RuntimeGeneration uint64
	BindingGeneration uint64
	AuthGeneration    uint64
}

// GRPCReinitFunc 重建托管 gRPC 实例。
type GRPCReinitFunc func(ctx context.Context, failedHandle string, failedRuntimeGen uint64) (GRPCReinitResult, error)


type reinitCall struct {
	done   chan struct{}
	err    error
	client *GRPCPluginClient
}

// PluginProxyCore 实现跨进程存储代理的全部数据面操作、就绪门控、在途跟踪、排空与去重重初始化。
// 对外暴露的具体 Go 接口集合由 WrapPluginProxy 在构造时按 OptionalCapabilities 静态选定。
type PluginProxyCore struct {
	driverName        string
	driverType        string
	pluginID          string
	caps              Caps
	optional          OptionalCapabilities
	multipartStrategy *UploadStrategy
	fragmentStrategy  *UploadStrategy
	// grpc 非空表示走托管 gRPC 生成客户端。
	grpc       *GRPCPluginClient
	grpcReinit GRPCReinitFunc

	mu                sync.RWMutex
	endpoint          PluginSessionEndpoint
	diag              InstanceDiagnostics
	ready             bool
	draining          bool
	policyBlocked     bool
	bindingSuperseded bool
	closed            bool
	gateErr           error

	// 在途请求追踪与强制取消（策略吊销/主服务关停）。
	rootCtx    context.Context
	rootCancel context.CancelFunc
	inflightMu sync.Mutex
	inflight   int64
	drainWait  chan struct{}

	// 按实例去重的 instance_not_found 重初始化。
	reinitMu sync.Mutex
	reinitIn *reinitCall
}

// NewPluginProxyCore 构造代理核心；应配合 WrapPluginProxy 发布到 Registry。
func NewPluginProxyCore(cfg PluginProxyConfig) *PluginProxyCore {
	var mpStrat, fgStrat *UploadStrategy
	if cfg.MultipartStrategy != nil {
		cp := *cfg.MultipartStrategy
		mpStrat = &cp
	}
	if cfg.FragmentStrategy != nil {
		cp := *cfg.FragmentStrategy
		fgStrat = &cp
	}
	rootCtx, rootCancel := context.WithCancel(context.Background())
	core := &PluginProxyCore{
		driverName:        cfg.DriverName,
		driverType:        cfg.DriverType,
		pluginID:          cfg.PluginID,
		caps:              cfg.Caps,
		optional:          cfg.Optional,
		multipartStrategy: mpStrat,
		fragmentStrategy:  fgStrat,
		grpc:              cfg.GRPCClient,
		grpcReinit:        cfg.GRPCReinit,
		endpoint:          cfg.Endpoint,
		ready:             true,
		rootCtx:           rootCtx,
		rootCancel:        rootCancel,
		diag: InstanceDiagnostics{
			DriverName:        cfg.DriverName,
			DriverType:        cfg.DriverType,
			PluginID:          cfg.PluginID,
			ProcessState:      ProcessStateReady,
			BindingState:      BindingStateBound,
			InstanceState:     InstanceStateReady,
			BackendHealth:     BackendHealthUnknown,
			RuntimeGeneration: cfg.Endpoint.RuntimeGeneration,
			BindingGeneration: cfg.Endpoint.BindingGeneration,
			AuthGeneration:    cfg.Endpoint.AuthGeneration,
		},
	}
	return core
}

// UnwrapPluginProxy 从任意包装后的插件代理实例中取出底层 PluginProxyCore。
func UnwrapPluginProxy(drv Storage) (*PluginProxyCore, bool) {
	if drv == nil {
		return nil, false
	}
	if u, ok := drv.(interface{ proxyCore() *PluginProxyCore }); ok {
		return u.proxyCore(), true
	}
	return nil, false
}

func (p *PluginProxyCore) proxyCore() *PluginProxyCore { return p }

func (p *PluginProxyCore) Name() string {
	if p.driverType != "" {
		return p.driverType
	}
	return p.driverName
}

// Caps 只读本地不可变快照，零 RPC。
func (p *PluginProxyCore) Caps() Caps { return p.caps }

// OptionalCaps 返回握手确认的可选能力快照。
func (p *PluginProxyCore) OptionalCaps() OptionalCapabilities { return p.optional }

// Endpoint 返回当前生效的会话端点快照。
func (p *PluginProxyCore) Endpoint() PluginSessionEndpoint {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.endpoint
}

// MarkBindingSuperseded 在实例绑定代次推进或切换/回滚时使旧绑定代理立即永久失效，
// 防止并发重初始化或迟到推送在代理发布边界恢复已被取代的旧代理。
func (p *PluginProxyCore) MarkBindingSuperseded(bindingGen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ready = false
	p.bindingSuperseded = true
	p.gateErr = ErrClosed
	if bindingGen > p.diag.BindingGeneration {
		p.diag.BindingGeneration = bindingGen
	}
	p.diag.ErrorCode = "binding_superseded"
	p.diag.Message = "storage driver binding superseded"
}

// MarkOffline 将已握手代理标记为暂时离线（保留最后验证的方法集，但由就绪门控拦截新请求）。
func (p *PluginProxyCore) MarkOffline(processState PluginProcessState, bindingState BindingState, instState InstanceState, errCode, msg string, gateErr error) {
	if gateErr == nil {
		gateErr = ErrPluginOffline
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.policyBlocked || p.bindingSuperseded {
		return
	}
	p.ready = false
	p.gateErr = gateErr
	if processState != "" {
		p.diag.ProcessState = processState
	}
	if bindingState != "" {
		p.diag.BindingState = bindingState
	}
	if instState != "" {
		p.diag.InstanceState = instState
	}
	p.diag.ErrorCode = errCode
	p.diag.Message = msg
}

// MarkAuthOffline 按授权代次单调标记代理离线；若已有更新代次的推送/状态已提交，或代理已关闭/阻断/被新绑定取代，则拒绝覆盖并保留现有状态。
func (p *PluginProxyCore) MarkAuthOffline(authGen uint64, processState PluginProcessState, bindingState BindingState, instState InstanceState, errCode, msg string, gateErr error) bool {
	if gateErr == nil {
		gateErr = ErrPluginOffline
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.policyBlocked || p.bindingSuperseded {
		return false
	}
	if authGen < p.endpoint.AuthGeneration || authGen < p.diag.AuthGeneration {
		return false
	}
	p.ready = false
	p.endpoint.AuthGeneration = authGen
	p.diag.AuthGeneration = authGen
	// 若已处于更严重的运行态离线（非 ProcessStateReady），同步失败不再覆盖运行态故障诊断。
	if (errCode == "oauth_sync_failed" || errCode == "oauth_sync_pending") &&
		p.diag.ProcessState != ProcessStateReady && p.diag.ProcessState != ProcessStateNone {
		return true
	}
	p.gateErr = gateErr
	if processState != "" {
		p.diag.ProcessState = processState
	}
	if bindingState != "" {
		p.diag.BindingState = bindingState
	}
	if instState != "" {
		p.diag.InstanceState = instState
	}
	p.diag.ErrorCode = errCode
	p.diag.Message = msg
	return true
}

// MarkPolicyBlocked 立即阻断新流量、取消全部在途请求并标记为策略阻断。
func (p *PluginProxyCore) MarkPolicyBlocked(msg string) {
	p.mu.Lock()
	p.ready = false
	p.policyBlocked = true
	p.gateErr = ErrPluginPolicyBlocked
	p.diag.ProcessState = ProcessStatePolicyBlocked
	p.diag.BindingState = BindingStatePolicyBlocked
	p.diag.InstanceState = InstanceStatePolicyBlocked
	p.diag.ErrorCode = "registry_blocked"
	p.diag.Message = msg
	cancel := p.rootCancel
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// BeginDrain 关停新操作入口并等待所有在途请求（含已打开的响应流）结束，直到完成或 ctx 超时。
// 若超时，调用方应通过 ResumeFromDrain 恢复入口（或执行强制取消）。
func (p *PluginProxyCore) BeginDrain(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.draining = true
	p.diag.BindingState = BindingStateDraining
	p.diag.InstanceState = InstanceStateDraining
	p.mu.Unlock()

	p.inflightMu.Lock()
	if p.inflight == 0 {
		p.inflightMu.Unlock()
		return nil
	}
	waitCh := p.drainWait
	if waitCh == nil {
		waitCh = make(chan struct{})
		p.drainWait = waitCh
	}
	p.inflightMu.Unlock()

	select {
	case <-waitCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ResumeFromDrain 在排空超时回退时重新开放旧句柄入口。
func (p *PluginProxyCore) ResumeFromDrain() {
	p.mu.Lock()
	if !p.closed && !p.policyBlocked {
		p.draining = false
		if p.ready {
			p.diag.BindingState = BindingStateBound
			p.diag.InstanceState = InstanceStateReady
		}
	}
	p.mu.Unlock()
}

// ForceCancel 立即拒绝新请求并取消所有在途请求（用于策略吊销或主服务关停）。
func (p *PluginProxyCore) ForceCancel() {
	p.mu.Lock()
	p.draining = true
	p.ready = false
	cancel := p.rootCancel
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// InflightCount 返回当前在途请求数（含未关闭的响应流）。
func (p *PluginProxyCore) InflightCount() int64 {
	p.inflightMu.Lock()
	defer p.inflightMu.Unlock()
	return p.inflight
}

func (p *PluginProxyCore) InstanceDiagnostics() InstanceDiagnostics {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.diag
}

func (p *PluginProxyCore) IsReady() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.ready && !p.draining && !p.policyBlocked && !p.closed
}

func (p *PluginProxyCore) DeferError() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.checkGateLocked()
}

func (p *PluginProxyCore) checkGateLocked() error {
	if p.closed {
		return ErrClosed
	}
	if p.policyBlocked {
		if p.diag.Message != "" {
			return fmt.Errorf("%w: %s", ErrPluginPolicyBlocked, p.diag.Message)
		}
		return ErrPluginPolicyBlocked
	}
	if p.draining {
		return ErrPluginDraining
	}
	if !p.ready {
		if p.gateErr != nil {
			if p.diag.Message != "" {
				return fmt.Errorf("%w: %s", p.gateErr, p.diag.Message)
			}
			return p.gateErr
		}
		return ErrPluginOffline
	}
	return nil
}

// Close 关闭代理并释放插件侧实例句柄。
func (p *PluginProxyCore) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.ready = false
	cancel := p.rootCancel
	grpcClient := p.grpc
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if grpcClient != nil {
		relCtx, relCancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = grpcClient.CloseInstance(relCtx)
		relCancel()
		grpcClient.RunCleanup()
	}
	return nil
}

type trackedReadCloser struct {
	rc      io.ReadCloser
	release func()
	once    sync.Once
}

func (t *trackedReadCloser) Read(b []byte) (int, error) {
	return t.rc.Read(b)
}

func (t *trackedReadCloser) Close() error {
	err := t.rc.Close()
	t.once.Do(t.release)
	return err
}

// ---------------------------------------------------------------------------
// Storage 核心方法实现
// ---------------------------------------------------------------------------

func (p *PluginProxyCore) Health(ctx context.Context) error {
	var err error
	
	err = p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error { return c.Health(ctx) })

	p.mu.Lock()
	if err == nil {
		p.diag.BackendHealth = BackendHealthHealthy
	} else if !IsDeferrableError(err) {
		p.diag.BackendHealth = BackendHealthUnhealthy
	}
	p.mu.Unlock()
	return err
}

func (p *PluginProxyCore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if r == nil {
		return errors.New("storage: put reader is nil")
	}
	// 未知长度的 Put 由宿主在 storage.TempDir() 暂存、测量并清理，按已知 Content-Length 发流。
	var tmpPath string
	var bodyFile *os.File
	if size < 0 {
		f, err := os.CreateTemp(TempDir(), "plugin-put-*")
		if err != nil {
			return fmt.Errorf("storage: spool unknown-length put: %w", err)
		}
		tmpPath = f.Name()
		defer func() {
			if bodyFile != nil {
				_ = bodyFile.Close()
			}
			_ = os.Remove(tmpPath)
		}()
		n, err := io.Copy(f, r)
		if err != nil {
			_ = f.Close()
			return fmt.Errorf("storage: spool unknown-length put: %w", err)
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			_ = f.Close()
			return fmt.Errorf("storage: seek spooled put: %w", err)
		}
		bodyFile = f
		r = f
		size = n
	}

	
	return p.grpcPut(ctx, key, r, size, bodyFile)

}

func (p *PluginProxyCore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	
	return p.grpcGet(ctx, key, offset, length)

}

func (p *PluginProxyCore) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	
	var info ObjectInfo
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		info, e = c.Stat(ctx, key)
		return e
	})
	return info, err

}

func (p *PluginProxyCore) Exists(ctx context.Context, key string) (bool, error) {
	
	var ok bool
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		ok, e = c.Exists(ctx, key)
		return e
	})
	return ok, err

}

func (p *PluginProxyCore) Delete(ctx context.Context, key string) error {
	
	return p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error { return c.Delete(ctx, key) })

}

func (p *PluginProxyCore) Materialize(ctx context.Context, key string, tmpDir string) (string, func(), error) {
	
	var (
		path string
		fn   func()
	)
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		path, fn, e = c.Materialize(ctx, key, tmpDir)
		return e
	})
	return path, fn, err

}

// ---------------------------------------------------------------------------
// 可选能力方法实现（仅在握手确认后通过静态组合类型暴露给调用方）
// ---------------------------------------------------------------------------

func (p *PluginProxyCore) putStream(ctx context.Context, key string, r io.Reader, size int64) error {
	
	return p.grpcCall(ctx, false, func(ctx context.Context, c *GRPCPluginClient) error { return c.PutStream(ctx, key, r, size) })

}

func (p *PluginProxyCore) multipartPartSize(size int64) int64 {
	if p.multipartStrategy == nil {
		return 0
	}
	return p.multipartStrategy.ComputePartSize(size)
}

func (p *PluginProxyCore) createMultipart(ctx context.Context, key string) (string, error) {
	
	var id string
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		id, e = c.CreateMultipart(ctx, key)
		return e
	})
	return id, err

}

func (p *PluginProxyCore) uploadMultipartPart(ctx context.Context, key, uploadID string, partNumber int64, body io.Reader, size int64) (string, error) {
	
	var etag string
	err := p.grpcCall(ctx, false, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		etag, e = c.UploadMultipartPart(ctx, key, uploadID, partNumber, body, size)
		return e
	})
	return etag, err

}

func (p *PluginProxyCore) listMultipartParts(ctx context.Context, key, uploadID string) ([]UploadPart, error) {
	
	var parts []UploadPart
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		parts, e = c.ListMultipartParts(ctx, key, uploadID)
		return e
	})
	return parts, err

}

func (p *PluginProxyCore) completeMultipart(ctx context.Context, key, uploadID string, parts []UploadPart) error {
	
	return p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		return c.CompleteMultipart(ctx, key, uploadID, parts)
	})

}

func (p *PluginProxyCore) abortMultipart(ctx context.Context, key, uploadID string) error {
	
	return p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		return c.AbortMultipart(ctx, key, uploadID)
	})

}

func (p *PluginProxyCore) fragmentPartSize(size int64) int64 {
	if p.fragmentStrategy == nil {
		return 0
	}
	return p.fragmentStrategy.ComputePartSize(size)
}

func (p *PluginProxyCore) createFragmentSession(ctx context.Context, key string) (string, int64, error) {
	
	var (
		url    string
		expire int64
	)
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		url, expire, e = c.CreateFragmentSession(ctx, key)
		return e
	})
	return url, expire, err

}

func (p *PluginProxyCore) queryFragmentOffset(ctx context.Context, uploadURL string) (int64, int64, error) {
	
	var (
		next   int64
		expire int64
	)
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		next, expire, e = c.QueryFragmentOffset(ctx, uploadURL)
		return e
	})
	return next, expire, err

}

func (p *PluginProxyCore) putFragmentRange(ctx context.Context, uploadURL string, data []byte, start, end, total int64) (bool, int64, error) {
	
	// 区间数据在内存中可安全重复读取：交由 grpcCall 统一处理去重重建与重试一次。
	var (
		done   bool
		expire int64
	)
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		done, expire, e = c.PutFragmentRange(ctx, uploadURL, data, start, end, total)
		return e
	})
	return done, expire, err

}

func (p *PluginProxyCore) abortFragmentSession(ctx context.Context, uploadURL string) error {
	
	return p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		return c.AbortFragmentSession(ctx, uploadURL)
	})

}

func (p *PluginProxyCore) renderThumb(ctx context.Context, key string, width int, format string) (io.ReadCloser, error) {
	
	reqCtx, client, release, err := p.enterGRPC(ctx)
	if err != nil {
		return nil, err
	}
	rc, err := client.RenderThumb(reqCtx, key, width, format)
	if err != nil {
		release()
		// 仅在首帧 header 之前失败且未向调用方交付 ReadCloser 时重建重试一次。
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
		rc, err = client.RenderThumb(reqCtx, key, width, format)
		if err != nil {
			release()
			return nil, err
		}
	}
	return &trackedReadCloser{rc: rc, release: release}, nil

}

func (p *PluginProxyCore) size(ctx context.Context, key string) (int64, error) {
	
	var n int64
	err := p.grpcCall(ctx, true, func(ctx context.Context, c *GRPCPluginClient) error {
		var e error
		n, e = c.Size(ctx, key)
		return e
	})
	return n, err

}

// PushOAuthUpdate 由宿主在用户重新授权或清除 OAuth 时主动通知插件刷新或清空实例内存令牌。
func (p *PluginProxyCore) PushOAuthUpdate(ctx context.Context, req OAuthUpdatePushRequest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.RLock()
	curDiagAuth := p.diag.AuthGeneration
	curDiagBind := p.diag.BindingGeneration
	epAuth := p.endpoint.AuthGeneration
	epBind := p.endpoint.BindingGeneration
	blocked := p.closed || p.policyBlocked || (p.bindingSuperseded && req.Action != "clear")
	client := p.grpc
	rootCtx := p.rootCtx
	p.mu.RUnlock()
	if blocked {
		return ErrClosed
	}
	if req.Action != "clear" && epBind < curDiagBind {
		return ErrClosed
	}
	if req.AuthGeneration < epAuth || req.AuthGeneration < curDiagAuth {
		return nil
	}
	if client == nil {
		return ErrPluginOffline
	}
	// 授权同步期间代理处于离线门控，推送必须绕过就绪门控直达插件，成功后按代次恢复就绪态。
	// 推送上下文需联动根上下文，确保策略阻断/强制取消/关闭时在途 RPC 立即中止。
	pushCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if rootCtx != nil {
		stop := context.AfterFunc(rootCtx, cancel)
		defer stop()
	}
	if err := client.PushOAuthUpdate(pushCtx, req); err != nil {
		return err
	}
	p.restoreAfterOAuthPush(req, epBind)
	return nil
}

// restoreAfterOAuthPush 在推送成功后，仅当端点代次/授权代次仍有效、代理未被取代/关闭/策略阻断/排空，
// 且离线门控确属本授权同步时恢复代理就绪态。
func (p *PluginProxyCore) restoreAfterOAuthPush(req OAuthUpdatePushRequest, bindingGen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.policyBlocked || p.bindingSuperseded {
		return
	}
	bindingCurrent := bindingGen >= p.endpoint.BindingGeneration &&
		bindingGen >= p.diag.BindingGeneration
	authCurrent := req.AuthGeneration >= p.endpoint.AuthGeneration &&
		req.AuthGeneration >= p.diag.AuthGeneration
	if !bindingCurrent || !authCurrent {
		return
	}
	p.endpoint.AuthGeneration = req.AuthGeneration
	p.diag.AuthGeneration = req.AuthGeneration
	isAuthSyncGate := p.ready ||
		p.diag.ErrorCode == "oauth_sync_pending" ||
		p.diag.ErrorCode == "oauth_sync_failed" ||
		p.diag.InstanceState == InstanceStatePendingAuth
	if req.Action == "refresh" &&
		!p.draining &&
		p.diag.ProcessState == ProcessStateReady &&
		isAuthSyncGate {
		p.ready = true
		p.gateErr = nil
		p.diag.ProcessState = ProcessStateReady
		p.diag.BindingState = BindingStateBound
		p.diag.InstanceState = InstanceStateReady
		p.diag.ErrorCode = ""
		p.diag.Message = ""
	}
}

// ---------------------------------------------------------------------------
// 精确 Go 静态接口方法集组合器（按握手确认的 5 项可选能力生成 32 种组合）
// ---------------------------------------------------------------------------

type proxyBase struct{ *PluginProxyCore }
type proxyStream struct{ c *PluginProxyCore }
type proxyMultipart struct{ c *PluginProxyCore }
type proxyFragment struct{ c *PluginProxyCore }
type proxyThumb struct{ c *PluginProxyCore }
type proxySizer struct{ c *PluginProxyCore }

func (w proxyStream) PutStream(ctx context.Context, key string, r io.Reader, size int64) error {
	return w.c.putStream(ctx, key, r, size)
}

func (w proxyMultipart) MultipartPartSize(size int64) int64 { return w.c.multipartPartSize(size) }
func (w proxyMultipart) CreateMultipart(ctx context.Context, key string) (string, error) {
	return w.c.createMultipart(ctx, key)
}
func (w proxyMultipart) UploadMultipartPart(ctx context.Context, key, uploadID string, partNumber int64, body io.Reader, size int64) (string, error) {
	return w.c.uploadMultipartPart(ctx, key, uploadID, partNumber, body, size)
}
func (w proxyMultipart) ListMultipartParts(ctx context.Context, key, uploadID string) ([]UploadPart, error) {
	return w.c.listMultipartParts(ctx, key, uploadID)
}
func (w proxyMultipart) CompleteMultipart(ctx context.Context, key, uploadID string, parts []UploadPart) error {
	return w.c.completeMultipart(ctx, key, uploadID, parts)
}
func (w proxyMultipart) AbortMultipart(ctx context.Context, key, uploadID string) error {
	return w.c.abortMultipart(ctx, key, uploadID)
}

func (w proxyFragment) FragmentPartSize(size int64) int64 { return w.c.fragmentPartSize(size) }
func (w proxyFragment) CreateFragmentSession(ctx context.Context, key string) (string, int64, error) {
	return w.c.createFragmentSession(ctx, key)
}
func (w proxyFragment) QueryFragmentOffset(ctx context.Context, uploadURL string) (int64, int64, error) {
	return w.c.queryFragmentOffset(ctx, uploadURL)
}
func (w proxyFragment) PutFragmentRange(ctx context.Context, uploadURL string, data []byte, start, end, total int64) (bool, int64, error) {
	return w.c.putFragmentRange(ctx, uploadURL, data, start, end, total)
}
func (w proxyFragment) AbortFragmentSession(ctx context.Context, uploadURL string) error {
	return w.c.abortFragmentSession(ctx, uploadURL)
}

func (w proxyThumb) RenderThumb(ctx context.Context, key string, width int, format string) (io.ReadCloser, error) {
	return w.c.renderThumb(ctx, key, width, format)
}

func (w proxySizer) Size(ctx context.Context, key string) (int64, error) {
	return w.c.size(ctx, key)
}

// WrapPluginProxy 根据握手确认的可选能力集合，构造具有精确 Go 静态方法集的代理对象。
func WrapPluginProxy(c *PluginProxyCore) Storage {
	b := proxyBase{c}
	s := proxyStream{c}
	m := proxyMultipart{c}
	f := proxyFragment{c}
	t := proxyThumb{c}
	z := proxySizer{c}

	mask := 0
	if c.optional.StreamPutter {
		mask |= 1
	}
	if c.optional.MultipartUploader {
		mask |= 2
	}
	if c.optional.FragmentUploader {
		mask |= 4
	}
	if c.optional.ThumbRenderer {
		mask |= 8
	}
	if c.optional.Sizer {
		mask |= 16
	}

	switch mask {
	case 0:
		return struct{ proxyBase }{b}
	case 1:
		return struct{ proxyBase; proxyStream }{b, s}
	case 2:
		return struct{ proxyBase; proxyMultipart }{b, m}
	case 3:
		return struct{ proxyBase; proxyStream; proxyMultipart }{b, s, m}
	case 4:
		return struct{ proxyBase; proxyFragment }{b, f}
	case 5:
		return struct{ proxyBase; proxyStream; proxyFragment }{b, s, f}
	case 6:
		return struct{ proxyBase; proxyMultipart; proxyFragment }{b, m, f}
	case 7:
		return struct{ proxyBase; proxyStream; proxyMultipart; proxyFragment }{b, s, m, f}
	case 8:
		return struct{ proxyBase; proxyThumb }{b, t}
	case 9:
		return struct{ proxyBase; proxyStream; proxyThumb }{b, s, t}
	case 10:
		return struct{ proxyBase; proxyMultipart; proxyThumb }{b, m, t}
	case 11:
		return struct{ proxyBase; proxyStream; proxyMultipart; proxyThumb }{b, s, m, t}
	case 12:
		return struct{ proxyBase; proxyFragment; proxyThumb }{b, f, t}
	case 13:
		return struct{ proxyBase; proxyStream; proxyFragment; proxyThumb }{b, s, f, t}
	case 14:
		return struct{ proxyBase; proxyMultipart; proxyFragment; proxyThumb }{b, m, f, t}
	case 15:
		return struct{ proxyBase; proxyStream; proxyMultipart; proxyFragment; proxyThumb }{b, s, m, f, t}
	case 16:
		return struct{ proxyBase; proxySizer }{b, z}
	case 17:
		return struct{ proxyBase; proxyStream; proxySizer }{b, s, z}
	case 18:
		return struct{ proxyBase; proxyMultipart; proxySizer }{b, m, z}
	case 19:
		return struct{ proxyBase; proxyStream; proxyMultipart; proxySizer }{b, s, m, z}
	case 20:
		return struct{ proxyBase; proxyFragment; proxySizer }{b, f, z}
	case 21:
		return struct{ proxyBase; proxyStream; proxyFragment; proxySizer }{b, s, f, z}
	case 22:
		return struct{ proxyBase; proxyMultipart; proxyFragment; proxySizer }{b, m, f, z}
	case 23:
		return struct{ proxyBase; proxyStream; proxyMultipart; proxyFragment; proxySizer }{b, s, m, f, z}
	case 24:
		return struct{ proxyBase; proxyThumb; proxySizer }{b, t, z}
	case 25:
		return struct{ proxyBase; proxyStream; proxyThumb; proxySizer }{b, s, t, z}
	case 26:
		return struct{ proxyBase; proxyMultipart; proxyThumb; proxySizer }{b, m, t, z}
	case 27:
		return struct{ proxyBase; proxyStream; proxyMultipart; proxyThumb; proxySizer }{b, s, m, t, z}
	case 28:
		return struct{ proxyBase; proxyFragment; proxyThumb; proxySizer }{b, f, t, z}
	case 29:
		return struct{ proxyBase; proxyStream; proxyFragment; proxyThumb; proxySizer }{b, s, f, t, z}
	case 30:
		return struct{ proxyBase; proxyMultipart; proxyFragment; proxyThumb; proxySizer }{b, m, f, t, z}
	default: // 31
		return struct{ proxyBase; proxyStream; proxyMultipart; proxyFragment; proxyThumb; proxySizer }{b, s, m, f, t, z}
	}
}
