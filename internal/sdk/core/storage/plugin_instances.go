package storage

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// pluginInstanceStore 是插件进程内与传输无关的实例表。
// gRPC 服务端与旧的 HTTP 处理器共用同一张表，避免两套生命周期语义。
type pluginInstanceStore struct {
	mu        sync.RWMutex
	instances map[string]*pluginServerInstance
	closed    bool
	stopCh    chan struct{}
	stopOnce  sync.Once
}

func newPluginInstanceStore() *pluginInstanceStore {
	return &pluginInstanceStore{
		instances: make(map[string]*pluginServerInstance),
		stopCh:    make(chan struct{}),
	}
}

// Close 停止 TTL 回收协程并释放全部实例。
func (s *pluginInstanceStore) Close() {
	s.stopOnce.Do(func() { close(s.stopCh) })
	s.mu.Lock()
	s.closed = true
	insts := s.instances
	s.instances = make(map[string]*pluginServerInstance)
	s.mu.Unlock()
	for _, inst := range insts {
		_ = closeDriver(inst.driver)
	}
}

func (s *pluginInstanceStore) reapLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case now := <-ticker.C:
			s.reapExpired(now)
		}
	}
}

func (s *pluginInstanceStore) reapExpired(now time.Time) {
	var expired []*pluginServerInstance
	s.mu.Lock()
	for handle, inst := range s.instances {
		if inst.ephemeral && !inst.expiresAt.IsZero() && now.After(inst.expiresAt) {
			expired = append(expired, inst)
			delete(s.instances, handle)
		}
	}
	s.mu.Unlock()
	for _, inst := range expired {
		_ = closeDriver(inst.driver)
	}
}

// InstanceCount 返回当前持有的实例数量（用于测试验证释放与 TTL 回收）。
func (s *pluginInstanceStore) InstanceCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.instances)
}

// Get 返回仍有效的实例；过期临时实例会被删除并视为不存在。
func (s *pluginInstanceStore) Get(handle string) (*pluginServerInstance, bool) {
	s.mu.RLock()
	inst, ok := s.instances[handle]
	s.mu.RUnlock()
	if !ok {
		return nil, false
	}
	if inst.ephemeral && !inst.expiresAt.IsZero() && time.Now().After(inst.expiresAt) {
		s.Delete(handle)
		return nil, false
	}
	return inst, true
}

// Peek 返回实例但不做过期检查（内部只读路径使用）。
func (s *pluginInstanceStore) Peek(handle string) (*pluginServerInstance, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	inst, ok := s.instances[handle]
	return inst, ok
}

// Delete 删除并关闭实例；未知句柄视为成功。
func (s *pluginInstanceStore) Delete(handle string) {
	s.mu.Lock()
	inst, ok := s.instances[handle]
	if ok {
		delete(s.instances, handle)
	}
	s.mu.Unlock()
	if ok {
		_ = closeDriver(inst.driver)
	}
}

// InsertOrExisting 插入实例；若同句柄已存在则返回既有实例并关闭新驱动（created=false）。
func (s *pluginInstanceStore) InsertOrExisting(inst *pluginServerInstance) (*pluginServerInstance, bool, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = closeDriver(inst.driver)
		return nil, false, ErrClosed
	}
	if existing, dup := s.instances[inst.handle]; dup {
		s.mu.Unlock()
		_ = closeDriver(inst.driver)
		return existing, false, nil
	}
	s.instances[inst.handle] = inst
	s.mu.Unlock()
	return inst, true, nil
}

// IsClosed 报告实例表是否已进入关闭状态。
func (s *pluginInstanceStore) IsClosed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

// buildInstance 按初始化请求构建实例（不插入表）。
func buildInstance(req InstanceInitRequest, builders map[string]PluginDriverBuilder) (*pluginServerInstance, error) {
	req.Handle = strings.TrimSpace(req.Handle)
	req.DriverType = strings.ToLower(strings.TrimSpace(req.DriverType))
	if req.Handle == "" || req.DriverType == "" {
		return nil, fmt.Errorf("%w: instance_handle and driver_type are required", ErrInvalidRequest)
	}
	builder, ok := builders[req.DriverType]
	if !ok {
		return nil, fmt.Errorf("%w: driver type %q not supported", ErrUnsupported, req.DriverType)
	}
	built, err := builder(req)
	if err != nil {
		return nil, err
	}
	inst := &pluginServerInstance{
		handle:            req.Handle,
		driverName:        req.DriverName,
		driverType:        req.DriverType,
		driver:            built.Driver,
		caps:              built.Driver.Caps(),
		optional:          detectOptionalCapabilities(built),
		multipartStrategy: built.MultipartStrategy,
		fragmentStrategy:  built.FragmentStrategy,
		lease:             req.OAuthCallback,
		ephemeral:         req.Ephemeral,
	}
	if req.Ephemeral {
		ttl := req.TTLSeconds
		if ttl <= 0 {
			ttl = 60
		}
		inst.expiresAt = time.Now().Add(time.Duration(ttl) * time.Second)
	}
	return inst, nil
}

// ErrInvalidRequest 表示插件请求参数不完整。
var ErrInvalidRequest = errors.New("storage plugin: invalid request")

// instanceInitResponse 由实例构建响应快照（句柄、能力、策略），避免并发构造多余副本。
func instanceInitResponse(inst *pluginServerInstance) InstanceInitResponse {
	return InstanceInitResponse{
		Handle:            inst.handle,
		DriverType:        inst.driverType,
		Caps:              inst.caps,
		Optional:          inst.optional,
		MultipartStrategy: inst.multipartStrategy,
		FragmentStrategy:  inst.fragmentStrategy,
	}
}
