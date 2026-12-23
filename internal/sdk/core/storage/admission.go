package storage

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
)

// InstanceWriteAdmitter 是跨层注入的实例写入准入钩子（用于删除/换绑驱动实例时与新上传/副本写入并发闭环）。
type InstanceWriteAdmitter func(driverName string) (release func(), err error)

var (
	admitterMu sync.RWMutex
	admitterFn InstanceWriteAdmitter
)

// SetInstanceWriteAdmitter 注入实例写入准入校验（由 main / service/storage 注册）。
func SetInstanceWriteAdmitter(fn InstanceWriteAdmitter) {
	admitterMu.Lock()
	admitterFn = fn
	admitterMu.Unlock()
}

// WriteLease 代表一次已经通过实例写入准入检查的活跃租约。
// 外层业务操作（如后台晋升 streamToTarget）在上传前获取租约并沿用到随后的数据库提交，
// 避免在已准入操作进入模型层提交时被中途启动的换绑/删除排空拦截。
type WriteLease struct {
	driverName string
	active     atomic.Bool
	once       sync.Once
	releaseFn  func()
}

// Covers 报告该租约是否仍然活跃且归属指定驱动实例。
func (l *WriteLease) Covers(driverName string) bool {
	if l == nil || !l.active.Load() {
		return false
	}
	return strings.TrimSpace(driverName) != "" && strings.TrimSpace(driverName) == l.driverName
}

// Release 释放该写入准入租约（幂等），同时使租约失效。
func (l *WriteLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.active.Store(false)
		if l.releaseFn != nil {
			l.releaseFn()
		}
	})
}

// WriteLeaseBinder 由模型层包装器实现，用于将外层已准入租约传递到内部数据库提交路径。
type WriteLeaseBinder interface {
	SetWriteLease(lease *WriteLease)
}

// BindWriteLease 若目标实现了 WriteLeaseBinder，则绑定当前活跃租约。
func BindWriteLease(target any, lease *WriteLease) {
	if lease == nil || target == nil {
		return
	}
	if b, ok := target.(WriteLeaseBinder); ok {
		b.SetWriteLease(lease)
	}
}

type writeLeaseContextKey struct{}

// WithWriteLease 将活跃写入租约写入 ctx，供子调用链中的数据库提交沿用。
func WithWriteLease(ctx context.Context, lease *WriteLease) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if lease == nil {
		return ctx
	}
	return context.WithValue(ctx, writeLeaseContextKey{}, lease)
}

// WriteLeaseFromContext 从 ctx 中取出外层活跃写入租约（不存在时返回 nil）。
func WriteLeaseFromContext(ctx context.Context) *WriteLease {
	if ctx == nil {
		return nil
	}
	lease, _ := ctx.Value(writeLeaseContextKey{}).(*WriteLease)
	return lease
}

// AcquireInstanceWriteLease 获取指定驱动实例的可传递写入准入租约。
func AcquireInstanceWriteLease(driverName string) (*WriteLease, error) {
	trimmed := strings.TrimSpace(driverName)
	admitterMu.RLock()
	fn := admitterFn
	admitterMu.RUnlock()
	if fn == nil || trimmed == "" {
		l := &WriteLease{driverName: trimmed, releaseFn: func() {}}
		l.active.Store(true)
		return l, nil
	}
	release, err := fn(trimmed)
	if err != nil {
		return nil, err
	}
	l := &WriteLease{driverName: trimmed, releaseFn: release}
	l.active.Store(true)
	return l, nil
}

// AcquireInstanceWrite 在创建/更新主存储地址、副本、上传会话或后台晋升前获取实例准入，
// 返回的 release 应持有至数据库事务提交后释放。
func AcquireInstanceWrite(driverName string) (func(), error) {
	lease, err := AcquireInstanceWriteLease(driverName)
	if err != nil {
		return nil, err
	}
	return lease.Release, nil
}

// AcquireInstanceWriteWithLease 若已持有覆盖该驱动的活跃外层租约则直接沿用（不重复受 switching/deleting 拦截），
// 否则按正常路径向准入协调器申请新准入。
func AcquireInstanceWriteWithLease(driverName string, lease *WriteLease) (func(), error) {
	if lease != nil && lease.Covers(driverName) {
		return func() {}, nil
	}
	return AcquireInstanceWrite(driverName)
}
