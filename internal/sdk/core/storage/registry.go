package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"
)

// DriverTypeLocal 是内置本地驱动类型名，也是所有路由的最终兜底。
const DriverTypeLocal = "local"

// defaultRetireGrace 是旧驱动被替换后延迟释放的宽限时间。
//
// 配置热切换时可能有请求正在使用旧驱动（尤其是长时间的下载 / 转码），
// 立即释放会导致在途请求失败，因此旧驱动先进入 retired 列表，
// 超过宽限期后才真正释放。
const defaultRetireGrace = 10 * time.Minute

// Options 是构建单个驱动所需的已解析配置。
type Options struct {
	// Type 驱动类型，对应 RegisterDriver 注册的类型名或存储插件支持的驱动类型。
	Type string
	// Root 根位置：本地驱动的根目录、对象存储的前缀、WebDAV 的基路径等。
	// 为空表示直通（key 原样使用）。
	Root string
	// PluginID 可选：显式绑定的托管存储扩展插件 ID。为空表示使用内置/静态驱动。
	PluginID string
	// Settings 驱动私有配置（密钥、region、bucket 等）。
	Settings map[string]any
	// TokenPersister 在驱动自行刷新 OAuth 令牌后接收新令牌。
	//
	// 只有需要委托授权的驱动（OneDrive / Google Drive）会用到它；其余驱动忽略。
	// 留空表示刷新结果只在进程内生效、不写回配置。
	TokenPersister TokenPersister
}

// PluginDriverOpener 由上层编排层注入，用于为绑定了 PluginID 的驱动实例装配代理或离线诊断句柄。
type PluginDriverOpener func(name string, opts Options) (Storage, error)

// PluginReloadLifecycle 定义 Registry.Reload 的两阶段提交/回滚回调：
// 候选驱动创建期间仅在编排层暂存而不提前发布或切换 OAuth 租约，待全部校验通过后与 Registry 快照在同一提交边界原子生效；
// 重载中途失败时回滚候选并保留原有发布映射与有效租约。
type PluginReloadLifecycle struct {
	Begin  func(r *Registry)
	Commit func(r *Registry, created map[string]Storage, apply func(finalDrivers map[string]Storage))
	Abort  func(r *Registry, created map[string]Storage)
}

// DriverFactory 按给定配置创建一个驱动实例。
type DriverFactory func(name string, opts Options) (Storage, error)

var (
	factoryLock           sync.RWMutex
	factories             = make(map[string]DriverFactory)
	capsByType            = make(map[string]Caps, 8)
	pluginDriverOpener    PluginDriverOpener
	pluginReloadLifecycle PluginReloadLifecycle
)

// SetPluginDriverOpener 注入存储插件实例装配器（由 main / 编排层注册，避免 core/storage 反向依赖 core/app）。
func SetPluginDriverOpener(opener PluginDriverOpener) {
	factoryLock.Lock()
	pluginDriverOpener = opener
	factoryLock.Unlock()
}

// SetPluginReloadLifecycle 注入两阶段重载协调回调，使注册表切换、编排器发布映射与 OAuth 租约在同一提交边界生效。
func SetPluginReloadLifecycle(lifecycle PluginReloadLifecycle) {
	factoryLock.Lock()
	pluginReloadLifecycle = lifecycle
	factoryLock.Unlock()
}

func currentPluginDriverOpener() PluginDriverOpener {
	factoryLock.RLock()
	defer factoryLock.RUnlock()
	return pluginDriverOpener
}

func currentPluginReloadLifecycle() PluginReloadLifecycle {
	factoryLock.RLock()
	defer factoryLock.RUnlock()
	return pluginReloadLifecycle
}

// RegisterDriver 注册一种驱动类型。
//
// 重复注册会覆盖旧工厂，便于测试注入；通常在驱动包的 init 中调用。
func RegisterDriver(driverType string, factory DriverFactory) {
	if driverType == "" || factory == nil {
		return
	}
	factoryLock.Lock()
	factories[driverType] = factory
	factoryLock.Unlock()
}

// RegisterDriverCaps 登记某种驱动类型的静态能力集合。
//
// 与 RegisterDriver 配套使用：驱动的 Caps() 应当返回这里登记的同一份值。
// 存在的意义是让管理端在不构造实例的情况下展示能力矩阵 ——
// s3 缺 bucket、webdav 缺 base_url 时构造函数会直接失败，
// 但「这种类型支持什么」与「这份配置是否可用」是两个问题。
func RegisterDriverCaps(driverType string, caps Caps) {
	driverType = strings.TrimSpace(driverType)
	if driverType == "" {
		return
	}
	factoryLock.Lock()
	if capsByType == nil {
		capsByType = make(map[string]Caps, 8)
	}
	capsByType[driverType] = caps
	factoryLock.Unlock()
}

// DriverCapsOf 查询某种驱动类型的静态能力集合。
//
// 未登记时返回 false；调用方应据此展示「能力未知」而不是猜一个默认值。
func DriverCapsOf(driverType string) (Caps, bool) {
	driverType = strings.TrimSpace(driverType)
	if driverType == "" {
		return Caps{}, false
	}
	if driverType == DriverTypeLocal {
		return LocalCaps, true
	}
	factoryLock.RLock()
	defer factoryLock.RUnlock()
	caps, ok := capsByType[driverType]
	return caps, ok
}

// DriverFactoryOf 查询已注册的驱动工厂。
func DriverFactoryOf(driverType string) (DriverFactory, bool) {
	factoryLock.RLock()
	defer factoryLock.RUnlock()
	f, ok := factories[driverType]
	return f, ok
}

// RegisteredDriverTypes 返回已注册的驱动类型（已排序，便于展示与测试）。
func RegisteredDriverTypes() []string {
	factoryLock.RLock()
	defer factoryLock.RUnlock()
	types := make([]string, 0, len(factories))
	for t := range factories {
		types = append(types, t)
	}
	sort.Strings(types)
	return types
}

// factoryFor 查询驱动工厂。
//
// 内置 local 驱动直接实现于本包（避免 storage → driver/local → storage 的循环导入），
// 因此即使调用方忘记引入本地驱动包，local 也始终可用。
func factoryFor(driverType string) (DriverFactory, bool) {
	if f, ok := DriverFactoryOf(driverType); ok {
		return f, true
	}
	if driverType == DriverTypeLocal {
		return newLocalDriver, true
	}
	return nil, false
}

// RegistryConfig 描述驱动与路由配置。
type RegistryConfig struct {
	// Fallback 是未匹配到路由时使用的驱动名；为空时用 "local"。
	Fallback string
	// Routes 按用途指定驱动名；未指定的用途回退到 Fallback。
	Routes map[Usage]string
	// Targets 按用途指定多个写入目标，第一个为主驱动。
	//
	// 只有 blob 这类「整份对象复制」的用途才适合多目标；未在 Targets 中出现的
	// 用途按 Routes / Fallback 解析成单目标。每项都会去重并保序。
	Targets map[Usage][]string
	// Drivers 驱动名到配置的映射。
	Drivers map[string]Options
}

// RouteFor 返回某个用途解析后的主驱动名。
func (c RegistryConfig) RouteFor(u Usage) string {
	if targets := c.targetsFor(u); len(targets) > 0 {
		return targets[0]
	}
	name := c.Fallback
	if name == "" {
		name = DriverTypeLocal
	}
	if routed, ok := c.Routes[u]; ok && routed != "" {
		return routed
	}
	return name
}

// TargetsFor 返回某个用途的全部写入目标，第一项为主驱动。
//
// 配置了 Targets 时以它为准；否则退化为 Routes / Fallback 的单目标。
func (c RegistryConfig) TargetsFor(u Usage) []string {
	return c.targetsFor(u)
}

// targetsFor 是 TargetsFor 的内部实现，允许返回 nil 表示「没有显式配置」。
func (c RegistryConfig) targetsFor(u Usage) []string {
	if list := cleanTargets(c.Targets[u]); len(list) > 0 {
		return list
	}
	if routed := cleanTargets([]string{c.Routes[u]}); len(routed) > 0 {
		return routed
	}
	return nil
}

// cleanTargets 去掉空白项与重复项，保持原有顺序。
func cleanTargets(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, name := range in {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

// DriverNames 返回配置中声明的驱动名（已排序）。
func (c RegistryConfig) DriverNames() []string {
	names := make([]string, 0, len(c.Drivers))
	for name := range c.Drivers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

type retiredDriver struct {
	name     string
	driver   Storage
	retiredA time.Time
}

// Registry 是多驱动的容器与路由门面。
//
// 所有读写都通过 RWMutex 保护，配置热切换（Reload）对在途请求是安全的：
// 切换瞬间旧驱动仍在 retired 列表中存活，直到超过宽限期才释放。
type Registry struct {
	reloadMu sync.Mutex
	mu       sync.RWMutex
	grace    time.Duration

	drivers  map[string]Storage
	routes   map[Usage]string
	targets  map[Usage][]string
	fallback string
	retired  []retiredDriver
}

// NewRegistry 创建一个注册表，并立即装配默认（全 local 直通）配置。
func NewRegistry() *Registry {
	r := &Registry{
		grace:   defaultRetireGrace,
		drivers: make(map[string]Storage),
		routes:  make(map[Usage]string),
		targets: make(map[Usage][]string),
	}
	if err := r.Reload(RegistryConfig{}); err != nil {
		// 内置 local 驱动装配失败属于编程错误（未注册工厂），
		// 此处保留空表，后续 Get 会返回可诊断的错误而不是 panic。
		_ = err
	}
	return r
}

// SetRetireGrace 调整旧驱动的释放宽限期，主要用于测试。
func (r *Registry) SetRetireGrace(d time.Duration) {
	r.mu.Lock()
	r.grace = d
	r.mu.Unlock()
}

// Reload 按配置重建驱动表并切换路由。
//
// 保证：
//   - 配置中出现的每个驱动都先成功创建，才整体切换；任一失败则保持原状不变；
//   - local 驱动始终可用，作为最终兜底，避免配置写错导致服务完全不可用。
func (r *Registry) Reload(cfg RegistryConfig) error {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	opts := make(map[string]Options, len(cfg.Drivers)+1)
	for name, driverOpts := range cfg.Drivers {
		opts[name] = driverOpts
	}
	if _, ok := opts[DriverTypeLocal]; !ok {
		opts[DriverTypeLocal] = Options{Type: DriverTypeLocal}
	}

	reloadHooks := currentPluginReloadLifecycle()
	if reloadHooks.Begin != nil {
		reloadHooks.Begin(r)
	}
	committed := false
	created := make(map[string]Storage, len(opts))
	defer func() {
		if !committed && reloadHooks.Abort != nil {
			reloadHooks.Abort(r, created)
		}
	}()

	// 先在锁外完成创建，避免耗时的初始化（网络探测、连接池）阻塞在读路径上。
	// 结构错误（未知静态类型、路由目标未声明、配置非法）整体拒绝并保留旧表；
	// 已保存绑定到 plugin_id 的实例在插件未就绪/缺失/故障时发布离线诊断句柄，保留路由且不影响其余实例与 local。
	opener := currentPluginDriverOpener()
	for _, name := range sortedOptions(opts) {
		driverOpts := opts[name]
		driverType := strings.TrimSpace(driverOpts.Type)
		if driverType == "" {
			driverType = name
		}
		pluginID := strings.TrimSpace(driverOpts.PluginID)
		if pluginID != "" {
			if driverType == DriverTypeLocal {
				return fmt.Errorf("storage: built-in local driver %q cannot bind plugin %q", name, pluginID)
			}
			if strings.EqualFold(driverType, "webdav") {
				if _, isLocal := ResolveWebDAVLocalRoot(driverOpts); isLocal {
					return fmt.Errorf("storage: local-path webdav driver %q cannot bind remote plugin %q", name, pluginID)
				}
			}
			var driver Storage
			var err error
			if opener != nil {
				driver, err = opener(name, driverOpts)
			} else {
				driver = NewOfflinePluginDriver(InstanceDiagnostics{
					DriverName:    name,
					DriverType:    driverType,
					PluginID:      pluginID,
					ProcessState:  ProcessStateStopped,
					BindingState:  BindingStateBound,
					InstanceState: InstanceStateOffline,
					BackendHealth: BackendHealthUnknown,
					ErrorCode:     "plugin_runtime_uninitialized",
					Message:       fmt.Sprintf("storage plugin %q runtime is not initialized", pluginID),
				}, ErrPluginOffline)
			}
			if err != nil {
				return fmt.Errorf("storage: open plugin driver %q (type %s, plugin %s) failed: %w", name, driverType, pluginID, err)
			}
			if driver == nil {
				driver = NewOfflinePluginDriver(InstanceDiagnostics{
					DriverName:    name,
					DriverType:    driverType,
					PluginID:      pluginID,
					ProcessState:  ProcessStateStopped,
					BindingState:  BindingStateBound,
					InstanceState: InstanceStateOffline,
					BackendHealth: BackendHealthUnknown,
					ErrorCode:     "plugin_offline",
					Message:       fmt.Sprintf("storage plugin %q is offline", pluginID),
				}, ErrPluginOffline)
			}
			created[name] = driver
			continue
		}

		// WebDAV 本地目录模式由宿主直接适配为内置 localDriver，即使未导入静态 webdav 驱动包也长期可用。
		if strings.EqualFold(driverType, "webdav") {
			if localDrv, isLocal, err := NewWebDAVLocalDriver(name, driverOpts); isLocal {
				if err != nil {
					return fmt.Errorf("storage: open local webdav driver %q failed: %w", name, err)
				}
				created[name] = localDrv
				continue
			}
		}

		factory, ok := factoryFor(driverType)
		if !ok {
			// 无静态工厂且未显式绑定 PluginID 的插件类型：由编排层解析唯一提供者或发布单实例离线诊断，
			// 不拖垮 local 与其他健康驱动，也不使整表热重载失败。
			if opener != nil && !strings.EqualFold(driverType, DriverTypeLocal) {
				driver, err := opener(name, driverOpts)
				if err == nil && driver != nil {
					created[name] = driver
					continue
				}
				if err != nil && !errors.Is(err, ErrPluginOffline) {
					return fmt.Errorf("storage: open plugin driver %q (type %s) failed: %w", name, driverType, err)
				}
			}
			return fmt.Errorf("storage: driver %q has unknown type %q (registered: %v)",
				name, driverType, RegisteredDriverTypes())
		}
		driver, err := factory(name, driverOpts)
		if err != nil {
			return fmt.Errorf("storage: open driver %q (type %s) failed: %w", name, driverType, err)
		}
		created[name] = driver
	}

	fallback := cfg.Fallback
	if fallback == "" {
		fallback = DriverTypeLocal
	}
	if _, ok := created[fallback]; !ok {
		// 兜底驱动不存在时退回 local，并明确报错让配置问题可见。
		return fmt.Errorf("storage: fallback driver %q is not configured", fallback)
	}

	routes := make(map[Usage]string, len(AllUsages()))
	targets := make(map[Usage][]string, len(AllUsages()))
	for _, u := range AllUsages() {
		list := cfg.TargetsFor(u)
		if len(list) == 0 {
			// 没有显式目标时退化为单驱动，与改造前一致。
			list = []string{cfg.RouteFor(u)}
		}
		for _, target := range list {
			if _, ok := created[target]; !ok {
				return fmt.Errorf("storage: usage %q is routed to unconfigured driver %q", u, target)
			}
		}
		targets[u] = list
		routes[u] = list[0]
	}

	applySwap := func(finalDrivers map[string]Storage) {
		r.mu.Lock()
		now := time.Now()
		for name, driver := range r.drivers {
			if isDriverReferencedIn(driver, finalDrivers) {
				continue
			}
			r.retired = append(r.retired, retiredDriver{name: name, driver: driver, retiredA: now})
		}
		r.drivers = finalDrivers
		r.routes = routes
		r.targets = targets
		r.fallback = fallback
		r.sweepRetiredLocked(now)
		r.mu.Unlock()
	}
	if reloadHooks.Commit != nil {
		reloadHooks.Commit(r, created, applySwap)
	} else {
		applySwap(created)
	}
	committed = true

	return nil
}

// Get 返回某个用途应使用的驱动。
//
// 永远不会返回 nil：任何路由缺失都会兜底到 local（或注册表为空时返回错误驱动）。
func (r *Registry) Get(u Usage) Storage {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if name, ok := r.routes[u]; ok {
		if driver, ok := r.drivers[name]; ok {
			return driver
		}
	}
	if driver, ok := r.drivers[r.fallback]; ok {
		return driver
	}
	if driver, ok := r.drivers[DriverTypeLocal]; ok {
		return driver
	}
	return unavailable{u: u}
}

// SwapDriver 原子替换注册表中单个已声明驱动实例（用于插件握手就绪、能力变更或单实例重装配），
// 不触发全量重载，旧实例按退休宽限期回收。实例未声明时返回 false。
func (r *Registry) SwapDriver(name string, next Storage) (Storage, bool) {
	if next == nil {
		return nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old, ok := r.drivers[name]
	if !ok {
		return nil, false
	}
	if sameDriverInstance(old, next) {
		return old, true
	}
	now := time.Now()
	r.drivers[name] = next
	if !isDriverReferencedIn(old, r.drivers) {
		r.retired = append(r.retired, retiredDriver{name: name, driver: old, retiredA: now})
	}
	r.sweepRetiredLocked(now)
	return old, true
}

// SwapDriverCAS 仅当注册表中当前发布的实例与 expected 完全一致时才原子替换为 next，
// 防止迟到的后台对账握手结果覆盖刚刚完成的换绑、回滚或并发重载。
func (r *Registry) SwapDriverCAS(name string, expected, next Storage) (Storage, bool) {
	if next == nil {
		return nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old, ok := r.drivers[name]
	if !ok || !sameDriverInstance(old, expected) {
		return old, false
	}
	if sameDriverInstance(old, next) {
		return old, true
	}
	now := time.Now()
	r.drivers[name] = next
	if !isDriverReferencedIn(old, r.drivers) {
		r.retired = append(r.retired, retiredDriver{name: name, driver: old, retiredA: now})
	}
	r.sweepRetiredLocked(now)
	return old, true
}

// InstanceDiagnostics 返回单个驱动实例的四维运行态诊断（静态驱动返回 ready 视图）。
func (r *Registry) InstanceDiagnostics(name string) (InstanceDiagnostics, bool) {
	driver, ok := r.Driver(name)
	if !ok || driver == nil {
		return InstanceDiagnostics{}, false
	}
	if sp, ok := driver.(InstanceStatusProvider); ok {
		return sp.InstanceDiagnostics(), true
	}
	return InstanceDiagnostics{
		DriverName:    name,
		DriverType:    driver.Name(),
		BindingState:  BindingStateStatic,
		InstanceState: InstanceStateReady,
		BackendHealth: BackendHealthUnknown,
	}, true
}

// Driver 按名字返回驱动。
func (r *Registry) Driver(name string) (Storage, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	driver, ok := r.drivers[name]
	return driver, ok
}

// DriverName 返回某个用途实际使用的驱动名。
func (r *Registry) DriverName(u Usage) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if name, ok := r.routes[u]; ok {
		return name
	}
	return r.fallback
}

// Routes 返回当前路由表的拷贝。
func (r *Registry) Routes() map[Usage]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[Usage]string, len(r.routes))
	for u, name := range r.routes {
		out[u] = name
	}
	return out
}

// Targets 返回某个用途的全部写入目标驱动名（第一项为主驱动）。
//
// 未配置该用途时退回单元素列表，保证调用方无需判断长度；
// 注册表为空时返回 nil。
func (r *Registry) Targets(u Usage) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if list, ok := r.targets[u]; ok && len(list) > 0 {
		out := make([]string, len(list))
		copy(out, list)
		return out
	}
	if name, ok := r.routes[u]; ok && name != "" {
		return []string{name}
	}
	if r.fallback != "" {
		return []string{r.fallback}
	}
	return nil
}

// TargetDrivers 返回某个用途的全部写入目标驱动实例（第一项为主驱动）。
//
// 只返回注册表中真实存在的驱动；配置缺驱动时由 Reload 提前拦截，
// 这里再过滤一次是为了让热切换期间也不返回 nil 元素。
func (r *Registry) TargetDrivers(u Usage) []NamedDriver {
	names := r.Targets(u)
	out := make([]NamedDriver, 0, len(names))
	for _, name := range names {
		if driver, ok := r.Driver(name); ok && driver != nil {
			out = append(out, NamedDriver{Name: name, Driver: driver})
		}
	}
	return out
}

// NamedDriver 是一个带名字的驱动实例，用于「一用途多目标」的遍历。
type NamedDriver struct {
	Name   string
	Driver Storage
}

// Names 返回当前生效的驱动名（已排序）。
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.drivers))
	for name := range r.drivers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Close 释放当前与已退休的全部驱动，用于进程退出。
func (r *Registry) Close() error {
	r.mu.Lock()
	drivers := r.drivers
	retired := r.retired
	r.drivers = make(map[string]Storage)
	r.routes = make(map[Usage]string)
	r.targets = make(map[Usage][]string)
	r.retired = nil
	r.mu.Unlock()

	var errs []error
	for _, driver := range drivers {
		errs = append(errs, closeDriver(driver))
	}
	for _, item := range retired {
		errs = append(errs, closeDriver(item.driver))
	}
	return errors.Join(errs...)
}

// sweepRetiredLocked 释放超过宽限期的旧驱动，调用方必须已持有写锁。
func (r *Registry) sweepRetiredLocked(now time.Time) {
	if len(r.retired) == 0 {
		return
	}
	keep := r.retired[:0]
	for _, item := range r.retired {
		if isDriverReferencedIn(item.driver, r.drivers) {
			// 仍被当前注册表引用的实例（包括同名保留或跨名称复用）绝不关闭，直接移出退休列表。
			continue
		}
		if now.Sub(item.retiredA) < r.grace {
			keep = append(keep, item)
			continue
		}
		_ = closeDriver(item.driver)
	}
	r.retired = keep
}

func isDriverReferencedIn(target Storage, drivers map[string]Storage) bool {
	if target == nil {
		return false
	}
	for _, cur := range drivers {
		if sameDriverInstance(target, cur) {
			return true
		}
	}
	return false
}

func sameDriverInstance(a, b Storage) bool {
	if a == nil || b == nil {
		return false
	}
	if ca, ok := UnwrapPluginProxy(a); ok {
		cb, okB := UnwrapPluginProxy(b)
		return okB && ca == cb
	}
	ta := reflect.TypeOf(a)
	tb := reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return a == b
}

func sortedOptions(opts map[string]Options) []string {
	names := make([]string, 0, len(opts))
	for name := range opts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func closeDriver(driver Storage) error {
	if closer, ok := driver.(interface{ Close() error }); ok {
		return closer.Close()
	}
	return nil
}

// unavailable 在注册表尚未装配完成时返回，给出可诊断的错误而不是 nil。
type unavailable struct{ u Usage }

func (unavailable) Name() string { return "unavailable" }
func (unavailable) Caps() Caps   { return Caps{} }
func (u unavailable) Health(context.Context) error {
	return fmt.Errorf("storage: registry is not configured (usage %s): %w", u.u, ErrClosed)
}

func (u unavailable) Put(context.Context, string, io.Reader, int64) error { return u.err() }
func (u unavailable) Get(context.Context, string, int64, int64) (io.ReadCloser, error) {
	return nil, u.err()
}
func (u unavailable) Stat(context.Context, string) (ObjectInfo, error) { return ObjectInfo{}, u.err() }
func (u unavailable) Exists(context.Context, string) (bool, error)     { return false, u.err() }
func (u unavailable) Delete(context.Context, string) error             { return u.err() }
func (u unavailable) Materialize(context.Context, string, string) (string, func(), error) {
	return "", nil, u.err()
}

func (u unavailable) err() error { return u.Health(context.Background()) }

var (
	defaultLock sync.RWMutex
	defaultReg  *Registry
)

// Default 返回进程级注册表，首次调用时自动创建（装配为全 local 直通）。
func Default() *Registry {
	defaultLock.RLock()
	reg := defaultReg
	defaultLock.RUnlock()
	if reg != nil {
		return reg
	}

	defaultLock.Lock()
	defer defaultLock.Unlock()
	if defaultReg == nil {
		defaultReg = NewRegistry()
	}
	return defaultReg
}

// SetDefault 替换进程级注册表，返回旧实例供调用方释放。
func SetDefault(reg *Registry) *Registry {
	defaultLock.Lock()
	old := defaultReg
	defaultReg = reg
	defaultLock.Unlock()
	return old
}

// Configure 按配置装配进程级注册表。
func Configure(cfg RegistryConfig) error {
	return Default().Reload(cfg)
}

// Get 是 Default().Get(u) 的快捷方式。
func Get(u Usage) Storage { return Default().Get(u) }
