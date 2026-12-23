package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// ErrDirIsNil 表示文件记录里没有可用的存储目录。
var ErrDirIsNil = errors.New("storage dir is nil")

// Target 描述某个对象应读写到哪个驱动、哪个逻辑目录。
//
// 它把「文件记录 → 存储位置」的解析规则集中在一处，供业务层与模型层共用。
type Target struct {
	// Driver 对象所在的存储驱动。
	Driver Storage
	// Dir 对象所在的 POSIX 逻辑目录。
	Dir string
}

// Resolve 依据存储标记解析目标驱动与逻辑目录。
//
// 解析规则刻意区分新旧数据，保证历史数据完全按原样读取：
//   - storageId 非空（新数据）：按记录的驱动名取驱动，用 storagePath 作为逻辑目录；
//     这样即使之后配置变更，老对象仍能定位到当初写入的位置；
//   - storageId 为空（历史数据）：强制使用 local 驱动 + dir，行为与改造前一致。
//
// 驱动名在注册表中不存在时返回错误，而不是静默回退到别的驱动 ——
// 否则会把数据写到错误的位置，导致数据看起来「丢失」。
func Resolve(reg *Registry, storageId, storagePath, dir string) (Target, error) {
	if storagePath == "" {
		storagePath = dir
	}
	if storagePath == "" {
		return Target{}, ErrDirIsNil
	}
	if reg == nil {
		reg = Default()
	}

	name := storageId
	if name == "" {
		name = DriverTypeLocal
	}

	driver, found := reg.Driver(name)
	if !found {
		return Target{}, fmt.Errorf("storage driver %q is not configured", name)
	}
	return Target{Driver: driver, Dir: Join(storagePath)}, nil
}

// ChunkKey 返回某个分块在本目标中的存储 key。
func (t Target) ChunkKey(index int64) string {
	return ChunkKey(t.Dir, index)
}

// OpenChunk 从 offset 处打开某个分块用于读取（offset<=0 表示从头读）。
//
// 取代历史上「os.Open + Seek」的组合：本地驱动内部就是同一个文件，
// 远端驱动则由底层按 Range 拉取，上层无需区分。
func (t Target) OpenChunk(ctx context.Context, index, offset int64) (io.ReadCloser, error) {
	return t.Driver.Get(ctx, t.ChunkKey(index), offset, 0)
}

// ChunkDeleteFailure 记录单分片删除时返回的明确非取消类错误。
type ChunkDeleteFailure struct {
	Key string
	Err error
}

// ChunkDeleteError 汇总远端分片删除的明确失败、中断状态与未发起分片范围。
type ChunkDeleteError struct {
	// UncertainKey 是已发起删除但因上下文取消/超时导致结果不确定的对象键（可能为空）。
	UncertainKey string
	// CancelErr 是触发中断的上下文取消/超时错误（为空表示未因上下文中断）。
	CancelErr error
	// Failed 是明确返回非取消错误的各分片对象键与原因。
	Failed []ChunkDeleteFailure
	// HasRemaining 为真时，[RemainingStart..RemainingEnd] 表示尚未发起删除的分片闭区间。
	// 最后一片已发起时 HasRemaining 必为 false，不记录空区间。
	HasRemaining   bool
	RemainingStart int64
	RemainingEnd   int64
}

func (e *ChunkDeleteError) Error() string {
	var parts []string
	if e.CancelErr != nil {
		if e.UncertainKey != "" {
			parts = append(parts, fmt.Sprintf("canceled(uncertain=%s): %v", e.UncertainKey, e.CancelErr))
		} else {
			parts = append(parts, fmt.Sprintf("canceled: %v", e.CancelErr))
		}
	}
	if len(e.Failed) > 0 {
		failParts := make([]string, 0, len(e.Failed))
		for _, f := range e.Failed {
			failParts = append(failParts, fmt.Sprintf("%s: %v", f.Key, f.Err))
		}
		parts = append(parts, fmt.Sprintf("failed=[%s]", strings.Join(failParts, "; ")))
	}
	if e.HasRemaining {
		parts = append(parts, fmt.Sprintf("remaining=[%d..%d]", e.RemainingStart, e.RemainingEnd))
	}
	if len(parts) == 0 {
		return "storage: chunk delete failed"
	}
	return "storage: chunk delete incomplete: " + strings.Join(parts, ", ")
}

func (e *ChunkDeleteError) Unwrap() error {
	if e.CancelErr != nil {
		return e.CancelErr
	}
	if len(e.Failed) > 0 {
		return e.Failed[0].Err
	}
	return nil
}

// removeLocalFile 在本地清理受管对象时删除单个文件（测试可覆盖以注入遍历中途取消）。
var removeLocalFile = os.Remove

// DeleteFileObjects 严格清理本地 t.Dir 目录内的受管对象（不越界匹配相邻目录前缀）：
// 仅支持本地驱动：os.ReadDir(localDir) 逐个删除 IsManagedObjectName 条目，目录空则 removeDirIfEmpty(localDir)。
// 遍历删除每个受管文件前与移除空目录前均检查 ctx.Err()，取消或超时后立即停止，不再删除后续文件。
// 远端驱动不再枚举，返回 ErrUnsupported（请按对象键调用 DeleteObject 或 DeleteChunks）。
func (t Target) DeleteFileObjects(ctx context.Context) error {
	if t.Driver == nil {
		return nil
	}
	if !t.SupportsMergedLocal() {
		return ErrUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	localDir, err := t.LocalFilesystemPath(t.Dir)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(localDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			continue
		}
		if IsManagedObjectName(entry.Name()) {
			if err := removeLocalFile(filepath.Join(localDir, entry.Name())); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return removeDirIfEmpty(localDir)
}

// DeleteChunks 按已知分片数量 [0..count-1] 逐片删除 t.Dir 下的历史分片对象。
//   - count <= 0（含合法零字节文件）：不推断第 0 片，直接返回 nil；
//   - 单片 ErrNotExist 视为成功；
//   - 非取消类单片错误汇总记录并继续删除其余分片；
//   - 上下文取消或超时后立即停止，不再发起新请求，并通过 *ChunkDeleteError 精确区分：
//     已发起但结果不确定的对象键、明确失败的对象键与错误、尚未发起的分片闭区间（最后一片已发起时不记录空区间）。
func (t Target) DeleteChunks(ctx context.Context, count int64) error {
	if t.Driver == nil || count <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var report ChunkDeleteError
	for i := int64(0); i < count; i++ {
		if err := ctx.Err(); err != nil {
			report.CancelErr = err
			report.HasRemaining = true
			report.RemainingStart = i
			report.RemainingEnd = count - 1
			return &report
		}
		key := t.ChunkKey(i)
		err := t.Driver.Delete(ctx, key)
		if err == nil || errors.Is(err, ErrNotExist) {
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			report.UncertainKey = key
			if ctxErr != nil {
				report.CancelErr = ctxErr
			} else {
				report.CancelErr = err
			}
			if next := i + 1; next < count {
				report.HasRemaining = true
				report.RemainingStart = next
				report.RemainingEnd = count - 1
			}
			return &report
		}
		report.Failed = append(report.Failed, ChunkDeleteFailure{Key: key, Err: err})
	}
	if len(report.Failed) > 0 {
		return &report
	}
	return nil
}

// ObjectKey 返回目录下某个具名对象的存储键。
func (t Target) ObjectKey(name string) string {
	return Join(t.Dir, name)
}

// LocalFilesystemPath 把目标下的逻辑 key 解析成真实文件系统路径。
//
// 只有对象本身就在本地盘上（Caps().LocalPath）的驱动才有真实路径。
// 供「先写临时文件再原子改名」这类必须直接操作文件系统的场景使用；
// 其余场景请用 Put / Get 等抽象接口，否则远端驱动无法工作。
func (t Target) LocalFilesystemPath(key string) (string, error) {
	if t.Driver == nil {
		return "", errors.New("storage: target driver is nil")
	}
	resolver, ok := t.Driver.(interface{ LocalPath(string) (string, error) })
	if !ok || !t.Driver.Caps().LocalPath {
		return "", fmt.Errorf("storage: driver %s does not expose a filesystem path", t.Driver.Name())
	}
	return resolver.LocalPath(key)
}

// DeleteObject 删除目录下的一个具名对象。
//
// 名字为空时什么都不做。对象已经不存在时视为删除成功，方便清理重试。
func (t Target) DeleteObject(ctx context.Context, name string) error {
	name = strings.TrimSpace(name)
	if name == "" || t.Driver == nil {
		return nil
	}
	err := t.Driver.Delete(ctx, t.ObjectKey(name))
	if errors.Is(err, ErrNotExist) {
		return nil
	}
	return err
}

// RenderThumb 请求驱动的服务端渲染能力。
//
// 未实现 ThumbRenderer 时返回 ErrThumbUnsupported，调用方据此回退本地生成。
func (t Target) RenderThumb(ctx context.Context, key string, width int, format string) (io.ReadCloser, error) {
	if t.Driver == nil {
		return nil, ErrThumbUnsupported
	}
	renderer, ok := t.Driver.(ThumbRenderer)
	if !ok {
		return nil, ErrThumbUnsupported
	}
	if strings.TrimSpace(key) == "" {
		return nil, errors.New("storage: render key is empty")
	}
	if width <= 0 {
		return nil, fmt.Errorf("storage: render width must be positive, got %d", width)
	}
	return renderer.RenderThumb(ctx, key, width, format)
}

// SupportsThumbRender 报告目标驱动是否具备服务端渲染能力。
//
// 用于在发起渲染前做一次廉价判断，避免为不支持的驱动走一遍无意义的调用与日志。
func (t Target) SupportsThumbRender() bool {
	if t.Driver == nil {
		return false
	}
	_, ok := t.Driver.(ThumbRenderer)
	return ok
}

// Sizer 由能廉价返回对象大小、而不计算内容摘要的驱动实现。
//
// 存在的意义：localDriver 的 Stat 会顺带算出 ETag（整文件 MD5），
// 用它来判断「分片是否就绪」等于每次读取都把分片完整算一遍哈希 ——
// 大文件上这是从毫秒级变成秒级的差别。
type Sizer interface {
	Size(ctx context.Context, key string) (int64, error)
}

// Size 返回对象字节数，尽量走廉价路径。
//
// 驱动实现 Sizer 时只做元数据查询；否则退回 Stat（可能计算 ETag）。
func (t Target) Size(ctx context.Context, key string) (int64, error) {
	if t.Driver == nil {
		return 0, ErrNotExist
	}
	if sizer, ok := t.Driver.(Sizer); ok {
		return sizer.Size(ctx, key)
	}
	info, err := t.Driver.Stat(ctx, key)
	if err != nil {
		return 0, err
	}
	return info.Size, nil
}

// ExistsDir 判断本地文件系统目录节点是否存在。
// 仅对具备本地路径能力的驱动（Caps().LocalPath）执行 Stat 探测，不再依赖枚举。
func (t Target) ExistsDir(ctx context.Context, key string) (bool, error) {
	if t.Driver == nil {
		return false, nil
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return false, nil
	}
	if !t.Driver.Caps().LocalPath {
		return false, nil
	}
	_, err := t.Driver.Stat(ctx, key)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrNotExist) {
		return false, nil
	}
	return false, err
}
