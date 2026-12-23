package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/shirou/gopsutil/v4/disk"
)

// 本地合并上传的错误语义。
//
// 单独导出是为了让服务层区分「可以重试」与「必须重建布局」：
//   - ErrMergedUnsupported：目标驱动不在本地盘上，合并布局无从谈起；
//   - ErrMergedNotReady：占位文件与正式文件都不可用，重传分片即可重试；
//   - ErrMergedSizeMismatch：文件大小与 files.size 不符，必须走一致性恢复；
//   - ErrMergedNoSpace：本地卷剩余空间不足以预分配占位文件。
var (
	// ErrMergedUnsupported 表示目标驱动不支持本地合并布局。
	ErrMergedUnsupported = fmt.Errorf("storage: merged local upload is not supported: %w", ErrUnsupported)
	// ErrMergedNotReady 表示占位文件与正式文件都不存在，可重试。
	ErrMergedNotReady = errors.New("storage: merged file is not ready")
	// ErrMergedSizeMismatch 表示本地合并对象的大小与期望不符。
	ErrMergedSizeMismatch = errors.New("storage: merged file size mismatch")
	// ErrMergedNoSpace 表示本地卷剩余空间不足。
	ErrMergedNoSpace = errors.New("storage: not enough free space for merged file")
)

// mergedFreeSpace 返回目录所在卷的可用字节数。
//
// 抽成变量是为了让测试可以注入结果：真实卷的剩余空间不可控，
// 直接断言会变成与环境相关的脆弱测试。
var mergedFreeSpace = func(dir string) (uint64, error) {
	usage, err := disk.Usage(dir)
	if err != nil {
		return 0, err
	}
	return usage.Free, nil
}

// MergedStore 是本地合并文件的三步能力：初始化、区间写入、原子发布。
//
// 之所以由 Target 暴露而不是直接加到 Storage 接口：合并布局只对
// 「对象本身就是本地文件」的驱动有意义，远端驱动应当显式失败，
// 而不是悄悄退化成独立分片写入（那会让 files.merged 与磁盘布局不一致）。
type MergedStore interface {
	// InitMergedPlaceholder 创建或复用大小正确的占位文件。
	InitMergedPlaceholder(ctx context.Context, size int64) error
	// PutMergedRange 把 size 字节写入占位文件的 [offset, offset+size) 区间。
	PutMergedRange(ctx context.Context, offset int64, r io.Reader, size int64) error
	// FinalizeMergedPlaceholder 把占位文件原子发布为正式合并文件。
	FinalizeMergedPlaceholder(ctx context.Context, size int64) error
}

var _ MergedStore = Target{}

// MergedKey 返回本地合并文件的 key。
func (t Target) MergedKey() string {
	return MergedKey(t.Dir)
}

// MergedUploadingKey 返回本地合并占位文件的 key。
func (t Target) MergedUploadingKey() string {
	return MergedUploadingKey(t.Dir)
}

// SupportsMergedLocal 报告目标驱动是否可以承载合并布局。
func (t Target) SupportsMergedLocal() bool {
	if t.Driver == nil {
		return false
	}
	_, ok := t.Driver.(interface{ LocalPath(string) (string, error) })
	return ok && t.Driver.Caps().LocalPath
}

// InitMergedPlaceholder 创建缺失的占位文件并按 size 预分配。
//
// 已存在且大小正确时直接复用，绝不清空：占位文件里可能已经写入了
// 若干已确认的分片，重建只能发生在显式的一致性恢复流程里。
// 新建之前先检查卷剩余空间：预分配失败会留下大小错误的半成品，
// 之后每次上传都要重新走一致性恢复。
func (t Target) InitMergedPlaceholder(ctx context.Context, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if size <= 0 {
		return fmt.Errorf("storage: merged placeholder size must be positive, got %d", size)
	}
	path, err := t.mergedLocalPath(true)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}

	fi, err := os.Stat(path)
	switch {
	case err == nil:
		if fi.IsDir() {
			return fmt.Errorf("storage: merged placeholder %q is a directory", path)
		}
		if fi.Size() == size {
			return nil
		}
		return fmt.Errorf("%w: %q has %d bytes, want %d", ErrMergedSizeMismatch, path, fi.Size(), size)
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}

	if err := ensureFreeSpace(filepath.Dir(path), size); err != nil {
		return err
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o640)
	if err != nil {
		return err
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		return err
	}
	// 预分配的内容必须在返回前落盘：否则后续 Rename 得到的正式文件
	// 可能是一个大小正确、内容为空洞的文件。
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// freeSpaceSafetyMargin 是空间预检额外要求的水位（字节）。
//
// 默认 0：保持「恰好够用即放行」的历史语义，避免把现有部署的可用空间
// 表述悄悄收紧。需要给数据库 WAL、日志等预留空间时可由启动流程调高。
var freeSpaceSafetyMargin atomic.Uint64

// SetFreeSpaceSafetyMargin 设置空间预检的安全余量（字节）。
func SetFreeSpaceSafetyMargin(bytes uint64) {
	freeSpaceSafetyMargin.Store(bytes)
}

// FreeSpaceSafetyMargin 返回当前生效的安全余量（字节）。
func FreeSpaceSafetyMargin() uint64 {
	return freeSpaceSafetyMargin.Load()
}

// requiredFreeBytes 把请求字节数换算成预检所需的可用空间。
//
// 加上余量后必须仍能放进 uint64：溢出的请求无论如何都写不下，
// 直接按「空间不足」拒绝，而不是回绕成一个很小的数放过。
func requiredFreeBytes(size int64) (uint64, error) {
	need := uint64(size)
	margin := freeSpaceSafetyMargin.Load()
	if margin > 0 {
		if need > math.MaxUint64-margin {
			return 0, fmt.Errorf("%w: requested %d bytes with %d margin overflows", ErrMergedNoSpace, size, margin)
		}
		need += margin
	}
	return need, nil
}

// existingAncestorDir 从 dir 逐级向上找到第一个文件系统中已存在的目录。
//
// 上传落库前的目标目录（<dir>/<md5>）通常还没创建，直接查它的可用空间
// 会得到「路径不存在」，预检随之失效；回溯到已存在的父目录才能测到
// 真正会被写入的那个卷。
//
// 找不到目录时的策略是失败而不是放行：路径段被普通文件占据、权限不足或
// I/O 错误都会让后续的创建目录必然失败，此时的「检查不出来」本身就是
// 一个应当上报的错误，不能靠放行掩盖。
func existingAncestorDir(dir string) (string, error) {
	curr := filepath.Clean(dir)
	for {
		fi, err := os.Stat(curr)
		switch {
		case err == nil:
			if !fi.IsDir() {
				return "", fmt.Errorf("storage: path %q exists but is not a directory", curr)
			}
			return curr, nil
		case !errors.Is(err, fs.ErrNotExist):
			return "", err
		}
		parent := filepath.Dir(curr)
		if parent == curr {
			// 连根目录都不存在或不可访问，没有任何可用的探测点。
			return "", err
		}
		curr = parent
	}
}

// ensureFreeSpace 预检 dir 所在卷是否有 size 字节可用空间。
//
// dir 必须是文件系统路径（调用方负责把逻辑 key 解析成真实路径）。
// 目录不存在时向上回溯到已存在的祖先目录再探测。
//
// 路径本身的访问错误（祖先非目录、权限不足、I/O 错误）一律向上返回；
// 当探测目录已确认存在、但底层 disk.Usage 仍报错（如特定虚拟/网络文件系统
// 不支持 statfs）时，记日志并跳过预检，交由后续实际写入阶段裁决。
func ensureFreeSpace(dir string, size int64) error {
	need, err := requiredFreeBytes(size)
	if err != nil {
		return err
	}
	probe, err := existingAncestorDir(dir)
	if err != nil {
		return err
	}
	free, err := mergedFreeSpace(probe)
	if err != nil {
		log.Printf("storage: 读取 %q 可用空间失败，跳过预检交由写入阶段裁决: %v", probe, err)
		return nil
	}
	if free < need {
		return fmt.Errorf("%w: need %d bytes, have %d", ErrMergedNoSpace, need, free)
	}
	return nil
}

// SpaceProbePath 把逻辑目录解析成用于空间探测的本地路径。
//
// Root 为空的直通驱动返回原路径；配置了 Root 的本地驱动返回 Root 之下的
// 真实路径。调用方需要按「同一个卷」聚合多个文件的累计需求时，应使用
// 本方法的返回值作为聚合键，而不是逻辑目录。
func (t Target) SpaceProbePath(dir string) (string, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return "", ErrDirIsNil
	}
	if !t.SupportsMergedLocal() {
		return dir, nil
	}
	return t.LocalFilesystemPath(dir)
}

// CheckFreeSpace 在创建记录之前预检本地目录的可用空间。
//
// 供上传入口在落库前调用：合并布局会立刻预分配等于文件大小的占位文件，
// 空间不足时应当在上传开始前就失败，而不是留下一条每条请求都失败的记录。
//
// dir 是存储层的逻辑目录（与文件记录的 files.dir 同一套语义）。目标驱动
// 带非空 Root 时必须先解析成真实路径，否则探测不到正确的卷。
// size 可以传「本批累计需求」，由调用方负责按卷聚合。
func (t Target) CheckFreeSpace(dir string, size int64) error {
	probe, err := t.SpaceProbePath(dir)
	if err != nil {
		return err
	}
	return CheckFreeSpaceAt(probe, size)
}

// VolumeProbeDir 返回用于衡量某个路径所在卷的探测目录。
//
// 路径尚未创建时返回最近的已存在祖先目录，因此同一卷上的多个待创建目录
// 会得到相同的探测点，可以用来聚合「本批新增文件总共需要多少空间」。
func VolumeProbeDir(path string) (string, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return "", ErrDirIsNil
	}
	return existingAncestorDir(path)
}

// CheckFreeSpaceAt 按文件系统路径预检可用空间。
//
// path 可以是尚未创建的目录，也可以是一个具体文件路径（取其所在目录）；
// 调用方直接持有物理路径时用这个入口，避免再次经过逻辑 key 解析。
func CheckFreeSpaceAt(path string, size int64) error {
	if size <= 0 {
		return fmt.Errorf("storage: free space check size must be positive, got %d", size)
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return ErrDirIsNil
	}
	return ensureFreeSpace(path, size)
}

// ensureStageSpace 在写分片前检查 dir 所在卷是否还放得下 size 字节。
//
// 供远端驱动写本地暂存文件时使用。预检失败不阻断上传：这里只是把
// 明显写不下的情况提前成可读错误，避免 io.Copy 到一半才拿到 ENOSPC。
func ensureStageSpace(dir string, size int64) error {
	if size <= 0 {
		return nil
	}
	if err := ensureFreeSpace(dir, size); err != nil {
		return err
	}
	return nil
}

// PutMergedRange 把一段内容严格写入占位文件的指定区间。
//
// 不做任何自动扩展：区间越界说明服务端推导与占位大小已经不一致，
// 此时继续写入只会破坏别的分片，必须立刻失败。
func (t Target) PutMergedRange(ctx context.Context, offset int64, r io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil {
		return errors.New("storage: merged range source is nil")
	}
	if offset < 0 {
		return fmt.Errorf("storage: merged range offset must not be negative, got %d", offset)
	}
	if size <= 0 {
		return fmt.Errorf("storage: merged range size must be positive, got %d", size)
	}

	path, err := t.mergedLocalPath(true)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0o640)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ErrMergedNotReady
		}
		return err
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if fi.IsDir() {
		return fmt.Errorf("storage: merged placeholder %q is a directory", path)
	}
	if offset+size > fi.Size() {
		return fmt.Errorf("%w: range [%d,%d) exceeds %d bytes", ErrMergedSizeMismatch, offset, offset+size, fi.Size())
	}

	written, err := writeAt(f, r, offset, size)
	if err != nil {
		return err
	}
	if written != size {
		return fmt.Errorf("storage: merged range wrote %d bytes, want %d", written, size)
	}
	return nil
}

// FinalizeMergedPlaceholder 把占位文件发布为正式合并文件，并复核大小。
//
// 必须可重入：客户端会在「发布成功但状态没推进」之后重传分片，
// 因此这里覆盖了发布过程中的每一种中间状态（见下面各分支）。
func (t Target) FinalizeMergedPlaceholder(ctx context.Context, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if size <= 0 {
		return fmt.Errorf("storage: merged file size must be positive, got %d", size)
	}

	finalPath, err := t.mergedLocalPath(false)
	if err != nil {
		return err
	}
	uploadingPath, err := t.mergedLocalPath(true)
	if err != nil {
		return err
	}

	publishedSize, published, err := statRegular(finalPath)
	if err != nil {
		return err
	}
	if published {
		if publishedSize != size {
			return fmt.Errorf("%w: published file has %d bytes, want %d", ErrMergedSizeMismatch, publishedSize, size)
		}
		// 上次已经发布成功，只剩冗余占位文件：清掉它，让布局回到单一对象。
		if err := os.Remove(uploadingPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	}

	uploadingSize, uploading, err := statRegular(uploadingPath)
	if err != nil {
		return err
	}
	if !uploading {
		return fmt.Errorf("%w: placeholder", ErrMergedNotReady)
	}
	if uploadingSize != size {
		return fmt.Errorf("%w: placeholder has %d bytes, want %d", ErrMergedSizeMismatch, uploadingSize, size)
	}

	// 先刷盘再改名：Rename 之后内容仍可能只在页缓存里，
	// 进程崩溃会留下大小正确但内容为零的正式文件。
	f, err := os.OpenFile(uploadingPath, os.O_RDWR, 0o640)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}

	if err := renameOver(uploadingPath, finalPath); err != nil {
		return err
	}
	if publishedSize, published, err = statRegular(finalPath); err != nil {
		return err
	}
	if !published || publishedSize != size {
		return fmt.Errorf("%w: publish result has %d bytes, want %d", ErrMergedSizeMismatch, publishedSize, size)
	}
	return nil
}

// mergedLocalPath 解析合并对象（uploading 为 true 时取占位文件）的真实路径。
func (t Target) mergedLocalPath(uploading bool) (string, error) {
	if !t.SupportsMergedLocal() {
		return "", ErrMergedUnsupported
	}
	key := t.MergedKey()
	if uploading {
		key = t.MergedUploadingKey()
	}
	return t.LocalFilesystemPath(key)
}

// statRegular 返回普通文件的字节数；不存在或不是普通文件时返回 false。
func statRegular(path string) (int64, bool, error) {
	fi, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if fi.IsDir() {
		return 0, false, nil
	}
	return fi.Size(), true, nil
}

// writeAt 从 r 读满 size 字节并写入 f 的 [offset, offset+size) 区间。
//
// 读不足时报错而不是静默补零：补零会把「客户端截断的请求」变成
// 一份看起来完整、实际有空洞的文件。多读出的内容同样视为错误。
func writeAt(f *os.File, r io.Reader, offset, size int64) (int64, error) {
	buf := make([]byte, 64*1024)
	var written int64
	for written < size {
		chunk := int64(len(buf))
		if remaining := size - written; remaining < chunk {
			chunk = remaining
		}
		n, readErr := r.Read(buf[:chunk])
		if n > 0 {
			if _, err := f.WriteAt(buf[:n], offset+written); err != nil {
				return written, err
			}
			written += int64(n)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return written, readErr
		}
		if n == 0 {
			return written, io.ErrNoProgress
		}
	}
	if written < size {
		return written, fmt.Errorf("storage: merged range read %d bytes, want %d: %w", written, size, io.ErrUnexpectedEOF)
	}

	extra := make([]byte, 1)
	if n, err := r.Read(extra); n > 0 {
		return written, fmt.Errorf("storage: merged range has more than %d bytes", size)
	} else if err != nil && !errors.Is(err, io.EOF) {
		return written, err
	}
	return written, nil
}
