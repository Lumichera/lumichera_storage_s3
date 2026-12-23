package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// ErrEmptyKey 表示写入时 key 为空。
var ErrEmptyKey = errors.New("storage key is empty")

// TempDirFunc 返回存放中间文件的本地目录。
//
// 由调用方（配置层）注入，避免本包反向依赖配置。
// 未注入时退回系统临时目录。
type TempDirFunc func() string

var tempDirFunc TempDirFunc

// SetTempDirFunc 注入本地临时目录来源，通常在进程启动时调用一次。
func SetTempDirFunc(fn TempDirFunc) {
	tempDirFunc = fn
}

// TempDir 返回当前生效的本地临时目录。
func TempDir() string {
	if tempDirFunc != nil {
		if dir := tempDirFunc(); dir != "" {
			return dir
		}
	}
	return os.TempDir()
}

// Stage 负责把一个对象安全地落盘。
//
// 存在的意义是满足「先落地、本地校验、再提交」这类流程，并保证
// 校验失败或进程中途退出时不会把半成品暴露成「已就绪」的对象：
//   - 本地驱动（Caps().LocalPath）先写目标同目录下的隐藏临时文件
//     （".uploading-<ts>-<rand>"），Commit 时 Sync + Rename 原子替换为目标；
//   - 远端驱动先写本地临时文件，Commit 时再上传，失败则只清理临时文件。
//
// Abort 只清理本次写入产生的临时文件，绝不删除目标对象：
// 并发重试时另一个请求可能已经提交了同一分片，删掉它会凭空制造缺片。
type Stage struct {
	target    Target
	key       string
	localPath string
	tempPath  string
	finalPath string
	remote    bool
	committed bool
}

// NewStage 创建一个对象写入暂存器。
func NewStage(target Target, key string) *Stage {
	return &Stage{
		target: target,
		key:    key,
		remote: target.Driver == nil || !target.Driver.Caps().LocalPath,
	}
}

// Key 返回本次写入的目标 key。
func (s *Stage) Key() string { return s.key }

// LocalPath 返回可用于本地校验的文件路径。
//
// 本地驱动是尚未发布的临时文件；远端驱动是尚未上传的临时文件。
// 必须在 Write 成功之后调用。
func (s *Stage) LocalPath() string { return s.localPath }

// Write 写入对象内容。
//
// 本地驱动先写目标同目录的隐藏临时文件，Commit 时才原子发布；
// 远端驱动先落本地临时文件，等 Commit 再上传。
func (s *Stage) Write(ctx context.Context, src io.Reader, size int64) error {
	if s.key == "" {
		return ErrEmptyKey
	}
	if src == nil {
		return errors.New("storage: stage source is nil")
	}

	if s.remote {
		// 远端对象先落到本地临时目录：上传过程可能持续很久，准入预检
		// 覆盖不到这期间的空间变化，按本次分片大小再查一次。
		if err := ensureStageSpace(TempDir(), size); err != nil {
			return err
		}
		tmp, err := TempPath(TempDir(), "stage")
		if err != nil {
			return err
		}
		out, err := os.Create(tmp)
		if err != nil {
			return err
		}
		if _, err = io.Copy(out, src); err != nil {
			out.Close()
			os.Remove(tmp)
			return err
		}
		if err = out.Close(); err != nil {
			os.Remove(tmp)
			return err
		}
		s.tempPath = tmp
		s.localPath = tmp
		return nil
	}

	final, err := s.resolveLocalPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o750); err != nil {
		return err
	}
	// 临时文件必须与目标同目录：跨文件系统的 Rename 不是原子操作。
	tmp, err := TempPath(filepath.Dir(final), TempObjectMarker)
	if err != nil {
		return err
	}
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err = io.Copy(out, src); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	// 先刷盘再发布：否则 Rename 之后内容仍可能只在页缓存里，
	// 进程崩溃会留下一个大小正确但内容为零的分片。
	if err = out.Sync(); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err = out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}

	s.tempPath = tmp
	s.localPath = tmp
	s.finalPath = final
	return nil
}

// Commit 提交写入。
//
// 本地驱动把临时文件原子改名为目标；远端驱动在此时才真正上传。
// 重复调用是安全的：已提交后直接返回。
func (s *Stage) Commit(ctx context.Context) error {
	if s.committed || s.tempPath == "" {
		return nil
	}

	if !s.remote {
		if err := renameOver(s.tempPath, s.finalPath); err != nil {
			return err
		}
		s.committed = true
		s.localPath = s.finalPath
		s.tempPath = ""
		return nil
	}

	tmp := s.tempPath
	defer func() {
		os.Remove(tmp)
		s.tempPath = ""
		s.localPath = ""
	}()

	f, err := os.Open(tmp)
	if err != nil {
		return err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	if err := s.target.Driver.Put(ctx, s.key, f, info.Size()); err != nil {
		return err
	}
	s.committed = true
	return nil
}

// Abort 放弃本次写入，只清理尚未提交的临时文件。
//
// 目标对象保持原样：并发重试时另一个请求可能已经提交了同一分片，
// 这里删除它会凭空制造缺片。
func (s *Stage) Abort(ctx context.Context) {
	tmp := s.tempPath
	s.tempPath = ""
	if tmp != "" {
		_ = os.Remove(tmp)
	}
	if s.committed {
		s.localPath = s.finalPath
		return
	}
	s.localPath = ""
}

// resolveLocalPath 返回本地驱动的目标路径。
func (s *Stage) resolveLocalPath() (string, error) {
	if resolver, ok := s.target.Driver.(interface{ LocalPath(string) (string, error) }); ok {
		return resolver.LocalPath(s.key)
	}
	return "", errors.New("storage: local driver does not expose a filesystem path")
}

// renameOver 把临时文件原子替换为目标文件。
//
// 优先直接 Rename：POSIX 下同名会原子覆盖，Windows 下 Go 的实现也带替换标志。
// 只有在目标已存在且被占用（Windows 常见）时才退化为「删目标再改名」：
// 此时旧内容本来就会被整份替换，短暂的空窗比「重试永远失败」好得多。
func renameOver(src, dst string) error {
	err := os.Rename(src, dst)
	if err == nil {
		return nil
	}
	if removeErr := os.Remove(dst); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		// 目标还在且删不掉：保留原始错误，它更能说明问题（如句柄未释放）。
		return err
	}
	return os.Rename(src, dst)
}

// StoreObject 把一份内容整体写入目标对象，返回写入的 key。
//
// 适用于不需要「先落地再本地校验」的场景（如人脸裁剪图直接落盘）。
// 出错时会清理已产生的中间产物，不会留下半成品。
func StoreObject(ctx context.Context, target Target, key string, r io.Reader, size int64) (string, error) {
	stage := NewStage(target, key)
	if err := stage.Write(ctx, r, size); err != nil {
		stage.Abort(ctx)
		return "", err
	}
	if err := stage.Commit(ctx); err != nil {
		stage.Abort(ctx)
		return "", err
	}
	return stage.Key(), nil
}
