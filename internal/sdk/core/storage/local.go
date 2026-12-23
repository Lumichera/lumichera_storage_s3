package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// LocalCaps 是本地文件系统驱动的能力集合。
//
// 全部为真：本地盘天然支持随机读、追加写、原子改名，
// 并且对象本身就是文件，可直接把路径交给 vips / ffmpeg。
var LocalCaps = Caps{
	RangeRead:  true,
	Append:     true,
	AtomicMove: true,
	LocalPath:  true,
}

// localDriver 是直通本地文件系统的驱动。
//
// 它的存在意义有两个：
//  1. 作为默认驱动，保证引入抽象层后行为与改造前逐字节一致；
//  2. 作为 NAS / 已挂载网络盘的实现方式（挂载点对进程而言就是本地路径）。
type localDriver struct {
	name string
	root string
}

// NewLocalDriver 直接按「根目录」创建一个本地驱动实例。
//
// Root 为空表示直通语义（key 原样作为路径）。供其它驱动在
// 「配置成已挂载的本地目录」时复用同一套本地实现，避免重复实现文件系统语义。
func NewLocalDriver(name, root string) (Storage, error) {
	return newLocalDriver(name, Options{Type: DriverTypeLocal, Root: root})
}

// newLocalDriver 由 Options 构建本地驱动。
//
// Options.Root 为空时 key 原样作为路径使用（直通语义，与历史行为一致）；
// 非空时 key 会被解析到 root 之下的相对位置。
func newLocalDriver(name string, opts Options) (Storage, error) {
	if name == "" {
		name = DriverTypeLocal
	}
	root := strings.TrimSpace(opts.Root)
	if root != "" {
		abs, err := filepath.Abs(root)
		if err != nil {
			return nil, fmt.Errorf("resolve root %q: %w", root, err)
		}
		root = abs
	}
	return &localDriver{name: name, root: root}, nil
}

func (d *localDriver) Name() string { return d.name }

func (d *localDriver) Caps() Caps { return LocalCaps }

// Health 通过探测根目录可用性判断驱动是否健康。
//
// 直通模式（root 为空）永远返回可用，避免因未显式配置而被判为故障。
func (d *localDriver) Health(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.root == "" {
		return nil
	}
	info, err := os.Stat(d.root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("storage %s: root %q is not a directory", d.name, d.root)
	}
	return nil
}

func (d *localDriver) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil {
		return errors.New("storage: put source is nil")
	}

	target, err := d.resolvePath(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0750); err != nil {
		return err
	}

	out, err := os.Create(target)
	if err != nil {
		return err
	}

	_, copyErr := io.Copy(out, r)
	if closeErr := out.Close(); copyErr == nil {
		copyErr = closeErr
	}
	if copyErr != nil {
		// 写入失败时清理半成品，避免留下损坏的分块被后续上传误判为已完成。
		_ = os.Remove(target)
		return copyErr
	}
	return nil
}

// Get 读取对象。offset < 0 表示全量；length <= 0 表示读到末尾。
func (d *localDriver) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	target, err := d.resolvePath(key)
	if err != nil {
		return nil, err
	}

	f, err := os.Open(target)
	if err != nil {
		return nil, err
	}

	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			f.Close()
			return nil, err
		}
	}

	if length > 0 {
		return &limitedReadCloser{Reader: io.LimitReader(f, length), closer: f}, nil
	}
	return f, nil
}

// Size 只做元数据查询，不计算内容摘要。
//
// 分片就绪判定会为每个分片调用它；若沿用 Stat（顺带算 ETag 即整文件 MD5），
// 每次读取都要把全部分片重新哈希一遍。
func (d *localDriver) Size(ctx context.Context, key string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	target, err := d.resolvePath(key)
	if err != nil {
		return 0, err
	}
	fi, err := os.Stat(target)
	if err != nil {
		return 0, err
	}
	if fi.IsDir() {
		return 0, ErrNotExist
	}
	return fi.Size(), nil
}

func (d *localDriver) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}

	target, err := d.resolvePath(key)
	if err != nil {
		return ObjectInfo{}, err
	}

	fi, err := os.Stat(target)
	if err != nil {
		return ObjectInfo{}, err
	}

	info := ObjectInfo{Key: key, Size: fi.Size(), ModTime: fi.ModTime().Unix()}
	if !fi.IsDir() {
		info.ETag, _ = MD5ByPath(target)
	}
	return info, nil
}

func (d *localDriver) Exists(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	target, err := d.resolvePath(key)
	if err != nil {
		return false, err
	}

	if _, err := os.Stat(target); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (d *localDriver) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	target, err := d.resolvePath(key)
	if err != nil {
		return err
	}

	err = os.Remove(target)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("storage: object %q not found: %w", key, ErrNotExist)
	}
	return err
}

// removeDirIfEmpty 删除已经没有任何条目的目录。
//
// 非空、或目录已经不存在，都视为成功。不删除其上级目录。
func removeDirIfEmpty(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if len(entries) > 0 {
		return nil
	}
	err = os.Remove(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// Materialize 对本地驱动是恒等操作：对象已经是本地文件，直接返回路径。
func (d *localDriver) Materialize(ctx context.Context, key string, tmpDir string) (string, func(), error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	target, err := d.resolvePath(key)
	if err != nil {
		return "", nil, err
	}
	if _, err := os.Stat(target); err != nil {
		return "", nil, err
	}
	return target, func() {}, nil
}

// LocalPath 把逻辑 key 还原为本地文件系统路径。
//
// 供确实需要真实路径的调用方使用（如先写临时文件再原子发布）。
// 非本地驱动没有真实路径，请改用 Materialize。
func (d *localDriver) LocalPath(key string) (string, error) {
	return d.resolvePath(key)
}

// resolvePath 把逻辑 key 还原为本地路径。
//
// 直通模式（root 为空）下等价于历史行为：key 就是路径。
// 注意：直通模式下不做越界校验，因为本地路径本身就是可信输入；
// 配了 root 时才强制把 key 限制在 root 之内，防止路径穿越。
func (d *localDriver) resolvePath(key string) (string, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return "", errors.New("storage: key is empty")
	}
	if d.root == "" {
		return fromSlash(key), nil
	}

	rel := path.Clean(KeySeparator + strings.TrimLeft(toSlash(key), KeySeparator))
	target := filepath.Join(d.root, filepath.FromSlash(rel))
	if target != d.root && !strings.HasPrefix(target, d.root+string(os.PathSeparator)) {
		return "", fmt.Errorf("storage: key %q escapes root %q", key, d.root)
	}
	return target, nil
}

// limitedReadCloser 把 LimitReader 与底层文件包装成一个 ReadCloser。
type limitedReadCloser struct {
	io.Reader
	closer io.Closer
}

func (l *limitedReadCloser) Close() error { return l.closer.Close() }

// fromSlash 把 POSIX 风格 key 还原为当前平台的本地路径。
//
// UNC（以 "//" 开头）需要转成 Windows 的 "\\\\"，其余相对/绝对路径按平台分隔符转换。
// Linux 上 filepath.FromSlash 与 Separator 都是 "/"，因此是恒等变换。
func fromSlash(key string) string {
	if os.PathSeparator == '/' {
		return key
	}
	if strings.HasPrefix(key, "//") {
		return `\\` + filepath.FromSlash(strings.TrimLeft(key, KeySeparator))
	}
	return filepath.FromSlash(key)
}

// toSlash 把本地路径转成 POSIX 风格，兼容 UNC。
func toSlash(p string) string {
	if strings.HasPrefix(p, `\\`) {
		return `\\` + filepath.ToSlash(strings.TrimLeft(p, `\`))
	}
	return filepath.ToSlash(p)
}
