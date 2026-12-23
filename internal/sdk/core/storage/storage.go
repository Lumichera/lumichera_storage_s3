package storage

import (
	"context"
	"errors"
	"io"
	"os"
)

// ErrNotExist 表示对象不存在。
//
// 刻意复用 os.ErrNotExist：迁移后的调用方仍可继续使用
// os.IsNotExist(err) / errors.Is(err, os.ErrNotExist) 判断，无需改写已有分支。
var ErrNotExist = os.ErrNotExist

// ErrClosed 表示驱动已被注册表替换（配置热切换）或其底层连接已释放。
//
// 调用方通常应重新从 Registry 获取最新驱动后重试。
var ErrClosed = errors.New("storage driver closed")

// ErrUnsupported 表示当前驱动不支持该能力。
//
// 调用方应先查询 Caps()，仅在能力可用时走快路径，
// 否则回退到通用实现（如 Materialize + 本地处理）。
var ErrUnsupported = errors.New("storage operation not supported")

// Usage 标识一份数据在业务中的用途，用于按用途路由到不同驱动。
//
// 各类数据对底层能力的要求差异很大，因此分开路由：
//   - UsageBlob：用户原始文件分块，只需顺序读写，是最适合迁到远端的部分；
//   - UsageCache：HLS 切片、向量 tile 等临时产物，要求原子改名与目录语义。
//
// 注意：缩略图**不在**这里。缩略图始终只在本地生成与下发（生产者 vips / ImageMagick
// 要求真实本地路径），因此不需要路由，也就没有对应的用途枚举。
// 「是否让远端驱动代为渲染缩略图」是驱动级能力（见 ThumbRenderer），与路由无关。
type Usage string

const (
	// UsageBlob 用户原始文件分块。
	UsageBlob Usage = "blob"
	// UsageCache 临时缓存（HLS 切片、tile 等）。
	UsageCache Usage = "cache"
)

// AllUsages 返回全部用途枚举，供校验与默认值填充使用。
func AllUsages() []Usage {
	return []Usage{UsageBlob, UsageCache}
}

// MultiTargetUsage 报告某个用途是否允许配置多个写入目标。
//
// 只有 blob 适合多目标：它总是「整份对象一次性写出」，复制到多个驱动
// 只是多写几份；cache 由生产者直接写盘并要求原子改名与真实目录语义，
// 多目标既没有意义，也无法保证一致性，因此必须保持单目标。
func MultiTargetUsage(u Usage) bool {
	return u == UsageBlob
}

// ThumbRenderer 由「自身能渲染缩略图」的驱动实现。
//
// 缩略图**永远落本地**，这个接口只是让远端驱动帮忙做一次「渲染」，
// 把结果字节取回本地缓存，从而省掉本机的解码/缩放 CPU：
//
//   - 实现了 → 缩略图服务优先取服务端渲染结果；
//   - 未实现 → 回退本地生成（vips → ImageMagick），行为与改造前一致。
//
// 用类型断言探测而不是往 Storage 接口加方法：否则每个驱动都被迫实现一个
// 要么返回 ErrUnsupported、要么需要绕开类型系统的空方法。
// 用能力接口而不是 Caps() 里的布尔位：布尔位容易与实现脱节
// （配成 true 却没有实现），类型断言则天然保证「声明即实现」。
//
// 返回的 ReadCloser 由调用方负责关闭；width 为期望宽度（像素），
// format 为输出格式（如 "avif"）。key 是**逻辑 key**（与 Storage 其余方法一致）。
type ThumbRenderer interface {
	RenderThumb(ctx context.Context, key string, width int, format string) (io.ReadCloser, error)
}

// ErrThumbUnsupported 表示驱动不具备服务端渲染缩略图的能力。
//
// 调用方应当把它当作「正常回退」而不是错误上报：回退到本地生成即可。
var ErrThumbUnsupported = errors.New("storage: server-side thumb rendering not supported")

// ErrThumbTooLarge 表示对象超过服务端同步渲染的大小上限。
//
// 放在共享存储契约中，兼容进程内驱动与跨进程存储插件的 errors.Is 判定。
var ErrThumbTooLarge = errors.New("storage: object too large for server-side rendering")

// IsValidUsage 判断用途是否受支持。
func IsValidUsage(u Usage) bool {
	for _, item := range AllUsages() {
		if item == u {
			return true
		}
	}
	return false
}

// Caps 描述驱动的能力集合。
//
// 上层据此选择路径：能力不足时退回「下载到本地 → 处理 → 回传」的通用流程，
// 这是让 vips / ffmpeg 这类强依赖本地路径的消费者在远端存储下仍能工作的关键。
type Caps struct {
	// RangeRead 支持按 offset/length 读取，缺失时 Range 请求需全量下载后裁剪。
	RangeRead bool
	// Append 支持追加写，缺失时追加需「读全量 + 重写」。
	Append bool
	// AtomicMove 支持原子改名，缺失时 HLS 切片落盘需改为「直接写目标 key」。
	AtomicMove bool
	// LocalPath 对象本身就在本地文件系统上，可把路径直接交给 vips / ffmpeg。
	LocalPath bool
}

// ObjectInfo 描述一个存储对象的元信息。
type ObjectInfo struct {
	// Key 逻辑 key。
	Key string
	// Size 字节数。
	Size int64
	// ModTime Unix 秒。
	ModTime int64
	// ETag 内容标识（如 MD5、S3 ETag），不可用时为空。
	ETag string
}

// Storage 是可插拔存储的统一接口。
//
// 实现约定：
//   - key 一律使用 POSIX 风格逻辑路径（见 key.go），实现内部自行映射到真实寻址方式；
//   - 读取方法返回的 ReadCloser 由调用方负责关闭；
//   - 方法应尊重 ctx 的取消与超时；
//   - Get 必须遵守 offset/length 语义。Caps().RangeRead 只表示底层能高效地做
//     区间读（便于上层优化），不表示可以忽略 offset —— 不支持区间读的驱动
//     需要在 Get 内部自行落地后定位，从而让上层代码无需按驱动分支。
type Storage interface {
	// Name 返回驱动名，如 "local" / "s3" / "webdav"。
	Name() string
	// Caps 返回能力集合。
	Caps() Caps
	// Health 做一次轻量可用性探测，供健康检查与配置校验使用。
	Health(ctx context.Context) error

	// Put 写入整个对象，size 为内容长度（未知可传 -1）。
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	// Get 读取对象。offset < 0 表示从头读取全量；length <= 0 表示读到末尾。
	Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	// Stat 查询对象元信息，不存在时返回 ErrNotExist。
	Stat(ctx context.Context, key string) (ObjectInfo, error)
	// Exists 判断对象是否存在。
	Exists(ctx context.Context, key string) (bool, error)
	// Delete 删除单个对象。
	Delete(ctx context.Context, key string) error

	// Materialize 把远端对象落到本地临时文件，返回本地路径与清理函数。
	//
	// 这是兼容 vips / ImageMagick / ffmpeg 的关键：它们只接受真实本地路径。
	// 本地驱动可直接返回原路径且清理函数为空操作。
	Materialize(ctx context.Context, key string, tmpDir string) (string, func(), error)
}
