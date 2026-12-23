// Package storage 提供可插拔的文件存储抽象。
//
// 设计目标：业务代码只依赖 Storage 接口，不再直接调用 os / core/file，
// 从而支持在本地磁盘、NAS（SMB / 挂载点）、网盘、对象存储之间按配置切换。
//
// 兼容性约定（重要）：
//   - key 是 POSIX 风格的逻辑路径（如 "./file/Files/<md5>/12.0.chunk.task"），
//     由本文件的工具函数生成，跨平台稳定；
//   - 内置 local 驱动把 key 还原为本地路径直接使用，因此与历史上把 dir/name
//     交给 os 的行为逐字节一致；
//   - 未显式配置时注册表默认全部路由到 local 直通驱动，保证零行为变更。
package storage

import (
	"fmt"
	"regexp"
	"strings"
)

// ChunkBaseName 是分块文件名的后缀。
const ChunkBaseName = "chunk.task"

// KeySeparator 是 key 使用的分隔符，固定为 POSIX 的 "/"。
const KeySeparator = "/"

var chunkFileNamePattern = regexp.MustCompile(`^\d+\.chunk\.task$`)

// ParseChunkFileName 解析分块对象名 "{index}.chunk.task"，返回非负分块序号。
func ParseChunkFileName(name string) (int64, bool) {
	base := BaseName(name)
	if !chunkFileNamePattern.MatchString(base) {
		return 0, false
	}
	numStr := strings.TrimSuffix(base, "."+ChunkBaseName)
	var index int64
	for i := 0; i < len(numStr); i++ {
		d := int64(numStr[i] - '0')
		if index > (1<<62-1)/10 {
			return 0, false
		}
		index = index*10 + d
	}
	return index, true
}

// ChunkFileName 返回分块对象名，格式为 "{index}.chunk.task"。
func ChunkFileName(index int64) string {
	return fmt.Sprintf("%d.%s", index, ChunkBaseName)
}

// CalcChunkCount 用纯整数计算文件的分片数量，避免浮点精度损失与加法溢出。
//   - size < 0 || chunkSize <= 0: 元数据无效，返回 (0, false)
//   - size == 0 && chunkSize > 0: 合法零字节文件，返回 (0, true)，不推断存在第 0 片
//   - size > 0 && chunkSize > 0: 返回 (1 + (size-1)/chunkSize, true)
func CalcChunkCount(size, chunkSize int64) (int64, bool) {
	if size < 0 || chunkSize <= 0 {
		return 0, false
	}
	if size == 0 {
		return 0, true
	}
	return 1 + (size-1)/chunkSize, true
}

// ExpectedChunkSize 校验分片下标 index 的合法性并返回该片期望的精确字节数（末片返回剩余字节数）。
func ExpectedChunkSize(size, chunkSize, index int64) (int64, bool) {
	count, ok := CalcChunkCount(size, chunkSize)
	if !ok || index < 0 || index >= count {
		return 0, false
	}
	if index < count-1 {
		return chunkSize, true
	}
	if rem := size % chunkSize; rem != 0 {
		return rem, true
	}
	return chunkSize, true
}

// Join 用 POSIX 分隔符拼接 key 片段，跳过空片段。
//
// 与 core/file.FilePath 的区别有两点：
//   - 分隔符固定为 "/"，不随平台变化，保证 key 可跨平台持久化；
//   - 只做分隔符归一化，不做 path.Clean，因此会保留 "./" 这类前缀，
//     使本地驱动还原出的路径与历史路径完全一致。
//
// 兼容 UNC：仅首个片段的前导双斜杠会被保留。
func Join(names ...string) string {
	parts := make([]string, 0, len(names))
	for _, name := range names {
		part := Normalize(name)
		if part == "" {
			continue
		}
		// UNC 前缀只允许出现在首个片段，其余片段统一去掉前导斜杠。
		if len(parts) > 0 {
			part = strings.TrimLeft(part, KeySeparator)
			if part == "" {
				continue
			}
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, KeySeparator)
}

// ObjectKey 由逻辑目录和对象名生成存储 key。
func ObjectKey(dir, name string) string {
	return Join(dir, name)
}

// ChunkKey 返回某个分块对象的 key，格式为 "{dir}/{index}.chunk.task"。
func ChunkKey(dir string, index int64) string {
	return Join(dir, ChunkFileName(index))
}

// UploadingSuffix 是本地合并占位文件的后缀。
//
// 上传期间分片直接写入 "chunk.task.uploading"，全部分片确认后
// 才原子重命名为 "chunk.task"。占位文件不是业务可读副本。
const UploadingSuffix = ".uploading"

// TempObjectMarker 出现在本地在途临时产物名中（如 ".uploading-<ts>-<rand>"）。
const TempObjectMarker = "uploading"

// MergedFileName 返回本地合并文件的正式对象名，固定为 "chunk.task"。
func MergedFileName() string {
	return ChunkBaseName
}

// MergedUploadingFileName 返回本地合并占位文件的对象名，固定为 "chunk.task.uploading"。
func MergedUploadingFileName() string {
	return MergedFileName() + UploadingSuffix
}

// MergedKey 返回本地合并文件的 key，格式为 "{dir}/chunk.task"。
func MergedKey(dir string) string {
	return Join(dir, MergedFileName())
}

// MergedUploadingKey 返回本地合并占位文件的 key，格式为 "{dir}/chunk.task.uploading"。
func MergedUploadingKey(dir string) string {
	return Join(dir, MergedUploadingFileName())
}

// IsUploadingPlaceholderName 报告对象名是否为本地合并占位文件。
//
// 精确匹配 "chunk.task.uploading"。
func IsUploadingPlaceholderName(name string) bool {
	base := BaseName(name)
	return base == MergedUploadingFileName()
}

// IsManagedObjectName 报告对象名是否为 NAS 目录下的受管对象：
// 包括正式合并文件 chunk.task、占位文件 chunk.task.uploading、
// 独立分片 <index>.chunk.task，以及在途临时文件。
func IsManagedObjectName(name string) bool {
	base := BaseName(name)
	if base == "" {
		return false
	}
	if base == MergedFileName() || base == MergedUploadingFileName() {
		return true
	}
	if chunkFileNamePattern.MatchString(base) {
		return true
	}
	return IsTemporaryObjectName(base)
}

// IsStageTempObjectName 报告对象名是否为单次 Stage 写入产生的瞬态临时文件。
//
// 这类文件只服务于一次写入，进程崩溃后永远不会被 Abort 清理，因此可以按
// 超龄规则回收；它在语义上与承载续传进度的合并占位文件完全不同。
//
// 命中形态只有两种：
//   - TempPath 生成的 "{.<purpose>}-{14 位时间戳}-{6 位随机串}"（如 ".stage-..."、".uploading-..."）；
//   - 历史实现留下的 "uploading-" / "uploading." 拼接名。
//
// 合并占位文件与其它普通隐藏文件都不命中。
func IsStageTempObjectName(name string) bool {
	base := BaseName(name)
	if base == "" || IsUploadingPlaceholderName(base) {
		return false
	}
	if strings.HasPrefix(base, ".") && stageTempSuffixPattern.MatchString(base) {
		return true
	}
	return strings.Contains(base, TempObjectMarker+"-") || strings.Contains(base, TempObjectMarker+".")
}

// stageTempSuffixPattern 匹配 TempPath 生成名字的时间戳与随机串尾部。
var stageTempSuffixPattern = regexp.MustCompile(`-\d{14}-[a-z0-9]{6}$`)

// BaseName 返回 key 的最后一段（不含分隔符）。
func BaseName(key string) string {
	key = Normalize(key)
	if index := strings.LastIndex(key, KeySeparator); index >= 0 {
		return key[index+1:]
	}
	return key
}

// IsTemporaryObjectName 报告对象名是否为「尚未发布/写入途中」的产物。
//
// 供目录占用统计与「本地是否还有可读副本」判断使用，命中形态包括：
//   - 单次 Stage 写入的瞬态临时文件（见 IsStageTempObjectName）；
//   - 本地合并占位文件 "chunk.task.uploading"（见 IsUploadingPlaceholderName）。
//
// 正式分片 "{index}.chunk.task" 与正式合并文件
// "chunk.task" 都不命中，因此可以安全地排除在统计之外。
//
// 注意：这个谓词**不能**直接用于超龄回收。占位文件承载续传进度，
// 暂停上传时可能长时间没有写入，回收必须只用 IsStageTempObjectName。
func IsTemporaryObjectName(name string) bool {
	return IsStageTempObjectName(name) || IsUploadingPlaceholderName(name)
}

// Normalize 把一段路径归一化为 POSIX 风格的 key 片段。
//
// 处理内容：去首尾空白、反斜杠转正斜杠、折叠重复斜杠、去掉结尾斜杠。
// 不做 path.Clean，因此 "./x" 仍是 "./x"。
func Normalize(name string) string {
	s := strings.TrimSpace(name)
	if s == "" {
		return ""
	}

	s = strings.ReplaceAll(s, `\`, KeySeparator)
	s = collapseSlashes(s)
	s = strings.TrimRight(s, KeySeparator)
	return s
}

// NormalizeMD5 归一化 MD5：去除首尾空白并转为小写。
func NormalizeMD5(md5 string) string {
	return strings.ToLower(strings.TrimSpace(md5))
}

// collapseSlashes 折叠重复的 "/"，但保留开头的 UNC 双斜杠。
func collapseSlashes(s string) string {
	prefix := ""
	if strings.HasPrefix(s, "//") {
		prefix = "//"
		s = strings.TrimLeft(s, KeySeparator)
	}
	for strings.Contains(s, "//") {
		s = strings.ReplaceAll(s, "//", KeySeparator)
	}
	return prefix + s
}
