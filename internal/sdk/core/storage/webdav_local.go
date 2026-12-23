package storage

import (
	"os"
	"strings"
)

// ResolveWebDAVLocalRoot 解析 WebDAV 配置是否指向本机目录。
//
// 长期保留在宿主核心中（不依赖静态 driver/webdav 导入），严格沿用原规则：
//   - base_url / url / endpoint（大小写不敏感）优先，未配时回退 opts.Root；
//   - path_prefix / prefix（大小写不敏感），未配且 opts.Root 与 base_url 不同时回退 opts.Root；
//   - Windows 盘符路径（Z:\ 或 Z:/）或 Unix 绝对路径（/mnt/... 且非 //...）视为本地路径。
func ResolveWebDAVLocalRoot(opts Options) (string, bool) {
	baseURL := firstFoldedString(opts.Settings, "base_url", "url", "endpoint")
	pathPrefix := firstFoldedString(opts.Settings, "path_prefix", "prefix")
	root := strings.TrimSpace(opts.Root)

	if baseURL == "" {
		baseURL = root
	} else if pathPrefix == "" && root != "" && root != baseURL {
		pathPrefix = strings.Trim(root, "/")
	}
	if baseURL == "" || !IsWebDAVLocalPath(baseURL) {
		return "", false
	}
	if pathPrefix != "" {
		return JoinWebDAVLocalRoot(baseURL, pathPrefix), true
	}
	return baseURL, true
}

// NewWebDAVLocalDriver 当 WebDAV 配置为本机目录模式时构造内置 localDriver（保留 LocalPath 与合并布局）。
func NewWebDAVLocalDriver(name string, opts Options) (Storage, bool, error) {
	localRoot, ok := ResolveWebDAVLocalRoot(opts)
	if !ok {
		return nil, false, nil
	}
	drv, err := NewLocalDriver(name, localRoot)
	if err != nil {
		return nil, true, err
	}
	return drv, true, nil
}

// IsWebDAVLocalPath 判断 WebDAV 地址是否代表本机文件系统目录而非 http(s) URL。
func IsWebDAVLocalPath(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" || strings.Contains(s, "://") {
		return false
	}
	if len(s) >= 2 && s[1] == ':' {
		return true
	}
	return strings.HasPrefix(s, "/") && !strings.HasPrefix(s, "//")
}

// JoinWebDAVLocalRoot 沿用历史 WebDAV 本地目录与 path_prefix 的拼接语义。
func JoinWebDAVLocalRoot(root, prefix string) string {
	sep := string(os.PathSeparator)
	root = strings.TrimRight(root, `/\`)
	prefix = strings.Trim(prefix, `/\`)
	if prefix == "" {
		return root
	}
	return root + sep + strings.ReplaceAll(prefix, "/", sep)
}

func firstFoldedString(values map[string]any, keys ...string) string {
	if len(values) == 0 {
		return ""
	}
	folded := make(map[string]any, len(values))
	for k, v := range values {
		folded[strings.ToLower(strings.TrimSpace(k))] = v
	}
	for _, key := range keys {
		raw, ok := folded[strings.ToLower(key)]
		if !ok || raw == nil {
			continue
		}
		if s, ok := raw.(string); ok {
			if s = strings.TrimSpace(s); s != "" {
				return s
			}
		}
	}
	return ""
}
