package s3

import (
	"fmt"
	"strconv"
	"strings"

	"lumichera_storage_s3/internal/sdk/core/storage"
)

// parseConfig 把注册表传入的驱动选项解析为 S3 配置。
//
// 除标准字段外，兼容几组常见别名，便于直接迁移既有配置：
//
//	bucket        ← bucket / bucket_name
//	access_key    ← access_key / access_key_id / ak
//	secret_key    ← secret_key / secret_access_key / sk
//	region        ← region / location
//	path_style    ← path_style / force_path_style / use_path_style
//	insecure      ← insecure / skip_tls_verify
//	disable_ssl   ← disable_ssl / plain_http
func parseConfig(opts storage.Options) (Config, error) {
	settings := flattenSettings(opts.Settings)

	prefixField := "root"
	rawPrefix := opts.Root
	if strings.TrimSpace(settings["key_prefix"]) != "" {
		prefixField = "settings.key_prefix"
		rawPrefix = settings["key_prefix"]
	}
	keyPrefix, err := normalizeKeyPrefix(rawPrefix)
	if err != nil {
		return Config{}, storage.FieldError(prefixField, fmt.Errorf("%w: %v", storage.ErrInvalidRequest, err))
	}

	cfg := Config{
		Endpoint: strings.TrimSpace(firstNonEmpty(settings["endpoint"], settings["url"], settings["host"])),
		Region:   strings.TrimSpace(firstNonEmpty(settings["region"], settings["location"])),
		Bucket:   strings.TrimSpace(firstNonEmpty(settings["bucket"], settings["bucket_name"])),
		AccessKey: strings.TrimSpace(firstNonEmpty(
			settings["access_key"], settings["access_key_id"], settings["ak"])),
		SecretKey: strings.TrimSpace(firstNonEmpty(
			settings["secret_key"], settings["secret_access_key"], settings["sk"])),
		SessionToken: strings.TrimSpace(firstNonEmpty(settings["session_token"], settings["token"])),
		StorageClass: strings.TrimSpace(settings["storage_class"]),
		// root 与 key_prefix 等价：都表示对象键前缀，key_prefix 优先于 root，
		// 便于与 local / webdav 驱动的 root 语义保持一致。
		KeyPrefix: keyPrefix,
	}

	if cfg.PathStyle, err = boolSetting(settings, "path_style", "force_path_style", "use_path_style"); err != nil {
		return Config{}, err
	}
	if cfg.Insecure, err = boolSetting(settings, "insecure", "skip_tls_verify"); err != nil {
		return Config{}, err
	}
	if cfg.DisableSSL, err = boolSetting(settings, "disable_ssl", "plain_http"); err != nil {
		return Config{}, err
	}

	if cfg.PartSize, err = int64Setting(settings, "part_size"); err != nil {
		return Config{}, err
	}
	if cfg.Concurrency, err = intSetting(settings, "concurrency"); err != nil {
		return Config{}, err
	}

	// 服务端渲染（可选能力）。
	cfg.RenderDomain = strings.TrimSpace(firstNonEmpty(settings["render_domain"], settings["render_endpoint"]))
	if cfg.RenderThumb, err = boolSetting(settings, "render_thumb", "server_thumb"); err != nil {
		return Config{}, err
	}
	if cfg.RenderPrivate, err = boolSetting(settings, "render_private", "render_need_token"); err != nil {
		return Config{}, err
	}
	if cfg.RenderTTLSeconds, err = intSetting(settings, "render_ttl"); err != nil {
		return Config{}, err
	}
	// 配了域名即视为想启用：否则会出现「域名填了但没开开关」的静默无效配置。
	if cfg.RenderDomain != "" && !renderThumbExplicitlySet(settings) {
		cfg.RenderThumb = true
	}

	if cfg.Bucket == "" {
		return Config{}, storage.FieldError("settings.bucket", fmt.Errorf("%w: s3 requires settings.bucket", storage.ErrInvalidRequest))
	}
	return cfg, nil
}

// normalizeKeyPrefix 规范化并校验对象键前缀，拒绝 NUL 与 ".." 越界路径段。
func normalizeKeyPrefix(raw string) (string, error) {
	if strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("key prefix contains null byte")
	}
	norm := storage.Normalize(raw)
	if norm == "" {
		return "", nil
	}
	segments := strings.Split(norm, "/")
	cleaned := make([]string, 0, len(segments))
	for _, seg := range segments {
		switch seg {
		case "", ".":
			continue
		case "..":
			return "", fmt.Errorf("key prefix %q must not contain '..'", raw)
		default:
			cleaned = append(cleaned, seg)
		}
	}
	return strings.Join(cleaned, "/"), nil
}

// renderThumbExplicitlySet 判断用户是否显式写了 render_thumb。
//
// 用于区分「没写」（此时配了域名就默认开启）与「显式写了 false」
// （用户明确不想要服务端渲染，必须尊重）。
func renderThumbExplicitlySet(settings map[string]string) bool {
	for _, key := range []string{"render_thumb", "server_thumb"} {
		if _, ok := settings[key]; ok {
			return true
		}
	}
	return false
}

// flattenSettings 把任意来源的 settings 归一化为小写字符串映射。
func flattenSettings(raw map[string]any) map[string]string {
	if len(raw) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(raw))
	for key, value := range raw {
		text, ok := stringify(value)
		if !ok {
			continue
		}
		out[strings.ToLower(strings.TrimSpace(key))] = text
	}
	return out
}

func stringify(value any) (string, bool) {
	switch v := value.(type) {
	case nil:
		return "", false
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case int:
		return strconv.Itoa(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	default:
		return "", false
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func boolSetting(settings map[string]string, keys ...string) (bool, error) {
	canonical := keys[0]
	for _, key := range keys {
		raw, ok := settings[key]
		if !ok || strings.TrimSpace(raw) == "" {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "1", "true", "yes", "on":
			return true, nil
		case "0", "false", "no", "off":
			return false, nil
		default:
			return false, storage.FieldError("settings."+canonical, fmt.Errorf("%w: invalid boolean for %s: %q", storage.ErrInvalidRequest, key, raw))
		}
	}
	return false, nil
}

func intSetting(settings map[string]string, key string) (int, error) {
	raw := strings.TrimSpace(settings[key])
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, storage.FieldError("settings."+key, fmt.Errorf("%w: invalid integer for %s: %q", storage.ErrInvalidRequest, key, raw))
	}
	if value < 0 {
		return 0, storage.FieldError("settings."+key, fmt.Errorf("%w: %s must not be negative, got %d", storage.ErrInvalidRequest, key, value))
	}
	return value, nil
}

func int64Setting(settings map[string]string, key string) (int64, error) {
	raw := strings.TrimSpace(settings[key])
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, storage.FieldError("settings."+key, fmt.Errorf("%w: invalid integer for %s: %q", storage.ErrInvalidRequest, key, raw))
	}
	if value < 0 {
		return 0, storage.FieldError("settings."+key, fmt.Errorf("%w: %s must not be negative, got %d", storage.ErrInvalidRequest, key, value))
	}
	return value, nil
}
