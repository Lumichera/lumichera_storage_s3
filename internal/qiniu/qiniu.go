// Package qiniu 实现七牛云 Kodo 的服务端缩略图渲染。
//
// 与 S3 驱动的区别：七牛的图片处理走「下载 URL + 处理指令」，并且私有空间需要
// 一套**七牛原生**的下载凭证（HMAC-SHA1），与 AWS S3 的 V4 签名无关。
// 关键约束（踩坑点）：
//
//   - 处理指令是**查询参数的一部分**，必须排在 token 之前；token 之后的参数会被忽略；
//   - 签名要对「含 e 参数的完整 URL」计算，因此必须先拼好指令再签名；
//   - key 含中文等非 ASCII 字符时，签名前要对 Path 做一次 URL-safe Base64。
package qiniu

import (
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// Options 是构造渲染 URL 所需的参数。
type Options struct {
	// AccessKey / SecretKey 用于生成私有空间的下载凭证。
	// 空间为公开时可为空。
	AccessKey string
	SecretKey string
	// Private 为 true 时签名并追加 e/token 参数。
	Private bool
	// TTL 是链接有效期，<=0 时使用 DefaultTTL。
	TTL time.Duration
}

// DefaultTTL 是渲染链接的默认有效期。
//
// 比原始文件直链短：渲染是一次 HTTP 往返后即取到字节，不需要给客户端留太久。
const DefaultTTL = 5 * time.Minute

// EffectiveTTL 返回实际使用的有效期。
func (o Options) EffectiveTTL() time.Duration {
	if o.TTL <= 0 {
		return DefaultTTL
	}
	return o.TTL
}

// ThumbCommand 返回生成指定宽度缩略图并输出为 AVIF 的处理指令。
//
// 用 thumbnail/<w>x 按宽度等比缩放，与本地 vips / ImageMagick 的行为一致。
// 显式指定 format/avif：不指定时七牛对非 heic/avif 原图会默认输出 jpeg，
// 而本项目的缩略图统一是 AVIF，格式不一致会让客户端缓存与前端 MIME 判断错乱。
func ThumbCommand(width int, format string) string {
	format = strings.TrimSpace(format)
	if format == "" {
		format = "avif"
	}
	return fmt.Sprintf("imageMogr2/thumbnail/%dx/format/%s", width, format)
}

// BuildURL 拼出「访问地址 + 处理指令（+ 私有签名）」的完整 URL。
//
// domain 必须是**原生 Kodo 访问域名**（源站域名或绑定的加速域名），
// 不能是 S3 兼容端点：s3.<region>.qiniucs.com 只接受 AWS Signature，
// 对 ?e=&token= 形式会回 NotSupportAnonymous / MissingSecurityElement。
func BuildURL(domain, key, command string, opts Options) (string, error) {
	domain = strings.TrimRight(strings.TrimSpace(domain), "/")
	key = strings.TrimLeft(strings.TrimSpace(key), "/")
	if domain == "" {
		return "", fmt.Errorf("qiniu: render domain is empty")
	}
	if key == "" {
		return "", fmt.Errorf("qiniu: render key is empty")
	}
	if !strings.HasPrefix(domain, "http://") && !strings.HasPrefix(domain, "https://") {
		return "", fmt.Errorf("qiniu: render domain %q must start with http:// or https://", domain)
	}

	// 处理指令作为查询参数拼接。这里手工拼而不走 url.Values：
	// Values.Encode 会按字典序重排并转义 "/"，改变七牛要求的分段形态。
	base := domain + "/" + encodeKeyPath(key)
	if command != "" {
		base += "?" + command
	}

	if !opts.Private {
		return base, nil
	}
	if opts.AccessKey == "" || opts.SecretKey == "" {
		return "", fmt.Errorf("qiniu: private space requires access_key and secret_key")
	}

	// 先带上过期时间，再对该串签名 —— 顺序不能反过来，
	// 因为签名内容包含 e 参数本身。
	expires := time.Now().Add(opts.EffectiveTTL()).Unix()
	toSign := fmt.Sprintf("%s&e=%d", base, expires)

	token := opts.AccessKey + ":" + sign(toSign, opts.SecretKey)
	return toSign + "&token=" + token, nil
}

// encodeKeyPath 对对象键做 URL 编码。
//
// 逐段转义并保留 "/" 结构（PathEscape 会把空格转成 %20、中文转成 UTF-8 百分号编码）。
// 服务端按「原始 key」定位对象，因此转义必须与签名内容保持一致。
func encodeKeyPath(key string) string {
	segments := strings.Split(key, "/")
	for i, seg := range segments {
		segments[i] = url.PathEscape(seg)
	}
	return strings.Join(segments, "/")
}

// sign 计算七牛下载凭证里的签名部分。
//
// 算法（经真机验证）：直接对**完整 URL（含 scheme、host、转义后的 path 与 query）**
// 计算 HMAC-SHA1（密钥为 SecretKey），再对**结果**做 URL-safe Base64。
//
// 注意：签名内容不做 Base64。部分七牛文档在「非 ASCII Key」一节提到
// 「对 Path 做一次 URL-safe Base64」，那是针对旧版 /get/ 接口与上传策略的表述；
// 在原生下载域名上这样签会被服务端判为 auth failed（已实测对比 5 种方案）。
func sign(content, secretKey string) string {
	mac := hmac.New(sha1.New, []byte(secretKey))
	mac.Write([]byte(content))
	return base64.URLEncoding.EncodeToString(mac.Sum(nil))
}

// MimeTypeFor 返回缩略图输出格式对应的 MIME 类型。
//
// 用于回写本地缓存时确定 Content-Type，避免前端把 AVIF 当成未知二进制。
func MimeTypeFor(format string) string {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "avif":
		return "image/avif"
	case "webp":
		return "image/webp"
	case "jpeg", "jpg":
		return "image/jpeg"
	case "png":
		return "image/png"
	case "gif":
		return "image/gif"
	case "heif", "heic":
		return "image/heif"
	default:
		return "application/octet-stream"
	}
}
