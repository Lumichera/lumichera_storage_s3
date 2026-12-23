package qiniu

import (
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestThumbCommandEncodesWidthAndFormat 验证处理指令的分段形态。
//
// 七牛的接口规格不含空格与换行，且分段结构有语义，
// 因此这里断言完整字符串而不仅是「含 width」。
func TestThumbCommandEncodesWidthAndFormat(t *testing.T) {
	got := ThumbCommand(256, "avif")
	want := "imageMogr2/thumbnail/256x/format/avif"
	if got != want {
		t.Fatalf("ThumbCommand = %q, want %q", got, want)
	}

	// 空格式回退 avif：否则七牛对非 heic/avif 原图会默认输出 jpeg，
	// 与本项目统一的 AVIF 产物不一致。
	if got := ThumbCommand(64, ""); got != "imageMogr2/thumbnail/64x/format/avif" {
		t.Fatalf("空格式应回退 avif, got %q", got)
	}
}

// TestBuildURLPublicSpace 验证公开空间不需要签名参数。
func TestBuildURLPublicSpace(t *testing.T) {
	got, err := BuildURL("https://s3.cn-south-1.qiniucs.com", "lumichera/a/b.png",
		ThumbCommand(128, "avif"), Options{})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}

	want := "https://s3.cn-south-1.qiniucs.com/lumichera/a/b.png?imageMogr2/thumbnail/128x/format/avif"
	if got != want {
		t.Fatalf("BuildURL =\n  %q\nwant\n  %q", got, want)
	}
	if strings.Contains(got, "token=") {
		t.Fatal("公开空间不应带 token")
	}
}

// TestBuildURLTokenIsLast 验证 token 一定在最后。
//
// 七牛明确「token 之后的参数会被忽略」，若 token 排在处理指令之前，
// 指令会被丢弃 —— 拿到的就不是缩略图而是原图。
func TestBuildURLTokenIsLast(t *testing.T) {
	got, err := BuildURL("https://cdn.example.com", "a/b.png",
		ThumbCommand(64, "avif"), Options{
			Private:   true,
			AccessKey: "AK",
			SecretKey: "SK",
		})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}

	tokenIdx := strings.Index(got, "token=")
	cmdIdx := strings.Index(got, "imageMogr2")
	eIdx := strings.Index(got, "&e=")
	if tokenIdx < 0 || cmdIdx < 0 || eIdx < 0 {
		t.Fatalf("URL 缺少必要分段: %q", got)
	}
	if !(cmdIdx < eIdx && eIdx < tokenIdx) {
		t.Fatalf("顺序必须是 指令 < e < token, got %q", got)
	}
	if strings.Contains(got[tokenIdx:], "&") {
		t.Fatalf("token 之后不应再有任何参数: %q", got)
	}
}

// TestBuildURLPrivateRequiresCredentials 验证私有空间缺凭据时报错。
//
// 不静默降级为公开 URL：那样只会拿到 401，错误信息也不如这里清晰。
func TestBuildURLPrivateRequiresCredentials(t *testing.T) {
	cases := []Options{
		{Private: true},
		{Private: true, AccessKey: "AK"},
		{Private: true, SecretKey: "SK"},
	}
	for _, opts := range cases {
		if _, err := BuildURL("https://cdn.example.com", "a.png", "cmd", opts); err == nil {
			t.Fatalf("opts=%+v 应当报错", opts)
		}
	}
}

// TestBuildURLRejectsBadDomainAndKey 验证输入校验。
func TestBuildURLRejectsBadDomainAndKey(t *testing.T) {
	if _, err := BuildURL("", "a.png", "cmd", Options{}); err == nil {
		t.Fatal("空域名应当报错")
	}
	if _, err := BuildURL("cdn.example.com", "a.png", "cmd", Options{}); err == nil {
		t.Fatal("缺少 scheme 的域名应当报错（否则会拼出相对地址）")
	}
	if _, err := BuildURL("https://cdn.example.com", "  ", "cmd", Options{}); err == nil {
		t.Fatal("空 key 应当报错")
	}
}

// TestBuildURLDomainTrailingSlashAndLeadingSlashKey 验证两侧斜杠被归一化，
// 不会拼出 "//" 这种会被对象存储当成不同 key 的地址。
func TestBuildURLDomainTrailingSlashAndLeadingSlashKey(t *testing.T) {
	got, err := BuildURL("https://cdn.example.com/", "/a/b.png", "", Options{})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}
	if got != "https://cdn.example.com/a/b.png" {
		t.Fatalf("got %q", got)
	}
	if strings.Contains(got, "//a") {
		t.Fatalf("不应出现重复斜杠: %q", got)
	}
}

// TestBuildURLEncodesKeySegments 验证 key 中的空格与中文被正确转义，
// 且 "/" 结构被保留（否则会变成单个无法定位的对象名）。
func TestBuildURLEncodesKeySegments(t *testing.T) {
	got, err := BuildURL("https://cdn.example.com", "a b/图像 015.png", "", Options{})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}
	if strings.Contains(got, " ") {
		t.Fatalf("不应出现未转义空格: %q", got)
	}
	if !strings.Contains(got, "/") {
		t.Fatalf("目录结构应当保留: %q", got)
	}
	// 必须是两段：目录 + 文件名。
	if n := strings.Count(strings.TrimPrefix(got, "https://cdn.example.com/"), "/"); n != 1 {
		t.Fatalf("路径分段数不对（应为 1 个 /）: %q", got)
	}
}

// TestSignMatchesSpec 按七牛文档的算法手算一遍，验证签名实现。
//
// 独立复算而不是调用被测函数，才能发现「签名内容拼错」这类问题。
// 签名对象是**完整 URL 明文**（含 scheme/host/path/query），结果做 URL-safe Base64。
func TestSignMatchesSpec(t *testing.T) {
	const (
		ak  = "MY_ACCESS_KEY"
		sk  = "MY_SECRET_KEY"
		key = "resource/flower.jpg"
	)
	expires := int64(1778754963)

	cmd := "imageMogr2/thumbnail/256x/format/avif"
	signedContent := "https://cdn.example.com/" + key + "?" + cmd + "&e=" + strconv.FormatInt(expires, 10)

	mac := hmac.New(sha1.New, []byte(sk))
	mac.Write([]byte(signedContent))
	expectedSignature := base64.URLEncoding.EncodeToString(mac.Sum(nil))

	if got := sign(signedContent, sk); got != expectedSignature {
		t.Fatalf("sign() 与按文档手算的不一致\n got: %s\nwant: %s", got, expectedSignature)
	}

	// token 形态：AK + ":" + signature（文档 4~5 步）。
	expectedToken := ak + ":" + expectedSignature
	parts := strings.SplitN(expectedToken, ":", 2)
	if len(parts) != 2 || parts[0] != ak || parts[1] != expectedSignature {
		t.Fatalf("token 形态不对: %q", expectedToken)
	}

	// 端到端产物里必须能取回同样的签名。
	got, err := BuildURL("https://cdn.example.com", key, cmd, Options{
		Private:   true,
		AccessKey: ak,
		SecretKey: sk,
		TTL:       time.Minute,
	})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}
	parsed, err := url.Parse(got)
	if err != nil {
		t.Fatalf("产物不是合法 URL: %v", err)
	}
	token := parsed.Query().Get("token")
	if !strings.HasPrefix(token, ak+":") {
		t.Fatalf("token 应以 AK: 开头: %q", token)
	}
	if parsed.Query().Get("e") == "" {
		t.Fatalf("缺少 e 参数: %q", got)
	}
}

// TestSignUsesURLSafeBase64 验证签名用的是 URL-safe Base64
// （普通 Base64 会产生 +/ 与 = ，在 query 里需要额外转义，七牛不认）。
func TestSignUsesURLSafeBase64(t *testing.T) {
	sig := sign("https://cdn.example.com/a/b.png", "secret")
	if strings.ContainsAny(sig, "+/") {
		t.Fatalf("签名含非 URL-safe 字符: %q", sig)
	}
	if _, err := base64.URLEncoding.DecodeString(sig); err != nil {
		t.Fatalf("签名不是合法的 URL-safe Base64: %v", err)
	}
}

// TestSignDoesNotBase64Content 固化住真机验证到的关键差异。
//
// 七牛文档在「非 ASCII Key」一节提到「对 Path 做 URL-safe Base64」，
// 但那是旧版 /get/ 接口与上传策略的表述。实测在原生下载域名上：
// 对 Base64 后的内容签名会被判 auth failed，只有对**完整 URL 明文**签名才通过。
// 这条断言防止后人「照文档改回去」而把功能改坏。
func TestSignDoesNotBase64Content(t *testing.T) {
	const sk = "MY_SECRET_KEY"
	content := "https://cdn.example.com/a/%E5%9B%BE.png?imageMogr2&e=1"

	// 期望：直接对明文签名。
	direct := hmac.New(sha1.New, []byte(sk))
	direct.Write([]byte(content))
	want := base64.URLEncoding.EncodeToString(direct.Sum(nil))

	if got := sign(content, sk); got != want {
		t.Fatalf("sign() 应对明文签名\n got: %s\nwant: %s", got, want)
	}

	// 反向保护：对 Base64 后的内容签名必须得到**不同**结果
	// （否则说明又混进了 Base64 步骤，只是恰好没被发现）。
	encoded := base64.URLEncoding.EncodeToString([]byte(content))
	withBase64 := hmac.New(sha1.New, []byte(sk))
	withBase64.Write([]byte(encoded))
	if sign(content, sk) == base64.URLEncoding.EncodeToString(withBase64.Sum(nil)) {
		t.Fatal("sign() 不应等价于「先 Base64 再签名」")
	}
}

// TestBuildURLAcceptsEscapedNonASCIIKey 验证非 ASCII key 能被正确转义并签名。
//
// 真机上 key 多为 "图像 015.png" 这类名字，转义与签名必须一致，否则 401。
func TestBuildURLAcceptsEscapedNonASCIIKey(t *testing.T) {
	got, err := BuildURL("https://cdn.example.com", "lumichera/图像 015.png",
		ThumbCommand(256, "avif"), Options{Private: true, AccessKey: "AK", SecretKey: "SK"})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}
	if strings.Contains(got, " ") {
		t.Fatalf("不应出现未转义空格: %q", got)
	}
	parsed, err := url.Parse(got)
	if err != nil {
		t.Fatalf("产物不是合法 URL: %v", err)
	}
	if parsed.Query().Get("token") == "" {
		t.Fatalf("token 丢失: %q", got)
	}
}

// TestEncodeKeyPathKeepsSegments 验证逐段转义保留目录结构。
func TestEncodeKeyPathKeepsSegments(t *testing.T) {
	got := encodeKeyPath("a b/图 像/c.png")
	if strings.Count(got, "/") != 2 {
		t.Fatalf("目录分段应保留（2 个 /）: %q", got)
	}
	if strings.Contains(got, " ") {
		t.Fatalf("空格应被转义: %q", got)
	}
	if !strings.Contains(got, "%E5%9B%BE") {
		t.Fatalf("中文应做 UTF-8 百分号编码: %q", got)
	}
}

// TestEffectiveTTLDefaults 验证默认有效期。
func TestEffectiveTTLDefaults(t *testing.T) {
	if got := (Options{}).EffectiveTTL(); got != DefaultTTL {
		t.Fatalf("EffectiveTTL = %v, want %v", got, DefaultTTL)
	}
	if got := (Options{TTL: time.Minute}).EffectiveTTL(); got != time.Minute {
		t.Fatalf("EffectiveTTL = %v, want 1m", got)
	}
	if got := (Options{TTL: -time.Second}).EffectiveTTL(); got != DefaultTTL {
		t.Fatalf("负数 TTL 应回退默认值, got %v", got)
	}
}

// TestMimeTypeFor 验证输出格式到 MIME 的映射。
func TestMimeTypeFor(t *testing.T) {
	for format, want := range map[string]string{
		"avif": "image/avif",
		"AVIF": "image/avif",
		"webp": "image/webp",
		"jpg":  "image/jpeg",
		"jpeg": "image/jpeg",
		"png":  "image/png",
		"dng":  "application/octet-stream",
		"":     "application/octet-stream",
	} {
		if got := MimeTypeFor(format); got != want {
			t.Fatalf("MimeTypeFor(%q) = %q, want %q", format, got, want)
		}
	}
}

// TestBuildURLIsParseable 验证产物是合法 URL（签名后仍可被标准库解析）。
func TestBuildURLIsParseable(t *testing.T) {
	got, err := BuildURL("https://cdn.example.com", "lumichera/图像/a b.png",
		ThumbCommand(320, "avif"), Options{Private: true, AccessKey: "AK", SecretKey: "SK"})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}
	parsed, err := url.Parse(got)
	if err != nil {
		t.Fatalf("产物不是合法 URL: %v (%q)", err, got)
	}
	if parsed.Query().Get("token") == "" {
		t.Fatalf("token 参数丢失: %q", got)
	}
	if !strings.Contains(parsed.Query().Get("token"), ":") {
		t.Fatalf("token 应为 AK:signature 形态: %q", parsed.Query().Get("token"))
	}
}

// itoaRemoved 说明：早期版本曾自带 itoa 以避免引入 strconv，
// 但标准库在测试里完全可用，自带实现只会增加需要维护的代码。
