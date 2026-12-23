package qiniu

import (
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// 真机验证：确认七牛服务端接受本包生成的签名与处理指令。
//
// 默认跳过。启用方式：
//
//	$env:QINIU_RENDER_LIVE   = "1"
//	$env:QINIU_RENDER_DOMAIN = "https://lumicheratest.kodo-cn-south-1.qiniucs.com"
//	$env:QINIU_AK            = "<AccessKey>"
//	$env:QINIU_SK            = "<SecretKey>"
//	$env:QINIU_KEY           = "lumichera/file/Files/<md5>/<fileId>.0.chunk.task"   # 可选
//
// 为什么必须做真机验证：单测只能证明「按我理解的算法算对了」，
// 无法证明七牛服务端认同这套算法。历史上这里就踩过一次 ——
// 文档在「非 ASCII Key」一节提到对 Path 做 URL-safe Base64，
// 照做之后服务端一律返回 download token auth failed。
func TestLiveRenderThumb(t *testing.T) {
	if strings.TrimSpace(os.Getenv("QINIU_RENDER_LIVE")) == "" {
		t.Skip("设置 QINIU_RENDER_LIVE=1 才会执行真机测试")
	}

	domain := requiredEnv(t, "QINIU_RENDER_DOMAIN")
	ak := requiredEnv(t, "QINIU_AK")
	sk := requiredEnv(t, "QINIU_SK")
	key := strings.TrimSpace(os.Getenv("QINIU_KEY"))
	if key == "" {
		t.Skip("未提供 QINIU_KEY，跳过（无法确定要渲染哪个对象）")
	}

	// 逐档验证：thumb_resolution 的全部档位都应能渲染，
	// 否则运行期会在某个分辨率上持续回退本地生成而无人察觉。
	for _, width := range []int{64, 128, 256, 320, 640, 1024, 1280} {
		url, err := BuildURL(domain, key, ThumbCommand(width, "avif"), Options{
			Private:   true,
			AccessKey: ak,
			SecretKey: sk,
		})
		if err != nil {
			t.Fatalf("width=%d BuildURL: %v", width, err)
		}

		status, contentType, body := getWithTimeout(t, url)
		if status != http.StatusOK {
			t.Fatalf("width=%d 渲染失败: status=%d body=%s", width, status, truncate(body, 300))
		}
		if !strings.HasPrefix(contentType, "image/") {
			t.Fatalf("width=%d Content-Type = %q，期望 image/*", width, contentType)
		}
		t.Logf("width=%-4d ✓ %s (%d bytes)", width, contentType, len(body))
	}
}

// TestLiveRenderRejectsBase64Scheme 证明「对 Base64 内容签名」这条路是错的。
//
// 这条测试把踩坑过程固化下来：七牛文档在「非 ASCII Key」一节提到对 Path
// 做 URL-safe Base64，但照做之后服务端一律返回 download token auth failed。
// 若哪天有人「照文档改回去」，这里会立刻失败。
func TestLiveRenderRejectsBase64Scheme(t *testing.T) {
	if strings.TrimSpace(os.Getenv("QINIU_RENDER_LIVE")) == "" {
		t.Skip("设置 QINIU_RENDER_LIVE=1 才会执行真机测试")
	}

	domain := requiredEnv(t, "QINIU_RENDER_DOMAIN")
	ak := requiredEnv(t, "QINIU_AK")
	sk := requiredEnv(t, "QINIU_SK")
	key := strings.TrimSpace(os.Getenv("QINIU_KEY"))
	if key == "" {
		t.Skip("未提供 QINIU_KEY，跳过")
	}

	// 正确方案必须成功。
	correct, err := BuildURL(domain, key, ThumbCommand(256, "avif"), Options{
		Private:   true,
		AccessKey: ak,
		SecretKey: sk,
	})
	if err != nil {
		t.Fatalf("BuildURL: %v", err)
	}
	if status, _, _ := getWithTimeout(t, correct); status != http.StatusOK {
		t.Fatalf("正确方案应当成功，实际 status=%d", status)
	}

	// 错误方案（先对签名内容做 Base64）必须失败。
	wrong := buildBase64SchemeURL(domain, key, 256, ak, sk)
	status, _, body := getWithTimeout(t, wrong)
	if status == http.StatusOK {
		t.Fatalf("对 Base64 内容签名的方案竟然通过了（说明服务端两种都接受，本条断言已失效）: %s",
			truncate(body, 200))
	}
	t.Logf("错误方案按预期被拒绝: status=%d body=%s", status, truncate(body, 160))
}

// buildBase64SchemeURL 按「先 Base64 再签名」的错误算法拼一个 URL，仅用于对照实验。
func buildBase64SchemeURL(domain, key string, width int, ak, sk string) string {
	expires := time.Now().Add(5 * time.Minute).Unix()
	command := ThumbCommand(width, "avif")
	base := strings.TrimRight(domain, "/") + "/" + encodeKeyPath(key) + "?" + command
	withE := base + "&e=" + strconv.FormatInt(expires, 10)

	encoded := base64.URLEncoding.EncodeToString([]byte(key + "?" + command + "&e=" + strconv.FormatInt(expires, 10)))
	mac := hmac.New(sha1.New, []byte(sk))
	mac.Write([]byte(encoded))
	sig := base64.URLEncoding.EncodeToString(mac.Sum(nil))

	return withE + "&token=" + ak + ":" + sig
}

func requiredEnv(t *testing.T, name string) string {
	t.Helper()
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		t.Fatalf("环境变量 %s 未设置", name)
	}
	return value
}

func getWithTimeout(t *testing.T, url string) (int, string, []byte) {
	t.Helper()
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, resp.Header.Get("Content-Type"), body
}

func truncate(s []byte, n int) string {
	if len(s) <= n {
		return string(s)
	}
	return string(s[:n]) + "..."
}
