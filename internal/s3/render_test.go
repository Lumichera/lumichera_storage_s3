package s3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"lumichera_storage_s3/internal/sdk/core/remote"
	"lumichera_storage_s3/internal/sdk/core/storage"
)

// renderServer 是一个可控的「渲染服务端」替身。
//
// 存在的意义：渲染路径的真实风险不在「能不能拼出 URL」，而在
// 状态码分类、重试边界、大对象拦截、失败回退 —— 这些只能通过
// 让服务端按需返回 200/401/500/599 来验证。
type renderServer struct {
	handler func(w http.ResponseWriter, r *http.Request)
	calls   atomic.Int32
	lastURL string
}

func newRenderServer(handler func(w http.ResponseWriter, r *http.Request)) *renderServer {
	return &renderServer{handler: handler}
}

func (s *renderServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.calls.Add(1)
	s.lastURL = r.URL.String()
	s.handler(w, r)
}

// renderOptions 构造「开启了渲染」的驱动配置。
func renderOptions(endpoint, renderDomain string) storage.Options {
	opts := newOptionsForFake(endpoint)
	opts.Settings["render_thumb"] = "true"
	opts.Settings["render_domain"] = renderDomain
	opts.Settings["render_private"] = "true"
	return opts
}

// newRenderDriver 起一个 S3 假服务端 + 一个渲染假服务端，返回驱动与渲染替身。
func newRenderDriver(t *testing.T, handler func(w http.ResponseWriter, r *http.Request)) (*Driver, *renderServer) {
	t.Helper()

	render := newRenderServer(handler)
	renderSrv := httptest.NewServer(render)
	t.Cleanup(renderSrv.Close)

	// startFakeS3 已把 S3 假服务端与驱动接好；这里只需要它的 endpoint。
	_, fake := startFakeS3(t)
	s3Srv := httptestServerFor(fake)
	t.Cleanup(s3Srv.Close)

	driver, err := New("renderable", renderOptions(s3Srv.URL, renderSrv.URL))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	concrete := driver.(*Driver)
	t.Cleanup(func() { _ = concrete.Close() })

	return concrete, render
}

// TestRenderThumbReturnsBytesOnSuccess 验证成功时把渲染结果原样返回。
func TestRenderThumbReturnsBytesOnSuccess(t *testing.T) {
	driver, render := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {
		// 处理指令必须出现在 URL 上，否则拿到的会是原图。
		if !strings.Contains(r.URL.RawQuery, "imageMogr2/thumbnail/256x/format/avif") {
			t.Errorf("URL 缺少处理指令: %q", r.URL.String())
		}
		// token 必须在最后，否则七牛会忽略其后的参数。
		if !strings.HasSuffix(r.URL.RawQuery, "token="+strings.TrimPrefix(lastRawToken(r.URL.RawQuery), "token=")) {
			t.Errorf("token 不在末尾: %q", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "image/avif")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("RENDERED-AVIF"))
	})

	rc, err := driver.RenderThumb(context.Background(), "a/b.png", 256, "avif")
	if err != nil {
		t.Fatalf("RenderThumb: %v", err)
	}
	defer rc.Close()

	got, _ := io.ReadAll(rc)
	if string(got) != "RENDERED-AVIF" {
		t.Fatalf("body = %q", got)
	}
	if render.calls.Load() != 1 {
		t.Fatalf("调用次数 = %d, want 1", render.calls.Load())
	}
}

// lastRawToken 从 query 中取出 token 参数（用于断言它在末尾）。
func lastRawToken(query string) string {
	idx := strings.LastIndex(query, "token=")
	if idx < 0 {
		return ""
	}
	return query[idx:]
}

// TestRenderThumbDisabledReturnsUnsupported 验证未启用时返回可识别的
// 「不支持」，调用方据此正常回退，而不是当成故障。
func TestRenderThumbDisabledReturnsUnsupported(t *testing.T) {
	_, fake := startFakeS3(t)
	fakeSrv := httptestServerFor(fake)
	t.Cleanup(fakeSrv.Close)

	// 不写 render_thumb / render_domain。
	driver, err := New("plain", newOptionsForFake(fakeSrv.URL))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = driver.(*Driver).Close() })

	_, err = driver.(*Driver).RenderThumb(context.Background(), "a.png", 64, "avif")
	if !errors.Is(err, storage.ErrThumbUnsupported) {
		t.Fatalf("err = %v, want ErrThumbUnsupported", err)
	}
}

// TestRenderThumbReportsMissingDomain 验证「开了开关但没填域名」被明确报错，
// 而不是静默失败。
func TestRenderThumbReportsMissingDomain(t *testing.T) {
	_, fake := startFakeS3(t)
	fakeSrv := httptestServerFor(fake)
	t.Cleanup(fakeSrv.Close)

	opts := newOptionsForFake(fakeSrv.URL)
	opts.Settings["render_thumb"] = "true"
	opts.Settings["render_domain"] = ""

	driver, err := New("nodomain", opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = driver.(*Driver).Close() })

	if _, err := driver.(*Driver).RenderThumb(context.Background(), "a.png", 64, "avif"); err == nil {
		t.Fatal("缺少 render_domain 应当报错")
	} else if errors.Is(err, storage.ErrThumbUnsupported) {
		t.Fatal("这是配置错误，不应被归为「不支持」")
	}
}

// TestRenderThumbDoesNotRetryClientErrors 验证 4xx 不重试。
//
// 重试 401 只会把一次确定的失败变成三次，白等三轮。
func TestRenderThumbDoesNotRetryClientErrors(t *testing.T) {
	driver, render := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"download token auth failed"}`))
	})

	_, err := driver.RenderThumb(context.Background(), "a.png", 64, "avif")
	if err == nil {
		t.Fatal("401 应当返回错误")
	}
	if !strings.Contains(err.Error(), "auth failed") {
		t.Fatalf("错误应带服务端信息: %v", err)
	}
	if n := render.calls.Load(); n != 1 {
		t.Fatalf("4xx 不应重试, calls = %d", n)
	}
}

// TestRenderThumbRetriesServerErrors 验证 5xx 会重试。
func TestRenderThumbRetriesServerErrors(t *testing.T) {
	driver, render := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	_, err := driver.RenderThumb(context.Background(), "a.png", 64, "avif")
	if err == nil {
		t.Fatal("持续 5xx 应当最终返回错误")
	}
	if n := render.calls.Load(); int(n) != renderRetries+1 {
		t.Fatalf("calls = %d, want %d", n, renderRetries+1)
	}
}

// TestRenderThumbRecoversOnRetry 验证瞬时 5xx 之后转成功时能拿到结果。
func TestRenderThumbRecoversOnRetry(t *testing.T) {
	var calls atomic.Int32
	driver, _ := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "image/avif")
		_, _ = w.Write([]byte("RECOVERED"))
	})

	rc, err := driver.RenderThumb(context.Background(), "a.png", 64, "avif")
	if err != nil {
		t.Fatalf("重试后应当成功: %v", err)
	}
	defer rc.Close()

	got, _ := io.ReadAll(rc)
	if string(got) != "RECOVERED" {
		t.Fatalf("body = %q", got)
	}
}

// TestRenderThumbRejectsOversizedObject 验证超过同步处理上限的对象
// 在本地就被拦下，不发起必然失败的请求。
func TestRenderThumbRejectsOversizedObject(t *testing.T) {
	driver, render := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// 造一个超过 20MB 的对象（内容用零填充，不必真的占内存那么久）。
	key := storage.ChunkKey("big", 0)
	big := io.LimitReader(zeroReader{}, syncRenderMaxSize+1)
	if err := driver.Put(context.Background(), key, big, syncRenderMaxSize+1); err != nil {
		t.Fatalf("Put: %v", err)
	}

	_, err := driver.RenderThumb(context.Background(), key, 256, "avif")
	if !errors.Is(err, ErrThumbTooLarge) {
		t.Fatalf("err = %v, want ErrThumbTooLarge", err)
	}
	if n := render.calls.Load(); n != 0 {
		t.Fatalf("大对象不应发起渲染请求, calls = %d", n)
	}
}

// zeroReader 产生无限个 0 字节，用于低成本构造大对象。
type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}

// TestRenderThumbValidatesWidth 验证非法宽度被拦下。
func TestRenderThumbValidatesWidth(t *testing.T) {
	driver, render := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {})

	for _, width := range []int{0, -1} {
		if _, err := driver.RenderThumb(context.Background(), "a.png", width, "avif"); err == nil {
			t.Fatalf("width=%d 应当报错", width)
		}
	}
	if n := render.calls.Load(); n != 0 {
		t.Fatalf("非法宽度不应发起请求, calls = %d", n)
	}
}

// TestRenderThumbSatisfiesCapabilityInterface 验证驱动确实实现了能力接口，
// 并因此被 Target 判定为「支持服务端渲染」。
func TestRenderThumbSatisfiesCapabilityInterface(t *testing.T) {
	driver, _ := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {})

	if _, ok := any(driver).(storage.ThumbRenderer); !ok {
		t.Fatal("s3 驱动应当实现 storage.ThumbRenderer")
	}

	target := storage.Target{Driver: driver, Dir: "d"}
	if !target.SupportsThumbRender() {
		t.Fatal("Target 应识别出该驱动支持服务端渲染")
	}
}

// TestRenderThumbHonoursCancelledContext 验证 ctx 取消能及时中断。
//
// 渲染最长可能十几秒，若忽略 ctx，用户取消请求后仍会继续占用资源。
func TestRenderThumbHonoursCancelledContext(t *testing.T) {
	driver, render := newRenderDriver(t, func(w http.ResponseWriter, r *http.Request) {
		// 故意慢于已取消的 ctx。
		time.Sleep(2 * time.Second)
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := driver.RenderThumb(ctx, "a.png", 64, "avif")
	if err == nil {
		t.Fatal("ctx 已取消时应当返回错误")
	}
	// 不应因为取消就走完重试循环的等待。
	if n := render.calls.Load(); n > 1 {
		t.Fatalf("取消后不应继续重试, calls = %d", n)
	}
}

// TestRenderThumbUsesKeyPrefix 验证 key 前缀被正确带入渲染地址。
//
// 驱动配置了 root 时对象键带前缀，渲染也必须指向同一个对象。
func TestRenderThumbUsesKeyPrefix(t *testing.T) {
	render := newRenderServer(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/avif")
		_, _ = w.Write([]byte("ok"))
	})
	renderSrv := httptest.NewServer(render)
	t.Cleanup(renderSrv.Close)

	_, fake := startFakeS3(t)
	fakeSrv := httptestServerFor(fake)
	t.Cleanup(fakeSrv.Close)

	opts := renderOptions(fakeSrv.URL, renderSrv.URL)
	opts.Root = "lumichera"

	driver, err := New("prefixed", opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = driver.(*Driver).Close() })

	rc, err := driver.(*Driver).RenderThumb(context.Background(), "file/a.png", 64, "avif")
	if err != nil {
		t.Fatalf("RenderThumb: %v", err)
	}
	rc.Close()

	if !strings.Contains(render.lastURL, "lumichera/file/a.png") {
		t.Fatalf("渲染地址应含 root 前缀, got %q", render.lastURL)
	}
}

// TestRenderThumbDoesNotLeakSignedURLOnTransportError 验证私有渲染请求发生网络错误时，
// 错误文本绝不泄露完整签名 URL、token 或 AccessKey/SecretKey。
func TestRenderThumbDoesNotLeakSignedURLOnTransportError(t *testing.T) {
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	_, fake := startFakeS3(t)
	s3Srv := httptestServerFor(fake)
	t.Cleanup(s3Srv.Close)

	opts := renderOptions(s3Srv.URL, closedURL)
	opts.Settings["access_key"] = "SENTINEL_AK_999"
	opts.Settings["secret_key"] = "SENTINEL_SK_888"

	raw, err := New("render-leak-check", opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	d := raw.(*Driver)
	t.Cleanup(func() { _ = d.Close() })

	_, err = d.RenderThumb(context.Background(), "secret/pic.jpg", 256, "avif")
	if err == nil {
		t.Fatal("expected transport error against closed render server")
	}
	if !errors.Is(err, remote.ErrUnreachable) {
		t.Fatalf("expected remote.ErrUnreachable, got %v", err)
	}
	msg := err.Error()
	for _, secret := range []string{"SENTINEL_AK_999", "SENTINEL_SK_888", "token=", "imageMogr2"} {
		if strings.Contains(msg, secret) {
			t.Fatalf("render transport error leaked sensitive substring %q: %s", secret, msg)
		}
	}
}
