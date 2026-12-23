package s3

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	renderqiniu "lumichera_storage_s3/internal/qiniu"
	"lumichera_storage_s3/internal/sdk/core/remote"
	"lumichera_storage_s3/internal/sdk/core/storage"
)

// 服务端渲染缩略图（七牛 imageMogr2）。
//
// 为什么挂在 S3 驱动上而不是单独一个驱动类型：渲染能力与「文件存在哪儿」
// 是同一份配置的一部分（同一个桶、同一对密钥），拆成两个驱动会让用户
// 不得不在 [storage.drivers] 里重复声明一遍凭据，还会出现「两个实例指向同一个桶
// 但配置不同步」的隐患。用能力接口（storage.ThumbRenderer）挂上去，
// 同一个驱动既能存文件也能渲染，未启用时对外完全不可见。

// ErrThumbTooLarge 表示对象超过服务端同步处理的大小上限。
//
// 复用共享存储契约中的 storage.ErrThumbTooLarge，保证旧调用方与插件代理的 errors.Is 语义一致。
var ErrThumbTooLarge = storage.ErrThumbTooLarge

// syncRenderMaxSize 是同步处理的原图大小上限。
//
// 七牛同步处理要求原图 ≤ 20MB。超过后按同步处理发起必然失败，
// 因此直接在本地拦截，省掉一次网络往返与一次计费。
// 持久化处理上限更大（512MB），但那是异步任务模型，与这里的同步取图不兼容。
const syncRenderMaxSize = 20 << 20

// renderTimeout 限制单次渲染请求的耗时。
//
// 渲染是同步处理：服务端要先解码、缩放、再编码 AVIF，慢的时候可能到秒级。
// 但仍必须有个上限 —— 否则一次卡住的渲染会把后面的本地生成一起堵死，
// 而本地生成本可以正常出图。
const renderTimeout = 20 * time.Second

// renderRetries 是渲染请求的重试次数（只对 5xx 与网络错误重试）。
const renderRetries = 2

// renderResult 汇总一次渲染请求的结果，便于统一分类。
type renderResult struct {
	body        io.ReadCloser
	status      int
	contentType string
	errBody     string
}

// RenderThumb 通过七牛原生域名请求服务端生成缩略图。
//
// 实现 storage.ThumbRenderer。key 是逻辑 key（与 Storage 其余方法一致），
// 内部会先按驱动配置补上 KeyPrefix，再交给渲染包拼 URL。
//
// 未启用渲染时返回 storage.ErrThumbUnsupported，调用方据此正常回退本地生成。
func (d *Driver) RenderThumb(ctx context.Context, key string, width int, format string) (io.ReadCloser, error) {
	if !d.cfg.RenderThumb {
		return nil, storage.ErrThumbUnsupported
	}
	if strings.TrimSpace(d.cfg.RenderDomain) == "" {
		return nil, storage.FieldError("settings.render_domain", fmt.Errorf("%w: s3: render is enabled but render_domain is empty", storage.ErrInvalidRequest))
	}
	if width <= 0 {
		return nil, fmt.Errorf("%w: s3: render width must be positive, got %d", storage.ErrInvalidRequest, width)
	}

	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return nil, err
	}

	// 大对象直接放弃：同步处理必然失败，没必要付出一次网络往返与计费。
	// 注意：Stat 内部会自动补上 KeyPrefix，此处必须传逻辑 key，避免 root/key_prefix 重复拼接导致 404 漏拦。
	if err := d.rejectIfTooLargeForRender(ctx, key); err != nil {
		return nil, err
	}

	rawURL, err := renderqiniu.BuildURL(d.cfg.RenderDomain, objectKey,
		renderqiniu.ThumbCommand(width, format), renderqiniu.Options{
			Private:   d.cfg.RenderPrivate,
			AccessKey: d.cfg.AccessKey,
			SecretKey: d.cfg.SecretKey,
			TTL:       d.cfg.RenderTTL(),
		})
	if err != nil {
		return nil, fmt.Errorf("%w: s3: build render url: %v", storage.ErrInvalidRequest, err)
	}

	return d.fetchRendered(ctx, rawURL, width)
}

// rejectIfTooLargeForRender 在发起渲染前按对象大小做一次拦截。
//
// Stat 失败不阻断渲染：拿不到大小只是少了一层优化，
// 真正的判定交给服务端（并在响应里体现）。
func (d *Driver) rejectIfTooLargeForRender(ctx context.Context, logicalKey string) error {
	info, err := d.Stat(ctx, logicalKey)
	if err != nil {
		return nil
	}
	if info.Size > syncRenderMaxSize {
		return fmt.Errorf("%w (%d bytes > %d)", ErrThumbTooLarge, info.Size, syncRenderMaxSize)
	}
	return nil
}

// RenderThumbEnabled 报告当前 S3 实例是否开启了七牛服务端缩略图渲染。
func (d *Driver) RenderThumbEnabled() bool {
	return d.cfg.RenderThumb
}

// MultipartStrategy 返回当前实例的分片上传策略参数（供插件握手回传宿主纯内存计算）。
func (d *Driver) MultipartStrategy() *storage.UploadStrategy {
	return &storage.UploadStrategy{
		Algorithm:       "s3_v1",
		DefaultPartSize: d.cfg.effectivePartSize(),
		MinPartSize:     streamMinPart,
		MaxPartSize:     streamMaxPart,
		MaxParts:        streamMaxParts,
	}
}

// DefaultMultipartStrategy 返回 S3 默认分片上传策略参数（未指定实例配置时使用）。
func DefaultMultipartStrategy() *storage.UploadStrategy {
	return &storage.UploadStrategy{
		Algorithm:       "s3_v1",
		DefaultPartSize: int64(uploadPartSize),
		MinPartSize:     streamMinPart,
		MaxPartSize:     streamMaxPart,
		MaxParts:        streamMaxParts,
	}
}

// fetchRendered 发起渲染请求，必要时重试，并把失败响应分类。
func (d *Driver) fetchRendered(ctx context.Context, rawURL string, width int) (io.ReadCloser, error) {
	var lastErr error

	for attempt := 0; attempt <= renderRetries; attempt++ {
		if attempt > 0 {
			// 退避一点点，给对端的瞬时故障留恢复时间。
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 200 * time.Millisecond):
			}
		}

		result, err := d.doRenderRequest(ctx, rawURL)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
			}
			lastErr = err
			// 网络层错误（超时、连接被断开）值得重试。
			continue
		}

		switch {
		case result.status == http.StatusOK:
			return result.body, nil

		case result.status >= 500:
			// 服务端故障：重试后仍失败就上抛，由调用方回退本地生成。
			_ = result.body.Close()
			lastErr = fmt.Errorf("s3: render width=%d returned %d: %s",
				width, result.status, truncateForError(result.errBody))
			continue

		default:
			// 4xx 属于「请求本身有问题」（密钥错、key 不对、参数超限、
			// 对象不存在），重试没有意义，直接返回并带上是哪一类。
			_ = result.body.Close()
			return nil, fmt.Errorf("s3: render width=%d rejected with %d: %s",
				width, result.status, truncateForError(result.errBody))
		}
	}

	return nil, fmt.Errorf("s3: render width=%d failed after %d attempts: %w",
		width, renderRetries+1, lastErr)
}

// doRenderRequest 执行单次渲染请求，读取少量失败正文用于诊断。
// 任何传输错误都会剥离完整请求 URL（避免泄露私有空间签名 token 与 AccessKey）。
func (d *Driver) doRenderRequest(ctx context.Context, rawURL string) (renderResult, error) {
	reqCtx, cancel := context.WithTimeout(ctx, renderTimeout)

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		cancel()
		return renderResult{}, fmt.Errorf("%w: s3: build render request failed", storage.ErrInvalidRequest)
	}

	resp, err := d.renderClient().Do(req)
	if err != nil {
		cancel()
		return renderResult{}, sanitizeRenderTransportErr(ctx, err)
	}

	if resp.StatusCode == http.StatusOK {
		// 成功时把 cancel 绑在 body 上：调用方读完/关闭后才释放超时计时器，
		// 这样读取过程本身也受超时保护，而不会在函数返回时就取消。
		return renderResult{
			body:        &cancelReadCloser{ReadCloser: resp.Body, cancel: cancel},
			status:      resp.StatusCode,
			contentType: resp.Header.Get("Content-Type"),
		}, nil
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	_ = resp.Body.Close()
	cancel()

	return renderResult{
		body:        io.NopCloser(strings.NewReader("")),
		status:      resp.StatusCode,
		contentType: resp.Header.Get("Content-Type"),
		errBody:     string(body),
	}, nil
}

// sanitizeRenderTransportErr 剥离 *url.Error 中的完整签名 URL，防止私有空间 token/AK 泄露到错误或日志。
func sanitizeRenderTransportErr(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Err != nil {
			return fmt.Errorf("%w: s3: render request failed: %v", remote.ErrUnreachable, urlErr.Err)
		}
		return fmt.Errorf("%w: s3: render request failed", remote.ErrUnreachable)
	}
	return fmt.Errorf("%w: s3: render request failed", remote.ErrUnreachable)
}

// cancelReadCloser 在关闭时释放 ctx 的取消函数，避免超时计时器泄漏。
type cancelReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

func newRenderHTTPClient(cfg Config) *http.Client {
	tr := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
	}
	if cfg.Insecure {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	return &http.Client{
		// 不设 Timeout，改由每个请求的 ctx 控制：
		// 读取渲染结果也算在超时内，用 Client.Timeout 会误伤慢速读取。
		Transport: tr,
	}
}

func (d *Driver) renderClient() *http.Client {
	if d.renderHTTP != nil {
		return d.renderHTTP
	}
	return newRenderHTTPClient(d.cfg)
}

// truncateForError 限制错误正文长度，避免把整页 HTML 错误塞进日志。
func truncateForError(s string) string {
	s = strings.TrimSpace(s)
	if len(s) <= 200 {
		return s
	}
	return s[:200] + "..."
}
