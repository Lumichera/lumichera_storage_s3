// Package s3 为存储抽象层提供 S3 兼容的对象存储驱动。
//
// 兼容范围：AWS S3、MinIO、阿里云 OSS / 腾讯云 COS 的 S3 兼容端点、
// Cloudflare R2、Backblaze B2 等一切实现 S3 协议的服务。
//
// 与本地/WebDAV 驱动的关键差异（决定了上层的行为）：
//   - Caps().RangeRead = true：对象存储天然支持按字节区间读取，
//     因此 Range 请求与本地一样是「只取需要的部分」，不会整对象下载；
//   - Caps().AtomicMove = false：S3 对象存储不提供原子改名原语；
//   - Caps().LocalPath = false：对象不在本地盘上，需要真实路径的消费者
//     （vips / ffmpeg）必须走 Materialize 先落地。
//
// 分块布局约定：key 直接映射为对象键（如 "userfile/<md5>/0.chunk.task"）。
package s3

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"lumichera_storage_s3/internal/sdk/core/remote"
	"lumichera_storage_s3/internal/sdk/core/storage"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// DriverType 是注册到存储注册表的驱动类型名。
const DriverType = "s3"

// DriverCaps 是 S3 兼容驱动的能力集合。
//
// 抽成包级常量：管理端要在不实例化驱动的情况下展示能力矩阵
// （新建 s3 驱动必须先有 bucket，零配置构造必然失败）。
var DriverCaps = storage.Caps{
	RangeRead:  true,
	Append:     false,
	AtomicMove: false,
	LocalPath:  false,
}

// uploadPartSize 是未配置 part_size 时的默认分片大小（16 MiB）。
const uploadPartSize = 16 << 20

// maxUploadConcurrency 是单次流式 multipart 上传允许的最大并发分片数上限。
const maxUploadConcurrency = 16

// maxStreamMemoryBudget 是单次流式并发上传的内存缓冲预算上限（256 MiB）。
// 当同时配置较大 part_size 与较高 concurrency 时按此预算自动收敛并发度，防止 OOM。
const maxStreamMemoryBudget int64 = 256 << 20

func init() {
	storage.RegisterDriver(DriverType, New)
	storage.RegisterDriverCaps(DriverType, DriverCaps)
}

// Config 是 S3 驱动的配置（对应 [storage.drivers.<name>.settings]）。
type Config struct {
	// Endpoint 是 S3 兼容端点。AWS 官方服务可留空（按 region 自动解析）；
	// MinIO / 自建网关等必须显式指定，例如 http://127.0.0.1:9000。
	Endpoint string `toml:"endpoint"`
	// Region 区域，必填（部分服务端要求任意值即可，如 "us-east-1"）。
	Region string `toml:"region"`
	// Bucket 桶名，必填。
	Bucket string `toml:"bucket"`
	// AccessKey / SecretKey 静态凭据；留空时回退到环境变量与 IAM 角色。
	AccessKey string `toml:"access_key"`
	SecretKey string `toml:"secret_key"`
	// SessionToken 可选，用于临时凭据。
	SessionToken string `toml:"session_token"`
	// PathStyle 强制使用 path-style 寻址（bucket 作为路径段）。
	// MinIO 与多数自建网关必须开启；AWS 官方服务一般关闭（virtual-hosted）。
	PathStyle bool `toml:"path_style"`
	// Insecure 允许跳过 TLS 校验（自签证书场景）。
	Insecure bool `toml:"insecure"`
	// DisableSSL 使用 http 而非 https（仅在内网可信环境使用）。
	DisableSSL bool `toml:"disable_ssl"`
	// StorageClass 上传时指定的存储类别（如 STANDARD、IA），留空用服务端默认。
	StorageClass string `toml:"storage_class"`
	// KeyPrefix 是对象键前缀（对应配置里的 root），用于把数据限制在桶内某个目录下，
	// 例如 root = "lumichera" 时对象键为 "lumichera/<dir>/<file>.chunk.task"。
	KeyPrefix string `toml:"key_prefix"`
	// PartSize 分片大小（字节）。0 使用默认 16 MiB；非零值钳制在 S3 协议区间 [5 MiB, 5 GiB]。
	PartSize int64 `toml:"part_size"`
	// Concurrency 分片上传并发数。0 使用默认 1（顺序）；非零值在流式 multipart 中按上限 16 与内存预算并发上传。
	Concurrency int `toml:"concurrency"`

	// RenderThumb 开启服务端渲染缩略图（当前仅七牛 imageMogr2 可用）。
	//
	// 默认关闭：它不是「开箱即用」的 —— 七牛的 S3 兼容端点只接受 AWS 签名，
	// 渲染必须走原生 Kodo 域名，因此必须同时配置 render_domain。
	RenderThumb bool `toml:"render_thumb"`
	// RenderDomain 是渲染用的原生访问域名，例如
	// https://lumicheratest.kodo-cn-south-1.qiniucs.com。
	//
	// 不能用 S3 兼容端点（s3.<region>.qiniucs.com）：那些端点只接受 AWS Signature，
	// 对 ?e=&token= 形式会返回 NotSupportAnonymous / MissingSecurityElement。
	// 可在「空间管理 → 空间概览」查看，或用区域查询接口获取 io_src.domains。
	RenderDomain string `toml:"render_domain"`
	// RenderPrivate 指示空间为私有，需要生成下载凭证。
	RenderPrivate bool `toml:"render_private"`
	// RenderTTLSeconds 是渲染 URL 的有效期（秒），留空用渲染包默认值。
	RenderTTLSeconds int `toml:"render_ttl"`
}

// RenderTTL 返回渲染 URL 的有效期。
func (c Config) RenderTTL() time.Duration {
	if c.RenderTTLSeconds <= 0 {
		return 0
	}
	return time.Duration(c.RenderTTLSeconds) * time.Second
}

// effectivePartSize 返回按 S3 协议边界规范化后的默认分片大小（字节）。
// 0 使用 16 MiB；非零旧配置自动钳制到 [5 MiB, 5 GiB]，保持向后可读且符合 S3 约束。
func (c Config) effectivePartSize() int64 {
	if c.PartSize <= 0 {
		return int64(uploadPartSize)
	}
	if c.PartSize < streamMinPart {
		return streamMinPart
	}
	if c.PartSize > streamMaxPart {
		return streamMaxPart
	}
	return c.PartSize
}

// effectiveConcurrency 返回在上限与内存预算约束下的有效上传并发数。
func (c Config) effectiveConcurrency(partSize int64) int {
	n := c.Concurrency
	if n <= 1 {
		return 1
	}
	if n > maxUploadConcurrency {
		n = maxUploadConcurrency
	}
	if partSize > 0 {
		budgetWorkers := int(maxStreamMemoryBudget / partSize)
		if budgetWorkers < 1 {
			budgetWorkers = 1
		}
		if n > budgetWorkers {
			n = budgetWorkers
		}
	}
	return n
}

// New 由存储注册表调用，按配置创建 S3 驱动。
func New(name string, opts storage.Options) (storage.Storage, error) {
	if name == "" {
		name = DriverType
	}

	cfg, err := parseConfig(opts)
	if err != nil {
		return nil, fmt.Errorf("storage %s: %w", name, err)
	}
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("storage %s: %w", name,
			storage.FieldError("settings.bucket", fmt.Errorf("%w: s3 requires settings.bucket", storage.ErrInvalidRequest)))
	}
	if cfg.Region == "" {
		// 多数自建网关不校验区域，但 SDK 需要非空值才能构造签名。
		cfg.Region = "us-east-1"
	}

	client, httpClient, err := newClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("storage %s: init s3 client: %w", name, err)
	}

	return &Driver{
		name:         name,
		cfg:          cfg,
		httpClient:   httpClient,
		renderHTTP:   newRenderHTTPClient(cfg),
		client:       client,
	}, nil
}

// newClient 构造 S3 客户端。
//
// 使用 awshttp.NewBuildableClient 兼容运行环境中设置的 AWS_CA_BUNDLE，
// 并按 cfg.Insecure 真正配置 TLSClientConfig.InsecureSkipVerify。
// 校验和只在服务端要求时才计算：v2 默认对每个请求算 CRC32，
// MinIO、七牛、OSS、COS、R2 等兼容端点经常直接拒绝这种请求。
// 重试上限与 v1 的 MaxRetries(3) 对齐：首次请求再加 3 次重试。
func newClient(cfg Config) (*s3.Client, *http.Client, error) {
	buildable := awshttp.NewBuildableClient()
	if cfg.Insecure {
		buildable = buildable.WithTransportOptions(func(tr *http.Transport) {
			if tr.TLSClientConfig == nil {
				tr.TLSClientConfig = &tls.Config{}
			}
			tr.TLSClientConfig.InsecureSkipVerify = true
		})
	}

	loadOpts := []func(*config.LoadOptions) error{
		config.WithRegion(cfg.Region),
		config.WithHTTPClient(buildable),
		config.WithRetryMaxAttempts(4),
		// Standard 避免启动时探测 EC2 元数据。不在 AWS 上时那次探测会空等。
		config.WithDefaultsMode(aws.DefaultsModeStandard),
	}
	if cfg.AccessKey != "" || cfg.SecretKey != "" {
		loadOpts = append(loadOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, cfg.SessionToken),
		))
	}

	awsCfg, err := config.LoadDefaultConfig(context.Background(), loadOpts...)
	if err != nil {
		return nil, nil, err
	}
	awsCfg.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	awsCfg.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired

	var httpClient *http.Client
	if bc, ok := awsCfg.HTTPClient.(*awshttp.BuildableClient); ok {
		tr := bc.GetTransport()
		if cfg.Insecure {
			if tr.TLSClientConfig == nil {
				tr.TLSClientConfig = &tls.Config{}
			}
			tr.TLSClientConfig.InsecureSkipVerify = true
		}
		httpClient = &http.Client{Transport: tr}
		awsCfg.HTTPClient = httpClient
	} else if hc, ok := awsCfg.HTTPClient.(*http.Client); ok {
		httpClient = hc
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = cfg.PathStyle
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		if endpoint := endpointURL(cfg); endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
	})
	return client, httpClient, nil
}

// endpointURL 解析端点地址：已经带 scheme 的地址原样使用；
// 只有主机名时，disable_ssl 用 http，其余保持 https（insecure 仅跳过 TLS 校验）。
func endpointURL(cfg Config) string {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" || strings.Contains(endpoint, "://") {
		return endpoint
	}
	scheme := "https"
	if cfg.DisableSSL {
		scheme = "http"
	}
	return scheme + "://" + endpoint
}

// Driver 是 S3 兼容对象存储驱动。
type Driver struct {
	name       string
	cfg        Config
	httpClient *http.Client
	renderHTTP *http.Client
	client     *s3.Client

	closeOnce sync.Once
}

func (d *Driver) Name() string { return d.name }

// Caps 见包注释。
func (d *Driver) Caps() storage.Caps {
	return DriverCaps
}

// bucketNameHint 在「桶不存在」时追加的排查提示。
//
// 七牛的 S3 空间名未必等于控制台里的空间名称：空间名称全局唯一时两者相同，
// 否则七牛会另外分配一个（带后缀的）S3 空间名。这是「空间名看着没问题、
// 服务端却说不存在」最常见的原因，所以把它写进错误信息里。
const bucketNameHint = "；请核对 S3 空间名——七牛的 S3 空间名未必等于控制台里的空间名称" +
	"（空间名称全局唯一时两者相同，否则七牛会另外分配一个），可在「空间管理-空间概览」查看，" +
	"或用 Get Service（列出该凭据下的全部空间）核对；" +
	"另需确认端点与区域指向同一存储区域。" +
	"参考 https://developer.qiniu.com/kodo/4088/s3-access-domainname"

// Health 通过一次桶级探测确认凭据与桶都可用。
//
// 注意 HeadBucket 是 HEAD 请求，响应体为空（net/http 会丢弃 HEAD 正文），
// 因此服务端返回的 NoSuchBucket 拿不到，SDK 只能把状态码翻译成错误码
// （404 → "NotFound"，403 → "Forbidden"）。据此分三种情况：
//   - 404 / NoSuchBucket：服务端明确表示桶不存在；
//   - 403：无法从空响应体区分「无权访问」与「空间名不对」，两者都提示，
//     因为对 HeadBucket 而言这两种原因都会表现为状态码 403；
//   - 其它：经 normalizeErr 分类（保留上下文取消/超时、401、502-504/网络不可达及原始服务端错误码）。
func (d *Driver) Health(ctx context.Context) error {
	_, err := d.client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(d.cfg.Bucket),
	})
	if err != nil {
		switch status := requestFailureStatus(err); {
		case isNoSuchBucket(err) || status == http.StatusNotFound:
			return fmt.Errorf("s3: bucket %q does not exist: %w%s", d.cfg.Bucket, normalizeErr(err), bucketNameHint)
		case status == http.StatusForbidden:
			return fmt.Errorf("s3: bucket %q access denied, or the bucket does not exist: %w%s",
				d.cfg.Bucket, normalizeErr(err), bucketNameHint)
		default:
			return fmt.Errorf("s3: head bucket %q: %w", d.cfg.Bucket, normalizeErr(err))
		}
	}
	return nil
}

// Close 关闭本驱动自己的空闲连接（S3 客户端与渲染客户端）。
func (d *Driver) Close() error {
	d.closeOnce.Do(func() {
		if d.httpClient != nil {
			d.httpClient.CloseIdleConnections()
		}
		if d.renderHTTP != nil {
			d.renderHTTP.CloseIdleConnections()
		}
	})
	return nil
}

func (d *Driver) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if r == nil {
		return fmt.Errorf("%w: s3: put source is nil", storage.ErrInvalidRequest)
	}
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return err
	}

	class := types.StorageClass(d.cfg.StorageClass)

	// 空对象直接单次 0 字节 PUT，避免无谓落盘建临时文件。
	if size == 0 {
		return d.putObject(ctx, objectKey, bytes.NewReader(nil), 0, class)
	}
	// 超过单次 PUT 5 GiB 上限时自动走 multipart。
	if size > streamMaxPart {
		return d.writeMultipart(ctx, objectKey, r, size)
	}
	// 已知长度时直接用单次 PutObject：可定位流零拷贝直传，不可定位流受 ctx 保护暂存后发送。
	if size > 0 {
		body, cleanup, err := asReadSeeker(ctx, r, size)
		if err != nil {
			return fmt.Errorf("s3: put %q: %w", objectKey, err)
		}
		defer cleanup()
		return d.putObject(ctx, objectKey, body, size, class)
	}

	// 长度未知（size < 0）：先落到可定位的临时文件以确定长度，再按单次 PUT 或分片写入。
	return d.putUnknownSize(ctx, objectKey, r, class)
}

func (d *Driver) putObject(ctx context.Context, key string, body io.Reader, size int64, class types.StorageClass) error {
	input := &s3.PutObjectInput{
		Bucket:        aws.String(d.cfg.Bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: aws.Int64(size),
	}
	if class != "" {
		input.StorageClass = class
	}
	if _, err := d.client.PutObject(ctx, input); err != nil {
		return fmt.Errorf("s3: put %q: %w", key, normalizeErr(err))
	}
	return nil
}

func (d *Driver) putUnknownSize(ctx context.Context, key string, r io.Reader, class types.StorageClass) error {
	body, cleanup, err := asReadSeeker(ctx, r, 0)
	if err != nil {
		return fmt.Errorf("s3: put %q: %w", key, err)
	}
	defer cleanup()

	size, err := body.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("s3: put %q: %w", key, err)
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("s3: put %q: %w", key, err)
	}
	if size > streamMaxPart {
		return d.writeMultipart(ctx, key, body, size)
	}
	return d.putObject(ctx, key, body, size, class)
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// asReadSeeker 把任意 Reader 转换为 S3 PutObject 要求的 ReadSeeker。
//
// 大多数调用方传进来的其实已经是可定位的（*os.File、multipart.File），
// 这种情况下零拷贝直传；否则在 ctx 约束下落到临时文件，避免把整个分块读进内存。
// 返回的 cleanup 幂等，必须由调用方执行。
func asReadSeeker(ctx context.Context, r io.Reader, _ int64) (io.ReadSeeker, func(), error) {
	if seeker, ok := r.(io.ReadSeeker); ok {
		// 忽略定位失败：部分实现（如已消费过的管道包装）声明了 Seek 但不支持，
		// 这种情况下退回到临时文件路径更安全。
		if _, err := seeker.Seek(0, io.SeekStart); err == nil {
			return seeker, func() {}, nil
		}
	}

	tmp, err := storage.TempPath(storage.TempDir(), "s3put")
	if err != nil {
		return nil, nil, err
	}

	f, err := os.Create(tmp)
	if err != nil {
		return nil, nil, err
	}

	if _, err := io.Copy(f, ctxReader{ctx: ctx, r: r}); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return nil, nil, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return nil, nil, err
	}

	// 以只读方式重新打开：PutObject 需要可定位的句柄。
	read, err := os.Open(tmp)
	if err != nil {
		_ = os.Remove(tmp)
		return nil, nil, err
	}

	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = read.Close()
			_ = os.Remove(tmp)
		})
	}
	return read, cleanup, nil
}

// Get 读取对象。offset < 0 表示全量；length <= 0 表示读到末尾。
//
// 对象存储原生支持 Range，因此这里直接下推到服务端，
// 不会为了取一段字节而把整个对象拉下来。
// 若对象存在但请求的 offset 越界（或空对象做区间读）导致服务端返回 416，
// 统一按空 EOF 返回，与宿主及其他存储驱动语义保持一致。
func (d *Driver) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return nil, err
	}

	input := &s3.GetObjectInput{
		Bucket: aws.String(d.cfg.Bucket),
		Key:    aws.String(objectKey),
	}
	hasRange := offset > 0 || length > 0
	if hasRange {
		input.Range = aws.String(buildRangeHeader(offset, length))
	}

	out, err := d.client.GetObject(ctx, input)
	if err != nil {
		if hasRange && isInvalidRange(err) {
			info, statErr := d.Stat(ctx, key)
			if statErr != nil {
				return nil, statErr
			}
			effOffset := offset
			if effOffset < 0 {
				effOffset = 0
			}
			if effOffset >= info.Size {
				return io.NopCloser(bytes.NewReader(nil)), nil
			}
		}
		return nil, fmt.Errorf("s3: get %q: %w", objectKey, normalizeErr(err))
	}
	return out.Body, nil
}

func (d *Driver) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return storage.ObjectInfo{}, err
	}

	out, err := d.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(d.cfg.Bucket),
		Key:    aws.String(objectKey),
	})
	if err != nil {
		return storage.ObjectInfo{}, fmt.Errorf("s3: stat %q: %w", objectKey, normalizeErr(err))
	}

	info := storage.ObjectInfo{Key: key}
	if out.ContentLength != nil {
		info.Size = *out.ContentLength
	}
	if out.LastModified != nil {
		info.ModTime = out.LastModified.Unix()
	}
	info.ETag = strings.Trim(aws.ToString(out.ETag), `"`)
	// 上传时若写入自算的 MD5，则以它为准，便于做内容级校验。
	if md5v := out.Metadata["md5"]; md5v != "" {
		info.ETag = md5v
	}
	return info, nil
}

func (d *Driver) Exists(ctx context.Context, key string) (bool, error) {
	_, err := d.Stat(ctx, key)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, storage.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func (d *Driver) Delete(ctx context.Context, key string) error {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return err
	}

	if _, err := d.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(d.cfg.Bucket),
		Key:    aws.String(objectKey),
	}); err != nil {
		return fmt.Errorf("s3: delete %q: %w", objectKey, normalizeErr(err))
	}
	return nil
}

// Materialize 把远端对象下载到本地目录，返回本地路径与幂等清理函数。
//
// 这是让 vips / ffmpeg 这类「只认本地路径」的消费者在对象存储下仍能工作的关键。
func (d *Driver) Materialize(ctx context.Context, key string, tmpDir string) (string, func(), error) {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return "", nil, err
	}
	rc, err := d.Get(ctx, key, -1, 0)
	if err != nil {
		return "", nil, err
	}
	defer rc.Close()

	target, err := storage.TempPath(tmpDir, path.Base(objectKey))
	if err != nil {
		return "", nil, err
	}

	out, err := os.Create(target)
	if err != nil {
		return "", nil, err
	}
	if _, err := io.Copy(out, ctxReader{ctx: ctx, r: rc}); err != nil {
		_ = out.Close()
		_ = os.Remove(target)
		return "", nil, err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(target)
		return "", nil, err
	}

	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = os.Remove(target)
		})
	}
	return target, cleanup, nil
}

// resolveObjectKey 把逻辑 key 映射为安全的 S3 对象键。
//
// 规则：
//   - 剥离前导 "./" 与 "." 段及多余斜杠；
//   - 拒绝 NUL 字节与 ".." 路径段，确保逻辑路径无法越出配置前缀；
//   - 仅当配置了 KeyPrefix 时单次前置拼接。
func (d *Driver) resolveObjectKey(key string) (string, error) {
	if strings.ContainsRune(key, 0) {
		return "", fmt.Errorf("%w: s3: key contains null byte", storage.ErrInvalidRequest)
	}
	norm := storage.Normalize(key)
	if norm == "" {
		return "", fmt.Errorf("%w: s3: object key is empty", storage.ErrInvalidRequest)
	}
	segments := strings.Split(norm, "/")
	cleaned := make([]string, 0, len(segments))
	for _, seg := range segments {
		switch seg {
		case "", ".":
			continue
		case "..":
			return "", fmt.Errorf("%w: s3: key %q must not contain '..'", storage.ErrInvalidRequest, key)
		default:
			cleaned = append(cleaned, seg)
		}
	}
	if len(cleaned) == 0 {
		return "", fmt.Errorf("%w: s3: object key is empty", storage.ErrInvalidRequest)
	}
	rel := strings.Join(cleaned, "/")
	if d.cfg.KeyPrefix == "" {
		return rel, nil
	}
	return d.cfg.KeyPrefix + "/" + rel, nil
}

// objectKey 仅保留供内部测试兼容；生产路径统一调用 resolveObjectKey。
func (d *Driver) objectKey(key string) string {
	resolved, err := d.resolveObjectKey(key)
	if err != nil {
		return ""
	}
	return resolved
}

func buildRangeHeader(offset, length int64) string {
	start := offset
	if start < 0 {
		start = 0
	}
	if length <= 0 {
		return fmt.Sprintf("bytes=%d-", start)
	}
	return fmt.Sprintf("bytes=%d-%d", start, start+length-1)
}

// normalizeErr 把 AWS SDK 错误归一化为存储层稳定错误，同时剥离可能包含签名/凭据的 URL 细节。
func normalizeErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	code := errorCode(err)
	status := requestFailureStatus(err)
	msg := safeS3ErrMessage(err)

	switch code {
	case "NoSuchKey", "NotFound", "NoSuchBucket":
		return fmt.Errorf("%w: %s", storage.ErrNotExist, msg)
	case "InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken", "InvalidClientTokenId", "Unauthorized":
		return &storage.WireCodedError{Code: storage.WireErrUnauthorized, Message: msg}
	case "AccessDenied", "Forbidden", "AccountProblem":
		return &storage.WireCodedError{Code: storage.WireErrPermissionDenied, Message: msg}
	}
	// HEAD 响应没有正文时，兼容端点的 404 可能只有状态码、没有错误码。
	if status == http.StatusNotFound && !isNoSuchUpload(err) {
		return fmt.Errorf("%w: %s", storage.ErrNotExist, msg)
	}
	if status == http.StatusUnauthorized {
		return &storage.WireCodedError{Code: storage.WireErrUnauthorized, Message: msg}
	}
	if status == http.StatusForbidden {
		return &storage.WireCodedError{Code: storage.WireErrPermissionDenied, Message: msg}
	}
	if status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout {
		return fmt.Errorf("%w: s3 backend returned HTTP %d: %s", remote.ErrUnreachable, status, msg)
	}
	// 无 HTTP 响应状态码且属于传输层/网络层错误 → 映射为远端后端不可达，支持宿主副本回退。
	if status == 0 && isTransportError(err) {
		return fmt.Errorf("%w: %s", remote.ErrUnreachable, msg)
	}
	// 其余错误（如 500 InternalServerError）保留错误码和脱敏信息以便排障。
	return err
}

func isTransportError(err error) bool {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	return false
}

// safeS3ErrMessage 提取不含完整 URL/查询参数/凭据的安全错误摘要。
func safeS3ErrMessage(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := strings.TrimSpace(apiErr.ErrorCode())
		msg := strings.TrimSpace(apiErr.ErrorMessage())
		if code != "" && msg != "" {
			return code + ": " + msg
		}
		if msg != "" {
			return msg
		}
		if code != "" {
			return code
		}
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Err != nil {
			return fmt.Sprintf("%s request failed: %v", urlErr.Op, urlErr.Err)
		}
		return fmt.Sprintf("%s request failed", urlErr.Op)
	}
	return err.Error()
}

// isNoSuchBucket 判定错误是否由服务端明确标注为「桶不存在」。
//
// 不能只认 NoSuchBucket：NotFound 这类没有响应体的 404 会被 SDK
// 退化成错误码 "NotFound"。注意 403 不在此列——它既可能是「空间不存在」，
// 也可能是访问被拒，需要由调用方（Health）结合上下文给出更有用的提示。
func isNoSuchBucket(err error) bool {
	switch errorCode(err) {
	case "NoSuchBucket", "NotFound":
		return true
	}
	return false
}

func isNoSuchUpload(err error) bool {
	return errorCode(err) == "NoSuchUpload"
}

func isInvalidRange(err error) bool {
	return errorCode(err) == "InvalidRange" || requestFailureStatus(err) == http.StatusRequestedRangeNotSatisfiable
}

// requestFailureStatus 取出 HTTP 状态码，失败或缺失时返回 0。
func requestFailureStatus(err error) int {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode()
	}
	return 0
}

// errorCode 取出服务端返回的错误码，失败时返回空串。
func errorCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}
