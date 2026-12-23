package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"lumichera_storage_s3/internal/sdk/core/remote"
	"lumichera_storage_s3/internal/sdk/core/storage"
)

// httptestServerFor 用假服务端起一个可访问的 HTTP 服务。
func httptestServerFor(fake *fakeS3) *httptest.Server {
	return httptest.NewServer(fake)
}

// newOptionsForFake 构造指向假服务端的驱动配置。
//
// PathStyle 必须为 true：假服务端按 /bucket/key 寻址。
func newOptionsForFake(endpoint string) storage.Options {
	return storage.Options{
		Type: DriverType,
		Settings: map[string]any{
			"endpoint":   endpoint,
			"region":     "us-east-1",
			"bucket":     "test-bucket",
			"access_key": "test",
			"secret_key": "test",
			"path_style": "true",
		},
	}
}

func TestStreamPartSizeGrowsForHugeObjects(t *testing.T) {
	if got := streamPartSize(100); got != int64(uploadPartSize) {
		t.Fatalf("small file part size = %d, want %d", got, uploadPartSize)
	}
	huge := streamMaxPart * streamMaxParts
	if got := streamPartSize(huge); got != streamMaxPart {
		t.Fatalf("huge file part size = %d, want %d", got, streamMaxPart)
	}
}

func TestPutStreamAssemblesMultipartObject(t *testing.T) {
	driver, fake := startFakeS3(t)
	ctx := context.Background()
	content := bytes.Repeat([]byte("abc"), 100)

	key := "files/abc123.png"
	if err := driver.PutStream(ctx, key, bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatalf("PutStream: %v", err)
	}

	sawMultipart := false
	for _, req := range fake.requests {
		if strings.Contains(req.query, "uploads") || strings.Contains(req.query, "uploadId") {
			sawMultipart = true
		}
	}
	if !sawMultipart {
		t.Fatal("PutStream 应当走 multipart，而不是单次 PutObject")
	}

	rc, err := driver.Get(ctx, key, -1, 0)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("content length = %d, want %d", len(got), len(content))
	}
}

func TestPutGetFullRoundTrip(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()
	content := []byte("s3 round trip payload")

	key := storage.ChunkKey("./file/Files/abc", 2)
	if err := driver.Put(ctx, key, bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	rc, err := driver.Get(ctx, key, -1, 0)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("content = %q, want %q", got, content)
	}
}

// TestGetRangePushesDownToServer 验证 Range 是下推到服务端的，
// 而不是把整个对象拉回来再裁剪。
func TestGetRangePushesDownToServer(t *testing.T) {
	driver, fake := startFakeS3(t)
	ctx := context.Background()
	content := []byte("0123456789")

	if err := driver.Put(ctx, "range.bin", bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	rc, err := driver.Get(ctx, "range.bin", 3, 4)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != "3456" {
		t.Fatalf("range read = %q, want %q", got, "3456")
	}

	// 必须真的发送了 Range 头，否则上面的断言可能只是因为服务端返回了全量。
	sentRange := false
	for _, req := range fake.requests {
		if req.method == "GET" && req.rangeH == "bytes=3-6" {
			sentRange = true
		}
	}
	if !sentRange {
		t.Fatalf("expected a GET with Range bytes=3-6, got %+v", fake.requests)
	}

	// 偏移到末尾：不带上界。
	rc, err = driver.Get(ctx, "range.bin", 7, 0)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, _ = io.ReadAll(rc)
	rc.Close()
	if string(got) != "789" {
		t.Fatalf("tail read = %q, want %q", got, "789")
	}
}

func TestPutRoundTripsNonSeekableReader(t *testing.T) {
	// 非可定位的 Reader 必须先落到临时文件，否则 PutObject 无法工作。
	driver, _ := startFakeS3(t)
	ctx := context.Background()
	content := []byte("not-seekable")

	reader := io.NopCloser(bytes.NewReader(content))
	if err := driver.Put(ctx, "ns.bin", reader, int64(len(content))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	rc, err := driver.Get(ctx, "ns.bin", -1, 0)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer rc.Close()
	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, content) {
		t.Fatalf("content = %q", got)
	}
}

func TestStatAndExists(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()
	content := []byte("abcdef")

	if err := driver.Put(ctx, "s/stat.bin", bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	info, err := driver.Stat(ctx, "s/stat.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Size != int64(len(content)) {
		t.Fatalf("Stat size = %d, want %d", info.Size, len(content))
	}

	ok, err := driver.Exists(ctx, "s/stat.bin")
	if err != nil || !ok {
		t.Fatalf("Exists = %v, %v; want true, nil", ok, err)
	}

	ok, err = driver.Exists(ctx, "s/missing.bin")
	if err != nil || ok {
		t.Fatalf("Exists(missing) = %v, %v; want false, nil", ok, err)
	}
}

func TestMissingObjectIsNotExist(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()

	if _, err := driver.Stat(ctx, "nope.bin"); !errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("Stat err = %v, want ErrNotExist", err)
	}
	if _, err := driver.Get(ctx, "nope.bin", -1, 0); !errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("Get err = %v, want ErrNotExist", err)
	}
}

func TestDeleteIsIdempotent(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()

	if err := driver.Put(ctx, "del.bin", strings.NewReader("x"), 1); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := driver.Delete(ctx, "del.bin"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	// S3 的删除是幂等的：再次删除不应报错。
	if err := driver.Delete(ctx, "del.bin"); err != nil {
		t.Fatalf("Delete(missing) should be idempotent, got %v", err)
	}
	ok, _ := driver.Exists(ctx, "del.bin")
	if ok {
		t.Fatal("object should be gone")
	}
}

// TestMaterializeDownloadsThenCleansUp 覆盖 vips / ffmpeg 所需的本地落地能力。
func TestMaterializeDownloadsThenCleansUp(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()
	content := []byte("materialize-me")

	if err := driver.Put(ctx, "m/pic.jpg", bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatalf("Put: %v", err)
	}

	local, cleanup, err := driver.Materialize(ctx, "m/pic.jpg", t.TempDir())
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}

	got, err := os.ReadFile(local)
	if err != nil {
		t.Fatalf("read materialized file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("materialized content = %q", got)
	}

	cleanup()
	if _, err := os.Stat(local); !os.IsNotExist(err) {
		t.Fatalf("cleanup should remove the temp file, stat err = %v", err)
	}
}

func TestKeyPrefixScopesObjects(t *testing.T) {
	driver, fake := startFakeS3WithPrefix(t, "lumichera/data")
	ctx := context.Background()

	if err := driver.Put(ctx, "a/b.bin", strings.NewReader("x"), 1); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// 底层对象键必须带上前缀。
	if _, ok := fake.objects["lumichera/data/a/b.bin"]; !ok {
		keys := make([]string, 0, len(fake.objects))
		for k := range fake.objects {
			keys = append(keys, k)
		}
		t.Fatalf("object key should carry the prefix, got %v", keys)
	}

	// 读回时逻辑 key 不应包含前缀（与写入时对称）。
	rc, err := driver.Get(ctx, "a/b.bin", -1, 0)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer rc.Close()
	got, _ := io.ReadAll(rc)
	if string(got) != "x" {
		t.Fatalf("content = %q", got)
	}
}

func TestCapsReflectObjectStorage(t *testing.T) {
	driver, _ := startFakeS3(t)
	caps := driver.Caps()
	if caps.LocalPath {
		t.Fatal("remote s3 must not report LocalPath")
	}
	if caps.AtomicMove {
		t.Fatal("remote s3 must not report AtomicMove")
	}
	if caps.Append {
		t.Fatal("remote s3 must not report Append")
	}
	if !caps.RangeRead {
		t.Fatalf("caps = %+v, want random read", caps)
	}
}

func TestHealth(t *testing.T) {
	driver, _ := startFakeS3(t)
	if err := driver.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
}

// TestHealthClassifiesBucketMissing 覆盖「桶不存在」在两种状态码下的归类。
//
// 背景：HeadBucket 是 HEAD 请求，响应体为空（net/http 会丢弃 HEAD 正文），
// SDK 只能把状态码翻译成错误码（404 → "NotFound"，403 → "Forbidden"）。
// AWS 对不存在的桶回 404（NoSuchBucket 也随正文一起丢失）；S3 兼容服务端
// 还可能用 403 表达「空间不存在」，两种都必须能被识别，否则「空间名不对」
// 会被误报成鉴权失败，让人误以为 AK/SK 有问题。
func TestHealthClassifiesBucketMissing(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
	}{
		{name: "aws-404", status: http.StatusNotFound},
		{name: "compat-403", status: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeS3()
			fake.headBucketStatus = tc.status
			server := httptestServerFor(fake)
			t.Cleanup(server.Close)

			driver, err := New("s3", newOptionsForFake(server.URL))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer driver.(*Driver).Close()

			err = driver.Health(context.Background())
			if err == nil {
				t.Fatal("桶不可用时 Health 应当失败")
			}
			if !strings.Contains(err.Error(), "does not exist") {
				t.Fatalf("Health 错误应当指出桶不存在，得到: %v", err)
			}
			if !strings.Contains(err.Error(), "Bucket") {
				t.Fatalf("桶不存在时应当提示核对 Bucket，得到: %v", err)
			}
		})
	}
}

// TestHealthKeepsOtherErrorsUnchanged 确认其它服务端错误不会被
// 误判成「桶不存在」，以免掩盖需要排查的真实问题。
func TestHealthKeepsOtherErrorsUnchanged(t *testing.T) {
	fake := newFakeS3()
	fake.headBucketStatus = http.StatusInternalServerError
	server := httptestServerFor(fake)
	t.Cleanup(server.Close)

	driver, err := New("s3", newOptionsForFake(server.URL))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer driver.(*Driver).Close()

	err = driver.Health(context.Background())
	if err == nil {
		t.Fatal("Health 应当失败")
	}
	if strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("500 不应被判定为桶不存在: %v", err)
	}
	if !strings.Contains(err.Error(), "InternalServerError") {
		t.Fatalf("应当保留服务端错误码以便排障，得到: %v", err)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	driver, _ := startFakeS3(t)
	if err := driver.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := driver.Close(); err != nil {
		t.Fatalf("second Close should be safe, got %v", err)
	}
}

// TestStageIntegrationWithS3 验证「先本地校验、通过后上传」在对象存储下可用。
func TestStageIntegrationWithS3(t *testing.T) {
	_, fake := startFakeS3(t)
	server := httptestServerFor(fake)
	defer server.Close()

	storage.SetTempDirFunc(func() string { return t.TempDir() })
	t.Cleanup(func() { storage.SetTempDirFunc(nil) })

	reg := storage.NewRegistry()
	if err := reg.Reload(storage.RegistryConfig{
		Routes: map[storage.Usage]string{storage.UsageBlob: "cold"},
		Drivers: map[string]storage.Options{
			"cold": newOptionsForFake(server.URL),
		},
	}); err != nil {
		t.Fatalf("Reload: %v", err)
	}

	target, err := storage.Resolve(reg, "cold", "objects/abc", "./file/Files/abc")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if target.Driver.Caps().LocalPath {
		t.Fatal("blob route should resolve to the remote driver")
	}

	ctx := context.Background()
	stage := storage.NewStage(target, target.ChunkKey(0))
	content := []byte("staged-then-uploaded")

	if err := stage.Write(ctx, bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	// 校验期间远端不应有对象。
	if ok, _ := target.Driver.Exists(ctx, stage.Key()); ok {
		t.Fatal("object must not exist remotely before Commit")
	}

	staged, err := os.ReadFile(stage.LocalPath())
	if err != nil {
		t.Fatalf("read staged temp file: %v", err)
	}
	if !bytes.Equal(staged, content) {
		t.Fatalf("staged content = %q", staged)
	}

	if err := stage.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if ok, _ := target.Driver.Exists(ctx, stage.Key()); !ok {
		t.Fatal("object should exist remotely after Commit")
	}

	// 清理临时文件。
	stage.Abort(ctx)
}

// TestConfigAliasesAndDefaults 验证别名解析与依赖默认值。
func TestConfigAliasesAndDefaults(t *testing.T) {
	driver, err := New("cold", storage.Options{
		Type: DriverType,
		Root: "prefix",
		Settings: map[string]any{
			"url":              "http://127.0.0.1:9000",
			"bucket_name":      "b1",
			"ak":               "ak",
			"sk":               "sk",
			"force_path_style": "true",
			"part_size":        1024,
			"concurrency":      2,
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	d := driver.(*Driver)
	if d.cfg.Bucket != "b1" {
		t.Fatalf("bucket = %q", d.cfg.Bucket)
	}
	if d.cfg.AccessKey != "ak" || d.cfg.SecretKey != "sk" {
		t.Fatalf("credentials = %q/%q", d.cfg.AccessKey, d.cfg.SecretKey)
	}
	if !d.cfg.PathStyle {
		t.Fatal("force_path_style alias should be honored")
	}
	if d.cfg.KeyPrefix != "prefix" {
		t.Fatalf("key prefix = %q, want prefix", d.cfg.KeyPrefix)
	}
	if d.cfg.PartSize != 1024 || d.cfg.Concurrency != 2 {
		t.Fatalf("part size / concurrency = %d/%d", d.cfg.PartSize, d.cfg.Concurrency)
	}
	// 未提供 region 时应回退到默认值，否则签名无法构造。
	if d.cfg.Region != "us-east-1" {
		t.Fatalf("region = %q, want us-east-1", d.cfg.Region)
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := New("cold", storage.Options{Type: DriverType}); err == nil {
		t.Fatal("expected error when bucket is missing")
	}
	if _, err := New("cold", storage.Options{
		Type:     DriverType,
		Settings: map[string]any{"bucket": "b", "part_size": "not-a-number"},
	}); err == nil {
		t.Fatal("expected error for an invalid part_size")
	}
	if _, err := New("cold", storage.Options{
		Type:     DriverType,
		Settings: map[string]any{"bucket": "b", "path_style": "maybe"},
	}); err == nil {
		t.Fatal("expected error for an invalid boolean")
	}
}

// TestConfigLayerAcceptsS3Driver 验证配置层与驱动层的接缝。
func TestConfigLayerAcceptsS3Driver(t *testing.T) {
	fake := newFakeS3()
	server := httptestServerFor(fake)
	t.Cleanup(server.Close)

	regCfg := storage.RegistryConfig{
		Fallback: "cold",
		Routes:  map[storage.Usage]string{storage.UsageBlob: "cold"},
		Drivers: map[string]storage.Options{
			"cold": {
				Type: "s3",
				Settings: map[string]any{
					"endpoint":   server.URL,
					"region":     "us-east-1",
					"bucket":     "test-bucket",
					"access_key": "test",
					"secret_key": "test",
					"path_style": "true",
				},
			},
		},
	}

	reg := storage.NewRegistry()
	if err := reg.Reload(regCfg); err != nil {
		t.Fatalf("Reload: %v", err)
	}

	driver := reg.Get(storage.UsageBlob)
	if driver.Name() != "cold" {
		t.Fatalf("blob driver = %q, want cold", driver.Name())
	}
	if err := driver.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}

	ctx := context.Background()
	target, err := storage.Resolve(reg, "cold", "", "chunks/md5")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := target.Driver.Put(ctx, target.ChunkKey(0), strings.NewReader("x"), 1); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, ok := fake.objects["chunks/md5/0.chunk.task"]; !ok {
		keys := make([]string, 0, len(fake.objects))
		for k := range fake.objects {
			keys = append(keys, k)
		}
		t.Fatalf("object not stored with the expected key, got %v", keys)
	}
}

// TestDriverIsRegisteredUnderItsTypeName 验证 init() 注册生效，
// 这是「配置里写了 s3 但运行时说不认识」这类问题的直接检查点。
func TestDriverIsRegisteredUnderItsTypeName(t *testing.T) {
	if _, ok := storage.DriverFactoryOf(DriverType); !ok {
		t.Fatalf("driver %q is not registered", DriverType)
	}
}

// TestMaterializeToConfiguredTempDir 验证落地目录使用配置的热缓存目录。
func TestMaterializeToConfiguredTempDir(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()
	hot := t.TempDir()
	storage.SetTempDirFunc(func() string { return hot })
	t.Cleanup(func() { storage.SetTempDirFunc(nil) })

	if err := driver.Put(ctx, "h/x.bin", strings.NewReader("x"), 1); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// 显式传空 tmpDir 时使用配置目录。
	local, cleanup, err := driver.Materialize(ctx, "h/x.bin", "")
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	defer cleanup()

	if got := filepath.Dir(local); got != hot {
		t.Fatalf("materialize dir = %q, want %q", got, hot)
	}
}

func TestPartSizeAndConcurrencyContract(t *testing.T) {
	fake := newFakeS3()
	fake.uploadPartDelay = 40 * time.Millisecond
	srv := httptestServerFor(fake)
	defer srv.Close()

	// 1. part_size=8 MiB, concurrency=3 真实控制策略与流式并发分片上传。
	opts := newOptionsForFake(srv.URL)
	opts.Settings["part_size"] = int64(5 << 20)
	opts.Settings["concurrency"] = 3
	raw, err := New("s3-concurrent", opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	d := raw.(*Driver)
	defer d.Close()

	strat := d.MultipartStrategy()
	if strat.DefaultPartSize != 5<<20 {
		t.Fatalf("DefaultPartSize = %d, want %d", strat.DefaultPartSize, 5<<20)
	}
	if got := d.MultipartPartSize(12 << 20); got != 5<<20 {
		t.Fatalf("MultipartPartSize = %d, want %d", got, 5<<20)
	}

	payload := bytes.Repeat([]byte("0123456789abcdef"), (11<<20)/16+1)[:11<<20]
	if err := d.PutStream(context.Background(), "concurrent/obj.bin", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("PutStream concurrent: %v", err)
	}
	fake.mu.Lock()
	maxInFlight := fake.maxUploadParts
	stored := append([]byte(nil), fake.objects["concurrent/obj.bin"]...)
	fake.mu.Unlock()
	if maxInFlight < 2 {
		t.Fatalf("expected concurrent UploadPart calls >= 2, got %d", maxInFlight)
	}
	if !bytes.Equal(stored, payload) {
		t.Fatalf("reassembled concurrent stream length=%d want=%d", len(stored), len(payload))
	}

	// 2. 旧配置小 part_size（<5 MiB）仍可读并钳制到 5 MiB；大 part_size 按内存预算收敛并发度。
	if got := (Config{PartSize: 1024}).effectivePartSize(); got != streamMinPart {
		t.Fatalf("clamped min part size = %d, want %d", got, streamMinPart)
	}
	if got := (Config{PartSize: 0}).effectivePartSize(); got != uploadPartSize {
		t.Fatalf("default part size = %d, want %d", got, uploadPartSize)
	}
	if got := (Config{PartSize: 10 << 30}).effectivePartSize(); got != streamMaxPart {
		t.Fatalf("clamped max part size = %d, want %d", got, streamMaxPart)
	}
	if got := (Config{Concurrency: 16}).effectiveConcurrency(128 << 20); got != 2 {
		t.Fatalf("budget-clamped concurrency = %d, want 2", got)
	}
}

func TestInsecureTLSAllowsSelfSignedHTTPS(t *testing.T) {
	fake := newFakeS3()
	tlsSrv := httptest.NewTLSServer(fake)
	defer tlsSrv.Close()

	// 默认 insecure=false 拒绝自签证书。
	strictOpts := newOptionsForFake(tlsSrv.URL)
	strictRaw, err := New("s3-strict", strictOpts)
	if err != nil {
		t.Fatalf("New strict: %v", err)
	}
	defer strictRaw.(*Driver).Close()
	if err := strictRaw.Health(context.Background()); err == nil {
		t.Fatal("expected TLS error for self-signed cert when insecure=false")
	}

	// insecure=true 跳过证书校验并成功连通。
	insecureOpts := newOptionsForFake(tlsSrv.URL)
	insecureOpts.Settings["insecure"] = "true"
	insecureRaw, err := New("s3-insecure", insecureOpts)
	if err != nil {
		t.Fatalf("New insecure: %v", err)
	}
	defer insecureRaw.(*Driver).Close()
	if err := insecureRaw.Health(context.Background()); err != nil {
		t.Fatalf("expected self-signed HTTPS to succeed when insecure=true, got: %v", err)
	}
}

func TestKeyPrefixPrecedenceAndPathTraversalRejected(t *testing.T) {
	fake := newFakeS3()
	srv := httptestServerFor(fake)
	defer srv.Close()

	opts := newOptionsForFake(srv.URL)
	opts.Root = "from-root"
	opts.Settings["key_prefix"] = "/from-prefix/"
	raw, err := New("s3-prefix", opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	d := raw.(*Driver)
	defer d.Close()

	ctx := context.Background()
	if err := d.Put(ctx, "./dir/item.bin", strings.NewReader("ok"), 2); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, ok := fake.objects["from-prefix/dir/item.bin"]; !ok {
		t.Fatalf("expected key_prefix to override root once, got objects: %v", fake.objects)
	}

	for _, badKey := range []string{"../escape.bin", "a/../../escape.bin", "a/\x00/b", "", "./", "."} {
		if err := d.Put(ctx, badKey, strings.NewReader("x"), 1); !errors.Is(err, storage.ErrInvalidRequest) {
			t.Fatalf("Put(%q) err = %v, want ErrInvalidRequest", badKey, err)
		}
		if _, err := d.Get(ctx, badKey, -1, 0); !errors.Is(err, storage.ErrInvalidRequest) {
			t.Fatalf("Get(%q) err = %v, want ErrInvalidRequest", badKey, err)
		}
	}

	badPrefixOpts := newOptionsForFake(srv.URL)
	badPrefixOpts.Settings["key_prefix"] = "tenant/../other"
	_, err = New("s3-bad-prefix", badPrefixOpts)
	if !errors.Is(err, storage.ErrInvalidRequest) {
		t.Fatalf("bad key_prefix err = %v, want ErrInvalidRequest", err)
	}
	var fe *storage.PluginFieldError
	if !errors.As(err, &fe) || fe.Field != "settings.key_prefix" {
		t.Fatalf("expected FieldError settings.key_prefix, got %v", err)
	}
}

func TestEmptyObjectPutAndRange416ReturnsEOF(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()

	// 空对象 Put (size=0) 不依赖临时文件，回读为空。
	if err := driver.Put(ctx, "empty.bin", bytes.NewReader(nil), 0); err != nil {
		t.Fatalf("Put empty: %v", err)
	}
	rc, err := driver.Get(ctx, "empty.bin", 0, 10)
	if err != nil {
		t.Fatalf("Get range on empty object: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || len(got) != 0 {
		t.Fatalf("expected empty EOF, got %q err=%v", got, err)
	}

	// 非空对象 offset 越界返回空 EOF。
	if err := driver.Put(ctx, "small.bin", strings.NewReader("abc"), 3); err != nil {
		t.Fatalf("Put small: %v", err)
	}
	rc, err = driver.Get(ctx, "small.bin", 10, 5)
	if err != nil {
		t.Fatalf("Get out-of-range offset: %v", err)
	}
	got, err = io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || len(got) != 0 {
		t.Fatalf("expected empty EOF for out-of-range offset, got %q err=%v", got, err)
	}
}

func TestErrorClassificationAndFieldErrors(t *testing.T) {
	// 缺 bucket -> ErrInvalidRequest + FieldError("settings.bucket")
	_, err := New("s3-nobucket", storage.Options{Type: DriverType})
	if !errors.Is(err, storage.ErrInvalidRequest) {
		t.Fatalf("missing bucket err = %v, want ErrInvalidRequest", err)
	}
	var fe *storage.PluginFieldError
	if !errors.As(err, &fe) || fe.Field != "settings.bucket" {
		t.Fatalf("expected settings.bucket FieldError, got %v", err)
	}

	// 401 -> WireErrUnauthorized, 403 -> WireErrPermissionDenied, 503 -> remote.ErrUnreachable
	driver, fake := startFakeS3(t)
	ctx := context.Background()

	fake.forceStatus = http.StatusUnauthorized
	fake.forceCode = "SignatureDoesNotMatch"
	_, err = driver.Get(ctx, "k", -1, 0)
	var wce *storage.WireCodedError
	if !errors.As(err, &wce) || wce.Code != storage.WireErrUnauthorized {
		t.Fatalf("401 err = %v, want WireErrUnauthorized", err)
	}

	fake.forceStatus = http.StatusForbidden
	fake.forceCode = "AccessDenied"
	_, err = driver.Get(ctx, "k", -1, 0)
	if !errors.As(err, &wce) || wce.Code != storage.WireErrPermissionDenied {
		t.Fatalf("403 err = %v, want WireErrPermissionDenied", err)
	}

	fake.forceStatus = http.StatusServiceUnavailable
	fake.forceCode = "ServiceUnavailable"
	_, err = driver.Get(ctx, "k", -1, 0)
	if !errors.Is(err, remote.ErrUnreachable) {
		t.Fatalf("503 err = %v, want remote.ErrUnreachable", err)
	}
}
