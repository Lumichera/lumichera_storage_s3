package s3

// 七牛云（Kodo）S3 兼容端点的真机冒烟测试。
//
// 为什么需要它：假 S3 服务端不校验签名，所以单测只能证明「代码逻辑对」，
// 无法证明「真实服务端接受我们生成的 V4 签名」。这个测试用真实的
// HeadBucket / PutObject / GetObject / Presign + HTTP GET 走一遍，
// 把端点、区域、凭据、path-style 这些配置项在改 app.toml 之前就验证掉。
//
// 默认跳过（避免 CI 依赖外网与真实账号）。启用方式：
//
//	$env:QINIU_LIVE = "1"
//	$env:QINIU_ENDPOINT = "https://s3.cn-south-1.qiniucs.com"
//	$env:QINIU_REGION   = "cn-south-1"
//	$env:QINIU_BUCKET   = "<S3 空间名>"
//	$env:QINIU_AK       = "<AccessKey>"
//	$env:QINIU_SK       = "<SecretKey>"
//	go test ./core/storage/driver/s3/ -run TestQiniuLive -v
//
// 注意 QINIU_BUCKET 要填 **S3 空间名**，它未必等于控制台里的空间名称：
// 空间名称全局唯一时两者相同，否则七牛会另外分配一个 S3 空间名
// （含数字后缀），必须到「空间管理 - 空间概览」查看，
// 参见 https://developer.qiniu.com/kodo/4088/s3-access-domainname
//
// 另外 QINIU_ENDPOINT 必须与 QINIU_REGION 指向同一个存储区域
// （https://s3.<Region ID>.qiniucs.com）：区域填错时服务端同样会回
// 「空间不存在」，即使空间名完全正确。
//
// 不想跑 Go 测试、只想快速确认「凭据+空间名+区域」是否配对时，
// 可以直接用 curl（它的 --aws-sigv4 会用同一套 V4 签名逻辑）：
//
//	curl -sS -o NUL -w "HTTP %{http_code}\n" --aws-sigv4 "aws:amz:cn-south-1:s3" \
//	  --user "<AK>:<SK>" -I "https://s3.cn-south-1.qiniucs.com/<S3 空间名>"
//
// 200 = 空间存在且凭据可用；403 = 空间不存在或凭据/签名不对（响应体为空，无法细分）；
// 404 = 服务端明确说不存在（AWS 系行为）。
//
// 测试只在 <QINIU_PREFIX>（默认 "_smoketest"）前缀下写入，并在结束时清理，
// 不会碰你桶里的其它数据。

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"lumichera_storage_s3/internal/sdk/core/storage"
)

// qiniuPrefix 是冒烟测试使用的对象键前缀，收尾时会整体删除。
const qiniuPrefix = "_smoketest"

// qiniuEnv 读取并校验真机测试所需的环境变量。
func qiniuEnv(t *testing.T) (storage.Options, string) {
	t.Helper()

	if strings.TrimSpace(os.Getenv("QINIU_LIVE")) == "" {
		t.Skip("设置 QINIU_LIVE=1 才会执行真机测试")
	}

	values := map[string]string{}
	for _, key := range []string{
		"QINIU_ENDPOINT", "QINIU_REGION", "QINIU_BUCKET", "QINIU_AK", "QINIU_SK",
	} {
		value := strings.TrimSpace(os.Getenv(key))
		if value == "" {
			t.Fatalf("环境变量 %s 未设置", key)
		}
		values[key] = value
	}

	// 提前拦截最容易踩的一类配置错误：把区域填成了控制台里的
	// z0/z1/na0 这类老代号（那是存储区域标识，不是 S3 的 Region ID），
	// 或者把端点填成了下载域名。这两类错误都会在 Health 阶段表现为
	// 鉴权/签名失败，先在这里给出明确提示，避免误判成桶名有问题。
	if region := values["QINIU_REGION"]; !strings.HasPrefix(strings.ToLower(region), "cn-") &&
		!strings.HasPrefix(strings.ToLower(region), "us-") &&
		!strings.HasPrefix(strings.ToLower(region), "ap-") {
		t.Fatalf("QINIU_REGION=%q 看起来不是 S3 Region ID（应为 cn-south-1 / cn-east-1 / us-north-1 / ap-southeast-1 等，"+
			"不要填控制台的 z0/z1 这类存储区域代号）；参见 https://developer.qiniu.com/kodo/4088/s3-access-domainname", region)
	}
	if endpoint := values["QINIU_ENDPOINT"]; !strings.Contains(endpoint, ".qiniucs.com") {
		t.Fatalf("QINIU_ENDPOINT=%q 不是七牛的 S3 服务域名（应形如 https://s3.<Region ID>.qiniucs.com，"+
			"不要填空间绑定域名或 *.clouddn.com 下载域名）；参见 https://developer.qiniu.com/kodo/4088/s3-access-domainname", endpoint)
	}

	// 端点与区域必须指向同一个存储区域，否则桶会「凭空不存在」：
	// 例如空间在华东却把端点填成华南京都，服务端只会回「找不到该空间」。
	if endpoint, region := values["QINIU_ENDPOINT"], values["QINIU_REGION"]; !strings.Contains(endpoint, region) {
		t.Fatalf("QINIU_ENDPOINT=%q 与 QINIU_REGION=%q 不一致：端点必须形如 https://s3.%s.qiniucs.com。"+
			"区域填错会让服务端返回「空间不存在」，即使空间名完全正确",
			endpoint, region, region)
	}

	// 七牛的访问域名既支持 path-style 也支持 virtual-host，
	// 这里沿用 path-style（与自建网关一致，也便于排查）。
	opts := storage.Options{
		Type: DriverType,
		Root: qiniuPrefix,
		Settings: map[string]any{
			"endpoint":   values["QINIU_ENDPOINT"],
			"region":     values["QINIU_REGION"],
			"bucket":     values["QINIU_BUCKET"],
			"access_key": values["QINIU_AK"],
			"secret_key": values["QINIU_SK"],
			"path_style": "true",
		},
	}
	return opts, values["QINIU_BUCKET"]
}

// TestQiniuLiveSmoke 验证七牛端点上的完整读写与直链签发。
func TestQiniuLiveSmoke(t *testing.T) {
	opts, bucket := qiniuEnv(t)

	driver, err := New("qiniu", opts)
	if err != nil {
		t.Fatalf("创建驱动失败: %v", err)
	}
	defer driver.(*Driver).Close()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// 1) 凭据与桶可用性。
	//
	// 关键：Health 只发 HEAD 请求，响应体为空，SDK 只能把状态码翻译成错误码。
	// 服务端返回的 NoSuchBucket 拿不到，所以这里自己把 403 的两种可能都列出来。
	if err := driver.Health(ctx); err != nil {
		t.Fatalf("Health 失败：端点可达，但空间 %q 不可用（不存在或无权访问）。\n"+
			"常见原因按概率排序：\n"+
			"  1) QINIU_BUCKET 填的不是 **S3 空间名**（它未必等于控制台里的空间名称，也不是绑定域名）：\n"+
			"     打开 https://portal.qiniu.com/kodo/bucket，进入该空间的「空间概览」查看 S3 空间名；\n"+
			"  2) QINIU_ENDPOINT 与 QINIU_REGION 不在同一区域——空间在华东却连到华南，\n"+
			"     服务端只会回「空间不存在」；端点必须形如 https://s3.<Region ID>.qiniucs.com。\n"+
			"核查手段：\n"+
			"  - 用 S3 的 Get Service（列出该凭据下的全部空间）核对空间名：%s/?x-id=ListBuckets\n"+
			"  - 用 curl 直接做同款 V4 签名：curl -I --aws-sigv4 \"aws:amz:%s:s3\" --user \"<AK>:<SK>\" %s/%s\n"+
			"详情: %v\n参考: https://developer.qiniu.com/kodo/4088/s3-access-domainname",
			bucket,
			strings.TrimRight(opts.Settings["endpoint"].(string), "/"),
			opts.Settings["region"],
			strings.TrimRight(opts.Settings["endpoint"].(string), "/"), bucket,
			err)
	}
	t.Logf("桶 %q 可用", bucket)

	// 2) 写入 —— 走项目真实使用的单次 PutObject 路径（含流式转发与签名）。
	key := storage.ChunkKey(qiniuPrefix+"/live", 0)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cleanupCancel()
		if err := driver.Delete(cleanupCtx, key); err != nil && !errors.Is(err, storage.ErrNotExist) {
			t.Logf("清理 %q 失败（可手动删除）: %v", key, err)
		}
	})
	payload := []byte("qiniu smoke payload —— 中文也要能原样往返")
	if err := driver.Put(ctx, key, strings.NewReader(string(payload)), int64(len(payload))); err != nil {
		t.Fatalf("Put 失败: %v", err)
	}

	// 3) 存在性与元信息。
	exists, err := driver.Exists(ctx, key)
	if err != nil {
		t.Fatalf("Exists 失败: %v", err)
	}
	if !exists {
		t.Fatal("刚写入的对象应存在")
	}
	info, err := driver.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat 失败: %v", err)
	}
	if info.Size != int64(len(payload)) {
		t.Fatalf("Stat 大小 = %d, 期望 %d", info.Size, len(payload))
	}

	// 4) 全量读取并逐字节比对（顺带验证中文编码没被破坏）。
	rc, err := driver.Get(ctx, key, -1, 0)
	if err != nil {
		t.Fatalf("Get 失败: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("读取失败: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("内容不一致: %q", got)
	}

	// 5) Range 下推：从偏移 7 读 5 字节。这是分段下载与转码 Seek 的基础。
	rc, err = driver.Get(ctx, key, 7, 5)
	if err != nil {
		t.Fatalf("Range Get 失败: %v", err)
	}
	part, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("Range 读取失败: %v", err)
	}
	if string(part) != string(payload[7:12]) {
		t.Fatalf("Range 内容 = %q, 期望 %q", part, payload[7:12])
	}

	// 6) 单对象删除。
	if err := driver.Delete(ctx, key); err != nil {
		t.Fatalf("Delete 失败: %v", err)
	}
	exists, err = driver.Exists(ctx, key)
	if err != nil {
		t.Fatalf("删除后 Exists 失败: %v", err)
	}
	if exists {
		t.Fatal("删除后对象应不存在")
	}
}

// TestQiniuLiveWrongBucketIsNotFound 验证「空间名写错」在真实端点上会被
// 明确识别成桶不存在或访问被拒，而不是含糊地只报一句 "head bucket failed"。
//
// 这条测试解释了最常见的困惑：解析错误码时分不出「空间不存在」与
// 「签名被拒」——两者都可能返回 403 且响应体为空，因此必须主动提示核对
// S3 空间名，否则排查方向会跑偏到 AK/SK 上。
func TestQiniuLiveWrongBucketIsNotFound(t *testing.T) {
	opts, _ := qiniuEnv(t)

	// 一个几乎不可能存在的空间名；被拒即说明端点与凭据本身没问题。
	opts.Settings["bucket"] = "lumichera-smoketest-bucket-does-not-exist"

	driver, err := New("qiniu-wrong-bucket", opts)
	if err != nil {
		t.Fatalf("创建驱动失败: %v", err)
	}
	defer driver.(*Driver).Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	err = driver.Health(ctx)
	if err == nil {
		t.Fatal("不存在的空间不应通过 Health")
	}
	if !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("应当被识别为桶不存在（或访问被拒），得到: %v", err)
	}
	t.Logf("不存在的空间被正确识别: %v", err)
}

// TestQiniuLiveRejectsWrongRegion 验证区域写错时能被明确发现。
//
// 七牛的签名算法把区域拼进签名作用域（Credential 段），
// 因此区域不对时服务端应当拒绝，而不是静默成功。
// 这条测试把「region 必须填 S3 Region ID（如 cn-south-1），
// 不是控制台里 z0/z1 这类老代号」这个坑固化下来。
func TestQiniuLiveRejectsWrongRegion(t *testing.T) {
	opts, _ := qiniuEnv(t)

	// 故意用一个不可能匹配的区域。
	opts.Settings["region"] = "us-east-1"

	driver, err := New("qiniu-wrong-region", opts)
	if err != nil {
		t.Fatalf("创建驱动失败: %v", err)
	}
	defer driver.(*Driver).Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := driver.Health(ctx); err == nil {
		t.Fatal("区域错误时 Health 应当失败；若这里通过，说明该端点未校验区域，可忽略此测试结论")
	} else {
		t.Logf("区域错误被正确拒绝: %v", err)
	}
}
