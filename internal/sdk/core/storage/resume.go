package storage

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
)

// ErrUploadSessionGone 表示远端上传会话已经不存在。
//
// 完成成功后会话凭证会失效，调用方要先看本地是否已经发出过完成请求，
// 再决定是核对最终对象，还是新建会话。
var ErrUploadSessionGone = errors.New("storage: upload session gone")

// UploadPart 是远端已经确认的一片。
type UploadPart struct {
	// Number 从 1 开始。
	Number int64
	// ETag 是这一片的内容标识，不含首尾引号。
	ETag string
	// Size 是这一片的字节数，远端没返回时为 0。
	Size int64
}

// PendingUpload 是删除文件后还要取消的远端上传会话。
type PendingUpload struct {
	Driver string
	Key    string
	Token  string
}

// MultipartUploader 是可以按片暂停、再从指定片继续的上传。
//
// 数据库由调用方写。瞬时失败不要在这些方法里取消会话。
type MultipartUploader interface {
	// MultipartPartSize 返回新建会话要使用的片大小。
	// size <= 0 时返回 0，表示这个对象不走可续传会话。
	MultipartPartSize(size int64) int64
	CreateMultipart(ctx context.Context, key string) (uploadID string, err error)
	UploadMultipartPart(ctx context.Context, key, uploadID string, partNumber int64, body io.Reader, size int64) (etag string, err error)
	ListMultipartParts(ctx context.Context, key, uploadID string) ([]UploadPart, error)
	CompleteMultipart(ctx context.Context, key, uploadID string, parts []UploadPart) error
	AbortMultipart(ctx context.Context, key, uploadID string) error
}

// FragmentUploader 是必须按顺序逐段上传、并能查询下一字节的上传。
type FragmentUploader interface {
	// FragmentPartSize 返回新建会话要使用的片段大小。
	// 返回 0 表示这个大小不走可续传会话。
	FragmentPartSize(size int64) int64
	CreateFragmentSession(ctx context.Context, key string) (uploadURL string, expireUnix int64, err error)
	QueryFragmentOffset(ctx context.Context, uploadURL string) (next int64, expireUnix int64, err error)
	PutFragmentRange(ctx context.Context, uploadURL string, data []byte, start, end, total int64) (done bool, expireUnix int64, err error)
	AbortFragmentSession(ctx context.Context, uploadURL string) error
}

// NextPartNumber 返回从 1 开始连续完成的下一片序号。
//
// 中间有缺口时不取最大序号加 1，避免把缺的那段跳过。
func NextPartNumber(numbers []int64) int64 {
	present := make(map[int64]struct{}, len(numbers))
	for _, n := range numbers {
		if n >= 1 {
			present[n] = struct{}{}
		}
	}
	next := int64(1)
	for {
		if _, ok := present[next]; !ok {
			return next
		}
		next++
	}
}

// MultipartETag 用各片 ETag 计算 S3 multipart 对象的 ETag。
//
// 算法是：把每片 MD5 的二进制拼起来再取 MD5，后面接上 "-片数"。
func MultipartETag(partETags []string) (string, error) {
	if len(partETags) == 0 {
		return "", errors.New("storage: multipart etag requires at least one part")
	}
	hash := md5.New()
	for _, etag := range partETags {
		raw, err := decodePartMD5(etag)
		if err != nil {
			return "", err
		}
		if _, err := hash.Write(raw); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("%s-%d", hex.EncodeToString(hash.Sum(nil)), len(partETags)), nil
}

func decodePartMD5(etag string) ([]byte, error) {
	etag = strings.Trim(strings.TrimSpace(etag), `"`)
	if i := strings.IndexByte(etag, '-'); i >= 0 {
		return nil, fmt.Errorf("storage: part etag %q is not a single-part md5", etag)
	}
	raw, err := hex.DecodeString(etag)
	if err != nil || len(raw) != md5.Size {
		return nil, fmt.Errorf("storage: part etag %q is not a md5", etag)
	}
	return raw, nil
}

// AbortPendingUploads 尽力取消远端上传会话。失败只记日志。
func AbortPendingUploads(ctx context.Context, items []PendingUpload) {
	for _, item := range items {
		if strings.TrimSpace(item.Token) == "" {
			continue
		}
		driver, ok := Default().Driver(item.Driver)
		if !ok || driver == nil {
			log.Printf("storage: 取消上传会话时驱动 %q 不存在", item.Driver)
			continue
		}
		switch uploader := driver.(type) {
		case MultipartUploader:
			if err := uploader.AbortMultipart(ctx, item.Key, item.Token); err != nil {
				log.Printf("storage: 取消分片上传 %q 失败: %v", item.Key, err)
			}
		case FragmentUploader:
			if err := uploader.AbortFragmentSession(ctx, item.Token); err != nil {
				log.Printf("storage: 取消上传会话失败: %v", err)
			}
		default:
			log.Printf("storage: 驱动 %q 没有可取消的上传会话", item.Driver)
		}
	}
}
