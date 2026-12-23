package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"

	"lumichera_storage_s3/internal/sdk/core/storage"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const listPartsPageSize int64 = 1000

// MultipartPartSize 返回新建 multipart 会话使用的片大小（遵循实例 part_size 配置与 S3 边界）。
//
// 空对象返回 0，调用方走单次 PutObject，不建会话。
func (d *Driver) MultipartPartSize(size int64) int64 {
	if size <= 0 {
		return 0
	}
	return d.streamPartSize(size)
}

// CreateMultipart 创建上传会话并返回 uploadId。失败时还没有可保留的会话。
func (d *Driver) CreateMultipart(ctx context.Context, key string) (string, error) {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return "", err
	}
	input := &s3.CreateMultipartUploadInput{
		Bucket: aws.String(d.cfg.Bucket),
		Key:    aws.String(objectKey),
	}
	if d.cfg.StorageClass != "" {
		input.StorageClass = types.StorageClass(d.cfg.StorageClass)
	}
	created, err := d.client.CreateMultipartUpload(ctx, input)
	if err != nil {
		return "", fmt.Errorf("s3: create multipart %q: %w", objectKey, normalizeErr(err))
	}
	uploadID := aws.ToString(created.UploadId)
	if uploadID == "" {
		return "", fmt.Errorf("s3: create multipart %q: empty upload id", objectKey)
	}
	return uploadID, nil
}

// UploadMultipartPart 上传指定序号的一片。瞬时失败不取消会话。
func (d *Driver) UploadMultipartPart(ctx context.Context, key, uploadID string, partNumber int64, body io.Reader, size int64) (string, error) {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(uploadID) == "" || partNumber < 1 {
		return "", fmt.Errorf("%w: s3: multipart part arguments are invalid", storage.ErrInvalidRequest)
	}
	if body == nil || size < 0 {
		return "", fmt.Errorf("%w: s3: multipart part body is invalid", storage.ErrInvalidRequest)
	}
	seeker, err := readSeeker(ctx, body, size)
	if err != nil {
		return "", err
	}
	number, err := awsPartNumber(partNumber)
	if err != nil {
		return "", err
	}
	out, err := d.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:        aws.String(d.cfg.Bucket),
		Key:           aws.String(objectKey),
		UploadId:      aws.String(uploadID),
		PartNumber:    aws.Int32(number),
		Body:          seeker,
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return "", fmt.Errorf("s3: upload part %d of %q: %w", partNumber, objectKey, mapUploadErr(err))
	}
	etag := strings.Trim(aws.ToString(out.ETag), `"`)
	if etag == "" {
		return "", fmt.Errorf("s3: upload part %d of %q: empty etag", partNumber, objectKey)
	}
	return etag, nil
}

// ListMultipartParts 按 PartNumberMarker 翻页，直到把已完成的片取完。
func (d *Driver) ListMultipartParts(ctx context.Context, key, uploadID string) ([]storage.UploadPart, error) {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(uploadID) == "" {
		return nil, fmt.Errorf("%w: s3: list parts arguments are invalid", storage.ErrInvalidRequest)
	}
	var marker *int64
	parts := make([]storage.UploadPart, 0)
	for {
		input := &s3.ListPartsInput{
			Bucket:   aws.String(d.cfg.Bucket),
			Key:      aws.String(objectKey),
			UploadId: aws.String(uploadID),
			MaxParts: aws.Int32(int32(listPartsPageSize)),
		}
		if marker != nil {
			input.PartNumberMarker = aws.String(strconv.FormatInt(*marker, 10))
		}
		out, err := d.client.ListParts(ctx, input)
		if err != nil {
			return nil, fmt.Errorf("s3: list parts %q: %w", objectKey, mapUploadErr(err))
		}
		for _, part := range out.Parts {
			parts = append(parts, storage.UploadPart{
				Number: int64(aws.ToInt32(part.PartNumber)),
				ETag:   strings.Trim(aws.ToString(part.ETag), `"`),
				Size:   aws.ToInt64(part.Size),
			})
		}
		next, ok := nextPartMarker(out, marker)
		if !ok {
			return parts, nil
		}
		marker = &next
	}
}

func nextPartMarker(out *s3.ListPartsOutput, prev *int64) (int64, bool) {
	if out == nil || !aws.ToBool(out.IsTruncated) {
		return 0, false
	}
	raw := aws.ToString(out.NextPartNumberMarker)
	if raw == "" {
		return 0, false
	}
	next, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || (prev != nil && next <= *prev) {
		return 0, false
	}
	return next, true
}

// CompleteMultipart 提交已确认的全部分片。失败时不取消会话。
func (d *Driver) CompleteMultipart(ctx context.Context, key, uploadID string, parts []storage.UploadPart) error {
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return err
	}
	if strings.TrimSpace(uploadID) == "" || len(parts) == 0 {
		return fmt.Errorf("%w: s3: complete multipart arguments are invalid", storage.ErrInvalidRequest)
	}
	completed := make([]types.CompletedPart, len(parts))
	for i, part := range parts {
		number, err := awsPartNumber(part.Number)
		if err != nil {
			return err
		}
		completed[i] = types.CompletedPart{
			ETag:       aws.String(quoteETag(part.ETag)),
			PartNumber: aws.Int32(number),
		}
	}
	_, err = d.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(d.cfg.Bucket),
		Key:      aws.String(objectKey),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: completed,
		},
	})
	if err != nil {
		return fmt.Errorf("s3: complete multipart %q: %w", objectKey, mapUploadErr(err))
	}
	return nil
}

// AbortMultipart 取消上传会话。会话已经不存在时视为成功。
func (d *Driver) AbortMultipart(ctx context.Context, key, uploadID string) error {
	if strings.TrimSpace(key) == "" || strings.TrimSpace(uploadID) == "" {
		return nil
	}
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return err
	}
	_, err = d.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(d.cfg.Bucket),
		Key:      aws.String(objectKey),
		UploadId: aws.String(uploadID),
	})
	if err == nil || isNoSuchUpload(err) {
		return nil
	}
	return fmt.Errorf("s3: abort multipart %q: %w", objectKey, normalizeErr(err))
}

func readSeeker(ctx context.Context, body io.Reader, size int64) (io.ReadSeeker, error) {
	if seeker, ok := body.(io.ReadSeeker); ok {
		return seeker, nil
	}
	data, err := io.ReadAll(io.LimitReader(ctxReader{ctx: ctx, r: body}, size))
	if err != nil {
		return nil, fmt.Errorf("s3: read multipart part: %w", err)
	}
	return bytes.NewReader(data), nil
}

func quoteETag(etag string) string {
	etag = strings.TrimSpace(etag)
	if etag == "" || strings.HasPrefix(etag, `"`) {
		return etag
	}
	return `"` + etag + `"`
}

func mapUploadErr(err error) error {
	if isNoSuchUpload(err) {
		return fmt.Errorf("%w: %s", storage.ErrUploadSessionGone, safeS3ErrMessage(err))
	}
	return normalizeErr(err)
}

func awsPartNumber(n int64) (int32, error) {
	if n < 1 || n > streamMaxParts {
		return 0, fmt.Errorf("%w: s3: part number %d is out of range", storage.ErrInvalidRequest, n)
	}
	return int32(n), nil
}
