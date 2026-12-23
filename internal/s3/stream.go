package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"lumichera_storage_s3/internal/sdk/core/storage"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	// streamMinPart 是 S3 除最后一片外的最小分片（5MiB）。
	streamMinPart int64 = 5 << 20
	// streamMaxPart 是单片上限（5GiB）。再大的片服务端会拒绝。
	streamMaxPart int64 = 5 << 30
	// streamMaxParts 是一次 multipart 上传允许的最大片数。
	streamMaxParts int64 = 10000
)

// streamPartSize 返回使用默认 16MiB 基础片长时的分片大小。
func streamPartSize(size int64) int64 {
	return streamPartSizeFor(int64(uploadPartSize), size)
}

// streamPartSizeFor 根据指定基础片长与对象总长度计算符合 S3 约束的分片大小。
//
// 小文件保持基础片长（实际只会读出文件本身那么多，形成一片）。
// 文件大到装不下 10000 片时加大片长，但不超过单片上限 5GiB。
func streamPartSizeFor(basePartSize, size int64) int64 {
	part := basePartSize
	if part <= 0 {
		part = int64(uploadPartSize)
	}
	if part < streamMinPart {
		part = streamMinPart
	}
	if part > streamMaxPart {
		part = streamMaxPart
	}
	if size <= 0 {
		return streamMinPart
	}
	need := (size + streamMaxParts - 1) / streamMaxParts
	if need > part {
		part = need
	}
	if part < streamMinPart && size > streamMinPart {
		part = streamMinPart
	}
	if part > streamMaxPart {
		part = streamMaxPart
	}
	return part
}

func (d *Driver) streamPartSize(size int64) int64 {
	return streamPartSizeFor(d.cfg.effectivePartSize(), size)
}

// PutStream 按 S3 multipart 规则把已知长度的流写成一个对象。
//
// 只缓冲当前在途分片（受 concurrency 与单次流上传内存预算约束）。除最后一片外每片至少 5MiB。
// 不走 PutObject：单次 PUT 有 5GiB 上限，而且对不可定位的流会先落一整份临时文件。
func (d *Driver) PutStream(ctx context.Context, key string, r io.Reader, size int64) error {
	if r == nil {
		return fmt.Errorf("%w: s3: stream source is nil", storage.ErrInvalidRequest)
	}
	objectKey, err := d.resolveObjectKey(key)
	if err != nil {
		return err
	}
	if size < 0 {
		return fmt.Errorf("%w: s3: stream size is required", storage.ErrInvalidRequest)
	}
	return d.writeMultipart(ctx, objectKey, r, size)
}

func (d *Driver) writeMultipart(ctx context.Context, objectKey string, r io.Reader, size int64) error {
	if size == 0 {
		input := &s3.PutObjectInput{
			Bucket:        aws.String(d.cfg.Bucket),
			Key:           aws.String(objectKey),
			Body:          bytes.NewReader(nil),
			ContentLength: aws.Int64(0),
		}
		if d.cfg.StorageClass != "" {
			input.StorageClass = types.StorageClass(d.cfg.StorageClass)
		}
		if _, err := d.client.PutObject(ctx, input); err != nil {
			return fmt.Errorf("s3: stream %q: %w", objectKey, normalizeErr(err))
		}
		return nil
	}
	if size > streamMaxPart*streamMaxParts {
		return fmt.Errorf("%w: s3: stream %q: object is larger than multipart allows", storage.ErrInvalidRequest, objectKey)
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
		return fmt.Errorf("s3: create multipart %q: %w", objectKey, normalizeErr(err))
	}
	uploadID := aws.ToString(created.UploadId)
	if uploadID == "" {
		return fmt.Errorf("s3: create multipart %q: empty upload id", objectKey)
	}

	completed, err := d.uploadStreamParts(ctx, objectKey, uploadID, r, size)
	if err != nil {
		d.abortMultipart(ctx, objectKey, uploadID)
		return err
	}

	if _, err := d.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(d.cfg.Bucket),
		Key:      aws.String(objectKey),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: completed,
		},
	}); err != nil {
		d.abortMultipart(ctx, objectKey, uploadID)
		return fmt.Errorf("s3: complete multipart %q: %w", objectKey, normalizeErr(err))
	}
	return nil
}

func (d *Driver) uploadStreamParts(ctx context.Context, objectKey, uploadID string, r io.Reader, size int64) ([]types.CompletedPart, error) {
	partSize := d.streamPartSize(size)
	totalParts := (size + partSize - 1) / partSize
	workers := d.cfg.effectiveConcurrency(partSize)

	if workers <= 1 || totalParts <= 1 {
		return d.uploadStreamPartsSequential(ctx, objectKey, uploadID, r, size, partSize)
	}
	return d.uploadStreamPartsConcurrent(ctx, objectKey, uploadID, r, size, partSize, totalParts, workers)
}

func (d *Driver) uploadStreamPartsSequential(ctx context.Context, objectKey, uploadID string, r io.Reader, size, partSize int64) ([]types.CompletedPart, error) {
	bufSize := partSize
	if size < bufSize {
		bufSize = size
	}
	buf := make([]byte, bufSize)

	parts := make([]types.CompletedPart, 0, (size+partSize-1)/partSize)
	var offset int64
	var partNumber int64 = 1

	for offset < size {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		want := partSize
		if remain := size - offset; remain < want {
			want = remain
		}
		n, err := io.ReadFull(ctxReader{ctx: ctx, r: r}, buf[:want])
		if err != nil {
			return nil, fmt.Errorf("s3: read stream %q at %d: %w", objectKey, offset, err)
		}

		number, err := awsPartNumber(partNumber)
		if err != nil {
			return nil, err
		}
		out, err := d.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:        aws.String(d.cfg.Bucket),
			Key:           aws.String(objectKey),
			UploadId:      aws.String(uploadID),
			PartNumber:    aws.Int32(number),
			Body:          bytes.NewReader(buf[:n]),
			ContentLength: aws.Int64(int64(n)),
		})
		if err != nil {
			return nil, fmt.Errorf("s3: upload part %d of %q: %w", partNumber, objectKey, normalizeErr(err))
		}

		parts = append(parts, types.CompletedPart{
			ETag:       out.ETag,
			PartNumber: aws.Int32(number),
		})
		offset += int64(n)
		partNumber++
	}
	return parts, nil
}

func (d *Driver) uploadStreamPartsConcurrent(ctx context.Context, objectKey, uploadID string, r io.Reader, size, partSize, totalParts int64, workers int) ([]types.CompletedPart, error) {
	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	parts := make([]types.CompletedPart, totalParts)
	sem := make(chan struct{}, workers)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	var offset int64
	var partNumber int64 = 1

	for offset < size {
		select {
		case <-uploadCtx.Done():
			goto wait
		case sem <- struct{}{}:
		}

		if err := uploadCtx.Err(); err != nil {
			<-sem
			recordErr(err)
			goto wait
		}

		want := partSize
		if remain := size - offset; remain < want {
			want = remain
		}
		chunk := make([]byte, want)
		n, err := io.ReadFull(ctxReader{ctx: uploadCtx, r: r}, chunk)
		if err != nil {
			<-sem
			recordErr(fmt.Errorf("s3: read stream %q at %d: %w", objectKey, offset, err))
			goto wait
		}
		number, err := awsPartNumber(partNumber)
		if err != nil {
			<-sem
			recordErr(err)
			goto wait
		}

		idx := partNumber - 1
		pNum := partNumber
		data := chunk[:n]
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			out, uerr := d.client.UploadPart(uploadCtx, &s3.UploadPartInput{
				Bucket:        aws.String(d.cfg.Bucket),
				Key:           aws.String(objectKey),
				UploadId:      aws.String(uploadID),
				PartNumber:    aws.Int32(number),
				Body:          bytes.NewReader(data),
				ContentLength: aws.Int64(int64(len(data))),
			})
			if uerr != nil {
				recordErr(fmt.Errorf("s3: upload part %d of %q: %w", pNum, objectKey, normalizeErr(uerr)))
				return
			}
			parts[idx] = types.CompletedPart{
				ETag:       out.ETag,
				PartNumber: aws.Int32(number),
			}
		}()

		offset += int64(n)
		partNumber++
	}

wait:
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return parts, nil
}

func (d *Driver) abortMultipart(ctx context.Context, objectKey, uploadID string) {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, _ = d.client.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(d.cfg.Bucket),
		Key:      aws.String(objectKey),
		UploadId: aws.String(uploadID),
	})
}
