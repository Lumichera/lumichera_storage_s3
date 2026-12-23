package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"lumichera_storage_s3/internal/sdk/core/storage"
)

func TestMultipartResumeListsEveryPageAndCompletes(t *testing.T) {
	driver, _ := startFakeS3(t)
	ctx := context.Background()
	key := "files/abc123.bin"

	if got := driver.MultipartPartSize(0); got != 0 {
		t.Fatalf("empty part size = %d", got)
	}
	uploadID, err := driver.CreateMultipart(ctx, key)
	if err != nil {
		t.Fatalf("CreateMultipart: %v", err)
	}
	parts := make([]storage.UploadPart, 0, 3)
	for number := int64(1); number <= 3; number++ {
		body := []byte{byte(number)}
		etag, err := driver.UploadMultipartPart(ctx, key, uploadID, number, bytes.NewReader(body), int64(len(body)))
		if err != nil {
			t.Fatalf("UploadMultipartPart %d: %v", number, err)
		}
		parts = append(parts, storage.UploadPart{Number: number, ETag: etag})
	}
	if _, err := driver.UploadMultipartPart(ctx, key, "missing-upload", 1, bytes.NewReader([]byte{1}), 1); !errors.Is(err, storage.ErrUploadSessionGone) {
		t.Fatalf("missing upload err = %v", err)
	}
	listed, err := driver.ListMultipartParts(ctx, key, uploadID)
	if err != nil {
		t.Fatalf("ListMultipartParts: %v", err)
	}
	if len(listed) != 3 {
		t.Fatalf("listed %d parts, want 3", len(listed))
	}
	if err := driver.CompleteMultipart(ctx, key, uploadID, parts); err != nil {
		t.Fatalf("CompleteMultipart: %v", err)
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
	if !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatalf("object = %v", got)
	}
	if _, err := driver.ListMultipartParts(ctx, key, uploadID); !errors.Is(err, storage.ErrUploadSessionGone) {
		t.Fatalf("completed upload err = %v", err)
	}
}
