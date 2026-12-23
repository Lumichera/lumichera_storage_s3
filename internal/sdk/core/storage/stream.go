package storage

import (
	"context"
	"io"
)

// StreamPutter 把一条已知长度的字节流按驱动自己的分片规则写成一个对象。
//
// 与 Put 的差别：调用方给出的是不可回绕的连续流（例如按本地分片顺序读出的文件），
// 驱动只能向前读，不能为了满足单次 PUT 而把全文落到临时文件。
// 分片大小由驱动决定（OneDrive 的上传会话、S3 的 multipart），与来源的分片边界无关。
type StreamPutter interface {
	PutStream(ctx context.Context, key string, r io.Reader, size int64) error
}
