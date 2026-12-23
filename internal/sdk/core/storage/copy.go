package storage

import (
	"context"
	"errors"
	"fmt"
)

// CopyChunks 把 src 上某个文件的全部分块复制到 dst。
//
// 分块下标从 0 到 chunkNum-1。两边使用各自的逻辑目录生成 key；
// 调用方传入相同目录时，远端对象键与本地分块键一致。
// dst 上已有同键且大小相同的对象会被跳过，方便失败后重试时不必重传。
// 大小不同则覆盖写入。chunkNum 为 0 时不做任何事。
func CopyChunks(ctx context.Context, src, dst Target, chunkNum int) error {
	if src.Driver == nil || dst.Driver == nil {
		return errors.New("storage: copy chunks: driver is nil")
	}
	if chunkNum < 0 {
		return fmt.Errorf("storage: copy chunks: chunk count must not be negative, got %d", chunkNum)
	}

	for i := 0; i < chunkNum; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := copyChunk(ctx, src, dst, int64(i)); err != nil {
			return err
		}
	}
	return nil
}

func copyChunk(ctx context.Context, src, dst Target, index int64) error {
	srcKey := src.ChunkKey(index)
	dstKey := dst.ChunkKey(index)

	info, err := src.Driver.Stat(ctx, srcKey)
	if err != nil {
		return fmt.Errorf("storage: stat source %q: %w", srcKey, err)
	}

	dstInfo, err := dst.Driver.Stat(ctx, dstKey)
	switch {
	case err == nil && dstInfo.Size == info.Size:
		return nil
	case err == nil || errors.Is(err, ErrNotExist):
		// 不存在，或大小不一致：继续覆盖写入。
	default:
		return fmt.Errorf("storage: stat dest %q: %w", dstKey, err)
	}

	rc, err := src.Driver.Get(ctx, srcKey, -1, 0)
	if err != nil {
		return fmt.Errorf("storage: read source %q: %w", srcKey, err)
	}
	defer rc.Close()

	if err := dst.Driver.Put(ctx, dstKey, rc, info.Size); err != nil {
		return fmt.Errorf("storage: put dest %q: %w", dstKey, err)
	}
	return nil
}
