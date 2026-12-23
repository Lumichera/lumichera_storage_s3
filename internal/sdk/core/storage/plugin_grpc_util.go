package storage

import (
	"context"
	"errors"
	"fmt"
	"io"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
)

func withSessionToken(ctx context.Context, token string) context.Context {
	return plugintransport.WithSessionToken(ctx, token)
}

// isEOFStatus 判断流式 Send 是否已收到 io.EOF（此时必须 CloseAndRecv 取最终状态）。
func isEOFStatus(err error) bool {
	return errors.Is(err, io.EOF)
}

// decodeSendError 处理流式 Send 失败：io.EOF 表示服务端已提前关流，
// 必须经 CloseAndRecv 取回真实 gRPC 状态，禁止把业务错误误报成传输不可用。
func decodeSendError(sendErr error, closeAndRecv func() error) error {
	if isEOFStatus(sendErr) {
		if finalErr := closeAndRecv(); finalErr != nil {
			return DecodePluginError(finalErr)
		}
		return fmt.Errorf("%w: stream closed before response", ErrPluginUnavailable)
	}
	return DecodePluginError(sendErr)
}

// decodingError 表示插件返回了违反流式帧约定的响应。
func decodingError(msg string) error {
	return fmt.Errorf("%w: %s", ErrPluginUnavailable, msg)
}
