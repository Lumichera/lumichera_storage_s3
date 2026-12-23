package plugintransport

import (
	"context"

	"google.golang.org/grpc/metadata"
)

func metadataFrom(ctx context.Context) (metadata.MD, bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	return md, ok
}

// WithSessionToken 在出站上下文中附加会话令牌 metadata。
func WithSessionToken(ctx context.Context, token string) context.Context {
	if token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, MetadataSessionToken, token)
}

// SessionTokenFromContext 读取入站会话令牌（供测试与诊断使用）。
func SessionTokenFromContext(ctx context.Context) string {
	md, ok := metadataFrom(ctx)
	if !ok {
		return ""
	}
	vals := md.Get(MetadataSessionToken)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}
