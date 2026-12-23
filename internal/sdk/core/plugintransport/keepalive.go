package plugintransport

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

// 统一 Keepalive 策略：服务端允许的最小 ping 间隔必须不大于客户端 ping 周期，
// 且两端都允许在无活跃流（空闲控制/回调连接）时发送 ping，避免合法空闲连接被误判为滥用。
const (
	KeepaliveTime      = 30 * time.Second
	KeepaliveTimeout   = 10 * time.Second
	KeepaliveMinTime   = 10 * time.Second
	KeepaliveMaxPolicy = 5 * time.Minute
)

// DefaultClientKeepaliveParams 返回客户端 keepalive 参数。
func DefaultClientKeepaliveParams() keepalive.ClientParameters {
	return keepalive.ClientParameters{
		Time:                KeepaliveTime,
		Timeout:             KeepaliveTimeout,
		PermitWithoutStream: true,
	}
}

// DefaultServerKeepaliveParams 返回服务端 keepalive 参数。
func DefaultServerKeepaliveParams() keepalive.ServerParameters {
	return keepalive.ServerParameters{
		Time:    KeepaliveTime,
		Timeout: KeepaliveTimeout,
	}
}

// DefaultServerKeepaliveEnforcementPolicy 返回服务端 keepalive 准入策略。
// MinTime 必须与客户端 Time 兼容；PermitWithoutStream 为 true 以允许空闲连接心跳。
func DefaultServerKeepaliveEnforcementPolicy() keepalive.EnforcementPolicy {
	return keepalive.EnforcementPolicy{
		MinTime:             KeepaliveMinTime,
		PermitWithoutStream: true,
	}
}

// ClientKeepaliveDialOption 返回客户端统一的 keepalive DialOption。
func ClientKeepaliveDialOption() grpc.DialOption {
	return grpc.WithKeepaliveParams(DefaultClientKeepaliveParams())
}

// ServerKeepaliveOptions 返回服务端统一的 keepalive ServerOption 集合。
func ServerKeepaliveOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.KeepaliveParams(DefaultServerKeepaliveParams()),
		grpc.KeepaliveEnforcementPolicy(DefaultServerKeepaliveEnforcementPolicy()),
	}
}
