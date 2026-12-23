// Package remote 统一标记「远程服务不可达」这类错误，供前端分辨。
//
// 判定覆盖两类情况：
//   - 传输阶段就失败：连不上、DNS 解析不了、超时（即远程进程没有在运行）；
//   - 远端返回网关类状态码 502 / 503 / 504（通常表示上游服务本身没起来）。
//
// 只有「拿不到可用响应」才算不可达；远端正常返回 4xx / 5xx 业务错误、
// 或本地 URL 本身写错（协议不支持、证书校验失败）都不算，避免误导排查方向。
package remote

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
)

// Code 是 ErrUnreachable 对外暴露的错误码，前端按此常量分辨远程不可达。
const Code = "ErrRemoteUnreachable"

// ErrUnreachable 表示远程服务不可达。调用方用 errors.Is(err, remote.ErrUnreachable) 判断。
var ErrUnreachable = errors.New("remote unreachable")

// IsUnreachable 判断 err 是否属于远程不可达。
func IsUnreachable(err error) bool {
	return errors.Is(err, ErrUnreachable)
}

// Wrap 给一次请求失败归类：命中不可达时额外挂上 ErrUnreachable，否则原样包装。
// msg 用来说明是哪一次调用（如 "request store list failed"）。
func Wrap(err error, msg string) error {
	if err == nil {
		return nil
	}
	if !IsTransportFailure(err) {
		return fmt.Errorf("%s: %w", msg, err)
	}
	return fmt.Errorf("%s: %w: %w", msg, ErrUnreachable, err)
}

// IsGatewayStatus 判断状态码是否表示远端上游不可用。
func IsGatewayStatus(code int) bool {
	switch code {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// FromStatus 由远端返回的状态行构造不可达错误。
func FromStatus(status string) error {
	return fmt.Errorf("%w: remote responded with %s", ErrUnreachable, status)
}

// IsTransportFailure 判断错误是否发生在传输阶段，即根本没拿到 HTTP 响应。
//
// 只认三类信号，保证不把本地错误（如协议不支持、证书校验失败）误判为远端故障：
//   - *net.OpError：拨号/读写失败，覆盖连接被拒、主机不可达、端口未监听；
//   - *net.DNSError：域名解析失败；
//   - net.Error 且 Timeout()：客户端超时或 context 超时。
func IsTransportFailure(err error) bool {
	if err == nil {
		return false
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}

	// context.Canceled 是调用方主动取消，不算远端不可达。
	if errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}

	return false
}
