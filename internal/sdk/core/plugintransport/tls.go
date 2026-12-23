package plugintransport

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"time"
)

const (
	// ALPNH2 是唯一允许的应用层协议。
	ALPNH2 = "h2"
	// MetadataSessionToken 是正向 RPC 受保护 metadata 中的会话令牌键。
	MetadataSessionToken = "x-lumichera-session-token"
	// MaxMessageSize 是单条 gRPC 消息上限（4 MiB）。
	MaxMessageSize = 4 << 20
)

// ServerTLSOptions 配置插件业务服务端或共享回调服务端。
type ServerTLSOptions struct {
	// Certificate 是本地服务端叶证书。
	Certificate tls.Certificate
	// ClientRoots 为 nil 时必须提供 VerifyClient 动态验链（共享回调监听器）。
	ClientRoots *x509.CertPool
	// ExpectedClient 为空时仅校验链与用途，由 VerifyClient 承担身份判断。
	ExpectedClient *Identity
	// VerifyClient 在 RequireAnyClientCert 模式下执行自定义验链。
	VerifyClient func(rawCerts [][]byte, chains [][]*x509.Certificate) error
	// Now 仅测试使用。
	Now func() time.Time
}

// NewServerTLSConfig 构造仅 TLS 1.3 + ALPN h2 + 强制客户端证书的服务端配置。
func NewServerTLSConfig(opts ServerTLSOptions) (*tls.Config, error) {
	if len(opts.Certificate.Certificate) == 0 {
		return nil, errors.New("plugintransport: server certificate missing")
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{opts.Certificate},
		NextProtos:   []string{ALPNH2},
	}
	switch {
	case opts.VerifyClient != nil:
		// 握手时把证书中的会话标识视为不可信索引，仅用于查找活跃会话。
		cfg.ClientAuth = tls.RequireAnyClientCert
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			if cs.NegotiatedProtocol != ALPNH2 {
				return fmt.Errorf("plugintransport: unexpected ALPN %q", cs.NegotiatedProtocol)
			}
			return opts.VerifyClient(PeerCertificatesToRaw(cs.PeerCertificates), cs.VerifiedChains)
		}
	case opts.ClientRoots != nil:
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = opts.ClientRoots
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			if cs.NegotiatedProtocol != ALPNH2 {
				return fmt.Errorf("plugintransport: unexpected ALPN %q", cs.NegotiatedProtocol)
			}
			if len(cs.PeerCertificates) == 0 {
				return errors.New("plugintransport: peer certificate missing")
			}
			leaf := cs.PeerCertificates[0]
			if opts.ExpectedClient != nil {
				if err := VerifyPeer(leaf, opts.ClientRoots, *opts.ExpectedClient, x509.ExtKeyUsageClientAuth, nowFn()); err != nil {
					return err
				}
			}
			return nil
		}
	default:
		return nil, errors.New("plugintransport: client trust configuration missing")
	}
	return cfg, nil
}

// ClientTLSOptions 配置宿主调用客户端或插件回调客户端。
type ClientTLSOptions struct {
	Certificate    tls.Certificate
	ServerRoots    *x509.CertPool
	ExpectedServer *Identity
	// ServerName 缺省为 127.0.0.1（证书含回环 IP SAN）。
	ServerName string
	Now        func() time.Time
}

// NewClientTLSConfig 构造仅 TLS 1.3 + ALPN h2 + 严格验链的客户端配置。
func NewClientTLSConfig(opts ClientTLSOptions) (*tls.Config, error) {
	if opts.ServerRoots == nil {
		return nil, errors.New("plugintransport: server trust roots missing")
	}
	// 双向认证：客户端必须持有叶证书，禁止空凭据握手。
	if len(opts.Certificate.Certificate) == 0 {
		return nil, errors.New("plugintransport: client certificate missing")
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	serverName := opts.ServerName
	if serverName == "" {
		serverName = "127.0.0.1"
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      opts.ServerRoots,
		ServerName:   serverName,
		NextProtos:   []string{ALPNH2},
		Certificates: nil,
	}
	if len(opts.Certificate.Certificate) > 0 {
		cfg.Certificates = []tls.Certificate{opts.Certificate}
	}
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		if cs.NegotiatedProtocol != ALPNH2 {
			return fmt.Errorf("plugintransport: unexpected ALPN %q", cs.NegotiatedProtocol)
		}
		if len(cs.PeerCertificates) == 0 {
			return errors.New("plugintransport: server certificate missing")
		}
		leaf := cs.PeerCertificates[0]
		if opts.ExpectedServer != nil {
			if err := VerifyPeer(leaf, opts.ServerRoots, *opts.ExpectedServer, x509.ExtKeyUsageServerAuth, nowFn()); err != nil {
				return err
			}
		}
		return nil
	}
	return cfg, nil
}

// PeerCertificatesToRaw 把已解析的对端证书重新编码为 DER 切片，供动态验链使用。
func PeerCertificatesToRaw(certs []*x509.Certificate) [][]byte {
	out := make([][]byte, 0, len(certs))
	for _, c := range certs {
		out = append(out, c.Raw)
	}
	return out
}

// parseRootCerts 严格逐段解析 PEM 信任锚：每个块都必须是可解析的 CERTIFICATE，
// 禁止夹带其它块、损坏段或残留数据。
func parseRootCerts(pemBytes []byte) ([]*x509.Certificate, error) {
	rest := pemBytes
	var certs []*x509.Certificate
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("plugintransport: unexpected PEM block type %q in root bundle", block.Type)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("plugintransport: parse root certificate: %w", err)
		}
		certs = append(certs, cert)
	}
	if len(certs) == 0 {
		return nil, fmt.Errorf("plugintransport: no root certificates parsed from PEM")
	}
	if len(bytes.TrimSpace(rest)) > 0 {
		return nil, fmt.Errorf("plugintransport: trailing data after PEM root bundle")
	}
	return certs, nil
}

// ParseRootsPEM 严格解析 PEM 信任锚集合（重叠期双根）。
func ParseRootsPEM(pemBytes []byte) (*x509.CertPool, error) {
	certs, err := parseRootCerts(pemBytes)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	for _, cert := range certs {
		pool.AddCert(cert)
	}
	return pool, nil
}
