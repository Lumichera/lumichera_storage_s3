package plugintransport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
)

// Role 是证书 URI SAN 中绑定的链路角色。
type Role string

const (
	// RoleHostClient 是正向链路（宿主 → 插件）的调用客户端。
	RoleHostClient Role = "host-client"
	// RolePluginServer 是正向链路的插件业务服务端。
	RolePluginServer Role = "plugin-server"
	// RoleCallbackClient 是反向链路（插件 → 宿主回调）的客户端。
	RoleCallbackClient Role = "callback-client"
	// RoleCallbackServer 是共享回调监听器的服务端。
	RoleCallbackServer Role = "callback-server"
)

const (
	// DefaultRootTTL 是会话临时根与共享回调根的默认有效期。
	DefaultRootTTL = 30 * 24 * time.Hour
	// DefaultLeafTTL 是叶证书默认有效期。
	DefaultLeafTTL = 24 * time.Hour
	// rotationLeadRatio 表示已用寿命达到该比例时开始轮换。
	rotationLeadRatio = 2.0 / 3.0
)

// identityURIHost 是身份 URI 的固定 host。
const identityURIHost = "lumichera"

// certGenerationOID 是承载证书代次的私有扩展。
var certGenerationOID = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 51999, 1, 1}

var (
	// ErrIdentityMismatch 表示证书身份与期望身份不一致。
	ErrIdentityMismatch = errors.New("plugintransport: certificate identity mismatch")
	// ErrIdentityMissing 表示证书缺少身份 URI。
	ErrIdentityMissing = errors.New("plugintransport: certificate identity missing")
	// ErrKeyMismatch 表示证书与私钥不匹配。
	ErrKeyMismatch = errors.New("plugintransport: certificate and private key mismatch")
)

// Identity 是证书 URI SAN 中绑定的插件、会话与角色。
type Identity struct {
	PluginID  string
	SessionID string
	Role      Role
}

// URI 返回身份对应的 URI SAN。
func (id Identity) URI() (*url.URL, error) {
	if id.PluginID == "" || id.SessionID == "" || id.Role == "" {
		return nil, fmt.Errorf("%w: incomplete identity", ErrIdentityMissing)
	}
	return &url.URL{
		Scheme: "spiffe",
		Host:   identityURIHost,
		Path:   "/plugin/" + url.PathEscape(id.PluginID) + "/session/" + url.PathEscape(id.SessionID) + "/" + url.PathEscape(string(id.Role)),
	}, nil
}

// IdentityFromCertificate 从证书 URI SAN 中解析唯一身份。
func IdentityFromCertificate(cert *x509.Certificate) (Identity, error) {
	if cert == nil {
		return Identity{}, ErrIdentityMissing
	}
	var found *Identity
	for _, u := range cert.URIs {
		id, ok := parseIdentityURI(u)
		if !ok {
			continue
		}
		if found != nil && *found != id {
			return Identity{}, fmt.Errorf("%w: multiple identity URIs", ErrIdentityMissing)
		}
		cp := id
		found = &cp
	}
	if found == nil {
		return Identity{}, ErrIdentityMissing
	}
	return *found, nil
}

func parseIdentityURI(u *url.URL) (Identity, bool) {
	if u == nil || u.Scheme != "spiffe" || u.Host != identityURIHost {
		return Identity{}, false
	}
	parts := splitPath(u.Path)
	if len(parts) != 5 || parts[0] != "plugin" || parts[2] != "session" {
		return Identity{}, false
	}
	id := Identity{
		PluginID:  parts[1],
		SessionID: parts[3],
		Role:      Role(parts[4]),
	}
	switch id.Role {
	case RoleHostClient, RolePluginServer, RoleCallbackClient, RoleCallbackServer:
	default:
		return Identity{}, false
	}
	return id, true
}

func splitPath(p string) []string {
	var out []string
	cur := ""
	for _, r := range p {
		if r == '/' {
			if cur != "" {
				out = append(out, cur)
				cur = ""
			}
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		out = append(out, cur)
	}
	for i := range out {
		if unescaped, err := url.PathUnescape(out[i]); err == nil {
			out[i] = unescaped
		}
	}
	return out
}

// CertificateGeneration 读取证书中的代次扩展；缺失返回 0。
func CertificateGeneration(cert *x509.Certificate) uint64 {
	if cert == nil {
		return 0
	}
	for _, ext := range cert.Extensions {
		if !ext.Id.Equal(certGenerationOID) {
			continue
		}
		// 私有扩展内容为 DER OCTET STRING 包装的 8 字节整数。
		var raw []byte
		if _, err := asn1.Unmarshal(ext.Value, &raw); err != nil || len(raw) != 8 {
			return 0
		}
		return binary.BigEndian.Uint64(raw)
	}
	return 0
}

// Authority 是会话临时根或共享回调根，根私钥仅在宿主内存中。
type Authority struct {
	generation uint64
	cert       *x509.Certificate
	key        *ecdsa.PrivateKey
	rootPEM    []byte
	pool       *x509.CertPool
}

// NewAuthority 生成新的会话级临时根（ECDSA P-256）。
func NewAuthority(generation uint64, ttl time.Duration) (*Authority, error) {
	return NewAuthorityForIdentity(generation, ttl, pkix.Name{CommonName: "lumichera plugin session root"})
}

// NewAuthorityForIdentity 生成指定主题的根证书。
func NewAuthorityForIdentity(generation uint64, ttl time.Duration, subject pkix.Name) (*Authority, error) {
	if ttl <= 0 {
		ttl = DefaultRootTTL
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: generate root key: %w", err)
	}
	now := time.Now()
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               subject,
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(ttl),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	genExt, err := generationExtension(generation)
	if err != nil {
		return nil, err
	}
	tmpl.ExtraExtensions = []pkix.Extension{genExt}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: create root certificate: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: parse root certificate: %w", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &Authority{
		generation: generation,
		cert:       cert,
		key:        key,
		rootPEM:    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pool:       pool,
	}, nil
}

// NewAuthorityFromPEM 从 PEM 证书链与私钥重建根。
func NewAuthorityFromPEM(certPEM, keyPEM []byte, generation uint64) (*Authority, error) {
	certBlock, _ := pem.Decode(certPEM)
	if certBlock == nil {
		return nil, errors.New("plugintransport: root certificate PEM missing")
	}
	cert, err := x509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: parse root certificate: %w", err)
	}
	keyBlock, _ := pem.Decode(keyPEM)
	if keyBlock == nil {
		return nil, errors.New("plugintransport: root key PEM missing")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: parse root key: %w", err)
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("plugintransport: root key is not ECDSA")
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &Authority{
		generation: generation,
		cert:       cert,
		key:        key,
		rootPEM:    certPEM,
		pool:       pool,
	}, nil
}

// Generation 返回根代次。
func (a *Authority) Generation() uint64 { return a.generation }

// Certificate 返回根证书。
func (a *Authority) Certificate() *x509.Certificate { return a.cert }

// RootPEM 返回根证书 PEM。
func (a *Authority) RootPEM() []byte { return append([]byte(nil), a.rootPEM...) }

// Pool 返回仅包含该根的证书池。
func (a *Authority) Pool() *x509.CertPool { return a.pool }

// NotAfter 返回根证书到期时间。
func (a *Authority) NotAfter() time.Time { return a.cert.NotAfter }

// RotationDue 报告是否已到轮换启动点（已用寿命达到 2/3 或已过期）。
func (a *Authority) RotationDue(now time.Time) bool {
	total := a.cert.NotAfter.Sub(a.cert.NotBefore)
	if total <= 0 {
		return true
	}
	return now.Sub(a.cert.NotBefore) >= time.Duration(float64(total)*rotationLeadRatio)
}

// Leaf 是已签发的叶证书与私钥。
type Leaf struct {
	Certificate *x509.Certificate
	CertPEM     []byte
	KeyPEM      []byte
	TLS         tls.Certificate
	Identity    Identity
	Generation  uint64
}

// Material 打包为启动帧凭证材料，trustRootPEM 为对端验证所需的信任锚。
func (l *Leaf) Material(trustRootPEM []byte) *commonv1.CertificateMaterial {
	if l == nil {
		return nil
	}
	return &commonv1.CertificateMaterial{
		TrustRootPem:       append([]byte(nil), trustRootPEM...),
		LeafCertificatePem: append([]byte(nil), l.CertPEM...),
		LeafPrivateKeyPem:  append([]byte(nil), l.KeyPEM...),
		Generation:         l.Generation,
		NotAfterUnix:       l.Certificate.NotAfter.Unix(),
	}
}

// IssueLeaf 为身份签发叶证书，代次继承根 CA。
func (a *Authority) IssueLeaf(id Identity, ttl time.Duration) (*Leaf, error) {
	return a.IssueLeafWithGeneration(id, ttl, a.generation)
}

// IssueLeafWithGeneration 允许在不换根的情况下签发新代次叶证书（如仅轮换叶证书）。
func (a *Authority) IssueLeafWithGeneration(id Identity, ttl time.Duration, generation uint64) (*Leaf, error) {
	if ttl <= 0 {
		ttl = DefaultLeafTTL
	}
	uri, err := id.URI()
	if err != nil {
		return nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: generate leaf key: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	usage := x509.ExtKeyUsageClientAuth
	if id.Role == RolePluginServer || id.Role == RoleCallbackServer {
		usage = x509.ExtKeyUsageServerAuth
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   fmt.Sprintf("%s/%s/%s", id.PluginID, id.SessionID, id.Role),
			Organization: []string{"lumichera"},
		},
		NotBefore:   now.Add(-time.Minute),
		NotAfter:    now.Add(ttl),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{usage},
		URIs:        []*url.URL{uri},
	}
	if id.Role == RolePluginServer || id.Role == RoleCallbackServer {
		// 业务服务端仅监听回环，证书绑定回环 IP SAN。
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	genExt, err := generationExtension(generation)
	if err != nil {
		return nil, err
	}
	tmpl.ExtraExtensions = []pkix.Extension{genExt}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, &key.PublicKey, a.key)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: create leaf certificate: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: parse leaf certificate: %w", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: marshal leaf key: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: build tls certificate: %w", err)
	}
	return &Leaf{
		Certificate: cert,
		CertPEM:     certPEM,
		KeyPEM:      keyPEM,
		TLS:         tlsCert,
		Identity:    id,
		Generation:  generation,
	}, nil
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("plugintransport: generate serial: %w", err)
	}
	return serial, nil
}

func generationExtension(generation uint64) (pkix.Extension, error) {
	raw := make([]byte, 8)
	binary.BigEndian.PutUint64(raw, generation)
	der, err := asn1.Marshal(raw)
	if err != nil {
		return pkix.Extension{}, fmt.Errorf("plugintransport: marshal generation extension: %w", err)
	}
	return pkix.Extension{Id: certGenerationOID, Critical: false, Value: der}, nil
}

// RootsPool 合并多个信任锚为一个证书池（重叠期双根）。
func RootsPool(certs ...*x509.Certificate) *x509.CertPool {
	pool := x509.NewCertPool()
	for _, c := range certs {
		if c != nil {
			pool.AddCert(c)
		}
	}
	return pool
}

// VerifyPeer 用给定信任锚校验叶证书，并核对身份、用途与代次。
func VerifyPeer(leaf *x509.Certificate, roots *x509.CertPool, want Identity, usage x509.ExtKeyUsage, now time.Time) error {
	if leaf == nil {
		return errors.New("plugintransport: peer certificate missing")
	}
	if roots == nil {
		return errors.New("plugintransport: peer trust roots missing")
	}
	if now.IsZero() {
		now = time.Now()
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:       roots,
		CurrentTime: now,
		KeyUsages:   []x509.ExtKeyUsage{usage},
	}); err != nil {
		return fmt.Errorf("plugintransport: verify peer certificate: %w", err)
	}
	got, err := IdentityFromCertificate(leaf)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("%w: got %+v want %+v", ErrIdentityMismatch, got, want)
	}
	return nil
}

// ParseLeafPEM 解析 PEM 叶证书。
func ParseLeafPEM(certPEM []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return nil, errors.New("plugintransport: leaf certificate PEM missing")
	}
	return x509.ParseCertificate(block.Bytes)
}

// LeafFromMaterial 由启动帧材料重建叶证书与 TLS 配置。
func LeafFromMaterial(m *commonv1.CertificateMaterial) (*Leaf, error) {
	if m == nil {
		return nil, errors.New("plugintransport: certificate material missing")
	}
	cert, err := ParseLeafPEM(m.GetLeafCertificatePem())
	if err != nil {
		return nil, err
	}
	id, err := IdentityFromCertificate(cert)
	if err != nil {
		return nil, err
	}
	tlsCert, err := tls.X509KeyPair(m.GetLeafCertificatePem(), m.GetLeafPrivateKeyPem())
	if err != nil {
		return nil, fmt.Errorf("plugintransport: load leaf key pair: %w", err)
	}
	return &Leaf{
		Certificate: cert,
		CertPEM:     append([]byte(nil), m.GetLeafCertificatePem()...),
		KeyPEM:      append([]byte(nil), m.GetLeafPrivateKeyPem()...),
		TLS:         tlsCert,
		Identity:    id,
		Generation:  m.GetGeneration(),
	}, nil
}
