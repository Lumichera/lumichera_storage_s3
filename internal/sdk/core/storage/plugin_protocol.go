package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"lumichera_storage_s3/internal/sdk/core/remote"
	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
)

const (
	// PluginProtocolVersion 是存储扩展数据面 HTTP 协议版本号。
	PluginProtocolVersion = "1"
	// PluginProtocolPrefix 是存储扩展数据面路由前缀。
	PluginProtocolPrefix = "/storage/v1"
	// PluginCapabilitiesPath 是进程就绪后宿主调用的能力握手路径。
	PluginCapabilitiesPath = PluginProtocolPrefix + "/capabilities"
	// PluginInstancesPath 是实例生命周期管理根路径。
	PluginInstancesPath = PluginProtocolPrefix + "/instances"
)

// 存储插件运行态与绑定诊断哨兵错误（与远端后端 remote.ErrUnreachable 严格区分）。
var (
	// ErrPluginUnavailable 表示宿主与本地托管存储插件的回环通信不可达或进程已退出。
	ErrPluginUnavailable = errors.New("storage plugin unavailable")
	// ErrPluginStarting 表示托管存储插件正在启动或尚未完成首次能力/实例握手。
	ErrPluginStarting = errors.New("storage plugin starting")
	// ErrPluginOffline 表示已绑定存储实例对应的插件缺失、未启用、不兼容、已停止或实例初始化失败。
	ErrPluginOffline = errors.New("storage plugin offline")
	// ErrPluginPolicyBlocked 表示托管存储插件已被 TUF 策略吊销或处于待管理员恢复态。
	ErrPluginPolicyBlocked = errors.New("storage plugin blocked by registry policy")
	// ErrPluginDraining 表示存储实例正在换绑排空、挂起或受控停机。
	ErrPluginDraining = errors.New("storage plugin instance draining")
	// ErrInstanceNotFound 表示插件进程内不存在对应 instance_handle（如插件重启换代后尚未重水合）。
	ErrInstanceNotFound = errors.New("storage plugin instance handle not found")
	// ErrInstancePendingAuth 表示 OAuth 网盘实例尚未完成授权，不能执行远端读写。
	ErrInstancePendingAuth = errors.New("storage instance pending oauth authorization")
)

// IsDeferrableError 判断错误是否属于应推迟后台晋升/清理、不得计入 30 分钟失败冷却的插件生命周期态。
func IsDeferrableError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrPluginStarting) ||
		errors.Is(err, ErrPluginOffline) ||
		errors.Is(err, ErrPluginUnavailable) ||
		errors.Is(err, ErrPluginPolicyBlocked) ||
		errors.Is(err, ErrPluginDraining) ||
		errors.Is(err, ErrInstanceNotFound) ||
		errors.Is(err, ErrInstancePendingAuth)
}

// ---------------------------------------------------------------------------
// 统一四维生命周期与诊断状态
// ---------------------------------------------------------------------------

// PluginProcessState 描述托管插件进程层面的状态。
type PluginProcessState string

const (
	ProcessStateNone          PluginProcessState = ""
	ProcessStateStopped       PluginProcessState = "stopped"
	ProcessStateStarting      PluginProcessState = "starting"
	ProcessStateReady         PluginProcessState = "ready"
	ProcessStateFailed        PluginProcessState = "failed"
	ProcessStateUnauthorized  PluginProcessState = "unauthorized"
	ProcessStateUnreachable   PluginProcessState = "unreachable"
	ProcessStatePolicyBlocked PluginProcessState = "policy_blocked"
	ProcessStateMissing       PluginProcessState = "missing"
	ProcessStateIncompatible  PluginProcessState = "incompatible"
)

// BindingState 描述存储实例与插件的绑定状态。
type BindingState string

const (
	BindingStateStatic        BindingState = "static"
	BindingStateBound         BindingState = "bound"
	BindingStateMissingPlugin BindingState = "missing_plugin"
	BindingStateDisabled      BindingState = "disabled"
	BindingStateIncompatible  BindingState = "incompatible"
	BindingStatePolicyBlocked BindingState = "policy_blocked"
	BindingStateDraining      BindingState = "draining"
	BindingStatePendingAuth   BindingState = "pending_auth"
)

// InstanceState 描述存储实例初始化与可用状态。
type InstanceState string

const (
	InstanceStateReady         InstanceState = "ready"
	InstanceStateStarting      InstanceState = "starting"
	InstanceStateOffline       InstanceState = "offline"
	InstanceStateInitFailed    InstanceState = "init_failed"
	InstanceStateDraining      InstanceState = "draining"
	InstanceStatePolicyBlocked InstanceState = "policy_blocked"
	InstanceStatePendingAuth   InstanceState = "pending_auth"
)

// BackendHealthState 描述远端后端本身的可达/健康状态。
type BackendHealthState string

const (
	BackendHealthUnknown     BackendHealthState = "unknown"
	BackendHealthHealthy     BackendHealthState = "healthy"
	BackendHealthUnreachable BackendHealthState = "unreachable"
	BackendHealthUnhealthy   BackendHealthState = "unhealthy"
	BackendHealthPendingAuth BackendHealthState = "pending_auth"
)

// InstanceDiagnostics 聚合单个存储实例的四维运行态诊断（不含任何凭据或令牌）。
type InstanceDiagnostics struct {
	DriverName        string             `json:"DriverName"`
	DriverType        string             `json:"DriverType"`
	PluginID          string             `json:"PluginId,omitempty"`
	ProcessState      PluginProcessState `json:"ProcessState,omitempty"`
	BindingState      BindingState       `json:"BindingState"`
	InstanceState     InstanceState      `json:"InstanceState"`
	BackendHealth     BackendHealthState `json:"BackendHealth"`
	RuntimeGeneration uint64             `json:"RuntimeGeneration,omitempty"`
	BindingGeneration uint64             `json:"BindingGeneration,omitempty"`
	AuthGeneration    uint64             `json:"AuthGeneration,omitempty"`
	ErrorCode         string             `json:"ErrorCode,omitempty"`
	Message           string             `json:"Message,omitempty"`
}

// InstanceStatusProvider 由插件代理与离线句柄实现，供注册表、扫描器与管理接口读取状态而无需触发 RPC。
type InstanceStatusProvider interface {
	InstanceDiagnostics() InstanceDiagnostics
	IsReady() bool
	DeferError() error
}

// ---------------------------------------------------------------------------
// 跨进程稳定错误码（WireError）
// ---------------------------------------------------------------------------

const (
	WireErrNotExist           = "not_exist"
	WireErrClosed             = "closed"
	WireErrUnsupported        = "unsupported"
	WireErrThumbUnsupported   = "thumb_unsupported"
	WireErrThumbTooLarge      = "thumb_too_large"
	WireErrUploadSessionGone  = "upload_session_gone"
	WireErrBackendUnreachable = "backend_unreachable"
	WireErrCanceled           = "canceled"
	WireErrDeadlineExceeded   = "deadline_exceeded"
	WireErrInstanceNotFound   = "instance_not_found"
	WireErrInvalidArgument    = "invalid_argument"
	WireErrUnauthorized       = "unauthorized"
	WireErrPermissionDenied   = "permission_denied"
	WireErrConflict           = "conflict"
	WireErrPendingAuth        = "pending_auth"
	WireErrInternal           = "internal"
)

// WireError 是跨进程 HTTP 非 2xx 响应的标准 JSON 错误体。
type WireError struct {
	Code    string `json:"error_code"`
	Message string `json:"message"`
}

// WireCodedError 将解码后的跨进程错误包装成保留 Code 与哨兵 Unwrap 链的错误类型。
type WireCodedError struct {
	Code     string
	Message  string
	Sentinel error
	// Stage 标注失败发生在调用驱动之前还是之后（gRPC 错误详情回传的元信息）。
	Stage commonv1.ExecutionStage
	// Field 指向字段级错误的字段路径。
	Field string
}

func (e *WireCodedError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Sentinel != nil {
		return e.Sentinel.Error()
	}
	return fmt.Sprintf("storage plugin error (%s)", e.Code)
}

func (e *WireCodedError) Unwrap() error {
	return e.Sentinel
}

// EncodeWireError 将 Go 错误编码为稳定的 HTTP 状态码与 WireError（供插件服务端返回）。
func EncodeWireError(err error) (int, WireError) {
	if err == nil {
		return http.StatusOK, WireError{}
	}
	msg := sanitizeWireMessage(err.Error())
	switch {
	case errors.Is(err, ErrInstanceNotFound):
		return http.StatusGone, WireError{Code: WireErrInstanceNotFound, Message: msg}
	case errors.Is(err, ErrNotExist):
		return http.StatusNotFound, WireError{Code: WireErrNotExist, Message: msg}
	case errors.Is(err, ErrClosed):
		return http.StatusServiceUnavailable, WireError{Code: WireErrClosed, Message: msg}
	case errors.Is(err, ErrThumbTooLarge):
		return http.StatusRequestEntityTooLarge, WireError{Code: WireErrThumbTooLarge, Message: msg}
	case errors.Is(err, ErrThumbUnsupported):
		return http.StatusNotImplemented, WireError{Code: WireErrThumbUnsupported, Message: msg}
	case errors.Is(err, ErrUnsupported):
		return http.StatusNotImplemented, WireError{Code: WireErrUnsupported, Message: msg}
	case errors.Is(err, ErrUploadSessionGone):
		return http.StatusGone, WireError{Code: WireErrUploadSessionGone, Message: msg}
	case errors.Is(err, ErrInstancePendingAuth):
		return http.StatusPreconditionRequired, WireError{Code: WireErrPendingAuth, Message: msg}
	case errors.Is(err, context.Canceled):
		return 499, WireError{Code: WireErrCanceled, Message: msg}
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, WireError{Code: WireErrDeadlineExceeded, Message: msg}
	case remote.IsUnreachable(err):
		return http.StatusBadGateway, WireError{Code: WireErrBackendUnreachable, Message: msg}
	default:
		var coded *WireCodedError
		if errors.As(err, &coded) && coded.Code != "" {
			return wireHTTPStatus(coded.Code), WireError{Code: coded.Code, Message: msg}
		}
		return http.StatusInternalServerError, WireError{Code: WireErrInternal, Message: msg}
	}
}

func wireHTTPStatus(code string) int {
	switch code {
	case WireErrNotExist:
		return http.StatusNotFound
	case WireErrClosed:
		return http.StatusServiceUnavailable
	case WireErrUnsupported, WireErrThumbUnsupported:
		return http.StatusNotImplemented
	case WireErrThumbTooLarge:
		return http.StatusRequestEntityTooLarge
	case WireErrUploadSessionGone, WireErrInstanceNotFound:
		return http.StatusGone
	case WireErrBackendUnreachable:
		return http.StatusBadGateway
	case WireErrCanceled:
		return 499
	case WireErrDeadlineExceeded:
		return http.StatusGatewayTimeout
	case WireErrInvalidArgument:
		return http.StatusBadRequest
	case WireErrUnauthorized:
		return http.StatusUnauthorized
	case WireErrConflict:
		return http.StatusConflict
	case WireErrPendingAuth:
		return http.StatusPreconditionRequired
	default:
		return http.StatusInternalServerError
	}
}

// DecodeWireError 将插件返回的非 2xx HTTP 状态码与 JSON 正文映射回保留 errors.Is 语义的宿主错误。
func DecodeWireError(status int, body []byte) error {
	var we WireError
	if len(body) > 0 {
		_ = json.Unmarshal(body, &we)
	}
	we.Code = strings.TrimSpace(we.Code)
	we.Message = sanitizeWireMessage(we.Message)
	if we.Message == "" {
		we.Message = sanitizeWireMessage(strings.TrimSpace(string(body)))
	}
	if we.Message == "" {
		we.Message = fmt.Sprintf("storage plugin returned HTTP %d", status)
	}

	var sentinel error
	switch we.Code {
	case WireErrNotExist:
		sentinel = ErrNotExist
	case WireErrClosed:
		sentinel = ErrClosed
	case WireErrUnsupported:
		sentinel = ErrUnsupported
	case WireErrThumbUnsupported:
		sentinel = ErrThumbUnsupported
	case WireErrThumbTooLarge:
		sentinel = ErrThumbTooLarge
	case WireErrUploadSessionGone:
		sentinel = ErrUploadSessionGone
	case WireErrBackendUnreachable:
		sentinel = remote.ErrUnreachable
	case WireErrCanceled:
		sentinel = context.Canceled
	case WireErrDeadlineExceeded:
		sentinel = context.DeadlineExceeded
	case WireErrInstanceNotFound:
		sentinel = ErrInstanceNotFound
	case WireErrPendingAuth:
		sentinel = ErrInstancePendingAuth
	default:
		switch status {
		case http.StatusNotFound:
			sentinel = ErrNotExist
			if we.Code == "" {
				we.Code = WireErrNotExist
			}
		case http.StatusBadGateway, http.StatusGatewayTimeout:
			sentinel = remote.ErrUnreachable
			if we.Code == "" {
				we.Code = WireErrBackendUnreachable
			}
		default:
			if we.Code == "" {
				we.Code = WireErrInternal
			}
		}
	}
	return &WireCodedError{
		Code:     we.Code,
		Message:  we.Message,
		Sentinel: sentinel,
	}
}

var (
	wireBearerPattern   = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+`)
	wireSecretKVPattern = regexp.MustCompile(`(?i)\b(access_token|refresh_token|client_secret|callback_token|session_token|access_key|access_key_id|secret_key|secret_access_key|x-amz-signature|x-amz-security-token|x-amz-credential)\s*[:=]\s*[^\s&,"']+`)
	wireQueryTokPattern = regexp.MustCompile(`(?i)([?&]token=)[^\s&,"']+`)
)

func sanitizeWireMessage(msg string) string {
	msg = strings.TrimSpace(msg)
	if msg != "" {
		msg = wireBearerPattern.ReplaceAllString(msg, "Bearer [REDACTED]")
		msg = wireSecretKVPattern.ReplaceAllString(msg, "$1=[REDACTED]")
		msg = wireQueryTokPattern.ReplaceAllString(msg, "${1}[REDACTED]")
	}
	const maxLen = 512
	if len(msg) > maxLen {
		msg = msg[:maxLen]
	}
	return msg
}

// ---------------------------------------------------------------------------
// 握手、能力快照与分片策略参数（纯内存零 RPC 计算）
// ---------------------------------------------------------------------------

// OptionalCapabilities 描述实例握手确认的可选 Go 接口集合。
// 宿主据此在构造代理时选择对应的静态接口组合类型。
type OptionalCapabilities struct {
	StreamPutter      bool `json:"stream_putter"`
	MultipartUploader bool `json:"multipart_uploader"`
	FragmentUploader  bool `json:"fragment_uploader"`
	ThumbRenderer     bool `json:"thumb_renderer"`
	Sizer             bool `json:"sizer"`
}

// UploadStrategy 描述 MultipartPartSize / FragmentPartSize 的纯内存本地计算参数。
// 握手返回后由宿主代理缓存，调用 MultipartPartSize / FragmentPartSize 时零 RPC。
type UploadStrategy struct {
	// Algorithm 策略算法版本（如 "s3_v1" / "fixed_v1" / "aligned_v1"）。
	Algorithm string `json:"algorithm,omitempty"`
	// SimpleUploadMaxSize 小于等于该阈值时不走可续传会话（返回 0）。
	SimpleUploadMaxSize int64 `json:"simple_upload_max_size,omitempty"`
	// DefaultPartSize 默认分片大小（字节）。
	DefaultPartSize int64 `json:"default_part_size,omitempty"`
	// MinPartSize 最小分片大小（字节）。
	MinPartSize int64 `json:"min_part_size,omitempty"`
	// MaxPartSize 最大分片大小（字节）。
	MaxPartSize int64 `json:"max_part_size,omitempty"`
	// Alignment 分片大小对齐粒度（字节，如 OneDrive 320KiB、Google Drive 256KiB）。
	Alignment int64 `json:"alignment,omitempty"`
	// MaxParts 最大分片数（如 S3 10000）。
	MaxParts int64 `json:"max_parts,omitempty"`
}

// ComputePartSize 在宿主侧纯内存计算给定对象大小的分片尺寸，返回 0 表示不走可续传会话。
func (s UploadStrategy) ComputePartSize(size int64) int64 {
	if size <= 0 || s.DefaultPartSize <= 0 {
		return 0
	}
	if s.SimpleUploadMaxSize > 0 && size <= s.SimpleUploadMaxSize {
		return 0
	}
	part := s.DefaultPartSize
	if s.MaxParts > 0 {
		need := (size + s.MaxParts - 1) / s.MaxParts
		if need > part {
			part = need
		}
	}
	if s.MinPartSize > 0 && part < s.MinPartSize && size > s.MinPartSize {
		part = s.MinPartSize
	}
	if s.Alignment > 1 {
		if rem := part % s.Alignment; rem != 0 {
			part += s.Alignment - rem
		}
	}
	if s.MaxPartSize > 0 && part > s.MaxPartSize {
		part = s.MaxPartSize
		if s.Alignment > 1 {
			part = (part / s.Alignment) * s.Alignment
		}
	}
	return part
}

// PluginCapabilitiesResponse 是 GET /storage/v1/capabilities 的响应结构。
type PluginCapabilitiesResponse struct {
	PluginID               string `json:"plugin_id"`
	Version                string `json:"version"`
	StorageProtocolVersion string `json:"storage_protocol_version"`
	StorageType            string `json:"storage_type"`
	Caps                   *Caps  `json:"caps,omitempty"`
	OAuthProvider          bool   `json:"oauth_provider,omitempty"`
	ConfigSchemaVersion    uint32 `json:"config_schema_version,omitempty"`
	ConfigSchemaSHA256     string `json:"config_schema_sha256,omitempty"`
}

// OAuthCallbackConfig 是宿主为已发布实例下发的 OAuth 写回通道配置。
// 候选探测句柄（Ephemeral=true）不下发此配置，禁止轮换写回线上令牌。
type OAuthCallbackConfig struct {
	// URL 是历史 HTTP 回调地址（带 scheme）；Managed gRPC 写回不使用它。
	URL   string `json:"url"`
	Token string `json:"token"`
	// Endpoint 是宿主共享回调监听器的 gRPC 端点描述（Managed 写回的唯一允许路径）。
	Endpoint       *commonv1.CallbackEndpoint `json:"endpoint,omitempty"`
	AuthGeneration uint64                     `json:"auth_generation"`
	TokenVersion   uint64                     `json:"token_version"`
}

// InstanceInitRequest 是 POST /storage/v1/instances 的请求体。
type InstanceInitRequest struct {
	Handle            string               `json:"instance_handle"`
	DriverName        string               `json:"driver_name"`
	DriverType        string               `json:"driver_type"`
	Root              string               `json:"root,omitempty"`
	Settings          map[string]any       `json:"settings,omitempty"`
	BindingGeneration uint64               `json:"binding_generation,omitempty"`
	RuntimeGeneration uint64               `json:"runtime_generation,omitempty"`
	Ephemeral         bool                 `json:"ephemeral,omitempty"`
	TTLSeconds        int                  `json:"ttl_seconds,omitempty"`
	OAuthCallback     *OAuthCallbackConfig `json:"oauth_callback,omitempty"`
	// CallbackWriter 由插件 gRPC 服务端注入：用会话 mTLS 分区凭据把令牌写回宿主，不参与序列化。
	CallbackWriter CallbackTokenWriter `json:"-"`
}

// InstanceInitResponse 是 POST /storage/v1/instances 的响应体。
type InstanceInitResponse struct {
	Handle            string               `json:"instance_handle"`
	DriverType        string               `json:"driver_type"`
	Caps              Caps                 `json:"caps"`
	Optional          OptionalCapabilities `json:"optional"`
	MultipartStrategy *UploadStrategy      `json:"multipart_strategy,omitempty"`
	FragmentStrategy  *UploadStrategy      `json:"fragment_strategy,omitempty"`
}

// ---------------------------------------------------------------------------
// 数据面与 OAuth 协议 JSON 消息
// ---------------------------------------------------------------------------

type PluginExistsResponse struct {
	Exists bool `json:"exists"`
}

type PluginSizeResponse struct {
	Size int64 `json:"size"`
}

type PluginCreateMultipartRequest struct {
	Key string `json:"key"`
}

type PluginCreateMultipartResponse struct {
	UploadID string `json:"upload_id"`
}

type PluginUploadPartResponse struct {
	ETag string `json:"etag"`
}

type PluginListPartsResponse struct {
	Parts []UploadPart `json:"parts"`
}

type PluginCompleteMultipartRequest struct {
	Key      string       `json:"key"`
	UploadID string       `json:"upload_id"`
	Parts    []UploadPart `json:"parts"`
}

type PluginAbortMultipartRequest struct {
	Key      string `json:"key"`
	UploadID string `json:"upload_id"`
}

type PluginCreateFragmentRequest struct {
	Key string `json:"key"`
}

type PluginCreateFragmentResponse struct {
	UploadURL  string `json:"upload_url"`
	ExpireUnix int64  `json:"expire_unix"`
}

type PluginFragmentURLRequest struct {
	UploadURL string `json:"upload_url"`
}

type PluginQueryFragmentOffsetResponse struct {
	Next       int64 `json:"next"`
	ExpireUnix int64 `json:"expire_unix"`
}

type PluginPutFragmentRangeResponse struct {
	Done       bool  `json:"done"`
	ExpireUnix int64 `json:"expire_unix"`
}

// OAuthTokenCallbackRequest 是插件写回刷新后 OAuth 令牌给宿主内部回环端点的请求体。
type OAuthTokenCallbackRequest struct {
	PluginID          string        `json:"plugin_id"`
	RuntimeGeneration uint64        `json:"runtime_generation"`
	InstanceHandle    string        `json:"instance_handle"`
	DriverName        string        `json:"driver_name"`
	BindingGeneration uint64        `json:"binding_generation"`
	AuthGeneration    uint64        `json:"auth_generation"`
	TokenVersion      uint64        `json:"token_version"`
	UpdateID          string        `json:"update_id"`
	Token             TokenSnapshot `json:"token"`
}

// OAuthTokenCallbackResponse 是宿主确认落盘后的响应体。
type OAuthTokenCallbackResponse struct {
	Accepted     bool   `json:"accepted"`
	TokenVersion uint64 `json:"token_version,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
	Message      string `json:"message,omitempty"`
}

// OAuthUpdatePushRequest 是宿主主动推送重新授权或清除凭据给插件实例的请求体。
type OAuthUpdatePushRequest struct {
	Action         string         `json:"action"` // "refresh" | "clear"
	AuthGeneration uint64         `json:"auth_generation"`
	TokenVersion   uint64         `json:"token_version"`
	Token          *TokenSnapshot `json:"token,omitempty"`
}
