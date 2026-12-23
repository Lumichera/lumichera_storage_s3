package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"lumichera_storage_s3/internal/sdk/core/remote"
	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

// pluginReason 把宿主侧哨兵错误映射为稳定业务原因。
func pluginReason(err error) (commonv1.ErrorReason, codes.Code) {
	switch {
	case err == nil:
		return commonv1.ErrorReason_ERROR_REASON_UNSPECIFIED, codes.OK
	case errors.Is(err, ErrNotExist):
		return commonv1.ErrorReason_ERROR_REASON_NOT_EXIST, codes.NotFound
	case errors.Is(err, ErrInstanceNotFound):
		return commonv1.ErrorReason_ERROR_REASON_INSTANCE_NOT_FOUND, codes.FailedPrecondition
	case errors.Is(err, ErrUploadSessionGone):
		return commonv1.ErrorReason_ERROR_REASON_UPLOAD_SESSION_GONE, codes.FailedPrecondition
	case errors.Is(err, ErrInstancePendingAuth):
		return commonv1.ErrorReason_ERROR_REASON_PENDING_AUTH, codes.FailedPrecondition
	case errors.Is(err, ErrThumbTooLarge):
		return commonv1.ErrorReason_ERROR_REASON_THUMB_TOO_LARGE, codes.ResourceExhausted
	case errors.Is(err, ErrThumbUnsupported):
		return commonv1.ErrorReason_ERROR_REASON_THUMB_UNSUPPORTED, codes.Unimplemented
	case errors.Is(err, ErrUnsupported):
		return commonv1.ErrorReason_ERROR_REASON_UNSUPPORTED, codes.Unimplemented
	case errors.Is(err, remote.ErrUnreachable):
		return commonv1.ErrorReason_ERROR_REASON_BACKEND_UNREACHABLE, codes.Unavailable
	case errors.Is(err, ErrClosed):
		return commonv1.ErrorReason_ERROR_REASON_CLOSED, codes.Unavailable
	case errors.Is(err, context.Canceled):
		return commonv1.ErrorReason_ERROR_REASON_CANCELED, codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return commonv1.ErrorReason_ERROR_REASON_DEADLINE_EXCEEDED, codes.DeadlineExceeded
	case errors.Is(err, ErrInvalidRequest):
		return commonv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, codes.InvalidArgument
	}
	var wce *WireCodedError
	if errors.As(err, &wce) {
		switch wce.Code {
		case WireErrNotExist:
			return commonv1.ErrorReason_ERROR_REASON_NOT_EXIST, codes.NotFound
		case WireErrInstanceNotFound:
			return commonv1.ErrorReason_ERROR_REASON_INSTANCE_NOT_FOUND, codes.FailedPrecondition
		case WireErrUploadSessionGone:
			return commonv1.ErrorReason_ERROR_REASON_UPLOAD_SESSION_GONE, codes.FailedPrecondition
		case WireErrPendingAuth:
			return commonv1.ErrorReason_ERROR_REASON_PENDING_AUTH, codes.FailedPrecondition
		case WireErrThumbTooLarge:
			return commonv1.ErrorReason_ERROR_REASON_THUMB_TOO_LARGE, codes.ResourceExhausted
		case WireErrThumbUnsupported:
			return commonv1.ErrorReason_ERROR_REASON_THUMB_UNSUPPORTED, codes.Unimplemented
		case WireErrUnsupported:
			return commonv1.ErrorReason_ERROR_REASON_UNSUPPORTED, codes.Unimplemented
		case WireErrInvalidArgument:
			return commonv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, codes.InvalidArgument
		case WireErrConflict:
			return commonv1.ErrorReason_ERROR_REASON_CONFLICT, codes.Aborted
		case WireErrUnauthorized:
			return commonv1.ErrorReason_ERROR_REASON_UNAUTHORIZED, codes.Unauthenticated
		case WireErrPermissionDenied:
			return commonv1.ErrorReason_ERROR_REASON_UNAUTHORIZED, codes.PermissionDenied
		case WireErrClosed:
			return commonv1.ErrorReason_ERROR_REASON_CLOSED, codes.Unavailable
		case WireErrBackendUnreachable:
			return commonv1.ErrorReason_ERROR_REASON_BACKEND_UNREACHABLE, codes.Unavailable
		case WireErrCanceled:
			return commonv1.ErrorReason_ERROR_REASON_CANCELED, codes.Canceled
		case WireErrDeadlineExceeded:
			return commonv1.ErrorReason_ERROR_REASON_DEADLINE_EXCEEDED, codes.DeadlineExceeded
		}
	}
	return commonv1.ErrorReason_ERROR_REASON_INTERNAL, codes.Internal
}

// PluginStatusError 把宿主错误转换为携带类型化 PluginError 详情的 gRPC 状态错误。
func PluginStatusError(err error) error {
	if err == nil {
		return nil
	}
	reason, code := pluginReason(err)
	stage := commonv1.ExecutionStage_EXECUTION_STAGE_UNSPECIFIED
	if errors.Is(err, ErrSideEffectUncertain) || errors.Is(err, ErrPostCommit) {
		stage = commonv1.ExecutionStage_EXECUTION_STAGE_AFTER_DRIVER
	} else if errors.Is(err, ErrPreCommit) ||
		(reason == commonv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT) {
		// 参数/能力/句柄等未触达驱动的失败统一标注 pre-commit。
		stage = commonv1.ExecutionStage_EXECUTION_STAGE_BEFORE_DRIVER
	}
	detail := &commonv1.PluginError{
		Reason:              reason,
		Message:             sanitizeWireMessage(err.Error()),
		Stage:               stage,
		SideEffectUncertain: errors.Is(err, ErrSideEffectUncertain),
	}
	var fieldErr *PluginFieldError
	if errors.As(err, &fieldErr) {
		detail.Field = fieldErr.Field
	} else {
		var wce *WireCodedError
		if errors.As(err, &wce) && wce.Field != "" {
			detail.Field = wce.Field
		}
	}
	st := status.New(code, detail.Message)
	if withDetails, derr := st.WithDetails(detail); derr == nil {
		return withDetails.Err()
	}
	return st.Err()
}

// PluginFieldError 为失败附加字段级定位，供宿主诊断与表单回填。
type PluginFieldError struct {
	Field string
	Err   error
}

func (e *PluginFieldError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Field, e.Err)
	}
	return e.Field
}

func (e *PluginFieldError) Unwrap() error { return e.Err }

// FieldError 为失败附加字段路径，供驱动配置校验返回可定位错误。
func FieldError(field string, err error) error {
	return &PluginFieldError{Field: field, Err: err}
}

// ErrPreCommit 标注错误发生在调用驱动之前。
var ErrPreCommit = errors.New("storage plugin: failure before driver call")

// ErrPostCommit 标注错误发生在驱动调用之后。
var ErrPostCommit = errors.New("storage plugin: failure after driver call")

// ErrSideEffectUncertain 标注流式写入可能已产生远端副作用。
var ErrSideEffectUncertain = errors.New("storage plugin: side effect uncertain")

// PluginErrorDetail 从 gRPC 状态中提取 PluginError 详情。
func PluginErrorDetail(err error) (*commonv1.PluginError, bool) {
	if err == nil {
		return nil, false
	}
	st, ok := status.FromError(err)
	if !ok || st == nil {
		return nil, false
	}
	for _, d := range st.Details() {
		switch v := d.(type) {
		case *commonv1.PluginError:
			return v, true
		case *anypb.Any:
			msg := &commonv1.PluginError{}
			if uerr := v.UnmarshalTo(msg); uerr == nil {
				return msg, true
			}
		}
	}
	return nil, false
}

// DecodePluginError 把插件返回的 gRPC 状态映射回保留 errors.Is 语义的宿主错误。
// 裸 UNIMPLEMENTED / RESOURCE_EXHAUSTED / UNAVAILABLE（不带业务详情）严格归为
// ErrPluginUnavailable 或协议不兼容，绝不冒充分支业务错误。
func DecodePluginError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("%w: %v", ErrPluginUnavailable, err)
	}
	detail, hasDetail := PluginErrorDetail(err)
	msg := sanitizeWireMessage(st.Message())
	if msg == "" {
		msg = st.Code().String()
	}
	if !hasDetail || detail.GetReason() == commonv1.ErrorReason_ERROR_REASON_UNSPECIFIED {
		switch st.Code() {
		case codes.NotFound:
			return fmt.Errorf("%w: %s", ErrNotExist, msg)
		case codes.Canceled:
			return context.Canceled
		case codes.DeadlineExceeded:
			return context.DeadlineExceeded
		case codes.Unauthenticated:
			return &WireCodedError{Code: WireErrUnauthorized, Message: msg}
		case codes.PermissionDenied:
			return &WireCodedError{Code: WireErrPermissionDenied, Message: msg}
		case codes.Unimplemented, codes.Unavailable, codes.Internal, codes.ResourceExhausted:
			// 裸状态码一律视为服务端缺失 RPC / 传输或限额问题，不得冒充业务错误。
			return fmt.Errorf("%w: %s", ErrPluginUnavailable, msg)
		default:
			return &WireCodedError{Code: WireErrInternal, Message: msg}
		}
	}

	sentinel := sentinelForReason(detail.GetReason())
	code := wireCodeForReason(detail.GetReason())
	if detail.GetReason() == commonv1.ErrorReason_ERROR_REASON_UNAUTHORIZED && st.Code() == codes.PermissionDenied {
		// 业务原因只有一个 UNAUTHORIZED，权限细分必须由 gRPC 状态码恢复。
		code = WireErrPermissionDenied
	}
	we := &WireCodedError{
		Code:     code,
		Message:  msg,
		Sentinel: sentinel,
		Stage:    detail.GetStage(),
		Field:    detail.GetField(),
	}
	if detail.GetSideEffectUncertain() {
		return errors.Join(we, ErrSideEffectUncertain)
	}
	return we
}

func sentinelForReason(reason commonv1.ErrorReason) error {
	switch reason {
	case commonv1.ErrorReason_ERROR_REASON_NOT_EXIST:
		return ErrNotExist
	case commonv1.ErrorReason_ERROR_REASON_INSTANCE_NOT_FOUND:
		return ErrInstanceNotFound
	case commonv1.ErrorReason_ERROR_REASON_UPLOAD_SESSION_GONE:
		return ErrUploadSessionGone
	case commonv1.ErrorReason_ERROR_REASON_PENDING_AUTH:
		return ErrInstancePendingAuth
	case commonv1.ErrorReason_ERROR_REASON_UNSUPPORTED:
		return ErrUnsupported
	case commonv1.ErrorReason_ERROR_REASON_THUMB_UNSUPPORTED:
		return ErrThumbUnsupported
	case commonv1.ErrorReason_ERROR_REASON_THUMB_TOO_LARGE:
		return ErrThumbTooLarge
	case commonv1.ErrorReason_ERROR_REASON_BACKEND_UNREACHABLE:
		return remote.ErrUnreachable
	case commonv1.ErrorReason_ERROR_REASON_CLOSED:
		return ErrClosed
	case commonv1.ErrorReason_ERROR_REASON_CANCELED:
		return context.Canceled
	case commonv1.ErrorReason_ERROR_REASON_DEADLINE_EXCEEDED:
		return context.DeadlineExceeded
	}
	return nil
}

func wireCodeForReason(reason commonv1.ErrorReason) string {
	switch reason {
	case commonv1.ErrorReason_ERROR_REASON_NOT_EXIST:
		return WireErrNotExist
	case commonv1.ErrorReason_ERROR_REASON_INSTANCE_NOT_FOUND:
		return WireErrInstanceNotFound
	case commonv1.ErrorReason_ERROR_REASON_UPLOAD_SESSION_GONE:
		return WireErrUploadSessionGone
	case commonv1.ErrorReason_ERROR_REASON_PENDING_AUTH:
		return WireErrPendingAuth
	case commonv1.ErrorReason_ERROR_REASON_UNSUPPORTED:
		return WireErrUnsupported
	case commonv1.ErrorReason_ERROR_REASON_THUMB_UNSUPPORTED:
		return WireErrThumbUnsupported
	case commonv1.ErrorReason_ERROR_REASON_THUMB_TOO_LARGE:
		return WireErrThumbTooLarge
	case commonv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT:
		return WireErrInvalidArgument
	case commonv1.ErrorReason_ERROR_REASON_CONFLICT:
		return WireErrConflict
	case commonv1.ErrorReason_ERROR_REASON_UNAUTHORIZED:
		return WireErrUnauthorized
	case commonv1.ErrorReason_ERROR_REASON_CLOSED:
		return WireErrClosed
	case commonv1.ErrorReason_ERROR_REASON_BACKEND_UNREACHABLE:
		return WireErrBackendUnreachable
	case commonv1.ErrorReason_ERROR_REASON_CANCELED:
		return WireErrCanceled
	case commonv1.ErrorReason_ERROR_REASON_DEADLINE_EXCEEDED:
		return WireErrDeadlineExceeded
	}
	return WireErrInternal
}

// ---------------------------------------------------------------------------
// 结构与配置值转换
// ---------------------------------------------------------------------------

func capsToWire(c Caps) *storagev1.Caps {
	return &storagev1.Caps{
		RangeRead:  c.RangeRead,
		Append:     c.Append,
		AtomicMove: c.AtomicMove,
		LocalPath:  c.LocalPath,
	}
}

func capsFromWire(c *storagev1.Caps) Caps {
	if c == nil {
		return Caps{}
	}
	return Caps{
		RangeRead:  c.GetRangeRead(),
		Append:     c.GetAppend(),
		AtomicMove: c.GetAtomicMove(),
		LocalPath:  c.GetLocalPath(),
	}
}

func optionalToWire(o OptionalCapabilities) *storagev1.OptionalCapabilities {
	return &storagev1.OptionalCapabilities{
		StreamPutter:      o.StreamPutter,
		MultipartUploader: o.MultipartUploader,
		FragmentUploader:  o.FragmentUploader,
		ThumbRenderer:     o.ThumbRenderer,
		Sizer:             o.Sizer,
	}
}

func optionalFromWire(o *storagev1.OptionalCapabilities) OptionalCapabilities {
	if o == nil {
		return OptionalCapabilities{}
	}
	return OptionalCapabilities{
		StreamPutter:      o.GetStreamPutter(),
		MultipartUploader: o.GetMultipartUploader(),
		FragmentUploader:  o.GetFragmentUploader(),
		ThumbRenderer:     o.GetThumbRenderer(),
		Sizer:             o.GetSizer(),
	}
}

func strategyToWire(s *UploadStrategy) *storagev1.UploadStrategy {
	if s == nil {
		return nil
	}
	return &storagev1.UploadStrategy{
		Algorithm:           s.Algorithm,
		SimpleUploadMaxSize: s.SimpleUploadMaxSize,
		DefaultPartSize:     s.DefaultPartSize,
		MinPartSize:         s.MinPartSize,
		MaxPartSize:         s.MaxPartSize,
		Alignment:           s.Alignment,
		MaxParts:            s.MaxParts,
	}
}

func strategyFromWire(s *storagev1.UploadStrategy) *UploadStrategy {
	if s == nil {
		return nil
	}
	return &UploadStrategy{
		Algorithm:           s.GetAlgorithm(),
		SimpleUploadMaxSize: s.GetSimpleUploadMaxSize(),
		DefaultPartSize:     s.GetDefaultPartSize(),
		MinPartSize:         s.GetMinPartSize(),
		MaxPartSize:         s.GetMaxPartSize(),
		Alignment:           s.GetAlignment(),
		MaxParts:            s.GetMaxParts(),
	}
}

func objectInfoToWire(i ObjectInfo) *storagev1.ObjectInfo {
	return &storagev1.ObjectInfo{Key: i.Key, Size: i.Size, ModTimeUnix: i.ModTime, Etag: i.ETag}
}

func uploadPartsToWire(parts []UploadPart) []*storagev1.UploadPart {
	out := make([]*storagev1.UploadPart, 0, len(parts))
	for _, p := range parts {
		out = append(out, &storagev1.UploadPart{Number: p.Number, Etag: p.ETag, Size: p.Size})
	}
	return out
}

func uploadPartsFromWire(parts []*storagev1.UploadPart) []UploadPart {
	out := make([]UploadPart, 0, len(parts))
	for _, p := range parts {
		if p == nil {
			continue
		}
		out = append(out, UploadPart{Number: p.GetNumber(), ETag: p.GetEtag(), Size: p.GetSize()})
	}
	return out
}

func tokenToWire(t TokenSnapshot) *storagev1.TokenSnapshot {
	return &storagev1.TokenSnapshot{
		AccessToken:    t.AccessToken,
		RefreshToken:   t.RefreshToken,
		ExpiresIn:      int32(t.ExpiresIn),
		ExtExpiresIn:   int32(t.ExtExpiresIn),
		TokenType:      t.TokenType,
		AcquiredAtUnix: t.AcquiredAtUnix,
		Extra:          t.Extra,
	}
}

func tokenFromWire(t *storagev1.TokenSnapshot) TokenSnapshot {
	if t == nil {
		return TokenSnapshot{}
	}
	return TokenSnapshot{
		AccessToken:    t.GetAccessToken(),
		RefreshToken:   t.GetRefreshToken(),
		ExpiresIn:      int(t.GetExpiresIn()),
		ExtExpiresIn:   int(t.GetExtExpiresIn()),
		TokenType:      t.GetTokenType(),
		AcquiredAtUnix: t.GetAcquiredAtUnix(),
		Extra:          t.GetExtra(),
	}
}

// SettingsToWire 把驱动配置映射为递归 ConfigValue，保留 int64 精度与显式空值。
func SettingsToWire(in map[string]any) (map[string]*storagev1.ConfigValue, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make(map[string]*storagev1.ConfigValue, len(in))
	for k, v := range in {
		cv, err := configValueToWire(v)
		if err != nil {
			return nil, fmt.Errorf("settings.%s: %w", k, err)
		}
		out[k] = cv
	}
	return out, nil
}

func configValueToWire(v any) (*storagev1.ConfigValue, error) {
	switch val := v.(type) {
	case nil:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_NullValue{NullValue: storagev1.ExplicitNull_EXPLICIT_NULL_VALUE}}, nil
	case string:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_StringValue{StringValue: val}}, nil
	case bool:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_BoolValue{BoolValue: val}}, nil
	case int:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_IntValue{IntValue: int64(val)}}, nil
	case int32:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_IntValue{IntValue: int64(val)}}, nil
	case int64:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_IntValue{IntValue: val}}, nil
	case uint:
		if uint64(val) > math.MaxInt64 {
			return nil, fmt.Errorf("value %d exceeds int64 range", val)
		}
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_IntValue{IntValue: int64(val)}}, nil
	case uint64:
		if val > math.MaxInt64 {
			return nil, fmt.Errorf("value %d exceeds int64 range", val)
		}
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_IntValue{IntValue: int64(val)}}, nil
	case float32:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_DoubleValue{DoubleValue: float64(val)}}, nil
	case float64:
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_DoubleValue{DoubleValue: val}}, nil
	case []any:
		list := &storagev1.ConfigList{Values: make([]*storagev1.ConfigValue, 0, len(val))}
		for i, item := range val {
			cv, err := configValueToWire(item)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			list.Values = append(list.Values, cv)
		}
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_ListValue{ListValue: list}}, nil
	case []string:
		list := &storagev1.ConfigList{Values: make([]*storagev1.ConfigValue, 0, len(val))}
		for _, item := range val {
			list.Values = append(list.Values, &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_StringValue{StringValue: item}})
		}
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_ListValue{ListValue: list}}, nil
	case map[string]any:
		m := &storagev1.ConfigMap{Values: make(map[string]*storagev1.ConfigValue, len(val))}
		for k, item := range val {
			cv, err := configValueToWire(item)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", k, err)
			}
			m.Values[k] = cv
		}
		return &storagev1.ConfigValue{Kind: &storagev1.ConfigValue_MapValue{MapValue: m}}, nil
	case time.Time:
		return nil, fmt.Errorf("unsupported TOML datetime value")
	default:
		return nil, fmt.Errorf("unsupported TOML value type %T", v)
	}
}

// SettingsFromWire 把递归 ConfigValue 还原为驱动配置。
func SettingsFromWire(in map[string]*storagev1.ConfigValue) (map[string]any, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		val, err := configValueFromWire(v)
		if err != nil {
			return nil, fmt.Errorf("settings.%s: %w", k, err)
		}
		out[k] = val
	}
	return out, nil
}

func configValueFromWire(v *storagev1.ConfigValue) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch kind := v.GetKind().(type) {
	case *storagev1.ConfigValue_StringValue:
		return kind.StringValue, nil
	case *storagev1.ConfigValue_BoolValue:
		return kind.BoolValue, nil
	case *storagev1.ConfigValue_IntValue:
		return kind.IntValue, nil
	case *storagev1.ConfigValue_DoubleValue:
		return kind.DoubleValue, nil
	case *storagev1.ConfigValue_NullValue:
		if kind.NullValue != storagev1.ExplicitNull_EXPLICIT_NULL_VALUE {
			return nil, fmt.Errorf("explicit null value is required")
		}
		return nil, nil
	case *storagev1.ConfigValue_ListValue:
		list := make([]any, 0, len(kind.ListValue.GetValues()))
		for i, item := range kind.ListValue.GetValues() {
			val, err := configValueFromWire(item)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			list = append(list, val)
		}
		return list, nil
	case *storagev1.ConfigValue_MapValue:
		m := make(map[string]any, len(kind.MapValue.GetValues()))
		for k, item := range kind.MapValue.GetValues() {
			val, err := configValueFromWire(item)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", k, err)
			}
			m[k] = val
		}
		return m, nil
	default:
		return nil, fmt.Errorf("unsupported config value")
	}
}
