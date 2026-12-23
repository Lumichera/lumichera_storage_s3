package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CallbackTokenWriter 把令牌写回宿主（由插件会话通过 mTLS HostOAuth 服务实现）。
// 返回的 gRPC 状态码由写回客户端分类：认证/权限/参数/前置条件失败视为宿主明确拒绝，不再重试。
type CallbackTokenWriter interface {
	PersistCallbackToken(ctx context.Context, req *storagev1.PersistTokenRequest) (*storagev1.PersistTokenResponse, error)
}

// OAuthWritebackRejected 表示宿主明确拒绝本次令牌写回（旧代次、授权代次过期、凭证失效或参数错误）。
// 调用方不得重试，且不得发布该令牌快照。
type OAuthWritebackRejected struct {
	Code    string
	Message string
}

func (e *OAuthWritebackRejected) Error() string {
	code := strings.TrimSpace(e.Code)
	if code == "" {
		code = "rejected"
	}
	if e.Message == "" {
		return "oauth writeback rejected: " + code
	}
	return fmt.Sprintf("oauth writeback rejected (%s): %s", code, e.Message)
}

// PluginOAuthWriteback 是插件进程侧的 OAuth 令牌回环写回客户端。
// 每次令牌轮换生成唯一幂等 update_id；确认丢失时以同一 update_id 重试，
// 宿主确认落盘后插件才发布新令牌快照。
type PluginOAuthWriteback struct {
	pluginID   string
	driverName string
	handle     string
	runtimeGen uint64
	bindingGen uint64
	cbURL      string
	cbToken    string
	client     *http.Client
	// writer 非空时通过 mTLS HostOAuth gRPC 写回（Managed 的唯一允许路径）。
	writer CallbackTokenWriter

	mu           sync.Mutex
	authGen      uint64
	tokenVersion uint64
}

// NewPluginOAuthWriteback 根据实例初始化请求中的 OAuthCallback 构造写回客户端；
// 临时候选句柄（Ephemeral 或 OAuthCallback==nil）返回 nil，禁止写回线上令牌。
func NewPluginOAuthWriteback(pluginID string, req InstanceInitRequest, client *http.Client) *PluginOAuthWriteback {
	if req.Ephemeral || req.OAuthCallback == nil || strings.TrimSpace(req.OAuthCallback.Token) == "" {
		return nil
	}
	// 既没有回调地址也没有会话回调通道时视为无写回能力；
	// 仅有裸地址（127.0.0.1:<port>，无 scheme）但无通道时仍构造，以便写回时显式报错而不是静默失败。
	if strings.TrimSpace(req.OAuthCallback.URL) == "" && req.CallbackWriter == nil {
		return nil
	}
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &PluginOAuthWriteback{
		pluginID:     pluginID,
		driverName:   req.DriverName,
		handle:       req.Handle,
		runtimeGen:   req.RuntimeGeneration,
		bindingGen:   req.BindingGeneration,
		cbURL:        req.OAuthCallback.URL,
		cbToken:      req.OAuthCallback.Token,
		client:       client,
		writer:       req.CallbackWriter,
		authGen:      req.OAuthCallback.AuthGeneration,
		tokenVersion: req.OAuthCallback.TokenVersion,
	}
}

// AdvanceFromHostPush 在宿主主动推送重新授权/清除时同步最新的授权代次与令牌版本。
func (w *PluginOAuthWriteback) AdvanceFromHostPush(authGen, tokenVersion uint64) {
	_ = w.TryAdvanceFromHostPush(authGen, tokenVersion)
}

// TryAdvanceFromHostPush 在写回锁内原子校验并推进宿主推送的授权代次与令牌版本，
// 拒绝乱序到达的过期推送。
func (w *PluginOAuthWriteback) TryAdvanceFromHostPush(authGen, tokenVersion uint64) bool {
	if w == nil {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if IsStaleOAuthPush(true, w.authGen, w.tokenVersion, "", OAuthUpdatePushRequest{
		AuthGeneration: authGen,
		TokenVersion:   tokenVersion,
	}) {
		return false
	}
	w.authGen = authGen
	w.tokenVersion = tokenVersion
	return true
}

// IsStaleOAuthPush 判断宿主推送的授权更新是否落后于本地已确认代次或同代次同版本发生动作冲突。
func IsStaleOAuthPush(hasGen bool, curAuthGen, curTokenVersion uint64, curAction string, req OAuthUpdatePushRequest) bool {
	if !hasGen {
		return false
	}
	if req.AuthGeneration != curAuthGen {
		return req.AuthGeneration < curAuthGen
	}
	if req.TokenVersion != curTokenVersion {
		return req.TokenVersion < curTokenVersion
	}
	return curAction != "" && req.Action != curAction
}

// ErrOAuthWritebackRequiresGRPC 表示插件仍在用已废弃的 HTTP 回调配置写回令牌。
// Managed 只允许反向 HostOAuth gRPC 服务，该错误用于在缺少会话回调通道时显式失败而不是静默重试。
var ErrOAuthWritebackRequiresGRPC = errors.New("storage plugin: oauth writeback requires HostOAuth gRPC")

// PersistBeforePublish 将插件刚刷新得到的令牌同步写回宿主持久化；确认丢失时用同一 update_id 重试。
// 若宿主拒收（旧代次/授权代次过期）或落盘失败，返回错误，调用方不得发布该快照。
func (w *PluginOAuthWriteback) PersistBeforePublish(ctx context.Context, snap TokenSnapshot) error {
	if w == nil {
		return nil
	}
	if w.writer == nil && !strings.Contains(w.cbURL, "://") {
		// Managed 回调端点是 127.0.0.1:<port>（无 scheme）：禁止回落到 HTTP。
		return ErrOAuthWritebackRequiresGRPC
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	updateID := uuid.NewString()
	payload := OAuthTokenCallbackRequest{
		PluginID:          w.pluginID,
		RuntimeGeneration: w.runtimeGen,
		InstanceHandle:    w.handle,
		DriverName:        w.driverName,
		BindingGeneration: w.bindingGen,
		AuthGeneration:    w.authGen,
		TokenVersion:      w.tokenVersion,
		UpdateID:          updateID,
		Token:             snap,
	}
	if w.writer != nil {
		return w.persistGRPC(ctx, payload)
	}
	return w.persistHTTP(ctx, payload, updateID)
}

// persistGRPC 通过 mTLS HostOAuth 写回；同一 update_id 幂等重试，宿主明确拒绝时立即返回。
func (w *PluginOAuthWriteback) persistGRPC(ctx context.Context, payload OAuthTokenCallbackRequest) error {
	req := &storagev1.PersistTokenRequest{
		PluginId:          payload.PluginID,
		RuntimeGeneration: payload.RuntimeGeneration,
		InstanceHandle:    payload.InstanceHandle,
		DriverName:        payload.DriverName,
		BindingGeneration: payload.BindingGeneration,
		AuthGeneration:    payload.AuthGeneration,
		TokenVersion:      payload.TokenVersion,
		UpdateId:          payload.UpdateID,
		CallbackToken:     w.cbToken,
		Token:             tokenToWire(payload.Token),
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * 150 * time.Millisecond):
			}
		}
		resp, err := w.writer.PersistCallbackToken(ctx, req)
		if err == nil && resp != nil && resp.GetAccepted() {
			if resp.GetTokenVersion() > w.tokenVersion {
				w.tokenVersion = resp.GetTokenVersion()
			} else {
				w.tokenVersion++
			}
			return nil
		}
		if err == nil {
			// 宿主返回未接受但无错误：属于明确拒绝，不得重试。
			err = &OAuthWritebackRejected{Code: "not_accepted", Message: "host did not accept the token writeback"}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if !isRetryableWritebackError(err) {
			return err
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("oauth writeback failed")
	}
	return lastErr
}

// isRetryableWritebackError 判断写回错误是否可重试。
// 按白名单判定：只有瞬时传输/服务端错误才重试；其余（含宿主明确拒绝的
// Unauthenticated/PermissionDenied/InvalidArgument/FailedPrecondition/Aborted、
// 以及本地配置与会话关闭等非 gRPC 错误）立即中止。
func isRetryableWritebackError(err error) bool {
	if err == nil {
		return false
	}
	var rejected *OAuthWritebackRejected
	if errors.As(err, &rejected) {
		return false
	}
	if errors.Is(err, ErrOAuthWritebackRequiresGRPC) || errors.Is(err, plugintransport.ErrSessionClosed) ||
		errors.Is(err, plugintransport.ErrCallbackNotConfigured) {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		// 非 gRPC 状态错误：视为本地致命错误，不重试。
		return false
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted:
		return true
	}
	return false
}

// persistHTTP 是历史 HTTP 回调写回路径（仅用于显式带 scheme 的旧配置）。
func (w *PluginOAuthWriteback) persistHTTP(ctx context.Context, payload OAuthTokenCallbackRequest, updateID string) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * 150 * time.Millisecond):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.cbURL, bytes.NewReader(raw))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+w.cbToken)
		resp, err := w.client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("oauth writeback transport failed (update_id=%s): %w", updateID, err)
			continue
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 32<<10))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = fmt.Errorf("oauth writeback read ack failed (update_id=%s): %w", updateID, readErr)
			continue
		}
		var ack OAuthTokenCallbackResponse
		_ = json.Unmarshal(body, &ack)
		if resp.StatusCode >= 200 && resp.StatusCode < 300 && ack.Accepted {
			if ack.TokenVersion > w.tokenVersion {
				w.tokenVersion = ack.TokenVersion
			} else {
				w.tokenVersion++
			}
			return nil
		}
		// 4xx 表示宿主明确拒绝（过期代次/凭证失效/版本冲突），不再重试。
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			msg := ack.Message
			if msg == "" {
				msg = string(body)
			}
			return fmt.Errorf("oauth writeback rejected (%d %s): %s", resp.StatusCode, ack.ErrorCode, msg)
		}
		lastErr = fmt.Errorf("oauth writeback server error (%d): %s", resp.StatusCode, ack.Message)
	}
	if lastErr == nil {
		lastErr = errors.New("oauth writeback failed")
	}
	return lastErr
}
