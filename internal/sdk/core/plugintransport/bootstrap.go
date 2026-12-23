// Package plugintransport 承载宿主与托管插件之间的进程会话、证书轮换、匿名管道启动帧
// 以及控制/数据连接管理。它不依赖 core/app 与 core/storage，供两者注入复用。
package plugintransport

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"

	"google.golang.org/protobuf/proto"
)

const (
	// BootstrapVersion 是当前启动帧版本。
	BootstrapVersion uint32 = 1
	// FrameHeaderLen 是 4 字节大端长度前缀。
	FrameHeaderLen = 4
	// MaxFrameBody 是单帧正文上限（256 KiB），分配前校验，禁止按不可信长度预分配。
	MaxFrameBody = 256 * 1024
)

var (
	// ErrFrameTooLarge 表示待发送或待接收的帧正文超过上限。
	ErrFrameTooLarge = errors.New("plugintransport: bootstrap frame exceeds size limit")
	// ErrFrameTruncated 表示管道在帧完成前关闭。
	ErrFrameTruncated = errors.New("plugintransport: bootstrap frame truncated")
	// ErrWriterClosed 表示启动帧写入器已关闭。
	ErrWriterClosed = errors.New("plugintransport: bootstrap writer closed")
	// ErrInvalidEnvelope 表示启动帧缺少必要字段。
	ErrInvalidEnvelope = errors.New("plugintransport: invalid bootstrap envelope")
)

// WriteBootstrapFrame 写入一帧完整启动帧（长度前缀 + 正文）。
// 写入要么全部成功，要么返回错误；调用方不得在残帧后继续写入。
func WriteBootstrapFrame(w io.Writer, env *commonv1.BootstrapEnvelope) error {
	if w == nil {
		return errors.New("plugintransport: nil bootstrap writer")
	}
	if env == nil {
		return ErrInvalidEnvelope
	}
	body, err := proto.Marshal(env)
	if err != nil {
		return fmt.Errorf("plugintransport: marshal bootstrap envelope: %w", err)
	}
	if len(body) > MaxFrameBody {
		return fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, len(body), MaxFrameBody)
	}
	frame := make([]byte, FrameHeaderLen+len(body))
	binary.BigEndian.PutUint32(frame[:FrameHeaderLen], uint32(len(body)))
	copy(frame[FrameHeaderLen:], body)
	if _, err := w.Write(frame); err != nil {
		return fmt.Errorf("plugintransport: write bootstrap frame: %w", err)
	}
	return nil
}

// WriteBootstrapFrameCtx 在上下文取消或超时时放弃写入。
// 超时后必须由调用方关闭管道并回收子进程，禁止继续写入残帧。
func WriteBootstrapFrameCtx(ctx context.Context, w io.Writer, env *commonv1.BootstrapEnvelope) error {
	if ctx == nil {
		return WriteBootstrapFrame(w, env)
	}
	done := make(chan error, 1)
	go func() { done <- WriteBootstrapFrame(w, env) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		if c, ok := w.(io.Closer); ok {
			_ = c.Close()
		}
		// 等待写协程退出，避免在关闭管道后仍有并发写。
		<-done
		return fmt.Errorf("plugintransport: bootstrap write aborted: %w", ctx.Err())
	}
}

// ReadBootstrapFrame 读取一帧启动帧。长度前缀在上限之外时不分配正文。
func ReadBootstrapFrame(r io.Reader) (*commonv1.BootstrapEnvelope, error) {
	if r == nil {
		return nil, errors.New("plugintransport: nil bootstrap reader")
	}
	var hdr [FrameHeaderLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, ErrFrameTruncated
		}
		return nil, fmt.Errorf("plugintransport: read bootstrap header: %w", err)
	}
	size := binary.BigEndian.Uint32(hdr[:])
	if size > MaxFrameBody {
		return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, size, MaxFrameBody)
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, ErrFrameTruncated
		}
		return nil, fmt.Errorf("plugintransport: read bootstrap body: %w", err)
	}
	env := &commonv1.BootstrapEnvelope{}
	if err := proto.Unmarshal(body, env); err != nil {
		return nil, fmt.Errorf("plugintransport: unmarshal bootstrap envelope: %w", err)
	}
	return env, nil
}

// BootstrapWriter 串行写入单个匿名管道，负责递增序号与关闭语义。
type BootstrapWriter struct {
	mu     sync.Mutex
	w      io.Writer
	seq    uint64
	closed bool
}

// NewBootstrapWriter 创建单管道启动帧写入器。
func NewBootstrapWriter(w io.Writer) *BootstrapWriter {
	return &BootstrapWriter{w: w}
}

// NextSequence 返回下一个序号（仅测试与诊断使用，Send 内部自行递增）。
func (b *BootstrapWriter) NextSequence() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seq + 1
}

// Send 写入一帧。序号由写入器赋值，调用方传入的序号会被覆盖。
func (b *BootstrapWriter) Send(env *commonv1.BootstrapEnvelope) error {
	return b.send(context.Background(), env)
}

// SendCtx 在上下文取消或超时时中止写入。
func (b *BootstrapWriter) SendCtx(ctx context.Context, env *commonv1.BootstrapEnvelope) error {
	return b.send(ctx, env)
}

func (b *BootstrapWriter) send(ctx context.Context, env *commonv1.BootstrapEnvelope) error {
	if env == nil {
		return ErrInvalidEnvelope
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrWriterClosed
	}
	if err := validateEnvelope(env); err != nil {
		return err
	}
	b.seq++
	frame := proto.Clone(env).(*commonv1.BootstrapEnvelope)
	frame.Sequence = b.seq
	if frame.Version == 0 {
		frame.Version = BootstrapVersion
	}
	if err := WriteBootstrapFrameCtx(ctx, b.w, frame); err != nil {
		// 残帧后禁止继续写入，标记关闭。
		b.closed = true
		return err
	}
	return nil
}

// Close 关闭底层写入器（若可关闭）并拒绝后续写入。
func (b *BootstrapWriter) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	if c, ok := b.w.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func validateEnvelope(env *commonv1.BootstrapEnvelope) error {
	if env.GetAction() == commonv1.BootstrapAction_BOOTSTRAP_ACTION_UNSPECIFIED {
		return fmt.Errorf("%w: action is required", ErrInvalidEnvelope)
	}
	if env.GetSessionId() == "" {
		return fmt.Errorf("%w: session_id is required", ErrInvalidEnvelope)
	}
	if env.GetPluginId() == "" {
		return fmt.Errorf("%w: plugin_id is required", ErrInvalidEnvelope)
	}
	switch env.GetAction() {
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_INIT:
		if env.GetInit() == nil || env.GetInit().GetServerCredential() == nil {
			return fmt.Errorf("%w: init.server_credential is required", ErrInvalidEnvelope)
		}
		if env.GetInit().GetSessionToken() == "" {
			return fmt.Errorf("%w: init.session_token is required", ErrInvalidEnvelope)
		}
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_PREPARE,
		commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_ACTIVATE,
		commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_RETIRE,
		commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_ABORT:
		if env.GetRotation() == nil || env.GetRotation().GetRotationId() == "" {
			return fmt.Errorf("%w: rotation.rotation_id is required", ErrInvalidEnvelope)
		}
	case commonv1.BootstrapAction_BOOTSTRAP_ACTION_UPDATE_CALLBACK_TRUST:
		if env.GetCallbackTrust() == nil || env.GetCallbackTrust().GetRotationId() == "" {
			return fmt.Errorf("%w: callback_trust.rotation_id is required", ErrInvalidEnvelope)
		}
	}
	return nil
}

// RotationMaterialDigest 计算轮换材料摘要（不含帧序号和摘要字段自身）。
func RotationMaterialDigest(dir *commonv1.RotationDirective) (string, error) {
	if dir == nil {
		return "", ErrInvalidEnvelope
	}
	clone := proto.Clone(dir).(*commonv1.RotationDirective)
	clone.MaterialDigest = ""
	return digestMessage(clone)
}

// CallbackTrustDigest 计算共享回调信任集摘要（不含帧序号和摘要字段自身）。
func CallbackTrustDigest(upd *commonv1.CallbackTrustUpdate) (string, error) {
	if upd == nil {
		return "", ErrInvalidEnvelope
	}
	clone := proto.Clone(upd).(*commonv1.CallbackTrustUpdate)
	clone.MaterialDigest = ""
	return digestMessage(clone)
}

func digestMessage(msg proto.Message) (string, error) {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return "", fmt.Errorf("plugintransport: marshal material digest: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
