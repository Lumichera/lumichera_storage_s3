package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	storagev1 "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// UploadChunkSize 是上传流单条消息的初始字节数（256 KiB），远低于 4 MiB 单消息上限。
const UploadChunkSize = 256 << 10

// GRPCPluginClientConfig 配置单个实例句柄的 gRPC 客户端。
type GRPCPluginClientConfig struct {
	Conn         *grpc.ClientConn
	SessionToken string
	Handle       string
	DriverName   string
	Caps         Caps
	Optional     OptionalCapabilities
	Multipart    *UploadStrategy
	Fragment     *UploadStrategy
}

// GRPCPluginClient 是托管插件实例的生成客户端，实现存储业务接口与可选能力接口。
// 它只做协议映射，重试与准入由上层 PluginProxyCore 决定。
type GRPCPluginClient struct {
	mu       sync.RWMutex
	cleanupMu sync.Mutex
	cleanups  []func()
	conn     *grpc.ClientConn
	token    string
	handle   string
	name     string
	caps     Caps
	optional OptionalCapabilities
	mp       *UploadStrategy
	frag     *UploadStrategy

	inst storagev1.StorageInstanceClient
	obj  storagev1.StorageObjectClient
	mul  storagev1.StorageMultipartClient
	frg  storagev1.StorageFragmentClient
	oau  storagev1.StorageOAuthClient
}

// NewGRPCPluginClient 构造实例客户端。
func NewGRPCPluginClient(cfg GRPCPluginClientConfig) *GRPCPluginClient {
	c := &GRPCPluginClient{
		token:    cfg.SessionToken,
		handle:   cfg.Handle,
		name:     cfg.DriverName,
		caps:     cfg.Caps,
		optional: cfg.Optional,
		mp:       cfg.Multipart,
		frag:     cfg.Fragment,
	}
	c.attachConnLocked(cfg.Conn)
	return c
}

func (c *GRPCPluginClient) attachConnLocked(conn *grpc.ClientConn) {
	c.conn = conn
	c.inst = storagev1.NewStorageInstanceClient(conn)
	c.obj = storagev1.NewStorageObjectClient(conn)
	c.mul = storagev1.NewStorageMultipartClient(conn)
	c.frg = storagev1.NewStorageFragmentClient(conn)
	c.oau = storagev1.NewStorageOAuthClient(conn)
}

// SwapConn 在会话证书轮换后把后续 RPC 平滑切换到新数据连接；在途 RPC 继续使用旧连接。
func (c *GRPCPluginClient) SwapConn(conn *grpc.ClientConn) {
	if c == nil || conn == nil {
		return
	}
	c.mu.Lock()
	c.attachConnLocked(conn)
	c.mu.Unlock()
}

// RegisterCleanup 注册客户端生命周期清理回调（如注销会话连接观察者），在客户端关闭或被替换时执行。
func (c *GRPCPluginClient) RegisterCleanup(fn func()) {
	if c == nil || fn == nil {
		return
	}
	c.cleanupMu.Lock()
	c.cleanups = append(c.cleanups, fn)
	c.cleanupMu.Unlock()
}

// RunCleanup 幂等执行并清空已登记的生命周期清理回调。
func (c *GRPCPluginClient) RunCleanup() {
	if c == nil {
		return
	}
	c.cleanupMu.Lock()
	fns := c.cleanups
	c.cleanups = nil
	c.cleanupMu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

func (c *GRPCPluginClient) instClient() storagev1.StorageInstanceClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.inst
}

func (c *GRPCPluginClient) objClient() storagev1.StorageObjectClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.obj
}

func (c *GRPCPluginClient) mulClient() storagev1.StorageMultipartClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.mul
}

func (c *GRPCPluginClient) frgClient() storagev1.StorageFragmentClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.frg
}

func (c *GRPCPluginClient) oauClient() storagev1.StorageOAuthClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.oau
}

// Name 返回驱动名。
func (c *GRPCPluginClient) Name() string { return c.name }

// Caps 返回静态能力集合。
func (c *GRPCPluginClient) Caps() Caps { return c.caps }

// OptionalCaps 返回实例握手确认的可选能力集合。
func (c *GRPCPluginClient) OptionalCaps() OptionalCapabilities { return c.optional }

// Handle 返回实例句柄。
func (c *GRPCPluginClient) Handle() string { return c.handle }

// Health 调用远端实例健康检查。
func (c *GRPCPluginClient) Health(ctx context.Context) error {
	_, err := c.instClient().CheckInstance(c.ctx(ctx), &storagev1.CheckInstanceRequest{InstanceHandle: c.handle})
	return DecodePluginError(err)
}

// CloseInstance 幂等释放远端实例。
func (c *GRPCPluginClient) CloseInstance(ctx context.Context) error {
	_, err := c.instClient().CloseInstance(c.ctx(ctx), &storagev1.CloseInstanceRequest{InstanceHandle: c.handle})
	return DecodePluginError(err)
}

func (c *GRPCPluginClient) ctx(ctx context.Context) context.Context {
	if c.token == "" {
		return ctx
	}
	// DialPlugin 已在拦截器中附加会话令牌；避免同一 RPC 携带两份重复 metadata。
	if md, ok := metadata.FromOutgoingContext(ctx); ok && len(md.Get(plugintransport.MetadataSessionToken)) > 0 {
		return ctx
	}
	return withSessionToken(ctx, c.token)
}

// Put 写入整个对象。未知长度的暂存由上层 PluginProxyCore 负责，这里只做协议映射。
func (c *GRPCPluginClient) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if r == nil {
		return errors.New("storage: put reader is nil")
	}
	streamCtx, cancel := context.WithCancel(c.ctx(ctx))
	defer cancel()
	stream, err := c.objClient().PutObject(streamCtx)
	if err != nil {
		return DecodePluginError(err)
	}
	hdr := &storagev1.PutObjectHeader{
		InstanceHandle: c.handle,
		Key:            key,
		Mode:           storagev1.PutMode_PUT_MODE_PUT,
	}
	if size >= 0 {
		hdr.Size = &size
	}
	if err := stream.Send(&storagev1.PutObjectRequest{
		Frame: &storagev1.PutObjectRequest_Header{Header: hdr},
	}); err != nil {
		return decodeSendError(err, func() error { _, recvErr := stream.CloseAndRecv(); return recvErr })
	}
	if err := sendChunks(stream.Send, r); err != nil {
		return err
	}
	_, err = stream.CloseAndRecv()
	return DecodePluginError(err)
}

// PutStream 按驱动分片规则顺序写入已知长度的流。
func (c *GRPCPluginClient) PutStream(ctx context.Context, key string, r io.Reader, size int64) error {
	if r == nil {
		return errors.New("storage: put stream reader is nil")
	}
	if size < 0 {
		return fmt.Errorf("%w: stream put requires size", ErrInvalidRequest)
	}
	streamCtx, cancel := context.WithCancel(c.ctx(ctx))
	defer cancel()
	stream, err := c.objClient().PutObject(streamCtx)
	if err != nil {
		return DecodePluginError(err)
	}
	sz := size
	if err := stream.Send(&storagev1.PutObjectRequest{
		Frame: &storagev1.PutObjectRequest_Header{Header: &storagev1.PutObjectHeader{
			InstanceHandle: c.handle,
			Key:            key,
			Mode:           storagev1.PutMode_PUT_MODE_PUT_STREAM,
			Size:           &sz,
		}},
	}); err != nil {
		return decodeSendError(err, func() error { _, recvErr := stream.CloseAndRecv(); return recvErr })
	}
	if err := sendChunks(stream.Send, r); err != nil {
		return err
	}
	_, err = stream.CloseAndRecv()
	return DecodePluginError(err)
}

// sendChunks 逐块发送；Send 返回 io.EOF 时必须由调用方 CloseAndRecv 取最终状态。
func sendChunks(send func(*storagev1.PutObjectRequest) error, r io.Reader) error {
	buf := make([]byte, UploadChunkSize)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			chunk := append([]byte(nil), buf[:n]...)
			if sendErr := send(&storagev1.PutObjectRequest{
				Frame: &storagev1.PutObjectRequest_Chunk{Chunk: chunk},
			}); sendErr != nil {
				if isEOFStatus(sendErr) {
					return nil
				}
				return DecodePluginError(sendErr)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// Get 读取对象。首帧 header 之后才开始向调用方交付正文。
func (c *GRPCPluginClient) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	streamCtx, cancel := context.WithCancel(c.ctx(ctx))
	stream, err := c.objClient().GetObject(streamCtx, &storagev1.GetObjectRequest{
		InstanceHandle: c.handle,
		Key:            key,
		Offset:         offset,
		Length:         length,
	})
	if err != nil {
		cancel()
		return nil, DecodePluginError(err)
	}
	first, err := stream.Recv()
	if err != nil {
		cancel()
		return nil, DecodePluginError(err)
	}
	if first.GetHeader() == nil {
		cancel()
		return nil, decodingError("storage: first download frame must be header")
	}
	return &grpcDownloadReader{stream: stream, pending: first.GetChunk(), cancel: cancel}, nil
}

type grpcDownloadReader struct {
	stream  storagev1.StorageObject_GetObjectClient
	pending []byte
	eof     bool
	cancel  context.CancelFunc
}

func (r *grpcDownloadReader) Read(p []byte) (int, error) {
	if len(r.pending) > 0 {
		n := copy(p, r.pending)
		r.pending = r.pending[n:]
		return n, nil
	}
	if r.eof {
		return 0, io.EOF
	}
	msg, err := r.stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			r.eof = true
			return 0, io.EOF
		}
		return 0, DecodePluginError(err)
	}
	if msg.GetHeader() != nil {
		return 0, decodingError("storage: duplicate download header frame")
	}
	r.pending = msg.GetChunk()
	if len(r.pending) == 0 {
		return r.Read(p)
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

// Close 取消 RPC，确保服务端立即释放远端读取器。
func (r *grpcDownloadReader) Close() error {
	r.eof = true
	r.pending = nil
	if r.cancel != nil {
		r.cancel()
		r.cancel = nil
	}
	return nil
}

// Stat 查询对象元信息。
func (c *GRPCPluginClient) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	resp, err := c.objClient().Stat(c.ctx(ctx), &storagev1.StatObjectRequest{InstanceHandle: c.handle, Key: key})
	if err != nil {
		return ObjectInfo{}, DecodePluginError(err)
	}
	info := resp.GetInfo()
	return ObjectInfo{Key: info.GetKey(), Size: info.GetSize(), ModTime: info.GetModTimeUnix(), ETag: info.GetEtag()}, nil
}

// Exists 判断对象是否存在。
func (c *GRPCPluginClient) Exists(ctx context.Context, key string) (bool, error) {
	resp, err := c.objClient().Exists(c.ctx(ctx), &storagev1.ExistsObjectRequest{InstanceHandle: c.handle, Key: key})
	if err != nil {
		return false, DecodePluginError(err)
	}
	return resp.GetExists(), nil
}

// Delete 删除对象。
func (c *GRPCPluginClient) Delete(ctx context.Context, key string) error {
	_, err := c.objClient().DeleteObject(c.ctx(ctx), &storagev1.DeleteObjectRequest{InstanceHandle: c.handle, Key: key})
	return DecodePluginError(err)
}

// Size 返回对象字节数（需 Sizer 能力）。
func (c *GRPCPluginClient) Size(ctx context.Context, key string) (int64, error) {
	if !c.optional.Sizer {
		return 0, ErrUnsupported
	}
	resp, err := c.objClient().Size(c.ctx(ctx), &storagev1.SizeObjectRequest{InstanceHandle: c.handle, Key: key})
	if err != nil {
		return 0, DecodePluginError(err)
	}
	return resp.GetSize(), nil
}

// Materialize 下载到本地临时文件。
func (c *GRPCPluginClient) Materialize(ctx context.Context, key string, tmpDir string) (string, func(), error) {
	if strings.TrimSpace(tmpDir) == "" {
		tmpDir = TempDir()
	}
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return "", nil, fmt.Errorf("storage: create materialize dir: %w", err)
	}
	rc, err := c.Get(ctx, key, -1, 0)
	if err != nil {
		return "", nil, err
	}
	defer rc.Close()
	f, err := os.CreateTemp(tmpDir, "plugin-mat-*")
	if err != nil {
		return "", nil, fmt.Errorf("storage: create materialize temp file: %w", err)
	}
	path := f.Name()
	if _, err := io.Copy(f, rc); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", nil, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", nil, err
	}
	return path, func() { _ = os.Remove(path) }, nil
}

// RenderThumb 由插件渲染缩略图。
func (c *GRPCPluginClient) RenderThumb(ctx context.Context, key string, width int, format string) (io.ReadCloser, error) {
	if !c.optional.ThumbRenderer {
		return nil, ErrThumbUnsupported
	}
	streamCtx, cancel := context.WithCancel(c.ctx(ctx))
	stream, err := c.objClient().RenderThumbnail(streamCtx, &storagev1.RenderThumbnailRequest{
		InstanceHandle: c.handle,
		Key:            key,
		Width:          int32(width),
		Format:         format,
	})
	if err != nil {
		cancel()
		return nil, DecodePluginError(err)
	}
	first, err := stream.Recv()
	if err != nil {
		cancel()
		return nil, DecodePluginError(err)
	}
	if first.GetHeader() == nil {
		cancel()
		return nil, decodingError("storage: first thumbnail frame must be header")
	}
	return &grpcThumbReader{stream: stream, pending: first.GetChunk(), cancel: cancel}, nil
}

type grpcThumbReader struct {
	stream  storagev1.StorageObject_RenderThumbnailClient
	pending []byte
	eof     bool
	cancel  context.CancelFunc
}

func (r *grpcThumbReader) Read(p []byte) (int, error) {
	if len(r.pending) > 0 {
		n := copy(p, r.pending)
		r.pending = r.pending[n:]
		return n, nil
	}
	if r.eof {
		return 0, io.EOF
	}
	msg, err := r.stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			r.eof = true
			return 0, io.EOF
		}
		return 0, DecodePluginError(err)
	}
	if msg.GetHeader() != nil {
		return 0, decodingError("storage: duplicate thumbnail header frame")
	}
	r.pending = msg.GetChunk()
	if len(r.pending) == 0 {
		return r.Read(p)
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

func (r *grpcThumbReader) Close() error {
	r.eof = true
	r.pending = nil
	if r.cancel != nil {
		r.cancel()
		r.cancel = nil
	}
	return nil
}

// MultipartPartSize 由宿主持有策略纯内存计算。
func (c *GRPCPluginClient) MultipartPartSize(size int64) int64 {
	if c.mp == nil {
		return 0
	}
	return c.mp.ComputePartSize(size)
}

// CreateMultipart 创建分片上传会话。
func (c *GRPCPluginClient) CreateMultipart(ctx context.Context, key string) (string, error) {
	if !c.optional.MultipartUploader {
		return "", ErrUnsupported
	}
	resp, err := c.mulClient().CreateMultipart(c.ctx(ctx), &storagev1.CreateMultipartRequest{InstanceHandle: c.handle, Key: key})
	if err != nil {
		return "", DecodePluginError(err)
	}
	return resp.GetUploadId(), nil
}

// UploadMultipartPart 上传单个分片。
func (c *GRPCPluginClient) UploadMultipartPart(ctx context.Context, key, uploadID string, partNumber int64, body io.Reader, size int64) (string, error) {
	if !c.optional.MultipartUploader {
		return "", ErrUnsupported
	}
	streamCtx, cancel := context.WithCancel(c.ctx(ctx))
	defer cancel()
	stream, err := c.mulClient().UploadPart(streamCtx)
	if err != nil {
		return "", DecodePluginError(err)
	}
	hdr := &storagev1.UploadPartHeader{
		InstanceHandle: c.handle,
		Key:            key,
		UploadId:       uploadID,
		PartNumber:     partNumber,
	}
	if size >= 0 {
		hdr.Size = &size
	}
	if err := stream.Send(&storagev1.UploadPartRequest{
		Frame: &storagev1.UploadPartRequest_Header{Header: hdr},
	}); err != nil {
		return "", decodeSendError(err, func() error { _, recvErr := stream.CloseAndRecv(); return recvErr })
	}
	buf := make([]byte, UploadChunkSize)
	for {
		n, readErr := body.Read(buf)
		if n > 0 {
			chunk := append([]byte(nil), buf[:n]...)
			if sendErr := stream.Send(&storagev1.UploadPartRequest{
				Frame: &storagev1.UploadPartRequest_Chunk{Chunk: chunk},
			}); sendErr != nil {
				if isEOFStatus(sendErr) {
					break
				}
				return "", DecodePluginError(sendErr)
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return "", readErr
		}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return "", DecodePluginError(err)
	}
	return resp.GetEtag(), nil
}

// ListMultipartParts 列出已上传分片。
func (c *GRPCPluginClient) ListMultipartParts(ctx context.Context, key, uploadID string) ([]UploadPart, error) {
	if !c.optional.MultipartUploader {
		return nil, ErrUnsupported
	}
	resp, err := c.mulClient().ListParts(c.ctx(ctx), &storagev1.ListPartsRequest{
		InstanceHandle: c.handle,
		Key:            key,
		UploadId:       uploadID,
	})
	if err != nil {
		return nil, DecodePluginError(err)
	}
	return uploadPartsFromWire(resp.GetParts()), nil
}

// CompleteMultipart 完成分片上传。
func (c *GRPCPluginClient) CompleteMultipart(ctx context.Context, key, uploadID string, parts []UploadPart) error {
	if !c.optional.MultipartUploader {
		return ErrUnsupported
	}
	_, err := c.mulClient().CompleteMultipart(c.ctx(ctx), &storagev1.CompleteMultipartRequest{
		InstanceHandle: c.handle,
		Key:            key,
		UploadId:       uploadID,
		Parts:          uploadPartsToWire(parts),
	})
	return DecodePluginError(err)
}

// AbortMultipart 中止分片上传。
func (c *GRPCPluginClient) AbortMultipart(ctx context.Context, key, uploadID string) error {
	if !c.optional.MultipartUploader {
		return ErrUnsupported
	}
	_, err := c.mulClient().AbortMultipart(c.ctx(ctx), &storagev1.AbortMultipartRequest{
		InstanceHandle: c.handle,
		Key:            key,
		UploadId:       uploadID,
	})
	return DecodePluginError(err)
}

// FragmentPartSize 由宿主持有策略纯内存计算。
func (c *GRPCPluginClient) FragmentPartSize(size int64) int64 {
	if c.frag == nil {
		return 0
	}
	return c.frag.ComputePartSize(size)
}

// CreateFragmentSession 创建可恢复上传会话。
func (c *GRPCPluginClient) CreateFragmentSession(ctx context.Context, key string) (string, int64, error) {
	if !c.optional.FragmentUploader {
		return "", 0, ErrUnsupported
	}
	resp, err := c.frgClient().CreateFragment(c.ctx(ctx), &storagev1.CreateFragmentRequest{InstanceHandle: c.handle, Key: key})
	if err != nil {
		return "", 0, DecodePluginError(err)
	}
	return resp.GetUploadUrl(), resp.GetExpireUnix(), nil
}

// QueryFragmentOffset 查询可续传的下一个字节。
func (c *GRPCPluginClient) QueryFragmentOffset(ctx context.Context, uploadURL string) (int64, int64, error) {
	if !c.optional.FragmentUploader {
		return 0, 0, ErrUnsupported
	}
	resp, err := c.frgClient().QueryOffset(c.ctx(ctx), &storagev1.QueryFragmentOffsetRequest{
		InstanceHandle: c.handle,
		UploadUrl:      uploadURL,
	})
	if err != nil {
		return 0, 0, DecodePluginError(err)
	}
	return resp.GetNext(), resp.GetExpireUnix(), nil
}

// PutFragmentRange 上传一个字节区间（可拆为多条消息）。
func (c *GRPCPluginClient) PutFragmentRange(ctx context.Context, uploadURL string, data []byte, start, end, total int64) (bool, int64, error) {
	if !c.optional.FragmentUploader {
		return false, 0, ErrUnsupported
	}
	if start < 0 || end < start || total <= 0 || end >= total {
		return false, 0, fmt.Errorf("%w: invalid range [%d,%d] total=%d", ErrInvalidRequest, start, end, total)
	}
	streamCtx, cancel := context.WithCancel(c.ctx(ctx))
	defer cancel()
	stream, err := c.frgClient().UploadRange(streamCtx)
	if err != nil {
		return false, 0, DecodePluginError(err)
	}
	if err := stream.Send(&storagev1.UploadRangeRequest{
		Frame: &storagev1.UploadRangeRequest_Header{Header: &storagev1.UploadRangeHeader{
			InstanceHandle: c.handle,
			UploadUrl:      uploadURL,
			Start:          start,
			End:            end,
			Total:          total,
		}},
	}); err != nil {
		return false, 0, decodeSendError(err, func() error { _, recvErr := stream.CloseAndRecv(); return recvErr })
	}
	for off := 0; off < len(data); off += UploadChunkSize {
		limit := off + UploadChunkSize
		if limit > len(data) {
			limit = len(data)
		}
		chunk := append([]byte(nil), data[off:limit]...)
		if sendErr := stream.Send(&storagev1.UploadRangeRequest{
			Frame: &storagev1.UploadRangeRequest_Chunk{Chunk: chunk},
		}); sendErr != nil {
			if isEOFStatus(sendErr) {
				break
			}
			return false, 0, DecodePluginError(sendErr)
		}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return false, 0, DecodePluginError(err)
	}
	return resp.GetDone(), resp.GetExpireUnix(), nil
}

// AbortFragmentSession 中止可恢复上传。
func (c *GRPCPluginClient) AbortFragmentSession(ctx context.Context, uploadURL string) error {
	if !c.optional.FragmentUploader {
		return ErrUnsupported
	}
	_, err := c.frgClient().AbortFragment(c.ctx(ctx), &storagev1.AbortFragmentRequest{
		InstanceHandle: c.handle,
		UploadUrl:      uploadURL,
	})
	return DecodePluginError(err)
}

// PushOAuthUpdate 把宿主重新授权或清除事件推送给插件实例。
func (c *GRPCPluginClient) PushOAuthUpdate(ctx context.Context, req OAuthUpdatePushRequest) error {
	push := &storagev1.PushTokenUpdateRequest{
		InstanceHandle: c.handle,
		AuthGeneration: req.AuthGeneration,
		TokenVersion:   req.TokenVersion,
	}
	if req.Action == "clear" {
		push.Action = storagev1.OAuthUpdateAction_OAUTH_UPDATE_ACTION_CLEAR
	} else {
		push.Action = storagev1.OAuthUpdateAction_OAUTH_UPDATE_ACTION_REFRESH
	}
	if req.Token != nil {
		push.Token = tokenToWire(*req.Token)
	}
	_, err := c.oauClient().PushTokenUpdate(c.ctx(ctx), push)
	return DecodePluginError(err)
}
