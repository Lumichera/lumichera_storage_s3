package storage

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// PluginOAuthUpdater 由支持运行时 OAuth 令牌推送更新/清除的插件驱动实现。
type PluginOAuthUpdater interface {
	ApplyOAuthUpdate(req OAuthUpdatePushRequest) error
}

// PluginDriverBuilder 是插件进程内按驱动类型构建底层 Storage 实例及策略参数的工厂。
type PluginDriverBuilder func(req InstanceInitRequest) (PluginBuiltInstance, error)

// PluginBuiltInstance 是插件内初始化完成后的单个实例封装。
type PluginBuiltInstance struct {
	Driver            Storage
	MultipartStrategy *UploadStrategy
	FragmentStrategy  *UploadStrategy
	// AllowThumbRender 允许按实例配置细粒度决定是否向宿主公布 ThumbRenderer（如 S3 render_thumb 开关）。
	AllowThumbRender *bool
}

type pluginServerInstance struct {
	handle            string
	driverName        string
	driverType        string
	driver            Storage
	caps              Caps
	optional          OptionalCapabilities
	multipartStrategy *UploadStrategy
	fragmentStrategy  *UploadStrategy
	// lease 仅在正式实例上非空；临时实例始终不获写回租约。
	lease     *OAuthCallbackConfig
	ephemeral bool
	expiresAt time.Time
}

// PluginServerConfig 配置托管存储插件的 HTTP 服务端。
type PluginServerConfig struct {
	PluginID      string
	Version       string
	AuthToken     string
	HealthPath    string
	StorageType   string
	Caps          Caps
	OAuthProvider bool
	Builders      map[string]PluginDriverBuilder
	OnShutdown    func()
}

// PluginServer 是历史 REST/HTTP 原型的服务端实现，仅供历史单元测试与兼容代码使用。
// 托管存储插件已切换为原生 gRPC over HTTP/2 + mTLS（见 plugin_grpc_server.go 与 GRPCPluginServer），
// RunManagedPlugin 与宿主托管会话均不再使用本类型；新插件禁止基于它实现 REST 监听器。
// 说明：本文件中的 pluginInstanceStore、buildInstance、detectOptionalCapabilities 等与传输无关的
// 辅助定义仍被 GRPCPluginServer 复用。
type PluginServer struct {
	cfg   PluginServerConfig
	store *pluginInstanceStore
}

// NewPluginServer 创建托管存储插件 HTTP 处理器。
func NewPluginServer(cfg PluginServerConfig) *PluginServer {
	if strings.TrimSpace(cfg.HealthPath) == "" {
		cfg.HealthPath = PluginProtocolPrefix + "/health"
	}
	s := &PluginServer{
		cfg:   cfg,
		store: newPluginInstanceStore(),
	}
	go s.store.reapLoop()
	return s
}

// Close 停止后台 TTL 回收并释放所有插件内实例。
func (s *PluginServer) Close() {
	s.store.Close()
}

// InstanceCount 返回当前插件进程内持有的实例数量（用于测试验证释放与 TTL 回收）。
func (s *PluginServer) InstanceCount() int {
	return s.store.InstanceCount()
}

func (s *PluginServer) checkAuth(r *http.Request) bool {
	if s.cfg.AuthToken == "" {
		return true
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(auth, "Bearer ") {
		return false
	}
	tok := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	return subtle.ConstantTimeCompare([]byte(tok), []byte(s.cfg.AuthToken)) == 1
}

// ServeHTTP 实现 http.Handler。
func (s *PluginServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(r) {
		writeWireError(w, http.StatusUnauthorized, WireError{Code: WireErrUnauthorized, Message: "unauthorized"})
		return
	}

	switch {
	case r.Method == http.MethodGet && r.URL.Path == s.cfg.HealthPath:
		s.handleHealth(w)
		return
	case r.Method == http.MethodPost && r.URL.Path == "/shutdown":
		w.WriteHeader(http.StatusOK)
		if s.cfg.OnShutdown != nil {
			go s.cfg.OnShutdown()
		}
		return
	case r.Method == http.MethodGet && r.URL.Path == PluginCapabilitiesPath:
		s.handleCapabilities(w)
		return
	case r.Method == http.MethodPost && r.URL.Path == PluginInstancesPath:
		s.handleInitInstance(w, r)
		return
	}

	if strings.HasPrefix(r.URL.Path, PluginInstancesPath+"/") {
		s.handleInstanceOp(w, r)
		return
	}
	writeWireError(w, http.StatusNotFound, WireError{Code: WireErrNotExist, Message: "not found"})
}

func (s *PluginServer) handleHealth(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":        "ready",
		"error":         "",
		"error_code":    "",
		"model_version": "",
	})
}

func (s *PluginServer) handleCapabilities(w http.ResponseWriter) {
	storageType := strings.ToLower(strings.TrimSpace(s.cfg.StorageType))
	if storageType == "" && len(s.cfg.Builders) == 1 {
		for k := range s.cfg.Builders {
			storageType = strings.ToLower(k)
		}
	}
	caps := s.cfg.Caps
	writeJSON(w, http.StatusOK, PluginCapabilitiesResponse{
		PluginID:               s.cfg.PluginID,
		Version:                s.cfg.Version,
		StorageProtocolVersion: PluginProtocolVersion,
		StorageType:            storageType,
		Caps:                   &caps,
		OAuthProvider:          s.cfg.OAuthProvider,
	})
}

func (s *PluginServer) handleInitInstance(w http.ResponseWriter, r *http.Request) {
	var req InstanceInitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: "invalid init payload"})
		return
	}
	req.Handle = strings.TrimSpace(req.Handle)
	req.DriverType = strings.ToLower(strings.TrimSpace(req.DriverType))
	if req.Handle == "" || req.DriverType == "" {
		writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: "instance_handle and driver_type are required"})
		return
	}

	// 同 instance_handle 重试去重：已存在时直接返回既有快照。
	if existing, ok := s.store.Peek(req.Handle); ok {
		writeJSON(w, http.StatusOK, instanceInitResponse(existing))
		return
	}

	inst, err := buildInstance(req, s.cfg.Builders)
	if err != nil {
		st, we := EncodeWireError(err)
		writeWireError(w, st, we)
		return
	}
	stored, _, insErr := s.store.InsertOrExisting(inst)
	if insErr != nil {
		writeWireError(w, http.StatusServiceUnavailable, WireError{Code: WireErrClosed, Message: "plugin server closing"})
		return
	}
	writeJSON(w, http.StatusOK, instanceInitResponse(stored))
}

func detectOptionalCapabilities(built PluginBuiltInstance) OptionalCapabilities {
	drv := built.Driver
	_, hasStream := drv.(StreamPutter)
	_, hasMP := drv.(MultipartUploader)
	_, hasFG := drv.(FragmentUploader)
	_, hasThumb := drv.(ThumbRenderer)
	if built.AllowThumbRender != nil {
		hasThumb = hasThumb && *built.AllowThumbRender
	}
	_, hasSizer := drv.(Sizer)
	return OptionalCapabilities{
		StreamPutter:      hasStream,
		MultipartUploader: hasMP,
		FragmentUploader:  hasFG,
		ThumbRenderer:     hasThumb,
		Sizer:             hasSizer,
	}
}

func (s *PluginServer) getInstance(handle string) (*pluginServerInstance, bool) {
	return s.store.Get(handle)
}

func (s *PluginServer) deleteInstance(handle string) {
	s.store.Delete(handle)
}

func (s *PluginServer) handleInstanceOp(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, PluginInstancesPath+"/")
	rawHandle, opPath, hasOp := strings.Cut(rest, "/")
	handle, err := url.PathUnescape(rawHandle)
	if err != nil || handle == "" {
		writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: "invalid instance handle"})
		return
	}

	if !hasOp && r.Method == http.MethodDelete {
		s.deleteInstance(handle)
		w.WriteHeader(http.StatusOK)
		return
	}

	inst, ok := s.getInstance(handle)
	if !ok {
		writeWireError(w, http.StatusGone, WireError{Code: WireErrInstanceNotFound, Message: fmt.Sprintf("instance %q not found", handle)})
		return
	}

	ctx := r.Context()
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPost && opPath == "health":
		if err := inst.driver.Health(ctx); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPut && opPath == "object":
		key := q.Get("key")
		size := r.ContentLength
		if q.Get("stream") == "1" {
			sp, ok := inst.driver.(StreamPutter)
			if !ok {
				writeErr(w, ErrUnsupported)
				return
			}
			if err := sp.PutStream(ctx, key, r.Body, size); err != nil {
				writeErr(w, err)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		if err := inst.driver.Put(ctx, key, r.Body, size); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodGet && opPath == "object":
		key := q.Get("key")
		offset, _ := strconv.ParseInt(q.Get("offset"), 10, 64)
		length, _ := strconv.ParseInt(q.Get("length"), 10, 64)
		rc, err := inst.driver.Get(ctx, key, offset, length)
		if err != nil {
			writeErr(w, err)
			return
		}
		defer rc.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, rc)

	case r.Method == http.MethodGet && opPath == "stat":
		info, err := inst.driver.Stat(ctx, q.Get("key"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, info)

	case r.Method == http.MethodGet && opPath == "size":
		sz, ok := inst.driver.(Sizer)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		n, err := sz.Size(ctx, q.Get("key"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginSizeResponse{Size: n})

	case r.Method == http.MethodGet && opPath == "exists":
		exists, err := inst.driver.Exists(ctx, q.Get("key"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginExistsResponse{Exists: exists})

	case r.Method == http.MethodDelete && opPath == "object":
		if err := inst.driver.Delete(ctx, q.Get("key")); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPost && opPath == "multipart":
		mp, ok := inst.driver.(MultipartUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		var req PluginCreateMultipartRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: err.Error()})
			return
		}
		id, err := mp.CreateMultipart(ctx, req.Key)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginCreateMultipartResponse{UploadID: id})

	case r.Method == http.MethodPut && opPath == "multipart/part":
		mp, ok := inst.driver.(MultipartUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		partNum, _ := strconv.ParseInt(q.Get("part_number"), 10, 64)
		etag, err := mp.UploadMultipartPart(ctx, q.Get("key"), q.Get("upload_id"), partNum, r.Body, r.ContentLength)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginUploadPartResponse{ETag: etag})

	case r.Method == http.MethodGet && opPath == "multipart/parts":
		mp, ok := inst.driver.(MultipartUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		parts, err := mp.ListMultipartParts(ctx, q.Get("key"), q.Get("upload_id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginListPartsResponse{Parts: parts})

	case r.Method == http.MethodPost && opPath == "multipart/complete":
		mp, ok := inst.driver.(MultipartUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		var req PluginCompleteMultipartRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: err.Error()})
			return
		}
		if err := mp.CompleteMultipart(ctx, req.Key, req.UploadID, req.Parts); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPost && opPath == "multipart/abort":
		mp, ok := inst.driver.(MultipartUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		var req PluginAbortMultipartRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: err.Error()})
			return
		}
		if err := mp.AbortMultipart(ctx, req.Key, req.UploadID); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPost && opPath == "fragment":
		fg, ok := inst.driver.(FragmentUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		var req PluginCreateFragmentRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: err.Error()})
			return
		}
		u, exp, err := fg.CreateFragmentSession(ctx, req.Key)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginCreateFragmentResponse{UploadURL: u, ExpireUnix: exp})

	case r.Method == http.MethodPost && opPath == "fragment/offset":
		fg, ok := inst.driver.(FragmentUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		var req PluginFragmentURLRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: err.Error()})
			return
		}
		next, exp, err := fg.QueryFragmentOffset(ctx, req.UploadURL)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginQueryFragmentOffsetResponse{Next: next, ExpireUnix: exp})

	case r.Method == http.MethodPut && opPath == "fragment/range":
		fg, ok := inst.driver.(FragmentUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		start, _ := strconv.ParseInt(q.Get("start"), 10, 64)
		end, _ := strconv.ParseInt(q.Get("end"), 10, 64)
		total, _ := strconv.ParseInt(q.Get("total"), 10, 64)
		data, err := io.ReadAll(r.Body)
		if err != nil {
			writeErr(w, err)
			return
		}
		done, exp, err := fg.PutFragmentRange(ctx, q.Get("upload_url"), data, start, end, total)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, PluginPutFragmentRangeResponse{Done: done, ExpireUnix: exp})

	case r.Method == http.MethodPost && opPath == "fragment/abort":
		fg, ok := inst.driver.(FragmentUploader)
		if !ok {
			writeErr(w, ErrUnsupported)
			return
		}
		var req PluginFragmentURLRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: err.Error()})
			return
		}
		if err := fg.AbortFragmentSession(ctx, req.UploadURL); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodGet && opPath == "thumb":
		if !inst.optional.ThumbRenderer {
			writeErr(w, ErrThumbUnsupported)
			return
		}
		tr, ok := inst.driver.(ThumbRenderer)
		if !ok {
			writeErr(w, ErrThumbUnsupported)
			return
		}
		width, _ := strconv.Atoi(q.Get("width"))
		rc, err := tr.RenderThumb(ctx, q.Get("key"), width, q.Get("format"))
		if err != nil {
			writeErr(w, err)
			return
		}
		defer rc.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, rc)

	case r.Method == http.MethodPost && opPath == "oauth/update":
		var req OAuthUpdatePushRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeWireError(w, http.StatusBadRequest, WireError{Code: WireErrInvalidArgument, Message: err.Error()})
			return
		}
		updater, ok := inst.driver.(PluginOAuthUpdater)
		if !ok {
			w.WriteHeader(http.StatusOK)
			return
		}
		if err := updater.ApplyOAuthUpdate(req); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)

	default:
		writeWireError(w, http.StatusNotFound, WireError{Code: WireErrNotExist, Message: "unknown operation"})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeWireError(w http.ResponseWriter, status int, we WireError) {
	writeJSON(w, status, we)
}

func writeErr(w http.ResponseWriter, err error) {
	st, we := EncodeWireError(err)
	writeWireError(w, st, we)
}
