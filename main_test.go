package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	pt "lumichera_storage_s3/internal/sdk/core/plugintransport"
	"lumichera_storage_s3/internal/sdk/core/storage"
	"lumichera_storage_s3/internal/sdk/core/storageschema"
	common "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
	api "lumichera_storage_s3/internal/sdk/proto/plugin/storage/v1"
	"lumichera_storage_s3/internal/sdk/utils/proc"
)

var binaryDir = flag.String("binary-dir", "", "directory containing the release executable")

type testManifest struct {
	ID, Version string
	StorageType string `json:"storage_type"`
	Runtime     struct {
		Command   string
		Args      []string
		CheckArgs []string `json:"check_args"`
	}
}

func platformCommandName(raw string) string {
	if runtime.GOOS == "windows" {
		if !strings.HasSuffix(strings.ToLower(raw), ".exe") {
			return raw + ".exe"
		}
		return raw
	}
	if strings.HasSuffix(strings.ToLower(raw), ".exe") {
		return raw[:len(raw)-4]
	}
	return raw
}

func readTestManifest(t *testing.T) testManifest {
	t.Helper()
	manifestPath := "manifest.json"
	if *binaryDir != "" {
		candidate := filepath.Join(*binaryDir, "manifest.json")
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			manifestPath = candidate
		}
	}
	data, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	var m testManifest
	require.NoError(t, json.Unmarshal(data, &m))
	return m
}

func testPluginExecutable(t *testing.T, m testManifest) string {
	t.Helper()
	cmdName := platformCommandName(m.Runtime.Command)
	dir := *binaryDir
	if dir == "" {
		dir = t.TempDir()
		cmd := exec.Command("go", "build", "-mod=vendor", "-o", filepath.Join(dir, cmdName), ".")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}
	exe := filepath.Join(dir, cmdName)
	info, err := os.Stat(exe)
	require.NoError(t, err)
	require.False(t, info.IsDir())
	if runtime.GOOS != "windows" {
		require.NotZero(t, info.Mode().Perm()&0o111, "unix plugin executable must have exec permission bits")
	}
	return exe
}

type startedPluginProc struct {
	process  *pt.ManagedProcess
	conn     *grpc.ClientConn
	addr     string
	ca       *pt.Authority
	client   *pt.Leaf
	identity pt.Identity
	token    string
}

func launchPluginSubprocess(t *testing.T, m testManifest, exe, session, token string) *startedPluginProc {
	t.Helper()
	ca, err := pt.NewAuthority(1, pt.DefaultRootTTL)
	require.NoError(t, err)
	identity := pt.PluginServerIdentity(m.ID, session)
	server, err := ca.IssueLeaf(identity, pt.DefaultLeafTTL)
	require.NoError(t, err)
	client, err := ca.IssueLeaf(pt.HostClientIdentity(m.ID, session), pt.DefaultLeafTTL)
	require.NoError(t, err)
	job, err := proc.NewKillOnCloseJob()
	require.NoError(t, err)
	t.Cleanup(func() { _ = job.Close() })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	require.NoError(t, ln.Close())

	args := make([]string, len(m.Runtime.Args))
	for i, arg := range m.Runtime.Args {
		args[i] = strings.ReplaceAll(arg, "${PORT}", port)
	}
	process, err := pt.StartWithBootstrap(pt.ProcessStartOptions{
		Command: exe, Args: args, Job: job, Stderr: os.Stderr, WriteTimeout: 10 * time.Second,
		Bootstrap: &common.BootstrapEnvelope{
			Version: pt.BootstrapVersion, Action: common.BootstrapAction_BOOTSTRAP_ACTION_INIT,
			PluginId: m.ID, SessionId: session,
			Init: &common.BootstrapInit{
				TransportVersion: 1,
				ServerCredential: server.Material(ca.RootPEM()),
				SessionToken:     token,
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = process.Terminate() })

	conn, err := pt.DialPlugin(pt.HostDialOptions{
		Address: addr, ClientLeaf: client, ServerRootsPEM: ca.RootPEM(), ServerIdentity: identity, SessionToken: token,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return &startedPluginProc{
		process: process, conn: conn, addr: addr, ca: ca, client: client, identity: identity, token: token,
	}
}

type procFakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
	uploads map[string]*procFakeUpload
	nextID  int
}

type procFakeUpload struct {
	key   string
	parts map[int][]byte
}

func newProcFakeS3() *procFakeS3 {
	return &procFakeS3{
		objects: map[string][]byte{},
		uploads: map[string]*procFakeUpload{},
	}
}

func (f *procFakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, hasKey := strings.Cut(trimmed, "/")
	if bucket == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodHead && !hasKey:
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && hasKey && q.Has("uploads"):
		f.nextID++
		id := fmt.Sprintf("proc-up-%d", f.nextID)
		f.uploads[id] = &procFakeUpload{key: key, parts: map[int][]byte{}}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(struct {
			XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
			Bucket   string   `xml:"Bucket"`
			Key      string   `xml:"Key"`
			UploadId string   `xml:"UploadId"`
		}{Bucket: bucket, Key: key, UploadId: id})
	case r.Method == http.MethodPut && hasKey && q.Get("uploadId") != "":
		up := f.uploads[q.Get("uploadId")]
		if up == nil || up.key != key {
			writeProcS3Error(w, http.StatusNotFound, "NoSuchUpload", "not found")
			return
		}
		pn, _ := strconv.Atoi(q.Get("partNumber"))
		body, _ := io.ReadAll(r.Body)
		up.parts[pn] = body
		w.Header().Set("ETag", fmt.Sprintf(`"p%d-%d"`, pn, len(body)))
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet && hasKey && q.Get("uploadId") != "":
		up := f.uploads[q.Get("uploadId")]
		if up == nil || up.key != key {
			writeProcS3Error(w, http.StatusNotFound, "NoSuchUpload", "not found")
			return
		}
		nums := make([]int, 0, len(up.parts))
		for n := range up.parts {
			nums = append(nums, n)
		}
		sort.Ints(nums)
		type partXML struct {
			PartNumber int    `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
			Size       int    `xml:"Size"`
		}
		parts := make([]partXML, len(nums))
		for i, n := range nums {
			b := up.parts[n]
			parts[i] = partXML{PartNumber: n, ETag: fmt.Sprintf(`"p%d-%d"`, n, len(b)), Size: len(b)}
		}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(struct {
			XMLName     xml.Name  `xml:"ListPartsResult"`
			Bucket      string    `xml:"Bucket"`
			Key         string    `xml:"Key"`
			UploadId    string    `xml:"UploadId"`
			IsTruncated bool      `xml:"IsTruncated"`
			Parts       []partXML `xml:"Part"`
		}{Bucket: bucket, Key: key, UploadId: q.Get("uploadId"), Parts: parts})
	case r.Method == http.MethodPost && hasKey && q.Get("uploadId") != "":
		up := f.uploads[q.Get("uploadId")]
		if up == nil || up.key != key {
			writeProcS3Error(w, http.StatusNotFound, "NoSuchUpload", "not found")
			return
		}
		nums := make([]int, 0, len(up.parts))
		for n := range up.parts {
			nums = append(nums, n)
		}
		sort.Ints(nums)
		var out []byte
		for _, n := range nums {
			out = append(out, up.parts[n]...)
		}
		f.objects[key] = out
		delete(f.uploads, q.Get("uploadId"))
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(struct {
			XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
			Bucket  string   `xml:"Bucket"`
			Key     string   `xml:"Key"`
			ETag    string   `xml:"ETag"`
		}{Bucket: bucket, Key: key, ETag: fmt.Sprintf(`"full-%d"`, len(out))})
	case r.Method == http.MethodDelete && hasKey && q.Get("uploadId") != "":
		delete(f.uploads, q.Get("uploadId"))
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut && hasKey:
		body, _ := io.ReadAll(r.Body)
		f.objects[key] = body
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodHead && hasKey:
		body, ok := f.objects[key]
		if !ok {
			writeProcS3Error(w, http.StatusNotFound, "NotFound", "missing")
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("ETag", fmt.Sprintf(`"obj-%d"`, len(body)))
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet && hasKey:
		body, ok := f.objects[key]
		if !ok {
			writeProcS3Error(w, http.StatusNotFound, "NoSuchKey", "missing")
			return
		}
		if rh := r.Header.Get("Range"); rh != "" {
			spec := strings.TrimPrefix(rh, "bytes=")
			sStr, eStr, _ := strings.Cut(spec, "-")
			start, _ := strconv.Atoi(sStr)
			end := len(body) - 1
			if eStr != "" {
				end, _ = strconv.Atoi(eStr)
				if end >= len(body) {
					end = len(body) - 1
				}
			}
			if start < 0 || start >= len(body) || end < start {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			slice := body[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(body)))
			w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(slice)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	case r.Method == http.MethodDelete && hasKey:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func writeProcS3Error(w http.ResponseWriter, statusCode int, code, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(statusCode)
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
		Message string   `xml:"Message"`
	}{Code: code, Message: msg})
}

func TestManagedS3(t *testing.T) {
	m := readTestManifest(t)
	exe := testPluginExecutable(t, m)
	out, err := exec.Command(exe, m.Runtime.CheckArgs...).CombinedOutput()
	require.NoError(t, err, string(out))
	require.Equal(t, "ok plugin="+m.ID+" version="+m.Version+" storage_protocol=1 transport=grpc/1/mtls config_schema_version=1", strings.TrimSpace(string(out)))

	p1 := launchPluginSubprocess(t, m, exe, "s3-test-session", "s3-test-token")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Health & Describe
	healthStatus, err := health.NewHealthClient(p1.conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	require.NoError(t, err)
	require.Equal(t, health.HealthCheckResponse_SERVING, healthStatus.Status)

	desc, err := common.NewPluginControlClient(p1.conn).Describe(ctx, &common.DescribeRequest{})
	require.NoError(t, err)
	require.Equal(t, m.ID, desc.GetPluginId())
	require.Equal(t, "Storage", desc.GetPluginType())
	require.Equal(t, m.Version, desc.GetPackageVersion())
	require.Equal(t, "1", desc.GetProtocolVersion())
	require.Equal(t, "1", desc.GetStorageProtocolVersion())
	require.Equal(t, "grpc", desc.GetTransportProtocol())
	require.Equal(t, "1", desc.GetTransportVersion())
	require.Equal(t, "mtls", desc.GetTransportSecurity())
	require.Contains(t, desc.GetServices(), "lumichera.plugin.storage.v1.StorageInstance")
	require.Contains(t, desc.GetServices(), "lumichera.plugin.storage.v1.StorageObject")
	require.Contains(t, desc.GetServices(), "lumichera.plugin.storage.v1.StorageMultipart")
	require.Contains(t, desc.GetServices(), "lumichera.plugin.common.v1.PluginControl")
	require.Contains(t, desc.GetServices(), "grpc.health.v1.Health")

	// 2. 无效会话令牌拒绝
	badTokConn, err := pt.DialPlugin(pt.HostDialOptions{
		Address: p1.addr, ClientLeaf: p1.client, ServerRootsPEM: p1.ca.RootPEM(),
		ServerIdentity: p1.identity, SessionToken: "wrong-session-token",
	})
	require.NoError(t, err)
	defer badTokConn.Close()
	_, err = api.NewStorageInstanceClient(badTokConn).GetCapabilities(ctx, &api.GetCapabilitiesRequest{})
	require.Error(t, err)
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 3. 非受信 CA 签发的客户端证书在 mTLS 握手阶段被拒绝
	untrustedCA, err := pt.NewAuthority(1, pt.DefaultRootTTL)
	require.NoError(t, err)
	badClientLeaf, err := untrustedCA.IssueLeaf(pt.HostClientIdentity(m.ID, "s3-test-session"), pt.DefaultLeafTTL)
	require.NoError(t, err)
	badCertConn, err := pt.DialPlugin(pt.HostDialOptions{
		Address: p1.addr, ClientLeaf: badClientLeaf, ServerRootsPEM: p1.ca.RootPEM(),
		ServerIdentity: p1.identity, SessionToken: p1.token,
	})
	require.NoError(t, err)
	defer badCertConn.Close()
	badCertCtx, badCertCancel := context.WithTimeout(ctx, 3*time.Second)
	_, err = health.NewHealthClient(badCertConn).Check(badCertCtx, &health.HealthCheckRequest{})
	badCertCancel()
	require.Error(t, err)

	// 4. Capabilities & Schema 双向校验
	caps, err := api.NewStorageInstanceClient(p1.conn).GetCapabilities(ctx, &api.GetCapabilitiesRequest{})
	require.NoError(t, err)
	require.Equal(t, m.StorageType, caps.GetStorageType())
	require.False(t, caps.GetOauthProvider())
	require.True(t, caps.GetCaps().GetRangeRead())
	require.False(t, caps.GetCaps().GetAtomicMove())
	require.False(t, caps.GetCaps().GetAppend())
	require.False(t, caps.GetCaps().GetLocalPath())

	schemaRaw, err := os.ReadFile("config.schema.json")
	require.NoError(t, err)
	require.Equal(t, configSchemaRaw, schemaRaw)
	require.NotContains(t, string(schemaRaw), "\r")
	compiled, err := storageschema.Parse(schemaRaw, m.StorageType)
	require.NoError(t, err)
	wantSHA := fmt.Sprintf("%x", sha256.Sum256(schemaRaw))
	require.Equal(t, compiled.SHA256, wantSHA)
	require.NoError(t, storage.ValidateSessionCapabilitiesWithSchema(ctx, p1.conn, p1.token, "1", m.StorageType, 1, wantSHA))

	// 5. 真实子进程数据面：双实例隔离、testconfig TTL 候选、part_size 策略、Range、空对象、渲染开关、跨进程 multipart 续传
	fakeS3 := newProcFakeS3()
	s3Srv := httptest.NewServer(fakeS3)
	defer s3Srv.Close()

	renderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/avif")
		_, _ = w.Write([]byte("PROC-AVIF"))
	}))
	defer renderSrv.Close()

	baseSettings := func() map[string]any {
		return map[string]any{
			"endpoint":   s3Srv.URL,
			"region":     "us-east-1",
			"bucket":     "proc-bucket",
			"access_key": "ak",
			"secret_key": "sk",
			"path_style": true,
		}
	}

	initA, err := storage.CreateInstanceGRPC(ctx, p1.conn, p1.token, storage.InstanceInitRequest{
		Handle: "h-s3-a", DriverName: "s3-a", DriverType: "s3", Root: "root-a",
		Settings: baseSettings(),
	})
	require.NoError(t, err)
	require.True(t, initA.Optional.StreamPutter)
	require.True(t, initA.Optional.MultipartUploader)
	require.False(t, initA.Optional.ThumbRenderer)
	require.Equal(t, int64(16<<20), initA.MultipartStrategy.DefaultPartSize)

	settingsB := baseSettings()
	settingsB["part_size"] = int64(8 << 20)
	settingsB["concurrency"] = 2
	settingsB["render_domain"] = renderSrv.URL
	settingsB["render_thumb"] = true
	initB, err := storage.CreateInstanceGRPC(ctx, p1.conn, p1.token, storage.InstanceInitRequest{
		Handle: "h-s3-b", DriverName: "s3-b", DriverType: "s3", Root: "root-b",
		Settings: settingsB,
	})
	require.NoError(t, err)
	require.True(t, initB.Optional.ThumbRenderer)
	require.Equal(t, int64(8<<20), initB.MultipartStrategy.DefaultPartSize)

	cliA := storage.NewGRPCPluginClient(storage.GRPCPluginClientConfig{
		Conn: p1.conn, SessionToken: p1.token, Handle: initA.Handle, DriverName: "s3-a",
		Caps: initA.Caps, Optional: initA.Optional, Multipart: initA.MultipartStrategy,
	})
	cliB := storage.NewGRPCPluginClient(storage.GRPCPluginClientConfig{
		Conn: p1.conn, SessionToken: p1.token, Handle: initB.Handle, DriverName: "s3-b",
		Caps: initB.Caps, Optional: initB.Optional, Multipart: initB.MultipartStrategy,
	})

	require.NoError(t, cliA.Health(ctx))
	require.NoError(t, cliB.Health(ctx))

	// 同名 testconfig 临时候选实例（TTL=1s）到期后返回 ErrInstanceNotFound，不干扰线上实例 s3-a
	initCand, err := storage.CreateInstanceGRPC(ctx, p1.conn, p1.token, storage.InstanceInitRequest{
		Handle: "h-cand-a", DriverName: "s3-a", DriverType: "s3", Root: "root-a",
		Ephemeral: true, TTLSeconds: 1, Settings: baseSettings(),
	})
	require.NoError(t, err)
	cliCand := storage.NewGRPCPluginClient(storage.GRPCPluginClientConfig{
		Conn: p1.conn, SessionToken: p1.token, Handle: initCand.Handle, DriverName: "s3-a",
		Caps: initCand.Caps, Optional: initCand.Optional, Multipart: initCand.MultipartStrategy,
	})
	require.NoError(t, cliCand.Health(ctx))
	time.Sleep(1200 * time.Millisecond)
	require.ErrorIs(t, cliCand.Health(ctx), storage.ErrInstanceNotFound)
	require.NoError(t, cliA.Health(ctx))

	// 双实例独立 Root 隔离 + Range + 空对象
	require.NoError(t, cliA.PutStream(ctx, "shared/doc.txt", bytes.NewReader([]byte("from-A-0123")), 11))
	require.NoError(t, cliB.PutStream(ctx, "shared/doc.txt", bytes.NewReader([]byte("from-B-longer")), 13))
	require.NoError(t, cliA.Put(ctx, "shared/empty.bin", bytes.NewReader(nil), 0))

	rcA, err := cliA.Get(ctx, "shared/doc.txt", 5, 6)
	require.NoError(t, err)
	gotA, err := io.ReadAll(rcA)
	require.NoError(t, err)
	require.NoError(t, rcA.Close())
	require.Equal(t, []byte("A-0123"), gotA)

	rcB, err := cliB.Get(ctx, "shared/doc.txt", -1, 0)
	require.NoError(t, err)
	gotB, err := io.ReadAll(rcB)
	require.NoError(t, err)
	require.NoError(t, rcB.Close())
	require.Equal(t, []byte("from-B-longer"), gotB)

	// 七牛渲染：s3-b 开启成功返回，s3-a 关闭返回 ErrThumbUnsupported
	rcThumb, err := cliB.RenderThumb(ctx, "shared/doc.txt", 256, "avif")
	require.NoError(t, err)
	thumbBytes, err := io.ReadAll(rcThumb)
	require.NoError(t, err)
	require.NoError(t, rcThumb.Close())
	require.Equal(t, []byte("PROC-AVIF"), thumbBytes)

	_, err = cliA.RenderThumb(ctx, "shared/doc.txt", 256, "avif")
	require.ErrorIs(t, err, storage.ErrThumbUnsupported)

	// Multipart 上传 part 1 后关闭实例与进程 p1，在新子进程 p2 恢复同一 uploadID 完成上传
	uploadID, err := cliB.CreateMultipart(ctx, "resume/video.bin")
	require.NoError(t, err)
	part1 := []byte("proc1-part1-")
	etag1, err := cliB.UploadMultipartPart(ctx, "resume/video.bin", uploadID, 1, bytes.NewReader(part1), int64(len(part1)))
	require.NoError(t, err)

	// CloseInstance 幂等且关闭后再访问返回 ErrInstanceNotFound + BEFORE_DRIVER
	require.NoError(t, cliB.CloseInstance(ctx))
	require.NoError(t, cliB.CloseInstance(ctx))
	err = cliB.Health(ctx)
	require.ErrorIs(t, err, storage.ErrInstanceNotFound)
	var wce *storage.WireCodedError
	require.True(t, errors.As(err, &wce))
	require.Equal(t, common.ExecutionStage_EXECUTION_STAGE_BEFORE_DRIVER, wce.Stage)

	// 优雅停机 p1
	_, err = common.NewPluginControlClient(p1.conn).Shutdown(ctx, &common.ShutdownRequest{Force: false})
	require.NoError(t, err)
	require.NoError(t, p1.process.WaitTimeout(10*time.Second))

	// 启动新子进程 p2，继续同一 uploadID 上传 part 2 并 CompleteMultipart
	p2 := launchPluginSubprocess(t, m, exe, "s3-test-session-2", "s3-test-token-2")
	h2, err := health.NewHealthClient(p2.conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	require.NoError(t, err)
	require.Equal(t, health.HealthCheckResponse_SERVING, h2.Status)

	initB2, err := storage.CreateInstanceGRPC(ctx, p2.conn, p2.token, storage.InstanceInitRequest{
		Handle: "h-s3-b2", DriverName: "s3-b", DriverType: "s3", Root: "root-b",
		Settings: settingsB,
	})
	require.NoError(t, err)
	cliB2 := storage.NewGRPCPluginClient(storage.GRPCPluginClientConfig{
		Conn: p2.conn, SessionToken: p2.token, Handle: initB2.Handle, DriverName: "s3-b",
		Caps: initB2.Caps, Optional: initB2.Optional, Multipart: initB2.MultipartStrategy,
	})
	listed, err := cliB2.ListMultipartParts(ctx, "resume/video.bin", uploadID)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, etag1, listed[0].ETag)

	part2 := []byte("proc2-part2")
	etag2, err := cliB2.UploadMultipartPart(ctx, "resume/video.bin", uploadID, 2, bytes.NewReader(part2), int64(len(part2)))
	require.NoError(t, err)
	require.NoError(t, cliB2.CompleteMultipart(ctx, "resume/video.bin", uploadID, []storage.UploadPart{
		{Number: 1, ETag: etag1},
		{Number: 2, ETag: etag2},
	}))

	rcResumed, err := cliB2.Get(ctx, "resume/video.bin", -1, 0)
	require.NoError(t, err)
	gotResumed, err := io.ReadAll(rcResumed)
	require.NoError(t, err)
	require.NoError(t, rcResumed.Close())
	require.Equal(t, append(part1, part2...), gotResumed)

	// 强制停机 Shutdown(force=true) 正常退出
	_, err = common.NewPluginControlClient(p2.conn).Shutdown(ctx, &common.ShutdownRequest{Force: true})
	require.NoError(t, err)
	require.NoError(t, p2.process.WaitTimeout(10*time.Second))
}

func TestManagedSubprocessExitCodesAndStdinClose(t *testing.T) {
	m := readTestManifest(t)
	exe := testPluginExecutable(t, m)

	// 1. 缺少 --bootstrap-stdin -> 退出码 2
	cmd := exec.Command(exe, "--port", "18080")
	err := cmd.Run()
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 2, exitErr.ExitCode())

	// 2. 缺失/提前关闭 stdin 首帧 -> 退出码 1
	cmd = exec.Command(exe, "--port", "18080", "--bootstrap-stdin")
	cmd.Stdin = bytes.NewReader(nil)
	err = cmd.Run()
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 1, exitErr.ExitCode())

	// 3. 非法首帧 -> 退出码 1
	cmd = exec.Command(exe, "--port", "18080", "--bootstrap-stdin")
	cmd.Stdin = bytes.NewReader([]byte{0, 0, 0, 3, 0xff, 0xff, 0xff})
	err = cmd.Run()
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 1, exitErr.ExitCode())

	// 4. 运行中关闭 stdin 管道 -> 触发插件优雅退出（退出码 0）
	p := launchPluginSubprocess(t, m, exe, "s3-stdin-close", "s3-stdin-tok")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err = health.NewHealthClient(p.conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	require.NoError(t, err)

	require.NoError(t, p.process.CloseStdin())
	require.NoError(t, p.process.WaitTimeout(10*time.Second))
}
