package s3

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"lumichera_storage_s3/internal/sdk/core/storage"
	"lumichera_storage_s3/internal/plugintest"

	"github.com/stretchr/testify/require"
)

func initS3PluginProxy(t *testing.T, opts storage.Options) (storage.Storage, *plugintest.Server) {
	t.Helper()
	srv := plugintest.Start(t, plugintest.Config{
		PluginID:   "lumichera_storage_s3",
		Version:    "1.0.0",
		Token:      "s3-tok",
		DriverCaps: map[string]storage.Caps{DriverType: DriverCaps},
		Builders: map[string]storage.PluginDriverBuilder{
			DriverType: func(req storage.InstanceInitRequest) (storage.PluginBuiltInstance, error) {
				d, err := New(req.DriverName, storage.Options{
					Type:     DriverType,
					Root:     req.Root,
					Settings: req.Settings,
				})
				if err != nil {
					return storage.PluginBuiltInstance{}, err
				}
				allowRender := false
				strategy := DefaultMultipartStrategy()
				if typed, ok := d.(*Driver); ok {
					allowRender = typed.RenderThumbEnabled()
					strategy = typed.MultipartStrategy()
				}
				return storage.PluginBuiltInstance{
					Driver:            d,
					MultipartStrategy: strategy,
					AllowThumbRender:  &allowRender,
				}, nil
			},
		},
	})
	conn := srv.Dial(t)
	initResp, err := storage.CreateInstanceGRPC(context.Background(), conn, srv.Token, storage.InstanceInitRequest{
		Handle:     "s3-h1",
		DriverName: "qiniu",
		DriverType: DriverType,
		Root:       opts.Root,
		Settings:   opts.Settings,
	})
	require.NoError(t, err)

	core := storage.NewPluginProxyCore(storage.PluginProxyConfig{
		DriverName:        "qiniu",
		DriverType:        DriverType,
		PluginID:          srv.PluginID,
		Endpoint:          storage.PluginSessionEndpoint{InstanceHandle: initResp.Handle},
		Caps:              initResp.Caps,
		Optional:          initResp.Optional,
		MultipartStrategy: initResp.MultipartStrategy,
		FragmentStrategy:  initResp.FragmentStrategy,
		GRPCClient: storage.NewGRPCPluginClient(storage.GRPCPluginClientConfig{
			Conn:         conn,
			SessionToken: srv.Token,
			Handle:       initResp.Handle,
			DriverName:   "qiniu",
			Caps:         initResp.Caps,
			Optional:     initResp.Optional,
			Multipart:    initResp.MultipartStrategy,
			Fragment:     initResp.FragmentStrategy,
		}),
	})
	return storage.WrapPluginProxy(core), srv
}

func TestS3PluginMultipartResumeAcrossSwitchAndRestart(t *testing.T) {
	ctx := context.Background()
	_, fake := startFakeS3(t)
	s3Srv := httptestServerFor(fake)
	defer s3Srv.Close()

	opts := newOptionsForFake(s3Srv.URL)
	opts.Root = "lumichera/prefix"

	// 1. Static S3 driver creates multipart session and uploads part 1.
	staticRaw, err := New("qiniu", opts)
	require.NoError(t, err)
	staticMP := staticRaw.(storage.MultipartUploader)

	key := "files/video.mp4"
	uploadID, err := staticMP.CreateMultipart(ctx, key)
	require.NoError(t, err)
	part1Data := []byte("part-1-from-static")
	etag1, err := staticMP.UploadMultipartPart(ctx, key, uploadID, 1, bytes.NewReader(part1Data), int64(len(part1Data)))
	require.NoError(t, err)

	// 2. Switch to S3 managed plugin gen-1: lists part 1 with same uploadID and uploads part 2!
	proxy1, srv1 := initS3PluginProxy(t, opts)
	mp1, ok := proxy1.(storage.MultipartUploader)
	require.True(t, ok)
	require.Equal(t, int64(uploadPartSize), mp1.MultipartPartSize(10<<20))

	listed, err := mp1.ListMultipartParts(ctx, key, uploadID)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, etag1, listed[0].ETag)

	part2Data := []byte("-part-2-from-plugin-gen1")
	etag2, err := mp1.UploadMultipartPart(ctx, key, uploadID, 2, bytes.NewReader(part2Data), int64(len(part2Data)))
	require.NoError(t, err)

	// 3. Simulate plugin process restart (shutdown gen-1, start gen-2) -> resume SAME uploadID and complete!
	srv1.Close()

	proxy2, srv2 := initS3PluginProxy(t, opts)
	defer srv2.Close()
	mp2 := proxy2.(storage.MultipartUploader)

	listed2, err := mp2.ListMultipartParts(ctx, key, uploadID)
	require.NoError(t, err)
	require.Len(t, listed2, 2)

	require.NoError(t, mp2.CompleteMultipart(ctx, key, uploadID, []storage.UploadPart{
		{Number: 1, ETag: etag1},
		{Number: 2, ETag: etag2},
	}))

	// Verify completed size, content, and ETag!
	info, err := proxy2.Stat(ctx, key)
	require.NoError(t, err)
	wantPayload := append(append([]byte(nil), part1Data...), part2Data...)
	require.Equal(t, int64(len(wantPayload)), info.Size)
	require.NotEmpty(t, info.ETag)

	rc, err := proxy2.Get(ctx, key, -1, 0)
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	require.Equal(t, wantPayload, got)

	// 4. Verify AbortMultipart cleanup works across plugin boundary.
	abortID, err := mp2.CreateMultipart(ctx, "files/abort.bin")
	require.NoError(t, err)
	require.NoError(t, mp2.AbortMultipart(ctx, "files/abort.bin", abortID))
	_, err = mp2.ListMultipartParts(ctx, "files/abort.bin", abortID)
	require.ErrorIs(t, err, storage.ErrUploadSessionGone)
}

func TestS3QiniuRenderPreflightWithRootPrefixAndDisabledFallback(t *testing.T) {
	ctx := context.Background()
	render := newRenderServer(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/avif")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("QINIU-AVIF"))
	})
	renderSrv := httptest.NewServer(render)
	defer renderSrv.Close()

	_, fake := startFakeS3(t)
	s3Srv := httptestServerFor(fake)
	defer s3Srv.Close()

	opts := renderOptions(s3Srv.URL, renderSrv.URL)
	opts.Root = "tenant/photos"

	proxy, srv := initS3PluginProxy(t, opts)
	defer srv.Close()

	target := storage.Target{Driver: proxy, Dir: "album"}
	require.True(t, target.SupportsThumbRender())

	// 1. Upload a > 20MB object via plugin proxy under the prefixed key ("tenant/photos/album/huge.jpg").
	// Prior bug double-prefixed "tenant/photos/tenant/photos/album/huge.jpg" so Stat returned 404 and failed to block!
	hugePayload := make([]byte, syncRenderMaxSize+1)
	require.NoError(t, proxy.Put(ctx, "album/huge.jpg", bytes.NewReader(hugePayload), int64(len(hugePayload))))
	require.NoError(t, proxy.Put(ctx, "album/small.jpg", bytes.NewReader([]byte("small-image-bytes")), 17))

	_, err := target.RenderThumb(ctx, "album/huge.jpg", 400, "avif")
	require.ErrorIs(t, err, storage.ErrThumbTooLarge)
	require.ErrorIs(t, err, ErrThumbTooLarge)
	require.Equal(t, int32(0), render.calls.Load(), "oversized object under root prefix must be blocked before calling Qiniu render endpoint")

	// 2. Small object renders cleanly with single-prefixed key.
	rc, err := target.RenderThumb(ctx, "album/small.jpg", 400, "avif")
	require.NoError(t, err)
	rendered, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	require.Equal(t, "QINIU-AVIF", string(rendered))
	require.Equal(t, int32(1), render.calls.Load())

	// 3. When render_thumb=false, plugin does NOT expose ThumbRenderer -> Target falls back to local generation with zero RPC!
	disabledOpts := newOptionsForFake(s3Srv.URL)
	disabledOpts.Root = "tenant/photos"
	disabledProxy, srv2 := initS3PluginProxy(t, disabledOpts)
	defer srv2.Close()

	disabledTarget := storage.Target{Driver: disabledProxy, Dir: "album"}
	require.False(t, disabledTarget.SupportsThumbRender())
	_, err = disabledTarget.RenderThumb(ctx, "album/small.jpg", 400, "avif")
	require.ErrorIs(t, err, storage.ErrThumbUnsupported)
}
