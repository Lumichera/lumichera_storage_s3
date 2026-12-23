package s3

import (
	"bytes"
	"context"
	"io"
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
				strategy := DefaultMultipartStrategy()
				if typed, ok := d.(*Driver); ok {
					strategy = typed.MultipartStrategy()
				}
				return storage.PluginBuiltInstance{
					Driver:            d,
					MultipartStrategy: strategy,
				}, nil
			},
		},
	})
	conn := srv.Dial(t)
	initResp, err := storage.CreateInstanceGRPC(context.Background(), conn, srv.Token, storage.InstanceInitRequest{
		Handle:     "s3-h1",
		DriverName: "s3",
		DriverType: DriverType,
		Root:       opts.Root,
		Settings:   opts.Settings,
	})
	require.NoError(t, err)

	core := storage.NewPluginProxyCore(storage.PluginProxyConfig{
		DriverName:        "s3",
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
			DriverName:   "s3",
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
	staticRaw, err := New("s3", opts)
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
