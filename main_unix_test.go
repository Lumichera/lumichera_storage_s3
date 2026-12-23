//go:build linux || darwin || freebsd || openbsd || netbsd

package main

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"lumichera_storage_s3/internal/sdk/utils/proc"
)

func TestManagedSubprocessSIGTERM(t *testing.T) {
	require.True(t, proc.Supported(), "unix process-group isolation must be supported")

	m := readTestManifest(t)
	exe := testPluginExecutable(t, m)
	p := launchPluginSubprocess(t, m, exe, "s3-sigterm-session", "s3-sigterm-token")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	statusResp, err := health.NewHealthClient(p.conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	require.NoError(t, err)
	require.Equal(t, health.HealthCheckResponse_SERVING, statusResp.Status)

	require.NoError(t, p.process.Cmd.Process.Signal(syscall.SIGTERM))
	require.NoError(t, p.process.WaitTimeout(10*time.Second))
}
