package storage

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"lumichera_storage_s3/internal/sdk/core/plugintransport"
	"lumichera_storage_s3/internal/sdk/core/storageschema"
	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"

	"google.golang.org/grpc"
)

// ManagedPluginConfig 配置独立托管存储插件进程的启动参数与驱动构建表。
// 托管插件只提供原生 gRPC over HTTP/2，禁止为兼容保留 REST 监听器。
type ManagedPluginConfig struct {
	PluginID        string
	Version         string
	StorageType     string
	Caps            Caps
	OAuthProvider   bool
	OAuthProviderHandler OAuthProviderHandler
	Builders        map[string]PluginDriverBuilder
	ConfigSchemaRaw []byte
}

// bootstrapFrameTimeout 是等待首个启动帧的上限；超时视为宿主放弃启动。
const bootstrapFrameTimeout = 30 * time.Second

// RunManagedPlugin 是所有托管存储插件（WebDAV / S3 / OneDrive / Google Drive）共用的进程主入口。
// 支持 Supervisor 预检参数 --check 与运行参数 --port / --bootstrap-stdin。
func RunManagedPlugin(cfg ManagedPluginConfig) int {
	fs := flag.NewFlagSet(cfg.PluginID, flag.ContinueOnError)
	port := fs.String("port", "", "loopback listen port")
	bootstrapStdin := fs.Bool("bootstrap-stdin", false, "read bootstrap frame from stdin")
	check := fs.Bool("check", false, "run preflight self-check and exit")
	if err := fs.Parse(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "%s: parse flags: %v\n", cfg.PluginID, err)
		return 2
	}
	var compiledSchema *storageschema.CompiledSchema
	if len(cfg.ConfigSchemaRaw) > 0 {
		expectedDriver := ""
		if len(cfg.Builders) == 1 {
			for k := range cfg.Builders {
				expectedDriver = k
			}
		}
		var err error
		compiledSchema, err = storageschema.Parse(cfg.ConfigSchemaRaw, expectedDriver)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: invalid config schema: %v\n", cfg.PluginID, err)
			return 1
		}
	}
	if *check {
		if cfg.PluginID == "" || len(cfg.Builders) == 0 {
			fmt.Fprintf(os.Stderr, "%s: invalid plugin configuration\n", cfg.PluginID)
			return 1
		}
		if compiledSchema != nil {
			fmt.Printf("ok plugin=%s version=%s storage_protocol=%s transport=grpc/1/mtls config_schema_version=%d\n",
				cfg.PluginID, cfg.Version, PluginProtocolVersion, compiledSchema.Version)
		} else {
			fmt.Printf("ok plugin=%s version=%s storage_protocol=%s transport=grpc/1/mtls\n",
				cfg.PluginID, cfg.Version, PluginProtocolVersion)
		}
		return 0
	}

	p := strings.TrimSpace(*port)
	if p == "" {
		fmt.Fprintf(os.Stderr, "%s: --port is required\n", cfg.PluginID)
		return 2
	}
	if !*bootstrapStdin {
		fmt.Fprintf(os.Stderr, "%s: --bootstrap-stdin is required\n", cfg.PluginID)
		return 2
	}

	initEnv, err := readInitialBootstrapFrame(cfg.PluginID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: read bootstrap frame: %v\n", cfg.PluginID, err)
		return 1
	}

	shutdownCh := make(chan bool, 1)
	// markNotServing 在 Shutdown RPC 应答前同步停止对外服务。
	markNotServing := func() {}
	requestShutdown := func(force bool) {
		select {
		case shutdownCh <- force:
		default:
		}
	}
	session, err := plugintransport.NewServerSession(plugintransport.ServerSessionConfig{
		PluginID:               cfg.PluginID,
		SessionID:              initEnv.GetSessionId(),
		PluginType:             "Storage",
		PackageVersion:         cfg.Version,
		ProtocolVersion:        "1",
		StorageProtocolVersion: PluginProtocolVersion,
		Services: []string{
			"lumichera.plugin.storage.v1.StorageInstance",
			"lumichera.plugin.storage.v1.StorageObject",
			"lumichera.plugin.storage.v1.StorageMultipart",
			"lumichera.plugin.storage.v1.StorageFragment",
			"lumichera.plugin.storage.v1.StorageOAuth",
			"lumichera.plugin.common.v1.PluginControl",
			"grpc.health.v1.Health",
		},
		TransportProtocol: "grpc",
		TransportVersion:  "1",
		TransportSecurity: "mtls",
		InitSequence:      initEnv.GetSequence(),
		OnShutdown: func(force bool) {
			markNotServing()
			requestShutdown(force)
		},
	}, initEnv.GetInit())
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: initialize session: %v\n", cfg.PluginID, err)
		return 1
	}
	defer session.Close()

	ps, err := NewGRPCPluginServer(GRPCPluginServerConfig{
		PluginID:        cfg.PluginID,
		Version:         cfg.Version,
		StorageType:          cfg.StorageType,
		Caps:                 cfg.Caps,
		OAuthProvider:        cfg.OAuthProvider,
		OAuthProviderHandler: cfg.OAuthProviderHandler,
		Builders:        cfg.Builders,
		ConfigSchemaRaw: cfg.ConfigSchemaRaw,
		Session:         session,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: initialize grpc server: %v\n", cfg.PluginID, err)
		return 1
	}
	defer ps.Close()
	markNotServing = ps.SetNotServing

	ln, err := net.Listen("tcp", "127.0.0.1:"+p)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: listen 127.0.0.1:%s failed: %v\n", cfg.PluginID, p, err)
		return 1
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	serveErr := make(chan error, 1)
	go func() {
		err := ps.GRPC().Serve(ln)
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	// 启动帧之后仅经匿名管道串行下发轮换与信任更新指令。
	go applyBootstrapFrames(session, requestShutdown)

	log.Printf("%s v%s serving grpc on %s", cfg.PluginID, cfg.Version, ln.Addr().String())

	select {
	case err := <-serveErr:
		if err != nil {
			log.Printf("%s serve error: %v", cfg.PluginID, err)
			return 1
		}
		return 0
	case force := <-shutdownCh:
		ps.SetNotServing()
		if force {
			// 强制停机仍要先让 ShutdownResponse 刷出：极短有界优雅停止后再强制中断。
			stopBounded(ps.GRPC(), 200*time.Millisecond)
			<-serveErr
			return 0
		}
	case <-sigCh:
	}

	ps.SetNotServing()
	stopBounded(ps.GRPC(), 5*time.Second)
	<-serveErr
	return 0
}

// stopBounded 先有界优雅停止，超时后强制中断存量 RPC。
func stopBounded(gs *grpc.Server, grace time.Duration) {
	done := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(grace):
		gs.Stop()
		<-done
	}
}

// readInitialBootstrapFrame 在期限内有界读取首帧 INIT。
func readInitialBootstrapFrame(pluginID string) (*commonv1.BootstrapEnvelope, error) {
	type result struct {
		env *commonv1.BootstrapEnvelope
		err error
	}
	done := make(chan result, 1)
	go func() {
		env, err := plugintransport.ReadBootstrapFrame(os.Stdin)
		done <- result{env: env, err: err}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			return nil, res.err
		}
		env := res.env
		if env.GetAction() != commonv1.BootstrapAction_BOOTSTRAP_ACTION_INIT {
			return nil, fmt.Errorf("%w: first frame must be init", plugintransport.ErrInvalidEnvelope)
		}
		if env.GetPluginId() != pluginID {
			return nil, fmt.Errorf("%w: plugin_id %q does not match %q", plugintransport.ErrIdentityMismatch, env.GetPluginId(), pluginID)
		}
		if strings.TrimSpace(env.GetSessionId()) == "" {
			return nil, fmt.Errorf("%w: session_id is required", plugintransport.ErrInvalidEnvelope)
		}
		return env, nil
	case <-time.After(bootstrapFrameTimeout):
		return nil, fmt.Errorf("timed out after %s waiting for bootstrap frame", bootstrapFrameTimeout)
	}
}

// applyBootstrapFrames 读取后续启动帧；管道任意异常都必须停止准入并触发停机。
func applyBootstrapFrames(session *plugintransport.ServerSession, requestShutdown func(force bool)) {
	for {
		env, err := plugintransport.ReadBootstrapFrame(os.Stdin)
		if err != nil {
			if !errors.Is(err, plugintransport.ErrFrameTruncated) {
				log.Printf("%s: bootstrap pipe failure: %v", session.PluginID(), err)
			}
			// 轮换控制通道已不可信：停止准入，不得继续运行。
			requestShutdown(false)
			return
		}
		if err := session.ApplyEnvelope(env); err != nil {
			log.Printf("%s: apply bootstrap action %s failed: %v", session.PluginID(), env.GetAction(), err)
			continue
		}
		// 轮换/信任集更新后，插件立即以正确身份对宿主共享回调监听器执行只读探测；
		// 宿主根据探测记录与 GetTransportStatus 决定是否继续切换。
		verifyCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		switch env.GetAction() {
		case commonv1.BootstrapAction_BOOTSTRAP_ACTION_ROTATE_PREPARE:
			if err := session.PerformStagedCallbackVerification(verifyCtx, env.GetRotation().GetRotationId()); err != nil {
				log.Printf("%s: staged callback rotation verify failed: %v", session.PluginID(), err)
			}
		case commonv1.BootstrapAction_BOOTSTRAP_ACTION_UPDATE_CALLBACK_TRUST:
			upd := env.GetCallbackTrust()
			if upd != nil && (upd.GetPhase() == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_PREPARE ||
				upd.GetPhase() == commonv1.CallbackTrustPhase_CALLBACK_TRUST_PHASE_ACTIVATE) {
				if err := session.PerformCallbackTrustVerification(verifyCtx, upd.GetRotationId(), upd.GetGeneration()); err != nil {
					log.Printf("%s: callback trust verify failed: %v", session.PluginID(), err)
				}
			}
		}
		cancel()
	}
}