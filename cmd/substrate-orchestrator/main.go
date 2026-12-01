// Command substrate-orchestrator runs substrate-llm-orchestrator standalone:
// a drop-in HTTP and CONNECT reverse proxy in front of atenet-router (direct
// mTLS or scoped ate-system forwarder), an in-process go.ate.dev/substrate
// v1.0.0 gRPC control-plane bridge with live actor active/resuming/suspended
// accounting, a pure-Go ZMQ SUB subscriber to the inference stack, and a central
// dual-plane idle lifecycle inferrer.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/orchestrator"
	"github.com/liu-cong/substrate-llm-orchestrator/pkg/substrate"
)

type orchestratorOptions struct {
	adminAddr           string
	aterouterURL        string
	aterouterServerName string
	aterouterCertFile   string
	ateAPIURL           string
	ateGRPCEndpoint     string
	ateServerName       string
	ateCAFile           string
	ateTokenFile        string
	ateAtespace         string
	ateTemplate         string
	ateSuspendMode      string
	inferenceURL        string
	inferenceZMQ        string
	optimize            bool
	timeScale           float64
	breakEvenTTFTMs     float64
	stopGrace           time.Duration
	idleTimeout         time.Duration
	cleanupTimeout      time.Duration
}

type orchestratorHandlers struct {
	proxy http.Handler
	admin http.Handler
}

func parseSuspendMode(raw string) (ateapi.DurabilityMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "sync", "synchronous":
		return ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, nil
	case "async", "asynchronous":
		return ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS, nil
	default:
		return ateapi.DurabilityMode_DURABILITY_MODE_UNSPECIFIED,
			fmt.Errorf("invalid --ate-suspend-mode %q (want sync or async)", raw)
	}
}

func buildOrchestratorHandlers(ctx context.Context, opts orchestratorOptions) (orchestratorHandlers, func(), error) {
	var cleanups []func()
	runCleanups := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}

	rt, err := substrate.NewAterouterTransport(substrate.AterouterTransportConfig{
		BaseURL:    opts.aterouterURL,
		ServerName: opts.aterouterServerName,
		CAFile:     opts.ateCAFile,
		CertFile:   opts.aterouterCertFile,
	})
	if err != nil {
		return orchestratorHandlers{}, nil, fmt.Errorf("configure aterouter transport: %w", err)
	}
	httpClient := &http.Client{Transport: rt}

	ateAPIURL := strings.TrimSpace(opts.ateAPIURL)
	var bridge *substrate.ATEHTTPBridge

	if strings.TrimSpace(opts.ateGRPCEndpoint) != "" {
		suspendMode, err := parseSuspendMode(opts.ateSuspendMode)
		if err != nil {
			return orchestratorHandlers{}, nil, err
		}
		ateClient, err := substrate.DialATEClient(substrate.ATEClientConfig{
			Endpoint:        opts.ateGRPCEndpoint,
			ServerName:      opts.ateServerName,
			CAFile:          opts.ateCAFile,
			TokenFile:       opts.ateTokenFile,
			DefaultAtespace: opts.ateAtespace,
			DefaultTemplate: opts.ateTemplate,
			SuspendMode:     suspendMode,
		})
		if err != nil {
			return orchestratorHandlers{}, nil, fmt.Errorf("dial ate-system gRPC: %w", err)
		}
		cleanups = append(cleanups, func() {
			if err := ateClient.CleanupActors(ctx, opts.cleanupTimeout); err != nil {
				fmt.Fprintf(os.Stderr, "cleanup tracked actors: %v\n", err)
			}
			_ = ateClient.Close()
		})

		bridge, err = substrate.NewATEHTTPBridge(ateClient)
		if err != nil {
			runCleanups()
			return orchestratorHandlers{}, nil, err
		}

		// Start an in-process loopback server for Orchestrator -> ATEHTTPBridge calls
		// unless an external --ateapi-url was explicitly supplied.
		if ateAPIURL == "" {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				runCleanups()
				return orchestratorHandlers{}, nil, fmt.Errorf("listen in-process ATEHTTPBridge: %w", err)
			}
			bridgeSrv := &http.Server{
				Handler:           bridge,
				ReadHeaderTimeout: 10 * time.Second,
			}
			go func() {
				_ = bridgeSrv.Serve(lis)
			}()
			cleanups = append(cleanups, func() {
				shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = bridgeSrv.Shutdown(shutCtx)
			})
			ateAPIURL = "http://" + lis.Addr().String()
		}
	}

	orch, err := orchestrator.New(orchestrator.Config{
		AterouterURL:       opts.aterouterURL,
		AteAPIURL:          ateAPIURL,
		InferenceRouterURL: opts.inferenceURL,
		InferenceZMQAddr:   opts.inferenceZMQ,
		OptimizeEnabled:    opts.optimize,
		TimeScale:          opts.timeScale,
		BreakEvenTTFTMs:    opts.breakEvenTTFTMs,
		StopGraceWindow:    opts.stopGrace,
		IdleTimeout:        opts.idleTimeout,
		HTTPClient:         httpClient,
	})
	if err != nil {
		runCleanups()
		return orchestratorHandlers{}, nil, err
	}
	if err := orch.Start(ctx); err != nil {
		runCleanups()
		return orchestratorHandlers{}, nil, err
	}
	cleanups = append(cleanups, orch.Close)

	// When --admin-addr is configured, separate data-plane actor proxy traffic
	// completely from orchestrator control/observability routes so actor paths
	// such as /healthz or /v1alpha/... never collide with orchestrator routes.
	if strings.TrimSpace(opts.adminAddr) != "" {
		adminMux := http.NewServeMux()
		if bridge != nil {
			adminMux.Handle("/v1alpha/actors", bridge)
			adminMux.Handle("/v1alpha/actors/", bridge)
			adminMux.Handle("/v1alpha/substrate/stats", bridge)
		}
		adminMux.Handle("/", orch.AdminHandler())
		return orchestratorHandlers{
			proxy: orch.ProxyHandler(),
			admin: adminMux,
		}, runCleanups, nil
	}

	rootMux := http.NewServeMux()
	if bridge != nil {
		// Expose Substrate actor lifecycle and active/resuming/suspended stats
		// alongside the single-port proxy and session APIs.
		rootMux.Handle("/v1alpha/actors", bridge)
		rootMux.Handle("/v1alpha/actors/", bridge)
		rootMux.Handle("/v1alpha/substrate/stats", bridge)
	}
	rootMux.Handle("/", orch.Handler())

	singlePort := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodConnect {
			orch.ProxyHandler().ServeHTTP(w, r)
			return
		}
		rootMux.ServeHTTP(w, r)
	})
	return orchestratorHandlers{proxy: singlePort}, runCleanups, nil
}

func buildOrchestratorHandler(ctx context.Context, opts orchestratorOptions) (http.Handler, func(), error) {
	handlers, cleanup, err := buildOrchestratorHandlers(ctx, opts)
	if err != nil {
		return nil, nil, err
	}
	return handlers.proxy, cleanup, nil
}

func shutdownServer(ctx context.Context, srv *http.Server) {
	if srv == nil {
		return
	}
	if err := srv.Shutdown(ctx); err != nil {
		_ = srv.Close()
	}
}

func serveOrchestrator(
	ctx context.Context,
	cancelParent func(),
	proxyLis net.Listener,
	adminLis net.Listener,
	handlers orchestratorHandlers,
	shutdownTimeout time.Duration,
) error {
	proxySrv := &http.Server{
		Addr:              proxyLis.Addr().String(),
		Handler:           handlers.proxy,
		ReadHeaderTimeout: 10 * time.Second,
	}

	var adminSrv *http.Server
	if handlers.admin != nil && adminLis != nil {
		adminSrv = &http.Server{
			Addr:              adminLis.Addr().String(),
			Handler:           handlers.admin,
			ReadHeaderTimeout: 10 * time.Second,
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	if adminSrv != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := adminSrv.Serve(adminLis); err != nil && err != http.ErrServerClosed {
				errCh <- fmt.Errorf("admin server error: %w", err)
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := proxySrv.Serve(proxyLis); err != nil && err != http.ErrServerClosed {
			errCh <- fmt.Errorf("proxy server error: %w", err)
		}
	}()

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-errCh:
		if cancelParent != nil {
			cancelParent()
		}
	}

	if shutdownTimeout <= 0 {
		shutdownTimeout = 5 * time.Second
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	var shutWG sync.WaitGroup
	shutWG.Add(1)
	go func() {
		defer shutWG.Done()
		shutdownServer(shutdownCtx, proxySrv)
	}()
	if adminSrv != nil {
		shutWG.Add(1)
		go func() {
			defer shutWG.Done()
			shutdownServer(shutdownCtx, adminSrv)
		}()
	}
	shutWG.Wait()
	wg.Wait()
	return runErr
}

func run(ctx context.Context, stop func(), listenAddr string, opts orchestratorOptions) error {
	listenAddr = strings.TrimSpace(listenAddr)
	opts.adminAddr = strings.TrimSpace(opts.adminAddr)

	handlers, cleanup, err := buildOrchestratorHandlers(ctx, opts)
	if err != nil {
		return fmt.Errorf("start substrate-orchestrator: %w", err)
	}
	defer cleanup()

	proxyLis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}

	var adminLis net.Listener
	if handlers.admin != nil {
		adminLis, err = net.Listen("tcp", opts.adminAddr)
		if err != nil {
			_ = proxyLis.Close()
			return fmt.Errorf("listen admin %s: %w", opts.adminAddr, err)
		}
	}

	fmt.Printf("substrate-orchestrator listening on %s (admin=%q aterouter=%s ate_grpc=%q inference_url=%s inference_zmq=%s optimize=%v)\n",
		listenAddr, opts.adminAddr, opts.aterouterURL, opts.ateGRPCEndpoint, opts.inferenceURL, opts.inferenceZMQ, opts.optimize)

	return serveOrchestrator(ctx, stop, proxyLis, adminLis, handlers, 5*time.Second)
}

func main() {
	listenAddr := flag.String("listen", ":8090", "HTTP listen address for drop-in atenet-router proxy (and admin routes when --admin-addr is empty)")
	adminAddr := flag.String("admin-addr", "", "Optional separate HTTP listen address for orchestrator admin/control routes (/healthz, /v1alpha/sessions/..., /v1alpha/metrics, /v1alpha/actors/...)")
	aterouterURL := flag.String("aterouter-url", "http://127.0.0.1:8091", "Upstream atenet-router base URL (https://atenet-router.ate-system.svc:443 or http:// forwarder)")
	aterouterServerName := flag.String("aterouter-server-name", "", "TLS server name for https --aterouter-url (defaults to URL host)")
	aterouterCertFile := flag.String("aterouter-cert-file", "", "Rotating pod credential-bundle.pem for direct mTLS against https://atenet-router")
	ateAPIURL := flag.String("ateapi-url", "", "Optional upstream HTTP ateapi base URL (auto-wired to in-process ATEHTTPBridge when --ate-grpc-endpoint is set)")
	ateGRPCEndpoint := flag.String("ate-grpc-endpoint", "", "Agent Substrate gRPC control plane endpoint (for example api.ate-system.svc:443)")
	ateServerName := flag.String("ate-server-name", "", "TLS server name for --ate-grpc-endpoint (defaults to endpoint host)")
	ateCAFile := flag.String("ate-ca-file", "/var/run/ate/ca.crt", "PEM CA bundle (servicedns.podcert.ate.dev/identity)")
	ateTokenFile := flag.String("ate-token-file", "/var/run/ate/token", "Projected Kubernetes SA token file (audience api.ate-system.svc)")
	ateAtespace := flag.String("ate-atespace", "default", "Default Substrate atespace for actor lifecycle routes")
	ateTemplate := flag.String("ate-template", "agent-sandbox", "Default Substrate ActorTemplate name")
	ateSuspendMode := flag.String("ate-suspend-mode", "sync", "SuspendActor durability mode: sync (DURABILITY_MODE_SYNCHRONOUS) or async")
	inferenceURL := flag.String("inference-url", "http://127.0.0.1:8080", "Inference router base URL for session state updates")
	inferenceZMQ := flag.String("inference-zmq", "tcp://127.0.0.1:5557", "Inference stack ZMQ PUB endpoint to subscribe to")
	optimize := flag.Bool("optimize", true, "Enable ZMQ optimization reactions and dual-plane idle inference")
	timeScale := flag.Float64("time-scale", 1.0, "Time dilation scale (1.0 for real-time production)")
	breakEvenTTFTMs := flag.Float64("break-even-ttft-ms", 1000.0, "TTFT threshold (ms) to suspend idle tool-executor actors")
	stopGrace := flag.Duration("stop-grace", 2*time.Second, "Grace window after finish_reason=stop before suspending")
	idleTimeout := flag.Duration("idle-timeout", 10*time.Minute, "Inactivity window before central dual-plane IDLE transition")
	cleanupTimeout := flag.Duration("cleanup-timeout", 30*time.Second, "Timeout for context.WithoutCancel actor cleanup on exit")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, stop, *listenAddr, orchestratorOptions{
		adminAddr:           *adminAddr,
		aterouterURL:        *aterouterURL,
		aterouterServerName: *aterouterServerName,
		aterouterCertFile:   *aterouterCertFile,
		ateAPIURL:           *ateAPIURL,
		ateGRPCEndpoint:     *ateGRPCEndpoint,
		ateServerName:       *ateServerName,
		ateCAFile:           *ateCAFile,
		ateTokenFile:        *ateTokenFile,
		ateAtespace:         *ateAtespace,
		ateTemplate:         *ateTemplate,
		ateSuspendMode:      *ateSuspendMode,
		inferenceURL:        *inferenceURL,
		inferenceZMQ:        *inferenceZMQ,
		optimize:            *optimize,
		timeScale:           *timeScale,
		breakEvenTTFTMs:     *breakEvenTTFTMs,
		stopGrace:           *stopGrace,
		idleTimeout:         *idleTimeout,
		cleanupTimeout:      *cleanupTimeout,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
}
