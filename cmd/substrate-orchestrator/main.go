// Command substrate-orchestrator runs substrate-llm-orchestrator standalone:
// an HTTP reverse proxy in front of atenet-router (direct mTLS or scoped
// ate-system forwarder), an in-process go.ate.dev/substrate v1.0.0 gRPC
// control-plane bridge with live actor active/resuming/suspended accounting,
// a pure-Go ZMQ SUB subscriber to llm-d, and a central dual-plane idle
// lifecycle inferrer.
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
	"syscall"
	"time"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/orchestrator"
	"github.com/liu-cong/substrate-llm-orchestrator/pkg/substrate"
)

type orchestratorOptions struct {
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
	llmdRouterURL       string
	zmqPubAddr          string
	optimize            bool
	timeScale           float64
	breakEvenTTFTMs     float64
	stopGrace           time.Duration
	idleTimeout         time.Duration
	cleanupTimeout      time.Duration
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

func buildOrchestratorHandler(ctx context.Context, opts orchestratorOptions) (http.Handler, func(), error) {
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
		return nil, nil, fmt.Errorf("configure aterouter transport: %w", err)
	}
	httpClient := &http.Client{Transport: rt}

	ateAPIURL := strings.TrimSpace(opts.ateAPIURL)
	var bridge *substrate.ATEHTTPBridge

	if strings.TrimSpace(opts.ateGRPCEndpoint) != "" {
		suspendMode, err := parseSuspendMode(opts.ateSuspendMode)
		if err != nil {
			return nil, nil, err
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
			return nil, nil, fmt.Errorf("dial ate-system gRPC: %w", err)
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
			return nil, nil, err
		}

		// Start an in-process loopback server for Orchestrator -> ATEHTTPBridge calls
		// unless an external --ateapi-url was explicitly supplied.
		if ateAPIURL == "" {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				runCleanups()
				return nil, nil, fmt.Errorf("listen in-process ATEHTTPBridge: %w", err)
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
		AterouterURL:    opts.aterouterURL,
		AteAPIURL:       ateAPIURL,
		LLMDRouterURL:   opts.llmdRouterURL,
		ZMQPubAddr:      opts.zmqPubAddr,
		OptimizeEnabled: opts.optimize,
		TimeScale:       opts.timeScale,
		BreakEvenTTFTMs: opts.breakEvenTTFTMs,
		StopGraceWindow: opts.stopGrace,
		IdleTimeout:     opts.idleTimeout,
		HTTPClient:      httpClient,
	})
	if err != nil {
		runCleanups()
		return nil, nil, err
	}
	if err := orch.Start(ctx); err != nil {
		runCleanups()
		return nil, nil, err
	}
	cleanups = append(cleanups, orch.Close)

	rootMux := http.NewServeMux()
	if bridge != nil {
		// Expose Substrate actor lifecycle and active/resuming/suspended stats
		// directly on the orchestrator port alongside tool proxy and session APIs.
		rootMux.Handle("/v1alpha/actors", bridge)
		rootMux.Handle("/v1alpha/actors/", bridge)
		rootMux.Handle("/v1alpha/substrate/stats", bridge)
	}
	rootMux.Handle("/", orch)

	return rootMux, runCleanups, nil
}

func main() {
	listenAddr := flag.String("listen", ":8090", "HTTP listen address for tool proxy, session control, and Substrate bridge")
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
	llmdRouterURL := flag.String("llmd-router-url", "http://127.0.0.1:8080", "llm-d base URL for session state updates")
	zmqPubAddr := flag.String("zmq-pub-addr", "tcp://127.0.0.1:5557", "llm-d ZMQ PUB endpoint to subscribe to")
	optimize := flag.Bool("optimize", true, "Enable ZMQ optimization reactions and dual-plane idle inference")
	timeScale := flag.Float64("time-scale", 1.0, "Time dilation scale (1.0 for real-time production)")
	breakEvenTTFTMs := flag.Float64("break-even-ttft-ms", 1000.0, "TTFT threshold (ms) to suspend idle tool-executor actors")
	stopGrace := flag.Duration("stop-grace", 2*time.Second, "Grace window after finish_reason=stop before suspending")
	idleTimeout := flag.Duration("idle-timeout", 10*time.Minute, "Inactivity window before central dual-plane IDLE transition")
	cleanupTimeout := flag.Duration("cleanup-timeout", 30*time.Second, "Timeout for context.WithoutCancel actor cleanup on exit")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	handler, cleanup, err := buildOrchestratorHandler(ctx, orchestratorOptions{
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
		llmdRouterURL:       *llmdRouterURL,
		zmqPubAddr:          *zmqPubAddr,
		optimize:            *optimize,
		timeScale:           *timeScale,
		breakEvenTTFTMs:     *breakEvenTTFTMs,
		stopGrace:           *stopGrace,
		idleTimeout:         *idleTimeout,
		cleanupTimeout:      *cleanupTimeout,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "start substrate-orchestrator: %v\n", err)
		os.Exit(1)
	}
	defer cleanup()

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	fmt.Printf("substrate-orchestrator listening on %s (aterouter=%s ate_grpc=%q llmd_router=%s zmq_sub=%s optimize=%v)\n",
		*listenAddr, *aterouterURL, *ateGRPCEndpoint, *llmdRouterURL, *zmqPubAddr, *optimize)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fmt.Fprintf(os.Stderr, "http server error: %v\n", err)
		os.Exit(1)
	}
}
