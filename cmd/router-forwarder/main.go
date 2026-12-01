// Command router-forwarder runs inside namespace ate-system under the
// atenet-router allowlisted ate-client ServiceAccount, relaying HTTP tool
// requests from the orchestrator namespace to
// https://atenet-router.ate-system.svc:443 over rotating mTLS strictly for
// allowlisted atespaces.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/substrate"
)

func main() {
	listenAddr := flag.String("listen", ":8080", "HTTP listen address")
	routerURL := flag.String("router-url", "https://atenet-router.ate-system.svc:443", "Upstream atenet-router HTTPS base URL")
	serverName := flag.String("router-server-name", "atenet-router.ate-system.svc", "TLS server name of atenet-router")
	caFile := flag.String("ca-file", "/var/run/ate/ca.crt", "PEM CA bundle verifying atenet-router")
	certFile := flag.String("cert-file", "/var/run/ate/credential-bundle.pem", "Rotating pod credential bundle (key + chain)")
	atespaces := flag.String("atespaces", "default", "Comma-separated allowlisted atespaces")
	flag.Parse()

	upstream, err := url.Parse(*routerURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse --router-url: %v\n", err)
		os.Exit(1)
	}
	rt, err := substrate.NewAterouterTransport(substrate.AterouterTransportConfig{
		BaseURL:    *routerURL,
		ServerName: *serverName,
		CAFile:     *caFile,
		CertFile:   *certFile,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "configure mTLS transport: %v\n", err)
		os.Exit(1)
	}
	policy, err := substrate.NewForwarderPolicy(strings.Split(*atespaces, ",")...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "configure forwarder policy: %v\n", err)
		os.Exit(1)
	}
	fwd, err := substrate.NewForwarderHandler(policy, upstream, rt)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create forwarder handler: %v\n", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/forwarder/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "atespaces": *atespaces})
	})
	mux.Handle("/", fwd)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	fmt.Printf("router-forwarder listening on %s -> %s (atespaces=%s)\n", *listenAddr, upstream, *atespaces)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fmt.Fprintf(os.Stderr, "http server error: %v\n", err)
		os.Exit(1)
	}
}
