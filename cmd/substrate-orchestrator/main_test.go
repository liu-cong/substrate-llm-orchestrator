package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

type mockControl struct {
	ateapi.UnimplementedControlServer
	mu     sync.Mutex
	actors map[string]*ateapi.Actor
}

func (m *mockControl) CreateActor(_ context.Context, req *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	md := req.GetActor().GetMetadata()
	a := &ateapi.Actor{
		Metadata: md,
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	}
	m.actors[md.GetAtespace()+"/"+md.GetName()] = a
	return a, nil
}

func (m *mockControl) ResumeActor(_ context.Context, req *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	a, ok := m.actors[k]
	if !ok {
		return nil, status.Error(codes.NotFound, "not found")
	}
	a.Status = &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING}
	return &ateapi.ResumeActorResponse{Actor: a, Resumed: true}, nil
}

func (m *mockControl) SuspendActor(_ context.Context, req *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	a, ok := m.actors[k]
	if !ok {
		return nil, status.Error(codes.NotFound, "not found")
	}
	a.Status = &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}
	return &ateapi.SuspendActorResponse{Actor: a}, nil
}

func (m *mockControl) DeleteActor(_ context.Context, req *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	a, ok := m.actors[k]
	if !ok {
		return nil, status.Error(codes.NotFound, "not found")
	}
	delete(m.actors, k)
	return a, nil
}

func setupTestCerts(t *testing.T) (caFile, bundleFile string, serverCert tls.Certificate, caPool *x509.CertPool) {
	t.Helper()
	dir := t.TempDir()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, _ := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile = filepath.Join(dir, "ca.crt")
	_ = os.WriteFile(caFile, caPEM, 0o600)
	caPool = x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	srvKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		DNSNames:     []string{"api.ate-system.svc", "atenet-router.ate-system.svc", "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, _ := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	srvKeyDER, _ := x509.MarshalECPrivateKey(srvKey)
	serverCert, _ = tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}),
	)

	cliKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "test-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, _ := x509.CreateCertificate(rand.Reader, cliTmpl, caCert, &cliKey.PublicKey, caKey)
	cliKeyDER, _ := x509.MarshalECPrivateKey(cliKey)
	bundleFile = filepath.Join(dir, "credential-bundle.pem")
	bundlePEM := append(
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: cliKeyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cliDER})...,
	)
	_ = os.WriteFile(bundleFile, bundlePEM, 0o600)
	return caFile, bundleFile, serverCert, caPool
}

func TestBuildOrchestratorHandlerWithLiveATEGRPCAndMTLS(t *testing.T) {
	caFile, bundleFile, srvCert, caPool := setupTestCerts(t)
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("test-sa-token"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}

	ctrl := &mockControl{actors: make(map[string]*ateapi.Actor)}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen grpc: %v", err)
	}
	grpcSrv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{srvCert},
		MinVersion:   tls.VersionTLS12,
	})))
	ateapi.RegisterControlServer(grpcSrv, ctrl)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer func() {
		grpcSrv.Stop()
		_ = lis.Close()
	}()

	// Mock mTLS atenet-router serving /v1alpha/tools/exec.
	aterouter := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "mTLS required", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(protocol.ToolExecResponse{
			SessionID:      r.Header.Get(protocol.HeaderSessionID),
			ActorID:        r.Header.Get(protocol.HeaderTargetActor),
			ToolName:       "run_shell",
			ExecDurationMs: 12.0,
			ActorState:     protocol.ActorStateRunning,
		})
	}))
	aterouter.TLS = &tls.Config{
		Certificates: []tls.Certificate{srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
		MinVersion:   tls.VersionTLS12,
	}
	aterouter.StartTLS()
	defer aterouter.Close()

	ctx, cancel := context.WithCancel(context.Background())
	handler, cleanup, err := buildOrchestratorHandler(ctx, orchestratorOptions{
		aterouterURL:        aterouter.URL,
		aterouterServerName: "atenet-router.ate-system.svc",
		aterouterCertFile:   bundleFile,
		ateGRPCEndpoint:     lis.Addr().String(),
		ateServerName:       "api.ate-system.svc",
		ateCAFile:           caFile,
		ateTokenFile:        tokFile,
		ateAtespace:         "default",
		ateTemplate:         "agent-sandbox",
		ateSuspendMode:      "sync",
		optimize:            true,
		timeScale:           1.0,
		cleanupTimeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("buildOrchestratorHandler: %v", err)
	}

	orchSrv := httptest.NewServer(handler)
	defer orchSrv.Close()

	// 1. Create actor via mounted ATEHTTPBridge on orchestrator port.
	cResp, err := http.Post(orchSrv.URL+"/v1alpha/actors/default/live-1/create", "application/json", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatalf("create actor: %v", err)
	}
	cResp.Body.Close()
	if cResp.StatusCode != http.StatusCreated {
		t.Fatalf("create actor status=%d, want 201", cResp.StatusCode)
	}

	// 2. Proxy a tool exec over mTLS to atenet-router.
	toolBody, _ := json.Marshal(protocol.ToolExecRequest{ToolName: "run_shell", DurationMs: 5})
	req, _ := http.NewRequest(http.MethodPost, orchSrv.URL+"/v1alpha/tools/exec", bytes.NewReader(toolBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(protocol.HeaderSessionID, "sess-1")
	req.Header.Set(protocol.HeaderTargetActor, "default/live-1")
	req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleToolExecutor))
	tResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("tool exec: %v", err)
	}
	tResp.Body.Close()
	if tResp.StatusCode != http.StatusOK {
		t.Fatalf("tool exec status=%d, want 200", tResp.StatusCode)
	}

	// 3. Query /v1alpha/substrate/stats on orchestrator port.
	sResp, err := http.Get(orchSrv.URL + "/v1alpha/substrate/stats")
	if err != nil {
		t.Fatalf("GET substrate stats: %v", err)
	}
	var stats protocol.SubstrateMetrics
	_ = json.NewDecoder(sResp.Body).Decode(&stats)
	sResp.Body.Close()
	if sResp.StatusCode != http.StatusOK || stats.CreateCount != 1 {
		t.Fatalf("unexpected stats status=%d stats=%+v", sResp.StatusCode, stats)
	}

	// 4. Cancel ctx and run cleanup -> must delete tracked actor cleanly via context.WithoutCancel.
	cancel()
	cleanup()

	ctrl.mu.Lock()
	remaining := len(ctrl.actors)
	ctrl.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 remaining actors after cleanup, got %d", remaining)
	}
}

func TestBuildOrchestratorHandlersSeparateAdminAddrZeroCollision(t *testing.T) {
	aterouter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"from":"actor","method":"`+r.Method+`","path":"`+r.URL.Path+`","target":"`+r.Header.Get(protocol.HeaderTargetActor)+`"}`)
	}))
	defer aterouter.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handlers, cleanup, err := buildOrchestratorHandlers(ctx, orchestratorOptions{
		adminAddr:    ":9090",
		aterouterURL: aterouter.URL,
		optimize:     false,
		timeScale:    1.0,
	})
	if err != nil {
		t.Fatalf("buildOrchestratorHandlers: %v", err)
	}
	defer cleanup()

	if handlers.admin == nil {
		t.Fatal("expected non-nil admin handler when adminAddr is set")
	}

	proxySrv := httptest.NewServer(handlers.proxy)
	defer proxySrv.Close()
	adminSrv := httptest.NewServer(handlers.admin)
	defer adminSrv.Close()

	// 1. Actor's own /healthz proxies cleanly through the data-plane port without collision.
	reqHealthz, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/healthz", nil)
	reqHealthz.Header.Set(protocol.HeaderTargetActor, "default/app-1")
	respHealthz, err := http.DefaultClient.Do(reqHealthz)
	if err != nil {
		t.Fatalf("proxy GET /healthz: %v", err)
	}
	bodyHealthz, _ := io.ReadAll(respHealthz.Body)
	respHealthz.Body.Close()
	if respHealthz.StatusCode != http.StatusOK || !strings.Contains(string(bodyHealthz), `"from":"actor"`) {
		t.Fatalf("proxy /healthz = %d %q, want actor response", respHealthz.StatusCode, bodyHealthz)
	}

	// 2. Arbitrary POST /execute without X-Session-Id proxies cleanly through data-plane port.
	reqExec, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/execute", strings.NewReader(`{"cmd":"pwd"}`))
	reqExec.Host = "app-1.default.actor.local"
	respExec, err := http.DefaultClient.Do(reqExec)
	if err != nil {
		t.Fatalf("proxy POST /execute: %v", err)
	}
	bodyExec, _ := io.ReadAll(respExec.Body)
	respExec.Body.Close()
	if respExec.StatusCode != http.StatusOK || !strings.Contains(string(bodyExec), `"target":"default/app-1"`) {
		t.Fatalf("proxy /execute = %d %q, want forwarded target default/app-1", respExec.StatusCode, bodyExec)
	}

	// 3. Orchestrator /healthz and /v1alpha/metrics live cleanly on the admin port.
	aHealth, err := http.Get(adminSrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("admin GET /healthz: %v", err)
	}
	aBody, _ := io.ReadAll(aHealth.Body)
	aHealth.Body.Close()
	if aHealth.StatusCode != http.StatusOK || !strings.Contains(string(aBody), `"ok":true`) {
		t.Fatalf("admin /healthz = %d %q, want orchestrator healthz", aHealth.StatusCode, aBody)
	}

	aMetrics, err := http.Get(adminSrv.URL + "/v1alpha/metrics")
	if err != nil {
		t.Fatalf("admin GET /v1alpha/metrics: %v", err)
	}
	mBody, _ := io.ReadAll(aMetrics.Body)
	aMetrics.Body.Close()
	if aMetrics.StatusCode != http.StatusOK || !strings.Contains(string(mBody), `"tools_proxied":2`) {
		t.Fatalf("admin /v1alpha/metrics = %d %q, want tools_proxied:2", aMetrics.StatusCode, mBody)
	}
}

func TestServeOrchestratorDualServerGracefulShutdown(t *testing.T) {
	aterouter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"from":"actor","target":"`+r.Header.Get(protocol.HeaderTargetActor)+`"}`)
	}))
	defer aterouter.Close()

	ctx, cancel := context.WithCancel(context.Background())
	handlers, cleanup, err := buildOrchestratorHandlers(ctx, orchestratorOptions{
		adminAddr:    "127.0.0.1:0",
		aterouterURL: aterouter.URL,
		optimize:     false,
		timeScale:    1.0,
	})
	if err != nil {
		cancel()
		t.Fatalf("buildOrchestratorHandlers: %v", err)
	}
	defer cleanup()

	proxyLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatalf("listen proxy: %v", err)
	}
	adminLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = proxyLis.Close()
		cancel()
		t.Fatalf("listen admin: %v", err)
	}

	proxyAddr := proxyLis.Addr().String()
	adminAddr := adminLis.Addr().String()

	done := make(chan error, 1)
	go func() {
		done <- serveOrchestrator(ctx, cancel, proxyLis, adminLis, handlers, 2*time.Second)
	}()

	// Verify both listeners are live and cleanly separated.
	reqProxy, _ := http.NewRequest(http.MethodGet, "http://"+proxyAddr+"/healthz", nil)
	reqProxy.Header.Set(protocol.HeaderTargetActor, "default/app-1")
	pResp, err := http.DefaultClient.Do(reqProxy)
	if err != nil {
		cancel()
		t.Fatalf("proxy GET /healthz: %v", err)
	}
	pBody, _ := io.ReadAll(pResp.Body)
	pResp.Body.Close()
	if pResp.StatusCode != http.StatusOK || !strings.Contains(string(pBody), `"from":"actor"`) {
		cancel()
		t.Fatalf("proxy /healthz = %d %q, want actor response", pResp.StatusCode, pBody)
	}

	aResp, err := http.Get("http://" + adminAddr + "/healthz")
	if err != nil {
		cancel()
		t.Fatalf("admin GET /healthz: %v", err)
	}
	aBody, _ := io.ReadAll(aResp.Body)
	aResp.Body.Close()
	if aResp.StatusCode != http.StatusOK || !strings.Contains(string(aBody), `"ok":true`) {
		cancel()
		t.Fatalf("admin /healthz = %d %q, want orchestrator healthz", aResp.StatusCode, aBody)
	}

	// Trigger graceful shutdown and confirm both servers exit cleanly and stop listening.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serveOrchestrator returned unexpected error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for dual-server graceful shutdown")
	}

	if conn, err := net.DialTimeout("tcp", proxyAddr, 200*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("proxy listener still accepting connections after shutdown")
	}
	if conn, err := net.DialTimeout("tcp", adminAddr, 200*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("admin listener still accepting connections after shutdown")
	}
}
