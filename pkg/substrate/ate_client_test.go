package substrate

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

type fakeControlServer struct {
	ateapi.UnimplementedControlServer

	mu               sync.Mutex
	actors           map[string]*ateapi.Actor
	resumeDelay      time.Duration
	lastAuthHeader   string
	lastSuspendMode  ateapi.DurabilityMode
	deletedActorKeys []string
}

func newFakeControlServer(resumeDelay time.Duration) *fakeControlServer {
	return &fakeControlServer{
		actors:      make(map[string]*ateapi.Actor),
		resumeDelay: resumeDelay,
	}
}

func (s *fakeControlServer) recordAuth(ctx context.Context) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("authorization"); len(vals) > 0 {
			s.lastAuthHeader = vals[0]
		}
	}
}

func (s *fakeControlServer) key(ref *ateapi.ObjectRef) string {
	return ref.GetAtespace() + "/" + ref.GetName()
}

func (s *fakeControlServer) CreateActor(ctx context.Context, req *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordAuth(ctx)
	md := req.GetActor().GetMetadata()
	if md.GetAtespace() == "" || md.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "missing metadata")
	}
	k := md.GetAtespace() + "/" + md.GetName()
	if _, exists := s.actors[k]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "actor %s exists", k)
	}
	// Substrate starts newly created actors in ACTOR_STATE_SUSPENDED.
	a := &ateapi.Actor{
		Metadata:      md,
		ActorTemplate: req.GetActor().GetActorTemplate(),
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	}
	s.actors[k] = a
	return a, nil
}

func (s *fakeControlServer) GetActor(ctx context.Context, req *ateapi.GetActorRequest) (*ateapi.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordAuth(ctx)
	a, ok := s.actors[s.key(req.GetActor())]
	if !ok {
		return nil, status.Error(codes.NotFound, "actor not found")
	}
	return a, nil
}

func (s *fakeControlServer) ResumeActor(ctx context.Context, req *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	s.mu.Lock()
	s.recordAuth(ctx)
	k := s.key(req.GetActor())
	a, ok := s.actors[k]
	delay := s.resumeDelay
	s.mu.Unlock()
	if !ok {
		return nil, status.Error(codes.NotFound, "actor not found")
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	wasSuspended := a.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING
	a.Status = &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING}
	return &ateapi.ResumeActorResponse{
		Actor:   a,
		Resumed: wasSuspended,
	}, nil
}

func (s *fakeControlServer) SuspendActor(ctx context.Context, req *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordAuth(ctx)
	s.lastSuspendMode = req.GetOptions().GetMode()
	k := s.key(req.GetActor())
	a, ok := s.actors[k]
	if !ok {
		return nil, status.Error(codes.NotFound, "actor not found")
	}
	a.Status = &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}
	return &ateapi.SuspendActorResponse{Actor: a}, nil
}

func (s *fakeControlServer) DeleteActor(ctx context.Context, req *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordAuth(ctx)
	k := s.key(req.GetActor())
	a, ok := s.actors[k]
	if !ok {
		return nil, status.Error(codes.NotFound, "actor not found")
	}
	delete(s.actors, k)
	s.deletedActorKeys = append(s.deletedActorKeys, k)
	a.Status = &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_DELETING}
	return a, nil
}

func startFakeControlGRPC(t *testing.T, pki *testPKI, fake *fakeControlServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srvCert := pki.issueServerCert(t, "api.ate-system.svc")
	grpcSrv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{srvCert},
		MinVersion:   tls.VersionTLS12,
	})))
	ateapi.RegisterControlServer(grpcSrv, fake)
	go func() {
		_ = grpcSrv.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestATEClientRotatingTokenLifecycleAccountingAndCleanup(t *testing.T) {
	pki := newTestPKI(t)
	fake := newFakeControlServer(35 * time.Millisecond)
	addr := startFakeControlGRPC(t, pki, fake)

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("sa-token-v1\n"), 0o600); err != nil {
		t.Fatalf("write token v1: %v", err)
	}

	client, err := DialATEClient(ATEClientConfig{
		Endpoint:        addr,
		ServerName:      "api.ate-system.svc",
		CAFile:          pki.caFile,
		TokenFile:       tokFile,
		DefaultAtespace: "default",
		DefaultTemplate: "agent-sandbox",
	})
	if err != nil {
		t.Fatalf("DialATEClient: %v", err)
	}
	defer client.Close()

	bridge, err := NewATEHTTPBridge(client)
	if err != nil {
		t.Fatalf("NewATEHTTPBridge: %v", err)
	}
	httpSrv := httptest.NewServer(bridge)
	defer httpSrv.Close()

	// 1. Create actor via HTTP bridge -> starts SUSPENDED.
	resp, err := http.Post(httpSrv.URL+"/v1alpha/actors/default/actor-a/create", "application/json", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatalf("create actor: %v", err)
	}
	var info protocol.ActorInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || info.State != protocol.ActorStateSuspended {
		t.Fatalf("create status=%d info=%+v, want 201 SUSPENDED", resp.StatusCode, info)
	}

	fake.mu.Lock()
	gotTok1 := fake.lastAuthHeader
	fake.mu.Unlock()
	if gotTok1 != "Bearer sa-token-v1" {
		t.Fatalf("initial auth header = %q, want Bearer sa-token-v1", gotTok1)
	}

	// Let some suspended time accrue, then rotate SA token on disk before ResumeActor.
	time.Sleep(30 * time.Millisecond)
	if err := os.WriteFile(tokFile, []byte("sa-token-v2"), 0o600); err != nil {
		t.Fatalf("write token v2: %v", err)
	}

	// 2. Resume actor -> accrues resuming seconds, then RUNNING seconds.
	resp, err = http.Post(httpSrv.URL+"/v1alpha/actors/default/actor-a/resume", "application/json", nil)
	if err != nil {
		t.Fatalf("resume actor: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("resume status=%d, want 200", resp.StatusCode)
	}

	fake.mu.Lock()
	gotTok2 := fake.lastAuthHeader
	fake.mu.Unlock()
	if gotTok2 != "Bearer sa-token-v2" {
		t.Fatalf("rotated auth header = %q, want Bearer sa-token-v2", gotTok2)
	}

	time.Sleep(45 * time.Millisecond)

	// 3. Suspend actor -> must send DURABILITY_MODE_SYNCHRONOUS.
	resp, err = http.Post(httpSrv.URL+"/v1alpha/actors/default/actor-a/suspend", "application/json", nil)
	if err != nil {
		t.Fatalf("suspend actor: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("suspend status=%d, want 200", resp.StatusCode)
	}

	fake.mu.Lock()
	gotMode := fake.lastSuspendMode
	fake.mu.Unlock()
	if gotMode != ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS {
		t.Fatalf("suspend mode = %v, want DURABILITY_MODE_SYNCHRONOUS", gotMode)
	}

	time.Sleep(25 * time.Millisecond)

	// 4. Query /v1alpha/substrate/stats and verify live integrated accounting.
	statsResp, err := http.Get(httpSrv.URL + "/v1alpha/substrate/stats")
	if err != nil {
		t.Fatalf("GET stats: %v", err)
	}
	var stats protocol.SubstrateMetrics
	if err := json.NewDecoder(statsResp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	statsResp.Body.Close()
	if stats.CreateCount != 1 || stats.ResumeCount != 1 || stats.SuspendCount != 1 {
		t.Fatalf("unexpected lifecycle counts: %+v", stats)
	}
	if stats.ActorActiveS <= 0.02 || stats.ActorResumingS <= 0.02 || stats.ActorSuspendedS <= 0.02 {
		t.Fatalf("expected positive live active/resuming/suspended seconds, got %+v", stats)
	}
	if stats.ToolWakeWaitMsTotal < 25 {
		t.Fatalf("expected live wake wait >= 25ms, got %.2f", stats.ToolWakeWaitMsTotal)
	}

	// 5. Missing actor returns 404.
	notFoundResp, err := http.Get(httpSrv.URL + "/v1alpha/actors/default/does-not-exist")
	if err != nil {
		t.Fatalf("GET missing actor: %v", err)
	}
	notFoundResp.Body.Close()
	if notFoundResp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing actor status=%d, want 404", notFoundResp.StatusCode)
	}

	// 6. CleanupActors must delete tracked actors even when parentCtx is already canceled.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := client.CleanupActors(canceledCtx, 5*time.Second); err != nil {
		t.Fatalf("CleanupActors with canceled parentCtx: %v", err)
	}

	fake.mu.Lock()
	deleted := append([]string(nil), fake.deletedActorKeys...)
	remaining := len(fake.actors)
	fake.mu.Unlock()
	if remaining != 0 || len(deleted) != 1 || deleted[0] != "default/actor-a" {
		t.Fatalf("expected actor-a deleted on cleanup, remaining=%d deleted=%v", remaining, deleted)
	}
}
