package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

type recordedStateUpdate struct {
	SessionID string
	Req       protocol.SessionStateUpdateRequest
}

type fakeInferenceRouter struct {
	mu      sync.Mutex
	updates []recordedStateUpdate
}

func (f *fakeInferenceRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/v1alpha/sessions/") || !strings.HasSuffix(r.URL.Path, "/state") {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	sid := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1alpha/sessions/"), "/state")
	var req protocol.SessionStateUpdateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := req.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.updates = append(f.updates, recordedStateUpdate{SessionID: sid, Req: req})
	f.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(protocol.SessionStateUpdateResponse{
		SessionID: sid,
		State:     req.State,
	})
}

func (f *fakeInferenceRouter) UpdatesFor(sessionID string) []protocol.SessionStateUpdateRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []protocol.SessionStateUpdateRequest
	for _, u := range f.updates {
		if u.SessionID == sessionID {
			out = append(out, u.Req)
		}
	}
	return out
}

func (f *fakeInferenceRouter) TotalUpdates() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.updates)
}

type fakeActorRecord struct {
	state protocol.ActorState
	role  protocol.ActorRole
}

type fakeSubstrate struct {
	mu           sync.Mutex
	actors       map[string]*fakeActorRecord
	suspendDelay time.Duration
	resumeDelay  time.Duration
	suspendCount int64
	resumeCount  int64
	deleteCount  int64
	lastHeaders  http.Header
	lastBody     []byte
}

func newFakeSubstrate(suspendDelay, resumeDelay time.Duration) *fakeSubstrate {
	return &fakeSubstrate{
		actors:       make(map[string]*fakeActorRecord),
		suspendDelay: suspendDelay,
		resumeDelay:  resumeDelay,
	}
}

func (s *fakeSubstrate) setActor(ref protocol.ActorRef, role protocol.ActorRole, state protocol.ActorState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.actors[ref.String()] = &fakeActorRecord{state: state, role: role}
}

func (s *fakeSubstrate) actorState(actorID string) protocol.ActorState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.actors[actorID]; ok {
		return rec.state
	}
	return ""
}

func (s *fakeSubstrate) counts() (suspends, resumes, deletes int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.suspendCount, s.resumeCount, s.deleteCount
}

func (s *fakeSubstrate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1alpha/tools/exec" && r.Method == http.MethodPost {
		body, _ := io.ReadAll(r.Body)
		var toolReq protocol.ToolExecRequest
		_ = json.Unmarshal(body, &toolReq)
		actorID := r.Header.Get(protocol.HeaderTargetActor)

		s.mu.Lock()
		s.lastHeaders = r.Header.Clone()
		s.lastBody = append([]byte(nil), body...)
		rec, ok := s.actors[actorID]
		wasRunning := ok && rec.state == protocol.ActorStateRunning
		delay := s.resumeDelay
		s.mu.Unlock()

		wakeWaitMs := 0.0
		if !wasRunning {
			start := time.Now()
			if delay > 0 {
				time.Sleep(delay)
			}
			wakeWaitMs = float64(time.Since(start).Microseconds()) / 1000.0
			s.mu.Lock()
			if rec, ok := s.actors[actorID]; ok {
				rec.state = protocol.ActorStateRunning
			}
			s.mu.Unlock()
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(protocol.ToolExecResponse{
			SessionID:      r.Header.Get(protocol.HeaderSessionID),
			ActorID:        actorID,
			ToolName:       toolReq.ToolName,
			WakeWaitMs:     wakeWaitMs,
			ExecDurationMs: toolReq.DurationMs,
			ActorState:     protocol.ActorStateRunning,
			PreWarmed:      wasRunning,
		})
		return
	}

	if strings.HasPrefix(r.URL.Path, "/v1alpha/actors/") {
		trimmed := strings.Trim(strings.TrimPrefix(r.URL.Path, "/v1alpha/actors/"), "/")
		parts := strings.Split(trimmed, "/")
		if len(parts) == 2 && r.Method == http.MethodDelete {
			actorID := parts[0] + "/" + parts[1]
			s.mu.Lock()
			if rec, ok := s.actors[actorID]; ok {
				rec.state = protocol.ActorStateDeleted
			}
			s.deleteCount++
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"actor_id": actorID, "status": "deleted"})
			return
		}
		if len(parts) == 3 && r.Method == http.MethodPost {
			actorID := parts[0] + "/" + parts[1]
			action := parts[2]
			switch action {
			case "suspend":
				if s.suspendDelay > 0 {
					time.Sleep(s.suspendDelay)
				}
				s.mu.Lock()
				rec, ok := s.actors[actorID]
				if !ok {
					rec = &fakeActorRecord{}
					s.actors[actorID] = rec
				}
				rec.state = protocol.ActorStateSuspended
				s.suspendCount++
				s.mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"actor_id": actorID, "state": protocol.ActorStateSuspended})
				return
			case "resume":
				if s.resumeDelay > 0 {
					time.Sleep(s.resumeDelay)
				}
				s.mu.Lock()
				rec, ok := s.actors[actorID]
				if !ok {
					rec = &fakeActorRecord{}
					s.actors[actorID] = rec
				}
				rec.state = protocol.ActorStateRunning
				s.resumeCount++
				s.mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"actor_id": actorID, "state": protocol.ActorStateRunning})
				return
			}
		}
	}

	http.Error(w, "not found", http.StatusNotFound)
}

type testStack struct {
	pub          zmq4.Socket
	pubAddr      string
	inference    *fakeInferenceRouter
	sub          *fakeSubstrate
	orch         *Orchestrator
	inferenceSrv *httptest.Server
	subSrv       *httptest.Server
	orchSrv      *httptest.Server
	cancel       context.CancelFunc
}

func newTestStack(
	t *testing.T,
	timeScale float64,
	optimize bool,
	stopGrace time.Duration,
	idleTimeout time.Duration,
	suspendDelay time.Duration,
	resumeDelay time.Duration,
) *testStack {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)

	pub := zmq4.NewPub(ctx)
	if err := pub.Listen("tcp://127.0.0.1:0"); err != nil {
		cancel()
		t.Fatalf("zmq pub listen: %v", err)
	}
	pubAddr := "tcp://" + pub.Addr().String()

	inference := &fakeInferenceRouter{}
	inferenceSrv := httptest.NewServer(inference)

	sub := newFakeSubstrate(suspendDelay, resumeDelay)
	subSrv := httptest.NewServer(sub)

	orch, err := New(Config{
		AterouterURL:       subSrv.URL,
		AteAPIURL:          subSrv.URL,
		InferenceRouterURL: inferenceSrv.URL,
		InferenceZMQAddr:   pubAddr,
		OptimizeEnabled:    optimize,
		TimeScale:          timeScale,
		BreakEvenTTFTMs:    1000.0,
		StopGraceWindow:    stopGrace,
		IdleTimeout:        idleTimeout,
		IdleSweepEvery:     idleTimeout / 10,
	})
	if err != nil {
		subSrv.Close()
		inferenceSrv.Close()
		_ = pub.Close()
		cancel()
		t.Fatalf("orchestrator.New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("orch.Start: %v", err)
	}
	if err := orch.WaitReady(ctx); err != nil {
		t.Fatalf("orch.WaitReady: %v", err)
	}
	if optimize {
		waitForZMQSubscriber(t, ctx, pub, protocol.ZMQTopicSessionEvents)
	}
	orchSrv := httptest.NewServer(orch)

	st := &testStack{
		pub:          pub,
		pubAddr:      pubAddr,
		inference:    inference,
		sub:          sub,
		orch:         orch,
		inferenceSrv: inferenceSrv,
		subSrv:       subSrv,
		orchSrv:      orchSrv,
		cancel:       cancel,
	}
	t.Cleanup(func() {
		orchSrv.Close()
		orch.Close()
		subSrv.Close()
		inferenceSrv.Close()
		_ = pub.Close()
		cancel()
	})
	return st
}

func waitForZMQSubscriber(t *testing.T, ctx context.Context, pub zmq4.Socket, topic string) {
	t.Helper()
	tp, ok := pub.(zmq4.Topics)
	if !ok {
		return
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		for _, subTopic := range tp.Topics() {
			if subTopic == topic || subTopic == "" {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for ZMQ subscriber on %s", topic)
		case <-ticker.C:
		}
	}
}

func (st *testStack) publishEvent(t *testing.T, ev protocol.SessionEvent) {
	t.Helper()
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	msg := zmq4.NewMsgFrom([]byte(protocol.ZMQTopicSessionEvents), raw)
	if err := st.pub.Send(msg); err != nil {
		t.Fatalf("zmq send: %v", err)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestOrchestratorPrewarmOverlapAndToolProxy(t *testing.T) {
	st := newTestStack(t, 50.0, true, 1500*time.Millisecond, 10*time.Minute, 0, 5*time.Millisecond)

	ref := protocol.ActorRef{Atespace: "prod", Actor: "tool-1"}
	st.sub.setActor(ref, protocol.ActorRoleToolExecutor, protocol.ActorStateSuspended)
	if err := st.orch.BindSession("sess-prewarm", ref, protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("BindSession: %v", err)
	}
	st.orch.mu.Lock()
	st.orch.sessions["sess-prewarm"].actorState = protocol.ActorStateSuspended
	st.orch.mu.Unlock()

	// Publish REQUEST_ADMITTED (short TTFT) then Token-1 TOOL_CALL_DETECTED over ZMQ.
	st.publishEvent(t, protocol.SessionEvent{
		EventType:       protocol.EventRequestAdmitted,
		SessionID:       "sess-prewarm",
		State:           protocol.SessionStateRunning,
		EstimatedTTFTMs: 250.0,
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:        protocol.EventToolCallDetected,
		SessionID:        "sess-prewarm",
		State:            protocol.SessionStateActing,
		ToolCallDetected: true,
		ToolName:         "run_tests",
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:    protocol.EventTurnCompleted,
		SessionID:    "sess-prewarm",
		State:        protocol.SessionStateActing,
		FinishReason: "tool_calls",
	})

	// Wait for Token-1 async pre-warm to finish overlapping decode.
	waitUntil(t, 2*time.Second, "pre-warm resume to complete", func() bool {
		return st.sub.actorState(ref.String()) == protocol.ActorStateRunning && st.orch.Metrics().PrewarmTriggers >= 1
	})

	// Proxy the tool call through substrate-llm-orchestrator.
	toolBody, _ := json.Marshal(protocol.ToolExecRequest{
		ToolName:   "run_tests",
		DurationMs: 12000,
	})
	toolReq, _ := http.NewRequest(http.MethodPost, st.orchSrv.URL+"/v1alpha/tools/exec", bytes.NewReader(toolBody))
	toolReq.Header.Set(protocol.HeaderSessionID, "sess-prewarm")
	toolReq.Header.Set(protocol.HeaderTargetActor, ref.String())
	toolReq.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleToolExecutor))
	toolReq.Header.Set(protocol.HeaderToolDurationHintMs, "12000")

	toolResp, err := http.DefaultClient.Do(toolReq)
	if err != nil {
		t.Fatalf("tool exec: %v", err)
	}
	defer toolResp.Body.Close()
	if toolResp.StatusCode != http.StatusOK {
		t.Fatalf("tool exec status = %d", toolResp.StatusCode)
	}
	var res protocol.ToolExecResponse
	if err := json.NewDecoder(toolResp.Body).Decode(&res); err != nil {
		t.Fatalf("decode tool response: %v", err)
	}
	if !res.PreWarmed || res.WakeWaitMs > 20.0 {
		t.Fatalf("expected actor pre-warmed with ~0ms wake wait, got PreWarmed=%v WakeWaitMs=%.2f", res.PreWarmed, res.WakeWaitMs)
	}

	// Async ACTING state update with 12000ms hint must arrive at the inference router and be accounted.
	waitUntil(t, 2*time.Second, "ACTING state update on inference router", func() bool {
		if st.orch.Metrics().StateUpdatesSent < 1 {
			return false
		}
		for _, u := range st.inference.UpdatesFor("sess-prewarm") {
			if u.State == protocol.SessionStateActing && u.ToolDurationHintMs == 12000 && u.ToolName == "run_tests" {
				return true
			}
		}
		return false
	})

	om := st.orch.Metrics()
	if om.PrewarmTriggers < 1 || om.ToolsProxied != 1 || om.StateUpdatesSent < 1 {
		t.Fatalf("unexpected orchestrator metrics: %+v", om)
	}
}

func TestOrchestratorTTFTSuspendAndRoleIsolation(t *testing.T) {
	st := newTestStack(t, 100.0, true, 1500*time.Millisecond, 10*time.Minute, 0, 0)

	refTool := protocol.ActorRef{Atespace: "prod", Actor: "exec-1"}
	st.sub.setActor(refTool, protocol.ActorRoleToolExecutor, protocol.ActorStateRunning)
	_ = st.orch.BindSession("sess-long-ttft", refTool, protocol.ActorRoleToolExecutor)

	refInActor := protocol.ActorRef{Atespace: "prod", Actor: "agent-1"}
	st.sub.setActor(refInActor, protocol.ActorRoleInActorAgent, protocol.ActorStateRunning)
	_ = st.orch.BindSession("sess-in-actor", refInActor, protocol.ActorRoleInActorAgent)

	for _, sid := range []string{"sess-long-ttft", "sess-in-actor"} {
		st.publishEvent(t, protocol.SessionEvent{
			EventType:       protocol.EventRequestAdmitted,
			SessionID:       sid,
			State:           protocol.SessionStateRunning,
			EstimatedTTFTMs: 3000.0, // > 1000ms BreakEvenTTFTMs
		})
	}

	waitUntil(t, 2*time.Second, "tool-executor TTFT suspend", func() bool {
		return st.sub.actorState(refTool.String()) == protocol.ActorStateSuspended &&
			st.orch.Metrics().ZMQEventsReceived >= 2
	})

	if got := st.sub.actorState(refTool.String()); got != protocol.ActorStateSuspended {
		t.Fatalf("tool-executor actor state = %q, want SUSPENDED after >1s TTFT", got)
	}
	if got := st.sub.actorState(refInActor.String()); got != protocol.ActorStateRunning {
		t.Fatalf("in-actor-agent actor state = %q, want RUNNING (must not be suspended during LLM TTFT)", got)
	}
}

func TestCentralIdleInferrerDualPlaneSync(t *testing.T) {
	st := newTestStack(t, 200.0, true, 1500*time.Millisecond, 6*time.Second, 0, 0)

	ref := protocol.ActorRef{Atespace: "prod", Actor: "agent-idle"}
	st.sub.setActor(ref, protocol.ActorRoleInActorAgent, protocol.ActorStateRunning)
	_ = st.orch.BindSession("sess-idle", ref, protocol.ActorRoleInActorAgent)

	st.publishEvent(t, protocol.SessionEvent{
		EventType:       protocol.EventRequestAdmitted,
		SessionID:       "sess-idle",
		State:           protocol.SessionStateRunning,
		EstimatedTTFTMs: 300.0,
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:    protocol.EventTurnCompleted,
		SessionID:    "sess-idle",
		State:        protocol.SessionStateRunning,
		FinishReason: "stop",
	})

	waitUntil(t, 3*time.Second, "dual-plane IDLE sync", func() bool {
		snap, ok := st.orch.SessionInfo("sess-idle")
		if !ok || snap.State != protocol.SessionStateIdle {
			return false
		}
		if st.sub.actorState(ref.String()) != protocol.ActorStateSuspended {
			return false
		}
		for _, u := range st.inference.UpdatesFor("sess-idle") {
			if u.State == protocol.SessionStateIdle && u.Source == "central-idle-inferrer" {
				return true
			}
		}
		return false
	})
}

func TestControlModeDisablesOptimizationsButProxiesCleanly(t *testing.T) {
	st := newTestStack(t, 100.0, false, 1500*time.Millisecond, 4*time.Second, 0, 0)

	ref := protocol.ActorRef{Atespace: "prod", Actor: "ctrl-1"}
	st.sub.setActor(ref, protocol.ActorRoleToolExecutor, protocol.ActorStateRunning)

	toolBody, _ := json.Marshal(protocol.ToolExecRequest{
		ToolName:   "read_file",
		DurationMs: 1000,
	})
	toolReq, _ := http.NewRequest(http.MethodPost, st.orchSrv.URL+"/v1alpha/tools/exec", bytes.NewReader(toolBody))
	toolReq.Header.Set(protocol.HeaderSessionID, "sess-ctrl")
	toolReq.Header.Set(protocol.HeaderTargetActor, ref.String())
	toolReq.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleToolExecutor))
	toolReq.Header.Set(protocol.HeaderToolDurationHintMs, "1000")

	resp, err := http.DefaultClient.Do(toolReq)
	if err != nil {
		t.Fatalf("control proxy tool exec: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("control proxy status = %d, want 200", resp.StatusCode)
	}

	om := st.orch.Metrics()
	suspends, resumes, deletes := st.sub.counts()
	if om.ToolsProxied != 1 || om.ZMQEventsReceived != 0 || om.StateUpdatesSent != 0 ||
		st.inference.TotalUpdates() != 0 || suspends != 0 || resumes != 0 || deletes != 0 {
		t.Fatalf("expected control mode zero signals/updates/ateapi calls, got orch=%+v inferenceUpdates=%d ate=(%d,%d,%d)",
			om, st.inference.TotalUpdates(), suspends, resumes, deletes)
	}
}

func TestOrchestratorStopGraceSuspendAndDeleteSync(t *testing.T) {
	st := newTestStack(t, 100.0, true, 1500*time.Millisecond, 10*time.Minute, 0, 0)

	ref := protocol.ActorRef{Atespace: "prod", Actor: "grace-1"}
	st.sub.setActor(ref, protocol.ActorRoleToolExecutor, protocol.ActorStateRunning)
	_ = st.orch.BindSession("sess-grace", ref, protocol.ActorRoleToolExecutor)

	// Short TTFT turn finishing with finish_reason="stop".
	st.publishEvent(t, protocol.SessionEvent{
		EventType:       protocol.EventRequestAdmitted,
		SessionID:       "sess-grace",
		State:           protocol.SessionStateRunning,
		EstimatedTTFTMs: 200.0,
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:    protocol.EventTurnCompleted,
		SessionID:    "sess-grace",
		State:        protocol.SessionStateRunning,
		FinishReason: "stop",
	})

	waitUntil(t, 2*time.Second, "stop-grace suspend", func() bool {
		return st.sub.actorState(ref.String()) == protocol.ActorStateSuspended &&
			st.orch.Metrics().StopGraceSuspends >= 1
	})

	// Short post-stop pause must NOT emit IDLE to the inference router before IdleTimeout fires.
	for _, u := range st.inference.UpdatesFor("sess-grace") {
		if u.State == protocol.SessionStateIdle {
			t.Fatalf("unexpected IDLE update during short stop-grace pause: %+v", u)
		}
	}

	// Explicit DELETE /v1alpha/sessions/sess-grace must delete actor and notify the inference router.
	delReq, _ := http.NewRequest(http.MethodDelete, st.orchSrv.URL+"/v1alpha/sessions/sess-grace", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE session: %v", err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE status = %d, want 200", delResp.StatusCode)
	}

	if got := st.sub.actorState(ref.String()); got != protocol.ActorStateDeleted {
		t.Fatalf("actor state after DELETE = %q, want DELETED", got)
	}
	foundDeleted := false
	for _, u := range st.inference.UpdatesFor("sess-grace") {
		if u.State == protocol.SessionStateDeleted && u.Source == "orchestrator-delete" {
			foundDeleted = true
		}
	}
	if !foundDeleted {
		t.Fatalf("expected DELETED state update on inference router, got %+v", st.inference.UpdatesFor("sess-grace"))
	}
}

func TestCentralIdleInferrerDemotesKVAfterTTFTActorSuspend(t *testing.T) {
	// Even when a tool-executor actor was already suspended during TTFT, the
	// central idle inferrer must still transition the session to IDLE after
	// IdleTimeout and notify the inference router so both planes converge cleanly.
	st := newTestStack(t, 200.0, true, 1500*time.Millisecond, 6*time.Second, 0, 0)

	ref := protocol.ActorRef{Atespace: "prod", Actor: "ttft-stop-1"}
	st.sub.setActor(ref, protocol.ActorRoleToolExecutor, protocol.ActorStateRunning)
	_ = st.orch.BindSession("sess-ttft-stop", ref, protocol.ActorRoleToolExecutor)

	st.publishEvent(t, protocol.SessionEvent{
		EventType:       protocol.EventRequestAdmitted,
		SessionID:       "sess-ttft-stop",
		State:           protocol.SessionStateRunning,
		EstimatedTTFTMs: 2500.0, // > 1000ms break-even triggers TTFT suspend
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:    protocol.EventTurnCompleted,
		SessionID:    "sess-ttft-stop",
		State:        protocol.SessionStateRunning,
		FinishReason: "stop",
	})

	waitUntil(t, 3*time.Second, "IDLE sync after TTFT actor suspend", func() bool {
		snap, ok := st.orch.SessionInfo("sess-ttft-stop")
		if !ok || snap.State != protocol.SessionStateIdle {
			return false
		}
		if st.sub.actorState(ref.String()) != protocol.ActorStateSuspended {
			return false
		}
		for _, u := range st.inference.UpdatesFor("sess-ttft-stop") {
			if u.State == protocol.SessionStateIdle {
				return true
			}
		}
		return false
	})
}

func TestOrchestratorInFlightSuspendDoesNotDropSubsequentPrewarm(t *testing.T) {
	// Configure a 40ms suspendDelay and 15ms wall stopGrace so Turn 2's Token-1
	// pre-warm arrives strictly mid-suspend and must linearize behind it.
	st := newTestStack(t, 10.0, true, 150*time.Millisecond, 10*time.Minute, 40*time.Millisecond, 20*time.Millisecond)

	ref := protocol.ActorRef{Atespace: "prod", Actor: "race-1"}
	st.sub.setActor(ref, protocol.ActorRoleToolExecutor, protocol.ActorStateRunning)
	if err := st.orch.BindSession("sess-race", ref, protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("BindSession: %v", err)
	}

	// Turn 1 finishes with finish_reason="stop", arming stopGraceTimer (15ms wall).
	st.publishEvent(t, protocol.SessionEvent{
		EventType:       protocol.EventRequestAdmitted,
		SessionID:       "sess-race",
		State:           protocol.SessionStateRunning,
		EstimatedTTFTMs: 50.0,
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:    protocol.EventTurnCompleted,
		SessionID:    "sess-race",
		State:        protocol.SessionStateRunning,
		FinishReason: "stop",
	})

	// Wait until stopGraceTimer fires and callAteSuspend is actively in-flight.
	waitUntil(t, time.Second, "stop-grace suspend to enter in-flight state", func() bool {
		st.orch.mu.Lock()
		defer st.orch.mu.Unlock()
		return st.orch.sessions["sess-race"].suspendDone != nil
	})

	// Turn 2 arrives while callAteSuspend is still in-flight and emits a tool call.
	st.publishEvent(t, protocol.SessionEvent{
		EventType:       protocol.EventRequestAdmitted,
		SessionID:       "sess-race",
		State:           protocol.SessionStateRunning,
		EstimatedTTFTMs: 600.0,
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:        protocol.EventToolCallDetected,
		SessionID:        "sess-race",
		State:            protocol.SessionStateActing,
		ToolCallDetected: true,
		ToolName:         "run_tests",
	})
	st.publishEvent(t, protocol.SessionEvent{
		EventType:    protocol.EventTurnCompleted,
		SessionID:    "sess-race",
		State:        protocol.SessionStateActing,
		FinishReason: "tool_calls",
	})

	// Wait for the linearized suspend -> pre-warm resume sequence to finish.
	waitUntil(t, 2*time.Second, "mid-suspend Token-1 pre-warm to finish", func() bool {
		suspends, resumes, _ := st.sub.counts()
		return suspends >= 1 && resumes >= 1 && st.sub.actorState(ref.String()) == protocol.ActorStateRunning
	})

	const wantArgs = `{"target":"./pkg/...","race":true}`
	toolBody, _ := json.Marshal(protocol.ToolExecRequest{
		ToolName:   "run_tests",
		DurationMs: 100,
		Arguments:  wantArgs,
	})
	toolReq, _ := http.NewRequest(http.MethodPost, st.orchSrv.URL+"/v1alpha/tools/exec", bytes.NewReader(toolBody))
	toolReq.Header.Set(protocol.HeaderSessionID, "sess-race")
	toolReq.Header.Set(protocol.HeaderTargetActor, ref.String())
	toolReq.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleToolExecutor))
	toolReq.Header.Set(protocol.HeaderToolDurationHintMs, "100")
	toolResp, err := http.DefaultClient.Do(toolReq)
	if err != nil {
		t.Fatalf("tool exec: %v", err)
	}
	defer toolResp.Body.Close()
	var res protocol.ToolExecResponse
	if err := json.NewDecoder(toolResp.Body).Decode(&res); err != nil {
		t.Fatalf("decode tool response: %v", err)
	}
	if !res.PreWarmed || res.WakeWaitMs > 20.0 {
		t.Fatalf("in-flight suspend desynced actorState and dropped Token-1 prewarm: PreWarmed=%v WakeWaitMs=%.2f",
			res.PreWarmed, res.WakeWaitMs)
	}
}

func TestOrchestratorToolProxyHeaderBodyForwardingAndMidSuspendResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		mu         sync.Mutex
		gotHeaders http.Header
		gotBody    []byte
	)
	aterouter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHeaders = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(protocol.ToolExecResponse{
			SessionID:  r.Header.Get(protocol.HeaderSessionID),
			ActorID:    r.Header.Get(protocol.HeaderTargetActor),
			ToolName:   "grep_code",
			ActorState: protocol.ActorStateRunning,
			PreWarmed:  true,
		})
	}))
	defer aterouter.Close()

	ateapi := newFakeSubstrate(30*time.Millisecond, 10*time.Millisecond)
	ateapiSrv := httptest.NewServer(ateapi)
	defer ateapiSrv.Close()

	ref := protocol.ActorRef{Atespace: "team-x", Actor: "exec-9"}
	ateapi.setActor(ref, protocol.ActorRoleToolExecutor, protocol.ActorStateRunning)

	orch, err := New(Config{
		AterouterURL:    aterouter.URL,
		AteAPIURL:       ateapiSrv.URL,
		OptimizeEnabled: true,
		TimeScale:       10.0,
		IdleTimeout:     10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer orch.Close()
	if err := orch.BindSession("sess-hdr", ref, protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("BindSession: %v", err)
	}

	// Trigger an in-flight TTFT suspend, then immediately invoke handleToolExecProxy
	// before the suspend finishes: orchestrator must wait for suspend, call ateapi
	// ResumeActor itself, and forward exact headers and body to aterouter.
	orch.handleSessionEvent(ctx, protocol.SessionEvent{
		EventType:       protocol.EventRequestAdmitted,
		SessionID:       "sess-hdr",
		State:           protocol.SessionStateRunning,
		Timestamp:       time.Now().UTC(),
		EstimatedTTFTMs: 2500.0,
	})

	orchSrv := httptest.NewServer(orch)
	defer orchSrv.Close()

	rawToolBody := []byte(`{"tool_name":"grep_code","duration_ms":250,"arguments":"{\"pattern\":\"SessionEvent\"}"}`)
	req, _ := http.NewRequest(http.MethodPost, orchSrv.URL+"/v1alpha/tools/exec", bytes.NewReader(rawToolBody))
	req.Header.Set(protocol.HeaderSessionID, "sess-hdr")
	req.Header.Set(protocol.HeaderTargetActor, ref.String())
	req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleToolExecutor))
	req.Header.Set(protocol.HeaderToolDurationHintMs, "250")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1alpha/tools/exec: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// Verify ateapi executed both the in-flight SuspendActor and the subsequent ResumeActor.
	suspends, resumes, _ := ateapi.counts()
	if suspends != 1 || resumes != 1 {
		t.Fatalf("expected suspendCount=1 and resumeCount=1 on mid-suspend tool arrival, got (%d, %d)", suspends, resumes)
	}
	if got := ateapi.actorState(ref.String()); got != protocol.ActorStateRunning {
		t.Fatalf("actor state = %q, want RUNNING", got)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotHeaders.Get(protocol.HeaderSessionID) != "sess-hdr" ||
		gotHeaders.Get(protocol.HeaderTargetActor) != ref.String() ||
		gotHeaders.Get(protocol.HeaderActorRole) != string(protocol.ActorRoleToolExecutor) ||
		gotHeaders.Get(protocol.HeaderToolDurationHintMs) != "250" {
		t.Fatalf("orchestrator dropped standardized headers: %+v", gotHeaders)
	}
	if !bytes.Equal(gotBody, rawToolBody) {
		t.Fatalf("orchestrator mutated forwarded body: got %s, want %s", gotBody, rawToolBody)
	}
}

func TestDropInProxyArbitraryMethodsPathsHeadersAndStatusCodes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	type capturedReq struct {
		Method   string
		Path     string
		RawQuery string
		Header   http.Header
		Body     string
	}
	var (
		mu       sync.Mutex
		captured capturedReq
	)
	aterouter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		captured = capturedReq{
			Method:   r.Method,
			Path:     r.URL.Path,
			RawQuery: r.URL.RawQuery,
			Header:   r.Header.Clone(),
			Body:     string(b),
		}
		mu.Unlock()

		w.Header().Set("X-Upstream-Echo", r.Method+" "+r.URL.Path)
		switch r.URL.Path {
		case "/execute":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"stdout":"ok","exit_code":0}`))
		case "/v1/files":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("file-contents"))
		case "/v1alpha/envs/s1/mcp":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"ok":true}}`))
		case "/v1/workspace/main.go":
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"error":"syntax error"}`))
		case "/v1/workspace/tmp.txt":
			w.WriteHeader(http.StatusNoContent)
		case "/v1alpha/tools/exec":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"tool_name":"shell","actor_state":"RUNNING"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer aterouter.Close()

	orch, err := New(Config{
		AterouterURL:    aterouter.URL,
		OptimizeEnabled: false,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer orch.Close()

	orchSrv := httptest.NewServer(orch.Handler())
	defer orchSrv.Close()

	cases := []struct {
		name           string
		method         string
		uri            string
		body           string
		extraHeaders   map[string]string
		wantStatus     int
		wantBody       string
		wantRawQuery   string
		wantEchoHeader string
	}{
		{
			name:           "POST /execute (inference-perf#1135)",
			method:         http.MethodPost,
			uri:            "/execute",
			body:           `{"command":"python -c 'print(1)'"}`,
			extraHeaders:   map[string]string{"X-Custom-Trace": "trace-1135", "Content-Type": "application/json"},
			wantStatus:     http.StatusAccepted,
			wantBody:       `{"stdout":"ok","exit_code":0}`,
			wantEchoHeader: "POST /execute",
		},
		{
			name:           "GET /v1/files with raw query",
			method:         http.MethodGet,
			uri:            "/v1/files?path=foo%2Fbar&limit=10",
			extraHeaders:   map[string]string{"Authorization": "Bearer tok-123"},
			wantStatus:     http.StatusOK,
			wantBody:       "file-contents",
			wantRawQuery:   "path=foo%2Fbar&limit=10",
			wantEchoHeader: "GET /v1/files",
		},
		{
			name:           "POST /v1alpha/envs/s1/mcp",
			method:         http.MethodPost,
			uri:            "/v1alpha/envs/s1/mcp",
			body:           `{"jsonrpc":"2.0","method":"tools/call","id":1}`,
			extraHeaders:   map[string]string{"Mcp-Session-Id": "mcp-99"},
			wantStatus:     http.StatusCreated,
			wantBody:       `{"jsonrpc":"2.0","id":1,"result":{"ok":true}}`,
			wantEchoHeader: "POST /v1alpha/envs/s1/mcp",
		},
		{
			name:           "PUT preserves upstream 422",
			method:         http.MethodPut,
			uri:            "/v1/workspace/main.go",
			body:           "package main",
			wantStatus:     http.StatusUnprocessableEntity,
			wantBody:       `{"error":"syntax error"}`,
			wantEchoHeader: "PUT /v1/workspace/main.go",
		},
		{
			name:           "DELETE preserves upstream 204",
			method:         http.MethodDelete,
			uri:            "/v1/workspace/tmp.txt",
			wantStatus:     http.StatusNoContent,
			wantBody:       "",
			wantEchoHeader: "DELETE /v1/workspace/tmp.txt",
		},
		{
			name:           "POST /v1alpha/tools/exec backward compatible",
			method:         http.MethodPost,
			uri:            "/v1alpha/tools/exec",
			body:           `{"tool_name":"shell","duration_ms":10}`,
			wantStatus:     http.StatusOK,
			wantBody:       `{"tool_name":"shell","actor_state":"RUNNING"}`,
			wantEchoHeader: "POST /v1alpha/tools/exec",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, orchSrv.URL+tc.uri, strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			req.Header.Set(protocol.HeaderTargetActor, "team-a/sandbox-1")
			for k, v := range tc.extraHeaders {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("Do: %v", err)
			}
			gotBody, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%q)", resp.StatusCode, tc.wantStatus, gotBody)
			}
			if string(gotBody) != tc.wantBody {
				t.Fatalf("body = %q, want %q", gotBody, tc.wantBody)
			}
			if got := resp.Header.Get("X-Upstream-Echo"); got != tc.wantEchoHeader {
				t.Fatalf("X-Upstream-Echo = %q, want %q", got, tc.wantEchoHeader)
			}

			mu.Lock()
			got := captured
			mu.Unlock()
			if got.Method != tc.method || got.RawQuery != tc.wantRawQuery || got.Body != tc.body {
				t.Fatalf("upstream received %+v, want method=%s query=%q body=%q", got, tc.method, tc.wantRawQuery, tc.body)
			}
			if got.Header.Get(protocol.HeaderTargetActor) != "team-a/sandbox-1" {
				t.Fatalf("upstream Ate-Target-Actor = %q, want team-a/sandbox-1", got.Header.Get(protocol.HeaderTargetActor))
			}
			for k, v := range tc.extraHeaders {
				if got.Header.Get(k) != v {
					t.Fatalf("upstream header %s = %q, want %q", k, got.Header.Get(k), v)
				}
			}
		})
	}

	t.Run("missing target actor returns 400", func(t *testing.T) {
		resp, err := http.Post(orchSrv.URL+"/execute", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("POST /execute: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("duplicate Ate-Target-Actor returns 400", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPost, orchSrv.URL+"/execute", strings.NewReader(`{}`))
		req.Header.Add(protocol.HeaderTargetActor, "team-a/a")
		req.Header.Add(protocol.HeaderTargetActor, "team-b/b")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", resp.StatusCode)
		}
	})
}

func TestDropInProxyTargetResolutionHeaderPortAndHostSubdomain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		mu          sync.Mutex
		seenTargets []string
		seenSids    []string
	)
	aterouter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenTargets = append(seenTargets, r.Header.Get(protocol.HeaderTargetActor))
		seenSids = append(seenSids, r.Header.Get(protocol.HeaderSessionID))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok:" + r.Header.Get(protocol.HeaderTargetActor)))
	}))
	defer aterouter.Close()

	ateapi := newFakeSubstrate(0, 5*time.Millisecond)
	ateapiSrv := httptest.NewServer(ateapi)
	defer ateapiSrv.Close()

	inference := &fakeInferenceRouter{}
	inferenceSrv := httptest.NewServer(inference)
	defer inferenceSrv.Close()

	orch, err := New(Config{
		AterouterURL:       aterouter.URL,
		AteAPIURL:          ateapiSrv.URL,
		InferenceRouterURL: inferenceSrv.URL,
		OptimizeEnabled:    true,
		IdleTimeout:        10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer orch.Close()

	// Pre-bind a suspended actor on an explicit session to verify a zero-X-Session-Id
	// drop-in request still finds the actor's session and invokes ResumeActor.
	suspendedRef := protocol.ActorRef{Atespace: "team-b", Actor: "actor-2"}
	ateapi.setActor(suspendedRef, protocol.ActorRoleToolExecutor, protocol.ActorStateSuspended)
	if err := orch.BindSession("sess-bound", suspendedRef, protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("BindSession: %v", err)
	}
	orch.mu.Lock()
	orch.sessions["sess-bound"].actorState = protocol.ActorStateSuspended
	orch.mu.Unlock()

	orchSrv := httptest.NewServer(orch.Handler())
	defer orchSrv.Close()

	// 1. Ate-Target-Actor with :port suffix and NO X-Session-Id.
	req1, _ := http.NewRequest(http.MethodPost, orchSrv.URL+"/execute", strings.NewReader(`{"cmd":"ls"}`))
	req1.Header.Set(protocol.HeaderTargetActor, "team-a/actor-1:8080")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("req1: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK || string(body1) != "ok:team-a/actor-1" {
		t.Fatalf("req1 status=%d body=%q", resp1.StatusCode, body1)
	}
	if _, ok := orch.SessionInfo("team-a/actor-1"); !ok {
		t.Fatal("expected inferred session key team-a/actor-1 to be tracked")
	}

	// 2. Host subdomain fallback without Ate-Target-Actor or X-Session-Id wakes suspended bound actor.
	req2, _ := http.NewRequest(http.MethodGet, orchSrv.URL+"/status", nil)
	req2.Host = "actor-2.team-b.actor.local"
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("req2: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || string(body2) != "ok:team-b/actor-2" {
		t.Fatalf("req2 status=%d body=%q", resp2.StatusCode, body2)
	}
	_, resumes, _ := ateapi.counts()
	if resumes != 1 || ateapi.actorState("team-b/actor-2") != protocol.ActorStateRunning {
		t.Fatalf("expected Host-resolved drop-in request to resume suspended actor, resumes=%d state=%q",
			resumes, ateapi.actorState("team-b/actor-2"))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenTargets) != 2 || seenTargets[0] != "team-a/actor-1" || seenTargets[1] != "team-b/actor-2" {
		t.Fatalf("unexpected upstream targets: %v", seenTargets)
	}
	if seenSids[0] != "" || seenSids[1] != "" {
		t.Fatalf("proxy must not fabricate X-Session-Id upstream when absent, got %v", seenSids)
	}
}

func TestDropInProxyStreamsSSEWithoutBuffering(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	event1Received := make(chan struct{})
	aterouter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "flusher unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)

		_, _ = io.WriteString(w, "data: chunk-1\n\n")
		flusher.Flush()

		// Block until client proves it received chunk-1 before chunk-2 is written.
		select {
		case <-event1Received:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "data: chunk-2\n\n")
		flusher.Flush()
	}))
	defer aterouter.Close()

	orch, err := New(Config{
		AterouterURL:    aterouter.URL,
		OptimizeEnabled: false,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer orch.Close()

	orchSrv := httptest.NewServer(orch.ProxyHandler())
	defer orchSrv.Close()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, orchSrv.URL+"/v1alpha/events", nil)
	req.Header.Set(protocol.HeaderTargetActor, "prod/stream-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET SSE: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	reader := bufio.NewReader(resp.Body)
	line1, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read chunk-1: %v", err)
	}
	if line1 != "data: chunk-1\n" {
		t.Fatalf("first SSE line = %q, want %q", line1, "data: chunk-1\n")
	}
	// Release upstream to send chunk-2 only after chunk-1 was delivered unbuffered.
	close(event1Received)

	// Drain blank separator line then read chunk-2.
	_, _ = reader.ReadString('\n')
	line2, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read chunk-2: %v", err)
	}
	if line2 != "data: chunk-2\n" {
		t.Fatalf("second SSE line = %q, want %q", line2, "data: chunk-2\n")
	}
}

func TestDropInProxyHTTPConnectWakeupAndBidirectionalTunnel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		mu             sync.Mutex
		gotConnectHost string
		gotTargetActor string
	)
	tunnelEntered := make(chan struct{})

	// Mock atenet-router CONNECT listener: validates Ate-Target-Actor and echoes
	// every received line prefixed with "echo:".
	upstreamLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen upstream: %v", err)
	}
	defer upstreamLis.Close()

	go func() {
		for {
			conn, err := upstreamLis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				if req.Method != http.MethodConnect {
					_, _ = io.WriteString(c, "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
					return
				}
				mu.Lock()
				gotConnectHost = req.Host
				gotTargetActor = req.Header.Get(protocol.HeaderTargetActor)
				mu.Unlock()

				_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
				select {
				case <-tunnelEntered:
				default:
					close(tunnelEntered)
				}

				scanner := bufio.NewScanner(br)
				for scanner.Scan() {
					_, _ = io.WriteString(c, "echo:"+scanner.Text()+"\n")
				}
			}(conn)
		}
	}()

	ateapi := newFakeSubstrate(0, 10*time.Millisecond)
	ateapiSrv := httptest.NewServer(ateapi)
	defer ateapiSrv.Close()

	ref := protocol.ActorRef{Atespace: "prod", Actor: "tunnel-1"}
	ateapi.setActor(ref, protocol.ActorRoleToolExecutor, protocol.ActorStateSuspended)

	orch, err := New(Config{
		AterouterURL:    "http://" + upstreamLis.Addr().String(),
		AteAPIURL:       ateapiSrv.URL,
		OptimizeEnabled: true,
		IdleTimeout:     10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer orch.Close()

	if err := orch.BindSession("sess-connect", ref, protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("BindSession: %v", err)
	}
	orch.mu.Lock()
	orch.sessions["sess-connect"].actorState = protocol.ActorStateSuspended
	orch.mu.Unlock()

	orchSrv := httptest.NewServer(orch.Handler())
	defer orchSrv.Close()

	// Dial orchestrator directly over TCP and issue an HTTP/1.1 CONNECT request
	// using Host subdomain addressing (no Ate-Target-Actor header) and X-Session-Id.
	conn, err := net.DialTimeout("tcp", orchSrv.Listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial orchestrator: %v", err)
	}
	defer conn.Close()

	connectReq := "CONNECT tunnel-1.prod.actor.local:9090 HTTP/1.1\r\n" +
		"Host: tunnel-1.prod.actor.local:9090\r\n" +
		"X-Session-Id: sess-connect\r\n\r\n"
	if _, err := io.WriteString(conn, connectReq); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read CONNECT response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status = %d, want 200", resp.StatusCode)
	}

	<-tunnelEntered

	// Verify suspended actor was woken via ResumeActor and inFlightTools stays 1 while open.
	_, resumes, _ := ateapi.counts()
	if resumes != 1 || ateapi.actorState(ref.String()) != protocol.ActorStateRunning {
		t.Fatalf("expected ResumeActor before CONNECT tunnel, resumes=%d state=%q",
			resumes, ateapi.actorState(ref.String()))
	}
	snapOpen, ok := orch.SessionInfo("sess-connect")
	if !ok || snapOpen.InFlightTools != 1 {
		t.Fatalf("expected InFlightTools=1 while CONNECT tunnel open, got %+v", snapOpen)
	}

	// Verify bidirectional byte piping across the established tunnel.
	for _, msg := range []string{"hello-actor", "second-frame"} {
		if _, err := io.WriteString(conn, msg+"\n"); err != nil {
			t.Fatalf("write tunnel %q: %v", msg, err)
		}
		got, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read tunnel %q: %v", msg, err)
		}
		if got != "echo:"+msg+"\n" {
			t.Fatalf("tunnel echo = %q, want %q", got, "echo:"+msg+"\n")
		}
	}

	// Close tunnel and verify InFlightTools returns to 0 cleanly.
	_ = conn.Close()
	waitUntil(t, 2*time.Second, "CONNECT tunnel inFlightTools release", func() bool {
		snap, ok := orch.SessionInfo("sess-connect")
		return ok && snap.InFlightTools == 0
	})

	mu.Lock()
	defer mu.Unlock()
	if gotConnectHost != "tunnel-1.prod.actor.local:9090" {
		t.Fatalf("upstream CONNECT host = %q, want tunnel-1.prod.actor.local:9090", gotConnectHost)
	}
	if gotTargetActor != "prod/tunnel-1" {
		t.Fatalf("upstream CONNECT Ate-Target-Actor = %q, want prod/tunnel-1", gotTargetActor)
	}
}

func TestProxyHandlerZeroCollisionWithActorHealthz(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	aterouter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"source":"actor","path":"`+r.URL.Path+`","target":"`+r.Header.Get(protocol.HeaderTargetActor)+`"}`)
	}))
	defer aterouter.Close()

	orch, err := New(Config{
		AterouterURL:    aterouter.URL,
		OptimizeEnabled: false,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer orch.Close()

	proxySrv := httptest.NewServer(orch.ProxyHandler())
	defer proxySrv.Close()
	adminSrv := httptest.NewServer(orch.AdminHandler())
	defer adminSrv.Close()

	// Proxy server forwards /healthz directly to the actor without colliding with orchestrator /healthz.
	req, _ := http.NewRequest(http.MethodGet, proxySrv.URL+"/healthz", nil)
	req.Header.Set(protocol.HeaderTargetActor, "prod/web-1")
	pResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy GET /healthz: %v", err)
	}
	pBody, _ := io.ReadAll(pResp.Body)
	pResp.Body.Close()
	if pResp.StatusCode != http.StatusOK || !strings.Contains(string(pBody), `"source":"actor"`) {
		t.Fatalf("proxy /healthz = %d %q, want actor response", pResp.StatusCode, pBody)
	}

	// Admin server serves orchestrator's own /healthz and /v1alpha/metrics.
	aResp, err := http.Get(adminSrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("admin GET /healthz: %v", err)
	}
	aBody, _ := io.ReadAll(aResp.Body)
	aResp.Body.Close()
	if aResp.StatusCode != http.StatusOK || !strings.Contains(string(aBody), `"ok":true`) {
		t.Fatalf("admin /healthz = %d %q, want orchestrator healthz", aResp.StatusCode, aBody)
	}
}

func TestDropInProxyHTTPConnectPipelinedBytesPortPrecedenceAndResetTeardown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		mu             sync.Mutex
		gotConnectHost string
		gotTargetActor string
	)
	triggerReset := make(chan struct{})

	upstreamLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen upstream: %v", err)
	}
	defer upstreamLis.Close()

	go func() {
		for {
			conn, err := upstreamLis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				mu.Lock()
				gotConnectHost = req.Host
				gotTargetActor = req.Header.Get(protocol.HeaderTargetActor)
				mu.Unlock()

				if req.Header.Get("X-Mode") == "reset" {
					_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
					select {
					case <-triggerReset:
					case <-ctx.Done():
						return
					}
					if tcpConn, ok := c.(*net.TCPConn); ok {
						_ = tcpConn.SetLinger(0)
					}
					return
				}

				// Write 200 response AND server-first banner in a single write so upReader buffers it.
				_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\nserver-banner\n")
				line, err := br.ReadString('\n')
				if err != nil {
					return
				}
				_, _ = io.WriteString(c, "got:"+line)
			}(conn)
		}
	}()

	orch, err := New(Config{
		AterouterURL:    "http://" + upstreamLis.Addr().String(),
		OptimizeEnabled: false,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := orch.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer orch.Close()

	orchSrv := httptest.NewServer(orch.ProxyHandler())
	defer orchSrv.Close()

	t.Run("preserves pipelined client and server-first buffered bytes and header port", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", orchSrv.Listener.Addr().String(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial orchestrator: %v", err)
		}
		defer conn.Close()

		// Send CONNECT headers AND pipelined client payload in one write so Hijack's
		// clientBuf.Reader buffers "pipelined-client\n". Also supply explicit :9090 in
		// Ate-Target-Actor overriding :80 in CONNECT host.
		reqAndPayload := "CONNECT tunnel-2:80 HTTP/1.1\r\n" +
			"Host: tunnel-2:80\r\n" +
			"Ate-Target-Actor: prod/tunnel-2:9090\r\n\r\n" +
			"pipelined-client\n"
		if _, err := io.WriteString(conn, reqAndPayload); err != nil {
			t.Fatalf("write pipelined CONNECT: %v", err)
		}

		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			t.Fatalf("read CONNECT response: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("CONNECT status = %d, want 200", resp.StatusCode)
		}

		banner, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read server-first banner: %v", err)
		}
		if banner != "server-banner\n" {
			t.Fatalf("server banner = %q, want %q", banner, "server-banner\n")
		}

		echo, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read pipelined echo: %v", err)
		}
		if echo != "got:pipelined-client\n" {
			t.Fatalf("pipelined echo = %q, want %q", echo, "got:pipelined-client\n")
		}

		mu.Lock()
		h, target := gotConnectHost, gotTargetActor
		mu.Unlock()
		if h != "tunnel-2:9090" {
			t.Fatalf("upstream CONNECT host = %q, want tunnel-2:9090", h)
		}
		if target != "prod/tunnel-2" {
			t.Fatalf("upstream Ate-Target-Actor = %q, want prod/tunnel-2", target)
		}
	})

	t.Run("upstream TCP reset tears down idle client tunnel and releases InFlightTools", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", orchSrv.Listener.Addr().String(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial orchestrator: %v", err)
		}
		defer conn.Close()

		connectReq := "CONNECT tunnel-reset:9090 HTTP/1.1\r\n" +
			"Host: tunnel-reset:9090\r\n" +
			"Ate-Target-Actor: prod/tunnel-reset\r\n" +
			"X-Session-Id: sess-reset\r\n" +
			"X-Mode: reset\r\n\r\n"
		if _, err := io.WriteString(conn, connectReq); err != nil {
			t.Fatalf("write CONNECT: %v", err)
		}
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			t.Fatalf("read CONNECT response: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("CONNECT status = %d, want 200", resp.StatusCode)
		}

		// Trigger upstream TCP RST only after client received 200, while keeping
		// client conn open and idle; upstream reset alone must unblock both proxy
		// goroutines and release InFlightTools back to 0.
		close(triggerReset)
		waitUntil(t, 2*time.Second, "InFlightTools released after upstream reset", func() bool {
			snap, ok := orch.SessionInfo("sess-reset")
			return ok && snap.InFlightTools == 0
		})
	})

	t.Run("resolveConnectAuthority handles bracketed IPv6 without double brackets", func(t *testing.T) {
		req := &http.Request{Method: http.MethodConnect, Host: "[::1]"}
		got := resolveConnectAuthority(req, protocol.TargetActor{
			Ref:  protocol.ActorRef{Atespace: "prod", Actor: "v6-1"},
			Port: 9090,
		})
		if got != "[::1]:9090" {
			t.Fatalf("resolveConnectAuthority([::1], 9090) = %q, want [::1]:9090", got)
		}
	})
}
