// Package orchestrator implements substrate-llm-orchestrator:
// an HTTP reverse proxy in front of atenet-router, a pure-Go ZMQ SUB consumer
// of llm-d session.events, and the central session lifecycle state inferrer
// keeping both inference (llm-d) and Agent Substrate (ateapi) planes in sync.
package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/clock"
	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

// Config configures substrate-llm-orchestrator.
type Config struct {
	AterouterURL    string
	AteAPIURL       string
	LLMDRouterURL   string
	ZMQPubAddr      string
	OptimizeEnabled bool
	TimeScale       float64
	BreakEvenTTFTMs float64
	StopGraceWindow time.Duration
	IdleTimeout     time.Duration
	IdleSweepEvery  time.Duration
	HTTPClient      *http.Client
}

func (c Config) withDefaults() (Config, error) {
	if strings.TrimSpace(c.AterouterURL) == "" {
		return Config{}, errors.New("orchestrator: AterouterURL is required")
	}
	c.AterouterURL = strings.TrimRight(c.AterouterURL, "/")
	if strings.TrimSpace(c.AteAPIURL) == "" {
		c.AteAPIURL = c.AterouterURL
	}
	c.AteAPIURL = strings.TrimRight(c.AteAPIURL, "/")
	c.LLMDRouterURL = strings.TrimRight(strings.TrimSpace(c.LLMDRouterURL), "/")

	if c.TimeScale == 0 {
		c.TimeScale = 1.0
	}
	if c.TimeScale < 0 {
		return Config{}, fmt.Errorf("orchestrator: invalid TimeScale %v", c.TimeScale)
	}
	if c.BreakEvenTTFTMs == 0 {
		c.BreakEvenTTFTMs = 1000.0
	}
	if c.StopGraceWindow == 0 {
		c.StopGraceWindow = 2 * time.Second
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = 10 * time.Minute
	}
	if c.HTTPClient == nil {
		c.HTTPClient = &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 128,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
	return c, nil
}

// Metrics summarizes orchestrator proxy, ZMQ signal, and lifecycle inferrer activity.
type Metrics struct {
	ZMQEventsReceived int64 `json:"zmq_events_received"`
	PrewarmTriggers   int64 `json:"prewarm_triggers"`
	TTFTSuspends      int64 `json:"ttft_suspends"`
	StopGraceSuspends int64 `json:"stop_grace_suspends"`
	IdleTransitions   int64 `json:"idle_transitions"`
	StateUpdatesSent  int64 `json:"state_updates_sent"`
	ToolsProxied      int64 `json:"tools_proxied"`
	SessionsTracked   int   `json:"sessions_tracked"`
}

// SessionSnapshot is a read-only view of a tracked session for inspection and tests.
type SessionSnapshot struct {
	SessionID        string                `json:"session_id"`
	ActorID          string                `json:"actor_id"`
	ActorRole        protocol.ActorRole    `json:"actor_role"`
	State            protocol.SessionState `json:"state"`
	ActorState       protocol.ActorState   `json:"actor_state"`
	InFlightLLM      int                   `json:"in_flight_llm"`
	InFlightTools    int                   `json:"in_flight_tools"`
	LastLLMActivity  time.Time             `json:"last_llm_activity"`
	LastToolActivity time.Time             `json:"last_tool_activity"`
}

type sessionRecord struct {
	sessionID        string
	actorRef         protocol.ActorRef
	actorRole        protocol.ActorRole
	state            protocol.SessionState
	actorState       protocol.ActorState
	inFlightLLM      int
	inFlightTools    int
	lastLLMActivity  time.Time
	lastToolActivity time.Time
	epoch            uint64
	stopGraceTimer   *time.Timer
	actNotifyCancel  context.CancelFunc
	prewarmDone      chan struct{}
	suspendDone      chan struct{}
}

// Orchestrator implements substrate-llm-orchestrator.
type Orchestrator struct {
	cfg   Config
	clock clock.VirtualClock

	mu                sync.Mutex
	closed            bool
	sessions          map[string]*sessionRecord
	zmqEventsReceived int64
	prewarmTriggers   int64
	ttftSuspends      int64
	stopGraceSuspends int64
	idleTransitions   int64
	stateUpdatesSent  int64
	toolsProxied      int64

	runCtx    context.Context
	runCancel context.CancelFunc
	wg        sync.WaitGroup
	subReady  chan struct{}
	mux       *http.ServeMux
}

// New validates cfg and creates an Orchestrator. Call Start(ctx) to launch the
// ZMQ subscriber and central idle-timeout inferrer.
func New(cfg Config) (*Orchestrator, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	clk, err := clock.NewVirtualClock(cfg.TimeScale)
	if err != nil {
		return nil, err
	}
	o := &Orchestrator{
		cfg:      cfg,
		clock:    clk,
		sessions: make(map[string]*sessionRecord),
		subReady: make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", o.handleHealthz)
	mux.HandleFunc("/v1alpha/tools/exec", o.handleToolExecProxy)
	mux.HandleFunc("/v1alpha/sessions/", o.handleSessionControl)
	mux.HandleFunc("/v1alpha/metrics", o.handleMetrics)
	o.mux = mux
	return o, nil
}

// Start launches the ZMQ SUB loop and the periodic central idle inferrer when
// OptimizeEnabled is true.
func (o *Orchestrator) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		cancel()
		return errors.New("orchestrator: already closed")
	}
	o.runCtx = runCtx
	o.runCancel = cancel

	if !o.cfg.OptimizeEnabled {
		o.mu.Unlock()
		close(o.subReady)
		return nil
	}

	if o.cfg.ZMQPubAddr != "" {
		o.wg.Add(1)
		go o.runZMQSubscriber(runCtx)
	} else {
		close(o.subReady)
	}

	if o.cfg.IdleTimeout > 0 {
		o.wg.Add(1)
		go o.runIdleInferrer(runCtx)
	}
	o.mu.Unlock()
	return nil
}

// WaitReady blocks until the ZMQ SUB socket has connected and subscribed.
func (o *Orchestrator) WaitReady(ctx context.Context) error {
	select {
	case <-o.subReady:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close cancels timers and stops background goroutines cleanly.
func (o *Orchestrator) Close() {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return
	}
	o.closed = true
	cancel := o.runCancel
	o.runCancel = nil
	for _, s := range o.sessions {
		s.epoch++
		o.cancelSessionTimersLocked(s)
	}
	o.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	o.wg.Wait()
}

// ServeHTTP dispatches HTTP requests to the Orchestrator.
func (o *Orchestrator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mux.ServeHTTP(w, r)
}

// Metrics returns a snapshot of orchestrator operational counters.
func (o *Orchestrator) Metrics() Metrics {
	o.mu.Lock()
	defer o.mu.Unlock()
	return Metrics{
		ZMQEventsReceived: o.zmqEventsReceived,
		PrewarmTriggers:   o.prewarmTriggers,
		TTFTSuspends:      o.ttftSuspends,
		StopGraceSuspends: o.stopGraceSuspends,
		IdleTransitions:   o.idleTransitions,
		StateUpdatesSent:  o.stateUpdatesSent,
		ToolsProxied:      o.toolsProxied,
		SessionsTracked:   len(o.sessions),
	}
}

// SessionInfo returns a snapshot of sessionID's inferred state and binding.
func (o *Orchestrator) SessionInfo(sessionID string) (SessionSnapshot, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, ok := o.sessions[sessionID]
	if !ok {
		return SessionSnapshot{}, false
	}
	return SessionSnapshot{
		SessionID:        s.sessionID,
		ActorID:          s.actorRef.String(),
		ActorRole:        s.actorRole,
		State:            s.state,
		ActorState:       s.actorState,
		InFlightLLM:      s.inFlightLLM,
		InFlightTools:    s.inFlightTools,
		LastLLMActivity:  s.lastLLMActivity,
		LastToolActivity: s.lastToolActivity,
	}, true
}

func (o *Orchestrator) getOrCreateSessionLocked(sessionID string, now time.Time) *sessionRecord {
	s, ok := o.sessions[sessionID]
	if !ok {
		s = &sessionRecord{
			sessionID:        sessionID,
			state:            protocol.SessionStateNew,
			actorState:       protocol.ActorStateRunning,
			lastLLMActivity:  now,
			lastToolActivity: now,
		}
		o.sessions[sessionID] = s
	}
	return s
}

func (o *Orchestrator) cancelStopGraceLocked(s *sessionRecord) {
	if s.stopGraceTimer != nil {
		s.stopGraceTimer.Stop()
		s.stopGraceTimer = nil
	}
}

func (o *Orchestrator) cancelSessionTimersLocked(s *sessionRecord) {
	o.cancelStopGraceLocked(s)
	if s.actNotifyCancel != nil {
		s.actNotifyCancel()
		s.actNotifyCancel = nil
	}
}

// BindSession records the authoritative X-Session-Id <-> (actor_id, actor_role)
// mapping directly.
func (o *Orchestrator) BindSession(sessionID string, ref protocol.ActorRef, role protocol.ActorRole) error {
	if strings.TrimSpace(sessionID) == "" {
		return errors.New("orchestrator: empty session_id")
	}
	if ref.Atespace == "" || ref.Actor == "" {
		return errors.New("orchestrator: invalid empty actor reference")
	}
	if !role.Valid() {
		return fmt.Errorf("orchestrator: invalid actor_role %q", role)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	s := o.getOrCreateSessionLocked(sessionID, now)
	s.actorRef = ref
	s.actorRole = role
	return nil
}

func (o *Orchestrator) runZMQSubscriber(ctx context.Context) {
	defer o.wg.Done()
	readyOnce := sync.Once{}
	markReady := func() {
		readyOnce.Do(func() { close(o.subReady) })
	}
	defer markReady()

	for {
		if ctx.Err() != nil {
			return
		}
		o.runSingleSubLoop(ctx, markReady)
		select {
		case <-ctx.Done():
			return
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (o *Orchestrator) runSingleSubLoop(ctx context.Context, markReady func()) {
	// Keep autoReconnect disabled (default false) to avoid zmq4 reconnect races.
	sub := zmq4.NewSub(ctx)
	defer sub.Close()

	if err := sub.Dial(o.cfg.ZMQPubAddr); err != nil {
		return
	}
	if err := sub.SetOption(zmq4.OptionSubscribe, protocol.ZMQTopicSessionEvents); err != nil {
		return
	}
	markReady()

	for {
		msg, err := sub.Recv()
		if err != nil {
			return
		}
		if len(msg.Frames) < 2 || string(msg.Frames[0]) != protocol.ZMQTopicSessionEvents {
			continue
		}
		var ev protocol.SessionEvent
		if err := json.Unmarshal(msg.Frames[1], &ev); err != nil {
			continue
		}
		if err := ev.Validate(); err != nil {
			continue
		}
		o.handleSessionEvent(ctx, ev)
	}
}

func (o *Orchestrator) handleSessionEvent(ctx context.Context, ev protocol.SessionEvent) {
	now := time.Now()
	o.mu.Lock()
	o.zmqEventsReceived++
	s := o.getOrCreateSessionLocked(ev.SessionID, now)
	if s.state.IsTerminal() {
		o.mu.Unlock()
		return
	}

	switch ev.EventType {
	case protocol.EventRequestAdmitted:
		o.cancelSessionTimersLocked(s)
		s.epoch++
		s.inFlightLLM++
		s.lastLLMActivity = now
		s.state = protocol.SessionStateRunning

		shouldSuspend := !o.closed &&
			o.cfg.OptimizeEnabled &&
			s.actorRole == protocol.ActorRoleToolExecutor &&
			s.actorRef.String() != "" &&
			ev.EstimatedTTFTMs > o.cfg.BreakEvenTTFTMs &&
			s.inFlightTools == 0 &&
			s.actorState == protocol.ActorStateRunning &&
			s.prewarmDone == nil &&
			s.suspendDone == nil

		if shouldSuspend {
			done := make(chan struct{})
			s.suspendDone = done
			actorID := s.actorRef.String()
			o.wg.Add(1)
			o.mu.Unlock()
			go func() {
				defer o.wg.Done()
				o.executeSuspend(ctx, s, actorID, done, false)
			}()
			return
		}
		o.mu.Unlock()

	case protocol.EventToolCallDetected:
		o.cancelStopGraceLocked(s)
		s.epoch++
		s.lastLLMActivity = now
		s.state = protocol.SessionStateActing

		shouldPrewarm := !o.closed &&
			o.cfg.OptimizeEnabled &&
			s.actorRole == protocol.ActorRoleToolExecutor &&
			s.actorRef.String() != "" &&
			(s.actorState != protocol.ActorStateRunning || s.suspendDone != nil)

		if shouldPrewarm && s.prewarmDone == nil {
			done := make(chan struct{})
			s.prewarmDone = done
			waitSuspend := s.suspendDone
			actorID := s.actorRef.String()
			o.prewarmTriggers++
			o.wg.Add(1)
			o.mu.Unlock()

			go func() {
				defer o.wg.Done()
				o.executePrewarm(ctx, s, actorID, waitSuspend, done)
			}()
			return
		}
		o.mu.Unlock()

	case protocol.EventTurnCompleted:
		if s.inFlightLLM > 0 {
			s.inFlightLLM--
		}
		s.lastLLMActivity = now

		if !o.closed &&
			o.cfg.OptimizeEnabled &&
			ev.FinishReason == "stop" &&
			s.inFlightLLM == 0 &&
			s.inFlightTools == 0 &&
			s.actorRole == protocol.ActorRoleToolExecutor &&
			s.actorRef.String() != "" &&
			s.actorState == protocol.ActorStateRunning &&
			s.prewarmDone == nil &&
			s.suspendDone == nil {
			o.cancelStopGraceLocked(s)
			curEpoch := s.epoch
			actorID := s.actorRef.String()
			wallGrace := o.clock.WallDuration(o.cfg.StopGraceWindow)
			s.stopGraceTimer = time.AfterFunc(wallGrace, func() {
				o.mu.Lock()
				if o.closed || s.epoch != curEpoch || s.inFlightLLM > 0 || s.inFlightTools > 0 ||
					s.state.IsTerminal() || s.actorState != protocol.ActorStateRunning ||
					s.prewarmDone != nil || s.suspendDone != nil {
					o.mu.Unlock()
					return
				}
				done := make(chan struct{})
				s.suspendDone = done
				s.stopGraceTimer = nil
				runCtx := o.runCtx
				o.wg.Add(1)
				o.mu.Unlock()
				defer o.wg.Done()
				if runCtx == nil {
					runCtx = context.Background()
				}
				o.executeSuspend(runCtx, s, actorID, done, true)
			})
		}
		o.mu.Unlock()

	default:
		o.mu.Unlock()
	}
}

func (o *Orchestrator) executeSuspend(
	ctx context.Context,
	s *sessionRecord,
	actorID string,
	done chan struct{},
	isStopGrace bool,
) {
	err := o.callAteSuspend(ctx, actorID)

	o.mu.Lock()
	// Every ResumeActor and DeleteActor path in Orchestrator waits on s.suspendDone
	// before calling ateapi, so if callAteSuspend succeeded and the session is not
	// deleted, the remote actor is physically SUSPENDED regardless of session epoch
	// changes while the RPC was in flight.
	if err == nil && !s.state.IsTerminal() {
		s.actorState = protocol.ActorStateSuspended
		if isStopGrace {
			o.stopGraceSuspends++
		} else {
			o.ttftSuspends++
		}
	}
	if s.suspendDone == done {
		s.suspendDone = nil
	}
	o.mu.Unlock()
	close(done)
}

func (o *Orchestrator) executePrewarm(
	ctx context.Context,
	s *sessionRecord,
	actorID string,
	waitSuspend chan struct{},
	done chan struct{},
) {
	defer func() {
		o.mu.Lock()
		if s.prewarmDone == done {
			s.prewarmDone = nil
		}
		o.mu.Unlock()
		close(done)
	}()

	// Linearize behind any in-flight TTFT or grace SuspendActor so a late suspend
	// never overwrites this Token-1 pre-warm.
	if waitSuspend != nil {
		select {
		case <-waitSuspend:
		case <-ctx.Done():
			return
		}
	}

	if err := o.callAteResume(ctx, actorID); err != nil {
		return
	}
	o.mu.Lock()
	if !s.state.IsTerminal() {
		s.actorState = protocol.ActorStateRunning
	}
	o.mu.Unlock()
}

func (o *Orchestrator) runIdleInferrer(ctx context.Context) {
	defer o.wg.Done()
	sweepVirtual := o.cfg.IdleSweepEvery
	if sweepVirtual <= 0 {
		sweepVirtual = o.cfg.IdleTimeout / 20
		if sweepVirtual < time.Second {
			sweepVirtual = time.Second
		}
	}
	wallInterval := o.clock.WallDuration(sweepVirtual)
	if wallInterval < 2*time.Millisecond {
		wallInterval = 2 * time.Millisecond
	}

	ticker := time.NewTicker(wallInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.sweepIdleSessions(ctx)
		}
	}
}

type idleCandidate struct {
	sessionID string
	actorID   string
	actorRole protocol.ActorRole
	needSusp  bool
	rec       *sessionRecord
	suspendCh chan struct{}
	idleEpoch uint64
}

func (o *Orchestrator) sweepIdleSessions(ctx context.Context) {
	now := time.Now()
	var candidates []idleCandidate

	o.mu.Lock()
	for _, s := range o.sessions {
		if s.state == protocol.SessionStateIdle ||
			s.state == protocol.SessionStateSuspended ||
			s.state == protocol.SessionStateArchived ||
			s.state == protocol.SessionStateDeleted {
			continue
		}
		if s.inFlightLLM > 0 || s.inFlightTools > 0 {
			continue
		}
		lastAct := s.lastLLMActivity
		if s.lastToolActivity.After(lastAct) {
			lastAct = s.lastToolActivity
		}
		if o.clock.VirtualDuration(now.Sub(lastAct)) < o.cfg.IdleTimeout {
			continue
		}

		o.cancelSessionTimersLocked(s)
		s.epoch++
		s.state = protocol.SessionStateIdle
		o.idleTransitions++

		cand := idleCandidate{
			sessionID: s.sessionID,
			actorID:   s.actorRef.String(),
			actorRole: s.actorRole,
			rec:       s,
			idleEpoch: s.epoch,
		}
		if cand.actorID != "" &&
			s.actorState != protocol.ActorStateSuspended &&
			s.actorState != protocol.ActorStateDeleted &&
			s.prewarmDone == nil &&
			s.suspendDone == nil {
			cand.needSusp = true
			cand.suspendCh = make(chan struct{})
			s.suspendDone = cand.suspendCh
		}
		candidates = append(candidates, cand)
	}
	o.mu.Unlock()

	// Notify both planes consistently: Substrate (SuspendActor) and llm-d (IDLE).
	for _, c := range candidates {
		if c.needSusp {
			err := o.callAteSuspend(ctx, c.actorID)
			o.mu.Lock()
			if err == nil && !c.rec.state.IsTerminal() {
				c.rec.actorState = protocol.ActorStateSuspended
			}
			if c.rec.suspendDone == c.suspendCh {
				c.rec.suspendDone = nil
			}
			o.mu.Unlock()
			close(c.suspendCh)
		}

		if o.cfg.LLMDRouterURL != "" {
			o.mu.Lock()
			stillIdle := c.rec.epoch == c.idleEpoch && c.rec.state == protocol.SessionStateIdle
			o.mu.Unlock()
			if stillIdle {
				_ = o.notifyRouterSessionState(ctx, c.sessionID, protocol.SessionStateUpdateRequest{
					State:     protocol.SessionStateIdle,
					ActorID:   c.actorID,
					ActorRole: c.actorRole,
					Source:    "central-idle-inferrer",
				})
			}
		}
	}
}

func (o *Orchestrator) handleSessionControl(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/v1alpha/sessions/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || strings.TrimSpace(parts[0]) == "" {
		http.Error(w, "missing session id", http.StatusBadRequest)
		return
	}
	sessionID := strings.TrimSpace(parts[0])

	if len(parts) == 2 && parts[1] == "bind" {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req protocol.BindSessionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, fmt.Sprintf("invalid bind JSON: %v", err), http.StatusBadRequest)
			return
		}
		if err := req.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ref, _ := protocol.ParseTargetActor(req.ActorID)
		if err := o.BindSession(sessionID, ref, req.ActorRole); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"session_id": sessionID,
			"actor_id":   ref.String(),
			"actor_role": req.ActorRole,
		})
		return
	}

	if len(parts) == 1 && r.Method == http.MethodGet {
		snap, ok := o.SessionInfo(sessionID)
		if !ok {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
		return
	}

	if len(parts) == 1 && r.Method == http.MethodDelete {
		o.mu.Lock()
		s := o.getOrCreateSessionLocked(sessionID, time.Now())
		o.cancelSessionTimersLocked(s)
		s.epoch++
		s.state = protocol.SessionStateDeleted
		actorID := s.actorRef.String()
		role := s.actorRole
		s.actorState = protocol.ActorStateDeleted
		waitSuspend := s.suspendDone
		waitPrewarm := s.prewarmDone
		o.mu.Unlock()

		if waitSuspend != nil {
			select {
			case <-waitSuspend:
			case <-r.Context().Done():
				http.Error(w, "delete canceled waiting for suspend", http.StatusRequestTimeout)
				return
			}
		}
		if waitPrewarm != nil {
			select {
			case <-waitPrewarm:
			case <-r.Context().Done():
				http.Error(w, "delete canceled waiting for prewarm", http.StatusRequestTimeout)
				return
			}
		}

		if actorID != "" {
			if err := o.callAteDelete(r.Context(), actorID); err != nil {
				http.Error(w, fmt.Sprintf("delete actor failed: %v", err), http.StatusBadGateway)
				return
			}
		}
		if o.cfg.OptimizeEnabled && o.cfg.LLMDRouterURL != "" {
			if err := o.notifyRouterSessionState(r.Context(), sessionID, protocol.SessionStateUpdateRequest{
				State:     protocol.SessionStateDeleted,
				ActorID:   actorID,
				ActorRole: role,
				Source:    "orchestrator-delete",
			}); err != nil {
				http.Error(w, fmt.Sprintf("notify router delete failed: %v", err), http.StatusBadGateway)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"session_id": sessionID,
			"state":      string(protocol.SessionStateDeleted),
		})
		return
	}

	http.Error(w, "not found", http.StatusNotFound)
}

func (o *Orchestrator) handleToolExecProxy(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	hdrs, err := protocol.ParseSessionHeaders(r.Header, true)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		http.Error(w, fmt.Sprintf("read body: %v", err), http.StatusBadRequest)
		return
	}
	var toolReq protocol.ToolExecRequest
	if err := json.Unmarshal(rawBody, &toolReq); err != nil {
		http.Error(w, fmt.Sprintf("invalid tool exec JSON: %v", err), http.StatusBadRequest)
		return
	}
	if err := toolReq.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	now := time.Now()
	actorID := hdrs.TargetActor.String()

	o.mu.Lock()
	s := o.getOrCreateSessionLocked(hdrs.SessionID, now)
	if s.state.IsTerminal() {
		o.mu.Unlock()
		http.Error(w, "session is DELETED", http.StatusGone)
		return
	}
	o.cancelSessionTimersLocked(s)
	s.epoch++
	s.actorRef = hdrs.TargetActor
	s.actorRole = hdrs.ActorRole
	s.inFlightTools++
	s.lastToolActivity = now
	s.state = protocol.SessionStateActing
	waitSuspend := s.suspendDone
	o.toolsProxied++

	// 1. Notify llm-d of ACTING + workload duration hint asynchronously so
	//    inference-plane KV hints never add latency to the tool execution
	//    critical path. Canceled automatically if a subsequent LLM turn, IDLE
	//    sweep, or DELETE advances the session epoch.
	if o.cfg.OptimizeEnabled && o.cfg.LLMDRouterURL != "" && !o.closed {
		hintMs := 0.0
		if hdrs.HasToolHint {
			hintMs = hdrs.ToolDurationHintMs
		}
		notifyCtx := o.runCtx
		if notifyCtx == nil {
			notifyCtx = context.Background()
		}
		actCtx, actCancel := context.WithTimeout(notifyCtx, 5*time.Second)
		s.actNotifyCancel = actCancel
		upd := protocol.SessionStateUpdateRequest{
			State:              protocol.SessionStateActing,
			ToolDurationHintMs: hintMs,
			ToolName:           toolReq.ToolName,
			ActorID:            actorID,
			ActorRole:          hdrs.ActorRole,
			Source:             "orchestrator-tool-proxy",
		}
		o.wg.Add(1)
		go func(sessionID string, reqUpd protocol.SessionStateUpdateRequest) {
			defer o.wg.Done()
			defer actCancel()
			_ = o.notifyRouterSessionState(actCtx, sessionID, reqUpd)
		}(hdrs.SessionID, upd)
	}
	o.mu.Unlock()

	defer func() {
		o.mu.Lock()
		if s.inFlightTools > 0 {
			s.inFlightTools--
		}
		s.lastToolActivity = time.Now()
		o.mu.Unlock()
	}()

	orchWakeWaitMs := 0.0
	if o.cfg.OptimizeEnabled {
		// 2. Ensure actor is RUNNING: serialize behind any in-flight SuspendActor,
		//    join any in-flight Token-1 pre-warm (or concurrent tool resume), and
		//    issue ResumeActor if still suspended, measuring exact virtual wait.
		if waitSuspend != nil {
			wakeStart := time.Now()
			select {
			case <-waitSuspend:
				orchWakeWaitMs += o.clock.VirtualMs(time.Since(wakeStart))
			case <-r.Context().Done():
				http.Error(w, "canceled waiting for suspend", http.StatusRequestTimeout)
				return
			}
		}

		for {
			o.mu.Lock()
			if s.state.IsTerminal() {
				o.mu.Unlock()
				http.Error(w, "session is DELETED", http.StatusGone)
				return
			}
			if s.actorState == protocol.ActorStateRunning {
				o.mu.Unlock()
				break
			}
			if waitPrewarm := s.prewarmDone; waitPrewarm != nil {
				o.mu.Unlock()
				wakeStart := time.Now()
				select {
				case <-waitPrewarm:
					orchWakeWaitMs += o.clock.VirtualMs(time.Since(wakeStart))
				case <-r.Context().Done():
					http.Error(w, "canceled waiting for prewarm", http.StatusRequestTimeout)
					return
				}
				continue
			}
			resCh := make(chan struct{})
			s.prewarmDone = resCh
			o.mu.Unlock()

			wakeStart := time.Now()
			resumeErr := o.callAteResume(r.Context(), actorID)
			orchWakeWaitMs += o.clock.VirtualMs(time.Since(wakeStart))

			o.mu.Lock()
			if resumeErr == nil && !s.state.IsTerminal() {
				s.actorState = protocol.ActorStateRunning
			}
			if s.prewarmDone == resCh {
				s.prewarmDone = nil
			}
			o.mu.Unlock()
			close(resCh)

			if resumeErr != nil {
				http.Error(w, fmt.Sprintf("resume actor failed: %v", resumeErr), http.StatusBadGateway)
				return
			}
			break
		}
	}

	// 3. Reverse-proxy tool execution request to atenet-router.
	upReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, o.cfg.AterouterURL+r.URL.RequestURI(), bytes.NewReader(rawBody))
	if err != nil {
		http.Error(w, fmt.Sprintf("build aterouter request: %v", err), http.StatusInternalServerError)
		return
	}
	copyHeaders(upReq.Header, r.Header)
	upReq.Header.Set("Content-Type", "application/json")
	upReq.Header.Set(protocol.HeaderSessionID, hdrs.SessionID)
	upReq.Header.Set(protocol.HeaderTargetActor, actorID)
	upReq.Header.Set(protocol.HeaderActorRole, string(hdrs.ActorRole))

	upResp, err := o.cfg.HTTPClient.Do(upReq)
	if err != nil {
		http.Error(w, fmt.Sprintf("aterouter proxy error: %v", err), http.StatusBadGateway)
		return
	}
	defer upResp.Body.Close()

	if upResp.StatusCode < 300 {
		o.mu.Lock()
		if !s.state.IsTerminal() {
			s.actorState = protocol.ActorStateRunning
		}
		o.mu.Unlock()
	}

	copyHeaders(w.Header(), upResp.Header)
	w.Header().Set("X-Orchestrator-Wake-Wait-Ms", fmt.Sprintf("%.3f", orchWakeWaitMs))
	w.WriteHeader(upResp.StatusCode)
	_, _ = io.Copy(w, upResp.Body)
}

func (o *Orchestrator) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":       true,
		"optimize": o.cfg.OptimizeEnabled,
	})
}

func (o *Orchestrator) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(o.Metrics())
}

func (o *Orchestrator) notifyRouterSessionState(ctx context.Context, sessionID string, upd protocol.SessionStateUpdateRequest) error {
	payload, err := json.Marshal(upd)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("%s/v1alpha/sessions/%s/state", o.cfg.LLMDRouterURL, sessionID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(protocol.HeaderSessionID, sessionID)
	resp, err := o.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("orchestrator: llm-d state update status %d", resp.StatusCode)
	}
	o.mu.Lock()
	o.stateUpdatesSent++
	o.mu.Unlock()
	return nil
}

func (o *Orchestrator) callAteResume(ctx context.Context, actorID string) error {
	url := fmt.Sprintf("%s/v1alpha/actors/%s/resume", o.cfg.AteAPIURL, actorID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return err
	}
	resp, err := o.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("orchestrator: ateapi resume %s status %d", actorID, resp.StatusCode)
	}
	return nil
}

func (o *Orchestrator) callAteSuspend(ctx context.Context, actorID string) error {
	url := fmt.Sprintf("%s/v1alpha/actors/%s/suspend", o.cfg.AteAPIURL, actorID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return err
	}
	resp, err := o.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("orchestrator: ateapi suspend %s status %d", actorID, resp.StatusCode)
	}
	return nil
}

func (o *Orchestrator) callAteDelete(ctx context.Context, actorID string) error {
	url := fmt.Sprintf("%s/v1alpha/actors/%s", o.cfg.AteAPIURL, actorID)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	resp, err := o.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("orchestrator: ateapi delete %s status %d", actorID, resp.StatusCode)
	}
	return nil
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		switch http.CanonicalHeaderKey(k) {
		case "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
			"Te", "Trailers", "Transfer-Encoding", "Upgrade", "Content-Length":
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}
