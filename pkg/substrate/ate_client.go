package substrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

// ATEClientConfig configures a gRPC client to the Agent Substrate
// (go.ate.dev/substrate v1.0.0 Control service at api.ate-system.svc:443).
type ATEClientConfig struct {
	// Endpoint is the gRPC server target, for example "api.ate-system.svc:443".
	// When no scheme is provided, DialATEClient prefixes "dns:///" and enables
	// round_robin balancing across headless ate-api-server replicas.
	Endpoint string
	// ServerName is the TLS server name for certificate verification.
	// Defaults to the host component of Endpoint.
	ServerName string
	// CAFile is the PEM CA bundle (servicedns.podcert.ate.dev/identity).
	CAFile string
	// TokenFile is the projected Kubernetes ServiceAccount token file
	// (audience api.ate-system.svc), re-read on every RPC for automatic rotation.
	TokenFile string
	// DefaultAtespace is used by single-segment HTTP bridge paths when callers
	// omit the atespace prefix.
	DefaultAtespace string
	// DefaultTemplate is the ActorTemplate name used by CreateActor when no
	// per-request template is specified.
	DefaultTemplate string
	// SuspendMode controls SuspendActor durability. Defaults to
	// DURABILITY_MODE_SYNCHRONOUS so snapshots are guaranteed durable on return.
	SuspendMode ateapi.DurabilityMode
	// PreferredFidelity documents snapshot fidelity expected on the
	// template (defaults to SNAPSHOT_FIDELITY_MEMORY).
	PreferredFidelity ateapi.SnapshotFidelity
	// DialOptions appends optional extra gRPC dial options.
	DialOptions []grpc.DialOption
}

type tokenFilePerRPCCred string

func (f tokenFilePerRPCCred) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	raw, err := os.ReadFile(string(f))
	if err != nil {
		return nil, fmt.Errorf("substrate: read SA token %q: %w", string(f), err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return nil, fmt.Errorf("substrate: SA token file %q is empty", string(f))
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

func (tokenFilePerRPCCred) RequireTransportSecurity() bool { return true }

type trackedActor struct {
	ref   protocol.ActorRef
	role  protocol.ActorRole
	state protocol.ActorState
}

// ATEClient wraps the go.ate.dev/substrate v1.0.0 ControlClient, tracks
// created actors for guaranteed context.WithoutCancel cleanup on exit, and
// continuously integrates live actor active, resuming, and suspended seconds
// from gRPC transition timestamps.
type ATEClient struct {
	conn              *grpc.ClientConn
	ctrl              ateapi.ControlClient
	defaultAtespace   string
	defaultTemplate   string
	suspendMode       ateapi.DurabilityMode
	preferredFidelity ateapi.SnapshotFidelity

	mu                sync.Mutex
	actors            map[string]*trackedActor
	lastAccountUpdate time.Time
	actorActiveS      float64
	actorResumingS    float64
	actorSuspendedS   float64
	createCount       int64
	resumeCount       int64
	resumeCoalesced   int64
	suspendCount      int64
	suspendConflicts  int64
	deleteCount       int64
	wakeWaitMsTotal   float64
}

// DialATEClient connects to the Agent Substrate control plane over TLS gRPC
// with round-robin balancing and rotating per-RPC Bearer ServiceAccount tokens.
func DialATEClient(cfg ATEClientConfig) (*ATEClient, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		return nil, errors.New("substrate: ATEClientConfig.Endpoint is required")
	}
	caFile := strings.TrimSpace(cfg.CAFile)
	if caFile == "" {
		return nil, errors.New("substrate: ATEClientConfig.CAFile is required")
	}
	tokenFile := strings.TrimSpace(cfg.TokenFile)
	if tokenFile == "" {
		return nil, errors.New("substrate: ATEClientConfig.TokenFile is required")
	}
	// Fail hard at startup if the SA token mount is missing or empty.
	if _, err := tokenFilePerRPCCred(tokenFile).GetRequestMetadata(context.Background()); err != nil {
		return nil, err
	}

	serverName := strings.TrimSpace(cfg.ServerName)
	if serverName == "" {
		hostPart := endpoint
		if _, after, ok := strings.Cut(endpoint, ":///"); ok {
			hostPart = after
		}
		if h, _, err := net.SplitHostPort(hostPart); err == nil && h != "" {
			serverName = h
		} else {
			serverName = hostPart
		}
	}

	tlsCfg, err := ClientTLSConfig(caFile, serverName, nil)
	if err != nil {
		return nil, err
	}

	target := endpoint
	if !strings.Contains(target, "://") {
		target = "dns:///" + target
	}

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithPerRPCCredentials(tokenFilePerRPCCred(tokenFile)),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
	}
	dialOpts = append(dialOpts, cfg.DialOptions...)

	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("substrate: dial ateapi %q: %w", target, err)
	}
	client, err := NewATEClientWithControl(ateapi.NewControlClient(conn), cfg)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	client.conn = conn
	return client, nil
}

// NewATEClientWithControl constructs an ATEClient from an existing
// ateapi.ControlClient (useful for testing against in-process gRPC servers).
func NewATEClientWithControl(ctrl ateapi.ControlClient, cfg ATEClientConfig) (*ATEClient, error) {
	if ctrl == nil {
		return nil, errors.New("substrate: ControlClient must not be nil")
	}
	mode := cfg.SuspendMode
	if mode == ateapi.DurabilityMode_DURABILITY_MODE_UNSPECIFIED {
		mode = ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS
	}
	fidelity := cfg.PreferredFidelity
	if fidelity == ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		fidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}
	return &ATEClient{
		ctrl:              ctrl,
		defaultAtespace:   strings.TrimSpace(cfg.DefaultAtespace),
		defaultTemplate:   strings.TrimSpace(cfg.DefaultTemplate),
		suspendMode:       mode,
		preferredFidelity: fidelity,
		actors:            make(map[string]*trackedActor),
		lastAccountUpdate: time.Now(),
	}, nil
}

// Close closes the underlying gRPC ClientConn if created by DialATEClient.
func (c *ATEClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// PreferredFidelity returns the configured snapshot fidelity (default SNAPSHOT_FIDELITY_MEMORY).
func (c *ATEClient) PreferredFidelity() ateapi.SnapshotFidelity {
	return c.preferredFidelity
}

// SuspendMode returns the configured SuspendActor durability mode (default DURABILITY_MODE_SYNCHRONOUS).
func (c *ATEClient) SuspendMode() ateapi.DurabilityMode {
	return c.suspendMode
}

func validateActorRef(ref protocol.ActorRef) error {
	if strings.TrimSpace(ref.Atespace) == "" || strings.TrimSpace(ref.Actor) == "" {
		return errors.New("substrate: actor reference requires non-empty atespace and actor")
	}
	return nil
}

func toObjectRef(ref protocol.ActorRef) *ateapi.ObjectRef {
	return &ateapi.ObjectRef{
		Atespace: ref.Atespace,
		Name:     ref.Actor,
	}
}

// MapATEState converts a Substrate proto ActorState into the protocol.ActorState
// domain enum.
func MapATEState(s ateapi.ActorState) protocol.ActorState {
	switch s {
	case ateapi.ActorState_ACTOR_STATE_RUNNING:
		return protocol.ActorStateRunning
	case ateapi.ActorState_ACTOR_STATE_RESUMING:
		return protocol.ActorStateResuming
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		ateapi.ActorState_ACTOR_STATE_SUSPENDING,
		ateapi.ActorState_ACTOR_STATE_REVERTING:
		return protocol.ActorStateSuspended
	case ateapi.ActorState_ACTOR_STATE_DELETING:
		return protocol.ActorStateDeleted
	default:
		return protocol.ActorStateSuspended
	}
}

func (c *ATEClient) flushAccountingLocked(now time.Time) {
	if now.Before(c.lastAccountUpdate) {
		return
	}
	dtSec := now.Sub(c.lastAccountUpdate).Seconds()
	c.lastAccountUpdate = now
	if dtSec <= 0 {
		return
	}
	for _, rec := range c.actors {
		switch rec.state {
		case protocol.ActorStateRunning:
			c.actorActiveS += dtSec
		case protocol.ActorStateResuming:
			c.actorResumingS += dtSec
		case protocol.ActorStateSuspended:
			c.actorSuspendedS += dtSec
		}
	}
}

func (c *ATEClient) getOrTrackLocked(ref protocol.ActorRef, initial protocol.ActorState) *trackedActor {
	id := ref.String()
	rec, ok := c.actors[id]
	if !ok {
		rec = &trackedActor{
			ref:   ref,
			role:  protocol.ActorRoleToolExecutor,
			state: initial,
		}
		c.actors[id] = rec
	}
	return rec
}

// CreateActor invokes Control.CreateActor for ref using templateName (or
// DefaultTemplate when templateName is empty). Newly created Substrate actors
// start in ACTOR_STATE_SUSPENDED and are tracked for automatic cleanup.
func (c *ATEClient) CreateActor(ctx context.Context, ref protocol.ActorRef, templateName string) (*ateapi.Actor, error) {
	if err := validateActorRef(ref); err != nil {
		return nil, err
	}
	tmpl := strings.TrimSpace(templateName)
	if tmpl == "" {
		tmpl = c.defaultTemplate
	}
	if tmpl == "" {
		return nil, errors.New("substrate: CreateActor requires template name or DefaultTemplate")
	}

	req := &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{
				Atespace: ref.Atespace,
				Name:     ref.Actor,
			},
			ActorTemplate: &ateapi.ObjectRef{
				Atespace: ref.Atespace,
				Name:     tmpl,
			},
		},
	}
	out, err := c.ctrl.CreateActor(ctx, req)
	if err != nil {
		return nil, err
	}

	state := MapATEState(out.GetStatus().GetState())
	c.mu.Lock()
	now := time.Now()
	c.flushAccountingLocked(now)
	rec := c.getOrTrackLocked(ref, state)
	rec.state = state
	c.createCount++
	c.mu.Unlock()
	return out, nil
}

// GetActor invokes Control.GetActor and synchronizes local state accounting.
func (c *ATEClient) GetActor(ctx context.Context, ref protocol.ActorRef) (*ateapi.Actor, error) {
	if err := validateActorRef(ref); err != nil {
		return nil, err
	}
	out, err := c.ctrl.GetActor(ctx, &ateapi.GetActorRequest{Actor: toObjectRef(ref)})
	if err != nil {
		return nil, err
	}
	state := MapATEState(out.GetStatus().GetState())
	c.mu.Lock()
	now := time.Now()
	c.flushAccountingLocked(now)
	rec := c.getOrTrackLocked(ref, state)
	rec.state = state
	c.mu.Unlock()
	return out, nil
}

// ResumeActor invokes Control.ResumeActor, integrating exact resuming latency
// into ActorResumingS and ToolWakeWaitMsTotal from RPC timestamps.
func (c *ATEClient) ResumeActor(ctx context.Context, ref protocol.ActorRef) (*ateapi.ResumeActorResponse, error) {
	if err := validateActorRef(ref); err != nil {
		return nil, err
	}

	start := time.Now()
	c.mu.Lock()
	c.flushAccountingLocked(start)
	rec := c.getOrTrackLocked(ref, protocol.ActorStateSuspended)
	prevState := rec.state
	wasAlreadyRunning := prevState == protocol.ActorStateRunning
	if prevState == protocol.ActorStateResuming {
		c.resumeCoalesced++
	} else if !wasAlreadyRunning {
		rec.state = protocol.ActorStateResuming
		c.resumeCount++
	}
	c.mu.Unlock()

	resp, err := c.ctrl.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: toObjectRef(ref)})
	done := time.Now()
	wakeMs := float64(done.Sub(start).Microseconds()) / 1000.0

	c.mu.Lock()
	c.flushAccountingLocked(done)
	if err != nil {
		if rec.state == protocol.ActorStateResuming {
			rec.state = prevState
		}
		c.mu.Unlock()
		return nil, err
	}
	if !wasAlreadyRunning {
		c.wakeWaitMsTotal += wakeMs
	}
	newState := protocol.ActorStateRunning
	if protoState := resp.GetActor().GetStatus().GetState(); protoState != ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
		newState = MapATEState(protoState)
	}
	rec.state = newState
	c.mu.Unlock()
	return resp, nil
}

// SuspendActor invokes Control.SuspendActor using the configured DurabilityMode
// (DURABILITY_MODE_SYNCHRONOUS by default, honoring SNAPSHOT_FIDELITY_MEMORY on
// the ActorTemplate) and flushes active-seconds accounting.
func (c *ATEClient) SuspendActor(ctx context.Context, ref protocol.ActorRef) (*ateapi.SuspendActorResponse, error) {
	if err := validateActorRef(ref); err != nil {
		return nil, err
	}

	resp, err := c.ctrl.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor: toObjectRef(ref),
		Options: &ateapi.SuspendOptions{
			Mode: c.suspendMode,
		},
	})
	done := time.Now()

	c.mu.Lock()
	c.flushAccountingLocked(done)
	if err != nil {
		if code := status.Code(err); code == codes.FailedPrecondition || code == codes.Aborted {
			c.suspendConflicts++
		}
		c.mu.Unlock()
		return nil, err
	}
	rec := c.getOrTrackLocked(ref, protocol.ActorStateSuspended)
	newState := protocol.ActorStateSuspended
	if protoState := resp.GetActor().GetStatus().GetState(); protoState != ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
		newState = MapATEState(protoState)
	}
	rec.state = newState
	c.suspendCount++
	c.mu.Unlock()
	return resp, nil
}

// DeleteActor invokes Control.DeleteActor and marks the actor DELETED in live
// accounting so no further active or suspended seconds accrue.
func (c *ATEClient) DeleteActor(ctx context.Context, ref protocol.ActorRef) (*ateapi.Actor, error) {
	if err := validateActorRef(ref); err != nil {
		return nil, err
	}

	out, err := c.ctrl.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: toObjectRef(ref)})
	done := time.Now()

	c.mu.Lock()
	c.flushAccountingLocked(done)
	if err == nil || status.Code(err) == codes.NotFound {
		rec := c.getOrTrackLocked(ref, protocol.ActorStateDeleted)
		if rec.state != protocol.ActorStateDeleted {
			rec.state = protocol.ActorStateDeleted
			c.deleteCount++
		}
		c.mu.Unlock()
		return out, err
	}
	c.mu.Unlock()
	return nil, err
}

// CleanupActors deletes all tracked non-deleted actors using context.WithoutCancel
// so process shutdown or canceled request contexts never leak live actors.
func (c *ATEClient) CleanupActors(parentCtx context.Context, timeout time.Duration) error {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), timeout)
	defer cancel()

	c.mu.Lock()
	var refs []protocol.ActorRef
	for _, rec := range c.actors {
		if rec.state != protocol.ActorStateDeleted {
			refs = append(refs, rec.ref)
		}
	}
	c.mu.Unlock()

	var errs []error
	for _, ref := range refs {
		if _, err := c.DeleteActor(cleanCtx, ref); err != nil && status.Code(err) != codes.NotFound {
			errs = append(errs, fmt.Errorf("delete actor %s: %w", ref.String(), err))
		}
	}
	return errors.Join(errs...)
}

// SnapshotMetrics flushes continuous wall-clock actor state accounting and
// returns live SubstrateMetrics.
func (c *ATEClient) SnapshotMetrics() protocol.SubstrateMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flushAccountingLocked(time.Now())
	billed := c.actorActiveS + c.actorResumingS
	total := billed + c.actorSuspendedS
	pct := 0.0
	if total > 0 {
		pct = (billed / total) * 100.0
	}
	return protocol.SubstrateMetrics{
		ActorActiveS:         c.actorActiveS,
		ActorResumingS:       c.actorResumingS,
		ActorBilledActiveS:   billed,
		ActorSuspendedS:      c.actorSuspendedS,
		ActorTotalS:          total,
		ActorActivePct:       pct,
		CreateCount:          c.createCount,
		ResumeCount:          c.resumeCount,
		ResumeCoalescedCount: c.resumeCoalesced,
		SuspendCount:         c.suspendCount,
		SuspendConflictCount: c.suspendConflicts,
		DeleteCount:          c.deleteCount,
		ToolWakeWaitMsTotal:  c.wakeWaitMsTotal,
	}
}

// ATEHTTPBridge exposes ATEClient over the HTTP actor lifecycle routes called
// by orchestrator.Orchestrator and external callers:
//
//	POST   /v1alpha/actors
//	GET    /v1alpha/actors/{atespace}/{actor}
//	DELETE /v1alpha/actors/{atespace}/{actor}
//	POST   /v1alpha/actors/{atespace}/{actor}/{create,resume,suspend,delete}
//	POST   /v1alpha/actors/{actor}/{create,resume,suspend,delete} (when DefaultAtespace is set)
//	GET    /v1alpha/substrate/stats
//	GET    /v1alpha/metrics
type ATEHTTPBridge struct {
	client *ATEClient
	mux    *http.ServeMux
}

// NewATEHTTPBridge constructs an HTTP bridge backed by client.
func NewATEHTTPBridge(client *ATEClient) (*ATEHTTPBridge, error) {
	if client == nil {
		return nil, errors.New("substrate: ATEClient must not be nil")
	}
	b := &ATEHTTPBridge{
		client: client,
		mux:    http.NewServeMux(),
	}
	b.RegisterRoutes(b.mux)
	return b, nil
}

// RegisterRoutes mounts the ATEHTTPBridge endpoints onto mux.
func (b *ATEHTTPBridge) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/v1alpha/actors", b.handleActorsRoot)
	mux.HandleFunc("/v1alpha/actors/", b.handleActorAction)
	mux.HandleFunc("/v1alpha/substrate/stats", b.handleStats)
	mux.HandleFunc("/v1alpha/metrics", b.handleStats)
}

// ServeHTTP dispatches HTTP requests to the bridge.
func (b *ATEHTTPBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mux.ServeHTTP(w, r)
}

type createActorHTTPBody struct {
	Atespace  string             `json:"atespace"`
	Actor     string             `json:"actor"`
	ActorRole protocol.ActorRole `json:"actor_role"`
	Template  string             `json:"template,omitempty"`
	Resume    bool               `json:"resume,omitempty"`
}

func (b *ATEHTTPBridge) handleActorsRoot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var body createActorHTTPBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid create actor JSON: %v", err))
		return
	}
	if strings.TrimSpace(body.Atespace) == "" {
		body.Atespace = b.client.defaultAtespace
	}
	ref, err := protocol.ParseTargetActor(body.Atespace + "/" + body.Actor)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	role := body.ActorRole
	if role == "" {
		role = protocol.ActorRoleToolExecutor
	}
	if !role.Valid() {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid actor_role %q", role))
		return
	}
	actor, err := b.client.CreateActor(r.Context(), ref, body.Template)
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	state := MapATEState(actor.GetStatus().GetState())
	if body.Resume {
		res, err := b.client.ResumeActor(r.Context(), ref)
		if err != nil {
			writeGRPCError(w, err)
			return
		}
		if ps := res.GetActor().GetStatus().GetState(); ps != ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
			state = MapATEState(ps)
		} else {
			state = protocol.ActorStateRunning
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(protocol.ActorInfo{
		ActorID:   ref.String(),
		ActorRole: role,
		State:     state,
	})
}

func (b *ATEHTTPBridge) parseActorPath(path string) (protocol.ActorRef, string, error) {
	trimmed := strings.TrimPrefix(path, "/v1alpha/actors/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	switch len(parts) {
	case 1:
		if b.client.defaultAtespace == "" || strings.TrimSpace(parts[0]) == "" {
			return protocol.ActorRef{}, "", errors.New("invalid actor path: expected /v1alpha/actors/{atespace}/{actor}")
		}
		ref, err := protocol.ParseTargetActor(b.client.defaultAtespace + "/" + parts[0])
		return ref, "", err
	case 2:
		// Could be /{atespace}/{actor} (GET/DELETE) OR /{actor}/{action} (POST with DefaultAtespace).
		switch parts[1] {
		case "create", "resume", "suspend", "delete":
			if b.client.defaultAtespace == "" {
				return protocol.ActorRef{}, "", errors.New("atespace required in path /v1alpha/actors/{atespace}/{actor}/{action}")
			}
			ref, err := protocol.ParseTargetActor(b.client.defaultAtespace + "/" + parts[0])
			return ref, parts[1], err
		default:
			ref, err := protocol.ParseTargetActor(parts[0] + "/" + parts[1])
			return ref, "", err
		}
	case 3:
		ref, err := protocol.ParseTargetActor(parts[0] + "/" + parts[1])
		return ref, parts[2], err
	default:
		return protocol.ActorRef{}, "", errors.New("invalid actor path")
	}
}

func (b *ATEHTTPBridge) handleActorAction(w http.ResponseWriter, r *http.Request) {
	ref, action, err := b.parseActorPath(r.URL.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	if action == "" {
		switch r.Method {
		case http.MethodGet:
			actor, err := b.client.GetActor(r.Context(), ref)
			if err != nil {
				writeGRPCError(w, err)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(protocol.ActorInfo{
				ActorID:   ref.String(),
				ActorRole: protocol.ActorRoleToolExecutor,
				State:     MapATEState(actor.GetStatus().GetState()),
			})
		case http.MethodDelete:
			if _, err := b.client.DeleteActor(r.Context(), ref); err != nil && status.Code(err) != codes.NotFound {
				writeGRPCError(w, err)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"actor_id": ref.String(),
				"status":   "deleted",
			})
		default:
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
		return
	}

	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	switch action {
	case "create":
		tmpl := strings.TrimSpace(r.URL.Query().Get("template"))
		resumeAfter := r.URL.Query().Get("resume") == "true"
		if r.Body != nil {
			var opt struct {
				Template string `json:"template"`
				Resume   bool   `json:"resume"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&opt); err == nil {
				if opt.Template != "" {
					tmpl = opt.Template
				}
				if opt.Resume {
					resumeAfter = true
				}
			}
		}
		actor, err := b.client.CreateActor(r.Context(), ref, tmpl)
		if err != nil {
			writeGRPCError(w, err)
			return
		}
		state := MapATEState(actor.GetStatus().GetState())
		if resumeAfter {
			res, err := b.client.ResumeActor(r.Context(), ref)
			if err != nil {
				writeGRPCError(w, err)
				return
			}
			if ps := res.GetActor().GetStatus().GetState(); ps != ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
				state = MapATEState(ps)
			} else {
				state = protocol.ActorStateRunning
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(protocol.ActorInfo{
			ActorID:   ref.String(),
			ActorRole: protocol.ActorRoleToolExecutor,
			State:     state,
		})

	case "resume":
		start := time.Now()
		res, err := b.client.ResumeActor(r.Context(), ref)
		if err != nil {
			writeGRPCError(w, err)
			return
		}
		wakeMs := float64(time.Since(start).Microseconds()) / 1000.0
		state := protocol.ActorStateRunning
		if ps := res.GetActor().GetStatus().GetState(); ps != ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
			state = MapATEState(ps)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"actor_id":        ref.String(),
			"state":           state,
			"resumed":         res.GetResumed(),
			"already_running": !res.GetResumed(),
			"wake_wait_ms":    wakeMs,
		})

	case "suspend":
		res, err := b.client.SuspendActor(r.Context(), ref)
		if err != nil {
			writeGRPCError(w, err)
			return
		}
		state := protocol.ActorStateSuspended
		if ps := res.GetActor().GetStatus().GetState(); ps != ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
			state = MapATEState(ps)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"actor_id": ref.String(),
			"state":    state,
		})

	case "delete":
		if _, err := b.client.DeleteActor(r.Context(), ref); err != nil && status.Code(err) != codes.NotFound {
			writeGRPCError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"actor_id": ref.String(),
			"status":   "deleted",
		})

	default:
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("unknown actor action %q", action))
	}
}

func (b *ATEHTTPBridge) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(b.client.SnapshotMetrics())
}

func writeGRPCError(w http.ResponseWriter, err error) {
	httpStatus := http.StatusBadGateway
	switch status.Code(err) {
	case codes.NotFound:
		httpStatus = http.StatusNotFound
	case codes.AlreadyExists, codes.FailedPrecondition, codes.Aborted:
		httpStatus = http.StatusConflict
	case codes.InvalidArgument:
		httpStatus = http.StatusBadRequest
	case codes.PermissionDenied:
		httpStatus = http.StatusForbidden
	case codes.Unauthenticated:
		httpStatus = http.StatusUnauthorized
	case codes.ResourceExhausted:
		httpStatus = http.StatusTooManyRequests
	case codes.DeadlineExceeded, codes.Canceled:
		httpStatus = http.StatusGatewayTimeout
	}
	writeJSONError(w, httpStatus, err.Error())
}
