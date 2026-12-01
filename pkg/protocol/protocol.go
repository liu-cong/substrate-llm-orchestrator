// Package protocol defines standardized headers, domain enums, ZMQ event frames,
// and HTTP API payloads shared between llm-d and substrate-llm-orchestrator.
package protocol

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Standardized end-to-end HTTP headers and ZMQ topics.
const (
	HeaderSessionID          = "X-Session-Id"
	HeaderActorRole          = "X-Actor-Role"
	HeaderTargetActor        = "Ate-Target-Actor"
	HeaderToolDurationHintMs = "X-Tool-Duration-Hint-Ms"

	ZMQTopicSessionEvents = "session.events"
)

// SessionState models the unified session lifecycle across both inference and
// substrate planes.
type SessionState string

const (
	SessionStateNew       SessionState = "NEW"
	SessionStateRunning   SessionState = "RUNNING"
	SessionStateActing    SessionState = "ACTING"
	SessionStateIdle      SessionState = "IDLE"
	SessionStateSuspended SessionState = "SUSPENDED"
	SessionStateArchived  SessionState = "ARCHIVED"
	SessionStateDeleted   SessionState = "DELETED"
)

// Valid reports whether s is a defined SessionState.
func (s SessionState) Valid() bool {
	switch s {
	case SessionStateNew,
		SessionStateRunning,
		SessionStateActing,
		SessionStateIdle,
		SessionStateSuspended,
		SessionStateArchived,
		SessionStateDeleted:
		return true
	default:
		return false
	}
}

// IsTerminal reports whether s is an absorbing terminal lifecycle state.
func (s SessionState) IsTerminal() bool {
	return s == SessionStateDeleted
}

// KVTier models the storage tier where a session's KV cache blocks reside.
type KVTier string

const (
	KVTierHBM  KVTier = "HBM"
	KVTierDRAM KVTier = "DRAM"
	KVTierG3   KVTier = "G3"
	KVTierNone KVTier = "NONE"
)

// Valid reports whether t is a defined KVTier.
func (t KVTier) Valid() bool {
	switch t {
	case KVTierHBM, KVTierDRAM, KVTierG3, KVTierNone:
		return true
	default:
		return false
	}
}

// ActorState models an Agent Substrate actor lifecycle state.
type ActorState string

const (
	ActorStateRunning   ActorState = "RUNNING"
	ActorStateResuming  ActorState = "RESUMING"
	ActorStateSuspended ActorState = "SUSPENDED"
	ActorStateDeleted   ActorState = "DELETED"
)

// Valid reports whether a is a defined ActorState.
func (a ActorState) Valid() bool {
	switch a {
	case ActorStateRunning, ActorStateResuming, ActorStateSuspended, ActorStateDeleted:
		return true
	default:
		return false
	}
}

// ActorRole classifies how an actor participates in the agent loop.
type ActorRole string

const (
	ActorRoleToolExecutor ActorRole = "tool-executor"
	ActorRoleInActorAgent ActorRole = "in-actor-agent"
)

// Valid reports whether r is a defined ActorRole.
func (r ActorRole) Valid() bool {
	switch r {
	case ActorRoleToolExecutor, ActorRoleInActorAgent:
		return true
	default:
		return false
	}
}

// KVHintAction names a KV tier control hint dispatched on the inference plane.
type KVHintAction string

const (
	KVHintRetain   KVHintAction = "kv.retain"
	KVHintMove     KVHintAction = "kv.move"
	KVHintPrefetch KVHintAction = "kv.prefetch"
	KVHintRelease  KVHintAction = "kv.release"
)

// Valid reports whether a is a defined KVHintAction.
func (a KVHintAction) Valid() bool {
	switch a {
	case KVHintRetain, KVHintMove, KVHintPrefetch, KVHintRelease:
		return true
	default:
		return false
	}
}

// SessionEventType discriminates ZMQ events published by llm-d on
// ZMQTopicSessionEvents.
type SessionEventType string

const (
	EventRequestAdmitted  SessionEventType = "REQUEST_ADMITTED"
	EventToolCallDetected SessionEventType = "TOOL_CALL_DETECTED"
	EventTurnCompleted    SessionEventType = "TURN_COMPLETED"
)

// Valid reports whether e is a defined SessionEventType.
func (e SessionEventType) Valid() bool {
	switch e {
	case EventRequestAdmitted, EventToolCallDetected, EventTurnCompleted:
		return true
	default:
		return false
	}
}

// ActorRef is a validated <atespace>/<actor> identifier.
type ActorRef struct {
	Atespace string `json:"atespace"`
	Actor    string `json:"actor"`
}

// String returns the canonical "<atespace>/<actor>" header value.
func (a ActorRef) String() string {
	if a.Atespace == "" || a.Actor == "" {
		return ""
	}
	return a.Atespace + "/" + a.Actor
}

// ParseTargetActor parses and validates an Ate-Target-Actor header value of the
// form "<atespace>/<actor>".
func ParseTargetActor(raw string) (ActorRef, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ActorRef{}, errors.New("protocol: empty Ate-Target-Actor header")
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 {
		return ActorRef{}, fmt.Errorf("protocol: invalid Ate-Target-Actor %q: expected <atespace>/<actor>", raw)
	}
	atespace := strings.TrimSpace(parts[0])
	actor := strings.TrimSpace(parts[1])
	if atespace == "" || actor == "" || atespace != parts[0] || actor != parts[1] {
		return ActorRef{}, fmt.Errorf("protocol: invalid Ate-Target-Actor %q: empty or whitespace segment", raw)
	}
	return ActorRef{Atespace: atespace, Actor: actor}, nil
}

// SessionHeaders holds validated boundary headers extracted from an HTTP request.
type SessionHeaders struct {
	SessionID          string
	ActorRole          ActorRole
	TargetActor        ActorRef
	ToolDurationHintMs float64
	HasToolHint        bool
}

// ParseSessionHeaders validates incoming HTTP headers at the system boundary.
// When requireActor is true (for example on tool proxy routes),
// Ate-Target-Actor and X-Actor-Role are mandatory.
func ParseSessionHeaders(h http.Header, requireActor bool) (SessionHeaders, error) {
	sid := strings.TrimSpace(h.Get(HeaderSessionID))
	if sid == "" {
		return SessionHeaders{}, fmt.Errorf("protocol: missing required header %s", HeaderSessionID)
	}

	out := SessionHeaders{SessionID: sid}

	rawActor := strings.TrimSpace(h.Get(HeaderTargetActor))
	if rawActor != "" || requireActor {
		ref, err := ParseTargetActor(rawActor)
		if err != nil {
			return SessionHeaders{}, err
		}
		out.TargetActor = ref
	}

	rawRole := strings.TrimSpace(h.Get(HeaderActorRole))
	if rawRole != "" || requireActor {
		role := ActorRole(rawRole)
		if !role.Valid() {
			return SessionHeaders{}, fmt.Errorf("protocol: invalid %s %q", HeaderActorRole, rawRole)
		}
		out.ActorRole = role
	}

	rawHint := strings.TrimSpace(h.Get(HeaderToolDurationHintMs))
	if rawHint != "" {
		v, err := strconv.ParseFloat(rawHint, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return SessionHeaders{}, fmt.Errorf("protocol: invalid %s %q", HeaderToolDurationHintMs, rawHint)
		}
		out.ToolDurationHintMs = v
		out.HasToolHint = true
	}

	return out, nil
}

// SessionEvent is published by llm-d over a ZMQ PUB socket on topic
// ZMQTopicSessionEvents as a two-frame message: [topic, json_payload].
type SessionEvent struct {
	EventType          SessionEventType `json:"event_type"`
	SessionID          string           `json:"session_id"`
	State              SessionState     `json:"state"`
	Timestamp          time.Time        `json:"timestamp"`
	EstimatedTTFTMs    float64          `json:"estimated_ttft_ms,omitempty"`
	QueueWaitMs        float64          `json:"queue_wait_ms,omitempty"`
	NewTokensToPrefill int              `json:"new_tokens_to_prefill,omitempty"`
	CachedTokens       int              `json:"cached_tokens,omitempty"`
	ServerLoad         int              `json:"server_load,omitempty"`
	KVTier             KVTier           `json:"kv_tier,omitempty"`
	ToolCallDetected   bool             `json:"tool_call_detected,omitempty"`
	ToolName           string           `json:"tool_name,omitempty"`
	FinishReason       string           `json:"finish_reason,omitempty"`
	OutputTokens       int              `json:"output_tokens,omitempty"`
}

// Validate checks domain invariants on a SessionEvent at the ZMQ boundary.
func (e SessionEvent) Validate() error {
	if !e.EventType.Valid() {
		return fmt.Errorf("protocol: invalid session event_type %q", e.EventType)
	}
	if strings.TrimSpace(e.SessionID) == "" {
		return errors.New("protocol: session event missing session_id")
	}
	if !e.State.Valid() {
		return fmt.Errorf("protocol: invalid session state %q", e.State)
	}
	if e.KVTier != "" && !e.KVTier.Valid() {
		return fmt.Errorf("protocol: invalid kv_tier %q", e.KVTier)
	}
	if math.IsNaN(e.EstimatedTTFTMs) || math.IsInf(e.EstimatedTTFTMs, 0) || e.EstimatedTTFTMs < 0 {
		return fmt.Errorf("protocol: invalid estimated_ttft_ms %v", e.EstimatedTTFTMs)
	}
	if math.IsNaN(e.QueueWaitMs) || math.IsInf(e.QueueWaitMs, 0) || e.QueueWaitMs < 0 {
		return fmt.Errorf("protocol: invalid queue_wait_ms %v", e.QueueWaitMs)
	}
	return nil
}

// SessionStateUpdateRequest is the payload for POST /v1alpha/sessions/{id}/state
// on llm-d, sent by substrate-llm-orchestrator.
type SessionStateUpdateRequest struct {
	State              SessionState `json:"state"`
	ToolDurationHintMs float64      `json:"tool_duration_hint_ms,omitempty"`
	ToolName           string       `json:"tool_name,omitempty"`
	ActorID            string       `json:"actor_id,omitempty"`
	ActorRole          ActorRole    `json:"actor_role,omitempty"`
	Source             string       `json:"source,omitempty"`
}

// Validate enforces boundary invariants on a session state update request.
func (r SessionStateUpdateRequest) Validate() error {
	if !r.State.Valid() {
		return fmt.Errorf("protocol: invalid session state %q", r.State)
	}
	if math.IsNaN(r.ToolDurationHintMs) || math.IsInf(r.ToolDurationHintMs, 0) || r.ToolDurationHintMs < 0 {
		return fmt.Errorf("protocol: invalid tool_duration_hint_ms %v", r.ToolDurationHintMs)
	}
	if r.ActorRole != "" && !r.ActorRole.Valid() {
		return fmt.Errorf("protocol: invalid actor_role %q", r.ActorRole)
	}
	return nil
}

// SessionStateUpdateResponse reports the state transition and any KV hint
// dispatched as a result of POST /v1alpha/sessions/{id}/state.
type SessionStateUpdateResponse struct {
	SessionID       string       `json:"session_id"`
	State           SessionState `json:"state"`
	DispatchedHint  KVHintAction `json:"dispatched_hint,omitempty"`
	ScheduledPrefet bool         `json:"scheduled_prefetch,omitempty"`
}

// KVHint represents an engine-agnostic KV tiering control directive.
type KVHint struct {
	SessionID   string       `json:"session_id"`
	Action      KVHintAction `json:"action"`
	SourceTier  KVTier       `json:"source_tier,omitempty"`
	TargetTier  KVTier       `json:"target_tier,omitempty"`
	BlockHashes []uint64     `json:"block_hashes,omitempty"`
	Reason      string       `json:"reason,omitempty"`
	Timestamp   time.Time    `json:"timestamp"`
}

// Validate checks KVHint fields before dispatch.
func (h KVHint) Validate() error {
	if strings.TrimSpace(h.SessionID) == "" {
		return errors.New("protocol: kv hint missing session_id")
	}
	if !h.Action.Valid() {
		return fmt.Errorf("protocol: invalid kv hint action %q", h.Action)
	}
	if h.SourceTier != "" && !h.SourceTier.Valid() {
		return fmt.Errorf("protocol: invalid source_tier %q", h.SourceTier)
	}
	if h.TargetTier != "" && !h.TargetTier.Valid() {
		return fmt.Errorf("protocol: invalid target_tier %q", h.TargetTier)
	}
	return nil
}

// ToolExecRequest is the payload sent to POST /v1alpha/tools/exec via
// substrate-llm-orchestrator to atenet-router.
type ToolExecRequest struct {
	ToolName   string  `json:"tool_name"`
	DurationMs float64 `json:"duration_ms"`
	Arguments  string  `json:"arguments,omitempty"`
}

// Validate enforces non-negative duration and non-empty tool name.
func (r ToolExecRequest) Validate() error {
	if strings.TrimSpace(r.ToolName) == "" {
		return errors.New("protocol: tool_name must not be empty")
	}
	if math.IsNaN(r.DurationMs) || math.IsInf(r.DurationMs, 0) || r.DurationMs < 0 {
		return fmt.Errorf("protocol: invalid tool duration_ms %v", r.DurationMs)
	}
	return nil
}

// ToolExecResponse is returned by an actor tool endpoint after executing a tool.
type ToolExecResponse struct {
	SessionID      string     `json:"session_id"`
	ActorID        string     `json:"actor_id"`
	ToolName       string     `json:"tool_name"`
	WakeWaitMs     float64    `json:"wake_wait_ms"`
	ExecDurationMs float64    `json:"exec_duration_ms"`
	ActorState     ActorState `json:"actor_state"`
	PreWarmed      bool       `json:"pre_warmed"`
}

// BindSessionRequest explicitly registers a session-to-actor binding before
// the first tool call arrives on the proxy.
type BindSessionRequest struct {
	ActorID   string    `json:"actor_id"`
	ActorRole ActorRole `json:"actor_role"`
}

// Validate verifies BindSessionRequest fields.
func (r BindSessionRequest) Validate() error {
	if _, err := ParseTargetActor(r.ActorID); err != nil {
		return err
	}
	if !r.ActorRole.Valid() {
		return fmt.Errorf("protocol: invalid actor_role %q", r.ActorRole)
	}
	return nil
}

// CreateActorRequest creates an actor via the HTTP actor bridge.
type CreateActorRequest struct {
	Atespace  string    `json:"atespace"`
	Actor     string    `json:"actor"`
	ActorRole ActorRole `json:"actor_role"`
}

// Validate checks CreateActorRequest boundary invariants.
func (r CreateActorRequest) Validate() error {
	if _, err := ParseTargetActor(r.Atespace + "/" + r.Actor); err != nil {
		return err
	}
	if !r.ActorRole.Valid() {
		return fmt.Errorf("protocol: invalid actor_role %q", r.ActorRole)
	}
	return nil
}

// ActorInfo describes an actor's live state returned by the Substrate bridge.
type ActorInfo struct {
	ActorID       string     `json:"actor_id"`
	ActorRole     ActorRole  `json:"actor_role"`
	State         ActorState `json:"state"`
	InFlightTools int        `json:"in_flight_tools"`
}

// SubstrateMetrics summarizes live actor residency and lifecycle transition counters.
type SubstrateMetrics struct {
	ActorActiveS         float64 `json:"actor_active_s"`
	ActorResumingS       float64 `json:"actor_resuming_s"`
	ActorBilledActiveS   float64 `json:"actor_billed_active_s"`
	ActorSuspendedS      float64 `json:"actor_suspended_s"`
	ActorTotalS          float64 `json:"actor_total_s"`
	ActorActivePct       float64 `json:"actor_active_pct"`
	CreateCount          int64   `json:"create_count"`
	ResumeCount          int64   `json:"resume_count"`
	ResumeCoalescedCount int64   `json:"resume_coalesced_count"`
	SuspendCount         int64   `json:"suspend_count"`
	SuspendConflictCount int64   `json:"suspend_conflict_count"`
	DeleteCount          int64   `json:"delete_count"`
	ToolCallsExecuted    int64   `json:"tool_calls_executed"`
	ToolWakeWaitMsTotal  float64 `json:"tool_wake_wait_ms_total"`
}
