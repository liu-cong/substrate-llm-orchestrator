package protocol

import (
	"encoding/json"
	"math"
	"net/http"
	"testing"
	"time"
)

func TestEnumValidation(t *testing.T) {
	validStates := []SessionState{
		SessionStateNew, SessionStateRunning, SessionStateActing,
		SessionStateIdle, SessionStateSuspended, SessionStateArchived, SessionStateDeleted,
	}
	for _, s := range validStates {
		if !s.Valid() {
			t.Errorf("expected state %q to be valid", s)
		}
	}
	if SessionState("BOGUS").Valid() || SessionState("").Valid() {
		t.Error("expected unknown session states to be invalid")
	}
	if !SessionStateDeleted.IsTerminal() || SessionStateIdle.IsTerminal() {
		t.Error("unexpected IsTerminal behavior")
	}

	for _, tier := range []KVTier{KVTierHBM, KVTierDRAM, KVTierG3, KVTierNone} {
		if !tier.Valid() {
			t.Errorf("expected tier %q to be valid", tier)
		}
	}
	if KVTier("NVME").Valid() {
		t.Error("expected unknown KV tier to be invalid")
	}

	for _, as := range []ActorState{ActorStateRunning, ActorStateResuming, ActorStateSuspended, ActorStateDeleted} {
		if !as.Valid() {
			t.Errorf("expected actor state %q to be valid", as)
		}
	}
	if ActorState("SLEEPING").Valid() {
		t.Error("expected unknown actor state to be invalid")
	}

	for _, role := range []ActorRole{ActorRoleToolExecutor, ActorRoleInActorAgent} {
		if !role.Valid() {
			t.Errorf("expected actor role %q to be valid", role)
		}
	}
	if ActorRole("other").Valid() {
		t.Error("expected unknown actor role to be invalid")
	}

	for _, act := range []KVHintAction{KVHintRetain, KVHintMove, KVHintPrefetch, KVHintRelease} {
		if !act.Valid() {
			t.Errorf("expected kv hint action %q to be valid", act)
		}
	}
	if KVHintAction("kv.unknown").Valid() {
		t.Error("expected unknown kv hint action to be invalid")
	}
}

func TestParseTargetActor(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    ActorRef
		wantErr bool
	}{
		{name: "valid", raw: "team-a/sandbox-01", want: ActorRef{Atespace: "team-a", Actor: "sandbox-01"}},
		{name: "trimmed", raw: "  ns/actor-1 ", want: ActorRef{Atespace: "ns", Actor: "actor-1"}},
		{name: "empty", raw: "", wantErr: true},
		{name: "missing slash", raw: "actor-only", wantErr: true},
		{name: "too many slashes", raw: "a/b/c", wantErr: true},
		{name: "empty actor", raw: "ns/", wantErr: true},
		{name: "empty atespace", raw: "/actor", wantErr: true},
		{name: "inner space", raw: "ns /actor", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseTargetActor(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseTargetActor(%q) = %+v, want error", tc.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseTargetActor(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("ParseTargetActor(%q) = %+v, want %+v", tc.raw, got, tc.want)
			}
			if got.String() != tc.want.Atespace+"/"+tc.want.Actor {
				t.Fatalf("ActorRef.String() = %q", got.String())
			}
		})
	}
}

func TestParseSessionHeaders(t *testing.T) {
	t.Run("valid full headers", func(t *testing.T) {
		h := make(http.Header)
		h.Set(HeaderSessionID, "sess-123")
		h.Set(HeaderTargetActor, "prod/actor-7")
		h.Set(HeaderActorRole, string(ActorRoleToolExecutor))
		h.Set(HeaderToolDurationHintMs, "15250.5")

		got, err := ParseSessionHeaders(h, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.SessionID != "sess-123" || got.TargetActor.String() != "prod/actor-7" ||
			got.ActorRole != ActorRoleToolExecutor || !got.HasToolHint || got.ToolDurationHintMs != 15250.5 {
			t.Fatalf("unexpected parsed headers: %+v", got)
		}
	})

	t.Run("missing session id fails", func(t *testing.T) {
		h := make(http.Header)
		if _, err := ParseSessionHeaders(h, false); err == nil {
			t.Fatal("expected error when X-Session-Id is missing")
		}
	})

	t.Run("actor optional when requireActor=false", func(t *testing.T) {
		h := make(http.Header)
		h.Set(HeaderSessionID, "sess-only")
		got, err := ParseSessionHeaders(h, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.SessionID != "sess-only" || got.HasToolHint {
			t.Fatalf("unexpected parsed headers: %+v", got)
		}
	})

	t.Run("rejects invalid duration hints", func(t *testing.T) {
		for _, bad := range []string{"-1", "NaN", "Inf", "abc"} {
			h := make(http.Header)
			h.Set(HeaderSessionID, "sess-1")
			h.Set(HeaderToolDurationHintMs, bad)
			if _, err := ParseSessionHeaders(h, false); err == nil {
				t.Errorf("expected error for hint %q", bad)
			}
		}
	})

	t.Run("rejects missing actor when required", func(t *testing.T) {
		h := make(http.Header)
		h.Set(HeaderSessionID, "sess-1")
		if _, err := ParseSessionHeaders(h, true); err == nil {
			t.Fatal("expected error when requireActor=true and Ate-Target-Actor missing")
		}
	})
}

func TestSessionEventAndUpdateValidation(t *testing.T) {
	ev := SessionEvent{
		EventType:       EventToolCallDetected,
		SessionID:       "s-1",
		State:           SessionStateActing,
		Timestamp:       time.Now().UTC(),
		EstimatedTTFTMs: 420.5,
		KVTier:          KVTierHBM,
		ToolName:        "run_tests",
	}
	if err := ev.Validate(); err != nil {
		t.Fatalf("valid SessionEvent failed: %v", err)
	}

	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	var decoded SessionEvent
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if decoded.SessionID != ev.SessionID || decoded.ToolName != ev.ToolName || decoded.EventType != ev.EventType {
		t.Fatalf("round-trip mismatch: got %+v want %+v", decoded, ev)
	}

	badEv := ev
	badEv.EstimatedTTFTMs = math.NaN()
	if err := badEv.Validate(); err == nil {
		t.Error("expected NaN EstimatedTTFTMs to fail validation")
	}

	upd := SessionStateUpdateRequest{
		State:              SessionStateActing,
		ToolDurationHintMs: 12000,
		ActorRole:          ActorRoleToolExecutor,
	}
	if err := upd.Validate(); err != nil {
		t.Fatalf("valid update failed: %v", err)
	}

	badUpd := upd
	badUpd.ToolDurationHintMs = -5
	if err := badUpd.Validate(); err == nil {
		t.Error("expected negative tool_duration_hint_ms to fail validation")
	}

	hint := KVHint{
		SessionID:  "s-1",
		Action:     KVHintMove,
		SourceTier: KVTierHBM,
		TargetTier: KVTierDRAM,
	}
	if err := hint.Validate(); err != nil {
		t.Fatalf("valid hint failed: %v", err)
	}
}
