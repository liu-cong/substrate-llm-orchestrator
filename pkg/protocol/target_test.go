package protocol

import (
	"net/http"
	"net/url"
	"testing"
)

func TestParseTargetActorSpec(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    TargetActor
		wantErr bool
	}{
		{
			name: "atespace and actor",
			raw:  "team-a/actor-1",
			want: TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "actor-1"}},
		},
		{
			name: "atespace actor and port",
			raw:  "team-a/actor-1:8080",
			want: TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "actor-1"}, Port: 8080},
		},
		{
			name: "uuid actor with port",
			raw:  "prod/123e4567-e89b-12d3-a456-426614174000:9090",
			want: TargetActor{Ref: ActorRef{Atespace: "prod", Actor: "123e4567-e89b-12d3-a456-426614174000"}, Port: 9090},
		},
		{name: "empty", raw: "", wantErr: true},
		{name: "comma joined", raw: "team-a/a,team-b/b", wantErr: true},
		{name: "uppercase atespace", raw: "TEAM-A/actor-1", wantErr: true},
		{name: "uppercase actor", raw: "team-a/ACTOR-1", wantErr: true},
		{name: "port zero", raw: "team-a/actor-1:0", wantErr: true},
		{name: "port overflow", raw: "team-a/actor-1:70000", wantErr: true},
		{name: "port non-numeric", raw: "team-a/actor-1:http", wantErr: true},
		{name: "port signed", raw: "team-a/actor-1:+80", wantErr: true},
		{name: "empty port", raw: "team-a/actor-1:", wantErr: true},
		{name: "extra slash", raw: "team-a/actor-1/extra", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseTargetActorSpec(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseTargetActorSpec(%q) = %+v, want error", tc.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseTargetActorSpec(%q) error = %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("ParseTargetActorSpec(%q) = %+v, want %+v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestParseHostTargetActor(t *testing.T) {
	tests := []struct {
		name    string
		host    string
		want    TargetActor
		wantErr bool
	}{
		{
			name: "actor local subdomain",
			host: "actor-1.team-a.actor.local",
			want: TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "actor-1"}},
		},
		{
			name: "substrate canonical subdomain with port",
			host: "123e4567-e89b-12d3-a456-426614174000.team-a.actors.resources.substrate.ate.dev:9090",
			want: TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "123e4567-e89b-12d3-a456-426614174000"}, Port: 9090},
		},
		{
			name: "mixed case DNS hostname normalized to lowercase",
			host: "Actor-1.Team-A.Actor.Local.:8443",
			want: TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "actor-1"}, Port: 8443},
		},
		{name: "empty", host: "", wantErr: true},
		{name: "localhost", host: "localhost:8090", wantErr: true},
		{name: "ipv4 literal", host: "127.0.0.1:8090", wantErr: true},
		{name: "ipv6 literal", host: "[::1]:8090", wantErr: true},
		{name: "two labels", host: "actor-1.team-a", wantErr: true},
		{name: "k8s svc short", host: "substrate-orchestrator.substrate-orchestrator.svc:8090", wantErr: true},
		{name: "k8s svc fqdn", host: "substrate-orchestrator.substrate-orchestrator.svc.cluster.local:8090", wantErr: true},
		{name: "bad port", host: "actor-1.team-a.actor.local:99999", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseHostTargetActor(tc.host)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseHostTargetActor(%q) = %+v, want error", tc.host, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseHostTargetActor(%q) error = %v", tc.host, err)
			}
			if got != tc.want {
				t.Fatalf("ParseHostTargetActor(%q) = %+v, want %+v", tc.host, got, tc.want)
			}
		})
	}
}

func TestResolveTargetActorAndProxyMeta(t *testing.T) {
	t.Run("header takes precedence over host", func(t *testing.T) {
		req := &http.Request{
			Method: http.MethodPost,
			Host:   "other.ns.actor.local",
			Header: http.Header{HeaderTargetActor: []string{"prod/actor-1:8080"}},
		}
		got, err := ResolveTargetActor(req)
		if err != nil {
			t.Fatalf("ResolveTargetActor error = %v", err)
		}
		want := TargetActor{Ref: ActorRef{Atespace: "prod", Actor: "actor-1"}, Port: 8080}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("duplicate Ate-Target-Actor rejected", func(t *testing.T) {
		req := &http.Request{
			Method: http.MethodGet,
			Host:   "actor-1.prod.actor.local",
			Header: http.Header{HeaderTargetActor: []string{"prod/actor-1", "secret/actor-2"}},
		}
		if _, err := ResolveTargetActor(req); err == nil {
			t.Fatal("expected duplicate Ate-Target-Actor headers to be rejected")
		}
	})

	t.Run("CONNECT extracts port from authority when header omits port", func(t *testing.T) {
		req := &http.Request{
			Method: http.MethodConnect,
			Host:   "actor-1:9090",
			URL:    &url.URL{Host: "actor-1:9090"},
			Header: http.Header{HeaderTargetActor: []string{"team-a/actor-1"}},
		}
		got, err := ResolveTargetActor(req)
		if err != nil {
			t.Fatalf("ResolveTargetActor CONNECT error = %v", err)
		}
		want := TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "actor-1"}, Port: 9090}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("CONNECT with IPv6 authority and Ate-Target-Actor header", func(t *testing.T) {
		req := &http.Request{
			Method: http.MethodConnect,
			Host:   "[::1]:9090",
			URL:    &url.URL{Host: "[::1]:9090"},
			Header: http.Header{HeaderTargetActor: []string{"team-a/actor-1"}},
		}
		got, err := ResolveTargetActor(req)
		if err != nil {
			t.Fatalf("ResolveTargetActor CONNECT IPv6 error = %v", err)
		}
		want := TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "actor-1"}, Port: 9090}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}

		reqBadIPv6 := &http.Request{
			Method: http.MethodConnect,
			Host:   "[::1]",
			Header: http.Header{HeaderTargetActor: []string{"team-a/actor-1"}},
		}
		if _, err := ResolveTargetActor(reqBadIPv6); err == nil {
			t.Fatal("expected error for bracketed IPv6 CONNECT authority without port")
		}

		reqBadPort := &http.Request{
			Method: http.MethodConnect,
			Host:   "[::1]:70000",
			Header: http.Header{HeaderTargetActor: []string{"team-a/actor-1"}},
		}
		if _, err := ResolveTargetActor(reqBadPort); err == nil {
			t.Fatal("expected error for out-of-range CONNECT port")
		}
	})

	t.Run("ParseProxyRequestMeta allows missing X-Session-Id and X-Actor-Role", func(t *testing.T) {
		req := &http.Request{
			Method: http.MethodPost,
			Host:   "actor-2.team-b.actor.local",
			Header: make(http.Header),
		}
		meta, err := ParseProxyRequestMeta(req)
		if err != nil {
			t.Fatalf("ParseProxyRequestMeta error = %v", err)
		}
		if meta.HasExplicitSessionID || meta.SessionID != "" {
			t.Fatalf("expected no explicit session id, got %+v", meta)
		}
		if meta.EffectiveSessionID() != "team-b/actor-2" {
			t.Fatalf("EffectiveSessionID() = %q, want team-b/actor-2", meta.EffectiveSessionID())
		}
		if meta.ActorRole != "" || meta.HasToolHint {
			t.Fatalf("unexpected role/hint: %+v", meta)
		}
	})

	t.Run("ParseProxyRequestMeta rejects invalid optional role or duration hint", func(t *testing.T) {
		reqBadRole := &http.Request{
			Method: http.MethodGet,
			Header: http.Header{
				HeaderTargetActor: []string{"prod/actor-1"},
				HeaderActorRole:   []string{"bogus-role"},
			},
		}
		if _, err := ParseProxyRequestMeta(reqBadRole); err == nil {
			t.Fatal("expected error for invalid X-Actor-Role")
		}

		reqBadHint := &http.Request{
			Method: http.MethodGet,
			Header: http.Header{
				HeaderTargetActor:        []string{"prod/actor-1"},
				HeaderToolDurationHintMs: []string{"-50"},
			},
		}
		if _, err := ParseProxyRequestMeta(reqBadHint); err == nil {
			t.Fatal("expected error for negative X-Tool-Duration-Hint-Ms")
		}
	})
}
