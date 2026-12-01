package protocol

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
)

// TargetActor is a validated atenet-router ingress routing target resolved from
// Ate-Target-Actor or a fallback Host / :authority subdomain.
type TargetActor struct {
	Ref  ActorRef `json:"ref"`
	Port int      `json:"port,omitempty"`
}

// IsValidResourceName reports whether name is a valid Substrate resource name
// (a DNS-1123 label: 1-63 lowercase alphanumeric characters or '-', starting
// and ending with an alphanumeric character).
func IsValidResourceName(name string) bool {
	if len(name) == 0 || len(name) > 63 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if isAlphaNum {
			continue
		}
		if c == '-' && i > 0 && i < len(name)-1 {
			continue
		}
		return false
	}
	return true
}

func parseStrictPort(raw string) (int, error) {
	if raw == "" {
		return 0, errors.New("empty port")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("invalid port %q", raw)
		}
	}
	p, err := strconv.Atoi(raw)
	if err != nil || p < 1 || p > 65535 {
		return 0, fmt.Errorf("port %q out of range 1-65535", raw)
	}
	return p, nil
}

// ParseTargetActorSpec parses an Ate-Target-Actor header value of the form
// "<atespace>/<actor>" or "<atespace>/<actor>:<port>". Comma-joined values and
// non-DNS-1123 segments are rejected to match atenet-router's ingress contract.
func ParseTargetActorSpec(raw string) (TargetActor, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return TargetActor{}, errors.New("protocol: empty Ate-Target-Actor header")
	}
	if strings.Contains(trimmed, ",") {
		return TargetActor{}, fmt.Errorf("protocol: invalid Ate-Target-Actor %q: comma-joined actor targets are not allowed", raw)
	}
	atespace, rest, ok := strings.Cut(trimmed, "/")
	if !ok || strings.Contains(rest, "/") {
		return TargetActor{}, fmt.Errorf("protocol: invalid Ate-Target-Actor %q: expected <atespace>/<actor>[:<port>]", raw)
	}
	actor := rest
	var port int
	if actorPart, portPart, hasPort := strings.Cut(rest, ":"); hasPort {
		p, err := parseStrictPort(portPart)
		if err != nil {
			return TargetActor{}, fmt.Errorf("protocol: invalid Ate-Target-Actor %q: %w", raw, err)
		}
		actor = actorPart
		port = p
	}
	if !IsValidResourceName(atespace) || !IsValidResourceName(actor) {
		return TargetActor{}, fmt.Errorf("protocol: invalid Ate-Target-Actor %q: segments must be valid DNS-1123 labels", raw)
	}
	return TargetActor{
		Ref:  ActorRef{Atespace: atespace, Actor: actor},
		Port: port,
	}, nil
}

// ParseHostTargetActor parses a fallback Host / :authority subdomain of the
// form "<actor>.<atespace>.<domain...>[:<port>]" (for example
// "actor-1.team-a.actor.local" or
// "actor-1.team-a.actors.resources.substrate.ate.dev:9090").
func ParseHostTargetActor(rawHost string) (TargetActor, error) {
	trimmed := strings.TrimSpace(rawHost)
	if trimmed == "" {
		return TargetActor{}, errors.New("protocol: missing target actor (no Ate-Target-Actor header and empty Host)")
	}
	hostname := trimmed
	var port int
	if strings.Contains(trimmed, ":") {
		h, pStr, err := net.SplitHostPort(trimmed)
		if err != nil {
			return TargetActor{}, fmt.Errorf("protocol: invalid Host authority %q: %w", rawHost, err)
		}
		p, err := parseStrictPort(pStr)
		if err != nil {
			return TargetActor{}, fmt.Errorf("protocol: invalid Host port in %q: %w", rawHost, err)
		}
		hostname = h
		port = p
	}
	hostname = strings.TrimSuffix(strings.ToLower(hostname), ".")
	if hostname == "" || net.ParseIP(hostname) != nil {
		return TargetActor{}, fmt.Errorf("protocol: Host %q is not an actor subdomain", rawHost)
	}
	labels := strings.Split(hostname, ".")
	if len(labels) < 3 {
		return TargetActor{}, fmt.Errorf("protocol: Host %q does not match <actor>.<atespace>.<domain>", rawHost)
	}
	// Never mistake Kubernetes Service FQDNs (*.svc or *.svc.cluster.local) for
	// actor subdomains when Ate-Target-Actor was omitted.
	if labels[len(labels)-1] == "svc" ||
		(len(labels) >= 3 && labels[len(labels)-3] == "svc" && labels[len(labels)-2] == "cluster" && labels[len(labels)-1] == "local") {
		return TargetActor{}, fmt.Errorf("protocol: Host %q is a Kubernetes service address, not an actor subdomain", rawHost)
	}
	for _, lbl := range labels {
		if !IsValidResourceName(lbl) {
			return TargetActor{}, fmt.Errorf("protocol: Host %q contains invalid DNS label %q", rawHost, lbl)
		}
	}
	return TargetActor{
		Ref:  ActorRef{Atespace: labels[1], Actor: labels[0]},
		Port: port,
	}, nil
}

// ResolveTargetActor resolves the ingress target actor and optional port from r.
//
// Resolution order matches atenet-router with subdomain fallback:
//  1. Ate-Target-Actor header ("<atespace>/<actor>" or "<atespace>/<actor>:<port>").
//     Duplicate headers are rejected to prevent routing confusion.
//     For HTTP CONNECT requests without an explicit port in Ate-Target-Actor,
//     the target port is extracted from r.Host / :authority when present.
//  2. Fallback to Host / :authority subdomain ("<actor>.<atespace>.*[:<port>]")
//     when Ate-Target-Actor is absent.
func ResolveTargetActor(r *http.Request) (TargetActor, error) {
	if r == nil {
		return TargetActor{}, errors.New("protocol: nil HTTP request")
	}
	vals := r.Header.Values(HeaderTargetActor)
	if len(vals) > 1 {
		return TargetActor{}, fmt.Errorf("protocol: duplicate %s headers are not allowed", HeaderTargetActor)
	}
	if len(vals) == 1 {
		target, err := ParseTargetActorSpec(vals[0])
		if err != nil {
			return TargetActor{}, err
		}
		if target.Port == 0 && r.Method == http.MethodConnect {
			authority := strings.TrimSpace(r.Host)
			if authority == "" && r.URL != nil {
				authority = strings.TrimSpace(r.URL.Host)
			}
			if strings.Contains(authority, ":") {
				_, pStr, err := net.SplitHostPort(authority)
				if err != nil {
					return TargetActor{}, fmt.Errorf("protocol: invalid CONNECT authority %q: %w", authority, err)
				}
				p, err := parseStrictPort(pStr)
				if err != nil {
					return TargetActor{}, fmt.Errorf("protocol: invalid CONNECT port in %q: %w", authority, err)
				}
				target.Port = p
			}
		}
		return target, nil
	}

	host := strings.TrimSpace(r.Host)
	if host == "" && r.URL != nil {
		host = strings.TrimSpace(r.URL.Host)
	}
	return ParseHostTargetActor(host)
}

// ProxyRequestMeta holds validated routing and optional session metadata
// extracted from any proxied actor HTTP or CONNECT request.
type ProxyRequestMeta struct {
	Target               TargetActor
	SessionID            string
	HasExplicitSessionID bool
	ActorRole            ActorRole
	ToolDurationHintMs   float64
	HasToolHint          bool
}

// EffectiveSessionID returns the explicit X-Session-Id when present, or the
// canonical "<atespace>/<actor>" reference as an inferred session key.
func (m ProxyRequestMeta) EffectiveSessionID() string {
	if m.HasExplicitSessionID && m.SessionID != "" {
		return m.SessionID
	}
	return m.Target.Ref.String()
}

// ParseProxyRequestMeta validates an incoming drop-in atenet-router request at
// the proxy boundary. Target actor resolution is required; X-Session-Id,
// X-Actor-Role, and X-Tool-Duration-Hint-Ms are optional so standard
// atenet-router clients proxy cleanly without modification.
func ParseProxyRequestMeta(r *http.Request) (ProxyRequestMeta, error) {
	target, err := ResolveTargetActor(r)
	if err != nil {
		return ProxyRequestMeta{}, err
	}
	out := ProxyRequestMeta{Target: target}

	if sid := strings.TrimSpace(r.Header.Get(HeaderSessionID)); sid != "" {
		out.SessionID = sid
		out.HasExplicitSessionID = true
	}

	if rawRole := strings.TrimSpace(r.Header.Get(HeaderActorRole)); rawRole != "" {
		role := ActorRole(rawRole)
		if !role.Valid() {
			return ProxyRequestMeta{}, fmt.Errorf("protocol: invalid %s %q", HeaderActorRole, rawRole)
		}
		out.ActorRole = role
	}

	if rawHint := strings.TrimSpace(r.Header.Get(HeaderToolDurationHintMs)); rawHint != "" {
		v, err := strconv.ParseFloat(rawHint, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return ProxyRequestMeta{}, fmt.Errorf("protocol: invalid %s %q", HeaderToolDurationHintMs, rawHint)
		}
		out.ToolDurationHintMs = v
		out.HasToolHint = true
	}

	return out, nil
}
