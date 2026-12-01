// Package substrate wires substrate-llm-orchestrator to the Agent Substrate
// (go.ate.dev/substrate v1.0.0) gRPC control plane and atenet-router rotating
// mTLS HTTP transport (including plain-HTTP forwarder mode).
package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

// CertPool reads a PEM-encoded CA certificate bundle (such as the projected
// servicedns.podcert.ate.dev/identity ClusterTrustBundle) into an x509.CertPool.
func CertPool(caFile string) (*x509.CertPool, error) {
	caFile = strings.TrimSpace(caFile)
	if caFile == "" {
		return nil, errors.New("substrate: empty CA file path")
	}
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("substrate: read CA bundle %q: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("substrate: CA bundle %q contains no valid PEM certificates", caFile)
	}
	return pool, nil
}

// CredentialBundle loads a Kubernetes projected pod certificate bundle
// (private key followed by certificate chain in a single PEM file) and reloads
// it automatically whenever the kubelet rotates the file on disk.
type CredentialBundle struct {
	path string

	mu      sync.Mutex
	modTime time.Time
	size    int64
	cert    *tls.Certificate
}

// NewCredentialBundle validates and loads the credential bundle at path so
// configuration errors fail immediately at startup.
func NewCredentialBundle(path string) (*CredentialBundle, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, errors.New("substrate: empty credential bundle path")
	}
	b := &CredentialBundle{path: path}
	if _, err := b.Certificate(); err != nil {
		return nil, err
	}
	return b, nil
}

// Certificate returns the latest client TLS certificate from disk, reloading
// when file modification time or size changes.
func (b *CredentialBundle) Certificate() (*tls.Certificate, error) {
	info, err := os.Stat(b.path)
	if err != nil {
		return nil, fmt.Errorf("substrate: stat credential bundle %q: %w", b.path, err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cert != nil && info.ModTime().Equal(b.modTime) && info.Size() == b.size {
		return b.cert, nil
	}
	pemBytes, err := os.ReadFile(b.path)
	if err != nil {
		return nil, fmt.Errorf("substrate: read credential bundle %q: %w", b.path, err)
	}
	cert, err := tls.X509KeyPair(pemBytes, pemBytes)
	if err != nil {
		return nil, fmt.Errorf("substrate: parse credential bundle %q: %w", b.path, err)
	}
	b.cert = &cert
	b.modTime = info.ModTime()
	b.size = info.Size()
	return b.cert, nil
}

// ClientTLSConfig constructs a TLS 1.2+ client configuration verifying server
// certificates against caFile under serverName and presenting bundle when set.
func ClientTLSConfig(caFile, serverName string, bundle *CredentialBundle) (*tls.Config, error) {
	pool, err := CertPool(caFile)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		RootCAs:    pool,
		ServerName: strings.TrimSpace(serverName),
		MinVersion: tls.VersionTLS12,
	}
	if bundle != nil {
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return bundle.Certificate()
		}
	}
	return cfg, nil
}

// AterouterTransportConfig configures HTTP and mTLS transport to atenet-router
// (direct https://atenet-router.ate-system.svc:443 with rotating pod certs, or
// plain http:// through a scoped ate-system/sa/ate-client forwarder pod).
type AterouterTransportConfig struct {
	// BaseURL is the upstream router URL, for example
	// "https://atenet-router.ate-system.svc:443" (direct mTLS) or
	// "http://router-forwarder.ate-system.svc.cluster.local:8080" (forwarder).
	BaseURL string
	// ServerName overrides the TLS SNI and verification hostname for https BaseURL.
	// Defaults to the hostname extracted from BaseURL.
	ServerName string
	// CAFile is the PEM CA bundle verifying atenet-router's server certificate.
	// Required when BaseURL uses https; ignored for plain-http forwarder mode.
	CAFile string
	// CertFile is the rotating pod credential-bundle.pem (key + cert chain)
	// presented for mTLS against atenet-router. Optional if CA-only TLS is used.
	CertFile string
}

type scopedAterouterTransport struct {
	targetScheme string
	targetHost   string
	routerRT     http.RoundTripper
	defaultRT    http.RoundTripper
	tlsConfig    *tls.Config
}

func (t *scopedAterouterTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req != nil && req.URL != nil &&
		strings.EqualFold(req.URL.Scheme, t.targetScheme) &&
		strings.EqualFold(req.URL.Host, t.targetHost) {
		return t.routerRT.RoundTrip(req)
	}
	return t.defaultRT.RoundTrip(req)
}

// DialAterouterContext dials addr over rotating mTLS (using HTTP/1.1 ALPN so
// HTTP CONNECT upgrades cleanly) when configured for HTTPS atenet-router.
func (t *scopedAterouterTransport) DialAterouterContext(ctx context.Context, network, addr string) (net.Conn, error) {
	var d net.Dialer
	rawConn, err := d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	if t.tlsConfig == nil {
		return rawConn, nil
	}
	cfg := t.tlsConfig.Clone()
	cfg.NextProtos = []string{"http/1.1"}
	tlsConn := tls.Client(rawConn, cfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	return tlsConn, nil
}

// NewAterouterTransport builds an http.RoundTripper for atenet-router traffic.
//
// In direct HTTPS mode (BaseURL starts with "https://"), requests to the
// configured atenet-router host use rotating mTLS (CertFile + CAFile) with
// HTTP/2 enabled, while requests to other hosts (such as the in-process
// ATEHTTPBridge or the inference router) use a standard pooled HTTP transport.
//
// In forwarder mode (BaseURL starts with "http://"), requests route over plain
// pooled HTTP without requiring pod certificate files, avoiding atenet-router
// SPIFFE allowlist updates when using a scoped ate-system forwarder running as
// ServiceAccount ate-client.
func NewAterouterTransport(cfg AterouterTransportConfig) (http.RoundTripper, error) {
	rawURL := strings.TrimSpace(cfg.BaseURL)
	if rawURL == "" {
		return nil, errors.New("substrate: AterouterTransportConfig.BaseURL is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("substrate: parse aterouter URL %q: %w", rawURL, err)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("substrate: aterouter URL %q missing host", rawURL)
	}

	basePlain := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     90 * time.Second,
	}

	switch strings.ToLower(parsed.Scheme) {
	case "http":
		return basePlain, nil
	case "https":
		serverName := strings.TrimSpace(cfg.ServerName)
		if serverName == "" {
			serverName = parsed.Hostname()
		}
		var bundle *CredentialBundle
		if strings.TrimSpace(cfg.CertFile) != "" {
			bundle, err = NewCredentialBundle(cfg.CertFile)
			if err != nil {
				return nil, err
			}
		}
		tlsCfg, err := ClientTLSConfig(cfg.CAFile, serverName, bundle)
		if err != nil {
			return nil, err
		}
		mtlsTransport := &http.Transport{
			TLSClientConfig:     tlsCfg,
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
			ForceAttemptHTTP2:   true,
		}
		return &scopedAterouterTransport{
			targetScheme: "https",
			targetHost:   parsed.Host,
			routerRT:     mtlsTransport,
			defaultRT:    basePlain,
			tlsConfig:    tlsCfg,
		}, nil
	default:
		return nil, fmt.Errorf("substrate: unsupported aterouter scheme %q (want http or https)", parsed.Scheme)
	}
}

var dnsLabelRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// ForwarderPolicy restricts which atespaces an ate-system atenet-router
// forwarder pod will proxy for.
type ForwarderPolicy map[string]bool

// NewForwarderPolicy builds a ForwarderPolicy from non-empty DNS-label atespace names.
func NewForwarderPolicy(atespaces ...string) (ForwarderPolicy, error) {
	p := make(ForwarderPolicy, len(atespaces))
	for _, raw := range atespaces {
		as := strings.TrimSpace(raw)
		if as == "" {
			continue
		}
		if !dnsLabelRE.MatchString(as) {
			return nil, fmt.Errorf("substrate: invalid atespace DNS label %q", as)
		}
		p[as] = true
	}
	if len(p) == 0 {
		return nil, errors.New("substrate: forwarder policy requires at least one atespace")
	}
	return p, nil
}

// Check validates Ate-Target-Actor header values against the allowlisted atespaces.
// Returns an empty string when admitted, or a refusal reason otherwise.
func (p ForwarderPolicy) Check(values []string) string {
	if len(values) != 1 {
		return "exactly one ate-target-actor header is required"
	}
	atespace, name, ok := strings.Cut(strings.TrimSpace(values[0]), "/")
	if !ok || !dnsLabelRE.MatchString(atespace) || !dnsLabelRE.MatchString(name) {
		return "ate-target-actor must be <atespace>/<actor> with DNS-label segments"
	}
	if !p[atespace] {
		return "atespace " + atespace + " is not permitted by this forwarder"
	}
	return ""
}

// NewForwarderHandler returns an HTTP reverse proxy handler that validates
// Ate-Target-Actor against policy and forwards admitted requests to upstream
// (atenet-router) over transport.
func NewForwarderHandler(policy ForwarderPolicy, upstream *url.URL, transport http.RoundTripper) (http.Handler, error) {
	if len(policy) == 0 {
		return nil, errors.New("substrate: empty forwarder policy")
	}
	if upstream == nil || upstream.Host == "" {
		return nil, errors.New("substrate: valid upstream URL is required")
	}
	if transport == nil {
		return nil, errors.New("substrate: transport is required")
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(upstream)
			r.Out.Host = upstream.Host
		},
		Transport:     transport,
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			writeJSONError(w, http.StatusBadGateway, "aterouter forward error: "+err.Error())
		},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reason := policy.Check(r.Header.Values(protocol.HeaderTargetActor)); reason != "" {
			writeJSONError(w, http.StatusForbidden, reason)
			return
		}
		proxy.ServeHTTP(w, r)
	}), nil
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
