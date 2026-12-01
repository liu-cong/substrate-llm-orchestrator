package substrate

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

type testPKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPEM  []byte
	caFile string
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ate-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatalf("write CA file: %v", err)
	}
	return &testPKI{caCert: caCert, caKey: caKey, caPEM: caPEM, caFile: caFile}
}

func (p *testPKI) issueServerCert(t *testing.T, dnsName string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(10),
		Subject:      pkix.Name{CommonName: dnsName},
		DNSNames:     []string{dnsName, "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("parse server key pair: %v", err)
	}
	return tlsCert
}

func (p *testPKI) writeClientBundle(t *testing.T, path string, serial int64, cn string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatalf("create client cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal client key: %v", err)
	}
	// Pod certificate credential bundles store private key followed by cert chain.
	bundlePEM := append(
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...,
	)
	if err := os.WriteFile(path, bundlePEM, 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}
}

func TestAterouterTransportRotatingMTLSAndHostScoping(t *testing.T) {
	pki := newTestPKI(t)
	bundlePath := filepath.Join(t.TempDir(), "credential-bundle.pem")
	pki.writeClientBundle(t, bundlePath, 101, "spiffe-client-v1")

	caPool, err := CertPool(pki.caFile)
	if err != nil {
		t.Fatalf("CertPool: %v", err)
	}

	routerSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "missing client cert", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(r.TLS.PeerCertificates[0].Subject.CommonName))
	}))
	routerSrv.TLS = &tls.Config{
		Certificates: []tls.Certificate{pki.issueServerCert(t, "atenet-router.ate-system.svc")},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
		MinVersion:   tls.VersionTLS12,
	}
	routerSrv.StartTLS()
	defer routerSrv.Close()

	plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("plain-ok"))
	}))
	defer plainSrv.Close()

	rt, err := NewAterouterTransport(AterouterTransportConfig{
		BaseURL:    routerSrv.URL,
		ServerName: "atenet-router.ate-system.svc",
		CAFile:     pki.caFile,
		CertFile:   bundlePath,
	})
	if err != nil {
		t.Fatalf("NewAterouterTransport: %v", err)
	}

	client := &http.Client{Transport: rt}
	resp, err := client.Get(routerSrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("initial mTLS GET: %v", err)
	}
	body1, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body1) != "spiffe-client-v1" {
		t.Fatalf("got client CN %q, want spiffe-client-v1", body1)
	}

	// Host-scoped transport must still allow plain HTTP calls to other hosts (for example the inference router).
	plainResp, err := client.Get(plainSrv.URL)
	if err != nil {
		t.Fatalf("plain GET via scoped transport: %v", err)
	}
	plainBody, _ := io.ReadAll(plainResp.Body)
	plainResp.Body.Close()
	if string(plainBody) != "plain-ok" {
		t.Fatalf("plain body = %q, want plain-ok", plainBody)
	}

	// Rotate client credential bundle on disk with a new cert and modTime, close idle conns so a new handshake runs.
	pki.writeClientBundle(t, bundlePath, 102, "spiffe-client-v2")
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(bundlePath, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	if scoped, ok := rt.(*scopedAterouterTransport); ok {
		if ht, ok := scoped.routerRT.(*http.Transport); ok {
			ht.CloseIdleConnections()
		}
	}

	resp2, err := client.Get(routerSrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("rotated mTLS GET: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if string(body2) != "spiffe-client-v2" {
		t.Fatalf("rotated client CN = %q, want spiffe-client-v2", body2)
	}

	// Verify DialAterouterContext dials mTLS with the rotated client cert for CONNECT tunnels.
	u, err := url.Parse(routerSrv.URL)
	if err != nil {
		t.Fatalf("parse router URL: %v", err)
	}
	dialer, ok := rt.(interface {
		DialAterouterContext(ctx context.Context, network, addr string) (net.Conn, error)
	})
	if !ok {
		t.Fatalf("expected DialAterouterContext on %T", rt)
	}
	conn, err := dialer.DialAterouterContext(context.Background(), "tcp", u.Host)
	if err != nil {
		t.Fatalf("DialAterouterContext: %v", err)
	}
	_ = conn.Close()
}

func TestAterouterTransportPlainForwarderModeAndValidation(t *testing.T) {
	// Plain HTTP mode must succeed with zero TLS files.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.Header.Get(protocol.HeaderTargetActor)))
	}))
	defer srv.Close()

	rt, err := NewAterouterTransport(AterouterTransportConfig{
		BaseURL: srv.URL,
	})
	if err != nil {
		t.Fatalf("plain NewAterouterTransport: %v", err)
	}

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/exec", nil)
	req.Header.Set(protocol.HeaderTargetActor, "default/actor-1")
	resp, err := (&http.Client{Transport: rt}).Do(req)
	if err != nil {
		t.Fatalf("plain GET: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(b) != "default/actor-1" {
		t.Fatalf("got %q, want default/actor-1", b)
	}

	// Boundary validation checks.
	if _, err := NewAterouterTransport(AterouterTransportConfig{}); err == nil {
		t.Fatal("expected error for empty BaseURL")
	}
	if _, err := NewAterouterTransport(AterouterTransportConfig{BaseURL: "https://atenet-router.ate-system.svc:443"}); err == nil {
		t.Fatal("expected error for HTTPS without CAFile")
	}
	if _, err := NewAterouterTransport(AterouterTransportConfig{BaseURL: "ftp://invalid.host"}); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
}

func TestForwarderHandlerPolicyEnforcement(t *testing.T) {
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("forwarded:" + r.Header.Get(protocol.HeaderTargetActor)))
	}))
	defer upstreamSrv.Close()

	u, err := url.Parse(upstreamSrv.URL)
	if err != nil {
		t.Fatalf("parse upstream: %v", err)
	}
	policy, err := NewForwarderPolicy("default")
	if err != nil {
		t.Fatalf("NewForwarderPolicy: %v", err)
	}
	h, err := NewForwarderHandler(policy, u, http.DefaultTransport)
	if err != nil {
		t.Fatalf("NewForwarderHandler: %v", err)
	}
	fwdSrv := httptest.NewServer(h)
	defer fwdSrv.Close()

	// Allowed atespace succeeds.
	reqOK, _ := http.NewRequest(http.MethodPost, fwdSrv.URL+"/v1alpha/tools/exec", nil)
	reqOK.Header.Set(protocol.HeaderTargetActor, "default/sess-1")
	respOK, err := http.DefaultClient.Do(reqOK)
	if err != nil {
		t.Fatalf("allowed request: %v", err)
	}
	bodyOK, _ := io.ReadAll(respOK.Body)
	respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK || string(bodyOK) != "forwarded:default/sess-1" {
		t.Fatalf("allowed status=%d body=%q", respOK.StatusCode, bodyOK)
	}

	// Disallowed atespace rejected with 403.
	reqDeny, _ := http.NewRequest(http.MethodPost, fwdSrv.URL+"/v1alpha/tools/exec", nil)
	reqDeny.Header.Set(protocol.HeaderTargetActor, "other-tenant/sess-1")
	respDeny, err := http.DefaultClient.Do(reqDeny)
	if err != nil {
		t.Fatalf("denied request: %v", err)
	}
	respDeny.Body.Close()
	if respDeny.StatusCode != http.StatusForbidden {
		t.Fatalf("disallowed atespace status=%d, want 403", respDeny.StatusCode)
	}

	// Duplicate headers rejected with 403.
	reqDup, _ := http.NewRequest(http.MethodPost, fwdSrv.URL+"/v1alpha/tools/exec", nil)
	reqDup.Header.Add(protocol.HeaderTargetActor, "default/sess-1")
	reqDup.Header.Add(protocol.HeaderTargetActor, "default/sess-2")
	respDup, err := http.DefaultClient.Do(reqDup)
	if err != nil {
		t.Fatalf("dup request: %v", err)
	}
	respDup.Body.Close()
	if respDup.StatusCode != http.StatusForbidden {
		t.Fatalf("duplicate header status=%d, want 403", respDup.StatusCode)
	}
}
