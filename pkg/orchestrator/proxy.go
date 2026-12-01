package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/liu-cong/substrate-llm-orchestrator/pkg/protocol"
)

type proxyContextKey struct{}

type proxyCallContext struct {
	targetActor string
	wakeWaitMs  float64
	session     *sessionRecord
}

type aterouterConnDialer interface {
	DialAterouterContext(ctx context.Context, network, addr string) (net.Conn, error)
}

type restoredReadCloser struct {
	io.Reader
	io.Closer
}

func (o *Orchestrator) newReverseProxy() *httputil.ReverseProxy {
	transport := o.cfg.HTTPClient.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	return &httputil.ReverseProxy{
		Transport:     transport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(o.upstreamURL)
			pr.Out.Host = o.upstreamURL.Host
			if pctx, ok := pr.In.Context().Value(proxyContextKey{}).(proxyCallContext); ok && pctx.targetActor != "" {
				pr.Out.Header.Set(protocol.HeaderTargetActor, pctx.targetActor)
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			pctx, ok := resp.Request.Context().Value(proxyContextKey{}).(proxyCallContext)
			if !ok {
				return nil
			}
			if resp.StatusCode < 300 && pctx.session != nil {
				o.mu.Lock()
				if !pctx.session.state.IsTerminal() {
					pctx.session.actorState = protocol.ActorStateRunning
				}
				o.mu.Unlock()
			}
			resp.Header.Set("X-Orchestrator-Wake-Wait-Ms", fmt.Sprintf("%.3f", pctx.wakeWaitMs))
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			http.Error(w, fmt.Sprintf("aterouter proxy error: %v", err), http.StatusBadGateway)
		},
	}
}

// handleDropInProxy is the catch-all atenet-router drop-in reverse proxy
// handling every HTTP method/path as well as HTTP CONNECT tunnels.
func (o *Orchestrator) handleDropInProxy(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		o.handleConnectProxy(w, r)
		return
	}

	meta, err := protocol.ParseProxyRequestMeta(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	toolName := peekToolName(r)
	s, waitSuspend, release, errStatus, errMsg := o.acquireSessionForProxy(meta, toolName)
	if errStatus != 0 {
		http.Error(w, errMsg, errStatus)
		return
	}
	defer release()

	actorID := meta.Target.Ref.String()
	wakeWaitMs, wakeStatus, wakeMsg := o.ensureActorRunning(r.Context(), s, actorID, waitSuspend)
	if wakeStatus != 0 {
		http.Error(w, wakeMsg, wakeStatus)
		return
	}

	ctx := context.WithValue(r.Context(), proxyContextKey{}, proxyCallContext{
		targetActor: actorID,
		wakeWaitMs:  wakeWaitMs,
		session:     s,
	})
	o.reverseProxy.ServeHTTP(w, r.WithContext(ctx))
}

func (o *Orchestrator) handleConnectProxy(w http.ResponseWriter, r *http.Request) {
	meta, err := protocol.ParseProxyRequestMeta(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	connectAuthority := resolveConnectAuthority(r, meta.Target)
	s, waitSuspend, release, errStatus, errMsg := o.acquireSessionForProxy(meta, "CONNECT")
	if errStatus != 0 {
		http.Error(w, errMsg, errStatus)
		return
	}
	defer release()

	actorID := meta.Target.Ref.String()
	wakeWaitMs, wakeStatus, wakeMsg := o.ensureActorRunning(r.Context(), s, actorID, waitSuspend)
	if wakeStatus != 0 {
		http.Error(w, wakeMsg, wakeStatus)
		return
	}

	upstreamAddr := upstreamDialAddr(o.upstreamURL)
	upstreamConn, err := o.dialAterouter(r.Context(), upstreamAddr)
	if err != nil {
		http.Error(w, fmt.Sprintf("aterouter connect dial error: %v", err), http.StatusBadGateway)
		return
	}

	upHdr := make(http.Header)
	copyHeaders(upHdr, r.Header)
	upHdr.Set(protocol.HeaderTargetActor, actorID)
	upReq := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Host: connectAuthority},
		Host:   connectAuthority,
		Header: upHdr,
	}

	stopDial := context.AfterFunc(r.Context(), func() { _ = upstreamConn.Close() })
	if err := upReq.Write(upstreamConn); err != nil {
		stopDial()
		_ = upstreamConn.Close()
		http.Error(w, fmt.Sprintf("aterouter connect write error: %v", err), http.StatusBadGateway)
		return
	}

	upReader := bufio.NewReader(upstreamConn)
	upResp, err := http.ReadResponse(upReader, upReq)
	if !stopDial() {
		_ = upstreamConn.Close()
		http.Error(w, "connect canceled", http.StatusRequestTimeout)
		return
	}
	if err != nil {
		_ = upstreamConn.Close()
		http.Error(w, fmt.Sprintf("aterouter connect response error: %v", err), http.StatusBadGateway)
		return
	}
	if upResp.StatusCode < http.StatusOK || upResp.StatusCode >= http.StatusMultipleChoices {
		copyHeaders(w.Header(), upResp.Header)
		w.Header().Set("X-Orchestrator-Wake-Wait-Ms", fmt.Sprintf("%.3f", wakeWaitMs))
		w.WriteHeader(upResp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(upResp.Body, 1<<20))
		_ = upResp.Body.Close()
		_ = upstreamConn.Close()
		return
	}

	o.mu.Lock()
	if !s.state.IsTerminal() {
		s.actorState = protocol.ActorStateRunning
	}
	runCtx := o.runCtx
	o.mu.Unlock()

	hj, ok := w.(http.Hijacker)
	if !ok {
		_ = upstreamConn.Close()
		http.Error(w, "connect hijacking not supported", http.StatusNotImplemented)
		return
	}
	clientConn, clientBuf, err := hj.Hijack()
	if err != nil {
		_ = upstreamConn.Close()
		return
	}
	defer clientConn.Close()
	defer upstreamConn.Close()

	if runCtx != nil {
		stopShutdown := context.AfterFunc(runCtx, func() {
			_ = clientConn.Close()
			_ = upstreamConn.Close()
		})
		defer stopShutdown()
	}

	respLine := fmt.Sprintf("HTTP/1.1 200 Connection Established\r\nX-Orchestrator-Wake-Wait-Ms: %.3f\r\n\r\n", wakeWaitMs)
	if _, err := io.WriteString(clientConn, respLine); err != nil {
		return
	}

	closeBoth := func() {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
	}

	var wg sync.WaitGroup
	wg.Add(2)
	copyHalf := func(dst net.Conn, src io.Reader) {
		defer wg.Done()
		if _, err := io.Copy(dst, src); err != nil {
			closeBoth()
			return
		}
		if cw, ok := dst.(interface{ CloseWrite() error }); ok {
			if err := cw.CloseWrite(); err != nil {
				closeBoth()
			}
			return
		}
		closeBoth()
	}
	go copyHalf(upstreamConn, clientBuf.Reader)
	go copyHalf(clientConn, upReader)
	wg.Wait()
}

func sessionLastActivity(s *sessionRecord) time.Time {
	if s.lastToolActivity.After(s.lastLLMActivity) {
		return s.lastToolActivity
	}
	return s.lastLLMActivity
}

func (o *Orchestrator) findSessionByActorLocked(ref protocol.ActorRef) *sessionRecord {
	var best *sessionRecord
	inferredID := ref.String()
	for _, s := range o.sessions {
		if s.state.IsTerminal() || s.actorRef != ref {
			continue
		}
		if best == nil {
			best = s
			continue
		}
		sExplicit := s.sessionID != inferredID
		bestExplicit := best.sessionID != inferredID
		if sExplicit != bestExplicit {
			if sExplicit {
				best = s
			}
			continue
		}
		sAct := sessionLastActivity(s)
		bestAct := sessionLastActivity(best)
		if sAct.After(bestAct) || (sAct.Equal(bestAct) && s.sessionID < best.sessionID) {
			best = s
		}
	}
	return best
}

func (o *Orchestrator) acquireSessionForProxy(
	meta protocol.ProxyRequestMeta,
	toolName string,
) (s *sessionRecord, waitSuspend chan struct{}, release func(), errStatus int, errMsg string) {
	now := time.Now()
	actorID := meta.Target.Ref.String()

	o.mu.Lock()
	if meta.HasExplicitSessionID {
		s = o.getOrCreateSessionLocked(meta.SessionID, now)
	} else {
		s = o.findSessionByActorLocked(meta.Target.Ref)
		if s == nil {
			s = o.getOrCreateSessionLocked(actorID, now)
		}
	}
	if s.state.IsTerminal() {
		o.mu.Unlock()
		return nil, nil, nil, http.StatusGone, "session is DELETED"
	}
	o.cancelSessionTimersLocked(s)
	s.epoch++
	s.actorRef = meta.Target.Ref
	if meta.ActorRole != "" {
		s.actorRole = meta.ActorRole
	}
	s.inFlightTools++
	s.lastToolActivity = now
	s.state = protocol.SessionStateActing
	waitSuspend = s.suspendDone
	o.toolsProxied++

	// Notify the inference router of ACTING + workload duration hint asynchronously
	// when an explicit session ID is associated with this request or bound to this actor.
	if o.cfg.OptimizeEnabled && o.cfg.InferenceRouterURL != "" && !o.closed &&
		(meta.HasExplicitSessionID || s.sessionID != actorID) {
		hintMs := 0.0
		if meta.HasToolHint {
			hintMs = meta.ToolDurationHintMs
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
			ToolName:           toolName,
			ActorID:            actorID,
			ActorRole:          s.actorRole,
			Source:             "orchestrator-tool-proxy",
		}
		sessionID := s.sessionID
		o.wg.Add(1)
		go func(sid string, reqUpd protocol.SessionStateUpdateRequest) {
			defer o.wg.Done()
			defer actCancel()
			_ = o.notifyRouterSessionState(actCtx, sid, reqUpd)
		}(sessionID, upd)
	}
	o.mu.Unlock()

	release = func() {
		o.mu.Lock()
		if s.inFlightTools > 0 {
			s.inFlightTools--
		}
		s.lastToolActivity = time.Now()
		o.mu.Unlock()
	}
	return s, waitSuspend, release, 0, ""
}

func (o *Orchestrator) ensureActorRunning(
	ctx context.Context,
	s *sessionRecord,
	actorID string,
	waitSuspend chan struct{},
) (orchWakeWaitMs float64, errStatus int, errMsg string) {
	if !o.cfg.OptimizeEnabled {
		return 0, 0, ""
	}
	if waitSuspend != nil {
		wakeStart := time.Now()
		select {
		case <-waitSuspend:
			orchWakeWaitMs += o.clock.VirtualMs(time.Since(wakeStart))
		case <-ctx.Done():
			return orchWakeWaitMs, http.StatusRequestTimeout, "canceled waiting for suspend"
		}
	}

	for {
		o.mu.Lock()
		if s.state.IsTerminal() {
			o.mu.Unlock()
			return orchWakeWaitMs, http.StatusGone, "session is DELETED"
		}
		if s.actorState == protocol.ActorStateRunning {
			o.mu.Unlock()
			return orchWakeWaitMs, 0, ""
		}
		if waitPrewarm := s.prewarmDone; waitPrewarm != nil {
			o.mu.Unlock()
			wakeStart := time.Now()
			select {
			case <-waitPrewarm:
				orchWakeWaitMs += o.clock.VirtualMs(time.Since(wakeStart))
			case <-ctx.Done():
				return orchWakeWaitMs, http.StatusRequestTimeout, "canceled waiting for prewarm"
			}
			continue
		}
		resCh := make(chan struct{})
		s.prewarmDone = resCh
		o.mu.Unlock()

		wakeStart := time.Now()
		resumeErr := o.callAteResume(ctx, actorID)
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
			return orchWakeWaitMs, http.StatusBadGateway, fmt.Sprintf("resume actor failed: %v", resumeErr)
		}
		return orchWakeWaitMs, 0, ""
	}
}

func (o *Orchestrator) dialAterouter(ctx context.Context, addr string) (net.Conn, error) {
	if d, ok := o.cfg.HTTPClient.Transport.(aterouterConnDialer); ok {
		return d.DialAterouterContext(ctx, "tcp", addr)
	}
	var dialer net.Dialer
	if strings.EqualFold(o.upstreamURL.Scheme, "https") {
		var tlsCfg *tls.Config
		if ht, ok := o.cfg.HTTPClient.Transport.(*http.Transport); ok && ht != nil {
			if ht.DialTLSContext != nil {
				return ht.DialTLSContext(ctx, "tcp", addr)
			}
			if ht.TLSClientConfig != nil {
				tlsCfg = ht.TLSClientConfig.Clone()
			}
		}
		if tlsCfg == nil {
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		if tlsCfg.ServerName == "" {
			tlsCfg.ServerName = o.upstreamURL.Hostname()
		}
		tlsCfg.NextProtos = []string{"http/1.1"}
		rawConn, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		tlsConn := tls.Client(rawConn, tlsCfg)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = rawConn.Close()
			return nil, err
		}
		return tlsConn, nil
	}
	if ht, ok := o.cfg.HTTPClient.Transport.(*http.Transport); ok && ht != nil && ht.DialContext != nil {
		return ht.DialContext(ctx, "tcp", addr)
	}
	return dialer.DialContext(ctx, "tcp", addr)
}

func upstreamDialAddr(u *url.URL) string {
	if u.Port() != "" {
		return u.Host
	}
	if strings.EqualFold(u.Scheme, "https") {
		return net.JoinHostPort(u.Hostname(), "443")
	}
	return net.JoinHostPort(u.Hostname(), "80")
}

func resolveConnectAuthority(r *http.Request, target protocol.TargetActor) string {
	authority := strings.TrimSpace(r.Host)
	if authority == "" && r.URL != nil {
		authority = strings.TrimSpace(r.URL.Host)
	}
	host := authority
	portStr := ""
	if h, p, err := net.SplitHostPort(authority); err == nil {
		host = h
		portStr = p
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	}
	if host == "" {
		host = target.Ref.Actor
	}
	if target.Port != 0 {
		portStr = strconv.Itoa(target.Port)
	} else if portStr == "" {
		portStr = "80"
	}
	return net.JoinHostPort(host, portStr)
}

func peekToolName(r *http.Request) string {
	if name := strings.TrimSpace(r.Header.Get("X-Tool-Name")); name != "" {
		return name
	}
	if r.Method != http.MethodPost || r.URL == nil || r.URL.Path != "/v1alpha/tools/exec" || r.Body == nil {
		return ""
	}
	const maxPeek = 64 << 10
	buf, err := io.ReadAll(io.LimitReader(r.Body, maxPeek))
	r.Body = &restoredReadCloser{
		Reader: io.MultiReader(bytes.NewReader(buf), r.Body),
		Closer: r.Body,
	}
	if err != nil || len(buf) == 0 {
		return ""
	}
	var parsed struct {
		ToolName string `json:"tool_name"`
	}
	if json.Unmarshal(buf, &parsed) == nil {
		return strings.TrimSpace(parsed.ToolName)
	}
	return ""
}
