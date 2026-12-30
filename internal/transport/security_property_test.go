package transport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/controller"
)

type secPropTerm struct {
	mu    sync.Mutex
	peer  string
	calls atomic.Int32
}

func (t *secPropTerm) Active() bool { return false }
func (t *secPropTerm) Peer(context.Context) string {
	t.calls.Add(1)
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.peer
}
func (t *secPropTerm) setPeer(p string) {
	t.mu.Lock()
	t.peer = p
	t.mu.Unlock()
}

type secPropRT func(*http.Request) (*http.Response, error)

func (f secPropRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type secPropDrainBody struct {
	r      *strings.Reader
	readN  int
	eof    bool
	closed bool
}

func (b *secPropDrainBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.readN += n
	if err == io.EOF {
		b.eof = true
	}
	return n, err
}
func (b *secPropDrainBody) Close() error {
	b.closed = true
	return nil
}

func secPropRandString(rng *rand.Rand, n int) string {
	const alpha = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-~"
	b := make([]byte, n)
	for i := range b {
		b[i] = alpha[rng.IntN(len(alpha))]
	}
	return string(b)
}

func TestPropertySEC04StandbyRejectsUnauthenticatedWithoutPeerOrRelay(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec04b22, 0x57aadb70))
	methods := []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodOptions, http.MethodHead}
	nonProbePaths := []string{
		"/v1/whoami", "/v1/apps", "/v1/releases", "/v1/runs", "/v1/inbox",
		"/v1/requests/req-1", "/v1/apps/shop/orders", "/metrics", "/",
		"/healthz/extra", "/readyz/extra", "/leaderz/extra", "/v1/leaderz",
	}
	badSchemes := []string{"Basic", "Digest", "Token", "ApiKey", "HMAC", "Negotiate", "Bearer2"}

	s := Server{Engine: &controller.Engine{}}
	term := &secPropTerm{peer: "10.0.0.10"}
	var relays atomic.Int32
	peers := secPropRT(func(*http.Request) (*http.Response, error) {
		relays.Add(1)
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})
	handler := s.HA(t.Context(), term, peers, "8443")

	const iterations = 300
	for i := range iterations {
		method := methods[rng.IntN(len(methods))]
		path := nonProbePaths[rng.IntN(len(nonProbePaths))]
		if rng.IntN(2) == 0 {
			path += "?q=" + secPropRandString(rng, 1+rng.IntN(16))
		}
		var hdr string
		kind := ""
		switch rng.IntN(6) {
		case 0:
			kind = "missing"
		case 1:
			kind = "non-bearer-scheme"
			hdr = badSchemes[rng.IntN(len(badSchemes))] + " " + secPropRandString(rng, 1+rng.IntN(64))
		case 2:
			kind = "bare-bearer"
			hdr = "Bearer"
		case 3:
			kind = "empty-bearer"
			hdr = "Bearer "
		case 4:
			kind = "oversized-bearer"
			// Strictly > 16384 bytes
			hdr = "Bearer " + strings.Repeat("a", 16385+rng.IntN(8192))
		case 5:
			kind = "no-space-garbage"
			hdr = secPropRandString(rng, 1+rng.IntN(64))
		}

		req := httptest.NewRequest(method, path, nil)
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		if rng.IntN(4) == 0 {
			req.Header.Set("X-Agentcd-Relayed", "1")
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("iter=%d kind=%s method=%s path=%s hdrLen=%d: got status %d, want 401; body=%s",
				i, kind, method, path, len(hdr), rec.Code, rec.Body.String())
		}
		if rec.Header().Get("WWW-Authenticate") == "" {
			t.Fatalf("iter=%d kind=%s method=%s path=%s: missing WWW-Authenticate header", i, kind, method, path)
		}
		if !strings.Contains(rec.Body.String(), "UNAUTHENTICATED") {
			t.Fatalf("iter=%d kind=%s method=%s path=%s: body missing UNAUTHENTICATED: %s", i, kind, method, path, rec.Body.String())
		}
		if got := term.calls.Load(); got != 0 {
			t.Fatalf("SEC-04 violation iter=%d kind=%s method=%s path=%s: triggered %d term.Peer calls (want 0)", i, kind, method, path, got)
		}
		if got := relays.Load(); got != 0 {
			t.Fatalf("SEC-04 violation iter=%d kind=%s method=%s path=%s: triggered %d upstream relays (want 0)", i, kind, method, path, got)
		}
	}
}

func TestPropertySEC04StandbyPeerCacheInvalidationAndReadyzDrain(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5ec04c33, 0xca00e444))
	proxyErrs := []error{io.EOF, io.ErrUnexpectedEOF, net.ErrClosed, context.DeadlineExceeded, errors.New("dial tcp: connection refused")}
	bearerCases := []string{"Bearer", "bearer", "BEARER", "BeArEr"}

	const trials = 40
	for trial := range trials {
		s := Server{Engine: &controller.Engine{}}
		initialPeer := fmt.Sprintf("10.0.%d.1", trial%200+1)
		rotatedPeer := fmt.Sprintf("10.0.%d.2", trial%200+1)
		term := &secPropTerm{peer: initialPeer}

		var mu sync.Mutex
		var nextProxyErr error
		var readyStatus int
		var readyBodyLen int
		var lastReadyBody *secPropDrainBody
		var lastDestHost string

		peers := secPropRT(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			lastDestHost = r.URL.Host
			if r.URL.Path == "/leaderz" {
				st, blen, perr := readyStatus, readyBodyLen, nextProxyErr
				nextProxyErr = nil
				mu.Unlock()
				if perr != nil {
					return nil, perr
				}
				b := &secPropDrainBody{r: strings.NewReader(strings.Repeat("r", blen))}
				mu.Lock()
				lastReadyBody = b
				mu.Unlock()
				return &http.Response{StatusCode: st, Header: make(http.Header), Body: b}, nil
			}
			perr := nextProxyErr
			nextProxyErr = nil
			mu.Unlock()
			if perr != nil {
				return nil, perr
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
			}, nil
		})

		handler := s.HA(t.Context(), term, peers, "8443")

		// 1. Burst of B in [2, 12] valid Bearer requests reuses cached Peer within peerCacheTTL.
		burst := 2 + rng.IntN(11)
		t0 := time.Now()
		callsBefore := term.calls.Load()
		for j := range burst {
			tokLen := 1 + rng.IntN(128)
			if j == 0 && trial%5 == 0 {
				tokLen = 16384 // Exact maximum boundary accepted.
			}
			req := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
			req.Header.Set("Authorization", bearerCases[rng.IntN(len(bearerCases))]+" "+secPropRandString(rng, tokLen))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("trial=%d burst=%d tokLen=%d: got %d, want 200; body=%s", trial, j, tokLen, rec.Code, rec.Body.String())
			}
		}
		if time.Since(t0) < peerCacheTTL-50*time.Millisecond {
			if delta := term.calls.Load() - callsBefore; delta != 1 {
				t.Fatalf("trial=%d burst=%d: expected 1 cached Peer lookup, got %d", trial, burst, delta)
			}
		}

		// 2. Proxy error must return 503 with Retry-After AND immediately invalidate Peer cache.
		term.setPeer(rotatedPeer)
		perr := proxyErrs[rng.IntN(len(proxyErrs))]
		mu.Lock()
		nextProxyErr = perr
		mu.Unlock()
		callsBeforeErr := term.calls.Load()
		req := httptest.NewRequest(http.MethodPost, "/v1/releases", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+secPropRandString(rng, 16))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
			t.Fatalf("trial=%d proxyErr=%v: got status=%d retryAfter=%q", trial, perr, rec.Code, rec.Header().Get("Retry-After"))
		}

		// Next valid request MUST re-query term.Peer immediately (not wait peerCacheTTL) and reach rotatedPeer.
		req = httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
		req.Header.Set("Authorization", "Bearer "+secPropRandString(rng, 16))
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		mu.Lock()
		gotHost := lastDestHost
		mu.Unlock()
		if rec.Code != http.StatusOK || term.calls.Load() <= callsBeforeErr || gotHost != net.JoinHostPort(rotatedPeer, "8443") {
			t.Fatalf("trial=%d proxyErr=%v: peer cache not invalidated: code=%d calls=%d->%d host=%s want=%s",
				trial, perr, rec.Code, callsBeforeErr, term.calls.Load(), gotHost, net.JoinHostPort(rotatedPeer, "8443"))
		}

		// 3. /readyz response body draining (bounded up to 4096B) and cache invalidation on non-200 / error.
		bodyLen := []int{0, 1, 16, 512, 4095, 4096, 4097, 8192}[rng.IntN(8)]
		if rng.IntN(2) == 0 {
			bodyLen = rng.IntN(6000)
		}
		statusChoices := []int{http.StatusOK, http.StatusOK, http.StatusServiceUnavailable, http.StatusInternalServerError}
		st := statusChoices[rng.IntN(len(statusChoices))]
		mu.Lock()
		readyStatus = st
		readyBodyLen = bodyLen
		lastReadyBody = nil
		mu.Unlock()

		callsBeforeReadyz := term.calls.Load()
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		mu.Lock()
		rb := lastReadyBody
		mu.Unlock()
		if rb == nil {
			t.Fatalf("trial=%d status=%d bodyLen=%d: /readyz did not hit upstream /leaderz", trial, st, bodyLen)
		}
		if !rb.closed {
			t.Fatalf("trial=%d status=%d bodyLen=%d: /readyz leaked unclosed response body", trial, st, bodyLen)
		}
		wantRead := min(bodyLen, 4096)
		if rb.readN != wantRead {
			t.Fatalf("trial=%d status=%d bodyLen=%d: /readyz drained %d bytes, want %d", trial, st, bodyLen, rb.readN, wantRead)
		}
		if bodyLen < 4096 && !rb.eof {
			t.Fatalf("trial=%d status=%d bodyLen=%d: /readyz did not drain body to EOF", trial, st, bodyLen)
		}
		if st == http.StatusOK {
			if rec.Code != http.StatusOK {
				t.Fatalf("trial=%d bodyLen=%d: /readyz got %d, want 200", trial, bodyLen, rec.Code)
			}
		} else {
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("trial=%d status=%d bodyLen=%d: /readyz got %d, want 503", trial, st, bodyLen, rec.Code)
			}
			// Non-200 /readyz must also invalidate Peer cache so next request calls term.Peer again.
			req = httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
			req.Header.Set("Authorization", "Bearer "+secPropRandString(rng, 12))
			rec = httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || term.calls.Load() <= callsBeforeReadyz {
				t.Fatalf("trial=%d status=%d: non-200 /readyz did not invalidate peer cache: code=%d calls=%d->%d",
					trial, st, rec.Code, callsBeforeReadyz, term.calls.Load())
			}
		}
	}
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

type timeoutNetErr struct{}

func (timeoutNetErr) Error() string   { return "i/o timeout" }
func (timeoutNetErr) Timeout() bool   { return true }
func (timeoutNetErr) Temporary() bool { return true }

func TestCommandBodyErrorClassificationStandbyCapAndEmptyPeerCert(t *testing.T) {
	eng := &controller.Engine{}
	eng.Ready.Store(true)
	s := &Server{
		Engine: eng,
		Auth:   func(context.Context, string) (string, error) { return "agent", nil },
	}
	h := s.Handler()

	// 1. Oversized body -> 413 COMMAND_TOO_LARGE
	bigReq := httptest.NewRequest(http.MethodPost, "/v1/releases", strings.NewReader(strings.Repeat("a", v.MaxCommand+16)))
	bigReq.Header.Set("Authorization", "Bearer tok")
	bigRec := httptest.NewRecorder()
	h.ServeHTTP(bigRec, bigReq)
	if bigRec.Code != http.StatusRequestEntityTooLarge || !strings.Contains(bigRec.Body.String(), "COMMAND_TOO_LARGE") {
		t.Fatalf("oversized body: code=%d body=%s", bigRec.Code, bigRec.Body.String())
	}

	// 2. Truncated/broken client body -> 400 INVALID_REQUEST_BODY (not 413)
	eofReq := httptest.NewRequest(http.MethodPost, "/v1/releases", errReader{io.ErrUnexpectedEOF})
	eofReq.Header.Set("Authorization", "Bearer tok")
	eofRec := httptest.NewRecorder()
	h.ServeHTTP(eofRec, eofReq)
	if eofRec.Code != http.StatusBadRequest || !strings.Contains(eofRec.Body.String(), "INVALID_REQUEST_BODY") {
		t.Fatalf("truncated body: code=%d body=%s", eofRec.Code, eofRec.Body.String())
	}

	// 3. Timed-out body read -> 408 REQUEST_TIMEOUT (not 413)
	toReq := httptest.NewRequest(http.MethodPost, "/v1/releases", errReader{timeoutNetErr{}})
	toReq.Header.Set("Authorization", "Bearer tok")
	toRec := httptest.NewRecorder()
	h.ServeHTTP(toRec, toReq)
	if toRec.Code != http.StatusRequestTimeout || !strings.Contains(toRec.Body.String(), "REQUEST_TIMEOUT") {
		t.Fatalf("timeout body: code=%d body=%s", toRec.Code, toRec.Body.String())
	}

	// 4. Standby HA relay rejects oversized POST bodies with 413 without thrashing peer cache.
	term := &secPropTerm{peer: "10.0.0.20"}
	var upstreamHits atomic.Int32
	peers := secPropRT(func(r *http.Request) (*http.Response, error) {
		upstreamHits.Add(1)
		if r.Body != nil {
			if _, err := io.ReadAll(r.Body); err != nil {
				return nil, err
			}
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
	})
	ha := s.HA(t.Context(), term, peers, "8443")

	// Warm peer cache.
	warm := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
	warm.Header.Set("Authorization", "Bearer tok")
	ha.ServeHTTP(httptest.NewRecorder(), warm)
	callsAfterWarm := term.calls.Load()

	// Oversized known Content-Length rejected before hitting upstream.
	clReq := httptest.NewRequest(http.MethodPost, "/v1/releases", strings.NewReader(strings.Repeat("x", v.MaxCommand+32)))
	clReq.Header.Set("Authorization", "Bearer tok")
	clRec := httptest.NewRecorder()
	ha.ServeHTTP(clRec, clReq)
	if clRec.Code != http.StatusRequestEntityTooLarge || upstreamHits.Load() != 1 {
		t.Fatalf("standby known-length oversized: code=%d hits=%d", clRec.Code, upstreamHits.Load())
	}

	// Oversized unknown Content-Length (chunked) capped by MaxBytesReader -> 413 without peer cache invalidation.
	chunkReq := httptest.NewRequest(http.MethodPost, "/v1/releases", io.NopCloser(strings.NewReader(strings.Repeat("y", v.MaxCommand+32))))
	chunkReq.ContentLength = -1
	chunkReq.Header.Set("Authorization", "Bearer tok")
	chunkRec := httptest.NewRecorder()
	ha.ServeHTTP(chunkRec, chunkReq)
	if chunkRec.Code != http.StatusRequestEntityTooLarge || !strings.Contains(chunkRec.Body.String(), "COMMAND_TOO_LARGE") {
		t.Fatalf("standby chunked oversized: code=%d body=%s", chunkRec.Code, chunkRec.Body.String())
	}
	checkReq := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
	checkReq.Header.Set("Authorization", "Bearer tok")
	ha.ServeHTTP(httptest.NewRecorder(), checkReq)
	if term.calls.Load() != callsAfterWarm {
		t.Fatalf("oversized standby POST invalidated peer cache: calls %d -> %d", callsAfterWarm, term.calls.Load())
	}

	// 5. PeerTransport VerifyConnection handles empty PeerCertificates without panic.
	key, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "agentcd.agentcd.svc"},
		DNSNames:     []string{"agentcd.agentcd.svc"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(cryptorand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pt, err := PeerTransport(leaf, "agentcd.agentcd.svc")
	if err != nil {
		t.Fatal(err)
	}
	if err := pt.TLSClientConfig.VerifyConnection(tls.ConnectionState{}); err == nil {
		t.Fatal("VerifyConnection accepted empty PeerCertificates")
	}
}
