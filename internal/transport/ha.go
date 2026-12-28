package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	v "agentcd/api/v1alpha1"
)

// Standbys relay one hop to the elected Pod. Reusing the service certificate
// avoids trusting arbitrary Pod certificates with a caller's bearer token.
func PeerTransport(leaf *x509.Certificate, name string) (*http.Transport, error) {
	if leaf == nil || leaf.VerifyHostname(name) != nil {
		return nil, errors.New("controller TLS certificate must cover " + name)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12, ServerName: name, RootCAs: roots,
			VerifyConnection: func(s tls.ConnectionState) error {
				if !bytes.Equal(leaf.Raw, s.PeerCertificates[0].Raw) {
					return errors.New("peer serving certificate mismatch")
				}
				return nil
			},
		},
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		TLSHandshakeTimeout: 3 * time.Second, IdleConnTimeout: 60 * time.Second, MaxIdleConnsPerHost: 16,
		ResponseHeaderTimeout: 55 * time.Second,
	}, nil
}

type Leadership interface {
	Active() bool
	Peer(context.Context) string
}

func (s *Server) HA(standby context.Context, term Leadership, peers http.RoundTripper, port string) http.Handler {
	local := s.Handler()
	const hop = "X-Agentcd-Relayed"
	unavailable := func(w http.ResponseWriter, r *http.Request, _ error) {
		w.Header().Set("Retry-After", "2")
		failure(w, r, v.Err(503, "RECOVERING", "leader unavailable, retry with the original request ID"))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			local.ServeHTTP(w, r)
			return
		}
		active := term.Active()
		if r.URL.Path == "/leaderz" {
			if !active || !s.Engine.Ready.Load() {
				unavailable(w, r, nil)
				return
			}
			send(w, 200, map[string]bool{"leader": true})
			return
		}
		if active {
			local.ServeHTTP(w, r)
			return
		}
		if standby.Err() != nil || peers == nil || len(r.Header.Values(hop)) > 0 {
			unavailable(w, r, nil)
			return
		}
		host := term.Peer(r.Context())
		if host == "" {
			unavailable(w, r, nil)
			return
		}
		dest := &url.URL{Scheme: "https", Host: net.JoinHostPort(host, port)}
		if r.URL.Path == "/readyz" {
			ctx, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, dest.String()+"/leaderz", nil)
			resp, err := peers.RoundTrip(req)
			if err != nil {
				unavailable(w, r, err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				unavailable(w, r, nil)
				return
			}
			send(w, 200, map[string]bool{"ready": true})
			return
		}
		// An established upstream connection can hang for the full response
		// timeout when the leader's node freezes. Once this Pod is elected,
		// abort its previous relays and return a retryable response.
		relay, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(standby, cancel)
		defer stop()
		proxy := httputil.ReverseProxy{Transport: peers, ErrorHandler: unavailable, Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(dest)
			p.Out = p.Out.WithContext(relay)
			// Exactly the leader's query parser should decide what is valid.
			p.Out.URL.RawQuery = p.In.URL.RawQuery
			p.Out.Header.Set(hop, "1")
		}}
		proxy.ServeHTTP(w, r)
	})
}
