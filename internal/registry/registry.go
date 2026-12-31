// Package registry imports OCI image digests from administrator-bound sources.
package registry

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
)

const (
	maxConcurrentReads, maxManifestBatch, pollTimeout, mergeReserve = 4, 256, 45 * time.Second, 5 * time.Second
	maxRedirects, maxTokenResponseBytes, maxHostPatterns            = 3, 64 << 10, 32
	ociManifest, ociIndex, dockerManifest, dockerList               = "application/vnd.oci.image.manifest.v1+json", "application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.v2+json", "application/vnd.docker.distribution.manifest.list.v2+json"
	accept                                                          = ociManifest + ", " + ociIndex + ", " + dockerManifest + ", " + dockerList
)

type (
	IPResolver interface {
		LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
	}
	Source struct {
		VerifyOnly     bool     `json:"verifyOnly,omitempty"`
		Target         v.Target `json:"target"`
		Repository     string   `json:"repository"`
		Interval       int      `json:"intervalSeconds"`
		CAFile         string   `json:"caFile,omitempty"`
		UseSystemRoots bool     `json:"useSystemRoots,omitempty"`
		BearerToken    string   `json:"bearerToken,omitempty"`
		Username       string   `json:"username,omitempty"`
		Password       string   `json:"password,omitempty"`
		PlainHTTP      bool     `json:"plainHTTP,omitempty"`
		AuthHosts      []string `json:"authHosts,omitempty"`
		RedirectHosts  []string `json:"redirectHosts,omitempty"`
	}
	Status struct {
		Checked  time.Time `json:"checkedAt"`
		Matched  int       `json:"matched"`
		Scanned  int       `json:"scanned"`
		More     bool      `json:"more,omitempty"`
		Added    int       `json:"added"`
		Rejected int       `json:"rejected"`
		Error    string    `json:"error,omitempty"`
	}
	Poller struct {
		clients []*client
		mu      sync.RWMutex
		status  map[v.Target]Status
	}
	Catalog interface {
		Source(context.Context, v.Target) (*v.ArtifactSource, error)
		SyncArtifacts(context.Context, v.Target, v.ArtifactSource, map[string]string) (int, int, error)
	}
	cachedToken struct {
		token   string
		expires time.Time
	}
	tokenCall struct {
		done  chan struct{}
		token string
		err   error
	}
	client struct {
		source                                                             Source
		base, name, registryHost, registryPort, nextTag, startPage, follow string
		http                                                               *http.Client
		baseTransport                                                      *http.Transport
		egressTransport                                                    *http.Transport
		requests                                                           chan struct{}
		validators                                                         map[string]string
		tokenMu                                                            sync.Mutex
		tokens                                                             map[string]cachedToken
		inflight                                                           map[string]*tokenCall
		blockedIPs                                                         []netip.Addr
		resolver                                                           IPResolver
		allowLoopback                                                      bool
		now                                                                func() time.Time
	}
	descriptor struct {
		Annotations map[string]string `json:"annotations,omitempty"`
		Media       string            `json:"mediaType"`
		Digest      string            `json:"digest"`
		Type        string            `json:"artifactType"`
	}
	manifest struct {
		Schema    int          `json:"schemaVersion"`
		Media     string       `json:"mediaType"`
		Type      string       `json:"artifactType"`
		Config    descriptor   `json:"config"`
		Layers    []descriptor `json:"layers"`
		Manifests []descriptor `json:"manifests"`
	}
)

var (
	awsIPv6IMDS       = netip.MustParseAddr("fd00:ec2::254")
	alibabaIPv4IMDS   = netip.MustParseAddr("100.100.100.200")
	ipv4Broadcast     = netip.MustParseAddr("255.255.255.255")
	cgnatPrefix       = netip.MustParsePrefix("100.64.0.0/10")
	alwaysBlockedIPs  = []netip.Prefix{netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"), netip.MustParsePrefix("100::/64"), netip.MustParsePrefix("2001::/32"), netip.MustParsePrefix("2002::/16")}
	privateSpecialIPs = []netip.Prefix{netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("2001:db8::/32")}
)

// parseNextLink parses RFC 8288 Link header(s) and returns the URI of the first
// rel="next" entry, ("" , false, nil) if all links are valid non-next relations
// (e.g. rel="prev" on the last page), or an error on malformed headers.
func parseNextLink(headers []string) (string, bool, error) {
	for _, hdr := range headers {
		if strings.TrimSpace(hdr) == "" {
			continue
		}
		i, n := 0, len(hdr)
		for i < n {
			for i < n && (isHTTPWhitespace(hdr[i]) || hdr[i] == ',') {
				i++
			}
			if i >= n {
				break
			}
			if hdr[i] != '<' {
				return "", false, errors.New("invalid registry pagination link")
			}
			i++
			uStart := i
			for i < n && hdr[i] != '>' {
				i++
			}
			if i >= n || i == uStart {
				return "", false, errors.New("invalid registry pagination link")
			}
			target := hdr[uStart:i]
			i++ // skip '>'
			isNext := false
			for i < n {
				for i < n && isHTTPWhitespace(hdr[i]) {
					i++
				}
				if i >= n {
					break
				}
				if hdr[i] == ',' {
					i++
					break
				}
				if hdr[i] != ';' {
					return "", false, errors.New("invalid registry pagination link")
				}
				i++ // skip ';'
				for i < n && isHTTPWhitespace(hdr[i]) {
					i++
				}
				kStart := i
				for i < n && isTokenByte(hdr[i]) {
					i++
				}
				if i == kStart {
					return "", false, errors.New("invalid registry pagination link")
				}
				key := strings.ToLower(hdr[kStart:i])
				for i < n && isHTTPWhitespace(hdr[i]) {
					i++
				}
				var val string
				if i < n && hdr[i] == '=' {
					i++
					for i < n && isHTTPWhitespace(hdr[i]) {
						i++
					}
					if i < n && hdr[i] == '"' {
						i++
						var b strings.Builder
						closed := false
						for i < n {
							ch := hdr[i]
							i++
							if ch == '"' {
								closed = true
								break
							}
							if ch == '\\' {
								if i >= n {
									return "", false, errors.New("invalid registry pagination link")
								}
								b.WriteByte(hdr[i])
								i++
								continue
							}
							b.WriteByte(ch)
						}
						if !closed {
							return "", false, errors.New("invalid registry pagination link")
						}
						val = b.String()
					} else {
						vStart := i
						for i < n && isTokenByte(hdr[i]) {
							i++
						}
						val = hdr[vStart:i]
					}
				}
				if key == "rel" {
					for tok := range strings.FieldsSeq(val) {
						if strings.EqualFold(tok, "next") {
							isNext = true
						}
					}
				}
			}
			if isNext {
				return target, true, nil
			}
		}
	}
	return "", false, nil
}

func isImg(m string) bool { return m == ociManifest || m == dockerManifest }
func isIdx(m string) bool { return m == ociIndex || m == dockerList }
func headerOK(h http.Header, k, w string) bool {
	return len(h.Values(k)) == 0 || len(h.Values(k)) == 1 && h.Get(k) == w
}
func validHostPattern(h string) bool {
	if len(h) == 0 || len(h) > 253 || strings.ContainsAny(h, " \t\r\n/:*@?#\\") {
		return false
	}
	if strings.HasPrefix(h, ".") {
		sub := h[1:]
		return workflow.Subdomain(sub) && strings.Contains(sub, ".")
	}
	return workflow.Subdomain(h)
}
func hostMatchesList(host string, list []string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	for _, pat := range list {
		p := strings.ToLower(strings.TrimSuffix(pat, "."))
		if p == "" {
			continue
		}
		if strings.HasPrefix(p, ".") {
			if strings.HasSuffix(h, p) && len(h) > len(p) {
				return true
			}
		} else if h == p {
			return true
		}
	}
	return false
}
func ipInPrefixes(ip netip.Addr, list []netip.Prefix) bool {
	return slices.ContainsFunc(list, func(p netip.Prefix) bool { return p.Contains(ip) })
}
func defaultBlockedIPs(podIP string) []netip.Addr {
	var blocked []netip.Addr
	for _, raw := range []string{os.Getenv("KUBERNETES_SERVICE_HOST"), podIP} {
		if ip, err := netip.ParseAddr(strings.TrimSpace(raw)); err == nil {
			ip = ip.Unmap()
			if !slices.Contains(blocked, ip) {
				blocked = append(blocked, ip)
			}
		}
	}
	return blocked
}
func (c *client) checkEgressIP(ip netip.Addr) error {
	if !ip.IsValid() || ip.Zone() != "" {
		return errors.New("egress_blocked_ip")
	}
	ip = ip.Unmap()
	if ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip == awsIPv6IMDS || ip == alibabaIPv4IMDS || ip == ipv4Broadcast || ipInPrefixes(ip, alwaysBlockedIPs) {
		return errors.New("egress_blocked_ip")
	}
	if ip.Is4() && ip.As4()[0] == 0 {
		return errors.New("egress_blocked_ip")
	}
	if slices.Contains(c.blockedIPs, ip) {
		return errors.New("egress_blocked_control_plane")
	}
	allowLoopback := c.allowLoopback || c.source.PlainHTTP
	if ip.IsLoopback() && !allowLoopback {
		return errors.New("egress_blocked_loopback")
	}
	allowPrivate := c.source.CAFile != "" || c.source.PlainHTTP
	if !allowPrivate && (ip.IsPrivate() || cgnatPrefix.Contains(ip) || ipInPrefixes(ip, privateSpecialIPs)) {
		return errors.New("egress_blocked_private")
	}
	return nil
}
func (c *client) egressDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, errors.New("egress_invalid_addr")
	}
	var ips []netip.Addr
	if parsed, perr := netip.ParseAddr(host); perr == nil {
		ips = []netip.Addr{parsed.Unmap()}
	} else {
		resolver := c.resolver
		if resolver == nil {
			resolver = net.DefaultResolver
		}
		resolved, lerr := resolver.LookupIPAddr(ctx, host)
		if lerr != nil || len(resolved) == 0 {
			return nil, errors.New("egress_dns_failed")
		}
		ips = make([]netip.Addr, 0, len(resolved))
		for _, r := range resolved {
			if addrIP, ok := netip.AddrFromSlice(r.IP); ok {
				if r.Zone != "" {
					addrIP = addrIP.WithZone(r.Zone)
				}
				ips = append(ips, addrIP.Unmap())
			}
		}
		if len(ips) == 0 {
			return nil, errors.New("egress_dns_failed")
		}
	}
	for _, ip := range ips {
		if err := c.checkEgressIP(ip); err != nil {
			return nil, err
		}
	}
	dialer := &net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
	var lastErr error
	for _, ip := range ips {
		conn, derr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if derr == nil {
			return conn, nil
		}
		lastErr = derr
	}
	return nil, cmp.Or(lastErr, errors.New("egress_dial_failed"))
}
func (c *client) nowUTC() time.Time {
	if c.now != nil {
		return c.now().UTC()
	}
	return time.Now().UTC()
}
func newClient(s Source) (out *client, err error) {
	defer contract.Catch(&err)
	s.Interval = contract.Pick(s.VerifyOnly && s.Interval == 0, 60, s.Interval)
	validHosts := func(list []string) bool {
		return len(list) <= maxHostPatterns && !slices.ContainsFunc(list, func(h string) bool { return !validHostPattern(h) })
	}
	contract.Ensuref(workflow.Target(s.Target) == nil && workflow.Repository(s.Repository) && s.Interval >= 5 && s.Interval <= 86400 && (s.Username == "") == (s.Password == "") && (s.Username == "" || s.BearerToken == "") && !strings.ContainsAny(s.BearerToken, "\r\n") && !strings.Contains(s.Username, ":") && (!s.PlainHTTP || s.BearerToken == "" && s.Username == "" && s.CAFile == "" && !s.UseSystemRoots) && (!s.UseSystemRoots || s.CAFile != "") && validHosts(s.AuthHosts) && validHosts(s.RedirectHosts), "invalid registry source configuration")
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig, tr.MaxIdleConnsPerHost = &tls.Config{MinVersion: tls.VersionTLS12}, maxConcurrentReads
	if s.CAFile != "" {
		ca, rerr := os.ReadFile(s.CAFile)
		var roots *x509.CertPool
		if s.UseSystemRoots {
			sys, serr := x509.SystemCertPool()
			contract.Ensuref(serr == nil && sys != nil, "cannot load system registry roots")
			roots = sys
		} else {
			roots = x509.NewCertPool()
		}
		contract.Ensuref(rerr == nil && roots.AppendCertsFromPEM(ca), "cannot load registry CA")
		tr.TLSClientConfig.RootCAs = roots
	}
	host, name, _ := strings.Cut(s.Repository, "/")
	regHost, regPort := host, contract.Pick(s.PlainHTTP, "80", "443")
	if h, p, splitErr := net.SplitHostPort(host); splitErr == nil {
		regHost, regPort = h, p
	}
	c := &client{
		source:        s,
		base:          contract.Pick(s.PlainHTTP, "http", "https") + "://" + host + "/v2/" + name,
		name:          name,
		registryHost:  strings.ToLower(strings.TrimSuffix(regHost, ".")),
		registryPort:  regPort,
		baseTransport: tr,
		tokens:        map[string]cachedToken{},
		inflight:      map[string]*tokenCall{},
		blockedIPs:    defaultBlockedIPs(""),
	}
	egressTr := tr.Clone()
	egressTr.Proxy = nil
	egressTr.DialContext = c.egressDialContext
	c.egressTransport = egressTr
	c.http = &http.Client{Timeout: 8 * time.Second, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return c, nil
}
func (p *Poller) SetPodIP(podIP string) {
	if p == nil || strings.TrimSpace(podIP) == "" {
		return
	}
	blocked := defaultBlockedIPs(podIP)
	for _, c := range p.clients {
		c.blockedIPs = blocked
	}
}
func Load(path string) (p *Poller, err error) {
	if path == "" {
		return nil, nil
	}
	defer contract.Catch(&err)
	data, rerr := os.ReadFile(path)
	var cfg struct {
		Sources []Source `json:"sources"`
	}
	contract.Ensuref(rerr == nil && contract.Strict(data, &cfg) == nil && len(cfg.Sources) > 0 && len(cfg.Sources) <= 1024, "expected 1..1024 readable registry sources")
	p, reqs, seen, repos := &Poller{status: map[v.Target]Status{}}, make(chan struct{}, maxConcurrentReads), map[v.Target]bool{}, map[[2]string]bool{}
	for i, s := range cfg.Sources {
		c, cerr := newClient(s)
		key := [2]string{s.Target.String(), s.Repository}
		contract.Ensuref(cerr == nil && !repos[key] && (s.VerifyOnly || !seen[s.Target]), "invalid or duplicate registry source %d", i)
		repos[key], seen[s.Target], c.requests, p.clients = true, seen[s.Target] || !s.VerifyOnly, reqs, append(p.clients, c)
	}
	return p, nil
}
func (p *Poller) Status(t v.Target) (Status, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	s, ok := p.status[t]
	return s, ok
}
func (p *Poller) Run(ctx context.Context, catalog Catalog, signals *telemetry.Signals) {
	slots := make(chan struct{}, maxConcurrentReads)
	var wg sync.WaitGroup
	for _, c := range p.clients {
		if !c.source.VerifyOnly {
			wg.Go(func() {
				defer c.http.CloseIdleConnections()
				defer c.egressTransport.CloseIdleConnections()
				timer := time.NewTimer(0)
				defer timer.Stop()
				for ; ; timer.Reset(time.Duration(c.source.Interval) * time.Second) {
					select {
					case <-ctx.Done():
						return
					case <-timer.C:
					}
					select {
					case <-ctx.Done():
						return
					case slots <- struct{}{}:
					}
					work, cancel := context.WithTimeout(ctx, pollTimeout)
					tracing, finish := signals.Registry(work)
					status := c.poll(tracing, catalog)
					finish(status.Error, status.Added, status.Rejected)
					cancel()
					<-slots
					if ctx.Err() != nil {
						return
					}
					status.Checked = time.Now().UTC()
					p.mu.Lock()
					prev := p.status[c.source.Target]
					p.status[c.source.Target] = status
					p.mu.Unlock()
					contract.DoIf(status.Error != "" && status.Error != prev.Error, func() {
						slog.Warn("registry sync incomplete", "target", c.source.Target, "reason", status.Error, "rejected", status.Rejected)
					})
				}
			})
		}
	}
	wg.Wait()
}
func (p *Poller) CheckImage(ctx context.Context, t v.Target, image string) string {
	if repo, pin, ok := strings.Cut(image, "@"); !ok || !workflow.Repository(repo) || !workflow.SHA256Digest(pin) {
		return "IMAGE_NOT_PINNED"
	} else if p != nil {
		if i := slices.IndexFunc(p.clients, func(c *client) bool { return c.source.Target == t && c.source.Repository == repo }); i >= 0 {
			return p.clients[i].checkManifest(ctx, pin, false, map[string]bool{})
		}
	}
	return "REGISTRY_NOT_CONFIGURED"
}
func isRedirectStatus(code int) bool {
	return code == http.StatusMovedPermanently || code == http.StatusFound || code == http.StatusSeeOther || code == http.StatusTemporaryRedirect || code == http.StatusPermanentRedirect
}
func isHTTPWhitespace(b byte) bool { return b == ' ' || b == '\t' }
func isTokenByte(b byte) bool {
	return b > ' ' && b < 0x7f && !strings.ContainsRune("()<>@,;:\\\"/[]?={}", rune(b))
}
func parseBearerChallenge(headers []string) (realm, service, scope string, ok bool) {
	for _, hdr := range headers {
		i, n := 0, len(hdr)
		for i < n {
			for i < n && (isHTTPWhitespace(hdr[i]) || hdr[i] == ',') {
				i++
			}
			start := i
			for i < n && isTokenByte(hdr[i]) {
				i++
			}
			if i == start {
				break
			}
			scheme := hdr[start:i]
			for i < n && isHTTPWhitespace(hdr[i]) {
				i++
			}
			isBearer := strings.EqualFold(scheme, "Bearer")
			var r, svc, sc string
			bad := false
			for i < n {
				for i < n && (isHTTPWhitespace(hdr[i]) || hdr[i] == ',') {
					i++
				}
				if i >= n {
					break
				}
				kStart := i
				for i < n && isTokenByte(hdr[i]) {
					i++
				}
				if i == kStart {
					bad = true
					break
				}
				key := hdr[kStart:i]
				ws := i
				for i < n && isHTTPWhitespace(hdr[i]) {
					i++
				}
				if i >= n || hdr[i] != '=' {
					// Next auth scheme starts at kStart.
					i = kStart
					break
				}
				_ = ws
				// RFC 7235 token68 (e.g., Negotiate base64==) for non-Bearer challenges:
				// trailing '=' padding followed by OWS, ',' or EOF is not an auth-param.
				if !isBearer {
					j := i
					for j < n && hdr[j] == '=' {
						j++
					}
					if j == n || isHTTPWhitespace(hdr[j]) || hdr[j] == ',' {
						i = j
						for i < n && isHTTPWhitespace(hdr[i]) {
							i++
						}
						if i < n && hdr[i] == ',' {
							i++
						}
						break
					}
				}
				i++ // skip '='
				for i < n && isHTTPWhitespace(hdr[i]) {
					i++
				}
				var val string
				if i < n && hdr[i] == '"' {
					i++
					var b strings.Builder
					closed := false
					for i < n {
						ch := hdr[i]
						i++
						if ch == '"' {
							closed = true
							break
						}
						if ch == '\\' {
							if i >= n {
								bad = true
								break
							}
							b.WriteByte(hdr[i])
							i++
							continue
						}
						b.WriteByte(ch)
					}
					if !closed {
						bad = true
						break
					}
					val = b.String()
				} else {
					vStart := i
					for i < n && isTokenByte(hdr[i]) {
						i++
					}
					if i == vStart {
						bad = true
						break
					}
					val = hdr[vStart:i]
				}
				if isBearer {
					switch strings.ToLower(key) {
					case "realm":
						if r != "" && r != val {
							bad = true
						}
						r = val
					case "service":
						svc = val
					case "scope":
						sc = val
					}
				}
				for i < n && isHTTPWhitespace(hdr[i]) {
					i++
				}
				if i < n && hdr[i] == ',' {
					i++
				} else if i < n {
					bad = true
					break
				}
			}
			if isBearer && !bad && r != "" {
				return r, svc, sc, true
			}
			if bad {
				// Skip malformed non-Bearer challenge up to the next unquoted comma.
				inQuotes := false
				for i < n {
					ch := hdr[i]
					i++
					if inQuotes {
						if ch == '\\' && i < n {
							i++
						} else if ch == '"' {
							inQuotes = false
						}
					} else if ch == '"' {
						inQuotes = true
					} else if ch == ',' {
						break
					}
				}
			}
		}
	}
	return "", "", "", false
}
func (c *client) dynamicHTTPClient() *http.Client {
	if c.egressTransport != nil && c.http.Transport == c.baseTransport {
		return &http.Client{Timeout: c.http.Timeout, Transport: c.egressTransport, CheckRedirect: c.http.CheckRedirect}
	}
	return c.http
}
func (c *client) validateChallenge(realm, service, scope string) (*url.URL, error) {
	if len(service) > 256 || len(scope) > 512 || strings.ContainsAny(service+scope, "\r\n\x00") {
		return nil, errors.New("invalid bearer challenge parameters")
	}
	u, err := url.Parse(realm)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("invalid bearer realm URL")
	}
	if !c.source.PlainHTTP && u.Scheme != "https" || c.source.PlainHTTP && u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("unsupported bearer realm scheme")
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	port := cmp.Or(u.Port(), contract.Pick(u.Scheme == "http", "80", "443"))
	sameOrigin := host == c.registryHost && port == c.registryPort
	if !sameOrigin && !hostMatchesList(host, c.source.AuthHosts) {
		return nil, errors.New("bearer realm host not allowed")
	}
	if scope != "" {
		wantScope := "repository:" + c.name + ":pull"
		fields := strings.Fields(scope)
		if len(fields) == 0 || slices.ContainsFunc(fields, func(s string) bool { return s != wantScope }) {
			return nil, errors.New("unsupported bearer token scope")
		}
	}
	q := u.Query()
	if service != "" {
		q.Set("service", service)
	}
	if scope != "" {
		q.Set("scope", scope)
	}
	u.RawQuery = q.Encode()
	return u, nil
}

var errResponseTooLarge = errors.New("oversized registry response")

func (c *client) defaultScopeKey() string { return "repository:" + c.name + ":pull" }
func (c *client) hasValidTokenLocked(key string, now time.Time) bool {
	tok, ok := c.tokens[key]
	return ok && tok.token != "" && now.Before(tok.expires)
}
func (c *client) cachedBearerToken() string {
	now := c.nowUTC()
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if tok, ok := c.tokens[c.defaultScopeKey()]; ok && tok.token != "" && now.Before(tok.expires) {
		return tok.token
	}
	return ""
}
func (c *client) exchangeToken(ctx context.Context, realm, service, scope, rejected string) (string, error) {
	u, err := c.validateChallenge(realm, service, scope)
	if err != nil {
		return "", err
	}
	cacheKey := u.String()
	now := c.nowUTC()
	c.tokenMu.Lock()
	if rejected != "" {
		if cur, ok := c.tokens[cacheKey]; ok && cur.token == rejected {
			delete(c.tokens, cacheKey)
		}
		if cur, ok := c.tokens[c.defaultScopeKey()]; ok && cur.token == rejected {
			delete(c.tokens, c.defaultScopeKey())
		}
	}
	if tok, ok := c.tokens[cacheKey]; ok && tok.token != "" && tok.token != rejected && now.Before(tok.expires) {
		c.tokenMu.Unlock()
		return tok.token, nil
	}
	call := c.inflight[cacheKey]
	if call == nil {
		call = &tokenCall{done: make(chan struct{})}
		c.inflight[cacheKey] = call
		timeout := c.http.Timeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		go func() {
			defer cancel()
			tok, ttl, ferr := c.fetchBearerToken(fetchCtx, u)
			c.tokenMu.Lock()
			delete(c.inflight, cacheKey)
			if ferr == nil {
				exp := c.nowUTC().Add(ttl)
				c.tokens[cacheKey] = cachedToken{token: tok, expires: exp}
				if scope != "" || !c.hasValidTokenLocked(c.defaultScopeKey(), c.nowUTC()) {
					c.tokens[c.defaultScopeKey()] = cachedToken{token: tok, expires: exp}
				}
			} else if rejected != "" {
				if cur, ok := c.tokens[cacheKey]; ok && cur.token == rejected {
					delete(c.tokens, cacheKey)
				}
				if cur, ok := c.tokens[c.defaultScopeKey()]; ok && cur.token == rejected {
					delete(c.tokens, c.defaultScopeKey())
				}
			}
			call.token, call.err = tok, ferr
			close(call.done)
			c.tokenMu.Unlock()
		}()
	}
	c.tokenMu.Unlock()
	select {
	case <-call.done:
		return call.token, call.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}
func (c *client) fetchBearerToken(ctx context.Context, u *url.URL) (string, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Accept", "application/json")
	if c.source.Username != "" && u.Scheme == "https" {
		req.SetBasicAuth(c.source.Username, c.source.Password)
	}
	resp, err := c.dynamicHTTPClient().Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return "", 0, fmt.Errorf("token service HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenResponseBytes+1))
	if err != nil || len(body) == 0 || len(body) > maxTokenResponseBytes {
		return "", 0, errors.New("invalid token service response")
	}
	var payload struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if json.Unmarshal(body, &payload) != nil {
		return "", 0, errors.New("invalid token JSON")
	}
	tok := cmp.Or(payload.Token, payload.AccessToken)
	if tok == "" || len(tok) > 16384 || strings.ContainsAny(tok, " \t\r\n") {
		return "", 0, errors.New("invalid bearer token value")
	}
	ttlSec := payload.ExpiresIn
	if ttlSec <= 0 {
		ttlSec = 60
	}
	ttlSec = max(10, min(3600, ttlSec))
	ttl := time.Duration(ttlSec) * time.Second
	margin := min(15*time.Second, ttl/5)
	return tok, ttl - margin, nil
}
func (c *client) followRedirects(ctx context.Context, method, media string, prevURL *url.URL, resp *http.Response) (*http.Response, error) {
	cur := resp
	curURL := prevURL
	for hops := 0; isRedirectStatus(cur.StatusCode); hops++ {
		if hops >= maxRedirects || len(c.source.RedirectHosts) == 0 || (method != http.MethodGet && method != http.MethodHead) {
			return cur, nil
		}
		loc := strings.TrimSpace(cur.Header.Get("Location"))
		_, _ = io.Copy(io.Discard, io.LimitReader(cur.Body, 4096))
		cur.Body.Close()
		if loc == "" {
			return nil, errors.New("empty redirect location")
		}
		nextURL, err := curURL.Parse(loc)
		if err != nil || nextURL.Hostname() == "" || nextURL.User != nil || nextURL.Fragment != "" {
			return nil, errors.New("invalid redirect URL")
		}
		if (!c.source.PlainHTTP || curURL.Scheme == "https") && nextURL.Scheme != "https" || nextURL.Scheme != "https" && nextURL.Scheme != "http" {
			return nil, errors.New("redirect scheme downgrade blocked")
		}
		if !hostMatchesList(nextURL.Hostname(), c.source.RedirectHosts) {
			return nil, errors.New("redirect host not allowed")
		}
		// Never forward Authorization, Cookie, Proxy-Authorization or If-None-Match to redirected storage hosts.
		rreq, err := http.NewRequestWithContext(ctx, method, nextURL.String(), nil)
		if err != nil {
			return nil, err
		}
		rreq.Header.Set("Accept", media)
		nextResp, derr := c.dynamicHTTPClient().Do(rreq)
		if derr != nil {
			return nil, derr
		}
		cur, curURL = nextResp, nextURL
	}
	return cur, nil
}
func (c *client) newPrimaryRequest(ctx context.Context, method, path, media, known, bearer string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", media)
	contract.PutIf(req.Header, known != "", "If-None-Match", []string{`"` + known + `"`})
	if c.source.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.source.BearerToken)
	} else if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	} else if c.source.Username != "" {
		req.SetBasicAuth(c.source.Username, c.source.Password)
	}
	return req, nil
}
func (c *client) request(ctx context.Context, method, path, media, known string) (data []byte, h http.Header, err error) {
	return c.requestBounded(ctx, method, path, media, known, 2<<20)
}
func (c *client) requestBounded(ctx context.Context, method, path, media, known string, maxBytes int64) (data []byte, h http.Header, err error) {
	defer contract.Catch(&err)
	if maxBytes <= 0 {
		maxBytes = 2 << 20
	}
	if c.requests != nil {
		select {
		case c.requests <- struct{}{}:
			defer func() { <-c.requests }()
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	bearer := ""
	if c.source.BearerToken == "" {
		bearer = c.cachedBearerToken()
	}
	req, rerr := c.newPrimaryRequest(ctx, method, path, media, known, bearer)
	contract.Ensuref(rerr == nil, "invalid registry URL")
	resp, derr := c.http.Do(req)
	contract.Ensuref(derr == nil, "registry unavailable")
	if resp.StatusCode == http.StatusUnauthorized && c.source.BearerToken == "" {
		if realm, service, scope, ok := parseBearerChallenge(resp.Header.Values("WWW-Authenticate")); ok {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			fresh, terr := c.exchangeToken(ctx, realm, service, scope, bearer)
			contract.Ensuref(terr == nil, "registry token exchange failed")
			req, rerr = c.newPrimaryRequest(ctx, method, path, media, known, fresh)
			contract.Ensuref(rerr == nil, "invalid registry URL")
			resp, derr = c.http.Do(req)
			contract.Ensuref(derr == nil, "registry unavailable")
		}
	}
	if isRedirectStatus(resp.StatusCode) && len(c.source.RedirectHosts) > 0 && (method == http.MethodGet || method == http.MethodHead) {
		var redErr error
		resp, redErr = c.followRedirects(ctx, method, media, req.URL, resp)
		contract.Ensuref(redErr == nil && resp != nil, "registry redirect blocked")
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified && known != "" {
		contract.Ensuref(headerOK(resp.Header, "ETag", req.Header.Get("If-None-Match")) && headerOK(resp.Header, "Docker-Content-Digest", known), "inconsistent registry validator")
		return nil, resp.Header, nil
	} else if contract.Ensuref(resp.StatusCode == http.StatusOK, "registry HTTP %d", resp.StatusCode); method == http.MethodHead {
		return nil, resp.Header, nil
	}
	data, rerr = io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	contract.Ensuref(rerr == nil && len(data) > 0, "invalid registry response")
	if int64(len(data)) > maxBytes {
		return nil, nil, errResponseTooLarge
	}
	return data, resp.Header, nil
}
func parseManifest(data []byte, h http.Header) (digest string, m manifest, err error) {
	defer contract.Catch(&err)
	contract.Ensuref(json.Unmarshal(data, &m) == nil && m.Schema == 2 && m.Type == "", "expected an OCI image manifest")
	ct, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	m.Media = cmp.Or(m.Media, strings.TrimSpace(ct))
	contract.Ensuref(isImg(m.Media) && m.Layers != nil && workflow.SHA256Digest(m.Config.Digest) && (m.Config.Media == "application/vnd.oci.image.config.v1+json" || m.Config.Media == "application/vnd.docker.container.image.v1+json") && !slices.ContainsFunc(m.Layers, func(d descriptor) bool { return !workflow.SHA256Digest(d.Digest) }) || isIdx(m.Media) && !slices.ContainsFunc(m.Manifests, func(e descriptor) bool { return !workflow.SHA256Digest(e.Digest) }) && slices.ContainsFunc(m.Manifests, func(e descriptor) bool { return e.Type == "" && isImg(e.Media) }), "invalid image manifest or index")
	digest = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
	contract.Ensuref(headerOK(h, "Docker-Content-Digest", digest), "registry digest mismatch")
	return digest, m, nil
}
func runParallel(ctx context.Context, n int, fn func(int)) {
	var next atomic.Int32
	var wg sync.WaitGroup
	work := func() {
		for i := int(next.Add(1)) - 1; i < n && ctx.Err() == nil; i = int(next.Add(1)) - 1 {
			fn(i)
		}
	}
	for range max(0, min(n, maxConcurrentReads)-1) {
		wg.Go(work)
	}
	work()
	wg.Wait()
}
func (c *client) checkManifest(ctx context.Context, pin string, child bool, seen map[string]bool) string {
	data, h, err := c.request(ctx, http.MethodGet, "/manifests/"+pin, accept, "")
	if err != nil {
		return "MANIFEST_UNAVAILABLE"
	}
	got, m, err := parseManifest(data, h)
	if err != nil || got != pin {
		return "MANIFEST_MISMATCH"
	}
	if isIdx(m.Media) {
		if child || len(m.Manifests) > 128 {
			return "UNSUPPORTED_IMAGE_INDEX"
		}
		images := 0
		for _, item := range m.Manifests {
			if item.Type == "" && isImg(item.Media) && item.Annotations["vnd.docker.reference.type"] != "attestation-manifest" {
				images++
				if code := c.checkManifest(ctx, item.Digest, true, seen); code != "" {
					return code
				}
			}
		}
		return contract.Pick(images == 0, "UNSUPPORTED_IMAGE_INDEX", "")
	}
	var pending []string
	for _, blob := range append(m.Layers, m.Config) {
		if !seen[blob.Digest] {
			if len(seen) >= 1024 {
				return "TOO_MANY_BLOBS"
			}
			seen[blob.Digest], pending = true, append(pending, blob.Digest)
		}
	}
	checkCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var failed atomic.Bool
	runParallel(checkCtx, len(pending), func(i int) {
		if _, headers, err := c.request(checkCtx, http.MethodHead, "/blobs/"+pending[i], "application/octet-stream", ""); err != nil || !headerOK(headers, "Docker-Content-Digest", pending[i]) {
			failed.Store(true)
			cancel()
		}
	})
	return contract.Pick(failed.Load(), "BLOB_UNAVAILABLE", "")
}
func (c *client) tags(ctx context.Context, filter *regexp.Regexp) (tags []string, err error) {
	defer contract.Catch(&err)
	path, visited, seen := cmp.Or(c.startPage, "/tags/list?n=100"), map[string]bool{}, map[string]bool{}
	c.follow = ""
	for range 50 {
		visited[path] = true
		data, h, rerr := c.request(ctx, http.MethodGet, path, "application/json", "")
		contract.Check(rerr)
		var page struct {
			Name string
			Tags []string
		}
		contract.Ensuref(json.Unmarshal(data, &page) == nil && page.Name == c.name, "invalid tag page")
		contract.Each(page.Tags, func(tag string) {
			contract.DoIf(workflow.Version(tag) && filter.MatchString(tag) && !seen[tag], func() { seen[tag], tags = true, append(tags, tag) })
		})
		nextURL, hasNext, linkErr := parseNextLink(h.Values("Link"))
		contract.Ensuref(linkErr == nil, "invalid registry pagination link")
		if !hasNext {
			return tags, nil
		}
		u, uerr := url.Parse(nextURL)
		contract.Ensuref(uerr == nil && u.Query().Get("last") != "", "invalid registry pagination cursor")
		path = "/tags/list?n=100&last=" + url.QueryEscape(u.Query().Get("last"))
		contract.Ensuref(!visited[path] && len(path) <= 2048, "registry pagination stalled")
		if len(tags) >= 4096 {
			break
		}
	}
	c.follow = path
	return tags, nil
}
func (c *client) poll(ctx context.Context, catalog Catalog) Status {
	t, previous := c.source.Target, c.nextTag
	reads, cancel := context.WithTimeout(ctx, pollTimeout-mergeReserve)
	defer cancel()
	src, err := catalog.Source(reads, t)
	if err != nil || src == nil || src.Repository != c.source.Repository {
		return Status{Error: "SOURCE_UNAVAILABLE"}
	}
	re, err := workflow.TagFilter(src.TagPattern)
	if err != nil {
		return Status{Error: "INVALID_FILTER"}
	}
	tags, err := c.tags(reads, re)
	if err != nil {
		c.startPage, c.nextTag = "", ""
		return Status{Error: "LIST_FAILED"}
	}
	slices.Sort(tags)
	status, validators := Status{Matched: len(tags)}, map[string]string{}
	start, _ := slices.BinarySearch(tags, c.nextTag)
	c.nextTag = ""
	if len(tags) > maxManifestBatch || c.follow != "" {
		start = contract.Pick(start == len(tags), 0, start)
		end := min(start+maxManifestBatch, len(tags))
		for i, tag := range tags {
			contract.PutIf(validators, (i < start || i >= end) && c.validators[tag] != "", tag, c.validators[tag])
		}
		contract.DoIf(end < len(tags), func() { c.nextTag = tags[end] })
		tags = tags[start:end]
	} else if start > 0 && start < len(tags) {
		tags = slices.Concat(tags[start:], tags[:start])
	}
	digests, flags := make([]string, len(tags)), make([]uint8, len(tags))
	runParallel(reads, len(tags), func(i int) {
		tag, known := tags[i], c.validators[tags[i]]
		if data, h, rerr := c.request(reads, http.MethodGet, "/manifests/"+tag, accept, known); rerr == nil {
			if data == nil && known != "" {
				digests[i], flags[i] = known, 3
			} else if d, _, perr := parseManifest(data, h); perr == nil {
				digests[i], flags[i] = d, 1|contract.Pick[uint8](len(h.Values("ETag")) == 1 && h.Get("ETag") == `"`+d+`"`, 2, 0)
			}
		}
		flags[i] |= contract.Pick[uint8](digests[i] != "" || reads.Err() == nil, 1, 0)
	})
	pins := make(map[string]string, len(tags))
	for i, tag := range tags {
		if flags[i]&1 == 0 {
			status.Error, c.nextTag = "SYNC_TIMEOUT", contract.Pick(status.Error == "SYNC_TIMEOUT", c.nextTag, tag)
			contract.PutIf(validators, c.validators[tag] != "", tag, c.validators[tag])
		} else if status.Scanned++; digests[i] == "" {
			status.Rejected, status.Error = status.Rejected+1, contract.Pick(status.Error == "SYNC_TIMEOUT", status.Error, "MANIFEST_REJECTED")
		} else {
			pins[tag] = digests[i]
			contract.PutIf(validators, flags[i]&2 != 0, tag, digests[i])
		}
	}
	c.validators = validators
	if ctx.Err() != nil {
		c.nextTag = previous
		return Status{Matched: status.Matched, Error: "SYNC_TIMEOUT"}
	}
	added, rejected, err := catalog.SyncArtifacts(ctx, t, *src, pins)
	status.Added, status.Rejected = added, status.Rejected+rejected
	if err != nil {
		status.Error, c.nextTag = "SYNC_FAILED", previous
	} else {
		status.Error, c.startPage = contract.Pick(rejected > 0 && status.Error != "SYNC_TIMEOUT", "REGISTRATION_REJECTED", status.Error), contract.Pick(c.nextTag == "", c.follow, c.startPage)
	}
	status.More = c.nextTag != "" || c.follow != ""
	return status
}
