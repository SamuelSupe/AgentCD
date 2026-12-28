// Package client is shared by the command line and local MCP session.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
)

type Config struct {
	Server, CAFile, TokenFile, StateDir string
	Timeout                             time.Duration
}

func Env() Config {
	return Config{Server: os.Getenv("AGENTCD_SERVER"), CAFile: os.Getenv("AGENTCD_CA"), TokenFile: os.Getenv("AGENTCD_TOKEN_FILE"), StateDir: os.Getenv("AGENTCD_STATE_DIR"), Timeout: 45 * time.Second}
}

type Client struct {
	cfg  Config
	http *http.Client
}

func New(cfg Config) (*Client, error) {
	cfg.Server = strings.TrimSuffix(cfg.Server, "/")
	u, err := url.Parse(cfg.Server)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && (u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback())) {
		return nil, v.Err(400, "CLIENT_CONFIG", "AGENTCD_SERVER must be an HTTPS URL or loopback HTTP URL")
	}
	if cfg.TokenFile == "" {
		return nil, v.Err(400, "CLIENT_CONFIG", "AGENTCD_TOKEN_FILE is required")
	}
	if cfg.StateDir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		cfg.StateDir = filepath.Join(home, ".agentcd", "requests")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 45 * time.Second
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.CAFile != "" {
		data, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(data) {
			return nil, v.Err(400, "CLIENT_CONFIG", "could not read CA certificates")
		}
		tlsConfig.RootCAs = roots
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	// A Service can still route a new connection to a failed worker while
	// Kubernetes is detecting node loss. Leave time to try another endpoint.
	transport.DialContext = (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = 2 * time.Second
	return &Client{cfg: cfg, http: &http.Client{Transport: transport, Timeout: cfg.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func newID(tag string) (string, error) {
	var suffix [12]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", err
	}
	return time.Now().UTC().Format(v.TimeLayout) + "-" + tag + hex.EncodeToString(suffix[:]), nil
}
func (c *Client) token() (string, error) {
	b, err := os.ReadFile(c.cfg.TokenFile)
	if err != nil {
		return "", v.Err(400, "CLIENT_CONFIG", "cannot read token file")
	}
	value := strings.TrimSpace(string(b))
	if value == "" || strings.ContainsAny(value, "\r\n") {
		return "", v.Err(400, "CLIENT_CONFIG", "invalid token file")
	}
	return value, nil
}
func (c *Client) send(ctx context.Context, token, method, path, id string, body []byte) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.Server+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if id != "" {
		req.Header.Set("Idempotency-Key", id)
		// With an idempotency key, net/http can replay a rewindable POST
		// on a reused connection. Leave ambiguous writes to the journal.
		req.GetBody = nil
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	// A frozen worker may accept TCP while never supplying response headers.
	// Preserve the entire requested long poll and allow another Service
	// endpoint to answer a safe read within the original overall deadline.
	wait, _ := strconv.Atoi(req.URL.Query().Get("waitSeconds"))
	for attempt := 0; ; attempt++ {
		next := req
		var release context.CancelFunc
		if method == http.MethodGet {
			round, stop := context.WithTimeout(ctx, (12+time.Duration(wait))*time.Second)
			next, release = req.WithContext(round), stop
		}
		res, sendErr := c.http.Do(next)
		var data json.RawMessage
		var retry bool
		if sendErr != nil {
			var network net.Error
			retry = errors.Is(sendErr, io.EOF) || errors.Is(sendErr, syscall.ECONNREFUSED) ||
				errors.Is(sendErr, syscall.ECONNRESET) || errors.Is(sendErr, syscall.EHOSTUNREACH) || errors.As(sendErr, &network) && network.Timeout()
			err = v.Err(503, "TRANSPORT_ERROR", "connection unavailable or timed out, check the original request ID before retrying")
		} else {
			data, err = readReply(res)
			var fault *v.Error
			retry = res.StatusCode == 503 && errors.As(err, &fault) && fault.Code == "RECOVERING"
		}
		if release != nil {
			release()
		}
		// Automatic retries are limited to safe reads. A write keeps its
		// original journal entry for explicit reconciliation by the Agent.
		if method != http.MethodGet || !retry || ctx.Err() != nil {
			return data, err
		}
		delay := 250 * time.Millisecond << min(attempt, 2)
		if res != nil {
			if seconds, parseErr := strconv.Atoi(res.Header.Get("Retry-After")); parseErr == nil && seconds > 0 {
				if seconds > 30 {
					return data, err
				}
				delay = max(delay, time.Duration(seconds)*time.Second)
			}
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(delay):
		}
	}
}

func readReply(res *http.Response) (json.RawMessage, error) {
	defer res.Body.Close()
	const maxResponse = 4 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	data := bytes.Trim(raw, " \t\r\n")
	if err != nil || len(raw) > maxResponse || len(data) == 0 || data[0] != '{' || !json.Valid(data) {
		return nil, v.Err(503, "INVALID_RESPONSE", "expected a complete JSON object within 4 MiB, query the original request ID")
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		var envelope struct {
			Error *v.Error `json:"error"`
		}
		if json.Unmarshal(data, &envelope) == nil && envelope.Error != nil && envelope.Error.Code != "" && envelope.Error.Status == res.StatusCode {
			return nil, envelope.Error
		}
		return nil, v.Err(res.StatusCode, "HTTP_ERROR", "service returned HTTP %d", res.StatusCode)
	}
	return data, nil
}
func (c *Client) identity(ctx context.Context, token string) (contract.Identity, error) {
	var who contract.Identity
	data, err := c.send(ctx, token, "GET", "/v1/whoami", "", nil)
	if err != nil {
		return who, err
	}
	if err = json.Unmarshal(data, &who); err != nil || who.Subject == "" || who.Cluster == "" {
		return who, v.Err(503, "IDENTITY_UNAVAILABLE", "identity is missing")
	}
	return who, nil
}

func (c *Client) Call(ctx context.Context, op contract.Operation, args contract.Args) (json.RawMessage, error) {
	if err := op.Validate(args); err != nil {
		return nil, err
	}
	if c.http == nil {
		return nil, v.Err(400, "CLIENT_CONFIG", "set AGENTCD_SERVER and AGENTCD_TOKEN_FILE, then restart the MCP adapter. Read agentcd://skills/mcp for offline instructions")
	}
	if op.Method == "LOCAL" {
		page, err := c.journalPage(ctx, args.After, args.Limit)
		if err != nil {
			return nil, err
		}
		return json.Marshal(page)
	}
	token, err := c.token()
	if err != nil {
		return nil, err
	}
	path := op.Path
	if op.Name == "request_get" && args.RequestID == "" {
		path = "/v1/requests"
	}
	for _, p := range []struct{ key, value string }{
		{"runId", args.RunID}, {"requestId", args.RequestID}, {"namespace", args.Namespace}, {"app", args.App}, {"revision", strconv.Itoa(args.Revision)},
	} {
		if !strings.Contains(path, "{"+p.key+"}") {
			continue
		}
		if p.value == "" || strings.ContainsAny(p.value, "/\\{}") || p.value == "." || p.value == ".." {
			return nil, v.Err(400, "INVALID_ARGUMENT", "invalid %s", p.key)
		}
		path = strings.Replace(path, "{"+p.key+"}", url.PathEscape(p.value), 1)
	}
	var data []byte
	id := ""
	if op.Kind != "" && !op.Preview(args) {
		who, err := c.identity(ctx, token)
		if err != nil {
			return nil, err
		}
		id = args.RequestID
		if id == "" {
			if id, err = newID(who.RequestIDTag); err != nil {
				return nil, err
			}
		}
		digest := v.Digest(op.Command(args))
		if err = c.save(who, id, digest, op.Name); err != nil {
			return nil, err
		}
		body := args
		body.RequestID = ""
		if strings.Contains(op.Path, "{runId}") {
			body.RunID = ""
		}
		data, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	} else if op.Method == "POST" {
		data, err = json.Marshal(args)
		if err != nil {
			return nil, err
		}
	} else {
		query := url.Values{}
		for k, val := range map[string]string{"until": args.Until, "view": args.View, "lane": args.Lane, "after": args.After, "subscription": args.Subscription, "category": args.Category, "cursor": args.Cursor, "externalTaskId": args.ExternalTaskID, "releaseVersion": args.ReleaseVersion} {
			if val != "" {
				query.Set(k, val)
			}
		}
		if args.WaitSeconds != 0 {
			query.Set("waitSeconds", strconv.Itoa(args.WaitSeconds))
		}
		if args.Limit != 0 {
			query.Set("limit", strconv.Itoa(args.Limit))
		}
		if args.Namespace != "" && !strings.Contains(op.Path, "{namespace}") {
			query.Set("namespace", args.Namespace)
		}
		if args.App != "" && !strings.Contains(op.Path, "{app}") {
			query.Set("app", args.App)
		}
		if len(query) > 0 {
			path += "?" + query.Encode()
		}
	}
	result, err := c.send(ctx, token, op.Method, path, id, data)
	if err == nil && op.ValidateReply(result, args, id) != nil {
		result = nil
		err = v.Err(503, "INVALID_RESPONSE", "incomplete %s response. Check the original request before retrying", op.Name)
	}
	if fault, ok := err.(*v.Error); ok {
		if id != "" {
			fault.RequestID = id
		} else if op.Name == "request_get" {
			fault.RequestID = args.RequestID
		}
	}
	return result, err
}
