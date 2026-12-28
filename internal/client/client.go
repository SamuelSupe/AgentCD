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
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
)

const journalTTL = 30 * 24 * time.Hour

type Config struct {
	Server, CAFile, TokenFile, StateDir string
	Timeout                             time.Duration
}
type Client struct {
	cfg  Config
	http *http.Client
}
type JournalEntry struct {
	ID        string    `json:"requestId"`
	Cluster   string    `json:"cluster"`
	Server    string    `json:"server"`
	Identity  string    `json:"subjectFingerprint"`
	Digest    string    `json:"digest"`
	Operation string    `json:"operation"`
	Created   time.Time `json:"createdAt"`
}
type journalPage struct {
	Items   []JournalEntry `json:"items"`
	Next    string         `json:"next,omitempty"`
	Skipped int            `json:"skipped"`
}

func Env() Config {
	return Config{Server: os.Getenv("AGENTCD_SERVER"), CAFile: os.Getenv("AGENTCD_CA"), TokenFile: os.Getenv("AGENTCD_TOKEN_FILE"), StateDir: os.Getenv("AGENTCD_STATE_DIR"), Timeout: 45 * time.Second}
}

func New(cfg Config) (*Client, error) {
	cfg.Server = strings.TrimSuffix(cfg.Server, "/")
	if u, err := url.Parse(cfg.Server); err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && (u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback())) {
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
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.CAFile != "" {
		data, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(data) {
			return nil, v.Err(400, "CLIENT_CONFIG", "could not read CA certificates")
		}
		tlsCfg.RootCAs = roots
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig, tr.TLSHandshakeTimeout = tlsCfg, 2*time.Second
	tr.DialContext = (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	return &Client{cfg: cfg, http: &http.Client{Transport: tr, Timeout: cfg.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *Client) token() (string, error) {
	b, err := os.ReadFile(c.cfg.TokenFile)
	if err != nil {
		return "", v.Err(400, "CLIENT_CONFIG", "cannot read token file")
	}
	if tok := strings.TrimSpace(string(b)); tok != "" && !strings.ContainsAny(tok, "\r\n") {
		return tok, nil
	}
	return "", v.Err(400, "CLIENT_CONFIG", "invalid token file")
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
		req.GetBody = nil
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	wait, _ := strconv.Atoi(req.URL.Query().Get("waitSeconds"))
	for attempt := 0; ; attempt++ {
		next, stop := req, context.CancelFunc(nil)
		if method == http.MethodGet {
			var round context.Context
			round, stop = context.WithTimeout(ctx, (12+time.Duration(wait))*time.Second)
			next = req.WithContext(round)
		}
		res, sendErr := c.http.Do(next)
		var data json.RawMessage
		var retry bool
		if sendErr != nil {
			var ne net.Error
			retry = errors.Is(sendErr, io.EOF) || errors.Is(sendErr, syscall.ECONNREFUSED) || errors.Is(sendErr, syscall.ECONNRESET) || errors.Is(sendErr, syscall.EHOSTUNREACH) || errors.As(sendErr, &ne) && ne.Timeout()
			err = v.Err(503, "TRANSPORT_ERROR", "connection unavailable or timed out, check the original request ID before retrying")
		} else {
			data, err = readReply(res)
			var fault *v.Error
			retry = res.StatusCode == 503 && errors.As(err, &fault) && fault.Code == "RECOVERING"
		}
		if stop != nil {
			stop()
		}
		if method != http.MethodGet || !retry || ctx.Err() != nil {
			return data, err
		}
		delay := 250 * time.Millisecond << min(attempt, 2)
		if res != nil {
			if sec, perr := strconv.Atoi(res.Header.Get("Retry-After")); perr == nil && sec > 0 {
				if sec > 30 {
					return data, err
				}
				delay = max(delay, time.Duration(sec)*time.Second)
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
	const maxResp = 4 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxResp+1))
	data := bytes.Trim(raw, " \t\r\n")
	if err != nil || len(raw) > maxResp || len(data) == 0 || data[0] != '{' || !json.Valid(data) {
		return nil, v.Err(503, "INVALID_RESPONSE", "expected a complete JSON object within 4 MiB, query the original request ID")
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		var env struct {
			Error *v.Error `json:"error"`
		}
		if json.Unmarshal(data, &env) == nil && env.Error != nil && env.Error.Code != "" && env.Error.Status == res.StatusCode {
			return nil, env.Error
		}
		return nil, v.Err(res.StatusCode, "HTTP_ERROR", "service returned HTTP %d", res.StatusCode)
	}
	return data, nil
}

func (c *Client) identity(ctx context.Context, token string) (who contract.Identity, err error) {
	data, err := c.send(ctx, token, "GET", "/v1/whoami", "", nil)
	if err != nil {
		return who, err
	}
	if json.Unmarshal(data, &who) != nil || who.Subject == "" || who.Cluster == "" {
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
	for _, p := range [][2]string{{"runId", args.RunID}, {"requestId", args.RequestID}, {"namespace", args.Namespace}, {"app", args.App}, {"revision", strconv.Itoa(args.Revision)}} {
		if !strings.Contains(path, "{"+p[0]+"}") {
			continue
		}
		if p[1] == "" || strings.ContainsAny(p[1], "/\\{}") || p[1] == "." || p[1] == ".." {
			return nil, v.Err(400, "INVALID_ARGUMENT", "invalid %s", p[0])
		}
		path = strings.Replace(path, "{"+p[0]+"}", url.PathEscape(p[1]), 1)
	}
	var data []byte
	id := ""
	if op.Kind != "" && !op.Preview(args) {
		who, err := c.identity(ctx, token)
		if err != nil {
			return nil, err
		}
		if id = args.RequestID; id == "" {
			var b [12]byte
			if _, err = rand.Read(b[:]); err != nil {
				return nil, err
			}
			id = time.Now().UTC().Format(v.TimeLayout) + "-" + who.RequestIDTag + hex.EncodeToString(b[:])
		}
		if err = c.save(who, id, v.Digest(op.Command(args)), op.Name); err != nil {
			return nil, err
		}
		body := args
		body.RequestID = ""
		if strings.Contains(op.Path, "{runId}") {
			body.RunID = ""
		}
		if data, err = json.Marshal(body); err != nil {
			return nil, err
		}
	} else if op.Method == "POST" {
		if data, err = json.Marshal(args); err != nil {
			return nil, err
		}
	} else {
		q := url.Values{}
		for _, kv := range [][2]string{
			{"until", args.Until}, {"view", args.View}, {"lane", args.Lane}, {"after", args.After}, {"subscription", args.Subscription},
			{"category", args.Category}, {"cursor", args.Cursor}, {"externalTaskId", args.ExternalTaskID}, {"releaseVersion", args.ReleaseVersion},
		} {
			if kv[1] != "" {
				q.Set(kv[0], kv[1])
			}
		}
		for _, ni := range []struct {
			k string
			v int
		}{{"waitSeconds", args.WaitSeconds}, {"limit", args.Limit}} {
			if ni.v != 0 {
				q.Set(ni.k, strconv.Itoa(ni.v))
			}
		}
		for _, p := range [][2]string{{"namespace", args.Namespace}, {"app", args.App}} {
			if p[1] != "" && !strings.Contains(op.Path, "{"+p[0]+"}") {
				q.Set(p[0], p[1])
			}
		}
		if len(q) > 0 {
			path += "?" + q.Encode()
		}
	}
	res, err := c.send(ctx, token, op.Method, path, id, data)
	if err == nil && op.ValidateReply(res, args, id) != nil {
		res, err = nil, v.Err(503, "INVALID_RESPONSE", "incomplete %s response. Check the original request before retrying", op.Name)
	}
	if fault, ok := err.(*v.Error); ok {
		if id != "" {
			fault.RequestID = id
		} else if op.Name == "request_get" {
			fault.RequestID = args.RequestID
		}
	}
	return res, err
}

func journalKey(s string) bool {
	_, err := hex.DecodeString(s)
	return len(s) == 64 && err == nil && strings.ToLower(s) == s
}
func (c *Client) directory(who contract.Identity) string {
	return filepath.Join(c.cfg.StateDir, v.Hash(c.cfg.Server+"\x00"+who.Cluster+"\x00"+who.Subject))
}
func (c *Client) save(who contract.Identity, id, digest, operation string) error {
	dir := c.directory(who)
	if err := errors.Join(os.MkdirAll(dir, 0700), os.Chmod(dir, 0700)); err != nil {
		return err
	}
	entry := JournalEntry{ID: id, Cluster: who.Cluster, Server: c.cfg.Server, Identity: v.Hash(who.Subject), Digest: digest, Operation: operation, Created: time.Now().UTC()}
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(entry); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	if err = errors.Join(syscall.Flock(int(parent.Fd()), syscall.LOCK_EX), os.Rename(f.Name(), filepath.Join(dir, v.Hash(id+"."+digest)+".json")), parent.Sync()); err != nil {
		return err
	}
	c.rotateJournal(who, dir, entry.Created)
	return nil
}
func (c *Client) readEntry(dir string, who contract.Identity, key string) (e JournalEntry, ok bool) {
	path := filepath.Join(dir, key+".json")
	if st, err := os.Lstat(path); err != nil || !st.Mode().IsRegular() || st.Size() > 16<<10 {
		return e, false
	}
	data, err := os.ReadFile(path)
	return e, err == nil && json.Unmarshal(data, &e) == nil && e.Server == c.cfg.Server && e.Cluster == who.Cluster && e.Identity == v.Hash(who.Subject) && e.ID != "" && !e.Created.IsZero() && journalKey(e.Digest) && v.Hash(e.ID+"."+e.Digest) == key
}
func (c *Client) rotateJournal(who contract.Identity, dir string, now time.Time) {
	marker := filepath.Join(dir, ".rotation")
	if info, err := os.Lstat(marker); err == nil && now.Sub(info.ModTime()) < 24*time.Hour {
		return
	}
	files, _ := os.ReadDir(dir)
	for _, f := range files {
		key, ok := strings.CutSuffix(f.Name(), ".json")
		if ok && journalKey(key) && f.Type().IsRegular() {
			if st, err := f.Info(); err == nil && now.Sub(st.ModTime()) >= journalTTL {
				if e, ok := c.readEntry(dir, who, key); ok && now.Sub(e.Created) >= journalTTL {
					_ = os.Remove(filepath.Join(dir, f.Name()))
				}
			}
		}
	}
	if f, err := os.CreateTemp(dir, ".rotation-"); err == nil {
		_ = f.Close()
		if os.Rename(f.Name(), marker) != nil {
			_ = os.Remove(f.Name())
		}
	}
}
func (c *Client) journalPage(ctx context.Context, after string, limit int) (journalPage, error) {
	page := journalPage{Items: []JournalEntry{}}
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize || after != "" && !journalKey(after) {
		return page, v.Err(400, "INVALID_PAGE", "invalid journal page")
	}
	token, err := c.token()
	if err != nil {
		return page, err
	}
	who, err := c.identity(ctx, token)
	if err != nil {
		return page, err
	}
	dir := c.directory(who)
	f, err := os.Open(dir)
	if os.IsNotExist(err) {
		return page, nil
	}
	if err != nil {
		return page, err
	}
	defer f.Close()
	var keys []string
	for {
		if err := ctx.Err(); err != nil {
			return page, err
		}
		batch, rerr := f.ReadDir(128)
		if rerr != nil && rerr != io.EOF {
			return page, rerr
		}
		for _, file := range batch {
			key, ok := strings.CutSuffix(file.Name(), ".json")
			if !ok || !file.Type().IsRegular() {
				continue
			}
			if !journalKey(key) {
				if after == "" {
					page.Skipped++
				}
			} else if key > after {
				if i, _ := slices.BinarySearch(keys, key); i <= limit {
					keys = slices.Insert(keys, i, key)
					keys = keys[:min(len(keys), limit+1)]
				}
			}
		}
		if rerr == io.EOF {
			break
		}
	}
	if len(keys) > limit {
		keys, page.Next = keys[:limit], keys[limit-1]
	}
	for _, key := range keys {
		if entry, ok := c.readEntry(dir, who, key); ok {
			page.Items = append(page.Items, entry)
		} else {
			page.Skipped++
		}
	}
	return page, nil
}
