// Package client is shared by the command line and local MCP session.
package client

import (
	"bytes"
	"cmp"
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
	"agentcd/skills"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const journalTTL = 30 * 24 * time.Hour

type (
	Config struct {
		Server, CAFile, TokenFile, StateDir string
		Timeout                             time.Duration
	}
	Client struct {
		cfg  Config
		http *http.Client
	}
	JournalEntry struct {
		ID        string    `json:"requestId"`
		Cluster   string    `json:"cluster"`
		Server    string    `json:"server"`
		Identity  string    `json:"subjectFingerprint"`
		Digest    string    `json:"digest"`
		Operation string    `json:"operation"`
		Created   time.Time `json:"createdAt"`
	}
	journalPage struct {
		Items   []JournalEntry `json:"items"`
		Next    string         `json:"next,omitempty"`
		Skipped int            `json:"skipped"`
	}
)

func Env() Config {
	return Config{os.Getenv("AGENTCD_SERVER"), os.Getenv("AGENTCD_CA"), os.Getenv("AGENTCD_TOKEN_FILE"), os.Getenv("AGENTCD_STATE_DIR"), 45 * time.Second}
}
func New(cfg Config) (_ *Client, err error) {
	defer contract.Catch(&err)
	cfg.Server = strings.TrimSuffix(cfg.Server, "/")
	u, uerr := url.Parse(cfg.Server)
	contract.Ensure(uerr == nil && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && (u.Scheme == "https" || u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()), v.Err(400, "CLIENT_CONFIG", "AGENTCD_SERVER must be an HTTPS URL or loopback HTTP URL"))
	contract.Ensure(cfg.TokenFile != "", v.Err(400, "CLIENT_CONFIG", "AGENTCD_TOKEN_FILE is required"))
	contract.DoIf(cfg.StateDir == "", func() { cfg.StateDir = filepath.Join(contract.Must(os.UserHomeDir()), ".agentcd", "requests") })
	contract.Ensure(cfg.Timeout >= 0, v.Err(400, "CLIENT_CONFIG", "timeout must not be negative"))
	cfg.Timeout = cmp.Or(cfg.Timeout, 45*time.Second)
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	contract.DoIf(cfg.CAFile != "", func() {
		tlsCfg.RootCAs = x509.NewCertPool()
		contract.Ensure(tlsCfg.RootCAs.AppendCertsFromPEM(contract.Must(os.ReadFile(cfg.CAFile))), v.Err(400, "CLIENT_CONFIG", "could not read CA certificates"))
	})
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig, tr.TLSHandshakeTimeout, tr.DialContext = tlsCfg, 2*time.Second, (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	return &Client{cfg, &http.Client{Transport: tr, Timeout: cfg.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) token() (string, error) {
	b, err := os.ReadFile(c.cfg.TokenFile)
	if tok := strings.TrimSpace(string(b)); err == nil && tok != "" && !strings.ContainsAny(tok, "\r\n") {
		return tok, nil
	}
	return "", v.Err(400, "CLIENT_CONFIG", "invalid or unreadable token file")
}
func (c *Client) send(ctx context.Context, token, method, path, id string, body []byte) (data json.RawMessage, err error) {
	defer contract.Catch(&err)
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	req := contract.Must(http.NewRequestWithContext(ctx, method, c.cfg.Server+path, bytes.NewReader(body)))
	req.Header = http.Header{"Authorization": {"Bearer " + token}, "Accept": {"application/json"}}
	contract.DoIf(id != "", func() { req.Header.Set("Idempotency-Key", id) }, func() { req.GetBody = nil })
	contract.PutIf(req.Header, len(body) > 0, "Content-Type", []string{"application/json"})
	wait, _ := strconv.Atoi(req.URL.Query().Get("waitSeconds"))
	for attempt := 0; ; attempt++ {
		round, stop := ctx, func() {}
		contract.DoIf(method == http.MethodGet, func() { round, stop = context.WithTimeout(ctx, (12+time.Duration(wait))*time.Second) })
		res, sendErr := c.http.Do(req.WithContext(round))
		retry, sec := false, 0
		if sendErr != nil {
			ne, ok := errors.AsType[net.Error](sendErr)
			retry = errors.Is(sendErr, io.EOF) || errors.Is(sendErr, syscall.ECONNREFUSED) || errors.Is(sendErr, syscall.ECONNRESET) || errors.Is(sendErr, syscall.EHOSTUNREACH) || ok && ne.Timeout()
			data, err = nil, v.Err(503, "TRANSPORT_ERROR", "connection unavailable or timed out, check the original request ID before retrying")
		} else {
			data, err = readReply(res)
			sec, _ = strconv.Atoi(res.Header.Get("Retry-After"))
			fault, ok := errors.AsType[*v.Error](err)
			retry = res.StatusCode == 503 && ok && fault.Code == "RECOVERING"
		}
		stop()
		if method != http.MethodGet || !retry || ctx.Err() != nil || sec > 30 {
			return data, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(max(250*time.Millisecond<<min(attempt, 2), time.Duration(sec)*time.Second)):
		}
	}
}
func readReply(res *http.Response) (json.RawMessage, error) {
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, (4<<20)+1))
	data := bytes.Trim(raw, " \t\r\n")
	var env struct{ Error *v.Error }
	switch {
	case err != nil || len(raw) > 4<<20 || len(data) == 0 || data[0] != '{' || !json.Valid(data):
		return nil, v.Err(503, "INVALID_RESPONSE", "expected a complete JSON object within 4 MiB, query the original request ID")
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return data, nil
	case json.Unmarshal(data, &env) == nil && env.Error != nil && env.Error.Code != "" && env.Error.Status == res.StatusCode:
		return nil, env.Error
	}
	return nil, v.Err(res.StatusCode, "HTTP_ERROR", "service returned HTTP %d", res.StatusCode)
}
func (c *Client) identity(ctx context.Context, token string) (who contract.Identity, err error) {
	defer contract.Catch(&err)
	contract.Ensure(json.Unmarshal(contract.Must(c.send(ctx, token, "GET", "/v1/whoami", "", nil)), &who) == nil && who.Subject != "" && who.Cluster != "", v.Err(503, "IDENTITY_UNAVAILABLE", "identity is missing"))
	return who, nil
}
func posInt(n int) string { return contract.Pick(n == 0, "", strconv.Itoa(n)) }
func (c *Client) Call(ctx context.Context, op contract.Operation, args contract.Args) (res json.RawMessage, err error) {
	defer contract.Catch(&err)
	contract.Check(op.Validate(args))
	contract.Ensure(c.http != nil, v.Err(400, "CLIENT_CONFIG", "set AGENTCD_SERVER and AGENTCD_TOKEN_FILE, then restart the MCP adapter. Read agentcd://skills/mcp for offline instructions"))
	if op.Method == "LOCAL" {
		return json.Marshal(contract.Must(c.journalPage(ctx, args.After, args.Limit)))
	}
	token, path, q := contract.Must(c.token()), contract.Pick(op.Name == "request_get" && args.RequestID == "", "/v1/requests", op.Path), url.Values{}
	for _, kv := range [...][2]string{
		{"runId", args.RunID}, {"requestId", args.RequestID}, {"namespace", args.Namespace}, {"app", args.App}, {"revision", posInt(args.Revision)}, {"until", args.Until}, {"view", args.View}, {"lane", args.Lane},
		{"after", args.After}, {"subscription", args.Subscription}, {"category", args.Category}, {"cursor", args.Cursor}, {"externalTaskId", args.ExternalTaskID}, {"releaseVersion", args.ReleaseVersion}, {"bundleVersion", args.BundleVersion}, {"mode", args.Mode}, {"waitSeconds", posInt(args.WaitSeconds)}, {"limit", posInt(args.Limit)},
		{"policy", args.Policy}, {"destination", args.Destination}, {"eventType", args.EventType}, {"eventId", args.EventID},
	} {
		if strings.Contains(path, "{"+kv[0]+"}") {
			contract.Ensure(kv[1] != "" && !strings.ContainsAny(kv[1], "/\\{}") && kv[1] != "." && kv[1] != "..", v.Err(400, "INVALID_ARGUMENT", "invalid %s", kv[0]))
			path = strings.Replace(path, "{"+kv[0]+"}", url.PathEscape(kv[1]), 1)
		} else if op.Method == "GET" && kv[1] != "" {
			q.Set(kv[0], kv[1])
		}
	}
	path += contract.Pick(len(q) > 0, "?"+q.Encode(), "")
	id, body, data := "", args, []byte(nil)
	if op.Kind != "" && !op.Preview(args) {
		who := contract.Must(c.identity(ctx, token))
		if id = args.RequestID; id == "" {
			var b [12]byte
			contract.Must(rand.Read(b[:]))
			id = time.Now().UTC().Format(v.TimeLayout) + "-" + who.RequestIDTag + hex.EncodeToString(b[:])
		}
		contract.Check(c.save(who, id, v.Digest(op.Command(args)), op.Name))
		body.RequestID, body.RunID = "", contract.Pick(strings.Contains(op.Path, "{runId}"), "", body.RunID)
	}
	contract.DoIf(op.Method == "POST", func() { data = contract.Must(json.Marshal(body)) })
	if res, err = c.send(ctx, token, op.Method, path, id, data); err == nil && op.ValidateReply(res, args, id) != nil {
		res, err = nil, v.Err(503, "INVALID_RESPONSE", "incomplete %s response. Check the original request before retrying", op.Name)
	}
	if fault, ok := err.(*v.Error); ok {
		fault.RequestID = cmp.Or(id, contract.Pick(op.Name == "request_get", args.RequestID, ""), fault.RequestID)
	}
	return res, err
}
func (c *Client) directory(who contract.Identity) string {
	return filepath.Join(c.cfg.StateDir, v.Hash(c.cfg.Server+"\x00"+who.Cluster+"\x00"+who.Subject))
}
func (c *Client) save(who contract.Identity, id, digest, operation string) (err error) {
	defer contract.Catch(&err)
	dir, now := c.directory(who), time.Now().UTC()
	contract.Check(os.MkdirAll(dir, 0700))
	contract.Check(os.Chmod(dir, 0700))
	f := contract.Must(os.CreateTemp(dir, ".pending-"))
	defer os.Remove(f.Name())
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()
	contract.Check(json.NewEncoder(f).Encode(JournalEntry{id, who.Cluster, c.cfg.Server, v.Hash(who.Subject), digest, operation, now}))
	contract.Check(f.Sync())
	closed = true
	contract.Check(f.Close())
	parent := contract.Must(os.Open(dir))
	defer parent.Close()
	contract.Check(syscall.Flock(int(parent.Fd()), syscall.LOCK_EX))
	contract.Check(os.Rename(f.Name(), filepath.Join(dir, v.Hash(id+"."+digest)+".json")))
	contract.Check(parent.Sync())
	marker := filepath.Join(dir, ".rotation")
	if info, serr := os.Lstat(marker); serr != nil || now.Sub(info.ModTime()) >= 24*time.Hour {
		files, _ := os.ReadDir(dir)
		for _, fi := range files {
			key, ok := strings.CutSuffix(fi.Name(), ".json")
			if st, ierr := fi.Info(); ok && contract.IsHex64(key) && fi.Type().IsRegular() && ierr == nil && now.Sub(st.ModTime()) >= journalTTL {
				if e, ok := c.readEntry(dir, who, key); ok && now.Sub(e.Created) >= journalTTL {
					_ = os.Remove(filepath.Join(dir, fi.Name()))
				}
			}
		}
		_ = os.WriteFile(marker, nil, 0600)
	}
	return nil
}
func (c *Client) readEntry(dir string, who contract.Identity, key string) (e JournalEntry, ok bool) {
	path := filepath.Join(dir, key+".json")
	if st, err := os.Lstat(path); err == nil && st.Mode().IsRegular() && st.Size() <= 16<<10 {
		data, err := os.ReadFile(path)
		ok = err == nil && json.Unmarshal(data, &e) == nil && e.Server == c.cfg.Server && e.Cluster == who.Cluster && e.Identity == v.Hash(who.Subject) && e.ID != "" && !e.Created.IsZero() && contract.IsHex64(e.Digest) && v.Hash(e.ID+"."+e.Digest) == key
	}
	return
}
func (c *Client) journalPage(ctx context.Context, after string, limit int) (page journalPage, err error) {
	defer contract.Catch(&err)
	page, limit = journalPage{Items: []JournalEntry{}}, cmp.Or(limit, 30)
	contract.Ensure(limit >= 1 && limit <= contract.MaxPageSize && (after == "" || contract.IsHex64(after)), v.Err(400, "INVALID_PAGE", "invalid journal page"))
	who := contract.Must(c.identity(ctx, contract.Must(c.token())))
	contract.Check(ctx.Err())
	dir := c.directory(who)
	entries, rerr := os.ReadDir(dir)
	contract.Check(contract.Pick[error](os.IsNotExist(rerr), nil, rerr))
	seen, last := 0, ""
	for _, f := range entries {
		if key, ok := strings.CutSuffix(f.Name(), ".json"); !ok || !f.Type().IsRegular() {
		} else if !contract.IsHex64(key) {
			page.Skipped += contract.Pick(after == "", 1, 0)
		} else if key > after && seen == limit {
			page.Next, seen = last, seen+1
		} else if key > after && seen < limit {
			if entry, ok := c.readEntry(dir, who, key); ok {
				page.Items = append(page.Items, entry)
			} else {
				page.Skipped++
			}
			last, seen = key, seen+1
		}
	}
	return page, nil
}
func ErrorBody(err error) json.RawMessage {
	fault := v.Err(400, "CLIENT_ERROR", "%s", err.Error())
	_ = errors.As(err, &fault)
	data, _ := json.Marshal(map[string]any{"error": fault})
	return data
}
func toolResult(data json.RawMessage, err error) *mcp.CallToolResult {
	if err != nil {
		data = ErrorBody(err)
	}
	return &mcp.CallToolResult{IsError: err != nil, StructuredContent: data, Content: []mcp.Content{&mcp.TextContent{Text: string(data)}}}
}
func (c *Client) extensions(ctx context.Context) (_ []string, err error) {
	defer contract.Catch(&err)
	op, _ := contract.Lookup("identity_get")
	var who contract.Identity
	contract.Ensure(json.Unmarshal(contract.Must(c.Call(ctx, op, contract.Args{View: "permissions"})), &who) == nil && who.Subject != "" && who.Cluster != "", v.Err(503, "IDENTITY_UNAVAILABLE", "missing verified identity"))
	return who.Extensions, nil
}
func (c *Client) MCP(version, roles string) (_ *mcp.Server, err error) {
	defer contract.Catch(&err)
	catalog := contract.Must(contract.Catalog(roles))
	srv := mcp.NewServer(&mcp.Implementation{Name: "agentcd", Version: version}, &mcp.ServerOptions{Instructions: "Read agentcd://skills/mcp for the English guide. Discover with app_list and app_inspect (or bundle_list/bundle_inspect with --roles bundle). Plan and submit a registered version, wait with run_context until action. Query business telemetry externally for the exact stage. On human-gated stateful targets, propose with approval_request (including mode=operation) and submit non-binding assessments via run_review mode=assess; humans retain final approve/decide authority. Confirm promotion and resource verification or recover with release_rollback. Start with agent_inbox view=actionable. Acknowledge only processed event pages. Use request_get view=unresolved or recent to find lost IDs. Reuse requestId after lost replies. Extension tools depend on role and grants."})
	if roles != "" {
		srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (res mcp.Result, err error) {
				defer contract.Catch(&err)
				res = contract.Must(next(ctx, method, req))
				if page, ok := res.(*mcp.ListToolsResult); ok {
					allowed := contract.Must(c.extensions(ctx))
					page.Tools = slices.DeleteFunc(page.Tools, func(t *mcp.Tool) bool { return !contract.Core(t.Name) && !slices.Contains(allowed, t.Name) })
				}
				return res, nil
			}
		})
	}
	for _, name := range [...]string{"cli", "mcp"} {
		doc, _ := skills.Get(name)
		srv.AddResource(&mcp.Resource{URI: doc.URI, Name: doc.Name, Description: doc.Description, MIMEType: "text/markdown"}, func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: doc.URI, MIMEType: "text/markdown", Text: doc.Markdown}}}, nil
		})
	}
	for _, op := range catalog {
		srv.AddTool(&mcp.Tool{Name: op.Name, Description: op.Description, InputSchema: op.Schema(), OutputSchema: op.OutputSchema(), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: op.Kind == ""}}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return toolResult(func() (data json.RawMessage, err error) {
				defer contract.Catch(&err)
				contract.Ensure(contract.Core(op.Name) || slices.Contains(contract.Must(c.extensions(ctx)), op.Name), v.Err(403, "FORBIDDEN", "tool unavailable for this identity"))
				var args contract.Args
				contract.DoIf(len(req.Params.Arguments) > 0, func() { contract.Check(op.Decode(req.Params.Arguments, &args)) })
				data = contract.Must(c.Call(ctx, op, args))
				if op.Name == "run_context" || op.Name == "app_inspect" || op.Name == "agent_inbox" && args.View == "actionable" {
					return c.actionAvailability(ctx, catalog, data)
				}
				return data, nil
			}()), nil
		})
	}
	return srv, nil
}
func (c *Client) actionAvailability(ctx context.Context, catalog []contract.Operation, raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	contract.Check(dec.Decode(&obj))
	enabled, checked, changed := []string(nil), false, false
	mark := func(list any) {
		for _, entry := range contract.As[[]any](list) {
			if action := contract.As[map[string]any](entry); contract.As[string](action["tool"]) != "" {
				tool := contract.As[string](action["tool"])
				vis := contract.Core(tool)
				if !vis && slices.ContainsFunc(catalog, func(op contract.Operation) bool { return op.Name == tool }) {
					contract.DoIf(!checked, func() { enabled, _ = c.extensions(ctx) }, func() { checked = true })
					vis = slices.Contains(enabled, tool)
				}
				action["available"], changed = vis, true
			}
		}
	}
	mark(obj["actions"])
	mark(contract.As[map[string]any](obj["diagnosis"])["actions"])
	contract.Each(contract.As[[]any](obj["items"]), func(item any) { mark(contract.As[map[string]any](item)["pending"]) })
	if !changed {
		return raw, nil
	}
	return json.Marshal(obj)
}
