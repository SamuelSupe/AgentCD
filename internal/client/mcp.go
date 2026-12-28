package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/skills"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func asMap(x any) map[string]any { m, _ := x.(map[string]any); return m }
func asSlice(x any) []any        { s, _ := x.([]any); return s }
func ErrorBody(err error) json.RawMessage {
	var fault *v.Error
	if !errors.As(err, &fault) {
		fault = v.Err(400, "CLIENT_ERROR", "%s", err.Error())
	}
	data, _ := json.Marshal(map[string]any{"error": fault})
	return data
}
func toolResult(data json.RawMessage, err error) *mcp.CallToolResult {
	if err != nil {
		data = ErrorBody(err)
	}
	return &mcp.CallToolResult{IsError: err != nil, StructuredContent: data, Content: []mcp.Content{&mcp.TextContent{Text: string(data)}}}
}
func (c *Client) extensions(ctx context.Context) ([]string, error) {
	op, _ := contract.Lookup("identity_get")
	data, err := c.Call(ctx, op, contract.Args{View: "permissions"})
	if err != nil {
		return nil, err
	}
	var who contract.Identity
	if json.Unmarshal(data, &who) != nil || who.Subject == "" || who.Cluster == "" {
		return nil, v.Err(503, "IDENTITY_UNAVAILABLE", "missing verified identity")
	}
	return who.Extensions, nil
}
func (c *Client) MCP(version, roles string) (*mcp.Server, error) {
	catalog, err := contract.Catalog(roles)
	if err != nil {
		return nil, err
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "agentcd", Version: version}, &mcp.ServerOptions{
		Instructions: "Read agentcd://skills/mcp for the English guide. Discover with app_list and app_inspect. Plan and submit a registered version, wait with run_context until action. Query business telemetry externally for the exact stage. Submit your verdict and external references. Confirm promotion and resource verification or recover with release_rollback. Start with agent_inbox view=actionable. Acknowledge only processed event pages. Use request_get view=unresolved or recent to find lost IDs. Reuse requestId after lost replies. Extension tools depend on role and grants.",
	})
	if roles != "" {
		srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				res, err := next(ctx, method, req)
				if page, ok := res.(*mcp.ListToolsResult); err == nil && ok {
					allowed, err := c.extensions(ctx)
					if err != nil {
						return nil, err
					}
					page.Tools = slices.DeleteFunc(page.Tools, func(t *mcp.Tool) bool { return !contract.Core(t.Name) && !slices.Contains(allowed, t.Name) })
				}
				return res, err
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
			var args contract.Args
			var data json.RawMessage
			var err error
			if !contract.Core(op.Name) {
				if allowed, e := c.extensions(ctx); e != nil {
					err = e
				} else if !slices.Contains(allowed, op.Name) {
					err = v.Err(403, "FORBIDDEN", "tool unavailable for this identity")
				}
			}
			if err == nil && len(req.Params.Arguments) > 0 {
				err = op.Decode(req.Params.Arguments, &args)
			}
			if err == nil {
				data, err = c.Call(ctx, op, args)
			}
			if err == nil && (op.Name == "run_context" || op.Name == "app_inspect" || op.Name == "agent_inbox" && args.View == "actionable") {
				data, err = c.actionAvailability(ctx, catalog, data)
			}
			return toolResult(data, err), nil
		})
	}
	return srv, nil
}
func (c *Client) actionAvailability(ctx context.Context, catalog []contract.Operation, raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return nil, err
	}
	var enabled []string
	checked, changed := false, false
	mark := func(list any) {
		for _, entry := range asSlice(list) {
			action := asMap(entry)
			tool, _ := action["tool"].(string)
			if tool == "" {
				continue
			}
			visible := contract.Core(tool)
			if !visible && slices.ContainsFunc(catalog, func(op contract.Operation) bool { return op.Name == tool }) {
				if !checked {
					enabled, _ = c.extensions(ctx)
					checked = true
				}
				visible = slices.Contains(enabled, tool)
			}
			action["available"], changed = visible, true
		}
	}
	mark(obj["actions"])
	mark(asMap(obj["diagnosis"])["actions"])
	for _, item := range asSlice(obj["items"]) {
		mark(asMap(item)["pending"])
	}
	if !changed {
		return raw, nil
	}
	return json.Marshal(obj)
}
