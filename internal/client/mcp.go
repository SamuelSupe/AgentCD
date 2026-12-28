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

func ErrorBody(err error) json.RawMessage {
	var fault *v.Error
	if !errors.As(err, &fault) {
		fault = v.Err(400, "CLIENT_ERROR", "%s", err.Error())
	}
	data, _ := json.Marshal(map[string]any{"error": fault})
	return data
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

// Token rotation or a policy change can alter a long-lived session's grants.
// Filter each fresh tools/list result without mutating the server's registry.
func (c *Client) filterTools(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		result, err := next(ctx, method, req)
		page, ok := result.(*mcp.ListToolsResult)
		if err != nil || !ok {
			return result, err
		}
		allowed, err := c.extensions(ctx)
		if err != nil {
			return nil, err
		}
		page.Tools = slices.DeleteFunc(page.Tools, func(t *mcp.Tool) bool {
			return !contract.Core(t.Name) && !slices.Contains(allowed, t.Name)
		})
		return page, nil
	}
}

func (c *Client) MCP(version, roles string) (*mcp.Server, error) {
	catalog, err := contract.Catalog(roles)
	if err != nil {
		return nil, err
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "agentcd", Version: version}, &mcp.ServerOptions{
		Instructions: "Read agentcd://skills/mcp for the English guide. Discover with app_list and app_inspect. Plan and submit a registered version, wait with run_context until action. Query business telemetry externally for the exact stage. Submit your verdict and external references. Confirm promotion and resource verification or recover with release_rollback. Start with agent_inbox view=actionable. Acknowledge only processed event pages. Use request_get view=unresolved or recent to find lost IDs. Reuse requestId after lost replies. Extension tools depend on role and grants.",
	})
	if roles != "" {
		server.AddReceivingMiddleware(c.filterTools)
	}
	for _, name := range []string{"cli", "mcp"} {
		doc, _ := skills.Get(name)
		server.AddResource(&mcp.Resource{URI: doc.URI, Name: doc.Name, Description: doc.Description, MIMEType: "text/markdown"}, func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: doc.URI, MIMEType: "text/markdown", Text: doc.Markdown}}}, nil
		})
	}
	for _, op := range catalog {
		tool := &mcp.Tool{
			Name: op.Name, Description: op.Description, InputSchema: op.Schema(), OutputSchema: op.OutputSchema(),
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: op.Kind == ""},
		}
		server.AddTool(tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if !contract.Core(op.Name) {
				allowed, err := c.extensions(ctx)
				if err != nil {
					return toolResult(nil, err), nil
				}
				if !slices.Contains(allowed, op.Name) {
					return toolResult(nil, v.Err(403, "FORBIDDEN", "tool unavailable for this identity")), nil
				}
			}
			var args contract.Args
			var data json.RawMessage
			var err error
			if len(req.Params.Arguments) > 0 {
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
	return server, nil
}

// send validates a complete JSON object. Forward the same document for both
// MCP representations, without rounding int64 epochs through float64.
func toolResult(data json.RawMessage, err error) *mcp.CallToolResult {
	if err != nil {
		data = ErrorBody(err)
	}
	return &mcp.CallToolResult{
		IsError:           err != nil,
		StructuredContent: data,
		Content:           []mcp.Content{&mcp.TextContent{Text: string(data)}},
	}
}

// An extension hint can be useful to a publishing agent even when the
// corresponding tool is only available to an approver or an operator.
func (c *Client) actionAvailability(ctx context.Context, catalog []contract.Operation, raw json.RawMessage) (json.RawMessage, error) {
	var obj map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&obj); err != nil {
		return nil, err
	}
	var enabled []string
	checked, changed := false, false
	mark := func(actions any) {
		entries, _ := actions.([]any)
		for _, entry := range entries {
			action, _ := entry.(map[string]any)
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
			action["available"] = visible
			changed = true
		}
	}
	mark(obj["actions"])
	nested, _ := obj["diagnosis"].(map[string]any)
	mark(nested["actions"])
	items, _ := obj["items"].([]any)
	for _, entry := range items {
		item, _ := entry.(map[string]any)
		mark(item["pending"])
	}
	if !changed {
		return raw, nil
	}
	return json.Marshal(obj)
}
