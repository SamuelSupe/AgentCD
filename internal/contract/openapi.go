package contract

import (
	"maps"
	"slices"
	"strings"
)

// OpenAPI reuses the tool contract but moves transport-only identifiers into
// path and header parameters. Local tools have no network counterpart.
func OpenAPI(version string) map[string]any {
	paths := schema{}
	for _, op := range Operations {
		if op.Method == "LOCAL" {
			continue
		}
		spec := op.Schema()
		props := spec["properties"].(schema)
		required, _ := spec["required"].([]string)
		var params []schema
		for _, name := range op.httpFields() {
			where, wireName := "", name
			switch {
			case strings.Contains(op.Path, "{"+name+"}"):
				where = "path"
			case op.Method == "GET":
				where = "query"
			case name == "requestId":
				where = "header"
				wireName = "Idempotency-Key"
			}
			if where == "" {
				continue
			}
			params = append(params, schema{"in": where, "name": wireName, "required": where == "path" || (where == "header" && op.Kind != "adopt" && op.Kind != "repair") || slices.Contains(required, name), "schema": props[name]})
			delete(props, name)
			required = slices.DeleteFunc(required, func(f string) bool { return f == name })
		}
		if len(required) == 0 {
			delete(spec, "required")
		} else {
			spec["required"] = required
		}
		shape := op.successSchema()
		if op.Name == "request_get" {
			// The HTTP request-ID path never returns the collection variant.
			delete(shape, "oneOf")
			maps.Copy(shape, receiptFields())
		}
		success := schema{"description": "Observed state or the result of a replay", "content": schema{"application/json": schema{"schema": shape}}}
		responses := schema{"200": success, "default": schema{"description": "Structured command or transport error",
			"content": schema{"application/json": schema{"schema": schema{"$ref": "#/components/schemas/Error"}}}}}
		method := schema{"operationId": op.Name, "description": op.Description, "responses": responses}
		if len(params) > 0 {
			method["parameters"] = params
		}
		if op.Method == "POST" || op.Method == "PATCH" {
			method["requestBody"] = schema{"required": true, "content": schema{"application/json": schema{"schema": spec}}}
		}
		if op.Kind != "" {
			accepted := shape
			if op.Kind == "repair" || op.Kind == "adopt" {
				accepted = maps.Clone(shape)
				delete(accepted, "oneOf")
				maps.Copy(accepted, receiptFields())
			}
			responses["202"] = schema{"description": "Persisted request. Check runState and commandState before advancing.",
				"headers": schema{"Location": schema{"schema": schema{"type": "string"}}}, "content": schema{"application/json": schema{"schema": accepted}}}
		}
		if paths[op.Path] == nil {
			paths[op.Path] = schema{}
		}
		paths[op.Path].(schema)[strings.ToLower(op.Method)] = method
	}
	return schema{"openapi": "3.1.0", "info": schema{"title": "AgentCD", "version": version}, "paths": paths,
		"security":   []schema{{"agentToken": []string{}}},
		"components": schema{"securitySchemes": schema{"agentToken": schema{"type": "http", "scheme": "bearer", "description": "Kubernetes token for the configured AgentCD audience"}}, "schemas": schema{"Error": errorShape()}}}
}
