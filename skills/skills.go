// Package skills embeds the same English Agent Skills shipped in the release.
package skills

import (
	_ "embed"

	v "agentcd/api/v1alpha1"
)

//go:embed agentcd-cli/SKILL.md
var cli string

//go:embed agentcd-mcp/SKILL.md
var mcp string

type Document struct {
	Name        string `json:"name"`
	URI         string `json:"uri"`
	Description string `json:"description"`
	Markdown    string `json:"markdown,omitempty"`
}

func List() []Document {
	return []Document{
		{Name: "agentcd-cli", URI: "agentcd://skills/cli", Description: "Operate AgentCD from a shell using agentctl."},
		{Name: "agentcd-mcp", URI: "agentcd://skills/mcp", Description: "Discover, assess and recover AgentCD releases using MCP tools."},
	}
}

func Get(name string) (Document, error) {
	docs := List()
	switch name {
	case "cli":
		docs[0].Markdown = cli
		return docs[0], nil
	case "mcp":
		docs[1].Markdown = mcp
		return docs[1], nil
	}
	return Document{}, v.Err(400, "INVALID_SKILL", "choose cli or mcp")
}
