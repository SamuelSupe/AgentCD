package skills

import (
	v "agentcd/api/v1alpha1"
	"embed"
)

//go:embed agentcd-cli/SKILL.md agentcd-mcp/SKILL.md
var files embed.FS

type Document struct {
	Name        string `json:"name"`
	URI         string `json:"uri"`
	Description string `json:"description"`
	Markdown    string `json:"markdown,omitempty"`
}

var docs = []Document{{Name: "agentcd-cli", URI: "agentcd://skills/cli", Description: "Operate AgentCD from a shell using agentctl."}, {Name: "agentcd-mcp", URI: "agentcd://skills/mcp", Description: "Discover, assess and recover AgentCD releases using MCP tools."}}

func List() []Document { return append([]Document(nil), docs...) }
func Get(name string) (Document, error) {
	if i, ok := map[string]int{"cli": 0, "mcp": 1}[name]; ok {
		b, _ := files.ReadFile(docs[i].Name + "/SKILL.md")
		return Document{docs[i].Name, docs[i].URI, docs[i].Description, string(b)}, nil
	}
	return Document{}, v.Err(400, "INVALID_SKILL", "choose cli or mcp")
}
