package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/client"
	"agentcd/internal/contract"
	"agentcd/skills"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var version = "dev"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, string(client.ErrorBody(err)))
		os.Exit(1)
	}
}
func usage() {
	fmt.Print(`agentctl - continuous delivery for external AI agents

  agentctl identity get [--view permissions]
  agentctl app list
  agentctl app inspect NAMESPACE/APP [--view summary|permissions|live|diagnosis|all]
  agentctl app adopt NAMESPACE/APP --mode preview [--release-version VERSION]
  agentctl app adopt NAMESPACE/APP --mode apply --release-version VERSION --preview-digest DIGEST --reason TEXT
  agentctl app control -f change.json
  agentctl artifact list NAMESPACE/APP
  agentctl artifact register NAMESPACE/APP --release-version VERSION --image REPO@sha256:DIGEST
  agentctl release plan NAMESPACE/APP --release-version VERSION
  agentctl release submit -f release.json [--external-task-id ID] [--approval-digest DIGEST]
  agentctl release rollback NAMESPACE/APP --source-run-id RUN
  agentctl release rollback -f recovery.json
  agentctl release history NAMESPACE/APP
  agentctl run context RUN [--view full] [--until change|action|decision|intervention|finished] [--cursor CURSOR] [--wait-seconds 1..30]
  agentctl run watch RUN [--until change|action|decision|intervention|finished] [--cursor CURSOR] [--wait-seconds 1..30]
  agentctl run decide|control RUN -f command.json
  agentctl operation submit -f operation.json [--external-task-id ID]
  agentctl agent inbox [NAMESPACE/APP] [--subscription NAME] [--after CURSOR] [--wait-seconds 1..30]
  agentctl agent inbox [NAMESPACE/APP] --view actionable [--wait-seconds 1..30] [--limit N --after CURSOR]
  agentctl agent inbox --view pending [--limit N --after TARGET]
  agentctl agent inbox NAMESPACE/APP --view pending
  agentctl inbox ack NAMESPACE/APP --cursor ID [--subscription NAME] [--reconcile-digest DIGEST]
  agentctl app repair NAMESPACE/APP --mode preview
  agentctl app repair NAMESPACE/APP --mode apply --preview-digest DIGEST --reason TEXT
  agentctl request get ID
  agentctl request get --view unresolved|recent [--external-task-id ID] [--namespace NS --app NAME] [--limit N --after CURSOR]
  agentctl request local [--limit N --after CURSOR]

  agentctl skill list | skill get [cli|mcp]    (English, offline)
  agentctl schema [--all|TOOL] | openapi | version
  agentctl mcp [--roles approval,collaboration,operations,diagnostics,onboarding,management,artifacts,governance|all]

Use schema --all for approval, coordination, diagnostics and operations commands.
Use -f FILE (or - for stdin) for JSON. Use --request-id ID to safely replay writes.
Set AGENTCD_SERVER, AGENTCD_TOKEN_FILE, AGENTCD_CA and optionally AGENTCD_STATE_DIR.
`)
}

func run(ctx context.Context, argv []string) error {
	if len(argv) == 0 {
		usage()
		return nil
	}
	switch argv[0] {
	case "help", "--help", "-h":
		usage()
		return nil
	case "version", "--version":
		fmt.Println(version)
		return nil
	case "openapi":
		return json.NewEncoder(os.Stdout).Encode(contract.OpenAPI(version))
	case "schema":
		return showSchema(argv[1:])
	case "skill":
		return skill(argv[1:])
	case "mcp":
		return serveMCP(ctx, argv[1:])
	}
	if len(argv) < 2 {
		return v.Err(400, "UNKNOWN_OPERATION", "expected a resource and command")
	}
	op, ok := contract.Lookup(argv[0] + " " + argv[1])
	if !ok {
		return v.Err(400, "UNKNOWN_OPERATION", "see agentctl help")
	}

	cfg := client.Env()
	args, err := parseArgs(op, argv[2:], &cfg)
	if errors.Is(err, flag.ErrHelp) {
		usage()
		return nil
	}
	if err != nil {
		return err
	}
	c, err := client.New(cfg)
	if err != nil {
		return err
	}
	data, err := c.Call(ctx, op, args)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, string(data))
	return err
}

func showSchema(args []string) error {
	tools := []any{}
	for _, op := range contract.Operations {
		if len(args) == 0 && !contract.Core(op.Name) || len(args) > 0 && args[0] != "--all" && args[0] != op.Name {
			continue
		}
		tools = append(tools, map[string]any{"name": op.Name, "role": contract.ToolRole(op.Name), "method": op.Method, "path": op.Path, "description": op.Description, "inputSchema": op.Schema(), "outputSchema": op.OutputSchema()})
	}
	if len(tools) == 0 {
		return v.Err(400, "UNKNOWN_OPERATION", "unknown tool")
	}
	return json.NewEncoder(os.Stdout).Encode(tools)
}

func skill(args []string) error {
	if len(args) == 1 && args[0] == "list" {
		return json.NewEncoder(os.Stdout).Encode(skills.List())
	}
	if len(args) == 0 || args[0] != "get" || len(args) > 2 {
		return v.Err(400, "INVALID_ARGUMENT", "use agentctl skill list or agentctl skill get [cli|mcp]")
	}
	name := "cli"
	if len(args) == 2 {
		name = args[1]
	}
	doc, err := skills.Get(name)
	if err != nil {
		return err
	}
	_, err = fmt.Fprint(os.Stdout, doc.Markdown)
	return err
}

func serveMCP(ctx context.Context, args []string) error {
	cfg := client.Env()
	// Without connection settings a new caller can still read the two skills.
	c := new(client.Client)
	if cfg.Server != "" || cfg.TokenFile != "" {
		var err error
		c, err = client.New(cfg)
		if err != nil {
			return err
		}
	}
	flags := flag.NewFlagSet("mcp", flag.ContinueOnError)
	roles := flags.String("roles", os.Getenv("AGENTCD_MCP_ROLES"), "comma-separated role selection")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return v.Err(400, "INVALID_ARGUMENT", "use mcp [--roles LIST]")
	}
	server, err := c.MCP(version, *roles)
	if err != nil {
		return err
	}
	return server.Run(ctx, &mcp.StdioTransport{})
}
