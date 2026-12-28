package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/client"
	"agentcd/internal/contract"
	"agentcd/skills"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var version = "dev"

const helpText = `agentctl - continuous delivery for external AI agents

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
`

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, string(client.ErrorBody(err)))
		os.Exit(1)
	}
}

func run(ctx context.Context, argv []string) error {
	if len(argv) == 0 || argv[0] == "help" || argv[0] == "--help" || argv[0] == "-h" {
		fmt.Print(helpText)
		return nil
	}
	enc := json.NewEncoder(os.Stdout)
	switch argv[0] {
	case "version", "--version":
		fmt.Println(version)
		return nil
	case "openapi":
		return enc.Encode(contract.OpenAPI(version))
	case "schema":
		tools := []any{}
		for _, op := range contract.Operations {
			if len(argv) == 1 && !contract.Core(op.Name) || len(argv) > 1 && argv[1] != "--all" && argv[1] != op.Name {
				continue
			}
			tools = append(tools, map[string]any{"name": op.Name, "role": contract.ToolRole(op.Name), "method": op.Method, "path": op.Path, "description": op.Description, "inputSchema": op.Schema(), "outputSchema": op.OutputSchema()})
		}
		if len(tools) == 0 {
			return v.Err(400, "UNKNOWN_OPERATION", "unknown tool")
		}
		return enc.Encode(tools)
	case "skill":
		a := argv[1:]
		if len(a) == 1 && a[0] == "list" {
			return enc.Encode(skills.List())
		}
		if len(a) == 0 || a[0] != "get" || len(a) > 2 {
			return v.Err(400, "INVALID_ARGUMENT", "use agentctl skill list or agentctl skill get [cli|mcp]")
		}
		name := "cli"
		if len(a) == 2 {
			name = a[1]
		}
		doc, err := skills.Get(name)
		if err != nil {
			return err
		}
		_, err = fmt.Fprint(os.Stdout, doc.Markdown)
		return err
	case "mcp":
		cfg, c, err := client.Env(), new(client.Client), error(nil)
		if cfg.Server != "" || cfg.TokenFile != "" {
			if c, err = client.New(cfg); err != nil {
				return err
			}
		}
		fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
		roles := fs.String("roles", os.Getenv("AGENTCD_MCP_ROLES"), "")
		if err = fs.Parse(argv[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return v.Err(400, "INVALID_ARGUMENT", "use mcp [--roles LIST]")
		}
		srv, err := c.MCP(version, *roles)
		if err != nil {
			return err
		}
		return srv.Run(ctx, &mcp.StdioTransport{})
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
		fmt.Print(helpText)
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

func parseArgs(op contract.Operation, argv []string, cfg *client.Config) (args contract.Args, err error) {
	pos := ""
	if len(argv) > 0 && !strings.HasPrefix(argv[0], "-") {
		pos, argv = argv[0], argv[1:]
	}
	fs := flag.NewFlagSet(op.Name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	file := fs.String("f", "", "")
	fields := map[string]*string{
		"request-id": &args.RequestID, "external-task-id": &args.ExternalTaskID, "operation-id": &args.OperationID,
		"until": &args.Until, "view": &args.View, "lane": &args.Lane, "mode": &args.Mode, "source-run-id": &args.SourceRunID,
		"namespace": &args.Namespace, "app": &args.App, "reconcile-digest": &args.ReconcileDigest, "approval-digest": &args.ApprovalDigest,
		"release-version": &args.ReleaseVersion, "category": &args.Category, "subscription": &args.Subscription, "cursor": &args.Cursor, "after": &args.After,
	}
	if op.Name == "artifact_register" {
		fields["image"] = &args.Image
	}
	if op.Name == "app_repair" || op.Name == "app_adopt" {
		fields["preview-digest"], fields["reason"] = &args.PreviewDigest, &args.Reason
	}
	for name := range fields {
		fs.String(name, "", "")
	}
	for _, k := range []string{"event-types", "wait-seconds", "limit", "revision"} {
		fs.String(k, "", "")
	}
	fs.StringVar(&cfg.Server, "server", cfg.Server, "")
	fs.StringVar(&cfg.CAFile, "ca", cfg.CAFile, "")
	fs.StringVar(&cfg.TokenFile, "token-file", cfg.TokenFile, "")
	fs.StringVar(&cfg.StateDir, "state-dir", cfg.StateDir, "")
	fs.DurationVar(&cfg.Timeout, "timeout", cfg.Timeout, "")
	if err = fs.Parse(argv); err != nil {
		return args, err
	}
	if fs.NArg() != 0 {
		return args, v.Err(400, "INVALID_ARGUMENT", "unexpected positional argument")
	}
	if *file != "" {
		var in io.Reader = os.Stdin
		if *file != "-" {
			f, openErr := os.Open(*file)
			if openErr != nil {
				return args, openErr
			}
			defer f.Close()
			in = f
		}
		data, readErr := io.ReadAll(io.LimitReader(in, v.MaxCommand+1025))
		if readErr != nil {
			return args, readErr
		}
		if len(data) > v.MaxCommand+1024 {
			return args, v.Err(413, "COMMAND_TOO_LARGE", "input exceeds size limit")
		}
		if err = op.Decode(data, &args); err != nil {
			return args, err
		}
	}
	assign := func(dst *string, s string) error {
		if s == "" {
			return nil
		}
		if *dst != "" && *dst != s {
			return v.Err(400, "INVALID_ARGUMENT", "conflicting argument values")
		}
		*dst = s
		return nil
	}
	if pos != "" {
		if op.Name == "request_get" {
			err = assign(&args.RequestID, pos)
		} else if op.Name == "agent_inbox" || strings.Contains(op.Path, "{namespace}") || contract.NestedTarget(op) {
			ns, app, ok := strings.Cut(pos, "/")
			if !ok || ns == "" || app == "" || strings.Contains(app, "/") {
				return args, v.Err(400, "INVALID_ARGUMENT", "use namespace/app")
			}
			if err = assign(&args.Namespace, ns); err == nil {
				err = assign(&args.App, app)
			}
		} else {
			err = assign(&args.RunID, pos)
		}
		if err != nil {
			return args, err
		}
	}
	given := map[string]string{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = f.Value.String() })
	for name, dst := range fields {
		if err = assign(dst, given[name]); err != nil {
			return args, err
		}
	}
	if ev := given["event-types"]; ev != "" {
		list := strings.Split(ev, ",")
		if len(args.EventTypes) != 0 && !slices.Equal(list, args.EventTypes) {
			return args, v.Err(400, "INVALID_ARGUMENT", "conflicting event types")
		}
		args.EventTypes = list
	}
	if contract.NestedTarget(op) && (args.Namespace != "" || args.App != "") {
		if args.Namespace == "" || args.App == "" {
			return args, v.Err(400, "INVALID_ARGUMENT", "use namespace/app")
		}
		t := v.Target{Namespace: args.Namespace, App: args.App}
		if args.Target != nil && *args.Target != t {
			return args, v.Err(400, "INVALID_ARGUMENT", "conflicting target values")
		}
		args.Target, args.Namespace, args.App = &t, "", ""
	}
	if id, set := given["request-id"]; set && id == "" {
		return args, v.Err(400, "REQUEST_ID_INVALID", "supply a nonempty request ID")
	}
	for _, n := range []struct {
		flag, key string
		dst       *int
	}{{"wait-seconds", "waitSeconds", &args.WaitSeconds}, {"limit", "limit", &args.Limit}, {"revision", "revision", &args.Revision}} {
		if raw, ok := given[n.flag]; ok {
			val, numErr := contract.Number(n.key, raw)
			if numErr != nil {
				return args, numErr
			}
			if *n.dst != 0 && val != *n.dst {
				return args, v.Err(400, "INVALID_ARGUMENT", "conflicting values for %s", n.key)
			}
			*n.dst = val
		}
	}
	return args, nil
}
