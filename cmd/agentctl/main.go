package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"reflect"
	"slices"
	"strconv"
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
  agentctl app rebaseline NAMESPACE/APP --mode preview --release-version VERSION --evidence-refs REF[,REF...]
  agentctl app rebaseline NAMESPACE/APP --mode apply --release-version VERSION --evidence-refs REF[,REF...] --preview-digest DIGEST --reason TEXT [--approval-digest DIGEST]
  agentctl app reconcile-template NAMESPACE/APP --mode preview --release-version VERSION --evidence-refs sha256:HEX[,sha256:HEX...]
  agentctl app reconcile-template NAMESPACE/APP --mode apply --release-version VERSION --evidence-refs sha256:HEX[,sha256:HEX...] --preview-digest DIGEST --approval-digest DIGEST --reason TEXT
  agentctl app control -f change.json
  agentctl app environment -f environment.json
  agentctl artifact list NAMESPACE/APP
  agentctl artifact register NAMESPACE/APP --release-version VERSION --image REPO@sha256:DIGEST [--pod-template FILE|-]
  agentctl release plan NAMESPACE/APP --release-version VERSION
  agentctl release submit -f release.json [--external-task-id ID] [--approval-digest DIGEST]
  agentctl release rollback NAMESPACE/APP --source-run-id RUN
  agentctl release rollback -f recovery.json
  agentctl release history NAMESPACE/APP
  agentctl run context RUN [--view full] [--until change|action|decision|intervention|finished] [--cursor CURSOR] [--wait-seconds 1..30]
  agentctl run watch RUN [--until change|action|decision|intervention|finished] [--cursor CURSOR] [--wait-seconds 1..30]
  agentctl run decide|control RUN -f command.json
  agentctl run review RUN --mode approve|reject|assess --base-revision N --control-epoch N --step-id STEP --iteration N --reason TEXT --evidence-refs REF[,REF...] [--approval-digest DIGEST] [--recommendation proceed|pause|rollback|investigate] [--summary TEXT]
  agentctl approval get NAMESPACE/APP
  agentctl approval request NAMESPACE/APP --mode release|repair|adopt|rebaseline|reconcileTemplate|operation|bundle|bundleAdopt|bundleRepair|bundleRollback --reason TEXT --evidence-refs REF[,REF...] [--release-version VERSION] [--bundle-version VERSION] [--preview-digest DIGEST] [--operation-template TEMPLATE]
  agentctl approval review NAMESPACE/APP --mode approve|reject|withdraw --approval-digest DIGEST --reason TEXT
  agentctl operation submit -f operation.json [--external-task-id ID] [--approval-digest DIGEST]
  agentctl bundle list [--limit N --after CURSOR]
  agentctl bundle inspect NAMESPACE/APP [--view all|summary|live|permissions]
  agentctl bundle plan NAMESPACE/APP --bundle-version VERSION [--mode rollback]
  agentctl bundle register NAMESPACE/APP --bundle-version VERSION --bundle-digest REPO@sha256:DIGEST
  agentctl bundle submit NAMESPACE/APP --bundle-version VERSION --preview-digest DIGEST [--prune] [--approval-digest DIGEST] [--reason TEXT] [--evidence-refs REF[,REF...]]
  agentctl bundle adopt NAMESPACE/APP --mode preview|apply [--bundle-version VERSION] [--preview-digest DIGEST --reason TEXT]
  agentctl bundle repair NAMESPACE/APP --mode preview|apply [--preview-digest DIGEST --reason TEXT]
  agentctl bundle rollback NAMESPACE/APP --reason TEXT [--bundle-version VERSION] [--bundle-digest DIGEST] [--approval-digest DIGEST] [--preview-digest DIGEST] [--prune]
  agentctl review list [--namespace NS --app APP] [--view actionable|pending]
  agentctl review show NAMESPACE/APP [--run-id RUN] [--json]
  agentctl review decide NAMESPACE/APP --continue|--freeze|--rollback [--reason TEXT] [--evidence-refs REF[,REF...]] [--confirm NAMESPACE/APP]
  agentctl discover --namespace NS [--kubeconfig PATH] [--context NAME] [--output text|json|yaml] [--out-dir DIR]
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
  agentctl notification preview NAMESPACE/APP [--event-type TYPE]
  agentctl notification status NAMESPACE/APP [--policy NAME] [--destination NAME] [--lane standard|incident] [--run-id RUN] [--event-id ID]
  agentctl notification control NAMESPACE/APP -f control.json

  agentctl template-digest -f FILE|- --container APP [--version-env VAR] (offline, reviewed Deployment JSON; recommended)
  agentctl secret-items-digest -f FILE|-       (offline, reviewed Secret volume items JSON; alias: telemetry-items-digest)
  agentctl exec-probe-digest -f FILE|-         (offline, legacy reviewed startupProbe JSON)
  agentctl skill list | skill get [cli|mcp]    (English, offline)
  agentctl schema [--all|TOOL] | openapi | version
  agentctl mcp [--roles approval,collaboration,operations,diagnostics,onboarding,management,artifacts,governance,bundle|all]

Use schema --all for approval, coordination, diagnostics and operations commands.
Use -f FILE (or - for stdin) for JSON. Use --request-id ID to safely replay writes.
Set AGENTCD_SERVER, AGENTCD_TOKEN_FILE, AGENTCD_CA and optionally AGENTCD_STATE_DIR.
`

func writeOut(s string) error {
	_, err := os.Stdout.WriteString(s)
	return err
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		_, _ = os.Stderr.WriteString(string(client.ErrorBody(err)) + "\n")
		os.Exit(1)
	}
}
func run(ctx context.Context, argv []string) (err error) {
	defer contract.Catch(&err)
	if len(argv) == 0 || strings.Contains(" help --help -h ", " "+argv[0]+" ") {
		return writeOut(helpText)
	}
	enc := json.NewEncoder(os.Stdout)
	switch argv[0] {
	case "exec-probe-digest":
		return writeOut(contract.Must(execProbeDigest(argv[1:], os.Stdin)) + "\n")
	case "telemetry-items-digest", "secret-items-digest":
		return writeOut(contract.Must(telemetryItemsDigest(argv[1:], os.Stdin)) + "\n")
	case "template-digest":
		return writeOut(contract.Must(templateDigest(argv[1:], os.Stdin)) + "\n")
	case "version", "--version":
		return writeOut(version + "\n")
	case "openapi":
		return enc.Encode(contract.OpenAPI(version))
	case "schema":
		tools := []any{}
		for _, op := range contract.Operations {
			if len(argv) == 1 && contract.Core(op.Name) || len(argv) > 1 && (argv[1] == "--all" || argv[1] == op.Name) {
				tools = append(tools, map[string]any{"name": op.Name, "role": contract.ToolRole(op.Name), "method": op.Method, "path": op.Path, "description": op.Description, "inputSchema": op.Schema(), "outputSchema": op.OutputSchema()})
			}
		}
		contract.Ensure(len(tools) > 0, v.Err(400, "UNKNOWN_OPERATION", "unknown tool"))
		return enc.Encode(tools)
	case "skill":
		a := argv[1:]
		if len(a) == 1 && a[0] == "list" {
			return enc.Encode(skills.List())
		}
		contract.Ensure(len(a) > 0 && a[0] == "get" && len(a) <= 2, v.Err(400, "INVALID_ARGUMENT", "use agentctl skill list or agentctl skill get [cli|mcp]"))
		return writeOut(contract.Must(skills.Get(append(a, "cli")[1])).Markdown)
	case "review":
		return runReview(ctx, argv[1:], os.Stdin, os.Stdout, os.Stderr)
	case "discover":
		return runDiscover(ctx, argv[1:], os.Stdout)
	case "mcp":
		cfg, c, fs := client.Env(), new(client.Client), flag.NewFlagSet("mcp", flag.ContinueOnError)
		roles := fs.String("roles", os.Getenv("AGENTCD_MCP_ROLES"), "")
		contract.Check(fs.Parse(argv[1:]))
		contract.Ensure(fs.NArg() == 0, v.Err(400, "INVALID_ARGUMENT", "use mcp [--roles LIST]"))
		contract.DoIf(cfg.Server != "" || cfg.TokenFile != "", func() { c = contract.Must(client.New(cfg)) })
		return contract.Must(c.MCP(version, *roles)).Run(ctx, &mcp.StdioTransport{})
	}
	contract.Ensure(len(argv) >= 2, v.Err(400, "UNKNOWN_OPERATION", "expected a resource and command"))
	op, ok := contract.Lookup(argv[0] + " " + argv[1])
	contract.Ensure(ok, v.Err(400, "UNKNOWN_OPERATION", "see agentctl help"))
	cfg := client.Env()
	args, perr := parseArgs(op, argv[2:], &cfg)
	if errors.Is(perr, flag.ErrHelp) {
		return writeOut(helpText)
	}
	contract.Check(perr)
	return writeOut(string(contract.Must(contract.Must(client.New(cfg)).Call(ctx, op, args))) + "\n")
}
func parseArgs(op contract.Operation, argv []string, cfg *client.Config) (args contract.Args, err error) {
	defer contract.Catch(&err)
	pos := ""
	contract.DoIf(len(argv) > 0 && !strings.HasPrefix(argv[0], "-"), func() { pos, argv = argv[0], argv[1:] })
	fs := flag.NewFlagSet(op.Name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	file := fs.String("f", "", "")
	extra := ""
	switch {
	case op.Name == "artifact_register":
		extra = " image pod-template"
	case op.SupportsPreview():
		extra = " preview-digest reason"
		if op.Kind == "environment" {
			extra += " environment-action environment-template"
		} else {
			extra += " evidence-refs"
		}
	case op.Name == "release_rollback":
		extra = " reason evidence-refs"
	case op.Name == "notification_control" || op.Name == "webhook_control":
		extra = " from-route to-route reason"
	case op.Name == "approval_request":
		extra = " preview-digest reason evidence-refs operation-template"
	case op.Name == "approval_review":
		extra = " reason"
	case op.Name == "run_review":
		extra = " base-revision control-epoch step-id iteration reason evidence-refs recommendation summary"
	case op.Name == "bundle_register":
		extra = " bundle-digest"
	case op.Name == "bundle_submit":
		extra = " preview-digest reason evidence-refs"
	case op.Name == "bundle_rollback":
		extra = " bundle-digest preview-digest reason evidence-refs"
	case op.Name == "operation_submit" || op.Name == "release_submit":
		extra = " preview-digest reason evidence-refs"
	}
	for k := range strings.FieldsSeq("server ca token-file state-dir request-id external-task-id operation-id until view lane mode source-run-id namespace app reconcile-digest approval-digest release-version bundle-version category subscription cursor after event-types wait-seconds limit revision policy destination event-type event-id run-id" + extra) {
		fs.String(k, "", "")
	}
	if op.Name == "bundle_submit" || op.Name == "bundle_rollback" {
		fs.Bool("prune", false, "")
	}
	fs.DurationVar(&cfg.Timeout, "timeout", cfg.Timeout, "")
	contract.Check(fs.Parse(argv))
	contract.Ensure(fs.NArg() == 0, v.Err(400, "INVALID_ARGUMENT", "unexpected positional argument"))
	readJSON := func(path string) []byte {
		in := io.Reader(os.Stdin)
		if path != "-" {
			f := contract.Must(os.Open(path))
			defer f.Close()
			in = f
		}
		data := contract.Must(io.ReadAll(io.LimitReader(in, v.MaxCommand+1025)))
		contract.Ensure(len(data) <= v.MaxCommand+1024, v.Err(413, "COMMAND_TOO_LARGE", "input exceeds size limit"))
		return data
	}
	if *file != "" {
		contract.Check(op.Decode(readJSON(*file), &args))
	}
	assign := func(dst *string, s string) {
		contract.DoIf(s != "", func() {
			contract.Ensure(*dst == "" || *dst == s, v.Err(400, "INVALID_ARGUMENT", "conflicting argument values"))
		}, func() { *dst = s })
	}
	switch {
	case pos == "":
	case op.Name == "request_get":
		assign(&args.RequestID, pos)
	case op.Name == "agent_inbox" || strings.Contains(op.Path, "{namespace}") || contract.NestedTarget(op):
		ns, app, ok := strings.Cut(pos, "/")
		contract.Ensure(ok && ns != "" && app != "" && !strings.Contains(app, "/"), v.Err(400, "INVALID_ARGUMENT", "use namespace/app"))
		assign(&args.Namespace, ns)
		assign(&args.App, app)
	default:
		assign(&args.RunID, pos)
	}
	rv, cfgFlags := reflect.ValueOf(&args).Elem(), map[string]*string{"server": &cfg.Server, "ca": &cfg.CAFile, "token-file": &cfg.TokenFile, "state-dir": &cfg.StateDir}
	fs.Visit(func(f *flag.Flag) {
		val, name := f.Value.String(), f.Name
		switch {
		case cfgFlags[name] != nil:
			*cfgFlags[name] = val
		case name == "f" || name == "timeout":
		case name == "pod-template":
			contract.Ensure(args.PodTemplate == nil && val != "" && !(val == "-" && *file == "-"), v.Err(400, "INVALID_ARGUMENT", "provide one Pod template JSON file or stdin"))
			contract.Check(contract.DecodePodTemplate(readJSON(val), &args.PodTemplate))
		case name == "control-epoch":
			n, perr := strconv.ParseInt(val, 10, 64)
			contract.Ensure(perr == nil && n >= 1, v.Err(400, "INVALID_ARGUMENT", "control-epoch must be a positive integer"))
			contract.Ensure(args.Epoch == 0 || args.Epoch == n, v.Err(400, "INVALID_ARGUMENT", "conflicting values for %s", name))
			args.Epoch = n
		case name == "base-revision" || name == "iteration":
			n, perr := strconv.ParseInt(val, 10, 32)
			contract.Ensure(perr == nil && n >= 1, v.Err(400, "INVALID_ARGUMENT", "%s must be a positive integer", name))
			if name == "base-revision" {
				contract.Ensure(args.BaseRevision == 0 || args.BaseRevision == int(n), v.Err(400, "INVALID_ARGUMENT", "conflicting values for %s", name))
				args.BaseRevision = int(n)
			} else {
				contract.Ensure(args.Iteration == 0 || args.Iteration == int(n), v.Err(400, "INVALID_ARGUMENT", "conflicting values for %s", name))
				args.Iteration = int(n)
			}
		case name == "prune":
			b, perr := strconv.ParseBool(val)
			contract.Ensure(perr == nil, v.Err(400, "INVALID_ARGUMENT", "invalid boolean for prune"))
			args.Prune = b
		default:
			fld := rv.FieldByNameFunc(func(s string) bool { return strings.EqualFold(s, strings.ReplaceAll(name, "-", "")) })
			contract.Ensure(fld.IsValid(), v.Err(400, "INVALID_ARGUMENT", "unknown flag %s", name))
			switch fld.Kind() {
			case reflect.Slice:
				if val != "" {
					values := strings.Split(val, ",")
					dst := fld.Addr().Interface().(*[]string)
					contract.Ensure(len(*dst) == 0 || slices.Equal(*dst, values), v.Err(400, "INVALID_ARGUMENT", "conflicting values for %s", name))
					*dst = values
				}
			case reflect.Int:
				n := contract.Must(contract.Number(contract.Pick(name == "wait-seconds", "waitSeconds", name), val))
				contract.Ensure(fld.Int() == 0 || int(fld.Int()) == n, v.Err(400, "INVALID_ARGUMENT", "conflicting values for %s", name))
				fld.SetInt(int64(n))
			case reflect.Bool:
				b, perr := strconv.ParseBool(val)
				contract.Ensure(perr == nil, v.Err(400, "INVALID_ARGUMENT", "invalid boolean for %s", name))
				fld.SetBool(b)
			default:
				contract.Ensure(name != "request-id" || val != "", v.Err(400, "REQUEST_ID_INVALID", "supply a nonempty request ID"))
				assign(fld.Addr().Interface().(*string), val)
			}
		}
	})
	if contract.NestedTarget(op) && (args.Namespace != "" || args.App != "") {
		t := v.Target{Namespace: args.Namespace, App: args.App}
		contract.Ensure(args.Namespace != "" && args.App != "" && (args.Target == nil || *args.Target == t), v.Err(400, "INVALID_ARGUMENT", "invalid or conflicting target"))
		args.Target, args.Namespace, args.App = &t, "", ""
	}
	return args, nil
}
