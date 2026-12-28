package main

import (
	"flag"
	"io"
	"os"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/client"
	"agentcd/internal/contract"
)

// parseArgs merges the positional argument, JSON input and flags without
// letting a later source silently override an earlier value.
func parseArgs(op contract.Operation, argv []string, cfg *client.Config) (contract.Args, error) {
	pos := ""
	if len(argv) > 0 && !strings.HasPrefix(argv[0], "-") {
		pos = argv[0]
		argv = argv[1:]
	}
	flags := flag.NewFlagSet(op.Name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "read command arguments from a JSON file")

	var args contract.Args
	fields := bindFlags(flags, op, &args)
	flags.StringVar(&cfg.Server, "server", cfg.Server, "server URL")
	flags.StringVar(&cfg.CAFile, "ca", cfg.CAFile, "CA file")
	flags.StringVar(&cfg.TokenFile, "token-file", cfg.TokenFile, "token file")
	flags.StringVar(&cfg.StateDir, "state-dir", cfg.StateDir, "request journal directory")
	flags.DurationVar(&cfg.Timeout, "timeout", cfg.Timeout, "client timeout")

	if err := flags.Parse(argv); err != nil {
		return args, err
	}
	if flags.NArg() != 0 {
		return args, v.Err(400, "INVALID_ARGUMENT", "unexpected positional argument")
	}
	if *file != "" {
		if err := readArgs(op, *file, &args); err != nil {
			return args, err
		}
	}
	if pos != "" {
		if err := mergePosition(op, &args, pos); err != nil {
			return args, err
		}
	}
	given := make(map[string]string)
	flags.Visit(func(f *flag.Flag) { given[f.Name] = f.Value.String() })
	for name, field := range fields {
		if err := assign(field, given[name]); err != nil {
			return args, err
		}
	}
	if eventTypes := given["event-types"]; eventTypes != "" {
		list := strings.Split(eventTypes, ",")
		if len(args.EventTypes) != 0 && !slices.Equal(list, args.EventTypes) {
			return args, v.Err(400, "INVALID_ARGUMENT", "conflicting event types")
		}
		args.EventTypes = list
	}
	if err := mergeTarget(op, &args); err != nil {
		return args, err
	}
	if id, set := given["request-id"]; set && id == "" {
		return args, v.Err(400, "REQUEST_ID_INVALID", "supply a nonempty request ID")
	}
	for _, n := range []struct {
		flag, key string
		dst       *int
	}{
		{"wait-seconds", "waitSeconds", &args.WaitSeconds},
		{"limit", "limit", &args.Limit},
		{"revision", "revision", &args.Revision},
	} {
		raw, ok := given[n.flag]
		if !ok {
			continue
		}
		value, err := contract.Number(n.key, raw)
		if err != nil {
			return args, err
		}
		if *n.dst != 0 && value != *n.dst {
			return args, v.Err(400, "INVALID_ARGUMENT", "conflicting values for %s", n.key)
		}
		*n.dst = value
	}
	return args, nil
}

// Bind string flags indirectly so JSON decoding cannot overwrite a command-line value.
func bindFlags(flags *flag.FlagSet, op contract.Operation, args *contract.Args) map[string]*string {
	fields := make(map[string]*string)
	bind := func(field *string, name, usage string) {
		fields[name] = field
		flags.String(name, "", usage)
	}
	bind(&args.RequestID, "request-id", "business request ID")
	bind(&args.ExternalTaskID, "external-task-id", "external task correlation key")
	bind(&args.OperationID, "operation-id", "Job operation ID")
	bind(&args.Until, "until", "change, action, decision, intervention or finished")
	bind(&args.View, "view", "inspection detail")
	bind(&args.Lane, "lane", "standard or incident delivery")
	bind(&args.Mode, "mode", "preview or apply")
	bind(&args.SourceRunID, "source-run-id", "run whose promotion will be reversed")
	bind(&args.Namespace, "namespace", "target namespace")
	bind(&args.App, "app", "application")
	switch op.Name {
	case "artifact_register":
		bind(&args.Image, "image", "immutable repository@sha256:digest to register")
	case "app_repair", "app_adopt":
		bind(&args.PreviewDigest, "preview-digest", "digest from the current preview")
		bind(&args.Reason, "reason", "reason for the action")
	}
	bind(&args.ReconcileDigest, "reconcile-digest", "state reconciliation digest from agent inbox")
	bind(&args.ApprovalDigest, "approval-digest", "approval fingerprint from approval get or run context")
	bind(&args.ReleaseVersion, "release-version", "registered artifact version")
	bind(&args.Category, "category", "archive category: runs or pins")
	bind(&args.Subscription, "subscription", "durable event subscription name")
	flags.String("event-types", "", "comma-separated event types")
	bind(&args.Cursor, "cursor", "run changes or event subscription cursor")
	flags.String("wait-seconds", "", "maximum seconds to wait for changes or events")
	bind(&args.After, "after", "page cursor")
	flags.String("limit", "", "page size")
	flags.String("revision", "", "revision number")
	return fields
}

func readArgs(op contract.Operation, file string, a *contract.Args) error {
	var in io.Reader = os.Stdin
	if file != "-" {
		f, err := os.Open(file)
		if err != nil {
			return err
		}
		defer f.Close()
		in = f
	}
	data, err := io.ReadAll(io.LimitReader(in, v.MaxCommand+1025))
	if err != nil {
		return err
	}
	if len(data) > v.MaxCommand+1024 {
		return v.Err(413, "COMMAND_TOO_LARGE", "input exceeds size limit")
	}
	return op.Decode(data, a)
}

func assign(field *string, s string) error {
	if s == "" {
		return nil
	}
	if *field != "" && *field != s {
		return v.Err(400, "INVALID_ARGUMENT", "conflicting argument values")
	}
	*field = s
	return nil
}

func nestedTarget(op contract.Operation) bool {
	switch op.Kind {
	case "register", "adopt", "repair", "inboxAck", "propose", "review", "delivery", "subscribe", "unsubscribe", "rollback", "manage":
		return true
	}
	return false
}

func mergePosition(op contract.Operation, a *contract.Args, pos string) error {
	switch {
	case op.Name == "request_get":
		return assign(&a.RequestID, pos)
	case op.Name == "agent_inbox" || strings.Contains(op.Path, "{namespace}") || nestedTarget(op):
		ns, app, ok := strings.Cut(pos, "/")
		if !ok || ns == "" || app == "" || strings.Contains(app, "/") {
			return v.Err(400, "INVALID_ARGUMENT", "use namespace/app")
		}
		if err := assign(&a.Namespace, ns); err != nil {
			return err
		}
		return assign(&a.App, app)
	default:
		return assign(&a.RunID, pos)
	}
}

func mergeTarget(op contract.Operation, a *contract.Args) error {
	if !nestedTarget(op) || (a.Namespace == "" && a.App == "") {
		return nil
	}
	if a.Namespace == "" || a.App == "" {
		return v.Err(400, "INVALID_ARGUMENT", "use namespace/app")
	}
	target := v.Target{Namespace: a.Namespace, App: a.App}
	if a.Target != nil && *a.Target != target {
		return v.Err(400, "INVALID_ARGUMENT", "conflicting target values")
	}
	a.Target = &target
	a.Namespace, a.App = "", ""
	return nil
}
