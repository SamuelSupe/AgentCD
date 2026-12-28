package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	"agentcd/internal/recovery"
	"agentcd/internal/workflow"
	"k8s.io/client-go/tools/clientcmd"
)

func management(ctx context.Context, action string, args []string) error {
	flags := flag.NewFlagSet(action, flag.ContinueOnError)
	file := flags.String("file", "", "management snapshot path")
	var kubeconfig, cluster, ns, confirm string
	if action != "verify-backup" {
		flags.StringVar(&kubeconfig, "kubeconfig", "", "explicit path to the administrator kubeconfig")
		flags.StringVar(&cluster, "cluster-id", "", "stable ID set on deployment/agentcd")
		flags.StringVar(&ns, "namespace", "agentcd", "management namespace")
	}
	if action == "restore" {
		flags.StringVar(&confirm, "confirm-sha256", "", "verified snapshot SHA-256 from backup or verify-backup")
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *file == "" || flags.NArg() != 0 {
		return errors.New("provide -file and no positional arguments")
	}
	output := json.NewEncoder(os.Stdout)
	var snapshot *recovery.Snapshot
	if action != "backup" {
		var err error
		snapshot, err = recovery.Load(*file)
		if err != nil {
			return err
		}
		if action == "verify-backup" {
			return output.Encode(snapshot.Summary())
		}
		if confirm != snapshot.SHA256 {
			return errors.New("restore requires the verified -confirm-sha256 value")
		}
	}
	if kubeconfig == "" || cluster == "" || !workflow.Name(ns) {
		return errors.New("specify -kubeconfig, -cluster-id and a valid namespace")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return err
	}
	cfg.QPS, cfg.Burst, cfg.Timeout = 100, 150, 30*time.Second
	cfg.UserAgent = "agentcd-" + action + "/" + version
	m, err := recovery.Open(cfg, cluster, ns)
	if err != nil {
		return err
	}
	work, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	if action == "backup" {
		summary, err := m.Backup(work, *file)
		if err != nil {
			return err
		}
		return output.Encode(summary)
	}
	if err = m.Restore(work, snapshot); err != nil {
		return err
	}
	return output.Encode(snapshot.Summary())
}
