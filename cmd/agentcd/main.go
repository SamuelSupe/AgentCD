package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"time"

	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
	"go.opentelemetry.io/otel"
	_ "golang.org/x/crypto/x509roots/fallback" // Public roots for OTLP and registries in the scratch image.
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("agentcd stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "backup", "verify-backup", "restore":
			return management(context.Background(), os.Args[1], os.Args[2:])
		}
	}
	var o serverOptions
	o.bind(flag.CommandLine)
	flag.Parse()
	if flag.NArg() > 0 {
		return errors.New("expected server flags or backup, verify-backup, restore")
	}
	if o.showVersion {
		fmt.Println(version)
		return nil
	}
	port, err := o.validate()
	if err != nil {
		return err
	}
	cfg, err := o.clientConfig()
	if err != nil {
		return err
	}
	pod, err := os.Hostname()
	if err != nil {
		return err
	}
	otel.SetErrorHandler(telemetry.RedactedErrors())
	signals, err := telemetry.New(context.Background(), version, o.cluster, o.ns, pod)
	if err != nil {
		return err
	}
	defer signals.Close()

	service, err := newService(cfg, signals, pod, o)
	if err != nil {
		return err
	}
	return service.serve(o, port)
}

type serverOptions struct {
	address, podIP, cert, key        string
	ns, config, cluster, audience    string
	registryFile, eventFile          string
	maintenance, retention, interval time.Duration
	ttl                              int
	local, showVersion               bool
}

func (o *serverOptions) bind(flags *flag.FlagSet) {
	flags.StringVar(&o.address, "listen", ":8443", "HTTPS listen address")
	flags.StringVar(&o.podIP, "pod-ip", "", "advertise this Pod IP for standby forwarding")
	flags.StringVar(&o.cert, "tls-cert", "", "TLS certificate chain file")
	flags.StringVar(&o.key, "tls-key", "", "TLS private key file")
	flags.BoolVar(&o.local, "local-http", false, "allow HTTP on a loopback IP for local development")
	flags.StringVar(&o.ns, "namespace", "agentcd", "management namespace")
	flags.StringVar(&o.config, "kubeconfig", "", "explicit kubeconfig, defaults to in-cluster identity")
	flags.StringVar(&o.cluster, "cluster-id", "local", "stable cluster name for client journals")
	flags.StringVar(&o.audience, "audience", "agentcd", "expected Kubernetes TokenReview audience")
	flags.DurationVar(&o.maintenance, "maintenance-interval", time.Hour, "history and catalog retention sweep interval")
	flags.DurationVar(&o.retention, "request-retention", 30*24*time.Hour, "minimum request retention")
	flags.IntVar(&o.ttl, "job-ttl", 86400, "seconds to retain finished Jobs, 0 disables TTL")
	flags.StringVar(&o.registryFile, "registry-config", "", "JSON file containing registry sources for automatic registration")
	flags.StringVar(&o.eventFile, "event-webhook-config", "", "mounted HTTPS event subscriber JSON with exact targets")
	flags.DurationVar(&o.interval, "poll", 500*time.Millisecond, "active target reconciliation interval")
	flags.BoolVar(&o.showVersion, "version", false, "print the build version")
}

func (o serverOptions) validate() (string, error) {
	if o.maintenance < 5*time.Second || o.retention < time.Second || o.ttl < 0 || o.interval < 50*time.Millisecond || o.cluster == "" || o.audience == "" || !workflow.Name(o.ns) {
		return "", errors.New("invalid runtime configuration")
	}
	host, port, err := net.SplitHostPort(o.address)
	if err != nil {
		return "", err
	}
	if o.local {
		if !net.ParseIP(host).IsLoopback() || o.podIP != "" {
			return "", errors.New("local HTTP requires a loopback IP")
		}
	} else if o.cert == "" || o.key == "" {
		return "", errors.New("configure -tls-cert and -tls-key")
	}
	return port, nil
}

func (o serverOptions) clientConfig() (*rest.Config, error) {
	var cfg *rest.Config
	var err error
	if o.config != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", o.config)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, err
	}
	cfg.QPS = 100
	cfg.Burst = 200
	cfg.Timeout = 15 * time.Second
	cfg.UserAgent = "agentcd/" + version
	return cfg, nil
}
