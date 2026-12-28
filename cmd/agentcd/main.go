package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"agentcd/internal/controller"
	"agentcd/internal/executor"
	"agentcd/internal/leadership"
	"agentcd/internal/notification"
	"agentcd/internal/policy"
	"agentcd/internal/recovery"
	"agentcd/internal/registry"
	"agentcd/internal/store"
	"agentcd/internal/telemetry"
	"agentcd/internal/transport"
	"agentcd/internal/workflow"
	"go.opentelemetry.io/otel"
	_ "golang.org/x/crypto/x509roots/fallback" // Public roots for OTLP and registries in the scratch image.
	authtyped "k8s.io/client-go/kubernetes/typed/authentication/v1"
	coordtyped "k8s.io/client-go/kubernetes/typed/coordination/v1"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

var version = "dev"

type (
	serverOptions struct {
		address, podIP, cert, key, ns, config, cluster, audience, registryFile, eventFile string
		maintenance, retention, interval                                                  time.Duration
		ttl                                                                               int
		local, showVersion                                                                bool
	}
	service struct {
		api      transport.Server
		term     *leadership.Term
		noticeDB store.Store
		events   coretyped.EventInterface
	}
)

func step[T any](ep *error, fn func() (T, error)) (x T) {
	if *ep == nil {
		x, *ep = fn()
	}
	return x
}
func main() {
	if err := run(); err != nil {
		slog.Error("agentcd stopped", "error", err)
		os.Exit(1)
	}
}
func kubeConfig(path, ua string, qps float32, burst int, timeout time.Duration, inCluster bool) (cfg *rest.Config, err error) {
	if path != "" || !inCluster {
		cfg, err = clientcmd.BuildConfigFromFlags("", path)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err == nil {
		cfg.QPS, cfg.Burst, cfg.Timeout, cfg.UserAgent = qps, burst, timeout, ua
	}
	return cfg, err
}
func run() error {
	if len(os.Args) > 1 && (os.Args[1] == "backup" || os.Args[1] == "verify-backup" || os.Args[1] == "restore") {
		return management(context.Background(), os.Args[1], os.Args[2:])
	}
	var o serverOptions
	fs := flag.CommandLine
	for _, f := range [...]struct {
		p         *string
		name, def string
	}{
		{&o.address, "listen", ":8443"}, {&o.podIP, "pod-ip", ""}, {&o.cert, "tls-cert", ""}, {&o.key, "tls-key", ""}, {&o.ns, "namespace", "agentcd"},
		{&o.config, "kubeconfig", ""}, {&o.cluster, "cluster-id", "local"}, {&o.audience, "audience", "agentcd"}, {&o.registryFile, "registry-config", ""}, {&o.eventFile, "event-webhook-config", ""},
	} {
		fs.StringVar(f.p, f.name, f.def, "")
	}
	fs.BoolVar(&o.local, "local-http", false, "")
	fs.BoolVar(&o.showVersion, "version", false, "")
	fs.IntVar(&o.ttl, "job-ttl", 86400, "")
	fs.DurationVar(&o.maintenance, "maintenance-interval", time.Hour, "")
	fs.DurationVar(&o.retention, "request-retention", 30*24*time.Hour, "")
	fs.DurationVar(&o.interval, "poll", 500*time.Millisecond, "")
	flag.Parse()
	if flag.NArg() > 0 {
		return errors.New("expected server flags or backup, verify-backup, restore")
	}
	if o.showVersion {
		fmt.Println(version)
		return nil
	}
	host, port, err := net.SplitHostPort(o.address)
	switch {
	case err != nil:
		return err
	case o.maintenance < 5*time.Second || o.retention < time.Second || o.ttl < 0 || o.interval < 50*time.Millisecond || o.cluster == "" || o.audience == "" || !workflow.Name(o.ns):
		return errors.New("invalid runtime configuration")
	case o.local && (!net.ParseIP(host).IsLoopback() || o.podIP != ""):
		return errors.New("local HTTP requires a loopback IP")
	case !o.local && (o.cert == "" || o.key == ""):
		return errors.New("configure -tls-cert and -tls-key")
	}
	cfg := step(&err, func() (*rest.Config, error) {
		return kubeConfig(o.config, "agentcd/"+version, 100, 200, 15*time.Second, true)
	})
	pod := step(&err, os.Hostname)
	otel.SetErrorHandler(telemetry.RedactedErrors())
	signals := step(&err, func() (*telemetry.Signals, error) {
		return telemetry.New(context.Background(), version, o.cluster, o.ns, pod)
	})
	defer signals.Close()
	if svc := step(&err, func() (*service, error) { return newService(cfg, signals, pod, o) }); err != nil {
		return err
	} else {
		return svc.serve(o, port)
	}
}
func newService(cfg *rest.Config, signals *telemetry.Signals, pod string, o serverOptions) (*service, error) {
	leaseCfg := rest.CopyConfig(cfg)
	if signals.HasMetrics() {
		leaseCfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return signals.Transport("lease", next) })
		cfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return signals.Transport("kubernetes", next) })
	}
	leaseCfg.Timeout = 3 * time.Second
	heartbeat, e1 := coordtyped.NewForConfig(leaseCfg)
	leaseCfg.QPS, leaseCfg.Burst = 250, 300
	coord, e2 := coordtyped.NewForConfig(leaseCfg)
	err := errors.Join(e1, e2)
	term := step(&err, func() (*leadership.Term, error) { return leadership.New(heartbeat, coord, o.ns, pod, o.podIP) })
	if err != nil {
		return nil, err
	}
	// SEC-04: Copy auth client config BEFORE term.Wrap so TokenReview POSTs never consume Lease fencing budget.
	authCfg := rest.CopyConfig(cfg)
	authCfg.QPS, authCfg.Burst = 100, 200
	auth, e1 := authtyped.NewForConfig(authCfg)
	cfg.Wrap(term.Wrap)
	db, e2 := store.NewKube(cfg, o.ns)
	noticeCfg := rest.CopyConfig(cfg)
	noticeCfg.QPS, noticeCfg.Burst = 20, 30
	noticeDB, e3 := store.NewKube(noticeCfg, o.ns)
	core, e4 := coretyped.NewForConfig(cfg)
	hook, e5 := notification.LoadEventWebhook(o.eventFile)
	reg, e6 := registry.Load(o.registryFile)
	if err = errors.Join(e1, e2, e3, e4, e5, e6); err != nil {
		return nil, err
	}
	engine := controller.New(db, policy.Engine{DB: db}, &executor.Kubernetes{Client: db.Client, DB: db, JobTTL: o.ttl})
	engine.Telemetry, engine.Cluster, engine.CheckLeader, engine.Registry, engine.EventHook = signals, o.cluster, term.Check, reg, hook
	engine.Retention, engine.MaintenanceInterval, engine.Poll = o.retention, o.maintenance, o.interval
	return &service{api: transport.Server{Engine: engine, Auth: transport.TokenReview(auth, o.audience), Cluster: o.cluster}, term: term, noticeDB: noticeDB, events: core.Events(o.ns)}, nil
}
func (s *service) serve(o serverOptions, port string) error {
	signals, peers, tlsCfg := s.api.Engine.Telemetry, http.RoundTripper(nil), &tls.Config{MinVersion: tls.VersionTLS12}
	if !o.local {
		pair, err := tls.LoadX509KeyPair(o.cert, o.key)
		tlsCfg.Certificates = []tls.Certificate{pair}
		if err == nil && o.podIP != "" {
			if tr, e := transport.PeerTransport(pair.Leaf, "agentcd."+o.ns+".svc"); e != nil {
				err = e
			} else {
				defer tr.CloseIdleConnections()
				peers = signals.Transport("relay", tr)
			}
		}
		if err != nil {
			return err
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	standby, endStandby := context.WithCancel(ctx)
	defer endStandby()
	srv := http.Server{
		Addr: o.address, Handler: s.api.HA(standby, s.term, peers, port), BaseContext: func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 32768, TLSConfig: tlsCfg,
	}
	engineDone, httpDone := make(chan error, 1), make(chan error, 1)
	go func() {
		engineDone <- s.term.Run(ctx, func(lead context.Context) error {
			endStandby()
			eng := s.api.Engine
			signals.Controller(lead, true)
			defer signals.Controller(context.Background(), false)
			var err error
			if eng.RestoreFloor, err = s.term.RestoreFloor(lead); err != nil {
				return err
			}
			alerts := notification.New(s.noticeDB, s.api.Cluster, o.ns, s.events, s.term.Check)
			alerts.Telemetry, eng.Notice = signals, alerts.Enqueue
			work, cancel := context.WithCancel(lead)
			done := make(chan struct{})
			go func() { defer close(done); alerts.Run(work) }()
			err = eng.Start(work)
			cancel()
			<-done
			return err
		})
	}()
	go func() {
		if o.local {
			httpDone <- srv.ListenAndServe()
		} else {
			httpDone <- srv.ListenAndServeTLS("", "")
		}
	}()
	slog.Info("starting agentcd", "version", version, "listen", o.address, "cluster", o.cluster, "namespace", o.ns)
	var err error
	drained := false
	select {
	case <-ctx.Done():
	case err = <-engineDone:
		drained = true
	case err = <-httpDone:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	s.api.Engine.Ready.Store(false)
	stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	httpErr := srv.Shutdown(shutdown)
	if !drained {
		select {
		case workerErr := <-engineDone:
			err = cmp.Or(err, workerErr)
		case <-shutdown.Done():
			return shutdown.Err()
		}
	}
	if httpErr == nil && s.term.Release(shutdown) != nil {
		slog.Warn("lease release failed, waiting for expiry")
	}
	return errors.Join(err, httpErr)
}
func management(ctx context.Context, action string, args []string) error {
	fs := flag.NewFlagSet(action, flag.ContinueOnError)
	file, kubeconfig, cluster, ns, confirm := fs.String("file", "", ""), "", "", "agentcd", ""
	if action != "verify-backup" {
		fs.StringVar(&kubeconfig, "kubeconfig", "", "")
		fs.StringVar(&cluster, "cluster-id", "", "")
		fs.StringVar(&ns, "namespace", "agentcd", "")
	}
	if action == "restore" {
		fs.StringVar(&confirm, "confirm-sha256", "", "")
	}
	switch err := fs.Parse(args); {
	case errors.Is(err, flag.ErrHelp):
		return nil
	case err != nil:
		return err
	case *file == "" || fs.NArg() != 0:
		return errors.New("provide -file and no positional arguments")
	}
	out, snap, err := json.NewEncoder(os.Stdout), (*recovery.Snapshot)(nil), error(nil)
	if action != "backup" {
		if snap, err = recovery.Load(*file); err != nil {
			return err
		}
		if action == "verify-backup" {
			return out.Encode(snap.Summary())
		}
		if confirm != snap.SHA256 {
			return errors.New("restore requires the verified -confirm-sha256 value")
		}
	}
	if kubeconfig == "" || cluster == "" || !workflow.Name(ns) {
		return errors.New("specify -kubeconfig, -cluster-id and a valid namespace")
	}
	cfg, err := kubeConfig(kubeconfig, "agentcd-"+action+"/"+version, 100, 150, 30*time.Second, false)
	if err != nil {
		return err
	}
	m, err := recovery.Open(cfg, cluster, ns)
	if err != nil {
		return err
	}
	work, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	var sum recovery.Summary
	if action == "backup" {
		sum, err = m.Backup(work, *file)
	} else if err = m.Restore(work, snap); err == nil {
		sum = snap.Summary()
	}
	if err != nil {
		return err
	}
	return out.Encode(sum)
}
