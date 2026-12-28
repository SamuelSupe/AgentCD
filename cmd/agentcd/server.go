package main

import (
	"context"
	"crypto/tls"
	"errors"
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
	"agentcd/internal/registry"
	"agentcd/internal/store"
	"agentcd/internal/telemetry"
	"agentcd/internal/transport"
	authtyped "k8s.io/client-go/kubernetes/typed/authentication/v1"
	coordtyped "k8s.io/client-go/kubernetes/typed/coordination/v1"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

type service struct {
	api      transport.Server
	term     *leadership.Term
	noticeDB store.Store
	events   coretyped.EventInterface
}

func newTerm(cfg *rest.Config, signals *telemetry.Signals, pod string, o serverOptions) (*leadership.Term, error) {
	leaseCfg := rest.CopyConfig(cfg)
	if signals.HasMetrics() {
		leaseCfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return signals.Transport("lease", next) })
		cfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return signals.Transport("kubernetes", next) })
	}
	leaseCfg.Timeout = 3 * time.Second
	heartbeat, err := coordtyped.NewForConfig(leaseCfg)
	if err != nil {
		return nil, err
	}
	leaseCfg.QPS, leaseCfg.Burst = 250, 300
	coord, err := coordtyped.NewForConfig(leaseCfg)
	if err != nil {
		return nil, err
	}
	return leadership.New(heartbeat, coord, o.ns, pod, o.podIP)
}

func newService(cfg *rest.Config, signals *telemetry.Signals, pod string, o serverOptions) (*service, error) {
	term, err := newTerm(cfg, signals, pod, o)
	if err != nil {
		return nil, err
	}
	cfg.Wrap(term.Wrap)
	db, err := store.NewKube(cfg, o.ns)
	if err != nil {
		return nil, err
	}
	// A notification backlog must not consume the reconciliation budget.
	noticeCfg := rest.CopyConfig(cfg)
	noticeCfg.QPS, noticeCfg.Burst = 20, 30
	noticeDB, err := store.NewKube(noticeCfg, o.ns)
	if err != nil {
		return nil, err
	}
	core, err := coretyped.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	auth, err := authtyped.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	driver := &executor.Kubernetes{Client: db.Client, DB: db, JobTTL: o.ttl}
	engine := controller.New(db, policy.Engine{DB: db}, driver)
	engine.Telemetry = signals
	engine.Cluster, engine.CheckLeader = o.cluster, term.Check
	eventHook, err := notification.LoadEventWebhook(o.eventFile)
	if err != nil {
		return nil, err
	}
	if eventHook != nil {
		engine.EventHook = eventHook
	}
	engine.Registry, err = registry.Load(o.registryFile)
	if err != nil {
		return nil, err
	}
	engine.Retention = o.retention
	engine.MaintenanceInterval = o.maintenance
	engine.Poll = o.interval
	api := transport.Server{Engine: engine, Auth: transport.TokenReview(auth, o.audience), Cluster: o.cluster}
	return &service{api: api, term: term, noticeDB: noticeDB, events: core.Events(o.ns)}, nil
}

func (s *service) lead(lead context.Context, ns string) error {
	engine := s.api.Engine
	signals := engine.Telemetry
	signals.Controller(lead, true)
	defer signals.Controller(context.Background(), false)
	floor, err := s.term.RestoreFloor(lead)
	if err != nil {
		return err
	}
	engine.RestoreFloor = floor
	alerts := notification.New(s.noticeDB, s.api.Cluster, ns, s.events, s.term.Check)
	alerts.Telemetry = signals
	engine.Notice = alerts.Enqueue
	work, cancel := context.WithCancel(lead)
	done := make(chan struct{})
	go func() { defer close(done); alerts.Run(work) }()
	err = engine.Start(work)
	cancel()
	<-done
	return err
}

func (s *service) serve(o serverOptions, port string) error {
	signals := s.api.Engine.Telemetry
	var peers http.RoundTripper
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if !o.local {
		pair, err := tls.LoadX509KeyPair(o.cert, o.key)
		if err != nil {
			return err
		}
		tlsConfig.Certificates = []tls.Certificate{pair}
		if o.podIP != "" {
			tr, err := transport.PeerTransport(pair.Leaf, "agentcd."+o.ns+".svc")
			if err != nil {
				return err
			}
			defer tr.CloseIdleConnections()
			peers = signals.Transport("relay", tr)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	standby, endStandby := context.WithCancel(ctx)
	defer endStandby()
	server := http.Server{
		Addr: o.address, Handler: s.api.HA(standby, s.term, peers, port),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second,
		WriteTimeout: 60 * time.Second, IdleTimeout: 90 * time.Second,
		MaxHeaderBytes: 32768, TLSConfig: tlsConfig,
	}
	engineDone := make(chan error, 1)
	httpDone := make(chan error, 1)
	go func() {
		engineDone <- s.term.Run(ctx, func(lead context.Context) error {
			endStandby()
			return s.lead(lead, o.ns)
		})
	}()
	go func() {
		if o.local {
			httpDone <- server.ListenAndServe()
		} else {
			httpDone <- server.ListenAndServeTLS("", "")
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
	httpErr := server.Shutdown(shutdown)
	if !drained {
		select {
		case workerErr := <-engineDone:
			if err == nil {
				err = workerErr
			}
		case <-shutdown.Done():
			return shutdown.Err()
		}
	}
	if httpErr == nil {
		if releaseErr := s.term.Release(shutdown); releaseErr != nil {
			slog.Warn("lease release failed, waiting for expiry")
		}
	}
	return errors.Join(err, httpErr)
}
