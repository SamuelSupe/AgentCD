package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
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
		address, podIP, cert, key, ns, config, cluster, audience, registryFile, eventFile, notificationSecretsDir, notificationAllowedHosts, humanPrefixes, humanGroups string
		maintenance, retention, interval                                                                                                                                time.Duration
		ttl                                                                                                                                                             int
		local, showVersion                                                                                                                                              bool
	}
	service struct {
		api      transport.Server
		term     *leadership.Term
		noticeDB store.Store
		events   coretyped.EventInterface
	}
)

func main() {
	if err := run(); err != nil {
		slog.Error("agentcd stopped", "error", err)
		os.Exit(1)
	}
}
func kubeConfig(path, ua string, qps float32, burst int, timeout time.Duration, inCluster bool) *rest.Config {
	cfg := contract.Must(contract.Pick(path == "" && inCluster, rest.InClusterConfig, func() (*rest.Config, error) { return clientcmd.BuildConfigFromFlags("", path) })())
	cfg.QPS, cfg.Burst, cfg.Timeout, cfg.UserAgent = qps, burst, timeout, ua
	return cfg
}
func run() (err error) {
	defer contract.Catch(&err)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) > 1 && (os.Args[1] == "backup" || os.Args[1] == "verify-backup" || os.Args[1] == "restore") {
		return management(ctx, os.Args[1], os.Args[2:])
	}
	sF := func(n, d string) *string { return flag.String(n, d, "") }
	addr, podIP, cert, key, ns, kcfg, cluster, aud, regF, evF := sF("listen", ":8443"), sF("pod-ip", ""), sF("tls-cert", ""), sF("tls-key", ""), sF("namespace", "agentcd"), sF("kubeconfig", ""), sF("cluster-id", "local"), sF("audience", "agentcd"), sF("registry-config", ""), sF("event-webhook-config", "")
	notifDir, notifHosts := sF("notification-secrets-dir", ""), sF("notification-allowed-hosts", "")
	humanPrefixes, humanGroups := sF("human-prefixes", ""), sF("human-groups", "")
	local, showVer, ttl := flag.Bool("local-http", false, ""), flag.Bool("version", false, ""), flag.Int("job-ttl", 86400, "")
	maint, ret, poll := flag.Duration("maintenance-interval", time.Hour, ""), flag.Duration("request-retention", 30*24*time.Hour, ""), flag.Duration("poll", 500*time.Millisecond, "")
	flag.Parse()
	o := serverOptions{*addr, *podIP, *cert, *key, *ns, *kcfg, *cluster, *aud, *regF, *evF, *notifDir, *notifHosts, *humanPrefixes, *humanGroups, *maint, *ret, *poll, *ttl, *local, *showVer}
	contract.Ensuref(flag.NArg() == 0, "expected server flags or backup, verify-backup, restore")
	if o.showVersion {
		_, err = os.Stdout.WriteString(version + "\n")
		return err
	}
	host, port, herr := net.SplitHostPort(o.address)
	contract.Ensuref(herr == nil && o.maintenance >= 5*time.Second && o.retention >= time.Second && o.ttl >= 0 && o.interval >= 50*time.Millisecond && o.cluster != "" && o.audience != "" && workflow.Name(o.ns), "invalid runtime configuration")
	contract.Ensuref(!o.local || net.ParseIP(host).IsLoopback() && o.podIP == "", "local HTTP requires a loopback IP")
	contract.Ensuref(o.local || o.cert != "" && o.key != "", "configure -tls-cert and -tls-key")
	cfg, pod := kubeConfig(o.config, "agentcd/"+version, 100, 200, 15*time.Second, true), contract.Must(os.Hostname())
	otel.SetErrorHandler(telemetry.RedactedErrors())
	signals := contract.Must(telemetry.New(context.Background(), version, o.cluster, o.ns, pod))
	defer signals.Close()
	return contract.Must(newService(cfg, signals, pod, o)).serve(ctx, stop, o, port)
}
func newService(cfg *rest.Config, signals *telemetry.Signals, pod string, o serverOptions) (_ *service, err error) {
	defer contract.Catch(&err)
	leaseCfg := rest.CopyConfig(cfg)
	leaseCfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return signals.Transport("lease", next) })
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return signals.Transport("kubernetes", next) })
	leaseCfg.Timeout = 3 * time.Second
	heartbeat := contract.Must(coordtyped.NewForConfig(leaseCfg))
	leaseCfg.QPS, leaseCfg.Burst = 250, 300
	term := contract.Must(leadership.New(heartbeat, contract.Must(coordtyped.NewForConfig(leaseCfg)), o.ns, pod, o.podIP))
	// SEC-04: Copy auth client config BEFORE term.Wrap so TokenReview POSTs never consume Lease fencing budget.
	authCfg := rest.CopyConfig(cfg)
	authCfg.QPS, authCfg.Burst = 100, 200
	auth := contract.Must(authtyped.NewForConfig(authCfg))
	cfg.Wrap(term.Wrap)
	db, noticeCfg := contract.Must(store.NewKube(cfg, o.ns)), rest.CopyConfig(cfg)
	noticeCfg.QPS, noticeCfg.Burst = 20, 30
	coreClient := contract.Must(coretyped.NewForConfig(cfg))
	var secretResolver notification.SecretResolver
	if o.notificationSecretsDir != "" {
		secretResolver = contract.Must(notification.NewDirSecretResolver(o.notificationSecretsDir))
	} else {
		secretResolver = notification.NewKubeSecretResolver(coreClient.Secrets(o.ns))
	}
	var allowedHosts []string
	if o.notificationAllowedHosts != "" {
		for h := range strings.SplitSeq(o.notificationAllowedHosts, ",") {
			if s := strings.TrimSpace(h); s != "" {
				allowedHosts = append(allowedHosts, s)
			}
		}
	}
	regPoller := contract.Must(registry.Load(o.registryFile))
	regPoller.SetPodIP(o.podIP)
	mapper := contract.Must(executor.NewDiscoveryMapper(cfg))
	eng := controller.New(db, policy.Engine{DB: db}, &executor.Kubernetes{Client: db.Client, DB: db, JobTTL: o.ttl, Mapper: mapper})
	eng.Telemetry, eng.Cluster, eng.CheckLeader, eng.Registry, eng.EventHook, eng.Retention, eng.MaintenanceInterval, eng.Poll = signals, o.cluster, term.Check, regPoller, contract.Must(notification.LoadEventWebhook(o.eventFile)), o.retention, o.maintenance, o.interval
	eng.NotificationSecrets, eng.NotificationEgress = secretResolver, notification.NewEgressPolicy(o.podIP, allowedHosts)
	humanPolicy := v.HumanPolicy{
		Prefixes: v.ParseCSVList(o.humanPrefixes),
		Groups:   v.ParseCSVList(o.humanGroups),
	}
	eng.Human = humanPolicy
	return &service{transport.Server{Engine: eng, Auth: transport.TokenReview(auth, o.audience), AuthPrincipal: transport.TokenReviewPrincipal(auth, o.audience, humanPolicy), Human: humanPolicy, Cluster: o.cluster}, term, contract.Must(store.NewKube(noticeCfg, o.ns)), coreClient.Events(o.ns)}, nil
}
func (s *service) serve(ctx context.Context, stop context.CancelFunc, o serverOptions, port string) (err error) {
	defer contract.Catch(&err)
	signals, peers, tlsCfg := s.api.Engine.Telemetry, http.RoundTripper(nil), &tls.Config{MinVersion: tls.VersionTLS12}
	if !o.local {
		pair := contract.Must(tls.LoadX509KeyPair(o.cert, o.key))
		tlsCfg.Certificates = []tls.Certificate{pair}
		if o.podIP != "" {
			tr := contract.Must(transport.PeerTransport(pair.Leaf, "agentcd."+o.ns+".svc"))
			defer tr.CloseIdleConnections()
			peers = signals.Transport("relay", tr)
		}
	}
	standby, endStandby := context.WithCancel(ctx)
	defer endStandby()
	srv := http.Server{Addr: o.address, Handler: s.api.HA(standby, s.term, peers, port), BaseContext: func(net.Listener) context.Context { return ctx }, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 32768, TLSConfig: tlsCfg}
	engineDone, httpDone := make(chan error, 1), make(chan error, 1)
	go func() {
		engineDone <- s.term.Run(ctx, func(lead context.Context) (err error) {
			defer contract.Catch(&err)
			endStandby()
			signals.Controller(lead, true)
			defer signals.Controller(context.Background(), false)
			s.api.Engine.RestoreFloor = contract.Must(s.term.RestoreFloor(lead))
			alerts := notification.New(s.noticeDB, s.api.Cluster, o.ns, s.events, s.term.Check)
			alerts.Telemetry, s.api.Engine.Notice = signals, alerts.Enqueue
			work, cancel := context.WithCancel(lead)
			var wg sync.WaitGroup
			defer wg.Wait()
			defer cancel()
			wg.Go(func() { alerts.Run(work) })
			return s.api.Engine.Start(work)
		})
	}()
	go func() {
		httpDone <- contract.Pick(o.local, srv.ListenAndServe, func() error { return srv.ListenAndServeTLS("", "") })()
	}()
	slog.Info("starting agentcd", "version", version, "listen", o.address, "cluster", o.cluster, "namespace", o.ns)
	select {
	case <-ctx.Done():
	case err = <-engineDone:
		engineDone = nil
	case err = <-httpDone:
		err = contract.Pick[error](errors.Is(err, http.ErrServerClosed), nil, err)
	}
	s.api.Engine.Ready.Store(false)
	stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	httpErr := srv.Shutdown(shutdown)
	if engineDone != nil {
		select {
		case workerErr := <-engineDone:
			err = cmp.Or(err, workerErr)
		case <-shutdown.Done():
			return shutdown.Err()
		}
	}
	contract.DoIf(httpErr == nil && s.term.Release(shutdown) != nil, func() { slog.Warn("lease release failed, waiting for expiry") })
	return errors.Join(err, httpErr)
}
func management(ctx context.Context, action string, args []string) (err error) {
	defer contract.Catch(&err)
	fs := flag.NewFlagSet(action, flag.ContinueOnError)
	file, kcfg, cluster, ns, confirm := fs.String("file", "", ""), new(string), new(string), new(string), new(string)
	contract.DoIf(action != "verify-backup", func() {
		kcfg, cluster, ns = fs.String("kubeconfig", "", ""), fs.String("cluster-id", "", ""), fs.String("namespace", "agentcd", "")
	})
	contract.DoIf(action == "restore", func() { confirm = fs.String("confirm-sha256", "", "") })
	if err = fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	}
	contract.Check(err)
	contract.Ensuref(*file != "" && fs.NArg() == 0, "provide -file and no positional arguments")
	out, snap := json.NewEncoder(os.Stdout), (*recovery.Snapshot)(nil)
	if action != "backup" {
		snap = contract.Must(recovery.Load(*file))
		if action == "verify-backup" {
			return out.Encode(snap.Summary())
		}
		contract.Ensuref(*confirm == snap.SHA256, "restore requires the verified -confirm-sha256 value")
	}
	contract.Ensuref(*kcfg != "" && *cluster != "" && workflow.Name(*ns), "specify -kubeconfig, -cluster-id and a valid namespace")
	m := contract.Must(recovery.Open(kubeConfig(*kcfg, "agentcd-"+action+"/"+version, 100, 150, 30*time.Second, false), *cluster, *ns))
	if action == "backup" {
		return out.Encode(contract.Must(m.Backup(ctx, *file)))
	}
	contract.Check(m.Restore(ctx, snap))
	return out.Encode(snap.Summary())
}
