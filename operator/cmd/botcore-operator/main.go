// The operator of botcore for Kubernetes. It works on the resources Botcore,
// BotcoreToken and RunnerPool.
//
// With the command "remove" it deletes an installation and waits until its tokens are
// revoked, for the moment before the operator itself goes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/controller"
)

// Set by the build. See the Makefile.
var version, commit string

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx := ctrl.SetupSignalHandler()
	args := os.Args[1:]
	var err error
	switch {
	case len(args) > 0 && args[0] == "version":
		if len(args) > 1 && args[1] == "--json" {
			err = json.NewEncoder(os.Stdout).Encode(map[string]string{"version": version, "commit": commit})
			break
		}
		fmt.Println(strings.TrimSpace("botcore-operator " + version + " " + commit))
	case len(args) > 0 && args[0] == "remove":
		err = remove(ctx, args[1:], log)
	default:
		err = run(ctx, args, log)
	}
	switch {
	case errors.Is(err, flag.ErrHelp):
	case err != nil:
		log.Error("the operator stopped", "err", err)
		os.Exit(1)
	}
}

func newScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1alpha1.AddToScheme(s))
	return s
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("there is no argument %q; see --help", fs.Arg(0))
	}
	return nil
}

func run(ctx context.Context, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("botcore-operator", flag.ContinueOnError)
	namespaces := fs.String("watch-namespaces", os.Getenv("WATCH_NAMESPACES"), "namespaces to work in, with commas between them. Empty is all, for which the operator needs rights in the whole cluster")
	elect := fs.Bool("leader-elect", true, "whether to work only while no other operator does, for more than one pod")
	metrics := fs.String("metrics-bind-address", "127.0.0.1:8080", "address of the operator's own metrics, or 0 for none. On any address but a loopback one they have TLS, and whoever reads them needs a token of the cluster that may get /metrics")
	probes := fs.String("health-probe-bind-address", ":8081", "address of /healthz and /readyz")
	if err := parse(fs, args); err != nil {
		return err
	}
	namespace, err := ownNamespace()
	if err != nil {
		return err
	}
	ctrl.SetLogger(logr.FromSlogHandler(log.Handler()))
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	cfg.UserAgent = "botcore-operator/" + version

	options := controller.Options(ctrl.Options{
		Scheme: newScheme(), HealthProbeBindAddress: *probes, Metrics: metricsOptions(*metrics),
		LeaderElection: *elect, LeaderElectionID: "botcore-operator.botcore.prettysmart.dev", LeaderElectionNamespace: namespace,
		// The process ends right after the manager, so the next one needn't wait.
		LeaderElectionReleaseOnCancel: true,
	}, splitList(*namespaces))
	m, err := ctrl.NewManager(cfg, options)
	if err != nil {
		return err
	}
	if err := controller.Setup(m, controller.NewBase(m, namespace)); err != nil {
		return err
	}
	if err := errors.Join(m.AddHealthzCheck("ping", healthz.Ping), m.AddReadyzCheck("ping", healthz.Ping)); err != nil {
		return err
	}
	log.Info("the operator starts", "version", version, "commit", commit, "namespaces", splitList(*namespaces), "own_namespace", namespace)
	return m.Start(ctx)
}

func metricsOptions(address string) metricsserver.Options {
	o := metricsserver.Options{BindAddress: address}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return o // 0, or an error when it starts
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		o.SecureServing, o.FilterProvider = true, filters.WithAuthenticationAndAuthorization
	}
	return o
}

func splitList(s string) []string {
	var out []string
	for _, one := range strings.Split(s, ",") {
		if one = strings.TrimSpace(one); one != "" {
			out = append(out, one)
		}
	}
	return out
}

// ownNamespace is where this pod runs.
func ownNamespace() (string, error) {
	if n := os.Getenv("POD_NAMESPACE"); n != "" {
		return n, nil
	}
	if b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil && len(b) > 0 {
		return strings.TrimSpace(string(b)), nil
	}
	return "", errors.New("the operator doesn't know its namespace; set POD_NAMESPACE")
}

// remove is for a Job that runs before the operator is uninstalled.
func remove(ctx context.Context, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("botcore-operator remove", flag.ContinueOnError)
	namespace := fs.String("namespace", "", "namespace of the Botcore")
	name := fs.String("name", "", "name of the Botcore. The RunnerPools and BotcoreTokens that refer to it are deleted too")
	timeout := fs.Duration("timeout", 2*time.Minute, "how long to wait until everything is gone")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *namespace == "" || *name == "" {
		return errors.New("remove needs --namespace and --name")
	}
	ctrl.SetLogger(logr.FromSlogHandler(slog.NewTextHandler(io.Discard, nil)))
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	c, err := client.New(cfg, client.Options{Scheme: newScheme()})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return controller.Remove(ctx, c, *namespace, *name, log)
}
