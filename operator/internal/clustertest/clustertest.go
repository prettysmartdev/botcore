// Package clustertest gives tests a Kubernetes API with the operator's resources. It
// has no kubelet and none of the controllers of Kubernetes, so a test plays them.
package clustertest

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
)

// Cluster is the API that the tests of one package share. It is nil where the programs
// for it are missing.
type Cluster struct {
	Config *rest.Config
	Scheme *k8sruntime.Scheme
	Client client.Client
	// HTTP is what Client uses. Others may too, so that they needn't ask the API what it
	// has.
	HTTP *http.Client
}

var shared *Cluster

// Main runs the tests of a package with one cluster. Call it from TestMain.
func Main(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	_, here, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(here), "..", "..", "..")
	dir := os.Getenv("KUBEBUILDER_ASSETS")
	if dir == "" {
		if found, _ := filepath.Glob(filepath.Join(root, "bin", "envtest", "*", "kube-apiserver")); len(found) > 0 {
			dir = filepath.Dir(found[len(found)-1])
		}
	}
	if dir == "" {
		if os.Getenv("BOTCORE_TEST_REQUIRE_ENVTEST") == "1" {
			fmt.Fprintln(os.Stderr, "clustertest: the tests need a Kubernetes API: run make envtest")
			return 1
		}
		return m.Run()
	}
	env := &envtest.Environment{
		BinaryAssetsDirectory: dir,
		CRDDirectoryPaths:     []string{filepath.Join(root, "operator", "config", "crd")},
		ErrorIfCRDPathMissing: true,
	}
	// The usual range has 254 addresses, and each test needs one for its Service.
	env.ControlPlane.GetAPIServer().Configure().Set("service-cluster-ip-range", "10.0.0.0/16")
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "clustertest:", err)
		return 1
	}
	defer func() {
		if err := env.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "clustertest:", err)
		}
	}()
	cfg.QPS, cfg.Burst = 1000, 1000
	scheme := k8sruntime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	h, err := rest.HTTPClientFor(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "clustertest:", err)
		return 1
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme, HTTPClient: h})
	if err != nil {
		fmt.Fprintln(os.Stderr, "clustertest:", err)
		return 1
	}
	shared = &Cluster{Config: cfg, Scheme: scheme, Client: c, HTTP: h}
	return m.Run()
}

// Get returns the cluster. Without one the test is skipped.
func Get(t testing.TB) *Cluster {
	t.Helper()
	if shared == nil {
		t.Skip("NOT TESTED: there is no kube-apiserver for this test. Run make envtest")
	}
	return shared
}

// Namespace makes a namespace for one test.
func (c *Cluster) Namespace(t testing.TB) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}
	if err := c.Client.Create(context.Background(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}
