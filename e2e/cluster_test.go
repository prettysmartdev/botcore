package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// The images that the suite runs, which `make e2e-images` builds. Of botcore,
// v1 and v2 are the same source with another version stamp, and v3 has one more
// migration, which next-tables.sh adds.
const (
	serverImage   = "botcore-e2e"
	operatorImage = "botcore-operator-e2e"
	agentsImage   = "botcore-agents-e2e:v1"
	typedImage    = "botcore-typed-e2e:v1"
	postgresImage = "botcore-postgres-e2e:v1"

	same  = "v2" // the version with the tables of v1
	newer = "v3" // the version with newer ones
)

const (
	chart  = "../deploy/chart/botcore"
	config = `{kind: Cluster, apiVersion: kind.x-k8s.io/v1alpha4,
nodes: [{role: control-plane}, {role: worker}, {role: worker}]}`
)

func env(name, otherwise string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return otherwise
}

// clusterName is the name that kind knows the cluster by. Its nodes are called after it.
var clusterName = env("KIND_CLUSTER", "botcore-e2e")

var (
	keep       = os.Getenv("KEEP") == "1"
	kubeconfig string
	made       bool
	start      sync.Once
	startErr   error
	// enforced says whether the cluster's network goes by NetworkPolicies.
	enforced bool
)

func TestMain(m *testing.M) {
	code := m.Run()
	if made && keep {
		fmt.Printf("the cluster stays: export KUBECONFIG=%s\n", kubeconfig)
	} else if made {
		if out, err := command(context.Background(), nil, env("KIND", "kind"), "delete", "cluster", "--name", clusterName); err != nil {
			fmt.Println(out, err)
			code = 1
		}
		os.RemoveAll(filepath.Dir(kubeconfig))
	}
	os.Exit(code)
}

// needCluster skips the test unless the suite is wanted, and makes the cluster for the
// first test that isn't skipped.
func needCluster(t *testing.T) {
	t.Helper()
	if os.Getenv("BOTCORE_TEST_KIND") != "1" {
		t.Skip("needs a cluster of its own: run make e2e")
	}
	start.Do(func() { startErr = makeCluster(t) })
	if startErr != nil {
		t.Fatalf("there is no cluster: %v", startErr)
	}
}

func makeCluster(t *testing.T) error {
	kind := env("KIND", "kind")
	kubeconfig = filepath.Join(os.TempDir(), "botcore-e2e-"+clusterName, "kubeconfig")
	if err := os.MkdirAll(filepath.Dir(kubeconfig), 0o700); err != nil {
		return err
	}
	clusters, err := command(t.Context(), nil, kind, "get", "clusters")
	if err != nil {
		return err
	}
	images := []string{serverImage + ":v1", serverImage + ":" + same, serverImage + ":" + newer,
		operatorImage + ":v1", operatorImage + ":" + same, agentsImage, typedImage, postgresImage}
	// One that was kept is used again, with the images as they are now.
	if !keep || !strings.Contains("\n"+clusters+"\n", "\n"+clusterName+"\n") {
		args := []string{"create", "cluster", "--name", clusterName, "--config", "-", "--wait", "180s"}
		if image := os.Getenv("KIND_IMAGE"); image != "" {
			args = append(args, "--image", image)
		}
		made = true
		if _, err := command(t.Context(), []byte(config), kind, args...); err != nil {
			return err
		}
	}
	made = true
	kc, err := command(t.Context(), nil, kind, "get", "kubeconfig", "--name", clusterName)
	if err != nil {
		return err
	}
	if err := os.WriteFile(kubeconfig, []byte(kc), 0o600); err != nil {
		return err
	}
	if image := os.Getenv("KUBE_ROUTER_IMAGE"); image != "" {
		images = append(images, image)
	}
	if _, err := command(t.Context(), nil, kind, append([]string{"load", "docker-image", "--name", clusterName}, images...)...); err != nil {
		return err
	}
	if image := os.Getenv("KUBE_ROUTER_IMAGE"); image != "" {
		manifest, err := os.ReadFile("testdata/kube-router.yaml")
		if err != nil {
			return err
		}
		if _, err := kubectlIn(t.Context(), bytes.ReplaceAll(manifest, []byte("KUBE_ROUTER_IMAGE"), []byte(image)), "apply", "-f", "-"); err != nil {
			return err
		}
		if _, err := kubectl(t.Context(), "rollout", "status", "-n", "kube-system", "daemonset/kube-router", "--timeout=120s"); err != nil {
			return err
		}
	}
	// The definitions of the resources. Helm would only bring them with the first
	// installation, and leaves out what has changed since for a cluster that was kept.
	if _, err := kubectl(t.Context(), "apply", "--server-side", "--force-conflicts", "-f", chart+"/crds"); err != nil {
		return err
	}
	if _, err := kubectl(t.Context(), "wait", "--for=condition=Established", "--timeout=60s", "crd", "--all"); err != nil {
		return err
	}
	enforced, err = enforces(t.Context())
	note(t, "the cluster is there; NetworkPolicies are enforced: %v", enforced)
	return err
}

// command runs a program and returns what it printed. If it fails, the error has what it
// said.
func command(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	cmd.Stdin = bytes.NewReader(in)
	var out, said bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &said
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, said.String())
	}
	return strings.TrimSpace(out.String()), nil
}

func kubectl(ctx context.Context, args ...string) (string, error) {
	return kubectlIn(ctx, nil, args...)
}

func kubectlIn(ctx context.Context, in []byte, args ...string) (string, error) {
	return command(ctx, in, env("KUBECTL", "kubectl"), args...)
}

// object is a resource of Kubernetes, as JSON.
type object map[string]any

// at gives what is at a path in a resource, or nil.
func (o object) at(path ...string) any {
	var v any = map[string]any(o)
	for _, p := range path {
		m, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = m[p]
	}
	return v
}

func (o object) str(path ...string) string {
	s, _ := o.at(path...).(string)
	return s
}

func (o object) num(path ...string) int {
	n, _ := o.at(path...).(float64)
	return int(n)
}

// condition is the status and the reason of a condition, empty if there is none.
func (o object) condition(kind string) (status, reason string) {
	list, _ := o.at("status", "conditions").([]any)
	for _, c := range list {
		if c := object(c.(map[string]any)); c.str("type") == kind {
			return c.str("status"), c.str("reason")
		}
	}
	return "", ""
}

func items(o object) []object {
	list, _ := o["items"].([]any)
	var out []object
	for _, i := range list {
		out = append(out, i.(map[string]any))
	}
	return out
}

func apply(ctx context.Context, ns string, objects ...object) error {
	b, err := json.Marshal(object{"apiVersion": "v1", "kind": "List", "items": objects})
	if err != nil {
		return err
	}
	_, err = kubectlIn(ctx, b, "apply", "--server-side", "-n", ns, "-f", "-")
	return err
}

// parse reads a manifest, as the examples of the chart are.
func parse(ctx context.Context, manifest []byte) ([]object, error) {
	out, err := kubectlIn(ctx, manifest, "create", "--dry-run=client", "-o", "json", "-f", "-")
	if err != nil {
		return nil, err
	}
	var objects []object
	for d := json.NewDecoder(strings.NewReader(out)); d.More(); {
		var o object
		if err := d.Decode(&o); err != nil {
			return nil, err
		}
		if o["kind"] == "List" {
			objects = append(objects, items(o)...)
		} else {
			objects = append(objects, o)
		}
	}
	for _, o := range objects { // kubectl has filled in the one that it would use
		delete(o["metadata"].(map[string]any), "namespace")
	}
	return objects, nil
}

func namespace(name string) object {
	return object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": name, "labels": object{
		// The strictest rules that Kubernetes has for pods.
		"pod-security.kubernetes.io/enforce": "restricted"}}}
}

// until waits for something, and fails the test if it doesn't come. The error of check says
// why not yet, for that message: the cluster is busy with what the test does to it.
func until(t *testing.T, what string, most time.Duration, check func() (bool, error)) {
	t.Helper()
	began := time.Now()
	for {
		ok, err := check()
		if ok {
			note(t, "%s, after %.0fs", what, time.Since(began).Seconds())
			return
		}
		if t.Context().Err() != nil || time.Since(began) > most {
			t.Fatalf("this didn't come in %v: %s (%v)", most, what, err)
		}
		time.Sleep(time.Second)
	}
}

var began = time.Now()

// note writes a line into the test's log, with how long the suite has run.
func note(t *testing.T, format string, args ...any) {
	t.Helper()
	t.Logf("%4.0fs  "+format, append([]any{time.Since(began).Seconds()}, args...)...)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// hardened is what the strictest rules want of a container.
var hardened = object{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": object{"drop": []string{"ALL"}}}

var unprivileged = object{"runAsNonRoot": true, "runAsUser": 65532, "seccompProfile": object{"type": "RuntimeDefault"}}

// probe starts a pod with these labels that tries to connect to each address, and says
// for each whether it could.
func probe(ctx context.Context, ns string, labels object, addresses ...string) (map[string]bool, error) {
	name := fmt.Sprintf("probe-%d", time.Now().UnixNano())
	pod := object{"apiVersion": "v1", "kind": "Pod", "metadata": object{"name": name, "labels": labels}, "spec": object{
		"restartPolicy": "Never", "automountServiceAccountToken": false, "securityContext": unprivileged,
		"containers": []object{{"name": "probe", "image": agentsImage, "imagePullPolicy": "Never", "args": append([]string{"probe"}, addresses...),
			"securityContext": hardened}}}}
	if err := apply(ctx, ns, pod); err != nil {
		return nil, err
	}
	defer kubectl(context.WithoutCancel(ctx), "delete", "pod", "-n", ns, name, "--wait=false")
	if _, err := kubectl(ctx, "wait", "-n", ns, "--for=jsonpath={.status.phase}=Succeeded", "--timeout=120s", "pod/"+name); err != nil {
		return nil, err
	}
	out, err := kubectl(ctx, "logs", "-n", ns, name)
	if err != nil {
		return nil, err
	}
	open := map[string]bool{}
	for line := range strings.Lines(out) {
		if a, said, ok := strings.Cut(strings.TrimSpace(line), " "); ok {
			open[a] = said == "open"
		}
	}
	if len(open) != len(addresses) {
		return nil, errors.New("the probe said: " + out)
	}
	return open, nil
}

// enforces finds out whether a policy that forbids everything does.
func enforces(ctx context.Context) (bool, error) {
	const ns = "e2e-policies"
	if err := apply(ctx, ns, namespace(ns)); err != nil {
		return false, err
	}
	defer kubectl(context.WithoutCancel(ctx), "delete", "namespace", ns, "--wait=false")
	if err := apply(ctx, ns, object{"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": object{"name": "nothing"},
		"spec": object{"podSelector": object{}, "policyTypes": []string{"Egress"}}}); err != nil {
		return false, err
	}
	const api = "kubernetes.default.svc.cluster.local:443"
	ip, err := kubectl(ctx, "get", "service", "-n", "default", "kubernetes", "-o", "jsonpath={.spec.clusterIP}")
	if err != nil {
		return false, err
	}
	open, err := probe(ctx, ns, object{"app": "probe"}, ip+":443", api)
	return !open[ip+":443"], err
}
