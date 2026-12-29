package agenthosts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The images that the suite runs, which `make e2e-agent-hosts-images` builds.
const (
	serverImage   = "botcore-e2e"
	hostImage     = "botcore-agent-host-e2e" // with the tags real, kvm and standin
	postgresImage = "botcore-postgres-e2e:v1"
	registryImage = "botcore-registry-e2e:v1"
	guestImage    = "botcore-guest-e2e:v1"

	// The nodes. Another version changes the tag and the digest.
	nodeImage = "rancher/k3s:v1.33.13-k3s2@sha256:ada5ff2e138120efe877f76d514dedda65b304122112b982eab532732c028c89"

	// The device plugin that the guide names. Only TestDevicePlugin has the nodes pull it.
	pluginImage = "ghcr.io/squat/generic-device-plugin@sha256:80bb979734d44e73c1a1905c93c9d84a41dcfd1713b71de16650c66188ae6d55"
)

const (
	serverChart = "../../deploy/chart/botcore"
	hostsChart  = "../../deploy/chart/botcore-agent-hosts"
)

// What the pods of the agent hosts run.
const (
	real    = "kvm"
	standin = "standin"
)

var (
	mode    = os.Getenv("AGENT_HOSTS")
	keep    = os.Getenv("KEEP") == "1"
	cluster = env("AGENT_HOSTS_CLUSTER", "botcore-hosts-e2e") // and what each container's name begins with
	server  = cluster + "-server"
	// workers are the nodes for the agent hosts. Everything else runs on the server.
	workers = []string{cluster + "-worker1", cluster + "-worker2", cluster + "-worker3"}

	kubeconfig string
	helmBinary string
	kvmGroup   int
	made       bool
	start      sync.Once
	startErr   error
)

// standinGroup is the group of the file that plays /dev/kvm.
const standinGroup = 7107

func env(name, otherwise string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return otherwise
}

func TestMain(m *testing.M) {
	code := m.Run()
	if made && keep {
		fmt.Printf("the cluster stays: docker exec %s kubectl get pods -A\nKEEP=1 uses it again, and this removes it: docker rm -fv %s && docker network rm %s\n",
			server, strings.Join(nodes(), " "), cluster)
	} else if made {
		if err := removeCluster(context.Background()); err != nil {
			fmt.Println("the cluster can't be removed:", err)
			code = 1
		}
	}
	os.Exit(code)
}

func nodes() []string { return append([]string{server}, workers...) }

// removeCluster removes the containers, their volumes and their network.
func removeCluster(ctx context.Context) error {
	// It says nothing about containers that aren't there.
	_, err := command(ctx, nil, "docker", append([]string{"rm", "--force", "--volumes"}, nodes()...)...)
	if out, _ := command(ctx, nil, "docker", "network", "ls", "--quiet", "--filter", "name=^"+cluster+"$"); out != "" {
		_, gone := command(ctx, nil, "docker", "network", "rm", cluster)
		err = errors.Join(err, gone)
	}
	return errors.Join(err, os.RemoveAll(files()))
}

// files is where the suite keeps what it needs besides the containers.
func files() string { return filepath.Join(os.TempDir(), "botcore-e2e-"+cluster) }

// needCluster skips the test unless the suite is wanted, and makes the cluster for the
// first test that isn't skipped.
func needCluster(t *testing.T) {
	t.Helper()
	if os.Getenv("BOTCORE_TEST_AGENT_HOSTS") != "1" {
		t.Skip("needs a cluster of its own: run make e2e-agent-hosts")
	}
	start.Do(func() {
		// makeCluster can end the test, and so never return.
		startErr = errors.New("the first test that needed it says why")
		defer func() {
			if startErr != nil {
				explainCluster(context.WithoutCancel(t.Context()), t)
			}
		}()
		startErr = makeCluster(t)
	})
	if startErr != nil {
		t.Fatalf("there is no cluster: %v", startErr)
	}
}

// only skips a test that says nothing in the other mode.
func only(t *testing.T, wanted, why string) {
	t.Helper()
	needCluster(t)
	if mode != wanted {
		t.Skipf("only with AGENT_HOSTS=%s: %s", wanted, why)
	}
}

func makeCluster(t *testing.T) error {
	ctx := t.Context()
	if _, err := os.Stat("/dev/kvm"); mode == "" && err == nil {
		mode = real
	} else if mode == "" {
		mode = standin
	} else if mode == real && err != nil {
		return fmt.Errorf("AGENT_HOSTS=kvm needs microVMs: %w", err)
	} else if mode != real && mode != standin {
		return fmt.Errorf("AGENT_HOSTS is %q and not kvm or standin", mode)
	}
	if err := findHelm(ctx); err != nil {
		return err
	}
	there, err := command(ctx, nil, "docker", "ps", "--quiet", "--filter", "name=^"+cluster+"-")
	if err != nil {
		return err
	}
	made = true
	if !keep || len(strings.Fields(there)) != len(nodes()) {
		if err := removeCluster(ctx); err != nil {
			return err
		}
		if err := startNodes(ctx); err != nil {
			return err
		}
	}
	if err := connect(ctx); err != nil {
		return err
	}
	until(t, "all nodes are ready", 5*time.Minute, func() (bool, error) {
		out, err := kubectl(ctx, "get", "nodes", "--no-headers")
		return strings.Count(out, " Ready ") == len(nodes()), errors.Join(err, errors.New(out))
	})
	for _, w := range workers {
		if err := giveKVM(ctx, w); err != nil {
			return err
		}
	}
	if err := loadImages(ctx); err != nil {
		return err
	}
	note(t, "the cluster has its images; the agent hosts run with %s", mode)
	return installRest(t)
}

// startNodes starts k3s in containers.
func startNodes(ctx context.Context) error {
	if _, err := command(ctx, nil, "docker", "network", "create", cluster); err != nil {
		return err
	}
	token := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	common := []string{"run", "--detach", "--privileged", "--network", cluster, "--tmpfs", "/run", "--tmpfs", "/var/run", "--env", "K3S_TOKEN=" + token}
	extra, err := thisMachine(ctx)
	if err != nil {
		return err
	}
	common = append(common, extra...)
	// The nodes share the disk of this machine, which can be quite full. A kubelet would then
	// delete the images that no pod runs just now, and evict pods. kind has it so, too.
	disk := []string{"--kubelet-arg=image-gc-high-threshold=100", "--kubelet-arg=eviction-hard=memory.available<100Mi,nodefs.available<0%,imagefs.available<0%"}
	// Nothing outside of this machine reaches the cluster: only the API has a port, and only
	// on the loopback.
	args := slices.Concat(common, []string{"--name", server, "--hostname", server, "--publish", "127.0.0.1::6443", nodeImage,
		"server", "--disable=traefik", "--disable=servicelb", "--disable=metrics-server", "--tls-san=127.0.0.1",
		// A node that is away is seen after 20 seconds, and its pods are given up 10 later. By
		// default that takes more than 5 minutes.
		"--kube-controller-manager-arg=node-monitor-grace-period=20s",
		"--kube-apiserver-arg=default-not-ready-toleration-seconds=10", "--kube-apiserver-arg=default-unreachable-toleration-seconds=10"}, disk)
	if _, err := command(ctx, nil, "docker", args...); err != nil {
		return err
	}
	for _, w := range workers {
		args := slices.Concat(common, []string{"--env", "K3S_URL=https://" + server + ":6443", "--name", w, "--hostname", w, nodeImage,
			// The rest of the cluster keeps away, as the guide wants it. So a node that a test
			// cuts off takes neither the DNS nor botcore with it.
			"agent", "--node-label=e2e/agent-hosts=true", "--node-taint=e2e/agent-hosts=true:NoSchedule"}, disk)
		if _, err := command(ctx, nil, "docker", args...); err != nil {
			return err
		}
	}
	return nil
}

// thisMachine gives the nodes what some machines need. Neither is there in CI.
func thisMachine(ctx context.Context) ([]string, error) {
	var out []string
	// A certificate authority of a proxy, without which the nodes can't get k3s' own images.
	if ca := os.Getenv("AGENT_HOSTS_CA"); ca != "" {
		out = append(out, "--volume", ca+":/etc/ssl/certs/ca-certificates.crt:ro")
	}
	// In a sandbox that is itself short of rights, a container can't get the OOM score that
	// Kubernetes wants for it.
	if os.Getenv("AGENT_HOSTS_KEEP_OOM_SCORE") == "1" {
		if err := os.MkdirAll(files(), 0o700); err != nil {
			return nil, err
		}
		name := filepath.Join(files(), "oom.toml")
		if err := os.WriteFile(name, []byte("version = 3\n[plugins.'io.containerd.cri.v1.runtime']\n  restrict_oom_score_adj = true\n"), 0o644); err != nil {
			return nil, err
		}
		out = append(out, "--volume", name+":/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.d/oom.toml:ro")
	}
	return out, nil
}

// connect writes the kubeconfig for Helm. kubectl is the one on the server.
func connect(ctx context.Context) error {
	address, err := command(ctx, nil, "docker", "port", server)
	if err != nil {
		return err
	}
	port, ok := strings.CutPrefix(address, "6443/tcp -> 127.0.0.1:")
	if !ok || strings.Contains(port, "\n") {
		return fmt.Errorf("the cluster must have one port, on 127.0.0.1, and has: %s", address)
	}
	for _, w := range workers {
		if out, err := command(ctx, nil, "docker", "port", w); err != nil || out != "" {
			return fmt.Errorf("%s must have no port: %s %v", w, out, err)
		}
	}
	var kc string
	for range 60 { // k3s writes it when its API is there
		if kc, err = command(ctx, nil, "docker", "exec", server, "cat", "/etc/rancher/k3s/k3s.yaml"); err == nil && kc != "" {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		return err
	}
	if err := os.MkdirAll(files(), 0o700); err != nil {
		return err
	}
	kubeconfig = filepath.Join(files(), "kubeconfig")
	return os.WriteFile(kubeconfig, []byte(strings.Replace(kc, ":6443", ":"+port, 1)), 0o600)
}

// findHelm takes the helm that HELM names, else the version that tools/chart pins.
func findHelm(ctx context.Context) error {
	if helmBinary = os.Getenv("HELM"); helmBinary != "" {
		return nil
	}
	var err error
	if helmBinary, err = filepath.Abs("../../bin/e2e-hosts/helm"); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", helmBinary, "helm.sh/helm/v4/cmd/helm")
	cmd.Dir, cmd.Env = "../../tools/chart", append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("Helm can't be built: %w\n%s", err, out)
	}
	return nil
}

// giveKVM gives a node a /dev/kvm that only its group can open, as on a real node. A
// container has its own files in /dev, so this changes nothing on the machine.
func giveKVM(ctx context.Context, node string) error {
	if kvmGroup == 0 && mode == standin {
		kvmGroup = standinGroup
	} else if kvmGroup == 0 {
		out, err := onNode(ctx, node, "stat -c %g /dev/kvm")
		if err != nil {
			return err
		}
		if _, err := fmt.Sscan(out, &kvmGroup); err != nil {
			return err
		}
	}
	_, err := onNode(ctx, node, fmt.Sprintf("rm -f /dev/kvm && mknod /dev/kvm c 10 232 && chgrp %d /dev/kvm && chmod 660 /dev/kvm", kvmGroup))
	return err
}

// loadImages gives the nodes the images of the working tree, whatever they had before.
func loadImages(ctx context.Context) error {
	if err := os.MkdirAll(files(), 0o700); err != nil {
		return err
	}
	hosts := []string{hostImage + ":real", hostImage + ":" + mode}
	for name, images := range map[string][]string{
		"server.tar": append([]string{serverImage + ":v1", serverImage + ":v2", postgresImage, registryImage}, hosts...),
		"worker.tar": hosts,
	} {
		if err := save(ctx, filepath.Join(files(), name), images...); err != nil {
			return err
		}
	}
	// In turn: together they would need the disk for all at once.
	for _, node := range nodes() {
		from := "worker.tar"
		if node == server {
			from = "server.tar"
		}
		f, err := os.Open(filepath.Join(files(), from))
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, "docker", "exec", "--interactive", node, "ctr", "--namespace", "k8s.io", "images", "import", "--platform", "linux/amd64", "-")
		cmd.Stdin = f
		out, err := cmd.CombinedOutput()
		f.Close()
		if err != nil {
			return fmt.Errorf("%s doesn't take the images: %w\n%s", node, err, out)
		}
	}
	return errors.Join(os.Remove(filepath.Join(files(), "server.tar")), os.Remove(filepath.Join(files(), "worker.tar")))
}

// save writes images into a file. A Docker that keeps images for many processors has to be
// told which one, and an older one can't be.
func save(ctx context.Context, to string, images ...string) error {
	args := append([]string{"--output", to}, images...)
	_, err := command(ctx, nil, "docker", append([]string{"save", "--platform", "linux/amd64"}, args...)...)
	if err != nil {
		if _, again := command(ctx, nil, "docker", append([]string{"save"}, args...)...); again != nil {
			return errors.Join(err, again)
		}
	}
	return nil
}

// onNode runs a shell script on a node. It works on one that is cut off, too.
func onNode(ctx context.Context, node, script string) (string, error) {
	return command(ctx, nil, "docker", "exec", node, "sh", "-c", script)
}

// commandMost is far more than any command takes here that isn't told to wait for longer.
const commandMost = 10 * time.Minute

// command runs a program and returns what it printed. If it fails, the error has what it
// said.
func command(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, commandMost)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	cmd.Stdin = bytes.NewReader(in)
	var out, said bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &said
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("%s %s: %w\n%s", filepath.Base(name), strings.Join(args, " "), err, said.String())
	}
	return strings.TrimSpace(out.String()), nil
}

func kubectl(ctx context.Context, args ...string) (string, error) {
	return kubectlIn(ctx, nil, args...)
}

func kubectlIn(ctx context.Context, in []byte, args ...string) (string, error) {
	return command(ctx, in, "docker", append([]string{"exec", "--interactive", server, "kubectl"}, args...)...)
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

func (o object) list(path ...string) []object {
	list, _ := o.at(path...).([]any)
	var out []object
	for _, i := range list {
		out = append(out, i.(map[string]any))
	}
	return out
}

func get(ctx context.Context, ns string, args ...string) (object, error) {
	out, err := kubectl(ctx, append([]string{"get", "-n", ns, "-o", "json"}, args...)...)
	if err != nil {
		return nil, err
	}
	var o object
	return o, json.Unmarshal([]byte(out), &o)
}

func apply(ctx context.Context, ns string, objects ...object) error {
	b, err := json.Marshal(object{"apiVersion": "v1", "kind": "List", "items": objects})
	if err != nil {
		return err
	}
	_, err = kubectlIn(ctx, b, "apply", "--server-side", "--force-conflicts", "-n", ns, "-f", "-")
	return err
}

func helm(ctx context.Context, values any, args ...string) (string, error) {
	b, err := json.Marshal(values)
	if err != nil {
		return "", err
	}
	return command(ctx, b, helmBinary, args...)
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

// mend takes the rules away that cut a node off. It is also for the end of a test that
// failed, whose context is over.
func mend(node string) error {
	var errs []error
	for _, rule := range cuts {
		rule = "iptables -w " + fmt.Sprintf(rule, "-D")
		_, err := onNode(context.Background(), node, "while "+rule+" 2>/dev/null; do :; done")
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// explainCluster writes down why the cluster or what all tests share may not have come up.
func explainCluster(ctx context.Context, t *testing.T) {
	for _, node := range nodes() {
		cmd := exec.CommandContext(ctx, "docker", "logs", "--tail", "40", node)
		out, err := cmd.CombinedOutput()
		t.Logf("%s: %v\n%s", node, err, out)
	}
	explain(ctx, t, botcoreNS)
	explain(ctx, t, kitNS)
}
