//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
)

// ours marks the namespace that the demo made. It touches no other.
const ours = "botcore.prettysmart.dev/chaos-demo"

// The ports in the namespace: of the ledger, the Git server, the registry, and of
// the journal in the pod of the agent host, which the chart sets.
const ledgerPort, gitPort, registryPort, journalPort = 9000, 3000, 5000, 7071

// clusterOptions are what the command line says of a cluster.
type clusterOptions struct {
	context, namespace string
	kubectl, helm      string
	charts             string // the directory with the two charts
	botcore            string // the program for this machine, which makes the installation key
	// The images: botcore's, that of the agent hosts with this program in it,
	// the registry's, and those of the guests as Docker has them here.
	botcoreImage, hostImage, registryImage string
	guest                                  guestImages
	kvmGID                                 int
	keep                                   bool
}

// cluster is the world of a namespace in a cluster: botcore and the agent
// hosts from their charts, with awman's microVMs, and beside them a ledger, a
// Git server and a registry for the image of the guests. The demo deletes pods
// in place of processes, and only in that namespace.
type cluster struct {
	o    clusterOptions
	dir  string
	made bool // the namespace is the demo's own

	c                   *client.Client
	botcoreAt, ledgerAt string
	stopForwards        context.CancelFunc
	forwarding          sync.WaitGroup
	hostPod             string
	killers             int // how many pods have killed awman
}

func (c *cluster) title() string {
	return fmt.Sprintf("Chaos demo in the CLUSTER of the context %s, in the namespace %s and in no other, with botcore and the agent hosts from their charts and awman's real microVMs. "+
		"It deletes pods in place of the processes of the runner and of botcore. "+agentsAre, c.o.context, c.o.namespace)
}

func (c *cluster) bound() time.Duration   { return 8 * time.Minute }
func (c *cluster) client() *client.Client { return c.c }
func (c *cluster) ledger() string         { return "http://" + c.ledgerAt }
func (c *cluster) logs() string {
	if !c.made {
		return c.dir
	}
	return fmt.Sprintf("%s, and the pods are kept: %s --context %s -n %s get pods; `%s --context %s delete namespace %s` removes them",
		c.dir, c.o.kubectl, c.o.context, c.o.namespace, c.o.kubectl, c.o.context, c.o.namespace)
}

func (c *cluster) host(name string) string {
	return fmt.Sprintf("%s.%s.svc.cluster.local", name, c.o.namespace)
}

func (c *cluster) bot(runtime string) client.NewBot {
	return client.NewBot{Name: "shop-" + runtime, Runtime: runtime, Refs: map[string]string{"repo": fmt.Sprintf("http://%s:%d/shop.git", c.host("git"), gitPort), "base": "main"}}
}

// prompt is that of the kvm world, with the ledger at the port of the pod that the
// chart's network.hostPorts opens.
func (c *cluster) prompt(runtime, name string, acts []string) string {
	return guestPrompt(runtime, name, acts, ledgerPort)
}

// run runs a program and returns what it printed. If it fails, the error has
// what it said.
func (c *cluster) run(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	// No call of kubectl, Helm or Docker here takes longer, and one that hangs must not hold the demo.
	ctx, done := context.WithTimeout(ctx, 12*time.Minute)
	defer done()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.WaitDelay = 5 * time.Second
	cmd.Stdin = bytes.NewReader(in)
	var out, said bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &said
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("%s %s: %w\n%s", filepath.Base(name), strings.Join(args, " "), err, said.String())
	}
	return strings.TrimSpace(out.String()), nil
}

// kubectl is always for the demo's context and namespace.
func (c *cluster) kubectl(ctx context.Context, in []byte, args ...string) (string, error) {
	return c.run(ctx, in, c.o.kubectl, append([]string{"--context", c.o.context, "--namespace", c.o.namespace}, args...)...)
}

func (c *cluster) helmInstall(ctx context.Context, release, chart string, values any, more ...string) error {
	b, err := json.Marshal(values)
	if err != nil {
		return err
	}
	args := append([]string{"--kube-context", c.o.context, "--namespace", c.o.namespace, "upgrade", "--install", release, filepath.Join(c.o.charts, chart),
		"--skip-crds", "-f", "-", "--timeout", "5m"}, more...)
	_, err = c.run(ctx, b, c.o.helm, args...)
	return err
}

type object = map[string]any

func (c *cluster) apply(ctx context.Context, objects ...object) error {
	b, err := json.Marshal(object{"apiVersion": "v1", "kind": "List", "items": objects})
	if err != nil {
		return err
	}
	_, err = c.kubectl(ctx, b, "apply", "--server-side", "--force-conflicts", "-f", "-")
	return err
}

// pod makes a pod and a Service of the same name.
func (c *cluster) pod(name, image string, port int, cmd []string, data string) []object {
	mounts := []object{{"name": "tmp", "mountPath": "/tmp"}}
	volumes := []object{{"name": "tmp", "emptyDir": object{}}}
	if data != "" {
		mounts = append(mounts, object{"name": "data", "mountPath": data})
		volumes = append(volumes, object{"name": "data", "emptyDir": object{}})
	}
	container := object{"name": name, "image": image, "imagePullPolicy": "IfNotPresent", "volumeMounts": mounts,
		"securityContext": object{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": object{"drop": []string{"ALL"}}},
		"readinessProbe":  object{"tcpSocket": object{"port": port}, "periodSeconds": 1, "failureThreshold": 120}}
	if cmd != nil {
		container["command"] = cmd
	}
	return []object{
		{"apiVersion": "v1", "kind": "Pod", "metadata": object{"name": name, "labels": object{"app": name}}, "spec": object{
			// A ledger that started again would have forgotten what reached it: the demo has to fail then.
			"restartPolicy":                "Never",
			"automountServiceAccountToken": false, "enableServiceLinks": false, "terminationGracePeriodSeconds": 1,
			"securityContext": object{"runAsNonRoot": true, "runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000, "seccompProfile": object{"type": "RuntimeDefault"}},
			"containers":      []object{container}, "volumes": volumes}},
		{"apiVersion": "v1", "kind": "Service", "metadata": object{"name": name}, "spec": object{"selector": object{"app": name},
			"ports": []object{{"name": "tcp", "port": port}}}},
	}
}

var tokenForm = regexp.MustCompile(`bct_[a-z0-9]{12}_[A-Z2-7]+`)

func (c *cluster) token(ctx context.Context, args ...string) (string, error) {
	out, err := c.kubectl(ctx, nil, append([]string{"exec", "deploy/botcore", "-c", "botcore", "--", "/botcore", "token", "create"}, args...)...)
	if err != nil {
		return "", err
	}
	if t := tokenForm.FindString(out); t != "" {
		return t, nil
	}
	return "", errors.New("botcore token create printed no token")
}

func (c *cluster) start(ctx context.Context) error {
	var err error
	if c.dir, err = os.MkdirTemp("", "chaosdemo-cluster-"); err != nil {
		return err
	}
	for _, need := range []string{c.o.kubectl, c.o.helm, "docker"} {
		if _, err := exec.LookPath(need); err != nil {
			return fmt.Errorf("the demo in a cluster needs %s: %w", need, err)
		}
	}
	if c.o.kvmGID <= 0 {
		return errors.New("-kvm-gid is missing: the number of the group that owns /dev/kvm on the nodes, from `stat -c %g /dev/kvm` there")
	}
	// The namespace is the demo's own: it makes it, or finds its own mark on it.
	raw, err := c.run(ctx, nil, c.o.kubectl, "--context", c.o.context, "get", "namespace", c.o.namespace, "--ignore-not-found", "-o", "json")
	if err != nil {
		return err
	}
	if raw != "" {
		var ns struct {
			Metadata struct{ Labels map[string]string }
		}
		if err := json.Unmarshal([]byte(raw), &ns); err != nil {
			return err
		}
		if ns.Metadata.Labels[ours] != "true" {
			return fmt.Errorf("the namespace %s is there and is not the demo's: name one that doesn't exist, and the demo makes it and removes it at its end", c.o.namespace)
		}
		// An earlier run left it, with its ledger and its threads: this run starts from nothing.
		fmt.Printf("The namespace %s is left from an earlier run of the demo, and is removed first.\n", c.o.namespace)
		if err := c.remove(ctx); err != nil {
			return err
		}
	}
	// An agent host with the node's /dev/kvm is privileged, as the chart's guide says.
	_, err = c.run(ctx, mustJSON(object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": c.o.namespace,
		"labels": object{ours: "true", "pod-security.kubernetes.io/enforce": "privileged"}}}),
		c.o.kubectl, "--context", c.o.context, "create", "-f", "-")
	if err != nil {
		return err
	}
	c.made = true

	// Postgres and botcore, as the chart's examples have them, with one pod so
	// that its end is botcore's end.
	if _, err := c.kubectl(ctx, nil, "apply", "-f", filepath.Join(c.o.charts, "botcore", "examples", "postgres.yaml")); err != nil {
		return err
	}
	if _, err := c.kubectl(ctx, nil, "rollout", "status", "statefulset/botcore-postgres", "--timeout=300s"); err != nil {
		return err
	}
	// The installation key, in the Secret that the example names.
	key, err := c.run(ctx, nil, c.o.botcore, "key", "create")
	if err != nil {
		return err
	}
	if err := c.apply(ctx, object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": "botcore-installation-key"}, "stringData": object{"key": key}}); err != nil {
		return err
	}
	repository, tag := splitImage(c.o.botcoreImage)
	err = c.helmInstall(ctx, "botcore", "botcore", object{
		"image": object{"repository": repository, "tag": tag}, "replicas": 1, "autoscaling": object{"enabled": false}, "operator": object{"enabled": false},
		"settings": object{"BOTCORE_LEASE_TTL": "30s"}, "resources": object{"requests": object{"cpu": "100m"}},
	}, "-f", filepath.Join(c.o.charts, "botcore", "examples", "values-in-cluster.yaml"))
	if err != nil {
		return fmt.Errorf("botcore: %w", err)
	}
	if err := c.botcoreReady(ctx); err != nil {
		return err
	}

	// The ledger, the Git server and the registry.
	objects := c.pod("ledger", c.o.hostImage, ledgerPort, []string{"chaosdemo", "ledger", "-listen", fmt.Sprintf(":%d", ledgerPort)}, "")
	objects = append(objects, c.pod("git", c.o.hostImage, gitPort, []string{"chaosdemo", "git", "-listen", fmt.Sprintf(":%d", gitPort), "-root", "/git", "shop"}, "/git")...)
	objects = append(objects, c.pod("registry", c.o.registryImage, registryPort, nil, "/var/lib/registry")...)
	if err := c.apply(ctx, objects...); err != nil {
		return err
	}
	if _, err := c.kubectl(ctx, nil, "wait", "--for=condition=Ready", "--timeout=300s", "pod/ledger", "pod/git", "pod/registry"); err != nil {
		return err
	}
	forwarding, stop := context.WithCancel(context.Background())
	c.stopForwards = stop
	registryAt := freeAddr()
	c.forward(forwarding, "service/registry", registryAt, registryPort)
	if err := c.pushGuests(ctx, registryAt); err != nil {
		return err
	}
	c.ledgerAt, c.botcoreAt = freeAddr(), freeAddr()
	c.forward(forwarding, "service/ledger", c.ledgerAt, ledgerPort)
	c.forward(forwarding, "service/botcore", c.botcoreAt, 8080)

	// The tokens: the runner's in a Secret, and the demo's own.
	runnerToken, err := c.token(ctx, "runner", "--runtime", plain, "--runtime", journaled, "--tenant", "chaos-demo")
	if err != nil {
		return err
	}
	if err := c.apply(ctx, object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": "botcore-runner"}, "stringData": object{"token": runnerToken}}); err != nil {
		return err
	}
	admin, err := c.token(ctx, "admin", "--name", "chaos-demo")
	if err != nil {
		return err
	}
	c.c = client.New(client.Config{URL: "http://" + c.botcoreAt, Token: admin})

	if err := c.helmInstall(ctx, "hosts", "botcore-agent-hosts", c.hostValues()); err != nil {
		return fmt.Errorf("the agent hosts: %w", err)
	}
	// In the pod of the agent host, this program takes the ledger's port on the
	// loopback to the ledger. It ends with the pod, and starts again in the next one.
	c.hostPod = "hosts-botcore-agent-hosts-0"
	c.keepRunning(forwarding, "guest-way", "exec", c.hostPod, "-c", "runner", "--", "chaosdemo", "forward",
		"-listen", fmt.Sprintf("127.0.0.1:%d", ledgerPort), "-to", fmt.Sprintf("%s:%d", c.host("ledger"), ledgerPort))
	return c.hostReady(ctx)
}

// hostValues are the values of the chart botcore-agent-hosts.
func (c *cluster) hostValues() object {
	to := func(app string, port int) object {
		return object{"to": []object{{"podSelector": object{"matchLabels": object{"app": app}}}}, "ports": []object{{"port": port, "protocol": "TCP"}}}
	}
	repository, tag := splitImage(c.o.hostImage)
	repos := []string{fmt.Sprintf("http://%s:%d/*", c.host("git"), gitPort)}
	return object{
		"image":    object{"repository": repository, "tag": tag},
		"replicas": 1,
		"botcore":  object{"url": fmt.Sprintf("http://botcore.%s.svc:8080", c.o.namespace), "tokenSecret": object{"name": "botcore-runner", "key": "token"}},
		"runtimes": []object{
			{"name": plain, "agent": "scripted", "onInterrupt": "stop", "repos": repos},
			{"name": journaled, "agent": "aw", "journal": true, "manifest": manifestName, "repos": repos},
		},
		"slots": 1,
		"guest": object{"memory": 512, "rootDisk": "2GiB", "mountQuota": "1GiB"},
		"kvm":   object{"gid": c.o.kvmGID},
		// The ledger is at a port of the pod's own loopback for the guest, and
		// this program forwards it from there.
		"network":     object{"allow": []string{"example.com"}, "hostPorts": []int{ledgerPort}},
		"agentImages": object{"registry": fmt.Sprintf("%s:%d", c.host("registry"), registryPort), "insecure": true},
		"awman": object{"config": object{"agents": object{"auth": object{"mode": "none", "refresh": object{"enabled": false}}}},
			"agents":    object{"scripted": scripted},
			"manifests": object{manifestName: awManifest(guestHost, ledgerPort, journalPort)}, "resources": object{"requests": object{"cpu": "100m"}}},
		"persistence": object{"size": "5Gi", "minFree": "1Gi"},
		"drain":       object{"timeout": 20},
		// The chart wants nodes of their own for the hosts. The demo takes any.
		"nodeSelector": object{"kubernetes.io/os": "linux"},
		"tolerations":  []object{{"operator": "Exists"}},
		"networkPolicy": object{
			"botcore": []object{{"podSelector": object{"matchLabels": object{"app.kubernetes.io/name": "botcore"}}}},
			// Nothing here needs a public address.
			"public":      object{"enabled": false},
			"extraEgress": []object{to("git", gitPort), to("registry", registryPort), to("ledger", ledgerPort)},
		},
	}
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// splitImage parts an image's name into what the charts call repository and tag.
func splitImage(image string) (repository, tag string) {
	if i := strings.LastIndex(image, ":"); i > strings.LastIndex(image, "/") {
		return image[:i], image[i+1:]
	}
	return image, "latest"
}

// forward keeps a way open from an address on this machine's loopback to a
// Service or a pod's own loopback, and opens it again whenever it closes: it
// closes with the pod at its other end.
func (c *cluster) forward(ctx context.Context, what, local string, port int) {
	_, localPort, _ := strings.Cut(local, ":")
	c.keepRunning(ctx, "port-forward", "port-forward", "--address", "127.0.0.1", what, fmt.Sprintf("%s:%d", localPort, port))
}

// keepRunning runs kubectl with these arguments again and again until ctx is
// over.
func (c *cluster) keepRunning(ctx context.Context, log string, args ...string) {
	c.forwarding.Add(1)
	go func() {
		defer c.forwarding.Done()
		for ctx.Err() == nil {
			cmd := exec.CommandContext(ctx, c.o.kubectl, append([]string{"--context", c.o.context, "--namespace", c.o.namespace}, args...)...)
			if f, err := os.OpenFile(filepath.Join(c.dir, log+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
				cmd.Stdout, cmd.Stderr = f, f
				_ = cmd.Run()
				f.Close()
			}
			select {
			case <-ctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
}

// pushGuests puts the images of the guests into the namespace's registry, under
// the names that awman looks for, through a way that only this machine has.
func (c *cluster) pushGuests(ctx context.Context, registryAt string) error {
	if err := waitFor(ctx, time.Minute, "the way to the registry", func() bool { return dials(registryAt) }); err != nil {
		return err
	}
	for name, image := range c.o.guest.byName() {
		if err := c.push(ctx, image, registryAt+"/"+name); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) push(ctx context.Context, image, name string) error {
	if _, err := c.run(ctx, nil, "docker", "tag", image, name); err != nil {
		return fmt.Errorf("Docker doesn't have the image %s of the guests, which `make chaos-demo-images` builds: %w", image, err)
	}
	defer c.run(context.WithoutCancel(ctx), nil, "docker", "rmi", name)
	var err error
	for range 5 { // the way can open a moment after it listens
		if _, err = c.run(ctx, nil, "docker", "push", "--quiet", name); err == nil {
			return nil
		}
		time.Sleep(2 * time.Second)
	}
	return err
}

func (c *cluster) botcoreReady(ctx context.Context) error {
	if _, err := c.kubectl(ctx, nil, "rollout", "status", "deployment/botcore", "--timeout=300s"); err != nil {
		return err
	}
	// The Deployment's count can be older than a delete, so the pods say it themselves.
	return waitFor(ctx, 5*time.Minute, "a ready pod of botcore", func() bool {
		out, err := c.kubectl(ctx, nil, "get", "pods", "-l", botcorePods,
			"-o", `jsonpath={range .items[*]}{.metadata.deletionTimestamp}/{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}`)
		pods := strings.Fields(out)
		if err != nil || len(pods) == 0 || slices.ContainsFunc(pods, func(p string) bool { return p != "/True" }) {
			time.Sleep(500 * time.Millisecond)
			return false
		}
		return true
	})
}

const botcorePods = "app.kubernetes.io/name=botcore,app.kubernetes.io/component=server"

// hostReady waits until the pod of the agent host is ready and the ledger's
// port answers in it.
func (c *cluster) hostReady(ctx context.Context) error {
	if _, err := c.kubectl(ctx, nil, "rollout", "status", "statefulset/hosts-botcore-agent-hosts", "--timeout=600s"); err != nil {
		out, _ := c.kubectl(ctx, nil, "get", "pods", "-o", "wide")
		return fmt.Errorf("%w\n%s", err, out)
	}
	if _, err := c.kubectl(ctx, nil, "wait", "--for=condition=Ready", "--timeout=600s", "pod/"+c.hostPod); err != nil {
		return err
	}
	return c.guestWay(ctx)
}

// guestWay waits until the ledger's port answers on the pod's loopback.
func (c *cluster) guestWay(ctx context.Context) error {
	var last error
	err := waitFor(ctx, 2*time.Minute, "the ledger's port in the pod of the agent host", func() bool {
		_, last = c.kubectl(ctx, nil, "exec", c.hostPod, "-c", "runner", "--", "chaosdemo", "probe", fmt.Sprintf("127.0.0.1:%d", ledgerPort))
		if last != nil {
			time.Sleep(time.Second)
		}
		return last == nil
	})
	if err != nil {
		return fmt.Errorf("%w: %v", err, last)
	}
	return nil
}

func (c *cluster) stop(keep bool) {
	if c.stopForwards != nil {
		c.stopForwards()
		c.forwarding.Wait()
	}
	if keep || c.o.keep || !c.made {
		if c.made && !keep {
			fmt.Printf("The namespace %s is kept, as asked. This removes it: %s --context %s delete namespace %s\n", c.o.namespace, c.o.kubectl, c.o.context, c.o.namespace)
		}
		return
	}
	ctx, done := context.WithTimeout(context.Background(), 10*time.Minute)
	defer done()
	if err := c.remove(ctx); err != nil {
		fmt.Println("The namespace of the demo could not be removed:", err)
	}
	_ = os.RemoveAll(c.dir)
}

// remove takes the demo's releases and its namespace away.
func (c *cluster) remove(ctx context.Context) error {
	for _, release := range []string{"hosts", "botcore"} {
		_, _ = c.run(ctx, nil, c.o.helm, "--kube-context", c.o.context, "--namespace", c.o.namespace, "uninstall", release, "--ignore-not-found", "--timeout", "3m")
	}
	_, err := c.run(ctx, nil, c.o.kubectl, "--context", c.o.context, "delete", "namespace", c.o.namespace, "--ignore-not-found", "--timeout=480s")
	return err
}

// machinesScript lists the processes of awman's microVMs in awman's container,
// and kills them if it is told to.
const machinesScript = `for p in /proc/[0-9]*; do
	if tr '\0' ' ' <$p/cmdline 2>/dev/null | grep -q ' machin[e] --name ' && ! grep -q '^State:.Z' $p/status 2>/dev/null; then
		[ "$1" = kill ] && kill -KILL ${p#/proc/}
		echo ${p#/proc/}
	fi
done`

func (c *cluster) machines(ctx context.Context, kill bool) ([]string, error) {
	arg := "list"
	if kill {
		arg = "kill"
	}
	ctx, done := context.WithTimeout(ctx, time.Minute)
	defer done()
	out, err := c.kubectl(ctx, nil, "exec", c.hostPod, "-c", "awman", "--", "sh", "-c", machinesScript, "sh", arg)
	return strings.Fields(out), err
}

func (c *cluster) sandboxes(ctx context.Context) ([]string, error) {
	pids, err := c.machines(ctx, false)
	var out []string
	for _, pid := range pids {
		out = append(out, fmt.Sprintf("the microVM of the process %s in the pod %s", pid, c.hostPod))
	}
	return out, err
}

// awmanContainer is awman's container in the pod of the agent host, as Kubernetes sees
// it: its id, how often it has started again, and whether it has started.
type awmanContainer struct {
	ContainerID  string `json:"containerID"`
	RestartCount int    `json:"restartCount"`
	Started      bool   `json:"started"`
	node         string
}

func (c *cluster) awman(ctx context.Context) (awmanContainer, error) {
	raw, err := c.kubectl(ctx, nil, "get", "pod", c.hostPod, "-o", "json")
	if err != nil {
		return awmanContainer{}, err
	}
	var pod struct {
		Spec   struct{ NodeName string }
		Status struct {
			// awman's container is a sidecar, and those are among the init containers.
			InitContainerStatuses []struct {
				Name string
				awmanContainer
			}
		}
	}
	if err := json.Unmarshal([]byte(raw), &pod); err != nil {
		return awmanContainer{}, err
	}
	for _, s := range pod.Status.InitContainerStatuses {
		if s.Name == "awman" {
			s.node = pod.Spec.NodeName
			return s.awmanContainer, nil
		}
	}
	return awmanContainer{}, fmt.Errorf("the pod %s has no container awman", c.hostPod)
}

// killScript kills the first process of a container on a node, which it is told the id
// of. The kernel then ends all others of the container.
const killScript = `for p in /proc/[0-9]*; do
	grep -qs "$1" $p/cgroup && grep -Eqs '^NSpid:.*[[:space:]]1$' $p/status || continue
	kill -KILL ${p#/proc/} && echo ${p#/proc/}
	exit
done
echo "the node has no process of the container $1" >&2
exit 1`

// killAwman kills awman alone, and the runner in the same pod goes on. The API of
// Kubernetes has nothing for that, and in its own container awman is process 1, which
// the kernel lets nobody kill from inside. So a pod on the same node does it, which
// sees the node's processes. It has awman's user, and is privileged only because
// AppArmor may forbid the signal otherwise.
func (c *cluster) killAwman(ctx context.Context) (string, error) {
	before, err := c.awman(ctx)
	if err != nil {
		return "", err
	}
	_, id, ok := strings.Cut(before.ContainerID, "://")
	if !ok || id == "" {
		return "", fmt.Errorf("awman's container has the id %q", before.ContainerID)
	}
	c.killers++
	name := fmt.Sprintf("kill-awman-%d", c.killers)
	err = c.apply(ctx, object{"apiVersion": "v1", "kind": "Pod", "metadata": object{"name": name, "labels": object{"app": "kill-awman"}}, "spec": object{
		"nodeName": before.node, "hostPID": true, "restartPolicy": "Never",
		"automountServiceAccountToken": false, "enableServiceLinks": false, "terminationGracePeriodSeconds": 1,
		"tolerations": []object{{"operator": "Exists"}},
		"containers": []object{{"name": "kill", "image": c.o.hostImage, "imagePullPolicy": "IfNotPresent", "command": []string{"sh", "-c", killScript, "sh", id},
			"securityContext": object{"runAsNonRoot": true, "runAsUser": 1000, "runAsGroup": 1000, "privileged": true, "readOnlyRootFilesystem": true}}}}})
	if err != nil {
		return "", err
	}
	phase := ""
	err = waitFor(ctx, 3*time.Minute, "the pod "+name+" to kill awman", func() bool {
		phase, _ = c.kubectl(ctx, nil, "get", "pod", name, "-o", "jsonpath={.status.phase}")
		if phase == "Succeeded" || phase == "Failed" {
			return true
		}
		time.Sleep(300 * time.Millisecond)
		return false
	})
	said, _ := c.kubectl(ctx, nil, "logs", name)
	if err == nil && phase != "Succeeded" {
		err = errors.New("the pod " + name + " could not kill awman")
	}
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, said)
	}
	err = waitFor(ctx, 2*time.Minute, "awman's container to be gone", func() bool {
		now, err := c.awman(ctx)
		if err != nil || !now.Started || now.ContainerID != before.ContainerID || now.RestartCount > before.RestartCount {
			return err == nil
		}
		time.Sleep(300 * time.Millisecond)
		return false
	})
	return fmt.Sprintf("awman dies (SIGKILL to the process %s on the node %s), and its microVM with it. The runner in the same pod goes on", said, before.node), err
}

// awmanBack waits until Kubernetes has started awman's container again. It waits longer
// before each next time.
func (c *cluster) awmanBack(ctx context.Context) error {
	err := waitFor(ctx, 6*time.Minute, "Kubernetes to start awman again", func() bool {
		now, err := c.awman(ctx)
		if err == nil && now.Started {
			return true
		}
		time.Sleep(300 * time.Millisecond)
		return false
	})
	if err != nil {
		return err
	}
	return c.hostReady(ctx)
}

func (c *cluster) kill(ctx context.Context, victim string, _ *turn) (string, error) {
	switch victim {
	case sandbox:
		pids, err := c.machines(ctx, true)
		if err == nil && len(pids) == 0 {
			err = errors.New("the turn has no microVM")
		}
		if err != nil {
			return "", err
		}
		err = waitFor(ctx, 30*time.Second, "the microVM to be gone", func() bool {
			left, err := c.machines(ctx, false)
			return err == nil && !slices.ContainsFunc(left, func(pid string) bool { return slices.Contains(pids, pid) })
		})
		return fmt.Sprintf("the sandbox dies (SIGKILL to the microVM's process %s in the pod %s)", pids[0], c.hostPod), err
	case runner:
		_, err := c.kubectl(ctx, nil, "delete", "pod", c.hostPod, "--grace-period=1", "--wait=true", "--timeout=120s")
		return fmt.Sprintf("the runner's pod %s is deleted and gone: the runner is dead, and awman and the microVM with it", c.hostPod), err
	case awman:
		return c.killAwman(ctx)
	case botcore:
		_, err := c.kubectl(ctx, nil, "delete", "pod", "-l", botcorePods, "--grace-period=1", "--wait=true", "--timeout=120s")
		return "botcore's pod is deleted and gone", err
	}
	return "", errors.New("no such victim")
}

func (c *cluster) restore(ctx context.Context, victim string) (string, error) {
	switch victim {
	case sandbox:
		return "", nil // awman starts no sandbox again
	case runner:
		// Kubernetes makes the pod again by itself.
		return "Kubernetes has made the runner's pod again, with awman", c.hostBack(ctx)
	case awman:
		return "Kubernetes has started awman again", c.awmanBack(ctx)
	case botcore:
		return "Kubernetes has made botcore's pod again", c.botcoreReady(ctx)
	}
	return "", errors.New("no such victim")
}

// hostBack waits for the new pod of the agent host. Right after the delete,
// the StatefulSet can still count the old one.
func (c *cluster) hostBack(ctx context.Context) error {
	err := waitFor(ctx, 5*time.Minute, "a new pod of the agent host", func() bool {
		out, err := c.kubectl(ctx, nil, "get", "pod", c.hostPod, "--ignore-not-found", "-o", "jsonpath={.metadata.deletionTimestamp}/{.status.phase}")
		if err != nil || out == "" || !strings.HasPrefix(out, "/") {
			time.Sleep(500 * time.Millisecond)
			return false
		}
		return true
	})
	if err != nil {
		return err
	}
	return c.hostReady(ctx)
}

// newCluster checks what the command line says.
func newCluster(o clusterOptions) (world, error) {
	if o.context == "" || o.namespace == "" {
		return nil, errors.New("a cluster is named with -context and -namespace, both")
	}
	if o.botcoreImage == "" || o.hostImage == "" {
		return nil, errors.New("-botcore-image and -host-image are missing: the images that the cluster's nodes can get, which `make chaos-demo-images` builds")
	}
	return &cluster{o: o}, nil
}
