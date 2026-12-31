package agenthosts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
)

// The namespaces that all tests share. Each test has one more for its agent hosts.
const (
	botcoreNS = "e2e-botcore"
	kitNS     = "e2e-kit"
	tenant    = "acme"
)

// lease is how long botcore waits for a runner that is silent. It is shorter than the default,
// and long enough that the runner doesn't warn about it.
const lease = 20 * time.Second

const (
	registryHost = "registry." + kitNS + ".svc.cluster.local:5000"
	gitHost      = "git." + kitNS + ".svc.cluster.local:3000"
)

var tokenForm = regexp.MustCompile(`bct_[a-z0-9]{12}_[A-Z2-7]+`)

// hardened is what the strictest rules want of a container.
var hardened = object{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": object{"drop": []string{"ALL"}}}

func namespace(name, level string) object {
	return object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": name, "labels": object{"pod-security.kubernetes.io/enforce": level}}}
}

// installRest installs what every test needs besides its agent hosts: botcore with its
// Postgres, the driver, a registry and a Git server.
func installRest(t *testing.T) error {
	ctx := t.Context()
	// A run before this one may have kept a pool.
	if _, err := kubectl(ctx, "delete", "namespace", "-l", poolLabel, "--timeout=300s"); err != nil {
		return err
	}
	must(t, apply(ctx, "default", namespace(botcoreNS, "restricted"), namespace(kitNS, "restricted")))
	if err := installationKey(ctx); err != nil {
		return err
	}
	if err := database(ctx); err != nil {
		return err
	}
	if out, err := installBotcore(ctx, "v1"); err != nil {
		return fmt.Errorf("botcore: %w\n%s", err, out)
	}
	app, err := token(ctx, "service", "--scope", tenant, "--verbs", "read,write")
	if err != nil {
		return err
	}
	admin, err := token(ctx, "admin", "--name", "e2e")
	if err != nil {
		return err
	}
	must(t, apply(ctx, kitNS, object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": "tokens"}, "stringData": object{"app": app, "admin": admin}}))
	fromSecret := func(name, key string) object {
		return object{"name": name, "valueFrom": object{"secretKeyRef": object{"name": "tokens", "key": key}}}
	}
	if keep { // the pods of the last run have an old image and old tokens
		if _, err := kubectl(ctx, "delete", "pod", "-n", kitNS, "--all", "--timeout=120s"); err != nil {
			return err
		}
	}
	kit := hostImage + ":" + mode
	must(t, apply(ctx, kitNS, append(append(
		pod("control", kit, []int{9000}, []string{"hostkit", "control"}, "", object{"name": "BOTCORE_URL", "value": "http://botcore." + botcoreNS + ".svc:8080"},
			object{"name": "E2E_TENANT", "value": tenant}, fromSecret("E2E_TOKEN", "app"), fromSecret("E2E_ADMIN_TOKEN", "admin")),
		pod("git", kit, []int{3000}, []string{"hostkit", "git", "shop"}, "/git")...),
		pod("registry", registryImage, []int{5000}, nil, "/var/lib/registry")...)...))
	if _, err := kubectl(ctx, "wait", "-n", kitNS, "--for=condition=Ready", "--timeout=180s", "pod", "--all"); err != nil {
		return err
	}
	if mode == real {
		if err := pushGuest(ctx); err != nil {
			return err
		}
	}
	note(t, "botcore and the rest are there")
	return nil
}

// pod makes a pod on the server's node, and a Service of the same name.
func pod(name, image string, ports []int, cmd []string, data string, env ...object) []object {
	mounts := []object{{"name": "tmp", "mountPath": "/tmp"}}
	volumes := []object{{"name": "tmp", "emptyDir": object{}}}
	if data != "" {
		mounts = append(mounts, object{"name": "data", "mountPath": data})
		volumes = append(volumes, object{"name": "data", "emptyDir": object{}})
	}
	var open []object
	for _, p := range ports {
		open = append(open, object{"name": fmt.Sprintf("p%d", p), "port": p})
	}
	container := object{"name": name, "image": image, "imagePullPolicy": "Never", "securityContext": hardened, "env": env, "volumeMounts": mounts,
		"readinessProbe": object{"tcpSocket": object{"port": ports[0]}, "periodSeconds": 1, "failureThreshold": 60}}
	if cmd != nil {
		container["command"] = cmd
	}
	return []object{
		{"apiVersion": "v1", "kind": "Pod", "metadata": object{"name": name, "labels": object{"app": name}}, "spec": object{
			"automountServiceAccountToken": false, "enableServiceLinks": false, "terminationGracePeriodSeconds": 1, "nodeSelector": object{"kubernetes.io/hostname": server},
			"securityContext": object{"runAsNonRoot": true, "runAsUser": 1000, "runAsGroup": 1000, "fsGroup": 1000, "seccompProfile": object{"type": "RuntimeDefault"}},
			"containers":      []object{container}, "volumes": volumes}},
		{"apiVersion": "v1", "kind": "Service", "metadata": object{"name": name}, "spec": object{"selector": object{"app": name}, "ports": open}},
	}
}

// database applies the Postgres of the chart's examples.
func database(ctx context.Context) error {
	b, err := os.ReadFile(serverChart + "/examples/postgres.yaml")
	if err != nil {
		return err
	}
	out, err := kubectlIn(ctx, b, "create", "--dry-run=client", "-o", "json", "-f", "-")
	if err != nil {
		return err
	}
	var objects []object
	for d := json.NewDecoder(strings.NewReader(out)); d.More(); {
		var o object
		if err := d.Decode(&o); err != nil {
			return err
		}
		if o["kind"] == "List" {
			objects = append(objects, o.list("items")...)
		} else {
			objects = append(objects, o)
		}
	}
	for _, o := range objects {
		delete(o["metadata"].(map[string]any), "namespace") // kubectl has filled in the one that it would use
		if o["kind"] == "StatefulSet" {
			container := o.list("spec", "template", "spec", "containers")[0]
			container["image"], container["imagePullPolicy"] = postgresImage, "Never"
		}
	}
	if err := apply(ctx, botcoreNS, objects...); err != nil {
		return err
	}
	_, err = kubectl(ctx, "rollout", "status", "-n", botcoreNS, "statefulset/botcore-postgres", "--timeout=300s")
	return err
}

// keySecret is the Secret with the installation key that the values of the chart's examples
// name.
const keySecret = "botcore-installation-key"

// installationKey makes a key as the guide says for a script, and a Secret with it. One that is
// there stays: a cluster that was kept has a database that only takes that key.
func installationKey(ctx context.Context) error {
	there, err := kubectl(ctx, "get", "secret", "-n", botcoreNS, keySecret, "--ignore-not-found", "-o", "name")
	if err != nil || there != "" {
		return err
	}
	key, err := command(ctx, nil, "docker", "run", "--rm", "--network", "none", serverImage+":v1", "key", "create")
	if err != nil {
		return err
	}
	return apply(ctx, botcoreNS, object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": keySecret}, "stringData": object{"key": key}})
}

// installBotcore installs or upgrades botcore, without its operator, and waits until it is
// ready.
func installBotcore(ctx context.Context, tag string) (string, error) {
	values := object{
		"image":        object{"repository": serverImage, "tag": tag, "pullPolicy": "Never"},
		"operator":     object{"enabled": false},
		"nodeSelector": object{"kubernetes.io/hostname": server},
		"settings":     object{"BOTCORE_LEASE_TTL": lease.String()},
		"resources":    object{"requests": object{"cpu": "100m"}},
	}
	out, err := helm(ctx, values, "upgrade", "--install", "botcore", serverChart, "-n", botcoreNS, "--skip-crds",
		"-f", serverChart+"/examples/values-in-cluster.yaml", "-f", "-", "--timeout", "5m")
	if err != nil {
		return out, err
	}
	return kubectl(ctx, "rollout", "status", "-n", botcoreNS, "deployment/botcore", "--timeout=300s")
}

// token makes a token as the guide says for a plain installation.
func token(ctx context.Context, args ...string) (string, error) {
	out, err := kubectl(ctx, append([]string{"exec", "-n", botcoreNS, "deploy/botcore", "-c", "botcore", "--", "/botcore", "token", "create"}, args...)...)
	if err != nil {
		return "", err
	}
	if t := tokenForm.FindString(out); t != "" {
		return t, nil
	}
	return "", errors.New("botcore token create printed no token")
}

// pushGuest puts the image of the guests into the cluster's registry, under the name that
// awman looks for. The nodes and awman get it from there as from any registry.
func pushGuest(ctx context.Context) error {
	name := registryHost + "/awman-shop-scripted:latest"
	ip, err := kubectl(ctx, "get", "service", "-n", kitNS, "registry", "-o", "jsonpath={.spec.clusterIP}")
	if err != nil {
		return err
	}
	name = strings.Replace(name, registryHost, ip+":5000", 1)
	if _, err := command(ctx, nil, "docker", "tag", guestImage, name); err != nil {
		return err
	}
	defer command(context.WithoutCancel(ctx), nil, "docker", "rmi", name)
	tar := files() + "/guest.tar"
	defer os.Remove(tar)
	if err := save(ctx, tar, name); err != nil {
		return err
	}
	b, err := os.ReadFile(tar)
	if err != nil {
		return err
	}
	if _, err := command(ctx, b, "docker", "exec", "--interactive", server, "ctr", "--namespace", "k8s.io", "images", "import", "--platform", "linux/amd64", "-"); err != nil {
		return err
	}
	_, err = command(ctx, nil, "docker", "exec", server, "ctr", "--namespace", "k8s.io", "images", "push", "--plain-http", "--platform", "linux/amd64", name)
	return err
}

// ask gives the driver an order.
func ask[Out any](ctx context.Context, path string, in any) (Out, error) {
	var out Out
	b, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	said, err := kubectlIn(ctx, b, "exec", "--stdin", "-n", kitNS, "control", "--", "hostkit", "ask", path)
	if err != nil {
		return out, err
	}
	return out, json.Unmarshal([]byte(said), &out)
}

// acts is what the agents of the stand-in told the ledger.
func acts(ctx context.Context) ([]report.Act, error) {
	return ask[[]report.Act](ctx, "acts", object{})
}

// onBranch reads a file from a thread's branch at the Git server.
func onBranch(ctx context.Context, thread, file string) (string, error) {
	return kubectl(ctx, "exec", "-n", kitNS, "git", "--", "git", "-C", "/git/shop.git", "show", "refs/heads/botcore/"+thread+":"+file)
}
