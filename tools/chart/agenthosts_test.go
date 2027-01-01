package chart

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

const (
	hosts = repo + "deploy/chart/botcore-agent-hosts"
	// oldestHosts is what kubeVersion in its Chart.yaml says.
	oldestHosts = "1.33.0"
)

func hostsTemplate(helm, version string, args ...string) (string, string, error) {
	return tool(nil, helm, append([]string{"template", "pool", hosts, "--namespace", "agent-hosts", "--kube-version", version}, args...)...)
}

func hostsRender(t *testing.T, helm, version string, args ...string) string {
	t.Helper()
	out, errs, err := hostsTemplate(helm, version, args...)
	if err != nil {
		t.Fatalf("helm template %s: %v\n%s", strings.Join(args, " "), err, errs)
	}
	return out
}

func TestGoldenHosts(t *testing.T) { golden(t, hosts, hostsRender) }
func TestHostsReadme(t *testing.T) { readme(t, hosts) }

func TestHostsResourcesAreValid(t *testing.T) {
	for _, version := range []string{oldestHosts, newest} {
		var all strings.Builder
		for _, file := range valuesOf(t, hosts) {
			all.WriteString(hostsRender(t, helm4, version, "-f", file) + "\n---\n")
		}
		out, errs, err := kubeconform(all.String(), version, "schemas/others")
		if err != nil || !strings.Contains(out, "Skipped: 0") {
			t.Errorf("on Kubernetes %s: %v\n%s%s", version, err, out, errs)
		}
	}
	wrong := strings.Replace(hostsRender(t, helm4, newest, "-f", hosts+"/ci/plain.yaml"), "startupProbe:", "startProbe:", 1)
	if _, _, err := kubeconform(wrong, newest, "schemas/others"); err == nil {
		t.Error("a StatefulSet with a wrong field passes the check")
	}
}

// container is what the tests look at in one.
type container struct {
	Name            string
	Image           string
	Command         []string
	RestartPolicy   string
	SecurityContext struct {
		Privileged, AllowPrivilegeEscalation, RunAsNonRoot, ReadOnlyRootFilesystem *bool
		RunAsUser                                                                  *int
		Capabilities                                                               struct{ Add, Drop []string }
		SeccompProfile                                                             struct{ Type string }
	}
	Resources     struct{ Requests, Limits map[string]any }
	VolumeMounts  []struct{ Name, MountPath, SubPath string }
	Env           []struct{ Name, Value string }
	Ports         []any
	LivenessProbe any
	StartupProbe  any
}

type statefulSet struct {
	Kind     string
	Metadata struct{ Name string }
	Spec     struct {
		Replicas *int
		Template struct {
			Metadata struct{ Labels, Annotations map[string]string }
			Spec     struct {
				TerminationGracePeriodSeconds int
				HostNetwork, HostPID, HostIPC bool
				AutomountServiceAccountToken  *bool
				InitContainers, Containers    []container
				SecurityContext               struct{ SupplementalGroups []int }
				Volumes                       []map[string]any
				Affinity                      map[string]any
			}
		}
		VolumeClaimTemplates []struct {
			Spec struct{ AccessModes []string }
		}
	}
}

func (s statefulSet) config(name string) string {
	return s.Spec.Template.Metadata.Annotations["agent-hosts.botcore.prettysmart.dev/"+name]
}

func (s statefulSet) container(t *testing.T, name string) container {
	t.Helper()
	for _, c := range append(slices.Clone(s.Spec.Template.Spec.InitContainers), s.Spec.Template.Spec.Containers...) {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("there is no container %s", name)
	return container{}
}

// theSet is the StatefulSet that the chart makes of values in ci/ and more of them.
func theSet(t *testing.T, file string, args ...string) statefulSet {
	t.Helper()
	for _, r := range resources(t, hostsRender(t, helm4, newest, append([]string{"-f", hosts + "/ci/" + file}, args...)...)) {
		var s statefulSet
		if err := json.Unmarshal([]byte(r), &s); err != nil {
			t.Fatal(err)
		}
		if s.Kind == "StatefulSet" {
			return s
		}
	}
	t.Fatal("there is no StatefulSet")
	return statefulSet{}
}

func is(b *bool, want bool) bool { return b != nil && *b == want }

// Only the container of awman has more than it needs to run, and that only as kvm.mode says.
func TestHostsRights(t *testing.T) {
	for file, privileged := range map[string]bool{"plain.yaml": true, "device-plugin.yaml": false} {
		s := theSet(t, file)
		pod := s.Spec.Template.Spec
		if pod.HostNetwork || pod.HostPID || pod.HostIPC || !is(pod.AutomountServiceAccountToken, false) {
			t.Errorf("%s: the pod has something of the node or of the cluster's API", file)
		}
		// By itself, each of these meets the Pod Security level "restricted".
		for _, name := range []string{"runner", "prepare"} {
			c := s.container(t, name).SecurityContext
			if (c.Privileged != nil && *c.Privileged) || !is(c.AllowPrivilegeEscalation, false) || !is(c.RunAsNonRoot, true) ||
				!is(c.ReadOnlyRootFilesystem, true) || c.SeccompProfile.Type != "RuntimeDefault" || c.RunAsUser != nil ||
				!slices.Equal(c.Capabilities.Drop, []string{"ALL"}) || len(c.Capabilities.Add) > 0 {
				t.Errorf("%s: the container %s isn't restricted: %+v", file, name, c)
			}
		}
		for _, name := range []string{"awman", "kvm-check"} {
			c := s.container(t, name)
			mounts := slices.ContainsFunc(c.VolumeMounts, func(m struct{ Name, MountPath, SubPath string }) bool { return m.MountPath == "/dev/kvm" })
			_, asks := c.Resources.Limits["example.com/kvm"]
			if !is(c.SecurityContext.Privileged, privileged) || mounts != privileged || asks == privileged || !is(c.SecurityContext.RunAsNonRoot, true) {
				t.Errorf("%s: %s doesn't get /dev/kvm as kvm.mode says: %+v", file, name, c)
			}
			if !privileged && (!slices.Equal(c.SecurityContext.Capabilities.Drop, []string{"ALL"}) || !is(c.SecurityContext.AllowPrivilegeEscalation, false)) {
				t.Errorf("%s: %s has more rights than it needs", file, name)
			}
		}
		owners := s.container(t, "owners")
		if c := owners.SecurityContext; !slices.Equal(c.Capabilities.Add, []string{"CHOWN", "FOWNER", "DAC_OVERRIDE"}) || owners.RestartPolicy != "" || pod.InitContainers[0].Name != "owners" {
			t.Errorf("%s: the root container isn't as decided: %+v", file, owners)
		}
		var hostPaths int
		for _, v := range pod.Volumes {
			if v["hostPath"] != nil {
				hostPaths++
			}
		}
		if (hostPaths == 1) != privileged || hostPaths > 1 {
			t.Errorf("%s: the pod has %d directories or devices of the node", file, hostPaths)
		}
		// The runner sees awman's socket and an empty directory, and nothing else of awman.
		for _, m := range s.container(t, "runner").VolumeMounts {
			if m.Name == "awman-config" || m.Name == "registry-login" || m.Name == "kvm" || (m.Name == "state" && m.SubPath != "space") {
				t.Errorf("%s: the runner mounts %+v", file, m)
			}
		}
	}
}

func TestHostsPod(t *testing.T) {
	s := theSet(t, "plain.yaml")
	pod := s.Spec.Template.Spec
	image := pod.Containers[0].Image
	for _, c := range append(slices.Clone(pod.InitContainers), pod.Containers...) {
		if c.Image != image {
			t.Errorf("%s has another image than the runner", c.Name)
		}
		if c.LivenessProbe != nil || c.Ports != nil {
			t.Errorf("%s has a liveness probe or a port", c.Name)
		}
	}
	awman := s.container(t, "awman")
	if awman.RestartPolicy != "Always" || awman.StartupProbe == nil {
		t.Error("awman isn't a sidecar that the runner waits for")
	}
	if !slices.Equal(pod.SecurityContext.SupplementalGroups, []int{992}) {
		t.Errorf("the groups are %v and not that of the device", pod.SecurityContext.SupplementalGroups)
	}
	// A longer path of the socket, and awman would put it somewhere else. The limit is 108 with
	// the byte at its end.
	for _, m := range awman.VolumeMounts {
		if m.Name == "socket" && len(m.MountPath+"/api.sock") > 100 {
			t.Errorf("the path of awman's socket is too long: %s", m.MountPath)
		}
	}
	// Two pods with one volume would be two awmans in one directory.
	if claims := s.Spec.VolumeClaimTemplates; len(claims) != 1 || !slices.Equal(claims[0].Spec.AccessModes, []string{"ReadWriteOncePod"}) {
		t.Errorf("the volumes are %+v", claims)
	}
	for _, v := range pod.Volumes {
		if v["persistentVolumeClaim"] != nil || (v["name"] == "socket" && v["emptyDir"] == nil) {
			t.Errorf("a volume that another pod could have, too: %v", v)
		}
	}
	if theSet(t, "device-plugin.yaml").Spec.Replicas != nil {
		t.Error("with autoscaling, each upgrade would set the number of pods back")
	}
	if s := theSet(t, "in-cluster.yaml"); s.Spec.VolumeClaimTemplates != nil || s.Spec.Template.Spec.Affinity != nil {
		t.Error("persistence.enabled or onePerNode false changes nothing")
	}
}

// The runner with a journal holds what the agents send it, and gets the room for it,
// unless the values say how much it has.
func TestHostsRunnerMemory(t *testing.T) {
	for _, c := range []struct{ file, set, want string }{
		{"plain.yaml", "", "256Mi"},
		{"in-cluster.yaml", "", "512Mi"},
		{"in-cluster.yaml", "slots=2", "512Mi"},
		{"in-cluster.yaml", "slots=4", "768Mi"},
		{"in-cluster.yaml", "slots=8", "1280Mi"},
		{"in-cluster.yaml", "runner.resources.limits.memory=300Mi", "300Mi"},
		{"plain.yaml", "runner.resources.limits.memory=1Gi", "1Gi"},
	} {
		var args []string
		if c.set != "" {
			args = []string{"--set", c.set}
		}
		r := theSet(t, c.file, args...).container(t, "runner").Resources
		if r.Limits["memory"] != c.want || r.Requests["memory"] != "64Mi" || r.Requests["cpu"] != "100m" {
			t.Errorf("%s with %q: the runner has %+v, want a limit of %s", c.file, c.set, r, c.want)
		}
	}
}

func TestHostsSizes(t *testing.T) {
	for _, c := range []struct{ set, memory, cpu, grace string }{
		// 2*(2048+64+128)+256
		{"", "4736Mi", "2", "570"},
		{"slots=1", "2496Mi", "1", "570"},
		{"slots=8,guest.memory=4096,guest.vcpus=2", "34560Mi", "16", "570"},
		{"memory.overheadPerSlot=15,memory.cachePerSlot=0,memory.base=100", "4226Mi", "2", "570"},
		{"awman.resources.limits.memory=5Gi,awman.resources.requests.cpu=500m", "5120Mi", "500m", "570"},
		// Just the least of each.
		{"awman.resources.limits.memory=4226Mi", "4226Mi", "2", "570"},
		{"drain.timeout=0", "4736Mi", "2", "90"},
		{"drain.timeout=3600", "4736Mi", "2", "3690"},
		{"drain.timeout=60,drain.terminationGracePeriodSeconds=150", "4736Mi", "2", "150"},
		{"drain.terminationGracePeriodSeconds=900", "4736Mi", "2", "900"},
	} {
		s := theSet(t, "plain.yaml", "--set", c.set)
		r := s.container(t, "awman").Resources
		if r.Limits["memory"] != c.memory || r.Requests["memory"] != c.memory || r.Requests["cpu"] != c.cpu || r.Limits["cpu"] != nil {
			t.Errorf("with %q, awman gets %v", c.set, r)
		}
		if got := s.Spec.Template.Spec.TerminationGracePeriodSeconds; fmt.Sprint(got) != c.grace {
			t.Errorf("with %q, the grace period is %d and not %s", c.set, got, c.grace)
		}
	}
}

// What awman and the runner read has the same numbers as the pod.
func TestHostsConfig(t *testing.T) {
	s := theSet(t, "plain.yaml", "--set", "slots=3,guest.memory=1024,drain.timeout=30,network.allow={a.example.com},awman.config.agents.yolo=true")
	config := s.config("awman-config")
	var awman map[string]any
	if err := json.Unmarshal([]byte(config), &awman); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]any{
		"runtime.kind":                             "builtin",
		"runtime.builtin.memory":                   "1024MiB",
		"runtime.builtin.stateDir":                 "/state/builtin",
		"runtime.builtin.network.mode":             "allowlist",
		"runtime.builtin.network.allow":            []any{"a.example.com"},
		"runtime.builtin.network.hostPorts":        nil,
		"network":                                  nil,
		"runtime.builtin.imageSource.registry":     "registry.example.com",
		"runtime.builtin.images":                   nil,
		"runtime.builtin.builder":                  nil,
		"daemon.maxConcurrentJobs":                 3.0,
		"daemon.network":                           nil,
		"daemon.features.worker.maxConcurrentJobs": 3.0,
		"daemon.features.worker.enabled":           true,
		"daemon.features.worker.pull.enabled":      false,
		"agents.yolo":                              true,
	} {
		if got := dig(awman, path); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("awman's %s is %v and not %v", path, got, want)
		}
	}
	runner := s.config("runner-config")
	for _, line := range []string{`botcore = "http://botcore.botcore.svc:8080"`, "max_threads = 3", `finish_timeout = "30s"`, `disk_min_free = "5GiB"`} {
		if !strings.Contains(runner, line+"\n") {
			t.Errorf("the runner's file doesn't have %s:\n%s", line, runner)
		}
	}
	if s := theSet(t, "in-cluster.yaml"); fmt.Sprint(digIn(t, s.config("awman-config"), "network.hostPorts")) != "[7071]" || digIn(t, s.config("awman-config"), "runtime.builtin.network.hostPorts") != nil {
		t.Error("the journal's port isn't open for the agent")
	}
	// network.hostPorts adds to the journal's, and each port is there once.
	for file, want := range map[string]string{"plain.yaml": "[9000 9001]", "in-cluster.yaml": "[7071 9000 9001]"} {
		s := theSet(t, file, "--set", "network.hostPorts={9000,9001,7071}")
		if file == "plain.yaml" {
			s = theSet(t, file, "--set", "network.hostPorts={9000,9001}")
		}
		if got := fmt.Sprint(digIn(t, s.config("awman-config"), "network.hostPorts")); got != want {
			t.Errorf("with %s, the agent reaches the ports %s of the pod and not %s", file, got, want)
		}
	}
}

// The manifests get to where awman looks for those of aw: in its home, under the name that a
// runtime has for one.
func TestHostsManifests(t *testing.T) {
	s := theSet(t, "in-cluster.yaml", "--set", "awman.manifests.another=x")
	if got := s.config("aw-manifest-1"); s.config("aw-manifest-0") != "x" || !strings.Contains(got, "AW_JOURNAL_TOKEN") {
		t.Errorf("the pod's annotations don't have the manifests: %q", got)
	}
	var files []string
	for _, v := range s.Spec.Template.Spec.Volumes {
		if v["name"] != "awman-config" {
			continue
		}
		for _, item := range dig(v, "downwardAPI.items").([]any) {
			files = append(files, fmt.Sprint(dig(item, "path"), " ", dig(item, "fieldRef.fieldPath")))
		}
	}
	const ours = "metadata.annotations['agent-hosts.botcore.prettysmart.dev/"
	if want := []string{"config.json " + ours + "awman-config']", "manifests/another.toml " + ours + "aw-manifest-0']", "manifests/aw.toml " + ours + "aw-manifest-1']"}; !slices.Equal(files, want) {
		t.Errorf("awman's files are %q and not %q", files, want)
	}
	home := ""
	for _, e := range s.container(t, "awman").Env {
		if e.Name == "HOME" {
			home = e.Value
		}
	}
	copies := "cp /etc/awman/manifests/*.toml " + home + "/.aw/manifests/"
	if script := strings.Join(s.container(t, "prepare").Command, " "); home == "" || !strings.Contains(script, copies) {
		t.Errorf("the container prepare doesn't run %q:\n%s", copies, script)
	}
	if script := strings.Join(theSet(t, "plain.yaml").container(t, "prepare").Command, " "); strings.Contains(script, "manifests") {
		t.Errorf("without manifests, prepare looks for some:\n%s", script)
	}
}

// digIn is dig in a JSON text.
func digIn(t *testing.T, text, path string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		t.Fatal(err)
	}
	return dig(v, path)
}

func dig(v any, path string) any {
	for key := range strings.SplitSeq(path, ".") {
		m, _ := v.(map[string]any)
		v = m[key]
	}
	return v
}

// The runner itself reads the files that the chart writes for it.
func TestHostsRunnerReadsItsFile(t *testing.T) {
	if _, err := os.Stat(repo + "awman/cmd/botcore-awman"); err != nil {
		t.Skip("the runner isn't in this copy of the repository")
	}
	for _, file := range valuesOf(t, hosts) {
		s := theSet(t, filepath.Base(file))
		config := filepath.Join(t.TempDir(), "botcore-awman.toml")
		if err := os.WriteFile(config, []byte(s.config("runner-config")), 0o600); err != nil {
			t.Fatal(err)
		}
		if out := doctor(t, config); !regexp.MustCompile(`(?m)^ok +config:?`).MatchString(out) {
			t.Errorf("%s: the runner doesn't take its file: %s\n%s", file, out, s.config("runner-config"))
		}
	}
}

// The names of images are those that awman gives them.
func TestHostsImageNames(t *testing.T) {
	// From the tests of sanitize_image_name in awman, and what its rules say.
	for repo, stem := range map[string]string{
		"MeshCore": "meshcore", "my_app": "my_app", "my__app": "my__app", "my___app": "my-app", "a.b": "a.b", "a..b": "a-b",
		"a--b": "a--b", "a-_b": "a-b", "_a_": "a", "-x.": "x", "7": "7",
	} {
		s := theSet(t, "plain.yaml", "--set", "agentImages.registry=ghcr.io/acme", "--set-string", "agentImages.repositories[0]="+repo)
		images, _ := digIn(t, s.config("awman-config"), "runtime.builtin.images").(map[string]any)
		name := "awman-" + stem + "-claude:latest"
		source, _ := images[name].(map[string]any)
		if len(images) != 1 || source["reference"] != "ghcr.io/acme/"+name || source["type"] != "registry" {
			t.Errorf("for %s: %v", repo, images)
		}
	}
	// Without a path, only an image with a digest needs an entry.
	digest := "sha256:" + strings.Repeat("a", 64)
	s := theSet(t, "plain.yaml", "--set", "agentImages.repositories[0]=shop,agentImages.repositories[1].name=api,agentImages.repositories[1].digests.claude="+digest)
	images, _ := digIn(t, s.config("awman-config"), "runtime.builtin.images").(map[string]any)
	source, _ := images["awman-api-claude:latest"].(map[string]any)
	if len(images) != 1 || source["reference"] != "registry.example.com/awman-api-claude@"+digest {
		t.Errorf("with a digest: %v", images)
	}
}

func TestHostsRefused(t *testing.T) {
	cases := []struct{ what, set, says string }{
		{"no address of botcore", "botcore.url=", "botcore.url is missing"},
		{"no token", "botcore.tokenSecret.name=", "botcore.tokenSecret.name is missing: make a Secret with a runner token of botcore in the namespace agent-hosts"},
		{"no runtime", "runtimes=null", "runtimes is empty"},
		{"a runtime for any repository", "runtimes[1].name=other,runtimes[1].agent=claude", "the runtime other has no repos"},
		{"no group of the device", "kvm.gid=null", "stat -c %g /dev/kvm"},
		{"no registry", "agentImages.registry=", "agentImages.registry is missing"},
		{"no nodes of their own", "nodeSelector=null", "nodeSelector is empty"},
		{"no taint", "tolerations=null", "tolerations is empty"},
		{"a policy without botcore", "networkPolicy.botcore=null", "networkPolicy.botcore is missing"},
		{"a port of the pod without a network", "network.mode=none,network.hostPorts={9000}", "network.hostPorts has a meaning only with a network"},
		{"the port of the names", "network.hostPorts={53}", "network.hostPorts has 53"},
		{"a port that is none", "network.hostPorts={70000}", "network"},
		{"a port in awman's own configuration", "awman.config.network.hostPorts={9000}", "awman.config has network.hostPorts, which the chart sets itself: set network.hostPorts"},
		{"a port under its older name", "awman.config.runtime.builtin.network.hostPorts={9000}", "set network.hostPorts"},
		{"a port as a variable of awman", "awman.env[0].name=AWMAN_NETWORK_HOST_PORTS,awman.env[0].value=[9000]", "awman.env has AWMAN_NETWORK_HOST_PORTS"},
		{"something in the way of the ports", "awman.config.network=a", "something else than an object at network"},
		{"a journal for another agent than aw", "runtimes[0].journal=true", "only aw asks a journal"},
		{"aw without a journal", "runtimes[0].agent=aw", "has the agent aw and no journal"},
		{"a manifest without a journal", "runtimes[0].manifest=aw", "has manifest, which has a meaning only with journal: true"},
		{"effects without a journal", "runtimes[0].effects.shell=once", "has effects, which has a meaning only with journal: true"},
		{"older files without a journal", "runtimes[0].allowOlderFiles=true", "has allowOlderFiles, which has a meaning only with journal: true"},
		{"a snapshot of each call without a journal", "runtimes[0].snapshot=call", "has snapshot: call, which needs journal: true"},
		{"a manifest with the name of a file", "awman.manifests.Aw=x", "'Aw' does not match pattern"},
		{"our own agent with a name that awman has now", "awman.agents.aw=x", "aw"},
		{"too little memory", "awman.resources.limits.memory=4225Mi", "4225Mi (awman.resources.limits.memory), and 2 slots with microVMs of 2048 MiB need at least 4226Mi"},
		{"too little memory from the values", "memory.base=0,memory.cachePerSlot=0", "what the values under memory make"},
		{"too short a grace period", "drain.terminationGracePeriodSeconds=569", "is 569, but a pod may take 570 seconds to stop"},
		{"more free space than there is", "persistence.size=5Gi", "would never take a thread"},
		{"two repositories with one image", "agentImages.repositories={My.App,my.app}", "has My.App and my.app, and awman would take the image awman-my.app-AGENT for both"},
		{"the same with another character", "agentImages.repositories={a-_b,a-b}", "awman-a-b-AGENT"},
		{"a registry with a path and no repositories", "agentImages.registry=ghcr.io/acme", "has a path"},
		{"a registry that is no host", "agentImages.registry=acme", "doesn't begin with a host"},
		{"a registry with a scheme", "agentImages.registry=https://ghcr.io", "registry"},
		{"a digest for an agent that isn't there", "agentImages.repositories[0].name=a,agentImages.repositories[0].digests.codex=sha256:" + strings.Repeat("a", 64), "a digest of a for the agent codex"},
		{"half a digest", "agentImages.repositories[0].name=a,agentImages.repositories[0].digests.claude=sha256:12", "digests"},
		{"an agent that no image can be called after", "agentImages.repositories={a},runtimes[0].agent=a_-b", "the agent a_-b"},
		{"a runtime twice", "runtimes[1].name=claude,runtimes[1].agent=codex", "the name claude twice"},
		{"a runtime without an agent", "runtimes[0].agent=null", "agent"},
		{"a runtime's key as in the file", "runtimes[0].turn_timeout=2h", "turn_timeout"},
		{"a limit that is no time", "runtimes[0].turnTimeout=2 hours", "turnTimeout"},
		{"more at least than at most", "autoscaling.enabled=true,autoscaling.minReplicas=5", "autoscaling.minReplicas (5) is greater"},
		{"nothing to scale by", "autoscaling.enabled=true", "nothing to scale by"},
		{"names without the allow list", "network.mode=none,network.allow={a.example.com}", "network.allow has a meaning only"},
		{"an address in the allow list", "network.allow={10.0.0.1}", "allow"},
		{"a journal without a network", "network.mode=none,runtimes[0].journal=true", "needs a network"},
		{"another mode for the device", "kvm.mode=host", "mode"},
		{"a volume for several pods", "persistence.accessMode=ReadWriteMany", "accessMode"},
		{"a claim that is there", "persistence.existingClaim=a", "existingClaim"},
		{"an unknown value", "replicaz=3", "replicaz"},
		{"a network listener of awman", "awman.config.daemon.network.listeners.a.port=1", "awman has no network listener here"},
		{"slots in awman's file", "awman.config.daemon.maxConcurrentJobs=9", "set slots"},
		{"another runtime of awman", "awman.config.runtime.kind=docker", "it is always builtin"},
		{"another place for the state", "awman.config.runtime.builtin.stateDir=/tmp/a", "on the pod's volume"},
		{"another source of images", "awman.config.runtime.builtin.imageSource.type=archive", "set agentImages.registry"},
		{"the network in awman's file", "awman.config.runtime.builtin.network.mode=public", "set network.mode"},
		{"a larger microVM in awman's file", "awman.config.runtime.builtin.memory=9GiB", "set guest.memory"},
		{"another source of work", "awman.config.workServers.a=b", "only the runner"},
		{"something in the way", "awman.config.runtime.builtin=a", "something else than an object at runtime.builtin"},
		{"a variable that changes a size", "awman.env[0].name=AWMAN_RUNTIME_BUILTIN_MEMORY,awman.env[0].value=9GiB", "awman.env has AWMAN_RUNTIME_BUILTIN_MEMORY"},
		{"another home of awman", "awman.env[0].name=AWMAN_HOME,awman.env[0].value=/tmp", "awman.env has AWMAN_HOME"},
		{"a variable twice", "awman.env[0].name=A,awman.env[0].value=x,awman.env[1].name=A,awman.env[1].value=y", "awman.env has A twice"},
		{"the token as a variable", "runner.env[0].name=BOTCORE_TOKEN,runner.env[0].value=x", "comes from botcore.tokenSecret"},
		{"an agent with a name of awman's", "awman.agents.claude=x", "claude"},
		{"a label that finds the pods", "podLabels.app\\.kubernetes\\.io/name=x", "podLabels has app.kubernetes.io/name"},
		{"the pod's configuration as an annotation", "podAnnotations.agent-hosts\\.botcore\\.prettysmart\\.dev/awman-config=x", "keeps the pod's configuration"},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			t.Parallel()
			_, errs, err := hostsTemplate(helm4, newest, "-f", hosts+"/ci/plain.yaml", "--set", c.set)
			if err == nil {
				t.Fatalf("the chart takes %s", c.set)
			}
			if !strings.Contains(errs, c.says) {
				t.Errorf("the message doesn't say %q:\n%s", c.says, errs)
			}
		})
	}
}

// What can't work with a journal, from values that do.
func TestHostsJournalRefused(t *testing.T) {
	for _, c := range []struct{ what, set, says string }{
		{"no manifest", "runtimes[0].manifest=", "has a journal and no manifest"},
		{"a manifest that isn't there", "runtimes[0].manifest=other", "names the manifest other, which awman.manifests doesn't have"},
		{"a manifest with another address", "awman.manifests.aw=url = http://127.0.0.1:7071", "doesn't have "},
		{"a turn that stops", "runtimes[0].onInterrupt=stop", "a turn that was cut off always runs again"},
		{"older files", "runtimes[0].snapshot=turn", "older files than its stored calls left"},
		{"no network", "network.mode=none,network.allow=null", "needs a network"},
	} {
		t.Run(c.what, func(t *testing.T) {
			t.Parallel()
			_, errs, err := hostsTemplate(helm4, newest, "-f", hosts+"/ci/in-cluster.yaml", "--set", c.set)
			if err == nil {
				t.Fatalf("the chart takes %s", c.set)
			}
			if !strings.Contains(errs, c.says) {
				t.Errorf("the message doesn't say %q:\n%s", c.says, errs)
			}
		})
	}
	// Each part that a manifest needs is asked for.
	data, err := os.ReadFile(hosts + "/ci/in-cluster.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{"host.awman.internal:7071", "plain_http_host", "AW_JOURNAL_TOKEN", "history"} {
		file := filepath.Join(t.TempDir(), "values.yaml")
		if err := os.WriteFile(file, []byte(strings.ReplaceAll(string(data), part, "x")), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, errs, err := hostsTemplate(helm4, newest, "-f", file); err == nil || !strings.Contains(errs, "doesn't have "+part+":") {
			t.Errorf("a manifest without %s: %v %s", part, err, errs)
		}
	}
	hostsRender(t, helm4, newest, "-f", hosts+"/ci/in-cluster.yaml", "--set", "runtimes[0].snapshot=turn,runtimes[0].allowOlderFiles=true")
}

func TestHostsNotRefused(t *testing.T) {
	for _, set := range []string{
		"networkPolicy.enabled=false,networkPolicy.botcore=null",
		"network.mode=none",
		"kvm.gid=0",
		"agentImages.registry=localhost:5000",
		"awman.config.runtime.builtin.images.awman-a-claude:latest.type=registry",
		"persistence.accessMode=ReadWriteOnce",
		"awman.env[0].name=AWMAN_LOG,awman.env[0].value=debug",
	} {
		hostsRender(t, helm4, newest, "-f", hosts+"/ci/plain.yaml", "--set", set)
	}
}

func TestHostsKubeVersion(t *testing.T) {
	for _, helm := range []string{helm3, helm4} {
		if _, errs, err := hostsTemplate(helm, "1.32.9", "-f", hosts+"/ci/plain.yaml"); err == nil || !strings.Contains(errs, "kubeVersion") {
			t.Errorf("Kubernetes 1.32 isn't refused: %v %s", err, errs)
		}
		hostsRender(t, helm, "v1.33.1-eks-1234567", "-f", hosts+"/ci/plain.yaml")
	}
}

// A release stamps the version into the lines that tools/release/chart.mjs looks for.
func TestHostsChartFile(t *testing.T) {
	data, err := os.ReadFile(hosts + "/Chart.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{`^version: `, `^appVersion: `, `^annotations:$`} {
		if n := len(regexp.MustCompile(`(?m)`+line).FindAll(data, -1)); n != 1 {
			t.Errorf("Chart.yaml has %d lines %s", n, line)
		}
	}
}

// Both charts in one cluster, and the agent hosts more than once, don't get into each other's way.
func TestSideBySide(t *testing.T) {
	type release struct {
		chart, name, namespace string
		args                   []string
	}
	plain := []string{"-f", hosts + "/ci/plain.yaml"}
	seen := map[string]string{}
	selectors := map[string]string{}
	for _, r := range []release{
		{chart, "botcore", "botcore", []string{"-f", chart + "/ci/operator.yaml"}},
		{hosts, "agent-hosts", "agent-hosts", plain},
		{hosts, "large", "agent-hosts", plain},
		{hosts, "agent-hosts", "team-b", plain},
		// Also in one namespace, which the guide advises against.
		{hosts, "agent-hosts", "botcore", plain},
	} {
		by := r.name + " in " + r.namespace
		out, errs, err := tool(nil, helm4, append([]string{"template", r.name, r.chart, "--namespace", r.namespace, "--kube-version", newest}, r.args...)...)
		if err != nil {
			t.Fatalf("%s: %v\n%s", by, err, errs)
		}
		for _, one := range resources(t, out) {
			var o struct {
				Kind     string
				Metadata struct{ Name, Namespace string }
				Spec     struct {
					Template struct {
						Metadata struct{ Labels map[string]string }
					}
				}
			}
			if err := yaml.Unmarshal([]byte(one), &o); err != nil {
				t.Fatal(err)
			}
			if r.chart == hosts && o.Metadata.Namespace != r.namespace {
				t.Errorf("%s: %s %s is in the namespace %q", by, o.Kind, o.Metadata.Name, o.Metadata.Namespace)
			}
			id := o.Kind + " " + o.Metadata.Namespace + "/" + o.Metadata.Name
			if other, ok := seen[id]; ok {
				t.Errorf("%s and %s both have %s", other, by, id)
			}
			seen[id] = by
			if o.Kind == "StatefulSet" {
				in := o.Metadata.Namespace + " " + o.Spec.Template.Metadata.Labels["app.kubernetes.io/instance"]
				if other, ok := selectors[in]; ok {
					t.Errorf("%s and %s select the same pods", other, by)
				}
				selectors[in] = by
			}
		}
	}
}

// doctor is what "botcore-awman doctor" says with a file.
func doctor(t *testing.T, config string) string {
	t.Helper()
	cmd := exec.Command("go", "run", "./cmd/botcore-awman", "doctor", "-config", config)
	cmd.Dir = repo + "awman"
	cmd.Env = append(os.Environ(), "GOWORK=", "BOTCORE_TOKEN=x")
	out, _ := cmd.CombinedOutput()
	return string(out)
}

// The check for KVM is also told the node's address and what the NetworkPolicy closes, with
// the ranges of the values among them, and only if the policy opens public addresses.
func TestHostsNodeAddress(t *testing.T) {
	command := func(args ...string) string {
		out := hostsRender(t, helm4, newest, append([]string{"-f", hosts + "/ci/plain.yaml"}, args...)...)
		at := strings.Index(out, "command: [kvm-check")
		if at < 0 {
			t.Fatalf("no kvm-check with %v", args)
		}
		line, _, _ := strings.Cut(out[at:], "\n")
		return line
	}
	with := command("--set", "networkPolicy.public.except={203.0.113.7/32,2001:db8::/32}")
	if !strings.Contains(with, "-node-ip, $(NODE_IP)") || !strings.Contains(with, "10.0.0.0/8,") || !strings.Contains(with, ",203.0.113.7/32,") || !strings.Contains(with, ",2001:db8::/32\"") {
		t.Errorf("with a policy: %s", with)
	}
	for _, off := range []string{"networkPolicy.enabled=false", "networkPolicy.public.enabled=false"} {
		if line := command("--set", off); strings.Contains(line, "node-ip") {
			t.Errorf("with %s: %s", off, line)
		}
	}
}
