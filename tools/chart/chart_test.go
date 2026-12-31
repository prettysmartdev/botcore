// Package chart checks the charts in deploy/chart: what they make of the values in ci/, whether
// Kubernetes would take that, and what they refuse. "make chart" runs it. This file is for
// botcore, and agenthosts_test.go for botcore-agent-hosts.
package chart

import (
	"bytes"
	"encoding/json"
	"flag"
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
	repo  = "../../"
	chart = repo + "deploy/chart/botcore"
	helm4 = "helm.sh/helm/v4/cmd/helm"
	helm3 = "helm.sh/helm/v3/cmd/helm"
	// oldest is what kubeVersion in Chart.yaml says. Both have their schemas in schemas/.
	oldest, newest = "1.30.0", "1.37.0"
)

var update = flag.Bool("update", false, "write what the chart makes to ci/golden")

// tool runs one of the tools of go.mod.
func tool(stdin []byte, name string, args ...string) (stdout, stderr string, err error) {
	cmd := exec.Command("go", append([]string{"tool", name}, args...)...)
	cmd.Env = append(os.Environ(), "GOWORK=off")
	var out, errs bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(stdin), &out, &errs
	err = cmd.Run()
	return out.String(), errs.String(), err
}

func template(helm, version string, args ...string) (string, string, error) {
	return tool(nil, helm, append([]string{"template", "botcore", chart, "--namespace", "botcore", "--kube-version", version}, args...)...)
}

func render(t *testing.T, helm, version string, args ...string) string {
	t.Helper()
	out, errs, err := template(helm, version, args...)
	if err != nil {
		t.Fatalf("helm template %s: %v\n%s", strings.Join(args, " "), err, errs)
	}
	return out
}

// values are the files in ci/ and examples/ that the chart is tried with.
func values(t *testing.T) []string {
	t.Helper()
	return valuesOf(t, chart)
}

func valuesOf(t *testing.T, chart string) []string {
	t.Helper()
	ci, err := filepath.Glob(chart + "/ci/*.yaml")
	if err != nil || len(ci) == 0 {
		t.Fatalf("no values in ci/ (%v)", err)
	}
	return ci
}

// Helm 3 and Helm 4 make the same of the values in ci/, which is in ci/golden, so that a
// change of the chart shows in a review.
func TestGolden(t *testing.T) { golden(t, chart, render) }

func golden(t *testing.T, chart string, render func(*testing.T, string, string, ...string) string) {
	for _, file := range valuesOf(t, chart) {
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()
			golden := filepath.Join(chart, "ci/golden", filepath.Base(file))
			got := render(t, helm4, newest, "-f", file)
			if *update {
				if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatal(err)
			}
			if got != string(want) {
				t.Errorf("the chart makes something else than %s; see the difference with \"make chart-golden\" and git diff", golden)
			}
			if three := resources(t, render(t, helm3, newest, "-f", file)); !slices.Equal(three, resources(t, got)) {
				t.Error("Helm 3 makes something else than Helm 4")
			}
		})
	}
}

func TestGoldenAreAll(t *testing.T) {
	for _, chart := range []string{chart, hosts} {
		made, _ := filepath.Glob(chart + "/ci/golden/*.yaml")
		if len(made) != len(valuesOf(t, chart)) {
			t.Errorf("%s/ci/golden has %d files for %d in ci/", chart, len(made), len(valuesOf(t, chart)))
		}
	}
}

var separator = regexp.MustCompile(`(?m)^---$`)

// resources are the resources of a manifest as JSON, in an order of their own.
func resources(t *testing.T, manifest string) (out []string) {
	t.Helper()
	for _, one := range separator.Split(manifest, -1) {
		j, err := yaml.YAMLToJSONStrict([]byte(one))
		if err != nil {
			t.Fatalf("%v in\n%s", err, one)
		}
		if string(j) != "null" {
			out = append(out, string(j))
		}
	}
	slices.Sort(out)
	return out
}

// Kubernetes takes all of it: every resource has a schema, and no field that isn't in it.
func TestResourcesAreValid(t *testing.T) {
	ours := botcoreSchemas(t)
	files := append(values(t), chart+"/examples/values-in-cluster.yaml", chart+"/examples/values-managed.yaml", chart+"/examples/values-pooler.yaml")
	for _, version := range []string{oldest, newest} {
		var all strings.Builder
		for _, file := range files {
			all.WriteString(render(t, helm4, version, "-f", file) + "\n---\n")
		}
		// Too long for a golden file.
		all.WriteString(render(t, helm4, version, "-f", chart+"/ci/plain.yaml", "--set", "metrics.dashboard.enabled=true") + "\n---\n")
		for _, file := range []string{"postgres.yaml", "runner.yaml", "runnerpool.yaml"} {
			example, err := os.ReadFile(filepath.Join(chart, "examples", file))
			if err != nil {
				t.Fatal(err)
			}
			all.WriteString(string(example) + "\n---\n")
		}
		out, errs, err := kubeconform(all.String(), version, ours)
		if err != nil || !strings.Contains(out, "Skipped: 0") {
			t.Errorf("on Kubernetes %s: %v\n%s%s", version, err, out, errs)
		}
	}
	// Whether the check would notice.
	wrong := strings.Replace(render(t, helm4, newest, "-f", chart+"/ci/operator.yaml"), "poolSize:", "poolsize:", 1)
	if _, _, err := kubeconform(wrong, newest, ours); err == nil {
		t.Error("a Botcore with a wrong field passes the check")
	}
}

func kubeconform(manifest, version, ours string) (string, string, error) {
	return tool([]byte(manifest), "github.com/yannh/kubeconform/cmd/kubeconform", "-strict", "-summary", "-kubernetes-version", version,
		"-schema-location", "schemas/{{.NormalizedKubernetesVersion}}/{{.ResourceKind}}{{.KindSuffix}}.json",
		"-schema-location", "schemas/others/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json",
		"-schema-location", ours+"/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json", "-")
}

// botcoreSchemas makes JSON schemas of the definitions in crds/, in a new directory. A
// definition lets unknown fields pass, because the cluster drops them; here they are wrong.
func botcoreSchemas(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	files, _ := filepath.Glob(chart + "/crds/*.yaml")
	if len(files) == 0 {
		t.Fatal("no definitions in crds/")
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var crd struct {
			Spec struct {
				Names    struct{ Kind string }
				Versions []struct {
					Name   string
					Schema struct {
						OpenAPIV3Schema map[string]any `json:"openAPIV3Schema"`
					}
				}
			}
		}
		if err := yaml.Unmarshal(data, &crd); err != nil {
			t.Fatal(err)
		}
		for _, v := range crd.Spec.Versions {
			closed(v.Schema.OpenAPIV3Schema)
			schema, err := json.Marshal(v.Schema.OpenAPIV3Schema)
			if err != nil {
				t.Fatal(err)
			}
			name := strings.ToLower(crd.Spec.Names.Kind) + "_" + v.Name + ".json"
			if err := os.WriteFile(filepath.Join(dir, name), schema, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	return dir
}

func closed(schema any) {
	switch s := schema.(type) {
	case map[string]any:
		if s["x-kubernetes-int-or-string"] == true {
			s["type"] = []string{"integer", "string"}
			delete(s, "anyOf")
		}
		properties, ok := s["properties"].(map[string]any)
		if ok && s["additionalProperties"] == nil && s["x-kubernetes-preserve-unknown-fields"] == nil {
			s["additionalProperties"] = false
		}
		for _, p := range properties {
			closed(p)
		}
		closed(s["items"])
		closed(s["additionalProperties"])
	}
}

func TestLint(t *testing.T) {
	for _, chart := range []string{chart, hosts} {
		for _, file := range valuesOf(t, chart) {
			if out, errs, err := tool(nil, helm4, "lint", "--strict", "--kube-version", newest, chart, "-f", file); err != nil {
				t.Errorf("%s: %v\n%s%s", file, err, out, errs)
			}
		}
	}
}

// The policies let the pooler and the migration get to Postgres where the pooler has it.
func TestPortOfTheDatabase(t *testing.T) {
	ports := func(args ...string) map[string][]int {
		out := map[string][]int{}
		for _, r := range resources(t, render(t, helm4, newest, append([]string{"-f", chart + "/ci/plain-pooler.yaml"}, args...)...)) {
			var p struct {
				Kind     string
				Metadata struct{ Name string }
				Spec     struct {
					Egress []struct{ Ports []struct{ Port any } }
				}
			}
			if err := json.Unmarshal([]byte(r), &p); err != nil {
				t.Fatal(err)
			}
			if p.Kind != "NetworkPolicy" {
				continue
			}
			for _, rule := range p.Spec.Egress {
				for _, port := range rule.Ports {
					if n, ok := port.Port.(float64); ok && n != 53 {
						out[p.Metadata.Name] = append(out[p.Metadata.Name], int(n))
					}
				}
			}
		}
		return out
	}
	for _, c := range []struct {
		args []string
		want []int
	}{
		{nil, []int{5432}},
		{[]string{"--set", "pooler.port=6543"}, []int{5432, 6543}},
		{[]string{"--set", "pooler.port=6543,networkPolicy.databasePorts={6543}"}, []int{6543}},
	} {
		got := ports(c.args...)
		for name, want := range map[string][]int{"botcore-pooler": c.want, "botcore-migrate": c.want, "botcore-egress": append(slices.Clone(c.want), 6432, 6222)} {
			if !slices.Equal(got[name], want) {
				t.Errorf("with %v, %s lets pods get to %v and not to %v", c.args, name, got[name], want)
			}
		}
	}
}

// Only the pods of botcore get the installation key, as a file that they can't write. No
// variable has it, because those of a pod are easier to come by than its files.
func TestInstallationKey(t *testing.T) {
	type pod struct {
		Containers []struct {
			Env          []map[string]any
			EnvFrom      []any
			VolumeMounts []struct {
				Name, MountPath string
				ReadOnly        bool
			}
		}
		InitContainers []any
		Volumes        []struct {
			Name   string
			Secret struct {
				SecretName  string
				DefaultMode int
				Items       []struct{ Key, Path string }
			}
		}
	}
	workloads := map[string]pod{}
	manifest := render(t, helm4, newest, "-f", chart+"/ci/plain-pooler.yaml", "--set", "installationKey.existingSecret.name=the-key,installationKey.existingSecret.key=text")
	for _, r := range resources(t, manifest) {
		var o struct {
			Kind     string
			Metadata struct{ Name string }
			Spec     struct{ Template struct{ Spec pod } }
		}
		if err := json.Unmarshal([]byte(r), &o); err != nil {
			t.Fatal(err)
		}
		if len(o.Spec.Template.Spec.Containers) > 0 {
			workloads[o.Kind+"/"+o.Metadata.Name] = o.Spec.Template.Spec
		} else if strings.Contains(r, "the-key") {
			t.Errorf("%s/%s names the Secret of the key", o.Kind, o.Metadata.Name)
		}
	}
	if len(workloads) != 3 {
		t.Fatalf("botcore, the migration and the pooler are expected, and there are %d", len(workloads))
	}
	for name, p := range workloads {
		if name != "Deployment/botcore" {
			if raw, _ := json.Marshal(p); strings.Contains(string(raw), "the-key") || strings.Contains(string(raw), "INSTALLATION_KEY") {
				t.Errorf("%s gets the installation key: %s", name, raw)
			}
			continue
		}
		c := p.Containers[0]
		file := ""
		for _, e := range c.Env {
			if e["name"] == "BOTCORE_INSTALLATION_KEY_FILE" {
				file, _ = e["value"].(string)
			} else if raw, _ := json.Marshal(e); strings.Contains(string(raw), "the-key") || e["name"] == "BOTCORE_INSTALLATION_KEY" {
				t.Errorf("a variable has the key: %s", raw)
			}
		}
		if file != "/etc/botcore/installation-key/key" || len(c.EnvFrom) != 0 {
			t.Errorf("botcore reads its key from %q", file)
		}
		mounted := false
		for _, m := range c.VolumeMounts {
			if m.MountPath == filepath.Dir(file) {
				mounted = m.ReadOnly && m.Name == "installation-key"
			}
		}
		if !mounted {
			t.Errorf("the key isn't mounted read-only: %+v", c.VolumeMounts)
		}
		for _, v := range p.Volumes {
			if s := v.Secret; v.Name == "installation-key" && (s.SecretName != "the-key" || s.DefaultMode != 0o440 || len(s.Items) != 1 || s.Items[0].Key != "text" || s.Items[0].Path != "key") {
				t.Errorf("the volume of the key is %+v", v)
			}
		}
	}
}

// A tag can have characters at its ends that a label can't.
func TestVersionLabel(t *testing.T) {
	for tag, want := range map[string]string{"1.2_": "1.2", "_a.-": "a", "7": "7", strings.Repeat("a", 62) + "._b": strings.Repeat("a", 62), "1.2.3-rc.1": "1.2.3-rc.1"} {
		out := render(t, helm4, newest, "-f", chart+"/ci/plain.yaml", "--set-string", "image.tag="+tag)
		if !strings.Contains(out, "app.kubernetes.io/version: \""+want+"\"\n") {
			t.Errorf("the tag %s doesn't make the label %s", tag, want)
		}
	}
}

// The chart says no to values that it can't use, and what is wrong with them.
func TestRefused(t *testing.T) {
	cases := []struct {
		what, set, says string
	}{
		{"no database", "database.existingSecret.name=", "make a Secret with the URL"},
		{"no installation key", "installationKey.existingSecret.name=", "\"kubectl -n botcore create secret generic botcore-installation-key --from-file=key=FILE\""},
		{"no installation key, without the operator", "operator.enabled=false,installationKey.existingSecret.name=", "\"botcore init\" makes both. In a script, run \"botcore key create --output FILE\""},
		{"the installation key as a value", "installationKey.value=bck_1_A", "value"},
		{"the installation key as a variable", "extraEnv[0].name=BOTCORE_INSTALLATION_KEY,extraEnv[0].value=x", "extraEnv"},
		{"another file for the installation key", "extraEnv[0].name=BOTCORE_INSTALLATION_KEY_FILE,extraEnv[0].value=x", "extraEnv"},
		{"the installation key in the settings", "settings.BOTCORE_INSTALLATION_KEY_FILE=x", "BOTCORE_INSTALLATION_KEY_FILE"},
		{"an unknown value", "replicaz=3", "replicaz"},
		{"an unknown value further down", "database.url=postgres://a:b@c/d", "url"},
		{"a word for a number", "replicas=many", "replicas"},
		{"a number for a word", "database.schema=7", "schema"},
		{"a bus that there isn't", "bus=kafka", "bus"},
		{"an unknown setting", "settings.BOTCORE_WORKER=3", "BOTCORE_WORKER"},
		{"a setting that another value has", "settings.BOTCORE_LISTEN=:1", "BOTCORE_LISTEN"},
		{"a variable that another value has", "extraEnv[0].name=BOTCORE_DATABASE_URL,extraEnv[0].value=x", "extraEnv"},
		{"the address on the bus", "extraEnv[0].name=BOTCORE_BUS_ADVERTISE,extraEnv[0].value=x", "extraEnv"},
		{"the address of the pod", "extraEnv[0].name=POD_IP,extraEnv[0].value=x", "extraEnv"},
		{"a variable that telemetry has", "telemetry.endpoint=http://c:4318,extraEnv[0].name=OTEL_EXPORTER_OTLP_ENDPOINT,extraEnv[0].value=x", "extraEnv has OTEL_EXPORTER_OTLP_ENDPOINT"},
		{"the headers of telemetry", "telemetry.endpoint=http://c:4318,telemetry.headersSecret.name=a,telemetry.headersSecret.key=b,extraEnv[0].name=OTEL_EXPORTER_OTLP_HEADERS,extraEnv[0].value=x", "extraEnv has OTEL_EXPORTER_OTLP_HEADERS"},
		{"a variable of another value of telemetry", "telemetry.endpoint=http://c:4318,telemetry.traces=false,extraEnv[0].name=OTEL_TRACES_EXPORTER,extraEnv[0].value=x", "extraEnv has OTEL_TRACES_EXPORTER"},
		{"a variable that settings has", "settings.BOTCORE_WORKERS=3,extraEnv[0].name=BOTCORE_WORKERS,extraEnv[0].value=x", "extraEnv has BOTCORE_WORKERS"},
		{"a variable twice", "extraEnv[0].name=A,extraEnv[0].value=x,extraEnv[1].name=A,extraEnv[1].value=y", "extraEnv has A,"},
		{"a label that finds the pods", "podLabels.app\\.kubernetes\\.io/name=x", "podLabels has app.kubernetes.io/name"},
		{"half a digest", "image.digest=sha256:12", "digest"},
		// 9 at most, 1 more, 1 that stops: 11 pods with 8+4+1. And 2+5.
		{"too many pods", "autoscaling.maxReplicas=9", "but database.maxConnections is 100"},
		{"too many pods, without autoscaling", "autoscaling.enabled=false,replicas=6", "are 104. With 2 for migrations and the command line, and 5 that are reserved (database.reservedConnections), that is 111"},
		{"too many pods with notifications, which take two connections each", "bus=postgres,autoscaling.enabled=false,replicas=5", "are 105. With 2 for migrations and the command line, and 5 that are reserved (database.reservedConnections), that is 112"},
		{"a pool that is too large", "database.poolSize=20", "database.poolSize is 20"},
		{"more at least than at most", "autoscaling.minReplicas=5", "autoscaling.minReplicas (5) is greater"},
		{"nothing to scale by", "autoscaling.targetCPU=null", "nothing to scale by"},
		{"a grace period that is too short", "operator.enabled=false,lifecycle.terminationGracePeriodSeconds=20", "may take 25 seconds to stop"},
		{"no way to replace a pod", "operator.enabled=false,lifecycle.maxSurge=0", "no pod could ever be replaced"},
		{"a rolling update of its own with the operator", "lifecycle.maxSurge=2", "with the operator"},
		{"a pooler without a database", "pooler.enabled=true", "pooler.host"},
		{"notifications through a pooler that can't", "pooler.enabled=true,pooler.host=db,bus=postgres", "a session of its own"},
		{"a pooler whose sessions are too few", "pooler.enabled=true,pooler.host=db,pooler.mode=session", "pooler.poolSize is 20"},
		{"poolers that are too many", "pooler.enabled=true,pooler.host=db,pooler.replicas=4", "6 pods of the pooler (pooler.replicas is 4"},
		{"a schema through a pooler", "pooler.enabled=true,pooler.host=db,database.schema=a", "ALTER ROLE"},
		{"two certificates", "certificate.enabled=true,certificate.issuerRef.name=a,tls.existingSecret=b", "makes a Secret of its own"},
		{"a certificate from nobody", "certificate.enabled=true", "issuerRef.name"},
		{"a route without a gateway", "httpRoute.enabled=true", "parentRefs"},
		{"an operator that looks elsewhere", "operator.watchNamespaces={team-a}", "doesn't have botcore, the namespace of this release"},
		{"an ingress without a host", "ingress.enabled=true", "ingress.hosts"},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			t.Parallel()
			_, errs, err := template(helm4, newest, "--set", "installationKey.existingSecret.name=key,database.existingSecret.name=db", "--set", c.set)
			if err == nil {
				t.Fatalf("the chart takes %s", c.set)
			}
			if !strings.Contains(errs, c.says) {
				t.Errorf("the message doesn't say %q:\n%s", c.says, errs)
			}
		})
	}
}

// What looks like the cases above, and is right.
func TestNotRefused(t *testing.T) {
	for _, set := range []string{
		"extraEnv[0].name=OTEL_EXPORTER_OTLP_ENDPOINT,extraEnv[0].value=x",
		"telemetry.endpoint=http://c:4318,extraEnv[0].name=OTEL_EXPORTER_OTLP_HEADERS,extraEnv[0].value=x",
		"podLabels.app=x",
		"autoscaling.enabled=false,replicas=5",
		"pooler.enabled=true,pooler.host=db,bus=nats",
		"operator.watchNamespaces={team-a,botcore}",
		"operator.watchNamespaces={*}",
		"operator.watchNamespaces={team-a},operator.install=false",
		"operator.watchNamespaces={team-a},operator.enabled=false",
	} {
		render(t, helm4, newest, "--set", "installationKey.existingSecret.name=key,database.existingSecret.name=db", "--set", set)
	}
}

func TestKubeVersion(t *testing.T) {
	for _, helm := range []string{helm3, helm4} {
		if _, errs, err := template(helm, "1.29.9", "-f", chart+"/ci/plain.yaml"); err == nil || !strings.Contains(errs, "kubeVersion") {
			t.Errorf("Kubernetes 1.29 isn't refused: %v %s", err, errs)
		}
		// As the services of cloud providers write theirs.
		render(t, helm, "v1.30.1-eks-1234567", "-f", chart+"/ci/plain.yaml")
	}
}

// What the chart has from elsewhere in the repository, because a chart can only read its
// own files. "make chart-copy" brings it up to date.
func TestCopies(t *testing.T) {
	copies := map[string]string{
		"files/alerts.yaml":    "deploy/observability/alerts.yaml",
		"files/dashboard.json": "deploy/observability/dashboard.json",
	}
	// contract: operator/config, which "make generate-operator" makes. The operator may not
	// be in this copy of the repository.
	if _, err := os.Stat(repo + "operator/config"); err == nil {
		copies["files/operator-role.yaml"] = "operator/config/rbac/role.yaml"
		theirs, _ := filepath.Glob(repo + "operator/config/crd/*.yaml")
		ours, _ := filepath.Glob(chart + "/crds/*.yaml")
		if len(theirs) == 0 || len(theirs) != len(ours) {
			t.Errorf("operator/config/crd has %d definitions and crds/ %d", len(theirs), len(ours))
		}
		for _, file := range theirs {
			copies["crds/"+filepath.Base(file)] = "operator/config/crd/" + filepath.Base(file)
		}
	}
	for to, from := range copies {
		want, err := os.ReadFile(repo + from)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(filepath.Join(chart, to)); err != nil || !bytes.Equal(got, want) {
			t.Errorf("deploy/chart/botcore/%s isn't %s (%v); run make chart-copy", to, from, err)
		}
	}
}

// ownSettings are those that the chart sets from other values.
var ownSettings = []string{"BOTCORE_BUS", "BOTCORE_BUS_ADVERTISE", "BOTCORE_BUS_LISTEN", "BOTCORE_CATCH_UPS", "BOTCORE_DATABASE_URL", "BOTCORE_DB_POOL_SIZE", "BOTCORE_DRAIN_DELAY",
	"BOTCORE_INSTALLATION_KEY", "BOTCORE_INSTALLATION_KEY_FILE", "BOTCORE_LISTEN", "BOTCORE_METRICS_TENANT_LABELS", "BOTCORE_OPS_LISTEN", "BOTCORE_STOP_TIMEOUT", "BOTCORE_TLS_CERT", "BOTCORE_TLS_KEY",
	"BOTCORE_WAIT",  // --wait in the pod's command
	"BOTCORE_TOKEN"} // a secret, so it belongs in extraEnv

// The schema knows the settings that botcore has, no more and no fewer.
func TestSettings(t *testing.T) {
	cmd := exec.Command("go", "run", "./cmd/botcore", "serve", "--help")
	cmd.Dir = repo + "server"
	cmd.Env = append(os.Environ(), "GOWORK=")
	help, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	// "--workers, BOTCORE_WORKERS" or a line that begins with the variable. Others only
	// talk of one.
	var has []string
	for _, m := range regexp.MustCompile(`(?m)^\s+(?:--\S+,?\s+|\(\S*\s*)(BOTCORE_[A-Z_]+)`).FindAllSubmatch(help, -1) {
		has = append(has, string(m[1]))
	}
	data, err := os.ReadFile(chart + "/values.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Properties struct {
			Settings struct{ Properties map[string]any }
		}
	}
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}
	knows := slices.Clone(ownSettings)
	for name := range schema.Properties.Settings.Properties {
		knows = append(knows, name)
	}
	slices.Sort(has)
	slices.Sort(knows)
	if !slices.Equal(has, knows) {
		t.Errorf("botcore has the settings\n%s\nand the chart\n%s", strings.Join(has, "\n"), strings.Join(knows, "\n"))
	}
}

// Each value is in the schema, and has a row in README.md with its default.
func TestReadme(t *testing.T) { readme(t, chart) }

func readme(t *testing.T, chart string) {
	readme, err := os.ReadFile(chart + "/README.md")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(chart + "/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var all map[string]any
	if err := yaml.Unmarshal(data, &all); err != nil {
		t.Fatal(err)
	}
	var want []string
	var walk func(path string, v any)
	walk = func(path string, v any) {
		if m, ok := v.(map[string]any); ok && len(m) > 0 {
			for k, one := range m {
				walk(strings.TrimPrefix(path+"."+k, "."), one)
			}
			return
		}
		j, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, "| `"+path+"` | `"+string(j)+"` |")
	}
	walk("", all)
	rows := regexp.MustCompile("(?m)^\\| `[a-zA-Z._]+` \\| `[^`]*` \\|").FindAllString(string(readme), -1)
	for _, w := range want {
		if !slices.Contains(rows, w) {
			t.Errorf("README.md has no row that begins with %s", w)
		}
	}
	for _, r := range rows {
		if !slices.Contains(want, r) {
			t.Errorf("README.md has a row for something else than a value or its default: %s", r)
		}
	}
}
