package render

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	sigsyaml "sigs.k8s.io/yaml"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
)

// The chart without the operator and the operator itself make the same installation from
// the same values. The chart renders both here: its own objects, and the Botcore that it
// would give the operator.
func TestSameAsTheChart(t *testing.T) {
	helm, chart := os.Getenv("BOTCORE_TEST_HELM"), os.Getenv("BOTCORE_TEST_CHART")
	if helm == "" {
		helm = "helm"
	}
	if chart == "" {
		chart = filepath.Join("..", "..", "..", "deploy", "chart", "botcore")
	}
	missing := ""
	if _, err := exec.LookPath(helm); err != nil {
		missing = "there is no helm. Install it, or name it in BOTCORE_TEST_HELM"
	} else if _, err := os.Stat(filepath.Join(chart, "Chart.yaml")); err != nil {
		missing = "there is no chart in " + chart
	}
	if missing != "" {
		if os.Getenv("BOTCORE_TEST_REQUIRE_HELM") == "1" {
			t.Fatal(missing)
		}
		t.Skip("NOT TESTED: " + missing)
	}

	for name, values := range map[string]string{
		"defaults": `{}`,
		"everything": `
image: {tag: "9.9.9", pullPolicy: Always, pullSecrets: [registry]}
autoscaling: {enabled: false}
replicas: 3
database: {schema: one, poolSize: 6, catchUps: 4, caSecret: {name: ca, key: root.pem}}
bus: poll
settings: {BOTCORE_LEASE_TTL: 20s}
extraEnv: [{name: MORE, value: x}, {name: KEY, valueFrom: {secretKeyRef: {name: s, key: k}}}]
tls: {existingSecret: cert}
telemetry: {endpoint: "http://collector:4318", headersSecret: {name: otel}, sampleRatio: 0.5}
service: {type: NodePort, port: 443, annotations: {a: b}}
lifecycle: {drainDelaySeconds: 7, stopTimeoutSeconds: 11}
resources: {requests: {cpu: "1", memory: 1Gi}}
podDisruptionBudget: {maxUnavailable: 50%}
networkPolicy: {clients: [{namespaceSelector: {}}]}
serviceAccount: {annotations: {role: r}}
podLabels: {team: t}
podAnnotations: {note: hello}
priorityClassName: high
nodeSelector: {disk: ssd}
tolerations: [{key: a, operator: Exists}]
affinity: {nodeAffinity: {requiredDuringSchedulingIgnoredDuringExecution: {nodeSelectorTerms: [{matchExpressions: [{key: a, operator: Exists}]}]}}}
topologySpreadConstraints: []
`,
		"scaled by more": `
autoscaling: {targetCPU: 50, minReplicas: 2, maxReplicas: 3, metrics: [{type: Pods, pods: {metric: {name: m}, target: {type: AverageValue, averageValue: "5"}}}], behavior: {scaleDown: {stabilizationWindowSeconds: 60}}}
serviceAccount: {create: false, name: mine}
podDisruptionBudget: {enabled: false}
networkPolicy: {enabled: false}
`,
		"behind a pooler": `
pooler: {enabled: true, host: db.example.com}
`,
		"with notifications": `
bus: postgres
`,
	} {
		t.Run(name, func(t *testing.T) {
			template := func(operator string) map[string]map[string]any {
				cmd := exec.Command(helm, "template", "botcore", chart, "--namespace", "ns", "--kube-version", "1.34.0", "--values", "-",
					"--set", "installationKey.existingSecret.name=key,database.existingSecret.name=db", "--set", "operator.enabled="+operator)
				var out, errs bytes.Buffer
				cmd.Stdin, cmd.Stdout, cmd.Stderr = strings.NewReader(values), &out, &errs
				if err := cmd.Run(); err != nil {
					t.Fatalf("helm: %v\n%s", err, errs.String())
				}
				all := map[string]map[string]any{}
				d := yaml.NewYAMLOrJSONDecoder(&out, 4096)
				for {
					var o map[string]any
					if d.Decode(&o) != nil {
						return all
					}
					if o != nil {
						all[o["kind"].(string)+"/"+o["metadata"].(map[string]any)["name"].(string)] = o
					}
				}
			}
			raw, _ := sigsyaml.Marshal(template("true")["Botcore/botcore"])
			b := &v1alpha1.Botcore{}
			if err := sigsyaml.UnmarshalStrict(raw, b); err != nil {
				t.Fatalf("the chart makes a Botcore that isn't one: %v", err)
			}
			theirs := template("false")

			deployment := Instances(b, 3, "", "")
			ours := map[string]any{"Deployment": deployment, "Service": Service(b), "ServiceAccount": ServiceAccount(b),
				"PodDisruptionBudget": DisruptionBudget(b), "HorizontalPodAutoscaler": Autoscaler(b), "NetworkPolicy": NetworkPolicy(b, "ns")}
			for kind, o := range ours {
				their := theirs[kind+"/botcore"]
				if o == nil || reflect.ValueOf(o).IsZero() {
					if their != nil {
						t.Errorf("only the chart makes a %s", kind)
					}
					continue
				}
				if their == nil {
					t.Errorf("only the operator makes a %s", kind)
					continue
				}
				our, err := runtime.DefaultUnstructuredConverter.ToUnstructured(o)
				if err != nil {
					t.Fatal(err)
				}
				allowed(kind, their, our)
				if a, b := plain(t, their), plain(t, our); a != b {
					t.Errorf("%s: %s", kind, difference(a, b))
				}
			}
		})
	}
}

// allowed takes away what may differ. This list is all of it.
func allowed(kind string, theirs, ours map[string]any) {
	at := func(o map[string]any, path ...string) map[string]any {
		for _, p := range path {
			o, _ = o[p].(map[string]any)
		}
		return o
	}
	for _, o := range []map[string]any{theirs, ours} {
		delete(o, "status")
		// They say who made it, and the chart knows its version.
		for _, l := range []string{"app.kubernetes.io/managed-by", "app.kubernetes.io/version", "helm.sh/chart"} {
			delete(at(o, "metadata", "labels"), l)
		}
		if kind == "Deployment" {
			// The operator's notes: how far an upgrade is, where the instances are, and which
			// database it is.
			delete(at(o, "metadata", "annotations"), StateAnnotation)
			delete(at(o, "metadata", "annotations"), AddressAnnotation)
			delete(at(o, "spec", "template", "metadata", "annotations"), DatabaseAnnotation)
		}
	}
	switch kind {
	case "Deployment":
		// With an autoscaler, the chart leaves the number out. The operator can't, because
		// it stops the instances for a migration, and keeps what the autoscaler has set.
		if _, ok := theirs["spec"].(map[string]any)["replicas"]; !ok {
			delete(at(ours, "spec"), "replicas")
		}
	case "NetworkPolicy":
		// The operator lets itself in.
		for _, rule := range at(ours, "spec")["ingress"].([]any) {
			r := rule.(map[string]any)
			from, _ := r["from"].([]any)
			var rest []any
			for _, peer := range from {
				if p, _ := json.Marshal(peer); !bytes.Contains(p, []byte(`"app.kubernetes.io/component":"operator"`)) {
					rest = append(rest, peer)
				}
				// The operator's own label, which keeps the runners of two installations apart.
				if l := at(peer.(map[string]any), "podSelector", "matchLabels"); l[componentLabel] == runner {
					delete(l, BotcoreLabel)
					delete(l, instanceLabel)
				}
			}
			if from != nil {
				r["from"] = rest
			}
		}
		for _, rule := range at(theirs, "spec")["ingress"].([]any) {
			from, _ := rule.(map[string]any)["from"].([]any)
			for _, peer := range from {
				if l := at(peer.(map[string]any), "podSelector", "matchLabels"); l[componentLabel] == runner {
					delete(l, instanceLabel)
					delete(l, nameLabel)
				}
			}
		}
	}
}

// plain is an object as sorted lines, without what is empty.
func plain(t *testing.T, o map[string]any) string {
	t.Helper()
	raw, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	out, _ := sigsyaml.Marshal(prune(v))
	return string(out)
}

func prune(v any) any {
	switch v := v.(type) {
	case map[string]any:
		for k, inner := range v {
			if inner = prune(inner); inner == nil {
				delete(v, k)
			} else {
				v[k] = inner
			}
		}
		if len(v) == 0 {
			return nil
		}
	case []any:
		for i := range v {
			if p := prune(v[i]); p != nil {
				v[i] = p
			}
		}
		if len(v) == 0 {
			return nil
		}
	}
	return v
}

func difference(a, b string) string {
	x, y := strings.Split(a, "\n"), strings.Split(b, "\n")
	for i := 0; i < min(len(x), len(y)); i++ {
		if x[i] != y[i] {
			from := max(0, i-6)
			return "the chart has\n" + strings.Join(x[from:min(len(x), i+8)], "\n") + "\nand the operator\n" + strings.Join(y[from:min(len(y), i+8)], "\n")
		}
	}
	return "one has more lines"
}
