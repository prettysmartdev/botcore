package v1alpha1_test

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/prettysmartdev/botcore/operator/internal/clustertest"
)

func TestMain(m *testing.M) { clustertest.Main(m) }

const botcore = `
apiVersion: botcore.prettysmart.dev/v1alpha1
kind: Botcore
metadata: {name: b}
spec:
  image: botcore:1
  installationKeySecret: {name: installation-key}
  database: {urlSecret: {name: db}}
`

const token = `
apiVersion: botcore.prettysmart.dev/v1alpha1
kind: BotcoreToken
metadata: {name: t}
spec:
  botcore: {name: b}
  kind: runner
  runtimes: [support]
  tenants: [acme]
`

const pool = `
apiVersion: botcore.prettysmart.dev/v1alpha1
kind: RunnerPool
metadata: {name: p}
spec:
  botcore: {name: b}
  image: runner:1
  runtimes: [support]
  tenants: [acme]
`

// merge puts a patch over a resource. A null takes a field away.
func merge(t *testing.T, base, patch string) *unstructured.Unstructured {
	t.Helper()
	var b, p map[string]any
	if err := yaml.Unmarshal([]byte(base), &b); err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal([]byte(patch), &p); err != nil {
		t.Fatal(err)
	}
	var into func(b, p map[string]any)
	into = func(b, p map[string]any) {
		for k, v := range p {
			inner, ok := v.(map[string]any)
			old, was := b[k].(map[string]any)
			switch {
			case v == nil:
				delete(b, k)
			case ok && was:
				into(old, inner)
			default:
				b[k] = v
			}
		}
	}
	into(b, p)
	return &unstructured.Unstructured{Object: b}
}

func TestWhatIsRefused(t *testing.T) {
	c := clustertest.Get(t)
	ns := c.Namespace(t)
	for name, tt := range map[string]struct{ base, patch, want string }{
		"botcore":                 {botcore, `{}`, ""},
		"name too long":           {botcore, `{metadata: {name: ` + strings.Repeat("a", 44) + `}}`, "at most 43"},
		"name with a dot":         {botcore, `{metadata: {name: a.b}}`, "at most 43"},
		"no image":                {botcore, `{spec: {image: null}}`, "image"},
		"no database":             {botcore, `{spec: {database: null}}`, "database"},
		"no installation key":     {botcore, `{spec: {installationKeySecret: null}}`, "installationKeySecret"},
		"key without a Secret":    {botcore, `{spec: {installationKeySecret: {name: null, key: a}}}`, "installationKeySecret.name"},
		"another key in a Secret": {botcore, `{metadata: {name: k}, spec: {installationKeySecret: {name: a, key: b}}}`, ""},
		"key as a variable":       {botcore, `{spec: {env: [{name: BOTCORE_INSTALLATION_KEY, value: x}]}}`, "another field sets"},
		"another file of the key": {botcore, `{spec: {env: [{name: BOTCORE_INSTALLATION_KEY_FILE, value: x}]}}`, "another field sets"},
		"replicas and scaling":    {botcore, `{spec: {replicas: 1, autoscaling: {maxReplicas: 3}}}`, "not both"},
		"min over max":            {botcore, `{spec: {autoscaling: {minReplicas: 4, maxReplicas: 3}}}`, "minReplicas"},
		"default min over max":    {botcore, `{spec: {autoscaling: {maxReplicas: 1}}}`, "minReplicas"},
		"nothing to scale by":     {botcore, `{spec: {autoscaling: {maxReplicas: 3, targetCPUUtilizationPercentage: 0}}}`, "nothing to scale by"},
		"nats bus":                {botcore, `{metadata: {name: nats}, spec: {bus: nats}}`, ""},
		"memory bus":              {botcore, `{spec: {bus: memory}}`, "bus"},
		"an env of ours":          {botcore, `{spec: {env: [{name: BOTCORE_LISTEN, value: x}]}}`, "another field sets"},
		"address on the bus":      {botcore, `{spec: {env: [{name: BOTCORE_BUS_ADVERTISE, value: x}]}}`, "another field sets"},
		"address of the pod":      {botcore, `{spec: {env: [{name: POD_IP, value: x}]}}`, "another field sets"},
		"env":                     {botcore, `{spec: {env: [{name: BOTCORE_LEASE_TTL, value: 10s}]}}`, ""},
		"env and telemetry":       {botcore, `{spec: {telemetry: {endpoint: "http://c:4318"}, env: [{name: OTEL_EXPORTER_OTLP_ENDPOINT, value: x}]}}`, "another field sets"},
		"env and headers":         {botcore, `{spec: {telemetry: {endpoint: "http://c:4318", headersSecret: {name: h}}, env: [{name: OTEL_EXPORTER_OTLP_HEADERS, value: x}]}}`, "another field sets"},
		"env and certificate":     {botcore, `{spec: {database: {caSecret: {name: ca}}, env: [{name: PGSSLROOTCERT, value: x}]}}`, "another field sets"},
		"env alone":               {botcore, `{spec: {telemetry: {endpoint: "http://c:4318"}, env: [{name: OTEL_EXPORTER_OTLP_HEADERS, value: x}, {name: PGSSLROOTCERT, value: x}]}}`, ""},
		"env twice":               {botcore, `{spec: {env: [{name: A, value: x}, {name: A, value: y}]}}`, "Duplicate"},
		"value and valueFrom":     {botcore, `{spec: {env: [{name: A, value: x, valueFrom: {secretKeyRef: {name: s, key: k}}}]}}`, "not both"},
		"valueFrom of nothing":    {botcore, `{spec: {env: [{name: A, valueFrom: {}}]}}`, "secretKeyRef or configMapKeyRef"},
		"schema":                  {botcore, `{spec: {database: {schema: one}}}`, ""},
		"schema with options":     {botcore, `{spec: {database: {schema: "a -c x=y"}}}`, "schema"},
		"schema and pooler":       {botcore, `{spec: {database: {schema: one, directURLSecret: {name: db, key: direct}}}}`, "search_path"},
		"telemetry without a URL": {botcore, `{spec: {telemetry: {endpoint: collector}}}`, "endpoint"},

		"runner token":            {token, `{}`, ""},
		"runner without runtimes": {token, `{spec: {runtimes: null}}`, "needs runtimes"},
		"runner without tenants":  {token, `{spec: {tenants: null}}`, "needs runtimes and tenants"},
		"runner with a scope":     {token, `{spec: {scope: acme}}`, "no other kind has them"},
		"service token":           {token, `{metadata: {name: s}, spec: {kind: service, runtimes: null, tenants: null, scope: acme/eng, verbs: [read]}}`, ""},
		"service without verbs":   {token, `{spec: {kind: service, runtimes: null, tenants: null, scope: acme}}`, "needs scope and verbs"},
		"service with tenants":    {token, `{spec: {kind: service, runtimes: null, tenants: [a], scope: acme, verbs: [read]}}`, "no other kind has runtimes"},
		"unknown verb":            {token, `{spec: {kind: service, runtimes: null, tenants: null, scope: acme, verbs: [rule]}}`, "verbs"},
		"admin token":             {token, `{metadata: {name: a}, spec: {kind: admin, runtimes: null, tenants: null}}`, ""},
		"admin with runtimes":     {token, `{spec: {kind: admin}}`, "no other kind has runtimes"},
		"unknown kind":            {token, `{spec: {kind: root}}`, "kind"},
		"overlap below 0":         {token, `{spec: {overlap: -1s}}`, "overlap"},
		"overlap of nonsense":     {token, `{spec: {overlap: soon}}`, "overlap"},

		"pool":                   {pool, `{}`, ""},
		"pool to zero":           {pool, `{metadata: {name: z}, spec: {scaling: {min: 0}}}`, ""},
		"pool min over max":      {pool, `{spec: {scaling: {min: 11}}}`, "min must not be greater"},
		"HPA to zero":            {pool, `{spec: {scaling: {mode: HPA, min: 0}}}`, "can't scale to zero"},
		"KEDA without a source":  {pool, `{spec: {scaling: {mode: KEDA}}}`, "needs keda"},
		"KEDA":                   {pool, `{metadata: {name: k}, spec: {scaling: {mode: KEDA, keda: {prometheusURL: "http://p:9090"}}}}`, ""},
		"no runtimes":            {pool, `{spec: {runtimes: []}}`, "runtimes"},
		"pool without tenants":   {pool, `{spec: {tenants: null}}`, "tenants"},
		"pool with probes":       {pool, `{metadata: {name: pr}, spec: {minReadySeconds: 0, readinessProbe: {httpGet: {port: 8000}}, livenessProbe: {exec: {command: [a]}}}}`, ""},
		"ready for ages":         {pool, `{spec: {minReadySeconds: 301}}`, "minReadySeconds"},
		"no slots":               {pool, `{spec: {slots: 0}}`, "slots"},
		"an env of ours in pool": {pool, `{spec: {env: [{name: BOTCORE_TOKEN, value: x}]}}`, "come from other fields"},
	} {
		t.Run(name, func(t *testing.T) {
			u := merge(t, tt.base, tt.patch)
			u.SetNamespace(ns)
			err := c.Client.Create(t.Context(), u, client.DryRunAll)
			switch {
			case tt.want == "" && err != nil:
				t.Errorf("refused: %v", err)
			case tt.want != "" && err == nil:
				t.Errorf("it was taken, but should be refused with %q", tt.want)
			case tt.want != "" && !strings.Contains(err.Error(), tt.want):
				t.Errorf("refused with %v, want %q in it", err, tt.want)
			}
		})
	}
}

func TestWhatCannotBeChanged(t *testing.T) {
	c := clustertest.Get(t)
	ns := c.Namespace(t)
	for name, tt := range map[string]struct{ base, patch, want string }{
		"botcore of a token":    {token, `{spec: {botcore: {name: other}}}`, "botcore can't be changed"},
		"kind of a token":       {token, `{spec: {kind: admin, runtimes: null, tenants: null}}`, "kind can't be changed"},
		"secret of a token":     {token, `{spec: {secretName: other}}`, "secretName can't be changed"},
		"runtimes of a token":   {token, `{spec: {runtimes: [a, b]}}`, ""},
		"rotation of a token":   {token, `{spec: {rotation: now}}`, ""},
		"botcore of a pool":     {pool, `{spec: {botcore: {name: other}}}`, "botcore can't be changed"},
		"image of an installed": {botcore, `{spec: {image: "botcore:2"}}`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			u := merge(t, tt.base, `{}`)
			u.SetNamespace(ns)
			u.SetName("x" + u.GetName())
			if err := c.Client.Create(t.Context(), u); client.IgnoreAlreadyExists(err) != nil {
				t.Fatal(err)
			}
			if err := c.Client.Get(t.Context(), client.ObjectKeyFromObject(u), u); err != nil {
				t.Fatal(err)
			}
			var patch map[string]any
			if err := yaml.Unmarshal([]byte(tt.patch), &patch); err != nil {
				t.Fatal(err)
			}
			raw, _ := yaml.Marshal(patch)
			raw, _ = yaml.YAMLToJSON(raw)
			err := c.Client.Patch(t.Context(), u, client.RawPatch("application/merge-patch+json", raw), client.DryRunAll)
			switch {
			case tt.want == "" && err != nil:
				t.Errorf("refused: %v", err)
			case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
				t.Errorf("got %v, want %q in it", err, tt.want)
			}
		})
	}
}
