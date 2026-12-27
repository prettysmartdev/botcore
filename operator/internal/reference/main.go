// Command reference writes docs/kubernetes-resources.md from the CRDs, so that it has
// every field. `make generate` runs it.
//
// Usage: reference <directory of the CRDs>
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

const head = `<!-- Made by make generate from the comments in operator/api. Don't edit it. -->

# Resources of the operator

Every field of ` + "`Botcore`, `BotcoreToken` and `RunnerPool`" + `, all in ` + "`botcore.prettysmart.dev/v1alpha1`" + `. [The operator](kubernetes.md#the-operator) says how to use them. ` + "`kubectl explain botcore.spec`" + ` shows the same.
`

// theirs are fields of types that are Kubernetes's own, whose documentation has what is
// in them.
var theirs = map[string]string{
	"readinessProbe": "Probe", "livenessProbe": "Probe",
	"affinity": "Affinity", "tolerations": "Toleration", "topologySpreadConstraints": "TopologySpreadConstraint", "resources": "ResourceRequirements",
	"metrics": "MetricSpec", "behavior": "HorizontalPodAutoscalerBehavior", "clientsFrom": "NetworkPolicyPeer", "opsFrom": "NetworkPolicyPeer",
	"egress": "NetworkPolicyEgressRule", "conditions": "Condition", "secretKeyRef": "SecretKeySelector", "configMapKeyRef": "ConfigMapKeySelector",
}

func main() {
	out, err := write(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "reference:", err)
		os.Exit(1)
	}
	fmt.Print(out)
}

func write(dir string) (string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil || len(files) == 0 {
		return "", fmt.Errorf("no CRD in %s", dir)
	}
	var out strings.Builder
	out.WriteString(head)
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return "", err
		}
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := yaml.UnmarshalStrict(raw, crd); err != nil {
			return "", fmt.Errorf("%s: %w", f, err)
		}
		names, schema := crd.Spec.Names, crd.Spec.Versions[0].Schema.OpenAPIV3Schema
		fmt.Fprintf(&out, "\n## %s\n\n%s\n", names.Kind, strings.TrimSpace(schema.Description))
		if len(names.ShortNames) > 0 {
			fmt.Fprintf(&out, "\nShort name: `%s`.\n", strings.Join(names.ShortNames, "`, `"))
		}
		for _, part := range []string{"spec", "status"} {
			p := schema.Properties[part]
			fmt.Fprintf(&out, "\n### %s %s\n\n| Field | Type | Default | |\n|---|---|---|---|\n", names.Kind, part)
			fields(&out, "", p)
		}
	}
	return out.String(), nil
}

func fields(out *strings.Builder, path string, of apiextensionsv1.JSONSchemaProps) {
	names := make([]string, 0, len(of.Properties))
	for name := range of.Properties {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		p := of.Properties[name]
		kind := p.Type
		inner := p
		switch {
		case theirs[name] != "" && p.Type == "array":
			kind = "list of " + theirs[name]
		case theirs[name] != "":
			kind = theirs[name]
		case p.XIntOrString:
			kind = "number or text"
		case p.Type == "array":
			inner = *p.Items.Schema
			kind = "list of " + strings.Replace(inner.Type, "string", "text", 1) + "s"
		case p.Type == "object" && p.AdditionalProperties != nil:
			kind = "map of texts"
		case p.Type == "string":
			kind = "text"
		}
		if len(p.Enum) > 0 {
			var all []string
			for _, e := range p.Enum {
				all = append(all, "`"+strings.Trim(string(e.Raw), `"`)+"`")
			}
			kind = strings.Join(all, ", ")
		}
		if slices.Contains(of.Required, name) {
			kind += ", required"
		}
		fallback := ""
		if p.Default != nil && string(p.Default.Raw) != `""` && !strings.HasPrefix(string(p.Default.Raw), "{") {
			fallback = "`" + strings.Trim(string(p.Default.Raw), `"`) + "`"
		}
		text := strings.Join(strings.Fields(p.Description), " ")
		fmt.Fprintf(out, "| `%s%s` | %s | %s | %s |\n", path, name, kind, fallback, strings.ReplaceAll(text, "|", `\|`))
		if theirs[name] == "" && len(inner.Properties) > 0 {
			next := path + name + "."
			if p.Type == "array" {
				next = path + name + "[]."
			}
			fields(out, next, inner)
		}
	}
}
