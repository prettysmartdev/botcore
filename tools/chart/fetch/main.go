// Command fetch gets the JSON schemas that the tests of the charts compare their resources
// with, for the oldest and the newest Kubernetes that each chart is for, and puts them
// into schemas/. They come from fixed commits, without the descriptions, which are most of
// them. Run it with "make chart-schemas" after a change of this file.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
)

const (
	kubernetes = "https://raw.githubusercontent.com/yannh/kubernetes-json-schema/d1c4696e4196b30341bd6831f1eaead0585ce936/"
	others     = "https://raw.githubusercontent.com/datreeio/CRDs-catalog/949aa8790a8382b195262b7b0655f7c91989fb62/"
)

// versions are the same as in the tests: the oldest for botcore, the oldest for the agent hosts,
// and the newest.
var versions = []string{"1.30.0", "1.33.0", "1.37.0"}

var kinds = []string{
	"clusterrole-rbac-v1", "clusterrolebinding-rbac-v1", "configmap-v1", "deployment-apps-v1",
	"horizontalpodautoscaler-autoscaling-v2", "ingress-networking-v1", "job-batch-v1", "networkpolicy-networking-v1",
	"poddisruptionbudget-policy-v1", "role-rbac-v1", "rolebinding-rbac-v1", "secret-v1", "service-v1",
	"serviceaccount-v1", "statefulset-apps-v1",
}

var resources = []string{
	"cert-manager.io/certificate_v1", "gateway.networking.k8s.io/httproute_v1",
	"monitoring.coreos.com/podmonitor_v1", "monitoring.coreos.com/prometheusrule_v1",
}

func main() {
	log.SetFlags(0)
	if err := os.RemoveAll("schemas"); err != nil {
		log.Fatal(err)
	}
	for _, v := range versions {
		for _, k := range kinds {
			get(kubernetes+"v"+v+"-standalone-strict/"+k+".json", filepath.Join("schemas", "v"+v, k+".json"))
		}
	}
	for _, r := range resources {
		get(others+r+".json", filepath.Join("schemas", "others", filepath.Base(r)+".json"))
	}
}

func get(url, file string) {
	response, err := http.Get(url)
	if err != nil {
		log.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		log.Fatalf("%s: %v", url, err)
	}
	if response.StatusCode != http.StatusOK {
		log.Fatalf("%s: %s", url, response.Status)
	}
	var schema any
	if err := json.Unmarshal(body, &schema); err != nil {
		log.Fatalf("%s: %v", url, err)
	}
	strip(schema, false)
	if body, err = json.Marshal(schema); err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(file, append(body, '\n'), 0o644); err != nil {
		log.Fatal(err)
	}
	fmt.Println(file)
}

// strip removes the descriptions. named says that the keys of v are names of properties,
// one of which can be "description".
func strip(v any, named bool) {
	switch v := v.(type) {
	case map[string]any:
		if !named {
			delete(v, "description")
		}
		for k, one := range v {
			strip(one, !named && k == "properties")
		}
	case []any:
		for _, one := range v {
			strip(one, false)
		}
	}
}
