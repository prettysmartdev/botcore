package main

import (
	"os"
	"strings"
	"testing"
)

func TestReferenceHasEveryField(t *testing.T) {
	want, err := write("../../config/crd")
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile("../../../docs/kubernetes-resources.md")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Error("docs/kubernetes-resources.md isn't what the CRDs say. Run make generate-operator")
	}
	for _, row := range strings.Split(want, "\n") {
		if strings.HasPrefix(row, "| `") && strings.HasSuffix(row, "|  |") {
			t.Errorf("a field has no comment: %s", row)
		}
	}
}
