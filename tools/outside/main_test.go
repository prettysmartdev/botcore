package main

import (
	"strings"
	"testing"
)

func TestCheckMod(t *testing.T) {
	const head = "module m\n\ngo 1.26.0\n\n"
	for mod, want := range map[string]string{
		"require " + base + "proto v0.0.0-20261224172345-5f1e91fb8ebb": "",
		"require " + base + "proto v0.1.0":                             "",
		"require example.com/other v0.0.0":                             "",
		"require " + base + "proto v0.0.0":                             "doesn't exist",
		"require " + base + "proto v0.0.0-00010101000000-000000000000": "doesn't exist",
		"replace " + base + "proto => ../proto":                        "replaces",
	} {
		err := checkMod(t.TempDir(), "sdk", []byte(head+mod+"\n"))
		if (err == nil) != (want == "") || err != nil && !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v; want %q", mod, err, want)
		}
	}
}
