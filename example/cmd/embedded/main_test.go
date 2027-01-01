package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The first start makes the key, and later ones read the same.
func TestInstallationKey(t *testing.T) {
	file := filepath.Join(t.TempDir(), "botcore.db.key")
	first, err := installationKey(file)
	if err != nil {
		t.Fatal(err)
	}
	again, err := installationKey(file)
	if err != nil || first.IsZero() || again.Reveal() != first.Reveal() {
		t.Errorf("the second start has another key, or none: %v", err)
	}
	if info, err := os.Stat(file); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("the file is %v, %v; want mode 0600", info, err)
	}
	if left, _ := filepath.Glob(file + ".*"); len(left) != 0 {
		t.Errorf("%v is left", left)
	}

	// A broken file is an error. A new key wouldn't fit the database.
	if err := os.WriteFile(file, []byte(first.Reveal()[:20]), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := installationKey(file); err == nil || !strings.Contains(err.Error(), file) {
		t.Errorf("with a part of a key: %v; want an error that names the file", err)
	}
}
