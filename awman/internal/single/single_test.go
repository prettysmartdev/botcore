//go:build unix

package single

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOneAtATime(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "api.sock")
	release, err := Lock(socket)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Lock(socket); err == nil || !strings.Contains(err.Error(), "another botcore-awman") {
		t.Fatalf("a second lock gave %v", err)
	}
	// Another daemon is another lock.
	other, err := Lock(filepath.Join(t.TempDir(), "api.sock"))
	if err != nil {
		t.Fatal(err)
	}
	other()
	release()
	again, err := Lock(socket)
	if err != nil {
		t.Fatalf("after the release: %v", err)
	}
	again()
}

func TestNoLinkIsFollowed(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
	if _, err := Lock(filepath.Join(dir, "api.sock")); err == nil {
		t.Fatal("the lock was taken through a link")
	}
}

func TestNoDirectory(t *testing.T) {
	if _, err := Lock(filepath.Join(t.TempDir(), "missing", "api.sock")); err == nil {
		t.Fatal("a lock was taken where there is no directory")
	}
}
