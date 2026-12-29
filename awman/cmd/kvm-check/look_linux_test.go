package main

import (
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// What the system says, for what each has.
func TestLook(t *testing.T) {
	f := look(filepath.Join(t.TempDir(), "kvm"))
	if !errors.Is(f.statErr, fs.ErrNotExist) {
		t.Errorf("a missing device: %v", f.statErr)
	}
	if len(f.groups) == 0 {
		t.Error("the process is in no group")
	}
	if f = look(t.TempDir()); f.statErr != nil || f.openErr != nil || !f.info.IsDir() {
		t.Errorf("a directory: %+v", f)
	}
	// A device that isn't KVM.
	if f = look("/dev/null"); f.openErr != nil || !errors.Is(f.versionErr, syscall.ENOTTY) {
		t.Errorf("/dev/null: %v, %v", f.openErr, f.versionErr)
	}
	if _, err := judge(f, -1); err == nil || !strings.Contains(err.Error(), "as KVM does") {
		t.Errorf("/dev/null: %v", err)
	}
}
