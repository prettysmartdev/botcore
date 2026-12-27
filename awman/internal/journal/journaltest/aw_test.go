package journaltest

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
)

// EnvAw names a checkout of aw that is built. README.md has more.
const EnvAw = "BOTCORE_TEST_AW"

// aw's own tests kill agents and start them again. They hold with this
// package's service in the place of aw's example.
func TestAwsOwnTests(t *testing.T) {
	aw := os.Getenv(EnvAw)
	if aw == "" {
		t.Skip(EnvAw + " names no checkout of aw")
	}
	service := filepath.Join(aw, "target", "debug", "journal-service")
	example := service + ".example"
	// A run of this test that was killed left it there.
	if err := os.Rename(example, service); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := os.Stat(service); err != nil {
		t.Fatalf("aw's example service is not built: %v", err)
	}
	ours := service + ".botcore"
	build := exec.Command("go", "build", "-o", ours, "./cmd/journal-service")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	// It is moved and not written over, because cargo has a second name for the
	// same file.
	if err := os.Rename(service, example); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Rename(example, service); err != nil {
			t.Errorf("the example service is still at %s: %v", example, err)
		}
	}()
	if err := os.Rename(ours, service); err != nil {
		t.Fatal(err)
	}

	tests := exec.CommandContext(t.Context(), "cargo", "test", "-p", "aw", "--test", "journal")
	tests.Dir = aw
	out, err := tests.CombinedOutput()
	if err != nil {
		t.Errorf("%v\n%s", err, out)
	}
	result := regexp.MustCompile(`(?m)^test result: .*$`).Find(out)
	if result == nil {
		t.Errorf("cargo ran no tests:\n%s", out)
	}
	t.Logf("%s", result)
}
