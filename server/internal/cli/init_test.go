package cli_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The flags of the starter project name the command that writes it, and write nothing.
func TestInitNamesNew(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, args := range [][]string{{"--lang", "go"}, {"--lang=ts"}, {"--dir", "."}, {"--dir=."}, {"--force"}} {
		exit, out, errs := run(t, append([]string{"init"}, args...)...)
		if exit != 2 || out != "" || !strings.Contains(errs, `"botcore new"`) {
			t.Errorf("init %q: exit %d, stdout %q, stderr %q; want 2, nothing and botcore new", args, exit, out, errs)
		}
	}
	if left, err := os.ReadDir("."); err != nil || len(left) > 0 {
		t.Errorf("it wrote %v, %v", left, err)
	}
}

func TestNewWritesTheStarter(t *testing.T) {
	dir := t.TempDir()
	exit, out, errs := run(t, "new", "--lang", "go", "--dir", dir)
	if exit != 0 || errs != "" || !strings.Contains(out, "wrote starter/main.go\n") || !strings.Contains(out, "wrote Makefile\n") {
		t.Errorf("exit %d, stdout %q, stderr %q", exit, out, errs)
	}
	if one, apart := strings.Index(out, "  botcore dev --run .\n"), strings.Index(out, "  go run ./starter runner\n"); one < 0 || apart < one {
		t.Errorf("it doesn't lead with the one command: %q", out)
	}
	if _, err := os.Stat(filepath.Join(dir, "starter", "main.go")); err != nil {
		t.Error(err)
	}
	if exit, _, errs := run(t, "new", "--lang", "rust"); exit != 2 || !strings.Contains(errs, "botcore new --help") {
		t.Errorf("another language: exit %d, stderr %q", exit, errs)
	}
}
