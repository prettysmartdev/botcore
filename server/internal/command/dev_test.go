package command

import (
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/database"
)

// Each project has a port of its own, so that one doesn't take that of another which
// has stopped for a moment.
func TestDevPorts(t *testing.T) {
	every := portsFor("/home/a/project", 0)
	if len(every) != portsOf || slices.Min(every) != firstPort || slices.Max(every) != firstPort+portsOf-1 || len(slices.Compact(slices.Sorted(slices.Values(every)))) != portsOf {
		t.Errorf("the ports are %v", every)
	}
	for i := range every[1:] {
		if next := every[i+1]; next != every[i]+1 && (next != firstPort || every[i] != firstPort+portsOf-1) {
			t.Errorf("after %d comes %d", every[i], next)
		}
	}
	if again := portsFor("/home/a/project", 0); !slices.Equal(again, every) {
		t.Errorf("the next time they are %v", again)
	}
	last := portsFor("/home/a/project", 9999)
	if last[0] != 9999 || !slices.Equal(last[1:], every) {
		t.Errorf("after a run at 9999 they are %v", last)
	}
	if last = portsFor("/home/a/project", every[3]); last[0] != every[3] || len(last) != portsOf || last[1] != every[0] {
		t.Errorf("after a run at %d they are %v", every[3], last)
	}
	usual := map[int]int{}
	for i := range 1000 {
		usual[portsFor(fmt.Sprintf("/home/a/project%d", i), 0)[0]]++
	}
	if len(usual) < portsOf*9/10 {
		t.Errorf("1000 projects begin at only %d ports", len(usual))
	}
}

// What is wrong is said once, and what to do about it too.
func TestDevAdvisesOnce(t *testing.T) {
	d, err := NewDev(DevOptions{Dir: filepath.Join(t.TempDir(), "dev")}, func(string) string { return "" }, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Prepare(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	locked := withFix(fmt.Errorf("can't open the file: %w", database.ErrLocked))
	if err := d.Open(func(Config) error { return locked }); !errors.Is(err, database.ErrLocked) || strings.Count(err.Error(), "close it") != 1 {
		t.Errorf("Open says %v", err)
	}
}

// Whoever reads where the files are can be in another directory.
func TestDevNamesWholePaths(t *testing.T) {
	t.Chdir(t.TempDir())
	d, err := NewDev(DevOptions{Dir: "mine"}, func(string) string { return "" }, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Prepare(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	info, err := d.Serving("127.0.0.1:8080")
	if err != nil || !filepath.IsAbs(info.Database) || !filepath.IsAbs(info.EnvFile) || filepath.Dir(info.Database) != filepath.Dir(info.EnvFile) {
		t.Errorf("the files are %q and %q, %v", info.Database, info.EnvFile, err)
	}
}
