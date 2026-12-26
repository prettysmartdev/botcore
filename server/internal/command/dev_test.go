package command

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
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
	if err := d.Open(func(config.Config) error { return locked }); !errors.Is(err, database.ErrLocked) || strings.Count(err.Error(), "close it") != 1 {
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

// The port of the last run is only a wish: if it can't be had, for whatever reason,
// another one is looked for. One that somebody asked for is not.
func TestDevGivesUpTheLastPort(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	prepared := func(port int) *Dev {
		t.Helper()
		d, err := NewDev(DevOptions{Dir: dir, Port: port}, func(string) string { return "" }, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Prepare(t.Context()); err != nil {
			t.Fatal(err)
		}
		return d
	}
	const low = "127.0.0.1:81"
	d := prepared(0)
	if _, err := d.Serving(low); err != nil {
		t.Fatal(err)
	}
	d.Close()
	forbidden := CantListen(low, &net.OpError{Op: "listen", Err: os.ErrPermission})
	var tried []string
	open := func(cfg config.Config) error {
		if tried = append(tried, cfg.Listen); cfg.Listen == low {
			return forbidden
		}
		return nil
	}
	d = prepared(0)
	if err := d.Open(open); err != nil || len(tried) != 2 || tried[0] != low {
		t.Errorf("tried %v: %v", tried, err)
	}
	d.Close()
	d = prepared(81)
	defer d.Close()
	if tried = nil; !errors.Is(d.Open(open), os.ErrPermission) || len(tried) != 1 {
		t.Errorf("with --port, tried %v", tried)
	}
}
