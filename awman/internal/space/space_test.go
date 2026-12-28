package space

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// disk is a file system whose free space a test sets.
type disk struct {
	mu   sync.Mutex
	free uint64
	err  error
	log  bytes.Buffer
}

func (d *disk) set(free uint64, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.free, d.err = free, err
}

func (d *disk) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.log.Write(p)
}

func (d *disk) said(text string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return strings.Count(d.log.String(), text)
}

func (d *disk) guard(least uint64) Guard {
	return Guard{Path: "/clones", Min: least, Every: time.Millisecond, Logger: slog.New(slog.NewTextHandler(d, nil)),
		Free: func(string) (uint64, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			return d.free, d.err
		}}
}

// recv waits for a value, but not for ever.
func recv[T any](t *testing.T, what string, c <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-c:
	case <-time.After(10 * time.Second):
		t.Fatalf("waited too long for %s", what)
	}
	return v
}

const (
	stops  = "too little space is free, so the runner takes no threads"
	goesOn = "enough space is free again, so the runner takes threads"
)

func TestWorkStopsAndGoesOn(t *testing.T) {
	const gib = 1 << 30
	d := &disk{free: 20 * gib}
	ctx, cancel := context.WithCancel(t.Context())
	began, ended, returned := make(chan bool), make(chan bool), make(chan error, 1)
	go func() {
		returned <- d.guard(10*gib).Run(ctx, func(ctx context.Context) error {
			began <- true
			<-ctx.Done()
			ended <- true
			return nil
		})
	}()
	recv(t, "the work", began)
	d.set(10*gib, nil) // just enough
	time.Sleep(20 * time.Millisecond)
	// Not to know isn't to have too little.
	d.set(0, errors.New("the disk is asleep"))
	time.Sleep(20 * time.Millisecond)
	select {
	case <-ended:
		t.Fatal("the work ended with enough space")
	default:
	}

	d.set(10*gib-1, nil)
	recv(t, "the work to end", ended)
	// A little more than the limit isn't enough yet.
	for d.said(stops) == 0 {
		time.Sleep(time.Millisecond)
	}
	d.set(10*gib+gib/2, nil)
	time.Sleep(20 * time.Millisecond)
	select {
	case <-began:
		t.Fatal("the work goes on without a margin")
	default:
	}
	d.set(11*gib, nil)
	recv(t, "the work to go on", began)

	cancel()
	recv(t, "the work to end", ended)
	if err := recv(t, "Run", returned); err != nil {
		t.Errorf("Run returned %v", err)
	}
	if a, b, c := d.said(stops), d.said(goesOn), d.said("the disk is asleep"); a != 1 || b != 1 || c != 1 {
		t.Errorf("the log says %d times that it stops, %d times that it goes on and %d times that it can't tell, want once each:\n%s", a, b, c, &d.log)
	}
	if d.said(`free="10.0 GiB" disk_min_free="10.0 GiB" goes_on_with="11.0 GiB"`) != 1 {
		t.Errorf("the log doesn't have the numbers:\n%s", &d.log)
	}
}

func TestTooLittleAtTheStart(t *testing.T) {
	d := &disk{free: 5}
	ctx, cancel := context.WithCancel(t.Context())
	returned := make(chan error, 1)
	go func() {
		returned <- d.guard(10).Run(ctx, func(context.Context) error { t.Error("the work began"); return nil })
	}()
	for d.said(stops) == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := recv(t, "Run", returned); err != nil {
		t.Errorf("Run returned %v", err)
	}
}

func TestWorkEndsByItself(t *testing.T) {
	broken := errors.New("botcore refused the runner")
	d := &disk{free: 20}
	for _, g := range []Guard{d.guard(10), {}} {
		if err := g.Run(t.Context(), func(context.Context) error { return broken }); err != broken {
			t.Errorf("Run returned %v", err)
		}
		if err := g.Run(t.Context(), func(context.Context) error { return nil }); err != nil {
			t.Errorf("Run returned %v", err)
		}
	}
	d.set(0, broken)
	if err := d.guard(10).Run(t.Context(), func(context.Context) error { t.Error("the work began"); return nil }); !errors.Is(err, broken) {
		t.Errorf("Run returned %v for a path that can't be asked about", err)
	}
}

func TestCheck(t *testing.T) {
	d := &disk{free: 1 << 30}
	if free, err := d.guard(1 << 30).Check(); err != nil || free != 1<<30 {
		t.Errorf("got %d, %v", free, err)
	}
	if _, err := d.guard(5 << 30).Check(); err == nil || !strings.Contains(err.Error(), "too little space is free: /clones has 1.0 GiB, and disk_min_free is 5.0 GiB, so the runner takes no threads until there are 5.5 GiB") {
		t.Errorf("got %v", err)
	}
	if _, err := (Guard{}).Check(); err != nil {
		t.Errorf("got %v without a path", err)
	}
}

func TestFree(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("there is no answer on this system")
	}
	if n, err := Free(t.TempDir()); err != nil || n == 0 {
		t.Errorf("got %d, %v", n, err)
	}
	if _, err := Free(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Error("a path that isn't there has free space")
	}
}

func TestSizes(t *testing.T) {
	for n, want := range map[uint64]string{0: "0.0 KiB", 500 << 20: "500.0 MiB", 5 << 30: "5.0 GiB", 3 << 40: "3.0 TiB", 5000 << 40: "5000.0 TiB"} {
		if got := Size(n); got != want {
			t.Errorf("%d is %q, want %q", n, got, want)
		}
	}
}
