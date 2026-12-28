// Package space watches how much space is free in a file system, so that the
// runner takes no more work when the disk of awman's clones is nearly full. awman
// can't clone, snapshot or store anything without space, and the turns that run
// already need what is left.
package space

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Every is how often the space is looked at.
const Every = 10 * time.Second

// Guard has work done only while there is enough space.
type Guard struct {
	// Path is anywhere in the file system, and Min how many bytes have to be free
	// there. With an empty Path nothing is checked.
	Path string
	Min  uint64
	// Every and Free have defaults: the constant and the function of this package.
	Every  time.Duration
	Free   func(path string) (uint64, error)
	Logger *slog.Logger
}

// ErrTooLittle is the error of Check if the space can be told and is too little.
var ErrTooLittle = errors.New("too little space is free")

// enough is how much has to be free before work goes on after it was stopped. It
// is a tenth more than Min, so that the runner doesn't stop and go on all the time.
func (g Guard) enough() uint64 { return g.Min + g.Min/10 }

func (g Guard) free() (uint64, error) {
	ask := g.Free
	if ask == nil {
		ask = Free
	}
	n, err := ask(g.Path)
	if err != nil {
		return 0, fmt.Errorf("asking how much space is free at %s: %w", g.Path, err)
	}
	return n, nil
}

// Check returns how much is free, and an error if that is too little or can't be
// told.
func (g Guard) Check() (free uint64, err error) {
	if g.Path == "" {
		return 0, nil
	}
	if free, err = g.free(); err != nil {
		return 0, err
	}
	if free < g.Min {
		return free, fmt.Errorf("%w: %s has %s, and disk_min_free is %s, so the runner takes no threads until there are %s",
			ErrTooLittle, g.Path, Size(free), Size(g.Min), Size(g.enough()))
	}
	return free, nil
}

// Run calls work with a context that ends when ctx does, or when too little space is
// left. After the latter it waits until there is enough, and calls work again. It
// returns what work returned when it ended for any other reason, or nil if ctx ended
// while it waited. It fails at once if the space can't be told at the start.
func (g Guard) Run(ctx context.Context, work func(context.Context) error) error {
	if g.Path == "" {
		return work(ctx)
	}
	free, err := g.free()
	if err != nil {
		return err
	}
	for full := free < g.Min; ; full = true {
		if full {
			g.Logger.Error("too little space is free, so the runner takes no threads", "disk_path", g.Path,
				"free", Size(free), "disk_min_free", Size(g.Min), "goes_on_with", Size(g.enough()))
			if free = g.wait(ctx); ctx.Err() != nil {
				return nil
			}
			g.Logger.Info("enough space is free again, so the runner takes threads", "disk_path", g.Path, "free", Size(free))
		}
		working, stop := context.WithCancel(ctx)
		low := make(chan uint64, 1)
		go func() {
			defer close(low)
			if n, ok := g.watch(working); ok {
				low <- n
				stop()
			}
		}()
		err := work(working)
		stop()
		n, ran := <-low
		if !ran || err != nil || ctx.Err() != nil {
			return err
		}
		free = n
	}
}

// watch looks at the space until too little is left, and returns how much, or false
// if ctx ended before.
func (g Guard) watch(ctx context.Context) (free uint64, low bool) {
	return g.until(ctx, func(n uint64) bool { return n < g.Min })
}

// wait looks at the space until there is enough again, or until ctx ends.
func (g Guard) wait(ctx context.Context) (free uint64) {
	free, _ = g.until(ctx, func(n uint64) bool { return n >= g.enough() })
	return free
}

// until asks how much is free until that is as wanted. A question without an answer
// says nothing about the space, so it changes nothing.
func (g Guard) until(ctx context.Context, wanted func(uint64) bool) (free uint64, ok bool) {
	blind := false
	for g.pause(ctx) {
		n, err := g.free()
		if err == nil && wanted(n) {
			return n, true
		}
		if err != nil && !blind {
			g.Logger.Error("can't tell how much space is free; the runner goes on asking", "error", err)
		}
		blind = err != nil
	}
	return 0, false
}

func (g Guard) pause(ctx context.Context) bool {
	every := g.Every
	if every <= 0 {
		every = Every
	}
	t := time.NewTimer(every)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Size is a number of bytes as a reader wants it.
func Size(n uint64) string {
	const units = "KMGT"
	f, unit := float64(n)/(1<<10), 0
	for f >= 1<<10 && unit < len(units)-1 {
		f, unit = f/(1<<10), unit+1
	}
	return fmt.Sprintf("%.1f %ciB", f, units[unit])
}
