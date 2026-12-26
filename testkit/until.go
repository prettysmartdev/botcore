//go:build unix

package testkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"testing"
	"time"
)

// Poll asks ok again and again until it reports true. False if ctx ends first.
func Poll(ctx context.Context, ok func() bool) bool {
	for !ok() {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(10 * time.Millisecond):
		}
	}
	return true
}

// Until is Poll for a test, which fails if ctx ends first. what says what it
// waited for.
func Until(ctx context.Context, t testing.TB, what string, ok func() bool) {
	t.Helper()
	if !Poll(ctx, ok) {
		t.Fatalf("timed out waiting for %s", what)
	}
}

// Retry calls fn until it succeeds, for calls that are made while a botcore is
// being killed. An error that final reports is given back at once.
func Retry[T any](ctx context.Context, fn func() (T, error), final func(error) bool) (T, error) {
	for {
		v, err := fn()
		if err == nil || final(err) {
			return v, err
		}
		select {
		case <-ctx.Done():
			return v, fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// Token returns a token that no other deployment has. name is its beginning, so
// that a reader of a log sees where it comes from.
func Token(name string) string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return name + "-" + hex.EncodeToString(b)
}
