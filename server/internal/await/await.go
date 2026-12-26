// Package await is for tests that wait for something. A test that waits for less
// time than this fails on a slow machine, and one that passes never waits longer
// than it has to.
package await

import (
	"testing"
	"time"
)

const (
	// limit is far more than anything here takes. It only ends a test that would
	// hang.
	limit = time.Minute
	pause = 5 * time.Millisecond
)

// Until asks ok again and again until it reports true. After a minute the test
// fails, and what says what it waited for. ok runs on the test's goroutine, so it
// may end the test itself.
func Until(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(limit); !ok(); time.Sleep(pause) {
		if time.Now().After(deadline) {
			t.Fatalf("waited %v for %s", limit, what)
		}
	}
}

// Get returns the next value from c. After a minute without one the test fails, and
// what says what it waited for. A channel that is closed gives the zero value at
// once.
func Get[T any](t testing.TB, what string, c <-chan T) T {
	t.Helper()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case v := <-c:
		return v
	case <-timer.C:
		t.Fatalf("waited %v for %s", limit, what)
		panic("unreachable")
	}
}
