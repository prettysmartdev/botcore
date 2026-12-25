package await

import (
	"fmt"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

// failing is a test that records how it fails.
type failing struct {
	testing.TB
	said string
}

func (f *failing) Helper() {}

func (f *failing) Fatalf(format string, args ...any) {
	f.said = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// fails runs wait as a test, which has to fail after a minute.
func fails(t *testing.T, wait func(testing.TB)) {
	t.Helper()
	began := time.Now()
	f := &failing{TB: t}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		wait(f)
	}()
	<-ended
	if want := "waited 1m0s for the tide"; f.said != want {
		t.Errorf("the test failed with %q, want %q", f.said, want)
	}
	if took := time.Since(began); took < limit || took > limit+time.Second {
		t.Errorf("it failed after %v", took)
	}
}

func TestUntil(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		began := time.Now()
		Until(t, "nothing", func() bool { return true })
		if took := time.Since(began); took != 0 {
			t.Errorf("it waited %v for what was there", took)
		}
		Until(t, "a second", func() bool { return time.Since(began) >= time.Second })
		if took := time.Since(began); took > time.Second+pause {
			t.Errorf("it waited %v for a second", took)
		}
		fails(t, func(t testing.TB) { Until(t, "the tide", func() bool { return false }) })
	})
}

func TestGet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := make(chan int)
		time.AfterFunc(time.Second, func() { c <- 7 })
		if got := Get(t, "a number", c); got != 7 {
			t.Errorf("Get = %d, want 7", got)
		}
		fails(t, func(t testing.TB) { Get(t, "the tide", c) })
		close(c)
		if got := Get(t, "the end", c); got != 0 {
			t.Errorf("Get = %d from a closed channel", got)
		}
	})
}
