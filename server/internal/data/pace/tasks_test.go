package pace

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Close waits for what runs, however it was begun, and nothing begins after it.
func TestTasksCloseWaits(t *testing.T) {
	for name, begin := range map[string]func(*Tasks, func()){
		"Go": func(tasks *Tasks, fn func()) { tasks.Go(func(ctx context.Context) { <-ctx.Done(); fn() }) },
		"Do": func(tasks *Tasks, fn func()) { go tasks.Do(fn) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tasks := NewTasks()
				var over atomic.Bool
				begin(tasks, func() { time.Sleep(time.Minute); over.Store(true) })
				synctest.Wait()
				if tasks.Ended() {
					t.Error("they have ended before the end")
				}
				tasks.Close()
				if !over.Load() || !tasks.Ended() {
					t.Error("Close didn't wait for the task")
				}
				tasks.Close()
				if tasks.Go(func(context.Context) { t.Error("a goroutine began after the end") }) || tasks.Do(func() { t.Error("a call began after the end") }) {
					t.Error("a task was let in after the end")
				}
			})
		})
	}
}
