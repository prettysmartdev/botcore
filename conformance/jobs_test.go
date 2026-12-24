package conformance

import (
	"slices"
	"testing"
	"time"
)

func job(queue, kind string, data any) op { return op{"queue": queue, "kind": kind, "data": data} }

func send(queue, kind string, data any) op {
	j := job(queue, kind, data)
	j["op"] = "send"
	return j
}

// The jobs of a step are stored with its result, and those of a turn with its
// end. What fails, is cancelled or is refused sends none.
func TestConformanceJobs(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		th := w.thread("root", "script")
		data := op{"text": "héllo <&> 🌍", "n": raw("1.50"), "big": raw("9007199254740993"), "none": nil}
		first := th.run(
			send("mail", "first", 1),
			op{"op": "step", "key": "both", "effect": "pure", "jobs": []op{job("mail", "welcome", data), job("log", "", nil)}},
			// The stored result comes back, and no job with it.
			op{"op": "step", "key": "both", "effect": "pure", "jobs": []op{job("mail", "again", nil)}},
			send("mail", "last", data),
			send("log", "", nil))
		th.end(first, "done")

		failing := func(key, effect string) op {
			return op{"op": "step", "key": key, "effect": effect, "fail": "no", "catch": true, "as": key, "jobs": []op{job("mail", "lost", key)}}
		}
		th.end(th.run(failing("pure", "pure"), failing("once", "once"), send("mail", "after failures", nil)), "done")
		th.end(th.run(work("kept"), send("mail", "lost", "the turn failed"), op{"op": "fail", "fail": "no luck"}), "failed")
		cancelled := th.run(
			op{"op": "step", "key": "stored", "effect": "pure", "jobs": []op{job("mail", "stored", nil)}},
			send("mail", "lost", "the turn was cancelled"), hold("never"))
		w.awaitRun(cancelled, "never", 1)
		w.cancel(cancelled)
		th.end(cancelled, "cancelled")

		// A job that botcore can't store fails what it was added to, and the
		// other jobs are not stored either.
		for _, bad := range []op{job("", "", 1), job("zero", "", "a\x00b"), job("a\x00b", "", nil)} {
			for _, effect := range []string{"pure", "once"} {
				th.end(th.run(op{"op": "step", "key": effect, "effect": effect, "jobs": []op{job("mail", "lost", nil), bad}}), "failed")
			}
			bad["op"] = "send"
			th.end(th.run(send("mail", "lost", nil), bad), "failed")
		}
		w.check("jobs", whole)
	})
}

// jobIDs reads the ids of the jobs that a thread has in the outbox, in order.
func (th *thread) jobIDs() (out []string) {
	for _, j := range th.w.jobs(th, normaliser{w: th.w}, nil) {
		out = append(out, j.id)
	}
	return out
}

// A runner is killed around the commit that stores a job. While it is dead there
// is the job of a commit that arrived and none of one that did not, and that
// stays so: a job never gets a second id, and is never there twice.
func TestConformanceJobsKilled(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: 1500 * time.Millisecond})
	points := []struct {
		at   string
		jobs int // stored by then
	}{
		{"before CommitStep root one (turn 1, #1)", 0},
		{"after CommitStep root one (turn 1, #1)", 1},
		{"before EndTurn root (turn 1, #1)", 1},
		{"after EndTurn root (turn 1, #1)", 2},
	}
	run := func(t *testing.T, s, next sdk, at string, stored int) {
		w := d.world(t)
		a := w.start(s, "a", options{net: network{killAt: at}})
		th := w.thread("root", "script")
		turn := th.run(send("mail", "end", "bye"),
			op{"op": "step", "key": "one", "effect": "idempotent", "value": 1, "as": "one", "jobs": []op{job("mail", "step", 1)}})
		select {
		case <-a.dead:
		case <-w.ctx.Done():
			t.Fatal("the runner was never killed")
		}
		before := th.jobIDs()
		if len(before) != stored {
			t.Errorf("%d jobs were stored when the runner died, want %d", len(before), stored)
		}
		w.start(next, "b", options{})
		th.end(turn, "done")
		th.end(th.run(work("next")), "done") // whatever is still to come has come
		if after := th.jobIDs(); len(after) != 2 || !slices.Equal(after[:len(before)], before) {
			t.Errorf("the jobs were %v when the runner died and are %v now; want 2, and the first ones as they were", before, after)
		}
		w.check("jobs-killed", outcome)
	}
	eachSDK(t, func(t *testing.T, s sdk) {
		names := make([]string, len(points))
		for i, p := range points {
			names[i] = p.at
		}
		parallel(t, names, func(t *testing.T, i int) { run(t, s, s, points[i].at, points[i].jobs) })
	})
	eachPair(t, func(t *testing.T, a, b sdk) {
		run(t, a, b, points[1].at, points[1].jobs)
	})
}
