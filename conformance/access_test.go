package conformance

import (
	"encoding/json"
	"strconv"
	"testing"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// leaseOf is the lease under which a runner holds a thread, as the runner has it.
func (r *runner) leaseOf(id string) *botcorev1.Lease {
	r.w.t.Helper()
	rows := r.w.d.query(r.w.ctx, "CAST(epoch AS text) FROM threads", "id", id, "")
	if len(rows) != 1 {
		r.w.t.Fatalf("there is no thread %s", id)
	}
	epoch, err := strconv.ParseInt(rows[0][0], 10, 64)
	if err != nil {
		r.w.t.Fatal(err)
	}
	return &botcorev1.Lease{ThreadId: id, Epoch: epoch, RunnerId: r.w.runtime(r.id)}
}

// A runner with a token of its own reads the thread that it holds, the parent
// and the children, and no other thread, though its token would let it run that.
// Its turns start children on the runtimes that the token names, or lists with
// --spawn. For any other, the runtime gets an error that it can handle, and
// keeps its turn and its thread.
func TestConformanceRunnerToken(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		script, other := w.runtime("script"), w.runtime("other")
		a := w.start(s, "a", options{token: d.newToken(t, "runner", "--runtime", script, "--tenant", "acme")})

		elsewhere := func(o op) op {
			c := op{"op": "spawn", "key": "elsewhere", "runtime": "other", "script": []op{work("far")}}
			for k, v := range o {
				c[k] = v
			}
			return c
		}
		stranger, root := w.thread("stranger", "script"), w.thread("root", "script")
		stranger.end(stranger.run(work("mine")), "done")
		turn := root.run(
			op{"op": "history", "as": "log"},
			elsewhere(op{"catch": true, "as": "refused"}),
			spawn("kid", op{"op": "history", "as": "log"}, hold("kid")),
			hold("root"),
			join(),
		)
		w.awaitRun(turn, "root", 1)
		kid := w.awaitRun("", "kid", 1).Thread

		// The SDKs have no call for another thread's log, so the suite makes the
		// runner's: with its token and under the leases that it has now.
		runners := apiOf(d.url, protocolVersion, a.token)
		read := func(thread string, l *botcorev1.Lease) error {
			_, err := call(w.ctx, runners.ListEvents, &botcorev1.ListEventsRequest{ThreadId: thread, Lease: l})
			return err
		}
		rootLease, kidLease := a.leaseOf(root.id), a.leaseOf(kid)
		for name, got := range map[string]error{
			"its thread": read(root.id, rootLease), "the child": read(kid, rootLease),
			"the child's own": read(kid, kidLease), "the parent": read(root.id, kidLease),
		} {
			if got != nil {
				t.Errorf("reading %s: %v", name, got)
			}
		}
		stale := a.leaseOf(root.id)
		stale.Epoch++
		for _, tc := range []struct {
			name string
			got  error
			want botcorev1.ErrorCode
		}{
			{"another thread of the runtime and the tenant", read(stranger.id, rootLease), botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND},
			{"its thread without a lease", read(root.id, nil), botcorev1.ErrorCode_ERROR_CODE_DENIED},
			{"its thread under another epoch", read(root.id, stale), botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST},
		} {
			if tc.got == nil || codeOf(tc.got) != tc.want {
				t.Errorf("reading %s: %v; want %v", tc.name, tc.got, tc.want)
			}
		}
		// The join must find the child finished: a turn that parked would read its
		// history once more, which is longer then.
		w.open("kid")
		w.until("the child to end", func() bool {
			return d.query(w.ctx, "status FROM turns", "thread_id", kid, "")[0][0] == "done"
		})
		w.open("root")
		var got struct {
			Refused struct{ Error string }
		}
		if err := json.Unmarshal(root.end(turn, "done").Result, &got); err != nil || got.Refused.Error != "denied" {
			t.Errorf("the refused spawn gave the script %q, %v; want denied", got.Refused.Error, err)
		}
		// Not caught, it ends the turn, and the thread goes on.
		root.end(root.run(elsewhere(nil)), "failed")
		root.end(root.run(work("after")), "done")
		a.terminate()

		// The same script under a token that lists the runtime.
		b := w.start(s, "b", options{token: d.newToken(t, "runner", "--runtime", script, "--tenant", "acme", "--spawn", other)})
		c := w.start(s, "c", options{token: d.newToken(t, "runner", "--runtime", other, "--tenant", "acme"),
			runtimes: []runtimeSpec{{Kind: "script", Name: "other", Capabilities: allCaps}}})
		root.end(root.run(elsewhere(nil), join()), "done")
		b.terminate()
		c.terminate()
		// Whether the last join parks depends on how fast the child is.
		w.check("runner-token", outcome)
	})
}
