package daemontest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// ask sends a request that the client of package daemon has no way to make.
func ask(t *testing.T, d *Daemon, method, path, key string, body any) (int, map[string]any) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, "http://awman/v1"+path, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	h := http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", d.Socket())
	}}}
	res, err := h.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, out
}

func leaseOf(owner string, epoch uint64) daemon.Lease {
	return daemon.Lease{Owner: owner, Epoch: epoch, TTL: time.Minute}
}

// owned makes a session with a lease of owner "a" and epoch 5.
func owned(t *testing.T, c daemon.API) string {
	t.Helper()
	l := leaseOf("a", 5)
	s, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{
		Repo: "https://example.com/app.git", Branch: "b", Push: true, SnapshotKey: "k", Lease: &l,
	})
	if err != nil || s.Epoch != 5 || s.LeaseState != daemon.LeaseHeld {
		t.Fatalf("the session is %+v, %v", s, err)
	}
	return s.ID
}

func under(session, prompt string, epoch uint64) daemon.NewCommand {
	return daemon.NewCommand{Session: session, Agent: "claude", Profile: "p", Prompt: prompt, Epoch: epoch}
}

func wantCode(t *testing.T, what string, err error, want string) {
	t.Helper()
	if err == nil && want == "" {
		return
	}
	if got := daemon.Code(err); got != want || err == nil {
		t.Errorf("%s: %v, want the code %q", what, err, want)
	}
}

// Every pair of a last lease and a claim.
func TestClaim(t *testing.T) {
	type claim struct {
		owner string
		epoch uint64
		want  string // the refusal, or empty
	}
	for name, tc := range map[string]struct {
		last   func(d *Daemon, c daemon.API) string
		claims []claim
	}{
		"none": {func(_ *Daemon, c daemon.API) string { return newSession(t, c) }, []claim{{"a", 1, ""}}},
		"held": {func(_ *Daemon, c daemon.API) string { return owned(t, c) }, []claim{
			{"a", 4, daemon.LeaseLost}, {"b", 5, daemon.LeaseLost}, {"a", 5, ""}, {"b", 6, ""}, {"a", 5, daemon.LeaseLost}, {"b", 6, ""},
		}},
		"expired": {func(d *Daemon, c daemon.API) string { s := owned(t, c); d.ExpireLease(s); return s }, []claim{
			{"a", 5, daemon.LeaseLost}, {"b", 5, daemon.LeaseLost}, {"a", 6, ""},
		}},
		"released": {func(_ *Daemon, c daemon.API) string {
			s := owned(t, c)
			if err := c.Release(t.Context(), s, 5); err != nil {
				t.Fatal(err)
			}
			return s
		}, []claim{{"a", 5, daemon.LeaseLost}, {"a", 6, ""}}},
	} {
		t.Run(name, func(t *testing.T) {
			d := Start(t)
			c := d.Client()
			s := tc.last(d, c)
			for _, l := range tc.claims {
				held, err := c.Claim(t.Context(), s, leaseOf(l.owner, l.epoch))
				wantCode(t, fmt.Sprintf("%s claims with %d", l.owner, l.epoch), err, l.want)
				if err == nil && time.Until(held.Expires) < 50*time.Second {
					t.Errorf("the lease runs out at %v", held.Expires)
				}
			}
		})
	}
	t.Run("a session that isn't there", func(t *testing.T) {
		d := Start(t)
		c := d.Client()
		_, err := c.Claim(t.Context(), "ses_none", leaseOf("a", 1))
		wantCode(t, "unknown", err, daemon.SessionNotFound)
		s := owned(t, c)
		if err := c.CloseSession(t.Context(), s, 5); err != nil {
			t.Fatal(err)
		}
		_, err = c.Claim(t.Context(), s, leaseOf("a", 6))
		wantCode(t, "closed", err, daemon.SessionNotFound)
	})
}

func TestLeaseOutOfRange(t *testing.T) {
	d := Start(t)
	s := newSession(t, d.Client())
	for name, l := range map[string]map[string]any{
		"no owner":       {"owner": "", "epoch": 1, "ttl_ms": 5000},
		"a long owner":   {"owner": strings.Repeat("x", 201), "epoch": 1, "ttl_ms": 5000},
		"a control char": {"owner": "a\nb", "epoch": 1, "ttl_ms": 5000},
		"epoch":          {"owner": "a", "epoch": 1 << 53, "ttl_ms": 5000},
		"negative epoch": {"owner": "a", "epoch": -1, "ttl_ms": 5000},
		"short":          {"owner": "a", "epoch": 1, "ttl_ms": 1999},
		"long":           {"owner": "a", "epoch": 1, "ttl_ms": 600001},
	} {
		if status, out := ask(t, d, "PUT", "/worker/sessions/"+s+"/lease", "", l); status != 400 || out["code"] != "invalid_request" {
			t.Errorf("%s: %d, %v", name, status, out)
		}
	}
	if status, _ := ask(t, d, "PUT", "/worker/sessions/"+s+"/lease", "", map[string]any{"owner": "a", "epoch": 0, "ttl_ms": 2000}); status != 200 {
		t.Errorf("the lowest values: %d", status)
	}
}

// What changes a session names the epoch of its live lease.
func TestEpochIsNeeded(t *testing.T) {
	d := Start(t)
	c := d.Client()
	requests := func(session string, epoch uint64) map[string]error {
		out := map[string]error{}
		_, out["submit"] = c.Submit(t.Context(), newID("key"), under(session, "x", epoch))
		_, out["close a profile"] = c.CloseProfile(t.Context(), newID("key"), session, "claude", "p", epoch)
		out["close"] = c.CloseSession(t.Context(), session, epoch)
		return out
	}
	free, held := newSession(t, c), owned(t, c)
	for what, err := range requests(free, 1) {
		wantCode(t, what+" with an epoch and no lease", err, daemon.LeaseLost)
	}
	for what, err := range requests(held, daemon.NoLease) {
		wantCode(t, what+" without the epoch", err, daemon.LeaseRequired)
	}
	for _, epoch := range []uint64{4, 6} {
		for what, err := range requests(held, epoch) {
			wantCode(t, what+" with another epoch", err, daemon.LeaseLost)
		}
		_, err := c.TakeSnapshot(t.Context(), held, daemon.TakeSnapshot{Epoch: epoch})
		wantCode(t, "a snapshot with another epoch", err, daemon.LeaseLost)
	}
	if n := len(d.Commands()); n != 0 {
		t.Errorf("awman took %d commands", n)
	}
	if _, err := c.TakeSnapshot(t.Context(), held, daemon.TakeSnapshot{Epoch: 5}); err != nil {
		t.Error(err)
	}
	d.ExpireLease(held)
	for what, err := range requests(held, 5) {
		wantCode(t, what+" after the lease", err, daemon.LeaseLost)
	}
	for what, err := range requests(held, daemon.NoLease) {
		wantCode(t, what+" after the lease and without its epoch", err, daemon.LeaseRequired)
	}
	_, err := c.TakeSnapshot(t.Context(), held, daemon.TakeSnapshot{Epoch: 5})
	wantCode(t, "a snapshot after the lease", err, daemon.LeaseLost)
	// A session whose lease was given up has no owner.
	if _, err := c.Claim(t.Context(), held, leaseOf("a", 6)); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(t.Context(), held, 6); err != nil {
		t.Fatal(err)
	}
	for what, err := range requests(held, daemon.NoLease) {
		wantCode(t, what+" after the release", err, "")
	}
}

func TestRelease(t *testing.T) {
	d := Start(t)
	c := d.Client()
	s := owned(t, c)
	if status, out := ask(t, d, "DELETE", "/worker/sessions/"+s+"/lease", "", nil); status != 409 || out["code"] != daemon.LeaseRequired {
		t.Errorf("without an epoch: %d, %v", status, out)
	}
	wantCode(t, "another epoch", c.Release(t.Context(), s, 6), daemon.LeaseLost)
	for range 2 {
		wantCode(t, "the lease", c.Release(t.Context(), s, 5), "")
	}
	if got := d.Sessions()[0]; got.LeaseState != daemon.LeaseFreed || got.Epoch != 5 {
		t.Errorf("the session is %+v", got)
	}
	other := owned(t, c)
	d.ExpireLease(other)
	wantCode(t, "one that ran out", c.Release(t.Context(), other, 5), daemon.LeaseLost)
	wantCode(t, "no session", c.Release(t.Context(), "ses_none", 5), daemon.SessionNotFound)
}

// However a lease ends, what ran under it is killed and what waited never starts.
func TestLeaseEnds(t *testing.T) {
	for code, end := range map[string]func(d *Daemon, c daemon.API, s string) error{
		daemon.LeaseReleased: func(_ *Daemon, c daemon.API, s string) error { return c.Release(t.Context(), s, 5) },
		daemon.LeaseLost: func(_ *Daemon, c daemon.API, s string) error {
			_, err := c.Claim(t.Context(), s, leaseOf("b", 6))
			return err
		},
		daemon.LeaseExpired: func(d *Daemon, c daemon.API, s string) error {
			// By its own time, after the last renewal.
			d.ShortestLease(time.Millisecond)
			_, err := c.Claim(t.Context(), s, daemon.Lease{Owner: "a", Epoch: 5, TTL: 20 * time.Millisecond})
			return err
		},
	} {
		t.Run(code, func(t *testing.T) {
			d := Start(t)
			c := d.Client()
			d.Agent(hold(nil))
			d.SlowCancel(time.Hour) // the end of a lease doesn't wait for that
			s := owned(t, c)
			var ids []string
			for _, prompt := range []string{"runs", "waits"} {
				cmd, err := c.Submit(t.Context(), prompt, under(s, prompt, 5))
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, cmd.ID)
			}
			wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
			// A cancel that is under way does not hide why the command ended.
			if err := c.Cancel(t.Context(), ids[0]); err != nil {
				t.Fatal(err)
			}
			d.HoldSnapshots(true)
			snap, err := c.TakeSnapshot(t.Context(), s, daemon.TakeSnapshot{Epoch: 5})
			if err != nil || snap.State != daemon.SnapshotPending {
				t.Fatalf("%+v, %v", snap, err)
			}
			if err := end(d, c, s); err != nil {
				t.Fatal(err)
			}
			for i, stage := range []string{"step", "preflight"} {
				got := ended(t, c, ids[i])
				if got.Status != daemon.Cancelled || got.Result.FailureCode != code || got.Result.FailureStage != stage || got.Result.ExitCode != 130 {
					t.Errorf("a command ended as %s, %+v", got.Status, got.Result)
				}
			}
			if d.Starts("waits") != 0 || len(d.Alive()) != 0 {
				t.Errorf("%d starts, and %v runs", d.Starts("waits"), d.Alive())
			}
			snap, err = c.SnapshotState(t.Context(), s, snap.ID, 0)
			if err != nil || snap.State != daemon.SnapshotFailed || snap.FailureCode != daemon.LeaseLost {
				t.Errorf("the snapshot is %+v, %v", snap, err)
			}
		})
	}
}

func TestTakeoverSaysWhatItStops(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.Agent(hold(nil))
	d.SlowKill(30 * time.Millisecond)
	s := newSession(t, c)
	// Also what was submitted when the session had no owner.
	first := submit(t, c, s, "p", "first")
	wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
	held, err := c.Claim(t.Context(), s, leaseOf("a", 5))
	if err != nil || !slices.Equal(held.Stopping, []string{first}) {
		t.Fatalf("%+v, %v", held, err)
	}
	// The next owner's command waits until the old sandbox is gone.
	d.Agent(func(context.Context, *Run) error {
		if n := len(d.Alive()); n != 1 {
			t.Errorf("%d sandboxes run in one session", n)
		}
		return nil
	})
	next, err := c.Submit(t.Context(), "next", under(s, "next", 5))
	if err != nil {
		t.Fatal(err)
	}
	if got := ended(t, c, next.ID); got.Status != daemon.Done {
		t.Errorf("the next command is %+v", got.Result)
	}
	if held, err := c.Claim(t.Context(), s, leaseOf("a", 5)); err != nil || len(held.Stopping) != 0 {
		t.Errorf("a renewal stops %v, %v", held.Stopping, err)
	}
}

// A refusal because of a lease is not what the key gets for ever.
func TestLeaseRefusalIsNotKept(t *testing.T) {
	d := Start(t)
	c := d.Client()
	s := owned(t, c)
	for _, epoch := range []uint64{daemon.NoLease, 4} {
		if _, err := c.Submit(t.Context(), "k", under(s, "x", epoch)); err == nil {
			t.Fatal("awman took the command")
		}
	}
	first, err := c.Submit(t.Context(), "k", under(s, "x", 5))
	if err != nil {
		t.Fatal(err)
	}
	// What was done is, also for one who no longer holds the lease.
	d.ExpireLease(s)
	if again, err := c.Submit(t.Context(), "k", under(s, "x", 5)); err != nil || again.ID != first.ID {
		t.Errorf("%+v, %v, want %s", again, err, first.ID)
	}
}

func TestCleanupIsPending(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.Agent(func(ctx context.Context, r *Run) error {
		if r.Prompt == "one" {
			<-ctx.Done()
		}
		return nil
	})
	d.LeaveSandbox(true)
	s := owned(t, c)
	one, err := c.Submit(t.Context(), "one", under(s, "one", 5))
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
	if _, err := c.Claim(t.Context(), s, leaseOf("b", 6)); err != nil {
		t.Fatal(err)
	}
	if got := ended(t, c, one.ID); got.Result.FailureCode != daemon.LeaseLost || got.Result.Sandbox != daemon.SandboxLeft {
		t.Errorf("the command ended as %+v", got.Result)
	}
	_, err = c.Submit(t.Context(), "two", under(s, "two", 6))
	wantCode(t, "while the sandbox is there", err, daemon.CleanupPending)
	d.LeaveSandbox(false)
	two, err := c.Submit(t.Context(), "two", under(s, "two", 6))
	if err != nil {
		t.Fatal(err)
	}
	if got := ended(t, c, two.ID); got.Status != daemon.Done {
		t.Errorf("with the same key, the command ended as %+v", got.Result)
	}
}

func TestLeaseAndSetup(t *testing.T) {
	for name, tc := range map[string]struct {
		owned bool
		end   func(d *Daemon, c daemon.API, s string)
		setup string
	}{
		"expired":      {true, func(d *Daemon, _ daemon.API, s string) { d.ExpireLease(s) }, daemon.SetupFailed},
		"released":     {true, func(_ *Daemon, c daemon.API, s string) { _ = c.Release(t.Context(), s, 5) }, daemon.SetupFailed},
		"taken over":   {true, func(_ *Daemon, c daemon.API, s string) { _, _ = c.Claim(t.Context(), s, leaseOf("b", 6)) }, daemon.SetupFailed},
		"renewed":      {true, func(_ *Daemon, c daemon.API, s string) { _, _ = c.Claim(t.Context(), s, leaseOf("a", 5)) }, daemon.SetupReady},
		"first of all": {false, func(_ *Daemon, c daemon.API, s string) { _, _ = c.Claim(t.Context(), s, leaseOf("b", 6)) }, daemon.SetupReady},
	} {
		t.Run(name, func(t *testing.T) {
			d := Start(t)
			c := d.Client()
			ready := make(chan struct{})
			d.Setup(func(ctx context.Context, _ Session) error {
				select {
				case <-ready:
				case <-ctx.Done():
				}
				return ctx.Err()
			})
			var s string
			if tc.owned {
				s = owned(t, c)
			} else {
				s = newSession(t, c)
			}
			tc.end(d, c, s)
			close(ready)
			wait(t, "the setup", func() bool {
				got := d.Sessions()[0].Setup
				return got == daemon.SetupFailed || got == daemon.SetupReady
			})
			if got := d.Sessions()[0]; got.Setup != tc.setup || got.Status != active {
				t.Errorf("the session is %+v", got)
			}
		})
	}
}

func TestSnapshotOfALaterOwner(t *testing.T) {
	d := Start(t)
	c := d.Client()
	s := owned(t, c)
	snap, err := c.TakeSnapshot(t.Context(), s, daemon.TakeSnapshot{Epoch: 5, Wait: true})
	if err != nil {
		t.Fatal(err)
	}
	for epoch, want := range map[uint64]string{4: daemon.LeaseLost, 5: ""} {
		l := leaseOf("b", epoch)
		_, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{
			Repo: "https://example.com/app.git", Branch: "b", SnapshotKey: "k", SnapshotFrom: snap.ID, Lease: &l,
		})
		wantCode(t, fmt.Sprintf("a clone with the epoch %d", epoch), err, want)
	}
	if n := len(d.Sessions()); n != 2 {
		t.Errorf("there are %d sessions", n)
	}
	// Also a session without an owner remembers the epoch.
	free, err := c.CreateSession(t.Context(), "free", daemon.NewSession{Repo: "https://example.com/app.git", Branch: "b", SnapshotKey: "other"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.TakeSnapshot(t.Context(), free.ID, daemon.TakeSnapshot{Epoch: 8}); err != nil {
		t.Fatal(err)
	}
	_, err = c.Claim(t.Context(), free.ID, leaseOf("a", 7))
	wantCode(t, "a claim below a snapshot's epoch", err, daemon.LeaseLost)
}

// A command under a lease is not run again after a restart, and the lease goes on.
func TestRestartUnderALease(t *testing.T) {
	for _, automation := range []bool{false, true} {
		t.Run(fmt.Sprintf("automation %v", automation), func(t *testing.T) {
			d := Start(t)
			c := d.Client()
			d.Agent(func(ctx context.Context, r *Run) error {
				if r.Prompt == "one" {
					<-ctx.Done()
				}
				return nil
			})
			s := owned(t, c)
			n := under(s, "one", 5)
			n.Plain = !automation
			one, err := c.Submit(t.Context(), "one", n)
			if err != nil {
				t.Fatal(err)
			}
			two, err := c.Submit(t.Context(), "two", under(s, "two", 5))
			if err != nil {
				t.Fatal(err)
			}
			wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
			d.Restart()
			status, code := daemon.Cancelled, daemon.Restarted
			if automation {
				status, code = daemon.Failed, daemon.ExecutionLost
			}
			if got := ended(t, c, one.ID); got.Status != status || got.Result.FailureCode != code || got.Attempt != 1 {
				t.Errorf("the command that ran is %+v, %+v", got, got.Result)
			}
			if got := ended(t, c, two.ID); got.Status != daemon.Done {
				t.Errorf("the one that waited is %+v", got.Result)
			}
			if _, err := c.Claim(t.Context(), s, leaseOf("a", 5)); err != nil {
				t.Errorf("renewing after the restart: %v", err)
			}
		})
	}
}

// A lease runs on while awman is away. If it ran out, nothing of it starts.
func TestLeaseRunsOutWhileAwmanIsAway(t *testing.T) {
	d := Start(t)
	d.ShortestLease(time.Millisecond)
	d.MaxJobs(0)
	c := d.Client()
	s := newSession(t, c)
	if _, err := c.Claim(t.Context(), s, daemon.Lease{Owner: "a", Epoch: 5, TTL: 200 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	cmd, err := c.Submit(t.Context(), "k", under(s, "x", 5))
	if err != nil {
		t.Fatal(err)
	}
	d.Kill()
	d.MaxJobs(1)
	time.Sleep(220 * time.Millisecond)
	d.Restart()
	if got := ended(t, c, cmd.ID); got.Result.FailureCode != daemon.LeaseExpired || d.Starts("x") != 0 {
		t.Errorf("the command ended as %+v after %d starts", got.Result, d.Starts("x"))
	}
	if got := d.Sessions()[0].LeaseState; got != daemon.LeaseEnded {
		t.Errorf("the lease is %s", got)
	}
}

func TestRerunIsRefusedUnderALease(t *testing.T) {
	d := Start(t)
	s := owned(t, d.Client())
	body := map[string]any{"session_id": s, "subcommand": "exec prompt", "args": []string{"--", "x"}, "on_restart": "rerun", "lease_epoch": 5}
	if status, out := ask(t, d, "POST", "/worker/commands", "k", body); status != 400 || out["code"] != "invalid_request" {
		t.Errorf("%d, %v", status, out)
	}
}

// An awman without leases says nothing of the ones that it is asked for.
func TestLeasesOff(t *testing.T) {
	d := Start(t)
	d.LeasesOff(true)
	c := d.Client()
	st, err := c.Status(t.Context())
	if err != nil || st.Leases || !slices.Equal(st.Missing(), []string{"session_leases"}) {
		t.Errorf("the status is %+v, %v", st, err)
	}
	l := leaseOf("a", 5)
	s, err := c.CreateSession(t.Context(), "k", daemon.NewSession{Repo: "https://example.com/app.git", Lease: &l})
	if err != nil || s.LeaseState != "" || s.Epoch != 0 {
		t.Fatalf("%+v, %v", s, err)
	}
	if _, err := c.Submit(t.Context(), "c", under(s.ID, "x", 7)); err != nil {
		t.Error(err)
	}
	_, err = c.Claim(t.Context(), s.ID, l)
	wantCode(t, "a claim", err, "not_found")
	wantCode(t, "a release", c.Release(t.Context(), s.ID, 5), "not_found")
}
