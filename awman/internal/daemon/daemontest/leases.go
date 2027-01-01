package daemontest

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// lease is awman's record of the last owner of a session.
type lease struct {
	owner   string
	epoch   uint64
	ttl     time.Duration
	expires time.Time
	state   string // one of the states in package daemon
	timer   *time.Timer
}

// leaseRequest is a lease as a request has it. The numbers are of any size, so
// that one out of range gets awman's own answer.
type leaseRequest struct {
	Owner string      `json:"owner"`
	Epoch json.Number `json:"epoch"`
	TTL   json.Number `json:"ttl_ms"`
}

// LeasesOff makes the stand-in an awman that has no leases. Its status doesn't
// list them, it takes no notice of a lease or an epoch in a request, and it has
// none of the requests about them.
func (d *Daemon) LeasesOff(on bool) {
	d.set(func() { d.leasesOff = on })
}

// ShortestLease sets the shortest lease that the stand-in gives, for a test that
// can't wait for one of awman's two seconds.
func (d *Daemon) ShortestLease(ttl time.Duration) {
	d.set(func() { d.shortestLease = ttl })
}

// SlowKill sets how long awman needs to kill a sandbox whose lease has ended, or
// that it finds when it starts. The agent goes on until then. A real awman takes up
// to two seconds.
func (d *Daemon) SlowKill(wait time.Duration) {
	d.set(func() { d.slowKill = wait })
}

// ExpireLease ends the lease of a session as if nobody had renewed it in time. It
// reports whether there was one.
func (d *Daemon) ExpireLease(session string) (held bool) {
	d.set(func() {
		if s := d.session(session); s != nil && s.lease != nil && s.lease.state == daemon.LeaseHeld {
			held = true
			d.endLease(s, daemon.LeaseEnded, daemon.LeaseExpired)
			d.dispatch()
		}
	})
	return held
}

// Everything below needs the daemon's lock.

// read checks a lease as awman does. The status is 0 if awman takes it.
func (d *Daemon) read(in leaseRequest) (l *lease, status int, refusal any) {
	invalid := func(what string) (*lease, int, any) {
		status, refusal := refuse(400, "invalid_request", "%s", what)
		return nil, status, refusal
	}
	if n := utf8.RuneCountInString(in.Owner); n < 1 || n > 200 {
		return invalid("lease.owner must have 1 to 200 characters")
	}
	if strings.ContainsFunc(in.Owner, unicode.IsControl) {
		return invalid("lease.owner must not have control characters")
	}
	epoch, ok := readEpoch(in.Epoch.String())
	if !ok {
		return invalid("lease.epoch must be a whole number from 0 to 9007199254740991")
	}
	ms, err := strconv.ParseInt(in.TTL.String(), 10, 64)
	ttl := time.Duration(ms) * time.Millisecond
	if err != nil || ms > daemon.LongestLease.Milliseconds() || ttl < d.shortestLease {
		return invalid("lease.ttl_ms must be a whole number from 2000 to 600000")
	}
	return &lease{owner: in.Owner, epoch: epoch, ttl: ttl, expires: time.Now().Add(ttl), state: daemon.LeaseHeld}, 0, nil
}

func readEpoch(text string) (uint64, bool) {
	epoch, err := strconv.ParseUint(text, 10, 64)
	return epoch, err == nil && epoch <= daemon.MaxEpoch
}

func (l *lease) record() map[string]any {
	out := map[string]any{"owner": l.owner, "epoch": l.epoch, "expires_at": l.expires.UTC().Format("2006-01-02T15:04:05.000Z")}
	if l.state != daemon.LeaseHeld {
		out["state"] = l.state
	}
	return out
}

func (l *lease) answer(stopping []string) map[string]any {
	out := l.record()
	if stopping == nil {
		stopping = []string{}
	}
	out["stopping"] = stopping
	return out
}

// lapse ends a lease whose time is over, also if its timer comes late.
func (d *Daemon) lapse(s *session) {
	if l := s.lease; l != nil && l.state == daemon.LeaseHeld && !time.Now().Before(l.expires) {
		d.endLease(s, daemon.LeaseEnded, daemon.LeaseExpired)
	}
}

// watch ends the session's lease when its time is over.
func (d *Daemon) watch(s *session) {
	l, life := s.lease, d.life
	if l.timer != nil {
		l.timer.Stop()
	}
	l.timer = time.AfterFunc(time.Until(l.expires), func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.life == life && s.lease == l {
			d.lapse(s)
			d.dispatch()
			d.notify()
		}
	})
}

// permit says how awman refuses a request to the session that names the epoch, or
// none if it is nil. It is empty if awman takes the request. A released lease
// counts as none.
func (d *Daemon) permit(s *session, epoch *uint64) string {
	d.lapse(s)
	l := s.lease
	if l != nil && l.state == daemon.LeaseFreed {
		l = nil
	}
	switch {
	case l == nil && epoch == nil:
		return ""
	case epoch == nil:
		return daemon.LeaseRequired
	case l != nil && l.state == daemon.LeaseHeld && l.epoch == *epoch:
		return ""
	}
	return daemon.LeaseLost
}

func refuseLease(code string) (int, any) {
	if code == daemon.LeaseRequired {
		return refuse(409, code, "the session has an owner, so the request needs its lease epoch")
	}
	return refuse(409, code, "the lease epoch is not that of the session's live lease")
}

// queryEpoch reads ?epoch=. status is 0 if it can be read or isn't there.
func (d *Daemon) queryEpoch(r *http.Request) (epoch *uint64, status int, refusal any) {
	q := r.URL.Query()
	if d.leasesOff || !q.Has("epoch") {
		return nil, 0, nil
	}
	e, ok := readEpoch(q.Get("epoch"))
	if !ok {
		status, refusal = refuse(400, "invalid_request", "epoch must be a whole number from 0 to 9007199254740991")
		return nil, status, refusal
	}
	return &e, 0, nil
}

// putLease gets, renews or takes over the lease of a session.
func (d *Daemon) putLease(r *http.Request) (int, any) {
	if d.leasesOff {
		return refuse(404, "not_found", "resource not found")
	}
	var in leaseRequest
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return refuse(400, "invalid_request", "%v", err)
	}
	next, status, refusal := d.read(in)
	if status != 0 {
		return status, refusal
	}
	s := d.session(r.PathValue("id"))
	if s == nil || s.status == closed {
		return refuse(404, daemon.SessionNotFound, "Session '%s' not found", r.PathValue("id"))
	}
	d.lapse(s)
	last := s.lease
	if last != nil && last.epoch == next.epoch && last.owner == next.owner && last.state == daemon.LeaseHeld {
		last.ttl, last.expires = next.ttl, next.expires
		d.watch(s)
		return 200, last.answer(nil)
	}
	if s.status == closing {
		return refuse(409, daemon.SessionClosing, "session is closing")
	}
	if last != nil && next.epoch <= last.epoch || next.epoch < s.epoch {
		return refuseLease(daemon.LeaseLost)
	}
	if last != nil && last.state == daemon.LeaseHeld {
		// Only then: the setup of a session without an owner is what the new one
		// wants.
		s.abandonSetup()
	}
	if last != nil && last.timer != nil {
		last.timer.Stop()
	}
	stopping := d.endWork(s, daemon.LeaseLost)
	s.lease, s.epoch = next, next.epoch
	d.watch(s)
	return 200, next.answer(stopping)
}

func (d *Daemon) deleteLease(r *http.Request) (int, any) {
	if d.leasesOff {
		return refuse(404, "not_found", "resource not found")
	}
	epoch, status, refusal := d.queryEpoch(r)
	if status != 0 {
		return status, refusal
	}
	s := d.session(r.PathValue("id"))
	if s == nil {
		return refuse(404, daemon.SessionNotFound, "Session '%s' not found", r.PathValue("id"))
	}
	if epoch == nil {
		return refuseLease(daemon.LeaseRequired)
	}
	d.lapse(s)
	l := s.lease
	switch {
	case l == nil || l.epoch != *epoch || l.state == daemon.LeaseEnded:
		return refuseLease(daemon.LeaseLost)
	case l.state == daemon.LeaseFreed:
		return 200, l.answer(nil)
	}
	return 200, l.answer(d.endLease(s, daemon.LeaseFreed, daemon.LeaseReleased))
}

// endLease ends a lease that nobody took over, with all that ran under it. code is
// how the commands end.
func (d *Daemon) endLease(s *session, state, code string) (stopping []string) {
	if s.lease.timer != nil {
		s.lease.timer.Stop()
	}
	s.lease.state = state
	s.abandonSetup()
	return d.endWork(s, code)
}

// abandonSetup stops a setup that is under way.
func (s *session) abandonSetup() {
	if s.setup == daemon.SetupReady || s.setup == daemon.SetupFailed {
		return
	}
	s.setup, s.setupError, s.setupStage = daemon.SetupFailed, "session setup cancelled", "cancelled"
	if s.stopSetup != nil {
		s.stopSetup()
	}
}

// endWork cancels what is queued in a session and kills what runs, and returns the
// ids of both. They end with the code, also one that somebody had asked to cancel.
// What awman was still storing for the last owner is dropped.
func (d *Daemon) endWork(s *session, code string) (stopping []string) {
	s.failPending(daemon.LeaseLost, "the lease ended before the snapshot was stored")
	for _, c := range d.commands {
		if c.session != s {
			continue
		}
		switch c.status {
		case daemon.Queued:
			d.end(c, daemon.Cancelled, code, cancelledResult("preflight", code))
		case daemon.Running:
			c.over = code
			if c.run == nil { // its sandbox had not started
				d.end(c, daemon.Cancelled, code, cancelledResult("step", code))
				d.settle(s)
				break
			}
			d.kill(c, c.run)
		default:
			continue
		}
		stopping = append(stopping, c.id)
	}
	return stopping
}

// kill ends a sandbox without giving its agent time. The command ends once it is
// gone, or at once if awman can't stop it.
func (d *Daemon) kill(c *command, r *Run) {
	if d.slowKill <= 0 {
		d.stopCancelled(c, r)
		return
	}
	life := d.life
	time.AfterFunc(d.slowKill, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.life == life && !r.lost && !r.returned {
			d.stopCancelled(c, r)
			d.notify()
		}
	})
}

// sweep has awman stop a sandbox that it found when it started. Until it is gone,
// nothing else starts in the session.
func (d *Daemon) sweep(s *session, r *Run) {
	if r == nil || r.returned {
		return
	}
	s.leftovers = append(s.leftovers, r)
	if d.leaveCancel {
		return
	}
	if d.slowKill <= 0 {
		r.stop()
		return
	}
	// A daemon that dies in the meantime does it when it is back.
	life := d.life + 1 // the start is still under way
	time.AfterFunc(d.slowKill, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.life == life {
			r.stop()
		}
	})
}

// occupied reports whether a sandbox may still run in the session that belongs to no
// running command, and pending whether awman has tried to stop one and could not.
func (s *session) occupied() bool {
	for _, r := range s.leftovers {
		if !r.returned {
			return true
		}
	}
	return false
}

func (d *Daemon) pending(s *session) bool { return d.leaveCancel && s.occupied() }
