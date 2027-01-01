package daemontest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// keepalive is how often awman writes a comment to a quiet event stream.
const keepalive = 15 * time.Second

// answer is what a request got. awman keeps it under the request's idempotency
// key, a refusal too, unless it is a 5xx or one that a lease or a sandbox that is
// still to be stopped is the reason for: whoever can do it later asks with the same
// key.
type answer struct {
	request string
	status  int
	body    []byte
}

// event is a stored event of a command. Its place in the list is its number.
type event struct {
	attempt int
	kind    string
	data    any
	at      string
}

func (c *command) log(kind string, data any) {
	c.events = append(c.events, event{attempt: c.attempt, kind: kind, data: data, at: now()})
}

// refuse is awman's answer to a request that it can't do.
func refuse(status int, code, format string, args ...any) (int, any) {
	return status, map[string]any{"error": fmt.Sprintf(format, args...), "code": code}
}

func (d *Daemon) routes(life int) http.Handler {
	mux := http.NewServeMux()
	// handle serves one request with the lock held. The daemon could have died
	// in the meantime, and then the connection breaks.
	handle := func(pattern string, fn func(r *http.Request) (int, any)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				panic(http.ErrAbortHandler)
			}
			r.Body = io.NopCloser(strings.NewReader(string(body)))
			status, out := d.serve(life, r, body, fn)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(out)
		})
	}
	handle("GET /v1/status", d.getStatus)
	handle("GET /v1/worker/sessions", d.listSessions)
	handle("POST /v1/worker/sessions", d.createSession)
	handle("GET /v1/worker/sessions/{id}", d.getSession)
	handle("DELETE /v1/worker/sessions/{id}", d.closeSession)
	handle("PUT /v1/worker/sessions/{id}/lease", d.putLease)
	handle("DELETE /v1/worker/sessions/{id}/lease", d.deleteLease)
	handle("POST /v1/worker/sessions/{id}/snapshots", d.takeSnapshot)
	handle("GET /v1/worker/sessions/{id}/snapshots/{snapshot}", d.getSnapshot)
	handle("POST /v1/worker/snapshots/release", d.releaseSnapshots)
	handle("GET /v1/worker/commands", d.listCommands)
	handle("POST /v1/worker/commands", d.createCommand)
	handle("GET /v1/worker/commands/{id}", d.getCommand)
	handle("POST /v1/worker/commands/{id}/cancel", d.postCancel)
	mux.HandleFunc("GET /v1/worker/commands/{id}/events", func(w http.ResponseWriter, r *http.Request) {
		d.stream(life, w, r)
	})
	handle("/", func(*http.Request) (int, any) { return refuse(404, "not_found", "resource not found") })
	return mux
}

// serve does the work of a request, or repeats the answer that its idempotency
// key got before.
func (d *Daemon) serve(life int, r *http.Request, body []byte, fn func(*http.Request) (int, any)) (int, []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.life != life {
		panic(http.ErrAbortHandler)
	}
	key := r.Header.Get("Idempotency-Key")
	slot := r.Method + " " + r.URL.Path + " " + key
	// awman keeps no value of a secret with the key.
	asked := withoutSecrets(body)
	status, out := 0, []byte(nil)
	if old := d.keys[slot]; key != "" && old != nil {
		status, out = old.status, old.body
		if old.request != asked {
			status, out = encode(refuse(422, "idempotency_conflict", "Idempotency-Key reused with a different request body"))
		}
	} else {
		var result any
		status, result = fn(r)
		refusal, _ := result.(map[string]any)
		passing := refusal["code"] == daemon.LeaseLost || refusal["code"] == daemon.LeaseRequired || refusal["code"] == daemon.CleanupPending
		status, out = encode(status, result)
		if key != "" && status < 500 && !(status >= 400 && passing) {
			d.keys[slot] = &answer{request: asked, status: status, body: out}
		}
		if r.Method != http.MethodGet {
			d.dispatch()
			d.notify()
		}
	}
	if r.Method != http.MethodGet && d.loseAnswers > 0 {
		d.loseAnswers--
		panic(http.ErrAbortHandler)
	}
	return status, out
}

// withoutSecrets is a request without the values of its secrets.
func withoutSecrets(body []byte) string {
	var in map[string]json.RawMessage
	var secrets map[string]string
	if json.Unmarshal(body, &in) != nil || in["secrets"] == nil || json.Unmarshal(in["secrets"], &secrets) != nil {
		return string(body)
	}
	_, in["secrets"] = encode(0, slices.Sorted(maps.Keys(secrets)))
	_, out := encode(0, in)
	return string(out)
}

func encode(status int, v any) (int, []byte) {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return status, data
}

func (d *Daemon) getStatus(*http.Request) (int, any) {
	running, queued := 0, 0
	for _, c := range d.commands {
		switch c.status {
		case daemon.Running:
			running++
		case daemon.Queued:
			queued++
		}
	}
	out := map[string]any{
		"status": "ok", "version": Version, "protocol": map[string]int{"api": 1, "frontend": 1},
		"capabilities": append([]string{"typed_ids", "list_pages"}, daemon.Needed...),
		"features": map[string]any{"worker": map[string]any{
			"name": "worker", "state": "on", "max_concurrent_jobs": d.maxJobs, "running": running, "queued": queued,
		}},
		// The whole daemon has a limit of its own, which here is no lower.
		"max_concurrent_jobs": max(d.maxJobs, DefaultMaxJobs),
	}
	if d.leasesOff {
		out["capabilities"] = slices.DeleteFunc(out["capabilities"].([]string), func(c string) bool { return c == "session_leases" })
	}
	if !d.snapshotsOff {
		out["capabilities"] = append(out["capabilities"].([]string), "workspace_snapshots")
		out["snapshots"] = map[string]any{"method": method, "readable": []string{method}}
	}
	if !d.secretsOff {
		out["capabilities"] = append(out["capabilities"].([]string), "command_secrets")
	}
	if d.hostAddress != "" {
		out["host_access"] = map[string]any{"address": d.hostAddress}
	}
	return 200, out
}

func (s *session) record() map[string]any {
	out := map[string]any{
		"id": s.id, "workdir": "/clones/" + s.id, "created_at": s.created, "status": s.status,
		"session_type": "remote", "repo_url": s.repo, "branch": s.branch, "push": s.push,
		"labels": s.labels, "setup_status": s.setup, "setup": map[string]any{"status": s.setup},
	}
	if s.base != "" {
		out["base_ref"] = s.base
	}
	if s.closed != "" {
		out["closed_at"] = s.closed
	}
	if s.setupError != "" {
		failure := map[string]any{"stage": s.setupStage, "message": s.setupError}
		if s.setupCode != "" {
			failure["code"] = s.setupCode
		}
		out["setup_error"] = failure
	}
	if s.snapshotKey != "" {
		asked := map[string]any{"key": s.snapshotKey}
		if s.snapshotFrom != "" {
			asked["from"] = s.snapshotFrom
		}
		out["snapshots"] = asked
	}
	if s.lease != nil {
		out["lease"] = s.lease.record()
	}
	return out
}

func (c *command) record() map[string]any {
	out := map[string]any{
		"id": c.id, "attempt": c.attempt, "session_id": c.session.id, "subcommand": c.sub, "args": c.args,
		"status": c.status, "queued_at": c.queued, "labels": c.labels, "listener": "local", "allow_remote_input": false,
	}
	set := func(name, value string) {
		if value != "" {
			out[name] = value
		}
	}
	set("started_at", c.started)
	set("finished_at", c.finished)
	set("cancel_requested_at", c.cancelled)
	set("trace_parent", c.header.Get("Traceparent"))
	if c.result != nil {
		out["result"], out["exit_code"] = c.result, c.result["exit_code"]
	}
	return out
}

// paged answers with a page of the records that match. A cursor names the last
// record of a page, and is refused once that record doesn't match any more.
func paged(q url.Values, records []map[string]any) (int, any) {
	limit := 50
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 500 {
			return refuse(400, "invalid_request", "limit must be between 1 and 500")
		}
		limit = n
	}
	if v := q.Get("cursor"); v != "" {
		key, err := base64.RawURLEncoding.DecodeString(v)
		at := -1
		for i, r := range records {
			if err == nil && string(key) == r["id"] {
				at = i
			}
		}
		if at < 0 {
			return refuse(400, "invalid_request", "invalid cursor")
		}
		records = records[at+1:]
	}
	var next any
	if len(records) > limit {
		records = records[:limit]
		next = base64.RawURLEncoding.EncodeToString([]byte(records[limit-1]["id"].(string)))
	}
	if records == nil {
		records = []map[string]any{}
	}
	return 200, map[string]any{"items": records, "next_cursor": next}
}

// labelled reports whether labels has every label=key=value of a query.
func labelled(q url.Values, labels map[string]string) bool {
	for _, l := range q["label"] {
		k, v, _ := strings.Cut(l, "=")
		if got, ok := labels[k]; !ok || got != v {
			return false
		}
	}
	return true
}

func (d *Daemon) listSessions(r *http.Request) (int, any) {
	q := r.URL.Query()
	var out []map[string]any
	for _, s := range d.sessions {
		if labelled(q, s.labels) && (!q.Has("status") || q.Get("status") == s.status) {
			out = append(out, s.record())
		}
	}
	return paged(q, out)
}

func (d *Daemon) listCommands(r *http.Request) (int, any) {
	q := r.URL.Query()
	var out []map[string]any
	for _, c := range d.commands {
		if labelled(q, c.labels) && (!q.Has("status") || q.Get("status") == c.status) &&
			(!q.Has("session_id") || q.Get("session_id") == c.session.id) {
			out = append(out, c.record())
		}
	}
	slices.Reverse(out) // awman lists the newest first
	return paged(q, out)
}

var (
	labelKey  = regexp.MustCompile(`^[a-z0-9.-]+/[a-z0-9.-]+$`)
	remoteURL = regexp.MustCompile(`^(https?://|ssh://|git://|git@)`)
)

func checkLabels(labels map[string]string) error {
	if len(labels) > 16 {
		return fmt.Errorf("at most 16 labels are allowed")
	}
	for k, v := range labels {
		if len(k) > 256 || len(v) > 256 || !labelKey.MatchString(k) || strings.HasPrefix(k, "awman/") {
			return fmt.Errorf("invalid label %q", k)
		}
	}
	return nil
}

var secretName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

// checkSecrets refuses what awman does. No value is in the error.
func checkSecrets(secrets map[string]string) error {
	if len(secrets) > 32 {
		return errors.New("too many command secrets (maximum 32)")
	}
	for name, value := range secrets {
		switch {
		case len(name) > 128 || !secretName.MatchString(name):
			return fmt.Errorf("command secret name '%s' must match %s", name, secretName)
		case value == "":
			return fmt.Errorf("command secret '%s' is empty", name)
		case len(value) > 8192:
			return fmt.Errorf("command secret '%s' exceeds 8 KiB", name)
		case strings.Contains(value, "\x00"):
			return fmt.Errorf("command secret '%s' contains NUL", name)
		}
	}
	return nil
}

func (d *Daemon) createSession(r *http.Request) (int, any) {
	var in struct {
		Type   string            `json:"session_type"`
		Repo   string            `json:"repo_url"`
		Branch string            `json:"branch"`
		Base   string            `json:"base_ref"`
		Push   bool              `json:"push"`
		Labels map[string]string `json:"labels"`
		// Snapshots is nil for a session without them.
		Snapshots *struct {
			Key  string  `json:"key"`
			From *string `json:"from"`
		} `json:"snapshots"`
		Lease *leaseRequest `json:"lease"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return refuse(400, "invalid_request", "%v", err)
	}
	if err := checkLabels(in.Labels); err != nil {
		return refuse(400, "invalid_request", "%v", err)
	}
	switch {
	case in.Type != "remote":
		return refuse(400, "session_invalid_type", "the stand-in only has remote sessions, not %q", in.Type)
	case in.Repo == "":
		return refuse(400, "session_repo_url_required", "a remote session requires repo_url")
	case !remoteURL.MatchString(strings.ToLower(in.Repo)):
		return refuse(400, "session_repo_url_invalid_scheme", "repo_url has a scheme that is not accepted")
	case in.Branch == "" && (in.Base != "" || in.Push):
		return refuse(400, "session_field_requires_branch", "base_ref and push require branch")
	}
	s := &session{
		id: newID("ses"), repo: in.Repo, branch: in.Branch, base: in.Base, push: in.Push, labels: in.Labels,
		status: active, setup: "initializing", created: now(), profiles: map[string]*profile{},
	}
	if s.labels == nil {
		s.labels = map[string]string{}
	}
	if in.Snapshots != nil && !d.snapshotsOff {
		if status, refusal := s.enableSnapshots(in.Snapshots.Key, in.Snapshots.From); status != 0 {
			return status, refusal
		}
	}
	if in.Lease != nil && !d.leasesOff {
		l, status, refusal := d.read(*in.Lease)
		if status != 0 {
			return status, refusal
		}
		if l.epoch < s.epoch {
			return refuseLease(daemon.LeaseLost)
		}
		s.lease, s.epoch = l, l.epoch
		d.watch(s)
	}
	d.sessions = append(d.sessions, s)
	created := s.record()
	if d.setup == nil {
		d.fetch(s)
		return 201, created
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.stopSetup = cancel
	fn, view, life := d.setup, s.view(), d.life
	d.agents.Add(1)
	go func() {
		defer d.agents.Done()
		defer cancel()
		err := fn(ctx, view)
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.life != life || s.status != active || s.setup == daemon.SetupFailed {
			return
		}
		if err != nil {
			s.setup, s.setupError, s.setupStage = daemon.SetupFailed, err.Error(), "clone"
			var f *Failure
			if errors.As(err, &f) {
				s.setupStage, s.setupCode = cmp.Or(f.Stage, s.setupStage), f.Code
			}
		} else {
			d.fetch(s)
		}
		d.dispatch()
		d.notify()
	}()
	return 201, created
}

func (d *Daemon) getSession(r *http.Request) (int, any) {
	s := d.session(r.PathValue("id"))
	if s == nil {
		return refuse(404, "session_not_found", "Session '%s' not found", r.PathValue("id"))
	}
	return 200, s.record()
}

func (d *Daemon) closeSession(r *http.Request) (int, any) {
	s := d.session(r.PathValue("id"))
	if s == nil {
		return refuse(404, "session_not_found", "Session '%s' not found", r.PathValue("id"))
	}
	epoch, status, refusal := d.queryEpoch(r)
	if status != 0 {
		return status, refusal
	}
	if s.status != closed {
		if code := d.permit(s, epoch); code != "" {
			return refuseLease(code)
		}
	}
	status, dropped := 200, 0
	if s.status == active {
		s.status, status = closing, 202
		for _, c := range d.commands {
			if c.session == s && c.status == daemon.Queued {
				d.cancelCommand(c)
				dropped++
			}
		}
	}
	d.drain(s)
	c := d.running(s)
	if s.status == closed || c == nil {
		return 200, s.record()
	}
	return status, map[string]any{
		"session_id": s.id, "status": s.status, "setup_status": s.setup, "running_command_id": c.id,
		"cancelled_count": dropped, "message": "Session is closing. Waiting for running command to complete.",
	}
}

// closeProfile is awman's subcommand that finishes with a profile.
const closeProfile = "agents profile close"

func (d *Daemon) createCommand(r *http.Request) (int, any) {
	var in struct {
		Session    string            `json:"session_id"`
		Subcommand string            `json:"subcommand"`
		Args       []string          `json:"args"`
		Labels     map[string]string `json:"labels"`
		Secrets    map[string]string `json:"secrets"`
		Epoch      *json.Number      `json:"lease_epoch"`
		OnRestart  string            `json:"on_restart"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return refuse(400, "invalid_request", "%v", err)
	}
	if err := checkLabels(in.Labels); err != nil {
		return refuse(400, "invalid_request", "%v", err)
	}
	if d.secretsOff {
		in.Secrets = nil
	}
	if err := checkSecrets(in.Secrets); err != nil {
		return refuse(400, "invalid_secrets", "%v", err)
	}
	var o options
	switch in.Subcommand {
	case "exec prompt":
		var err error
		if o, err = parse(in.Args); err != nil {
			return refuse(400, "invalid_flag_value", "%v", err)
		}
	case closeProfile:
		agent, ok := "", false
		if len(in.Args) == 2 {
			agent, ok = strings.CutPrefix(in.Args[1], "--agent=")
		}
		if !ok || agent == "" || in.Args[0] == "" || strings.HasPrefix(in.Args[0], "-") {
			return refuse(400, "invalid_flag_value", "agents profile close takes NAME --agent=AGENT")
		}
		o = options{profile: in.Args[0], agent: agent}
	default:
		return refuse(400, "invalid_request", "the stand-in has no %q", in.Subcommand)
	}
	var epoch *uint64
	if d.leasesOff {
		in.Epoch = nil
	}
	if in.Epoch != nil {
		e, ok := readEpoch(in.Epoch.String())
		if !ok {
			return refuse(400, "invalid_request", "lease_epoch must be a whole number from 0 to 9007199254740991")
		}
		epoch = &e
	}
	switch {
	case !slices.Contains([]string{"", "rerun", "end"}, in.OnRestart):
		return refuse(400, "invalid_request", "on_restart must be rerun or end")
	case in.OnRestart == "rerun" && epoch != nil:
		return refuse(400, "invalid_request", "a command under a lease can't be run again after a restart")
	case in.OnRestart == "rerun" && o.automation != "":
		return refuse(400, "invalid_request", "a command with --automation can't be run again after a restart")
	}
	s := d.session(in.Session)
	if s == nil || s.status == closed {
		return refuse(404, "session_not_found", "Session '%s' not found", in.Session)
	}
	if code := d.permit(s, epoch); code != "" {
		return refuseLease(code)
	}
	switch {
	case s.status == closing:
		return refuse(409, "session_closing", "session is closing")
	case d.pending(s):
		return refuse(409, daemon.CleanupPending, "awman could not stop a sandbox of the session yet")
	case s.setup == daemon.SetupFailed:
		return refuse(409, "session_not_ready", "session setup failed")
	case s.setup != daemon.SetupReady:
		return refuse(409, "session_not_ready", "session is not ready")
	}
	c := &command{
		id: newID("cmd"), sub: in.Subcommand, session: s, key: r.Header.Get("Idempotency-Key"), args: in.Args, opts: o,
		labels: maps.Clone(in.Labels), header: r.Header.Clone(), status: daemon.Queued, attempt: 1, queued: now(),
		epoch: epoch, onRestart: in.OnRestart,
	}
	if c.labels == nil {
		c.labels = map[string]string{}
	}
	if len(in.Secrets) > 0 {
		c.secretNames, c.secrets = slices.Sorted(maps.Keys(in.Secrets)), in.Secrets
	}
	d.commands = append(d.commands, c)
	return 202, map[string]any{
		"session_id": s.id, "status": daemon.Queued, "id": c.id,
		"flags_applied": map[string]any{"headless": true, "yolo": true},
	}
}

func (d *Daemon) getCommand(r *http.Request) (int, any) {
	c := d.command(r.PathValue("id"))
	if c == nil {
		return refuse(404, "command_not_found", "Command '%s' not found", r.PathValue("id"))
	}
	return 200, c.record()
}

func (d *Daemon) postCancel(r *http.Request) (int, any) {
	c := d.command(r.PathValue("id"))
	if c == nil {
		return refuse(404, "command_not_found", "Command '%s' not found", r.PathValue("id"))
	}
	d.cancelCommand(c)
	if c.status != daemon.Running {
		return 200, c.record()
	}
	return 202, map[string]any{
		"command_id": c.id, "session_id": c.session.id, "status": c.status, "cancel_requested_at": c.cancelled,
		"message": "Stopping. Poll GET /v1/worker/commands/{id} until status is cancelled.",
	}
}

var eventID = regexp.MustCompile(`^[0-9]+:[0-9]+$`)

// stream serves the events of a command until it has ended.
func (d *Daemon) stream(life int, w http.ResponseWriter, r *http.Request) {
	after := r.Header.Get("Last-Event-ID")
	if q := r.URL.Query(); q.Has("after") {
		after = q.Get("after")
	}
	status, refused := d.serve(life, r, nil, func(r *http.Request) (int, any) {
		switch {
		case d.command(r.PathValue("id")) == nil:
			return refuse(404, "command_not_found", "Command '%s' not found", r.PathValue("id"))
		case after != "" && !eventID.MatchString(after):
			return refuse(400, "invalid_request", "invalid event id; expected <attempt>:<sequence>")
		}
		return 200, nil
	})
	if status != 200 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(refused)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	flush := http.NewResponseController(w).Flush
	quiet := time.NewTicker(keepalive)
	defer quiet.Stop()

	next := 0
	resumed, waited, late := after != "", false, false
	for {
		// Nothing is sent with the lock held, because the reader may be slow.
		var out bytes.Buffer
		d.mu.Lock()
		if d.life != life {
			d.mu.Unlock()
			panic(http.ErrAbortHandler)
		}
		c := d.command(r.PathValue("id"))
		if resumed {
			resumed = false
			a, seq, _ := strings.Cut(after, ":")
			if n, _ := strconv.Atoi(seq); a == strconv.Itoa(c.attempt) {
				next = n + 1
			} else {
				fmt.Fprintf(&out, ": resuming from the start of attempt %d\n\n", c.attempt)
			}
		}
		ended := c.result != nil
		if ended && next >= len(c.events) {
			// Whoever comes back after the last event gets it again.
			next = len(c.events) - 1
		}
		unbegun := c.status == daemon.Queued
		if d.slowStart > 0 && !ended {
			unbegun = unbegun || time.Since(c.begun) < d.slowStart
			late = late || unbegun
		}
		if unbegun && !waited {
			waited = true
			writeEvent(&out, "", event{kind: "status_message", at: now(), data: map[string]any{
				"phase": "queue", "message": "Waiting for a worker to claim this command...",
			}}, 0)
		}
		for ; next < len(c.events) && (ended || !d.lateEvents && !late); next++ {
			e := c.events[next]
			writeEvent(&out, fmt.Sprintf("%d:%d", e.attempt, next), e, next)
		}
		c.read = max(c.read, min(next, len(c.events)))
		changed := d.changed
		d.mu.Unlock()
		if _, err := w.Write(out.Bytes()); err != nil || flush() != nil || ended {
			return
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		case <-quiet.C:
			_, _ = io.WriteString(w, ": keepalive\n\n")
		}
	}
}

func writeEvent(w *bytes.Buffer, id string, e event, seq int) {
	payload := map[string]any{"type": e.kind}
	if e.data != nil {
		payload["data"] = e.data
	}
	_, data := encode(0, map[string]any{"attempt": e.attempt, "sequence": seq, "payload": payload, "emitted_at": e.at})
	if id != "" {
		fmt.Fprintf(w, "id: %s\n", id)
	}
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.kind, data)
}
