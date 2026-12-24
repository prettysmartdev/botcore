package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

var update = flag.Bool("update", false, "write the expected records instead of comparing with them")

// record is what botcore stored for a world's threads, without what is
// different each time: ids have names, and times, epochs and lease owners are
// left out.
type record struct {
	Threads []threadRow `json:"threads"`
}

type threadRow struct {
	Name    string            `json:"name"`
	Runtime string            `json:"runtime"`
	Turns   []turnRow         `json:"turns"`
	Refs    map[string]refRow `json:"refs,omitempty"`
	Jobs    []jobRow          `json:"jobs,omitempty"`
	Events  []eventRow        `json:"events"`
}

type turnRow struct {
	Status  string          `json:"status"`
	Version string          `json:"version,omitempty"`
	Error   string          `json:"error,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Steps   []stepRow       `json:"steps,omitempty"`
}

type stepRow struct {
	Key      string          `json:"key"`
	Kind     string          `json:"kind"`
	Effect   string          `json:"effect,omitempty"`
	State    string          `json:"state"`
	Attempts int             `json:"attempts,omitempty"`
	Error    string          `json:"error,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
}

type eventRow struct {
	Turn int             `json:"turn"`
	Type string          `json:"type"`
	Step string          `json:"step,omitempty"`
	ID   string          `json:"id,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

type refRow struct {
	Value string `json:"value"`
	Seq   int64  `json:"seq,omitempty"`
}

// jobRow is a job in the outbox. botcore as a service has no bridges, so no job
// ever leaves it.
type jobRow struct {
	Turn  int             `json:"turn"`
	Queue string          `json:"queue"`
	Kind  string          `json:"kind,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
	id    string
}

// How a record is compared.
type mode int

const (
	// whole: everything has to be the same.
	whole mode = iota
	// outcome: what a kill, or the order in which threads happen to run, may
	// change is left out. That is
	//   - turn.started, turn.requeued and turn.parked, which come once per
	//     attempt or park, and step.retried and step.unknown, which tell of the kill itself;
	//   - step.text, which a repeated step sends again;
	//   - the number of attempts of a step;
	//   - the log position of a ref, which follows from the events.
	outcome
)

func (m mode) of(r record) record {
	if m == whole {
		return r
	}
	out := record{Threads: slices.Clone(r.Threads)}
	for i := range out.Threads {
		th := &out.Threads[i]
		th.Events = slices.DeleteFunc(slices.Clone(th.Events), func(e eventRow) bool {
			switch e.Type {
			case "turn.started", "turn.requeued", "turn.parked", "step.retried", "step.unknown", "step.text":
				return true
			}
			return false
		})
		th.Turns = slices.Clone(th.Turns)
		for j := range th.Turns {
			steps := slices.Clone(th.Turns[j].Steps)
			for k := range steps {
				steps[k].Attempts = 0
			}
			th.Turns[j].Steps = steps
		}
		refs := map[string]refRow{}
		for k, ref := range th.Refs {
			refs[k] = refRow{Value: ref.Value}
		}
		th.Refs = refs
	}
	return out
}

func expected(name string) string { return filepath.Join("testdata", name+".json") }

// check compares what the world stored with testdata/<name>.json. Those files
// say what every language has to store. With -update it writes the file, so
// look at what changed.
func (w *world) check(name string, m mode) {
	w.t.Helper()
	if !*update {
		w.compare(name, m)
		return
	}
	if err := os.WriteFile(expected(name), append(indent(m.of(w.record())), '\n'), 0o644); err != nil {
		w.t.Fatal(err)
	}
}

// compare is check for a run with a kill, which never decides what is expected.
func (w *world) compare(name string, m mode) {
	w.t.Helper()
	got := w.record()
	raw, err := os.ReadFile(expected(name))
	if err != nil {
		w.t.Fatal(err)
	}
	var want record
	if err := json.Unmarshal(raw, &want); err != nil {
		w.t.Fatalf("%s: %v", expected(name), err)
	}
	// Both go the same way through the encoder.
	g, e := strings.Split(string(indent(m.of(got))), "\n"), strings.Split(string(indent(m.of(want))), "\n")
	for i := range max(len(g), len(e)) {
		if i < len(g) && i < len(e) && g[i] == e[i] {
			continue
		}
		around := func(lines []string) string {
			return strings.Join(lines[min(max(0, i-12), len(lines)):min(len(lines), i+6)], "\n")
		}
		w.t.Errorf("what was stored differs from %s\n---- got\n%s\n---- want\n%s", expected(name), around(g), around(e))
		return
	}
}

// record reads the world's threads and the threads below them, once no turn of
// theirs is still to end.
func (w *world) record() record {
	w.t.Helper()
	w.mu.Lock()
	roots := slices.Clone(w.threads)
	w.mu.Unlock()
	names := map[string]string{} // ids to names
	var out record
	var threads []*thread
	for _, root := range roots {
		w.until("every turn under "+root.name+" to end", func() bool {
			open := w.d.query(w.ctx, "count(*) FROM turns JOIN threads ON threads.id = turns.thread_id", "threads.root_id", root.id,
				"AND turns.status IN ('queued', 'running', 'parked')")
			return open[0][0] == "0"
		})
		threads = append(threads, w.below(root)...)
	}
	for _, th := range threads {
		names[th.id] = "<" + th.name + ">"
		for i, turn := range w.turns(th) {
			names[turn[0]] = fmt.Sprintf("<%s, turn %d>", th.name, i+1)
		}
	}
	n := normaliser{w: w, names: names, joins: map[string]string{}}
	for _, th := range threads {
		out.Threads = append(out.Threads, w.row(th, n))
	}
	return out
}

func (w *world) below(th *thread) []*thread {
	out := []*thread{th}
	kids := w.d.query(w.ctx, "CAST(id AS text), spawn_key FROM threads", "parent_id", th.id, "ORDER BY spawn_key")
	for _, k := range kids {
		out = append(out, w.below(&thread{w: w, id: k[0], name: th.name + "/" + k[1],
			from: fmt.Sprintf("the rows of threads with the parent %s (%s)", th.id, th.name)})...)
	}
	return out
}

func (w *world) turns(th *thread) [][]string {
	return w.d.query(w.ctx, "CAST(id AS text), status, runtime_version, error, CAST(result AS text) FROM turns", "thread_id", th.id, "ORDER BY n")
}

var effectNames = map[string]string{"0": "", "1": "pure", "2": "idempotent", "3": "once"}

func (w *world) row(th *thread, n normaliser) threadRow {
	w.t.Helper()
	out := threadRow{Name: th.name, Refs: map[string]refRow{}, Turns: []turnRow{}, Events: []eventRow{}}
	out.Runtime = w.unscoped(w.runtimeOf(th))
	place := map[string]int{}
	for i, t := range w.turns(th) {
		place[t[0]] = i + 1
		row := turnRow{Status: t[1], Version: t[2], Error: n.text(t[3]), Result: n.json(t[4])}
		steps := w.d.query(w.ctx, "key, kind, CAST(effect AS text), state, CAST(attempts AS text), error, CAST(value AS text) FROM steps", "turn_id", t[0], "")
		for _, s := range steps {
			n.join(s[1], s[0], s[6])
			attempts, _ := strconv.Atoi(s[4])
			row.Steps = append(row.Steps, stepRow{Key: n.text(s[0]), Kind: s[1], Effect: effectNames[s[2]], State: s[3],
				Attempts: attempts, Error: n.text(s[5]), Value: n.json(s[6])})
		}
		slices.SortFunc(row.Steps, func(a, b stepRow) int { return strings.Compare(a.Key, b.Key) })
		out.Turns = append(out.Turns, row)
	}
	for key, r := range th.refs() {
		out.Refs[key] = refRow{Value: n.text(r.Value), Seq: r.Seq}
	}
	// The refs of the scripted runtime can be in its events, because the script
	// says both. The ACP runtime has to keep its own out.
	refs := th.refs()
	maps.DeleteFunc(refs, func(key string, _ refRow) bool { return !strings.HasPrefix(key, "acp.") })
	w.noRefs(th.name, refs, th.events())
	out.Jobs = w.jobs(th, n, place)
	out.Events = n.events(th, place)
	return out
}

// runtimeOf reads the thread's runtime. The thread has to be there: nothing
// deletes one before its record is read. If it isn't, this says all that can tell
// why. Once it was that another deployment's botcore had answered.
func (w *world) runtimeOf(th *thread) string {
	w.t.Helper()
	const what = "runtime, CAST(root_id AS text), CAST(parent_id AS text), CAST(created_at AS text) FROM threads"
	first := w.d.query(w.ctx, what, "id", th.id, "")
	if len(first) == 1 {
		return first[0][0]
	}
	again := w.d.query(w.ctx, what, "id", th.id, "")
	count := func(table, column string) string {
		return w.d.query(w.ctx, "count(*) FROM "+table, column, th.id, "")[0][0]
	}
	w.t.Fatalf("thread %s, id %s from %s, has %d rows in threads; want 1\nfirst read: %q\nread again: %q\n"+
		"rows of threads with it as root_id: %s, as parent_id: %s; its turns: %s, events: %s, deletions: %s",
		th.name, th.id, th.from, len(first), first, again,
		count("threads", "root_id"), count("threads", "parent_id"), count("turns", "thread_id"), count("events", "thread_id"), count("deletions", "thread_id"))
	return ""
}

// refs reads what the thread's refs are now.
func (th *thread) refs() map[string]refRow {
	th.w.t.Helper()
	refs := map[string]refRow{}
	for _, r := range th.w.d.query(th.w.ctx, "key, value, CAST(seq AS text) FROM refs", "thread_id", th.id, "") {
		seq, _ := strconv.ParseInt(r[2], 10, 64)
		refs[r[0]] = refRow{Value: r[1], Seq: seq}
	}
	return refs
}

// noRefs checks that no event has the value of a ref, because everyone who may
// read a thread gets its events, and only runners and administrators its refs.
func (w *world) noRefs(what string, refs map[string]refRow, events []*botcorev1.Event) {
	w.t.Helper()
	for key, r := range refs {
		for _, e := range events {
			if r.Value != "" && strings.Contains(e.GetId()+"\n"+string(e.GetData()), r.Value) {
				w.t.Errorf("event %d of %s, %s, has the value of the ref %q: %s", e.GetSeq(), what, e.GetType(), key, e.GetData())
			}
		}
	}
}

// jobs reads the jobs of a thread's turns from the outbox, in the order they
// were stored.
func (w *world) jobs(th *thread, n normaliser, place map[string]int) (out []jobRow) {
	w.t.Helper()
	seen := map[string]bool{}
	for _, j := range w.d.query(w.ctx, "CAST(job_id AS text), CAST(turn_id AS text), queue, kind, CAST(data AS text) FROM outbox", "thread_id", th.id, "ORDER BY id") {
		if !isID.MatchString(j[0]) || seen[j[0]] {
			w.t.Errorf("a job of %s has the id %q, which is none or used twice", th.name, j[0])
		}
		seen[j[0]] = true
		out = append(out, jobRow{Turn: place[j[1]], Queue: n.text(j[2]), Kind: n.text(j[3]), Data: n.json(j[4]), id: j[0]})
	}
	return out
}

// normaliser gives ids their names.
type normaliser struct {
	w     *world
	names map[string]string
	joins map[string]string // the keys of joins
}

var (
	ids      = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	joinKeys = regexp.MustCompile(`join/[0-9a-f]{16}`)
	// The session ids of the ACP test agent.
	sessions = regexp.MustCompile(`\bs-[A-Z2-7]{8}\b`)
)

func (n normaliser) text(s string) string {
	s = ids.ReplaceAllStringFunc(s, func(id string) string {
		if name, ok := n.names[id]; ok {
			return name
		}
		return "<an unknown id>"
	})
	s = joinKeys.ReplaceAllStringFunc(s, func(key string) string {
		if name, ok := n.joins[key]; ok {
			return name
		}
		return key
	})
	return sessions.ReplaceAllString(n.w.unscoped(s), "<session>")
}

// join checks the key of a join step. It is part of what the SDKs share: a turn
// that began in one language can go on in another.
func (n normaliser) join(kind, key, value string) {
	if kind != "join" {
		return
	}
	var children []struct {
		ID string `json:"thread_id"`
	}
	if value == "" { // cancelled before it was finished
		n.joins[key] = "join <unfinished>"
		return
	}
	if err := json.Unmarshal([]byte(value), &children); err != nil {
		n.w.t.Errorf("the result of step %q: %v", key, err)
		return
	}
	var all, names strings.Builder
	for _, c := range children {
		all.WriteString(c.ID + "\n")
		names.WriteString(" " + n.names[c.ID])
	}
	sum := sha256.Sum256([]byte(all.String()))
	if want := "join/" + hex.EncodeToString(sum[:8]); key != want {
		n.w.t.Errorf("a join has the key %q, want %q", key, want)
	}
	n.joins[key] = "join" + names.String()
}

// json returns a value in a form that is the same for the same value.
func (n normaliser) json(s string) json.RawMessage {
	if s == "" {
		return nil
	}
	v, err := parse([]byte(s))
	if err != nil {
		n.w.t.Errorf("%q is stored as JSON: %v", s, err)
		return nil
	}
	return encode(n.value(v))
}

func (n normaliser) value(v any) any {
	switch v := v.(type) {
	case string:
		return n.text(v)
	case json.Number:
		return json.RawMessage(number(v.String()))
	case []any:
		for i := range v {
			v[i] = n.value(v[i])
		}
	case map[string]any:
		if text, ok := v["text"].(string); ok && v["role"] == "child" {
			// botcore wrote this text. How it is spaced is up to the database.
			if result, err := parse([]byte(text)); err == nil {
				v["text"] = result
			}
		}
		out := map[string]any{}
		for k, field := range v {
			out[n.text(k)] = n.value(field)
		}
		return out
	}
	return v
}

func (n normaliser) events(th *thread, place map[string]int) []eventRow {
	th.w.t.Helper()
	out := []eventRow{}
	for _, e := range th.events() {
		row := eventRow{Turn: place[e.GetTurnId()], Type: e.GetType(), Step: n.text(e.GetStepKey()), ID: n.text(e.GetId()), Data: n.json(string(e.GetData()))}
		if e.GetType() == "step.text" {
			row = n.joinText(&out, row, e)
		}
		out = append(out, row)
	}
	return out
}

// joinText puts the pieces of a step's text together, because how it is cut
// depends on time. It does what a reader does: a piece says at which byte it
// starts, and replaces what is there already. It comes again if botcore's answer
// to it was lost.
func (n normaliser) joinText(out *[]eventRow, row eventRow, e *botcorev1.Event) eventRow {
	type piece struct {
		Offset int    `json:"offset"`
		Text   string `json:"text"`
	}
	var now, before piece
	if err := json.Unmarshal(e.GetData(), &now); err != nil {
		n.w.t.Fatal(err)
	}
	if i := len(*out) - 1; i >= 0 && (*out)[i].Type == row.Type && (*out)[i].Step == row.Step && (*out)[i].Turn == row.Turn {
		if err := json.Unmarshal((*out)[i].Data, &before); err != nil {
			n.w.t.Fatal(err)
		}
		*out = (*out)[:i]
	}
	if now.Offset > len(before.Text) {
		n.w.t.Errorf("a piece of the text of step %q starts at byte %d, after a gap from byte %d", row.Step, now.Offset, len(before.Text))
		now.Offset = len(before.Text)
	}
	row.Data = encode(piece{Text: before.Text[:now.Offset] + now.Text})
	return row
}

func parse(raw []byte) (v any, err error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return v, d.Decode(&v)
}

// number writes a number so that the same value always looks the same, without
// losing digits: databases and languages write 1e2, 100 and 100.0 as they like.
func number(s string) string {
	mantissa, exp, _ := strings.Cut(strings.ToLower(s), "e")
	e, _ := strconv.Atoi(exp)
	whole, frac, _ := strings.Cut(strings.TrimPrefix(mantissa, "-"), ".")
	digits := strings.TrimLeft(whole+frac, "0")
	e -= len(frac)
	for strings.HasSuffix(digits, "0") {
		digits, e = digits[:len(digits)-1], e+1
	}
	if digits == "" {
		return "0" // there is no negative zero in a database
	}
	sign := ""
	if strings.HasPrefix(mantissa, "-") {
		sign = "-"
	}
	switch point := len(digits) + e; {
	case e >= 0 && point <= 21:
		return sign + digits + strings.Repeat("0", e)
	case e < 0 && point > 0:
		return sign + digits[:point] + "." + digits[point:]
	case e < 0 && point > -6:
		return sign + "0." + strings.Repeat("0", -point) + digits
	default:
		rest := ""
		if len(digits) > 1 {
			rest = "." + digits[1:]
		}
		return fmt.Sprintf("%s%s%se%d", sign, digits[:1], rest, point-1)
	}
}

// encode writes JSON as JavaScript would, with <, > and & as they are.
func encode(v any) []byte {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		panic(err) // the suite's own values
	}
	return bytes.TrimSpace(b.Bytes())
}

func indent(v any) []byte {
	var b bytes.Buffer
	if err := json.Indent(&b, encode(v), "", "  "); err != nil {
		panic(err)
	}
	return b.Bytes()
}

func TestNumber(t *testing.T) {
	for in, want := range map[string]string{
		"0": "0", "-0": "0", "0.0e5": "0", "100": "100", "1e2": "100", "100.00": "100", "-1.50": "-1.5", "0.1": "0.1",
		"1e21": "1e21", "1000000000000000000000": "1e21", "12345678901234567890": "12345678901234567890",
		"1E-7": "1e-7", "0.0000001": "1e-7", "0.000001": "0.000001", "5e-324": "5e-324", "1.25e+30": "1.25e30",
	} {
		got := number(in)
		if got != want {
			t.Errorf("%s is written as %s, want %s", in, got, want)
		}
		a, _ := new(big.Rat).SetString(in)
		if b, ok := new(big.Rat).SetString(got); !ok || a.Cmp(b) != 0 {
			t.Errorf("%s became %s, which is another number", in, got)
		}
	}
}
