package bus

import (
	"encoding/binary"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Text is a piece of a running step's text that isn't stored yet, with what a
// selector asks about its thread. The instance that got it from the runner has
// checked that the runner still has the thread, and Seen is what that check knew of
// the store. The feed of every instance decides by it whether the piece is still
// good when it arrives.
type Text struct {
	model.EarlyText
	Scope model.Scope
	Root  string
	Seen  store.Seen
}

// What a sealed message holds is the same for every carrier. Numbers are varints,
// and a string is its length and its bytes.
//
// A wake-up: the sender, the kinds, and the tenants that events were stored for.
//
// A piece of text: the sender, what its check saw (generation, place, deletes), the
// thread, turn, step, attempt and offset, the root, the tiers of the scope, and
// the text.
//
// A version that needs more puts it at the end, where an older one doesn't look. A
// change that an older one would misread takes a new sealVersion, which it drops.

const (
	// senderLen is how long the name is that an instance gives itself when it
	// starts. It only serves to know one's own messages.
	senderLen = 12
	// mostTenants is how many tenants a wake-up names. With more it names none,
	// which means any.
	mostTenants = 32
	// mostTiers is far more than a scope may have.
	mostTiers = 64
	// MostText is the longest piece that goes over a bus. A runner sends far
	// shorter ones, and a longer one waits for the log.
	MostText = 256 << 10
)

type writer struct{ b []byte }

func (w *writer) uint(n uint64) { w.b = binary.AppendUvarint(w.b, n) }
func (w *writer) int(n int64)   { w.b = binary.AppendVarint(w.b, n) }
func (w *writer) str(s string)  { w.uint(uint64(len(s))); w.b = append(w.b, s...) }
func (w *writer) raw(s string)  { w.b = append(w.b, s...) }
func (w *writer) strs(s []string) {
	w.uint(uint64(len(s)))
	for _, one := range s {
		w.str(one)
	}
}

// reader reads what writer wrote. After a mistake it returns zero values, and bad
// says so.
type reader struct {
	b   []byte
	bad bool
}

func (r *reader) uint() uint64 {
	n, size := binary.Uvarint(r.b)
	if size <= 0 {
		r.bad, r.b = true, nil
		return 0
	}
	r.b = r.b[size:]
	return n
}

func (r *reader) int() int64 {
	n, size := binary.Varint(r.b)
	if size <= 0 {
		r.bad, r.b = true, nil
		return 0
	}
	r.b = r.b[size:]
	return n
}

func (r *reader) raw(n uint64) string {
	if n > uint64(len(r.b)) {
		r.bad, r.b = true, nil
		return ""
	}
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}

func (r *reader) str() string { return r.raw(r.uint()) }

func (r *reader) strs(most int) []string {
	n := r.uint()
	if n > uint64(most) {
		r.bad, r.b = true, nil
		return nil
	}
	var out []string
	for range n {
		out = append(out, r.str())
	}
	return out
}

func encodeWake(from string, k Kind, tenants []string) []byte {
	w := &writer{}
	w.raw(from)
	w.uint(uint64(k))
	if len(tenants) > mostTenants {
		tenants = nil
	}
	w.strs(tenants)
	return w.b
}

// decodeWake leaves out kinds that it doesn't know, so versions can run beside
// each other.
func decodeWake(b []byte) (from string, k Kind, tenants []string, ok bool) {
	r := &reader{b: b}
	from = r.raw(senderLen)
	k = Kind(r.uint()) & all
	tenants = r.strs(mostTenants)
	return from, k, tenants, !r.bad
}

func encodeText(from string, t Text) []byte {
	w := &writer{b: make([]byte, 0, 160+len(t.Text))}
	w.raw(from)
	w.int(t.Seen.Generation)
	w.int(t.Seen.At.N)
	w.str(t.Seen.At.Thread)
	w.int(t.Seen.At.Seq)
	w.int(t.Seen.Deletes)
	w.str(t.Thread)
	w.str(t.Turn)
	w.str(t.Step)
	w.int(int64(t.Attempt))
	w.int(t.Offset)
	w.str(t.Root)
	w.strs(t.Scope)
	w.str(t.Text)
	return w.b
}

func decodeText(b []byte) (from string, t Text, ok bool) {
	r := &reader{b: b}
	from = r.raw(senderLen)
	t.Seen.Generation = r.int()
	t.Seen.At.N = r.int()
	t.Seen.At.Thread = r.str()
	t.Seen.At.Seq = r.int()
	t.Seen.Deletes = r.int()
	t.Thread = r.str()
	t.Turn = r.str()
	t.Step = r.str()
	t.Attempt = int(r.int())
	t.Offset = r.int()
	t.Root = r.str()
	t.Scope = r.strs(mostTiers)
	t.Text = r.str()
	return from, t, !r.bad && t.Thread != "" && t.Root != "" && len(t.Scope) > 0 && t.Attempt > 0 && t.Offset >= 0
}
