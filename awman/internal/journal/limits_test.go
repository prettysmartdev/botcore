package journal

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"
)

// modelInputOf is the input of a model call with nothing but these messages,
// and the name of none.
func modelInputOf(messages string) string {
	empty := sha256.Sum256([]byte("[]"))
	return fmt.Sprintf(`{"system":[],"system_sha256":"%x","messages":{"base":null,"new":[%s],"sha256":"%s"},"tools":[],"tools_sha256":"%x"}`,
		empty, messages, Hash{}, empty)
}

// times repeats a value with commas between.
func times(n int, value string) string {
	return strings.TrimSuffix(strings.Repeat(value+",", n), ",")
}

// peak is by how much the heap grows at most while f runs, in bytes. It looks
// every millisecond, so what is there for less than that can be missed.
func peak(f func()) uint64 {
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	before, most := m.HeapAlloc, m.HeapAlloc
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	for {
		select {
		case <-done:
			return most - before
		case <-time.After(time.Millisecond):
			runtime.ReadMemStats(&m)
			most = max(most, m.HeapAlloc)
		}
	}
}

// Whatever a body is made of, looking at it takes a few times the memory of the
// largest one.
func TestABodyOfManySmallValues(t *testing.T) {
	const room = maxBody - 1000
	tool := func(arguments string) []byte {
		return beginBody(Tool, "c", "pure", `{"name":"t","arguments":`+arguments+`}`)
	}
	model := func(messages string) []byte { return beginBody(Model, "m", "", modelInputOf(messages)) }
	chain := "400 the conversation of call m is not the one its `sha256` names"
	for _, test := range []struct {
		about string
		body  []byte
		want  string // its beginning
	}{
		{"numbers as messages", model(times(room/2, "0")), "400 the body cannot be read: it has more than 1000000 values"},
		{"empty messages", model(times(room/3, "{}")), "400 the body cannot be read: it has more than 1000000 values"},
		{"fewer of them", model(times(maxNew+1, "{}")), "400 the `input` of call m cannot be read: its `new`: it has more than 65536 messages"},
		{"a message that is a number", model("0"), "400 the `input` of call m cannot be read: its `new`: one of its messages is not an object"},
		{"as many as there may be", model(times(maxNew, "{}")), chain},
		{"many parts", model(`{"parts":[` + times(300_000, "0") + `]}`), chain},
		{"fields of arguments", tool("{" + times(room/5, `"":0`) + "}"), "400 the body cannot be read: it has more than 1000000 values"},
		{"fewer of them", tool("{" + times(maxFields+1, `"":0`) + "}"), "400 the `input` of call c cannot be read: it has more than 100000 fields"},
		{"fields of many objects", tool("[" + times(maxFields+1, `{"a":0}`) + "]"), "400 the `input` of call c cannot be read: it has more than 100000 fields"},
		{"as many as there may be", tool("{" + times(maxFields, `"abc":0`) + "}"), "run"},
		{"an array", tool("[" + times(300_000, "0") + "]"), "run"},
		{"a long string", tool(`"` + strings.Repeat(`\u0061`, room/6) + `"`), "run"},
		{"a long name", tool(`{"` + strings.Repeat(`\n`, room/2) + `":0}`), "run"},
		{"a long number", tool("0." + strings.Repeat("1", room)), "run"},
	} {
		log := newMemory()
		j := attempt(t, log)
		var got string
		grown := peak(func() { got = begins(j, test.body) })
		if grown > 8*maxBody {
			t.Errorf("%s: the heap grew by %d MiB for a body of %d KiB", test.about, grown>>20, len(test.body)>>10)
		}
		if !strings.HasPrefix(got, test.want) {
			t.Errorf("%s: got %.200s, want %s", test.about, got, test.want)
		}
	}
}

// Who waits for room gets it in turn, and who gives up leaves none behind.
func TestRoom(t *testing.T) {
	r := newRoom(10)
	never := context.Background()
	take := func(ctx context.Context, size int64) chan string {
		r.mu.Lock()
		n := len(r.waiting)
		r.mu.Unlock()
		c := in(func() string { return fmt.Sprint(r.take(ctx, size)) })
		for waits := false; !waits && len(c) == 0; time.Sleep(time.Millisecond) {
			r.mu.Lock()
			waits = len(r.waiting) > n
			r.mu.Unlock()
		}
		return c
	}
	want(t, "six of ten", get(t, "it", take(never, 6)), "<nil>")
	ctx, cancel := context.WithCancel(never)
	large := take(ctx, 9)
	small := take(never, 1)
	next := take(never, 9)
	still(t, "a small one behind a large one", small)
	cancel()
	want(t, "the large one", get(t, "it", large), "context canceled")
	want(t, "the small one", get(t, "it", small), "<nil>")
	still(t, "the next one", next)
	r.give(1)
	still(t, "the next one", next)
	r.give(6)
	want(t, "the next one", get(t, "it", next), "<nil>")
	want(t, "one that has given up already", get(t, "it", take(ctx, 1)), "context canceled")
	r.give(9)
	if r.free != 10 || len(r.waiting) != 0 {
		t.Errorf("%d are free and %d wait, want 10 and 0", r.free, len(r.waiting))
	}
}

// head sends the beginning of a request over a connection of its own, and leaves it
// open. size is how long its body claims to be.
func head(t *testing.T, url, token string, size int) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", strings.TrimPrefix(url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := fmt.Fprintf(c, "POST /v1/calls/begin HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n{", token, size); err != nil {
		t.Fatal(err)
	}
	return c
}

func (r *room) left() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.free
}

// Bodies that arrive slowly can't fill the memory, whatever their tokens. The one
// that finds no room waits until another one is done, and one run alone can't take
// all of it.
func TestRoomForBodies(t *testing.T) {
	s, url, _ := server(t)
	const other = "another-token-of-another-run"
	first := register(t, s, token, newMemory())
	register(t, s, other, newMemory())
	const each = maxHeld / maxBody
	for range each + 1 {
		head(t, url, token, maxBody)
	}
	for first.opened() < each+1 || first.held.left() > 0 {
		time.Sleep(time.Millisecond)
	}
	if free := s.reading.left(); free != maxRead-maxHeld {
		t.Errorf("%d bytes are free for others, want %d", free, maxRead-maxHeld)
	}
	if status, answer := ask(t, url, askBegin, "Bearer "+other, toolBody("c", "once")); answer != answerRun {
		t.Errorf("another run: %d %s", status, answer)
	}

	// Now there is no room for anyone.
	left := s.reading.left()
	if err := s.reading.take(t.Context(), left); err != nil {
		t.Fatal(err)
	}
	waits := in(func() string {
		_, answer := ask(t, url, askBegin, "Bearer "+other, toolBody("d", "once"))
		return answer
	})
	still(t, "a begin without room", waits)
	first.End()
	want(t, "a begin after the other run has ended", get(t, "it", waits), answerRun)
	s.reading.give(left)
	for first.held.left() < maxHeld || s.reading.left() < maxRead {
		time.Sleep(time.Millisecond)
	}
}

// What is held up in the Log takes no room from those that are being read.
func TestAnEndThatIsHeldLeavesTheRoom(t *testing.T) {
	s, url, _ := server(t)
	log := newMemory()
	a := register(t, s, token, log)
	if status, answer := ask(t, url, askBegin, "Bearer "+token, toolBody("c", "once")); answer != answerRun {
		t.Fatal(status, answer)
	}
	arrived, release := block(log, "store", "c")
	defer release()
	held := answers(t, url, askEnd, endBody("c", "1"))
	<-arrived
	if s.reading.left() != maxRead || s.parsing.left() != maxParsed {
		t.Error("it still has room that is for reading")
	}
	if a.held.left() == maxHeld {
		t.Error("its body doesn't count any more")
	}
	release()
	want(t, "the end", get(t, "the end", held), "No Content")
}

// An attempt that has done as much as it may begins nothing new. What it has done
// is still stored, and still replayed.
func TestHowMuchAnAttemptMayDo(t *testing.T) {
	const input = `{"id":"i","name":"t","arguments":{"n":1}}`
	for _, test := range []struct {
		about string
		// fill leaves the attempt with no room but for one more call.
		fill    func(j *Journal)
		refused string // after the call's name
	}{
		{"calls", func(j *Journal) {
			for i := len(j.calls); i < maxCalls-1; i++ {
				j.calls[id{Tool, fmt.Sprint(i)}] = &call{lock: make(chan struct{}, 1)}
			}
		}, " cannot run: this attempt of the run has begun 100000 calls, and may not have more"},
		{"bytes", func(j *Journal) { j.stored = maxStored - int64(len(input)) },
			" cannot run: the calls of this attempt of the run may have 4294967296 bytes of inputs and outputs in all, and it would have more"},
	} {
		log := newMemory()
		j := attempt(t, log)
		want(t, "done", begins(j, toolBody("done", "once")), "run")
		want(t, "its end", ends(j, endBody("done", "0")), "stored")
		want(t, "open", begins(j, toolBody("open", "once")), "run")
		want(t, "model/1", begins(j, modelBody("model/1", 0, message("a"))), "run")
		j.mu.Lock()
		test.fill(j)
		j.mu.Unlock()
		want(t, test.about+": the last one", begins(j, toolBody("last", "once")), "run")
		did := len(log.did)
		want(t, test.about+": one more", begins(j, toolBody("more", "once")), "429 call more"+test.refused)
		want(t, test.about+": a model call more", begins(j, modelBody("model/2", 1, message("a"), message("b"))), "429 call model/2"+test.refused)
		if len(log.did) != did {
			t.Errorf("%s: the log was asked %v", test.about, log.did[did:])
		}
		want(t, test.about+": the end of one more", ends(j, endBody("more", "1")), "409 call more never began in this run")
		want(t, test.about+": the end of open", ends(j, endBody("open", "1")), "stored")
		want(t, test.about+": the end of the last one", ends(j, endBody("last", `"`+strings.Repeat("x", 1000)+`"`)), "stored")
		want(t, test.about+": the end of model/1", ends(j, modelEnd("model/1", "[]", message("a"))), "stored")
		want(t, test.about+": done again", begins(j, toolBody("done", "once")), "replay 0")
	}
}

// Calls that are open don't let an attempt store without an end.
func TestHowMuchOpenCallsMayStore(t *testing.T) {
	log := newMemory()
	j := attempt(t, log)
	want(t, "a", begins(j, toolBody("a", "once")), "run")
	want(t, "b", begins(j, toolBody("b", "once")), "run")
	want(t, "model/1", begins(j, modelBody("model/1", 0, message("a"))), "run")
	j.stored = maxStored + maxLate - 1
	want(t, "the same question with another conversation", begins(j, modelBody("model/1", 0, message("b"))),
		"429 call model/1 cannot run: the calls of this attempt of the run may have 4294967296 bytes of inputs and outputs in all, and it would have more")
	want(t, "the end of a", ends(j, endBody("a", "1")), "stored")
	want(t, "the end of b", ends(j, endBody("b", "1")), "409 the output of call b cannot be stored: this attempt of the run has stored over 8589934592 bytes")
	want(t, "the end of a again", ends(j, endBody("a", "1")), "stored")
}
