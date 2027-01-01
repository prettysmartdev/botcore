package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
)

const (
	versionHeader   = "Botcore-Protocol-Version"
	protocolVersion = "2"
)

// api calls the client service with the generated code, and so without an SDK.
type api struct {
	botcorev1connect.ClientServiceClient
}

// apiOf is the client service for the holder of a token.
func apiOf(url, version, token string) api {
	headers := func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			info, _ := connect.CallInfoForClientContext(ctx)
			info.RequestHeader().Set("Authorization", "Bearer "+token)
			info.RequestHeader().Set(versionHeader, version)
			return next(ctx, spec)
		}
	}
	// No limit for what botcore sends, as in the SDKs.
	return api{botcorev1connect.NewClientServiceClient(connect.NewClient(connecthttp.NewTransport(direct, url, connecthttp.WithReadMaxBytes(0)), headers))}
}

// call makes a call, and again while botcore is down. Every call that the suite
// makes in a scenario that kills botcore is safe to repeat.
func call[Req, Res any](ctx context.Context, fn func(context.Context, *Req) (*Res, error), req *Req) (*Res, error) {
	for {
		res, err := fn(ctx, req)
		if err == nil {
			return res, nil
		}
		if connect.CodeOf(err) != connect.CodeUnavailable { // a broken connection is that too
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func must[T any](v T, err error) func(t *testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

// codeOf returns botcore's code of an error, which travels in its details.
func codeOf(err error) botcorev1.ErrorCode {
	var ce *connect.Error
	if errors.As(err, &ce) {
		for _, d := range ce.Details() {
			if v, err := connectproto.UnmarshalErrorDetail(d); err == nil {
				if detail, ok := v.(*botcorev1.ErrorDetail); ok {
					return detail.GetCode()
				}
			}
		}
	}
	return botcorev1.ErrorCode_ERROR_CODE_UNSPECIFIED
}

// thread is a thread of a world, as a client sees it. name is what it is called
// in the record, and from says who told its id.
type thread struct {
	w    *world
	id   string
	name string
	from string
}

func (w *world) thread(name, runtime string) *thread {
	w.t.Helper()
	return w.create(name, &botcorev1.CreateThreadRequest{
		Scope: []string{"acme", "eng"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: w.runtime(runtime)}})
}

func (w *world) create(name string, req *botcorev1.CreateThreadRequest) *thread {
	w.t.Helper()
	res := must(call(w.ctx, w.api.CreateThread, req))(w.t)
	th := &thread{w: w, id: res.GetThreadId(), name: name, from: "the answer to CreateThread"}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.threads = append(w.threads, th)
	return th
}

func (th *thread) send(req *botcorev1.SubmitRequest) *botcorev1.SubmitResponse {
	th.w.t.Helper()
	req.ThreadId = th.id
	return must(call(th.w.ctx, th.w.api.Submit, req))(th.w.t)
}

func user(text string) []*botcorev1.Message {
	return []*botcorev1.Message{{Role: "user", Text: text}}
}

// submit queues a turn and returns its id.
func (th *thread) submit(text string) string {
	th.w.t.Helper()
	return th.send(&botcorev1.SubmitRequest{Input: user(text)}).GetTurnId()
}

// run queues a turn for the scripted runtime.
func (th *thread) run(ops ...op) string {
	th.w.t.Helper()
	return th.submit(th.w.script(ops...))
}

func (th *thread) steer(text string) *botcorev1.SubmitResponse {
	th.w.t.Helper()
	return th.send(&botcorev1.SubmitRequest{Input: user(text), Key: text, Mode: botcorev1.SubmitMode_SUBMIT_MODE_STEER})
}

func (th *thread) answer(turn, key, answer string) bool {
	th.w.t.Helper()
	return th.tryAnswer(turn, key, answer).GetAccepted()
}

func (th *thread) tryAnswer(turn, key, answer string) *botcorev1.AnswerResponse {
	th.w.t.Helper()
	return must(call(th.w.ctx, th.w.api.Answer, &botcorev1.AnswerRequest{
		ThreadId: th.id, TurnId: turn, Key: key, Answer: []byte(answer)}))(th.w.t)
}

func (w *world) cancel(turn string) {
	w.t.Helper()
	must(call(w.ctx, w.api.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TurnId{TurnId: turn}}))(w.t)
}

// events reads the whole log and checks that its numbers have no gaps.
func (th *thread) events() []*botcorev1.Event {
	th.w.t.Helper()
	var all []*botcorev1.Event
	for {
		page := must(call(th.w.ctx, th.w.api.ListEvents, &botcorev1.ListEventsRequest{ThreadId: th.id, AfterSeq: int64(len(all))}))(th.w.t)
		for _, e := range page.GetEvents() {
			all = append(all, e)
			if e.GetSeq() != int64(len(all)) {
				th.w.t.Fatalf("thread %s: event %d has number %d: a gap or a repeat", th.name, len(all), e.GetSeq())
			}
		}
		if int64(len(all)) >= page.GetLastSeq() || len(page.GetEvents()) == 0 {
			return all
		}
	}
}

// find returns the turn's events of a type. An empty turn means any.
func find(evs []*botcorev1.Event, turn, typ string) (out []*botcorev1.Event) {
	for _, e := range evs {
		if e.GetType() == typ && (turn == "" || e.GetTurnId() == turn) {
			out = append(out, e)
		}
	}
	return out
}

// await waits until the turn has n events of a type, and returns the nth.
func (th *thread) await(turn, typ string, n int) *botcorev1.Event {
	th.w.t.Helper()
	var got []*botcorev1.Event
	th.w.until(th.name+" to have an event "+typ, func() bool {
		got = find(th.events(), turn, typ)
		return len(got) >= n
	})
	return got[n-1]
}

type ending struct {
	Status string          `json:"status"`
	Error  string          `json:"error"`
	Result json.RawMessage `json:"result"`
}

// end waits for the end of a turn, and checks how it ended.
func (th *thread) end(turn, want string) ending {
	th.w.t.Helper()
	th.await(turn, "turn.ended", 1)
	ends := find(th.events(), turn, "turn.ended")
	var e ending
	if err := json.Unmarshal(ends[0].GetData(), &e); err != nil {
		th.w.t.Fatal(err)
	}
	if len(ends) != 1 || e.Status != want {
		th.w.t.Fatalf("a turn of %s ended %d times, as %s (%s); want once, as %s", th.name, len(ends), e.Status, e.Error, want)
	}
	return e
}

// holder reads who holds the thread, or "" for nobody, and whether it is idle.
func (th *thread) holder() (runner string, idle bool) {
	th.w.t.Helper()
	rows := th.w.d.query(th.w.ctx, "owner, CASE WHEN idle THEN 'idle' ELSE '' END FROM threads", "id", th.id, "")
	if len(rows) != 1 {
		th.w.t.Fatalf("thread %s is not there", th.name)
	}
	return th.w.unscoped(rows[0][0]), rows[0][1] != ""
}

// idleOn waits until a runner holds the thread between turns.
func (th *thread) idleOn(r *runner) {
	th.w.t.Helper()
	th.w.until(th.name+" to be idle on "+r.id, func() bool {
		owner, idle := th.holder()
		return owner == r.id && idle
	})
}

// released waits until nobody holds the thread.
func (th *thread) released() {
	th.w.t.Helper()
	th.w.until(th.name+" to be given up", func() bool { owner, _ := th.holder(); return owner == "" })
}
