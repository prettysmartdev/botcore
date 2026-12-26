package wire

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// NewThread is what CreateThread sends. Either Runtime or Bot is set.
type NewThread struct {
	Scope        core.Scope
	Labels       map[string]string
	Runtime, Bot string
}

// CreateThread makes a thread. It isn't repeated: a second call would make a
// second thread.
func (c *Conn) CreateThread(ctx context.Context, n NewThread) (core.ThreadID, error) {
	req := &botcorev1.CreateThreadRequest{Scope: n.Scope, Labels: n.Labels}
	switch {
	case n.Runtime != "" && n.Bot != "":
		// The schema can only carry one of them.
		return "", &core.Error{Code: core.CodeInvalid, Message: "a thread takes a runtime or a bot, not both"}
	case n.Bot != "":
		req.Agent = &botcorev1.CreateThreadRequest_Bot{Bot: n.Bot}
	case n.Runtime != "":
		req.Agent = &botcorev1.CreateThreadRequest_Runtime{Runtime: n.Runtime}
	}
	res, err := once(ctx, c, c.client.CreateThread, req)
	return core.ThreadID(res.GetThreadId()), err
}

// Submit is input for a thread.
type Submit struct {
	Thread core.ThreadID
	Input  []core.Message
	Key    string
	// Steer sends the input to the running turn, if there is one that can take
	// it. Otherwise it is queued like any other.
	Steer bool
}

// Submitted is where the input went.
type Submitted struct {
	Turn             core.TurnID
	Created, Steered bool
}

// Submit queues a turn, or steers the running one. It is repeated after a
// transport error only if it has a key.
func (c *Conn) Submit(ctx context.Context, s Submit) (Submitted, error) {
	req := &botcorev1.SubmitRequest{
		ThreadId: string(s.Thread), Input: toMessages(s.Input), Key: s.Key, Mode: botcorev1.SubmitMode_SUBMIT_MODE_QUEUE,
	}
	if s.Steer {
		req.Mode = botcorev1.SubmitMode_SUBMIT_MODE_STEER
	}
	var res *botcorev1.SubmitResponse
	var err error
	if s.Key == "" {
		res, err = once(ctx, c, c.client.Submit, req)
	} else {
		res, err = repeat(ctx, c, clientRetryFor, c.client.Submit, req)
	}
	return Submitted{Turn: core.TurnID(res.GetTurnId()), Created: res.GetCreated(), Steered: res.GetSteered()}, err
}

// Answer answers a question. It isn't repeated: if the first call got through
// and its response was lost, the second would report "not accepted" for an
// answer that was.
func (c *Conn) Answer(ctx context.Context, th core.ThreadID, turn core.TurnID, key string, answer json.RawMessage) (Answered, error) {
	res, err := once(ctx, c, c.client.Answer, &botcorev1.AnswerRequest{
		ThreadId: string(th), TurnId: string(turn), Key: key, Answer: answer,
	})
	return Answered{Accepted: res.GetAccepted(), Refusal: refusals[res.GetRefusal()]}, err
}

// Answered says whether an answer was taken, and if not, why.
type Answered struct {
	Accepted bool
	Refusal  string
}

var refusals = map[botcorev1.AnswerRefusal]string{
	botcorev1.AnswerRefusal_ANSWER_REFUSAL_ANSWERED:   "answered",
	botcorev1.AnswerRefusal_ANSWER_REFUSAL_EXPIRED:    "expired",
	botcorev1.AnswerRefusal_ANSWER_REFUSAL_TURN_ENDED: "turn_ended",
}

// CancelTurn cancels one turn.
func (c *Conn) CancelTurn(ctx context.Context, turn core.TurnID) error {
	return c.cancel(ctx, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TurnId{TurnId: string(turn)}})
}

// CancelThread cancels every unfinished turn of a thread.
func (c *Conn) CancelThread(ctx context.Context, th core.ThreadID) error {
	return c.cancel(ctx, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_ThreadId{ThreadId: string(th)}})
}

// CancelTree cancels every unfinished turn of a thread and of all threads
// below it.
func (c *Conn) CancelTree(ctx context.Context, root core.ThreadID) error {
	return c.cancel(ctx, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TreeId{TreeId: string(root)}})
}

func (c *Conn) cancel(ctx context.Context, req *botcorev1.CancelRequest) error {
	_, err := repeat(ctx, c, clientRetryFor, c.client.Cancel, req)
	return err
}

// Delete deletes a thread and, if tree is set, every thread below it. It isn't
// repeated: a second call would report "not found" for a delete that worked.
func (c *Conn) Delete(ctx context.Context, th core.ThreadID, tree bool) error {
	_, err := once(ctx, c, c.client.Delete, &botcorev1.DeleteRequest{ThreadId: string(th), Tree: tree})
	return err
}

// Bot is one version of a shared definition that threads can start from.
type Bot struct {
	Name    string
	Version int
	Runtime string
	Refs    map[string]string
}

func fromBot(b *botcorev1.Bot) Bot {
	return Bot{Name: b.GetName(), Version: int(b.GetVersion()), Runtime: b.GetRuntime(), Refs: b.GetRefs()}
}

// PutBot stores a new version of a bot, unless the newest is the same. That is
// why it can be repeated: a second call finds the version the first one stored.
// It then reports created as false.
func (c *Conn) PutBot(ctx context.Context, name, runtime string, refs map[string]string) (b Bot, created bool, err error) {
	res, err := repeat(ctx, c, clientRetryFor, c.client.PutBot, &botcorev1.PutBotRequest{Name: name, Runtime: runtime, Refs: refs})
	if err != nil {
		return Bot{}, false, err
	}
	return fromBot(res.GetBot()), res.GetCreated(), nil
}

// GetBot reads a version of a bot, or the newest one if version is 0.
func (c *Conn) GetBot(ctx context.Context, name string, version int) (Bot, error) {
	res, err := repeat(ctx, c, clientRetryFor, c.client.GetBot, &botcorev1.GetBotRequest{Name: name, Version: clamp(version)})
	if err != nil {
		return Bot{}, err
	}
	return fromBot(res.GetBot()), nil
}

// clamp keeps a number that doesn't fit the schema from turning into another
// valid one.
func clamp(n int) int32 { return int32(max(math.MinInt32, min(n, math.MaxInt32))) }

// ListEvents reads one page of a thread's log, and says where the log ends.
func (c *Conn) ListEvents(ctx context.Context, th core.ThreadID, after int64, limit int) (events []core.Event, lastSeq int64, err error) {
	return c.listEvents(ctx, clientRetryFor, &botcorev1.ListEventsRequest{ThreadId: string(th), AfterSeq: after, Limit: clamp(limit)})
}

func (c *Conn) listEvents(ctx context.Context, limit time.Duration, req *botcorev1.ListEventsRequest) (events []core.Event, lastSeq int64, err error) {
	res, err := repeat(ctx, c, limit, c.client.ListEvents, req)
	if err != nil {
		return nil, 0, err
	}
	events = make([]core.Event, 0, len(res.GetEvents()))
	for _, e := range res.GetEvents() {
		events = append(events, fromEvent(e))
	}
	return events, res.GetLastSeq(), nil
}

func fromEvent(e *botcorev1.Event) core.Event {
	return core.Event{
		Thread:  core.ThreadID(e.GetThreadId()),
		Seq:     e.GetSeq(),
		Turn:    core.TurnID(e.GetTurnId()),
		StepKey: e.GetStepKey(),
		Type:    e.GetType(),
		ID:      e.GetId(),
		Data:    rawJSON(e.GetData()),
		Time:    e.GetTime().AsTime(),
	}
}

func toMessages(in []core.Message) []*botcorev1.Message {
	out := make([]*botcorev1.Message, 0, len(in))
	for _, m := range in {
		out = append(out, &botcorev1.Message{Role: m.Role, Text: m.Text})
	}
	return out
}

func fromMessages(in []*botcorev1.Message) []core.Message {
	out := make([]core.Message, 0, len(in))
	for _, m := range in {
		out = append(out, core.Message{Role: m.GetRole(), Text: m.GetText()})
	}
	return out
}

// rawJSON makes absent data nil, because an empty json.RawMessage that isn't
// nil can't be encoded again.
func rawJSON(b []byte) json.RawMessage {
	if len(b) == 0 {
		return nil
	}
	return b
}

// ErrorText makes free text, such as another program's error message or a
// step's text, safe to store: a protobuf string has to be valid UTF-8, and a database refuses the
// zero character.
func ErrorText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}

// Unreached is the stored text of an error that says that botcore couldn't be
// reached. The SDK for TypeScript stores the same.
const Unreached = "can't reach botcore"

// StoredText is the text of an error as it goes into a thread's log, where
// everyone who can read the thread sees it. An error that says that botcore
// couldn't be reached names the address that was tried, which is for the
// runner's own log, so only Unreached is stored of it.
func StoredText(err error) string {
	if IsTransport(err) {
		return Unreached
	}
	return ErrorText(err.Error())
}

// shortError is how many bytes ShortError leaves of a text.
const shortError = 900

// ShortError cuts the text of an error that botcore refused, which knows how much
// it stores and doesn't tell. The start says most, and an error that isn't stored
// at all makes the work run again. The SDK for TypeScript cuts at the same byte.
func ShortError(s string) string {
	s = ErrorText(s)
	if len(s) <= shortError {
		return s
	}
	return fmt.Sprintf("%s… (cut, it had %d bytes)", strings.ToValidUTF8(s[:shortError], ""), len(s))
}
