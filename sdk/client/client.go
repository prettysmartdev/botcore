// Package client is what an app or service uses to talk to botcore: create
// threads, send them input, answer their questions, cancel, delete and read
// their events, and define the bots that threads can start from.
//
// Errors that botcore reports match the values in core, such as
// core.ErrNotFound.
package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// Config says which botcore to talk to, and as whom.
type Config struct {
	// URL is botcore's base URL, such as "http://localhost:8080". One that can't
	// be used, for example without "http://", fails every call at once with
	// core.ErrInvalid. See Client.Err.
	URL string
	// Handler, instead of URL, is a botcore that runs in this process: what
	// Handler of package github.com/prettysmartdev/botcore/server returns. The
	// client talks to it in memory. No port is opened and no token is needed.
	// If it is set, URL and HTTPClient aren't used.
	Handler http.Handler
	// Token is a service token, or an admin token.
	Token string
	// Grant narrows what the token allows, for every call. Without it, the
	// token's own grant applies. See WithGrant.
	Grant *core.Grant
	// HTTPClient is optional.
	HTTPClient *http.Client
	// TracerProvider makes the client's spans, and MeterProvider its metrics. Both
	// are optional. The default is the global ones of OpenTelemetry, which record
	// nothing until the program sets others.
	//
	// Each call is a short span, such as "client.submit", below the one in the call's
	// ctx. botcore gets to know it, so a turn is in the trace of the code that submitted
	// it. That works without a provider too: then botcore gets the span in ctx itself.
	// No input or text of an error is in the client's spans. aspec/devops/operations.md in
	// the repository lists them all.
	//
	// A provider that panics is as if there were none. One that sends each span at once
	// holds up the calls, so use one that sends in batches.
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
}

// Client makes calls to botcore. It is safe for concurrent use.
//
// After a connection error, and while botcore is unavailable, a call is tried
// again for a few seconds if repeating it does no harm. Create, Submit without a
// key, Answer and Delete are tried once: if one of them returns a connection error or core.ErrUnavailable,
// botcore may or may not have handled it.
type Client struct{ conn *wire.Conn }

// New returns a Client. It doesn't connect until the first call.
func New(cfg Config) *Client {
	return &Client{conn: wire.New(wire.Options{URL: cfg.URL, Token: cfg.Token, HTTPClient: cfg.HTTPClient, Handler: cfg.Handler, Grant: cfg.Grant,
		TracerProvider: cfg.TracerProvider, MeterProvider: cfg.MeterProvider})}
}

// call begins the span of a call. End it with EndCall. The names of a scope or a
// runtime are only set after botcore has taken them: before that, they can be any
// text that the caller got from somewhere.
func (c *Client) call(ctx context.Context, name string, a wire.Attrs) (context.Context, wire.Span) {
	return c.conn.Telemetry().Call(ctx, name, a)
}

// Err says what is wrong with the Config that c was made with, or nil. It doesn't
// connect. An app can stop at once with it, and doesn't find out at its first
// call.
func (c *Client) Err() error { return c.conn.Err() }

// WithGrant returns a Client that makes its calls under a grant, such as the
// one that an app builds from a user's login. It is cheap enough to make one for
// each request: it shares c's connections.
//
// The grant must lie within what the token allows. If it asks for more, every
// call fails with core.ErrDenied. A call without the verb it needs fails the
// same way, and so does Create outside of the grant's scope. For every other
// call, a thread outside of it is core.ErrNotFound, as if it weren't there.
//
// The grant replaces one that c has and isn't compared with it, so don't give a
// Client to code that you don't trust.
func (c *Client) WithGrant(g core.Grant) *Client { return &Client{conn: c.conn.WithGrant(g)} }

// NewThread describes a thread to create.
type NewThread struct {
	// Scope is the thread's path of tenancy tiers. The first is the tenant.
	Scope  core.Scope
	Labels map[string]string
	// Runtime names the runtime that runs the thread. Set this or Bot.
	Runtime string
	// Bot names the bot the thread belongs to, which says what its runtime is.
	// The thread keeps the bot's newest version, also when the bot changes.
	Bot string
}

// Create makes a thread and returns its id.
func (c *Client) Create(ctx context.Context, n NewThread) (id core.ThreadID, err error) {
	ctx, span := c.call(ctx, wire.SpanCreate, wire.Attrs{})
	defer span.EndCall(ctx, &err)
	id, err = c.conn.CreateThread(ctx, wire.NewThread(n))
	if err == nil {
		span.Set(wire.Attrs{Thread: id})
	}
	return id, err
}

// Mode says what happens to input that arrives while a turn runs.
type Mode int

const (
	// Queue makes the input a new turn, which runs after the ones before it.
	Queue Mode = iota
	// Steer gives the input to the running turn, which reads it before its next
	// model call. If no turn is running, or its runtime can't steer, the input
	// becomes a new turn as with Queue.
	Steer
)

// Input is the input for one turn.
type Input struct {
	// Text is short for one message from the user. If Messages is set too, it
	// comes after them.
	Text     string
	Messages []core.Message
	// Key makes the submit safe to repeat: a second one with the same key
	// adds nothing and returns the first one's turn. If the first was not stored,
	// the repeat comes after what was submitted meanwhile.
	Key string
	// Mode is Queue unless set.
	Mode Mode
}

// Submitted is a turn in the queue, or the running turn that was steered.
type Submitted struct {
	Turn core.TurnID
	// Created is false if the key had been used, so nothing was added. That
	// can have been this same call, if its first try got through and the
	// connection broke before the answer.
	Created bool
	// Steered says that the input went to Turn while it was running. If that
	// turn ends without reading it, the input becomes a new turn.
	Steered bool
}

// Submit sends input to a thread and doesn't wait for the turn to run.
//
// While other writes have the thread, it waits for its place in the queue: about
// 10 seconds at most without a key, and with one 5 to 7.5 over several tries.
// After that it fails with core.ErrUnavailable. Repeat it with the same key then:
// the input is never stored twice.
//
// A repeat takes a new place in the order, also one that the SDK makes by itself,
// and comes after what was submitted to the thread meanwhile. If the order
// matters, wait for each Submit to succeed before the next.
func (c *Client) Submit(ctx context.Context, th core.ThreadID, in Input) (_ Submitted, err error) {
	if in.Mode != Queue && in.Mode != Steer {
		return Submitted{}, &core.Error{Code: core.CodeInvalid, Message: fmt.Sprintf("there is no submit mode %d", in.Mode)}
	}
	messages := in.Messages
	if in.Text != "" {
		messages = append(messages[:len(messages):len(messages)], core.Message{Role: "user", Text: in.Text})
	}
	mode := "queue"
	if in.Mode == Steer {
		mode = "steer"
	}
	ctx, span := c.call(ctx, wire.SpanSubmit, wire.Attrs{Thread: th, Mode: mode})
	defer span.EndCall(ctx, &err)
	got, err := c.conn.Submit(ctx, wire.Submit{Thread: th, Input: messages, Key: in.Key, Steer: in.Mode == Steer})
	if err == nil {
		span.Set(wire.Attrs{Turn: got.Turn, Outcome: outcome(got)})
	}
	return Submitted(got), err
}

// outcome is where a submit went, in one word for its span.
func outcome(s wire.Submitted) string {
	switch {
	case !s.Created:
		return "repeated"
	case s.Steered:
		return "steered"
	}
	return "queued"
}

// Answer answers a question that a turn asked. key is the one in the "question"
// event, and answer is sent as JSON. Botcore doesn't take an answer that nobody
// would read, and that is no error.
func (c *Client) Answer(ctx context.Context, th core.ThreadID, turn core.TurnID, key string, answer any) (_ Answered, err error) {
	raw, err := json.Marshal(answer)
	if err != nil {
		return Answered{}, fmt.Errorf("encoding the answer: %w", err)
	}
	ctx, span := c.call(ctx, wire.SpanAnswer, wire.Attrs{Thread: th, Turn: turn})
	defer span.EndCall(ctx, &err)
	got, err := c.conn.Answer(ctx, th, turn, key, raw)
	if got.Accepted {
		span.Set(wire.Attrs{Outcome: "accepted"})
	} else {
		span.Set(wire.Attrs{Outcome: got.Refusal})
	}
	return Answered(got), err
}

// Answered is what became of an answer.
type Answered struct {
	// Accepted is true if the turn gets the answer.
	Accepted bool
	// Refusal is why it wasn't accepted: RefusedAnswered, RefusedExpired or
	// RefusedTurnEnded. It is empty if it was, or if botcore gives a reason that
	// this version doesn't know.
	Refusal string
}

const (
	// RefusedAnswered means that the question had an answer. The first one stands.
	RefusedAnswered = "answered"
	// RefusedExpired means that nobody answered in time, and the turn went on
	// without. The log has a "question.expired" event.
	RefusedExpired = "expired"
	// RefusedTurnEnded means that the turn that asked has ended.
	RefusedTurnEnded = "turn_ended"
)

// CancelTurn cancels one turn.
func (c *Client) CancelTurn(ctx context.Context, turn core.TurnID) (err error) {
	ctx, span := c.call(ctx, wire.SpanCancel, wire.Attrs{Turn: turn})
	defer span.EndCall(ctx, &err)
	return c.conn.CancelTurn(ctx, turn)
}

// CancelThread cancels every unfinished turn of a thread.
func (c *Client) CancelThread(ctx context.Context, th core.ThreadID) (err error) {
	ctx, span := c.call(ctx, wire.SpanCancel, wire.Attrs{Thread: th})
	defer span.EndCall(ctx, &err)
	return c.conn.CancelThread(ctx, th)
}

// CancelTree cancels every unfinished turn of a thread and of all threads below
// it.
func (c *Client) CancelTree(ctx context.Context, root core.ThreadID) (err error) {
	ctx, span := c.call(ctx, wire.SpanCancel, wire.Attrs{Thread: root})
	defer span.EndCall(ctx, &err)
	return c.conn.CancelTree(ctx, root)
}

// Delete deletes a thread with its log. It returns core.ErrHasChildren if the
// thread has children; use DeleteTree for those.
func (c *Client) Delete(ctx context.Context, th core.ThreadID) error {
	return c.delete(ctx, th, false)
}

// DeleteTree deletes a thread and every thread below it.
func (c *Client) DeleteTree(ctx context.Context, th core.ThreadID) error {
	return c.delete(ctx, th, true)
}

func (c *Client) delete(ctx context.Context, th core.ThreadID, tree bool) (err error) {
	ctx, span := c.call(ctx, wire.SpanDelete, wire.Attrs{Thread: th})
	defer span.EndCall(ctx, &err)
	return c.conn.Delete(ctx, th, tree)
}

// Page is part of a thread's log.
type Page struct {
	Events []core.Event
	// LastSeq is where the log ended when the page was read. There is more to
	// read if the last event's Seq is below it.
	LastSeq int64
}

// Events reads up to limit events that come after the given number. Use 0 for
// after to read from the start, and 0 for limit to get botcore's default.
func (c *Client) Events(ctx context.Context, th core.ThreadID, after int64, limit int) (_ Page, err error) {
	ctx, span := c.call(ctx, wire.SpanEvents, wire.Attrs{Thread: th})
	defer span.EndCall(ctx, &err)
	events, last, err := c.conn.ListEvents(ctx, th, after, limit)
	return Page{Events: events, LastSeq: last}, err
}

// Bot is one version of a shared definition that threads can start from. Every
// change is a new version, and a thread keeps the one it started with.
type Bot struct {
	Name    string
	Version int
	// Runtime names the runtime that runs the bot's threads.
	Runtime string
	// Refs are what its threads start with. A thread's own refs win over them.
	Refs map[string]string
}

// NewBot describes a bot to store.
type NewBot struct {
	Name    string
	Runtime string
	// Refs are opaque to botcore. A value is at most 4 KB.
	Refs map[string]string
}

// PutBot stores a new version of a bot, and makes the bot if there is none by
// that name. If the newest version has the same runtime and refs, nothing is
// stored, created is false and that version is returned. So a service can call
// it each time it starts.
//
// created can also be false if this same call stored the version, when its first
// try got through and the connection broke before the answer.
func (c *Client) PutBot(ctx context.Context, n NewBot) (b Bot, created bool, err error) {
	ctx, span := c.call(ctx, wire.SpanPutBot, wire.Attrs{})
	defer span.EndCall(ctx, &err)
	got, created, err := c.conn.PutBot(ctx, n.Name, n.Runtime, n.Refs)
	return Bot(got), created, err
}

// GetBot reads one version of a bot. Use 0 for the newest.
func (c *Client) GetBot(ctx context.Context, name string, version int) (_ Bot, err error) {
	ctx, span := c.call(ctx, wire.SpanGetBot, wire.Attrs{})
	defer span.EndCall(ctx, &err)
	got, err := c.conn.GetBot(ctx, name, version)
	return Bot(got), err
}

// IsUnreachable reports whether err says that botcore couldn't be reached or that
// the connection broke. It isn't known whether botcore handled the call. If
// botcore was reached and its database was not, that is core.ErrUnavailable
// instead.
func IsUnreachable(err error) bool { return wire.IsTransport(err) }

// IsRetryable reports whether the same call can work later without a change:
// botcore can't be reached, is unavailable or is busy. Wait before you try
// again, longer each time. For every other error, a retry fails the same way.
//
// It doesn't say that a retry does no harm. Unless the error is core.ErrBusy,
// the call may have taken effect, so repeat a Submit only with the same Key, and
// look first before you repeat a Create, an Answer or a Delete.
func IsRetryable(err error) bool { return wire.IsRetryable(err) }
