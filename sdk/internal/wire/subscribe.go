package wire

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	minReconnect = time.Second
	maxReconnect = 5 * time.Second
)

// Selector says which threads a subscription covers. One field is set.
type Selector struct {
	Thread, Tree core.ThreadID
	Under        core.Scope
	AnyOf        []Selector
}

func (s Selector) proto() *botcorev1.Selector {
	switch {
	case s.Thread != "":
		return &botcorev1.Selector{Rule: &botcorev1.Selector_ThreadId{ThreadId: string(s.Thread)}}
	case s.Tree != "":
		return &botcorev1.Selector{Rule: &botcorev1.Selector_TreeId{TreeId: string(s.Tree)}}
	case s.AnyOf != nil:
		any := &botcorev1.AnyOf{}
		for _, p := range s.AnyOf {
			any.Selectors = append(any.Selectors, p.proto())
		}
		return &botcorev1.Selector{Rule: &botcorev1.Selector_AnyOf{AnyOf: any}}
	case len(s.Under) > 0:
		return &botcorev1.Selector{Rule: &botcorev1.Selector_Under{Under: &botcorev1.ScopePath{Tiers: s.Under}}}
	}
	return &botcorev1.Selector{} // which botcore refuses
}

// Subscribe says what to follow, and from where: after Cursor, or without one
// from the first event or from now on.
type Subscribe struct {
	Selector  Selector
	Cursor    string
	Beginning bool
}

// EarlyText is a piece of a step's text that isn't stored yet.
type EarlyText struct {
	Thread  core.ThreadID
	Turn    core.TurnID
	StepKey string
	Attempt int
	Offset  int64
	Text    string
}

// Update is one message of a subscription. Without an event or text, and with
// Reload false, it only moves the cursor.
type Update struct {
	Cursor string
	Event  *core.Event
	Text   *EarlyText
	Reload bool
	Live   bool
}

// ReaderDelay returns how long a reader waits before it connects again, after
// failed attempt number try, counted from 0. It is anywhere between nothing and a
// limit that doubles from minReconnect up to maxReconnect: when an instance
// stops, all its readers come at once, and have to be spread out from their first
// attempt on. random gives numbers from 0 up to 1. The SDK for TypeScript and
// /browser have the same numbers.
func ReaderDelay(try int, random func() float64) time.Duration {
	limit := maxReconnect
	if try < 16 {
		limit = min(minReconnect<<try, maxReconnect)
	}
	return time.Duration(random() * float64(limit))
}

// Subscribe hands updates to fn until it returns false, which is no error, or
// ctx ends. When the connection breaks, or botcore is unavailable or busy when it
// connects again, it goes on from the last cursor, for as long as it takes. Only if
// the very first connection can't be made, it gives up after a few seconds, or at
// once if botcore is busy. fn can take its time.
func (c *Conn) Subscribe(ctx context.Context, s Subscribe, fn func(Update) bool) error {
	if c.err != nil {
		return c.err
	}
	begun, first := time.Now(), true
	for try, connection := 0, 1; ; try, connection = try+1, connection+1 {
		more, opened := true, false
		err := c.subscribe(ctx, s, connection, func(u Update) bool {
			first, opened, try = false, true, -1
			if u.Cursor != "" {
				s.Cursor, s.Beginning = u.Cursor, false
			}
			more = fn(u)
			return more
		})
		switch {
		case !more:
			return nil
		case ctx.Err() != nil:
			return context.Cause(ctx)
		case !IsRetryable(err), first && (!IsPassing(err) || time.Since(begun) > clientRetryFor):
			return err
		}
		if opened {
			c.o.telemetry.restart()
		}
		if err := Sleep(ctx, ReaderDelay(max(try, 0), rand.Float64)); err != nil {
			return err
		}
	}
}

// subscribe makes one connection, the first being number 1, and follows it until it
// breaks. Its span ends when the first message is there: a stream can last for days,
// and a span shouldn't.
func (c *Conn) subscribe(ctx context.Context, sub Subscribe, connection int, fn func(Update) bool) (err error) {
	ctx, span := c.o.telemetry.Call(ctx, SpanSubscribe, Attrs{Thread: sub.Selector.Thread, Attempt: connection})
	connecting := true
	defer func() {
		if connecting {
			span.EndCall(ctx, &err)
		}
	}()
	req := &botcorev1.SubscribeRequest{Selector: sub.Selector.proto(), Cursor: sub.Cursor, Start: botcorev1.SubscribeStart_SUBSCRIBE_START_NOW}
	if sub.Beginning {
		req.Start = botcorev1.SubscribeStart_SUBSCRIBE_START_BEGINNING
	}
	stream, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	// Bound the opening separately: a dead dial must not keep a ready
	// service out of reach. After the first message, checkpoints distinguish
	// an established quiet stream from a dead connection.
	silence := time.AfterFunc(streamOpenTimeout, func() {
		stop(&TransportError{Err: errors.New("the subscription went silent")})
	})
	defer silence.Stop()
	s, err := c.client.Subscribe(ownCall(stream), req)
	if err != nil {
		return fromConnect(stream, err)
	}
	defer func() {
		stop(nil)
		_ = s.Close()
	}()
	for {
		msg, err := s.Receive()
		if err == io.EOF { // the end, and not an error that comes from one
			break
		}
		if err != nil {
			return fromConnect(stream, err)
		}
		silence.Stop() // the time that fn takes doesn't count
		if connecting {
			connecting = false
			span.EndCall(ctx, &err)
		}
		u, ok := fromUpdate(msg)
		if ok && !fn(u) {
			return nil
		}
		silence.Reset(silenceLimit)
	}
	return &TransportError{Err: io.EOF}
}

// fromUpdate reads a message. One of a kind that a newer botcore added still
// moves the cursor.
func fromUpdate(m *botcorev1.SubscribeResponse) (Update, bool) {
	u := Update{Cursor: m.GetCursor()}
	switch k := m.GetMessage().(type) {
	case *botcorev1.SubscribeResponse_Event:
		e := fromEvent(k.Event)
		u.Event = &e
	case *botcorev1.SubscribeResponse_EarlyText:
		t := k.EarlyText
		u.Text = &EarlyText{Thread: core.ThreadID(t.GetThreadId()), Turn: core.TurnID(t.GetTurnId()), StepKey: t.GetStepKey(),
			Attempt: int(t.GetAttempt()), Offset: t.GetOffset(), Text: t.GetText()}
	case *botcorev1.SubscribeResponse_Checkpoint:
		u.Live = k.Checkpoint.GetLive()
	case *botcorev1.SubscribeResponse_Reload:
		u.Reload = true
	}
	return u, u.Cursor != "" || u.Text != nil
}
