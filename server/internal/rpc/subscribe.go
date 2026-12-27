package rpc

import (
	"context"

	"connectrpc.com/connect/v2"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func (s *clientServer) Subscribe(ctx context.Context, m *botcorev1.SubscribeRequest, stream botcorev1connect.ClientServiceSubscribeServerStream) error {
	id := caller(ctx)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.stopping, cancel)()
	from := command.SubscribeFrom{Cursor: m.GetCursor(), Beginning: m.GetStart() == botcorev1.SubscribeStart_SUBSCRIBE_START_BEGINNING}
	sink := &eventStream{stream: stream}
	cerr := s.cmds.Subscribe(ctx, id, selectorIn(m.GetSelector(), 0), from, sink)
	switch {
	case s.stopping.Err() != nil:
		return errStopping()
	case ctx.Err() != nil: // the reader left
		return connect.NewError(connect.CodeUnavailable, ctx.Err().Error())
	case sink.err != nil:
		return sink.err
	}
	return toConnect(cerr)
}

// selectorIn reads a selector. An empty one or one that is nested very deep
// becomes one that the command refuses.
func selectorIn(m *botcorev1.Selector, depth int) model.Selector {
	switch r := m.GetRule().(type) {
	case *botcorev1.Selector_ThreadId:
		return model.Selector{Thread: r.ThreadId}
	case *botcorev1.Selector_TreeId:
		return model.Selector{Tree: r.TreeId}
	case *botcorev1.Selector_Under:
		return model.Selector{Under: r.Under.GetTiers()}
	case *botcorev1.Selector_AnyOf:
		if depth > 10 {
			return model.Selector{}
		}
		var out model.Selector
		for _, s := range r.AnyOf.GetSelectors() {
			out.AnyOf = append(out.AnyOf, selectorIn(s, depth+1))
		}
		return out
	}
	return model.Selector{}
}

// eventStream is a subscriber's stream as a command.EventSink.
type eventStream struct {
	stream botcorev1connect.ClientServiceSubscribeServerStream
	err    error // why it can't be written to
}

func (s *eventStream) send(m *botcorev1.SubscribeResponse) error {
	s.err = s.stream.Send(m)
	return s.err
}

func (s *eventStream) Event(e model.Event, cursor model.Cursor) error {
	return s.send(&botcorev1.SubscribeResponse{Cursor: cursor.String(),
		Message: &botcorev1.SubscribeResponse_Event{Event: eventOut(e)}})
}

func (s *eventStream) Text(t model.EarlyText) error {
	return s.send(&botcorev1.SubscribeResponse{Message: &botcorev1.SubscribeResponse_EarlyText{EarlyText: &botcorev1.EarlyText{
		ThreadId: t.Thread, TurnId: t.Turn, StepKey: t.Step, Attempt: int32(t.Attempt), Offset: t.Offset, Text: t.Text}}})
}

func (s *eventStream) Checkpoint(cursor model.Cursor, live bool) error {
	return s.send(&botcorev1.SubscribeResponse{Cursor: cursor.String(),
		Message: &botcorev1.SubscribeResponse_Checkpoint{Checkpoint: &botcorev1.Checkpoint{Live: live}}})
}

func (s *eventStream) Reload(cursor model.Cursor) error {
	return s.send(&botcorev1.SubscribeResponse{Cursor: cursor.String(),
		Message: &botcorev1.SubscribeResponse_Reload{Reload: &botcorev1.Reload{}}})
}
