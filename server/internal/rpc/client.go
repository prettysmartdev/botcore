package rpc

import (
	"context"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type clientServer struct {
	cmds   *command.Commands
	access *command.Access
}

func messagesIn(in []*botcorev1.Message) []model.Message {
	out := make([]model.Message, 0, len(in))
	for _, m := range in {
		out = append(out, model.Message{Role: m.GetRole(), Text: m.GetText()})
	}
	return out
}

func messagesOut(in []model.Message) []*botcorev1.Message {
	out := make([]*botcorev1.Message, 0, len(in))
	for _, m := range in {
		out = append(out, &botcorev1.Message{Role: m.Role, Text: m.Text})
	}
	return out
}

func (s *clientServer) CreateThread(ctx context.Context, req *connect.Request[botcorev1.CreateThreadRequest]) (*connect.Response[botcorev1.CreateThreadResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	m := req.Msg
	th, cerr := s.cmds.CreateThread(ctx, id, m.GetScope(), m.GetLabels(), m.GetRuntime(), m.GetBot())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.CreateThreadResponse{ThreadId: th}), nil
}

func (s *clientServer) Submit(ctx context.Context, req *connect.Request[botcorev1.SubmitRequest]) (*connect.Response[botcorev1.SubmitResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	m := req.Msg
	var mode model.SubmitMode
	switch m.GetMode() {
	case botcorev1.SubmitMode_SUBMIT_MODE_UNSPECIFIED, botcorev1.SubmitMode_SUBMIT_MODE_QUEUE:
		mode = model.SubmitQueue
	case botcorev1.SubmitMode_SUBMIT_MODE_STEER:
		mode = model.SubmitSteer
	default:
		mode = model.SubmitMode(m.GetMode().String()) // which the command refuses
	}
	sent, cerr := s.cmds.Submit(ctx, id, m.GetThreadId(), messagesIn(m.GetInput()), m.GetKey(), mode)
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.SubmitResponse{TurnId: sent.Turn, Created: sent.Created, Steered: sent.Steered}), nil
}

func (s *clientServer) Answer(ctx context.Context, req *connect.Request[botcorev1.AnswerRequest]) (*connect.Response[botcorev1.AnswerResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	m := req.Msg
	ok, cerr := s.cmds.Answer(ctx, id, m.GetThreadId(), m.GetTurnId(), m.GetKey(), m.GetAnswer())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.AnswerResponse{Accepted: ok}), nil
}

func (s *clientServer) Cancel(ctx context.Context, req *connect.Request[botcorev1.CancelRequest]) (*connect.Response[botcorev1.CancelResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	m := req.Msg
	target := command.CancelTarget{Turn: m.GetTurnId(), Thread: m.GetThreadId(), Tree: m.GetTreeId()}
	if cerr := s.cmds.Cancel(ctx, id, target); cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.CancelResponse{}), nil
}

func (s *clientServer) Delete(ctx context.Context, req *connect.Request[botcorev1.DeleteRequest]) (*connect.Response[botcorev1.DeleteResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	if cerr := s.cmds.Delete(ctx, id, req.Msg.GetThreadId(), req.Msg.GetTree()); cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.DeleteResponse{}), nil
}

func (s *clientServer) ListEvents(ctx context.Context, req *connect.Request[botcorev1.ListEventsRequest]) (*connect.Response[botcorev1.ListEventsResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	m := req.Msg
	evs, last, cerr := s.cmds.ListEvents(ctx, id, m.GetThreadId(), m.GetAfterSeq(), int(m.GetLimit()))
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListEventsResponse{LastSeq: last}
	for _, e := range evs {
		out.Events = append(out.Events, eventOut(e))
	}
	return connect.NewResponse(out), nil
}

func eventOut(e model.Event) *botcorev1.Event {
	return &botcorev1.Event{ThreadId: e.ThreadID, Seq: e.Seq, TurnId: e.TurnID, StepKey: e.StepKey,
		Type: e.Type, Id: e.ID, Data: e.Data, Time: timestamppb.New(e.Time)}
}

func botOut(b model.Bot) *botcorev1.Bot {
	return &botcorev1.Bot{Name: b.Name, Version: int32(b.Version), Runtime: b.Runtime, Refs: b.Refs}
}

func (s *clientServer) PutBot(ctx context.Context, req *connect.Request[botcorev1.PutBotRequest]) (*connect.Response[botcorev1.PutBotResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	bot, created, cerr := s.cmds.PutBot(ctx, id, req.Msg.GetName(), req.Msg.GetRuntime(), req.Msg.GetRefs())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.PutBotResponse{Bot: botOut(bot), Created: created}), nil
}

func (s *clientServer) GetBot(ctx context.Context, req *connect.Request[botcorev1.GetBotRequest]) (*connect.Response[botcorev1.GetBotResponse], error) {
	id, err := identify(ctx, s.access, req.Header())
	if err != nil {
		return nil, err
	}
	bot, cerr := s.cmds.GetBot(ctx, id, req.Msg.GetName(), int(req.Msg.GetVersion()))
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	return connect.NewResponse(&botcorev1.GetBotResponse{Bot: botOut(bot)}), nil
}
