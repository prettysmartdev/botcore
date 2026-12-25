package rpc

import (
	"context"

	"connectrpc.com/connect"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var threadStatuses = map[model.ThreadStatus]botcorev1.ThreadStatus{
	model.ThreadIdle:    botcorev1.ThreadStatus_THREAD_STATUS_IDLE,
	model.ThreadQueued:  botcorev1.ThreadStatus_THREAD_STATUS_QUEUED,
	model.ThreadRunning: botcorev1.ThreadStatus_THREAD_STATUS_RUNNING,
	model.ThreadParked:  botcorev1.ThreadStatus_THREAD_STATUS_PARKED,
}

func threadStatusIn(s botcorev1.ThreadStatus) model.ThreadStatus {
	if s == botcorev1.ThreadStatus_THREAD_STATUS_UNSPECIFIED {
		return ""
	}
	for in, out := range threadStatuses {
		if out == s {
			return in
		}
	}
	return model.ThreadStatus(s.String()) // which the command refuses
}

func (s *clientServer) ListThreads(ctx context.Context, req *connect.Request[botcorev1.ListThreadsRequest]) (*connect.Response[botcorev1.ListThreadsResponse], error) {
	id := caller(ctx)
	m := req.Msg
	f := command.ThreadFilter{Runtime: m.GetRuntime(), Status: threadStatusIn(m.GetStatus()), IDPrefix: m.GetIdPrefix()}
	if m.GetUnder() != nil { // one without tiers is a mistake, and not no filter
		f.Under = append(model.Scope{}, m.GetUnder().GetTiers()...)
	}
	list, cerr := s.cmds.ListThreads(ctx, id, f, int(m.GetLimit()), m.GetPageToken())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListThreadsResponse{NextPageToken: list.Next}
	for _, t := range list.Threads {
		out.Threads = append(out.Threads, &botcorev1.ThreadSummary{Id: t.ID, Scope: t.Scope, Runtime: t.Runtime,
			Bot: t.Bot, BotVersion: int32(t.BotVersion), Status: threadStatuses[t.Status], UnfinishedTurns: int32(t.Unfinished),
			RuntimeVersion: t.RuntimeVersion, QuestionOpen: t.QuestionOpen, RunnerId: t.Owner, LeaseExpired: t.LeaseExpired,
			CreatedAt: timestamppb.New(t.CreatedAt), ActiveAt: timestamppb.New(t.ActiveAt)})
	}
	return connect.NewResponse(out), nil
}

func (s *clientServer) ListRunners(ctx context.Context, req *connect.Request[botcorev1.ListRunnersRequest]) (*connect.Response[botcorev1.ListRunnersResponse], error) {
	id := caller(ctx)
	list, cerr := s.cmds.ListRunners(ctx, id, int(req.Msg.GetLimit()), req.Msg.GetPageToken())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListRunnersResponse{NextPageToken: list.Next}
	for _, r := range list.Runners {
		runner := &botcorev1.ConnectedRunner{Id: r.Name, TokenId: r.Token, Tenants: r.Tenants,
			MaxThreads: int32(r.MaxTurns), HeldThreads: int32(r.Held), InstanceId: r.Instance, ProtocolVersion: r.Protocol,
			ConnectedAt: timestamppb.New(r.ConnectedAt), SeenAt: timestamppb.New(r.SeenAt)}
		for _, rt := range r.Runtimes {
			runner.Runtimes = append(runner.Runtimes, &botcorev1.RuntimeInfo{Name: rt.Name, Version: rt.Version,
				Capabilities: &botcorev1.Capabilities{Replay: rt.Replay, Steer: rt.Steer, Park: rt.Park}})
		}
		out.Runners = append(out.Runners, runner)
	}
	return connect.NewResponse(out), nil
}
