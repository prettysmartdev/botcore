package wiretest

import (
	"context"
	"strconv"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// lists is what the list calls return and were asked for.
type lists struct {
	threads []wire.ThreadSummary
	runners []wire.ConnectedRunner
	queries []wire.ThreadQuery
	turns   []wire.TurnSummary
	more    map[string][]wire.TurnSummary
	asked   []TurnQuery
}

// SetLists sets what ListThreads and ListRunners return, in pages of two unless
// asked for fewer. They don't filter.
func (s *Server) SetLists(threads []wire.ThreadSummary, runners []wire.ConnectedRunner) {
	s.record(func() { s.lists.threads, s.lists.runners = threads, runners })
}

// Queries returns what ListThreads was asked for.
func (s *Server) Queries() []wire.ThreadQuery { return recorded(s, &s.lists.queries) }

func page[T any](all []T, token string, limit int32) ([]T, string, error) {
	from := 0
	if token != "" {
		var err error
		if from, err = strconv.Atoi(token); err != nil || from > len(all) {
			return nil, "", core.ErrInvalid
		}
	}
	to := min(from+2, len(all))
	if limit > 0 {
		to = min(to, from+int(limit))
	}
	if to == len(all) {
		return all[from:], "", nil
	}
	return all[from:to], strconv.Itoa(to), nil
}

var statuses = map[string]botcorev1.ThreadStatus{
	"idle": botcorev1.ThreadStatus_THREAD_STATUS_IDLE, "queued": botcorev1.ThreadStatus_THREAD_STATUS_QUEUED,
	"running": botcorev1.ThreadStatus_THREAD_STATUS_RUNNING, "parked": botcorev1.ThreadStatus_THREAD_STATUS_PARKED,
	"new": 99, // one that the SDK doesn't know
}

func (s clientService) ListThreads(_ context.Context, req *connect.Request[botcorev1.ListThreadsRequest]) (*connect.Response[botcorev1.ListThreadsResponse], error) {
	if err := s.enter("ListThreads"); err != nil {
		return nil, toError(err)
	}
	m := req.Msg
	q := wire.ThreadQuery{Runtime: m.GetRuntime(), IDPrefix: m.GetIdPrefix(), Limit: int(m.GetLimit()), Page: m.GetPageToken()}
	if m.GetUnder() != nil {
		q.Under = append(core.Scope{}, m.GetUnder().GetTiers()...)
	}
	for name, status := range statuses {
		if status == m.GetStatus() {
			q.Status = name
		}
	}
	var all []wire.ThreadSummary
	s.record(func() {
		s.lists.queries = append(s.lists.queries, q)
		all = s.lists.threads
	})
	some, next, err := page(all, q.Page, m.GetLimit())
	if err != nil {
		return nil, toError(err)
	}
	out := &botcorev1.ListThreadsResponse{NextPageToken: next}
	for _, t := range some {
		out.Threads = append(out.Threads, &botcorev1.ThreadSummary{Id: string(t.ID), Scope: t.Scope, Runtime: t.Runtime, Bot: t.Bot, BotVersion: int32(t.BotVersion),
			Status: statuses[t.Status], UnfinishedTurns: int32(t.UnfinishedTurns), RuntimeVersion: t.RuntimeVersion, QuestionOpen: t.QuestionOpen,
			RunnerId: t.Runner, LeaseExpired: t.LeaseExpired, CreatedAt: timestamppb.New(t.Created), ActiveAt: timestamppb.New(t.Active)})
	}
	return connect.NewResponse(out), nil
}

func (s clientService) ListRunners(_ context.Context, req *connect.Request[botcorev1.ListRunnersRequest]) (*connect.Response[botcorev1.ListRunnersResponse], error) {
	if err := s.enter("ListRunners"); err != nil {
		return nil, toError(err)
	}
	var all []wire.ConnectedRunner
	s.record(func() { all = s.lists.runners })
	some, next, err := page(all, req.Msg.GetPageToken(), req.Msg.GetLimit())
	if err != nil {
		return nil, toError(err)
	}
	out := &botcorev1.ListRunnersResponse{NextPageToken: next}
	for _, r := range some {
		runner := &botcorev1.ConnectedRunner{Id: r.ID, TokenId: r.Token, Tenants: r.Tenants, MaxThreads: int32(r.MaxThreads), HeldThreads: int32(r.HeldThreads),
			ConnectedAt: timestamppb.New(r.Connected), SeenAt: timestamppb.New(r.Seen), InstanceId: r.Instance, ProtocolVersion: r.Protocol}
		for _, rt := range r.Runtimes {
			runner.Runtimes = append(runner.Runtimes, &botcorev1.RuntimeInfo{Name: rt.Name, Version: rt.Version,
				Capabilities: &botcorev1.Capabilities{Replay: rt.Replay, Steer: rt.Steer, Park: rt.Park}})
		}
		out.Runners = append(out.Runners, runner)
	}
	return connect.NewResponse(out), nil
}
