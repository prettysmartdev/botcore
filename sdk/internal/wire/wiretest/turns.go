package wiretest

import (
	"context"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// TurnQuery is what ListTurns was asked for.
type TurnQuery struct {
	Thread core.ThreadID
	Limit  int
	Page   string
}

// SetTurns sets what ListTurns returns, in pages of two unless asked for fewer. A
// page token that is a key of more gives those turns instead.
func (s *Server) SetTurns(turns []wire.TurnSummary, more map[string][]wire.TurnSummary) {
	s.record(func() { s.lists.turns, s.lists.more = turns, more })
}

// TurnQueries returns what ListTurns was asked for.
func (s *Server) TurnQueries() []TurnQuery { return recorded(s, &s.lists.asked) }

var turnStatuses = map[string]botcorev1.TurnStatus{
	"queued": botcorev1.TurnStatus_TURN_STATUS_QUEUED, "running": botcorev1.TurnStatus_TURN_STATUS_RUNNING, "parked": botcorev1.TurnStatus_TURN_STATUS_PARKED,
	"done": botcorev1.TurnStatus_TURN_STATUS_DONE, "failed": botcorev1.TurnStatus_TURN_STATUS_FAILED, "cancelled": botcorev1.TurnStatus_TURN_STATUS_CANCELLED,
	"new": 99, // one that the SDK doesn't know
}

var stepStatuses = map[string]botcorev1.StepStatus{
	"running": botcorev1.StepStatus_STEP_STATUS_RUNNING, "done": botcorev1.StepStatus_STEP_STATUS_DONE, "failed": botcorev1.StepStatus_STEP_STATUS_FAILED,
	"unknown": botcorev1.StepStatus_STEP_STATUS_UNKNOWN, "unfinished": botcorev1.StepStatus_STEP_STATUS_UNFINISHED, "new": 99,
}

var effects = map[string]botcorev1.Effect{
	"pure": botcorev1.Effect_EFFECT_PURE, "idempotent": botcorev1.Effect_EFFECT_IDEMPOTENT, "once": botcorev1.Effect_EFFECT_ONCE, "new": 99,
}

func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func (s clientService) ListTurns(_ context.Context, req *connect.Request[botcorev1.ListTurnsRequest]) (*connect.Response[botcorev1.ListTurnsResponse], error) {
	if err := s.enter("ListTurns"); err != nil {
		return nil, toError(err)
	}
	m := req.Msg
	var all, some []wire.TurnSummary
	s.record(func() {
		s.lists.asked = append(s.lists.asked, TurnQuery{Thread: core.ThreadID(m.GetThreadId()), Limit: int(m.GetLimit()), Page: m.GetPageToken()})
		all, some = s.lists.turns, s.lists.more[m.GetPageToken()]
	})
	next := ""
	if some == nil {
		var err error
		if some, next, err = page(all, m.GetPageToken(), m.GetLimit()); err != nil {
			return nil, toError(err)
		}
	}
	out := &botcorev1.ListTurnsResponse{NextPageToken: next}
	for _, t := range some {
		turn := &botcorev1.TurnSummary{Id: string(t.ID), Status: turnStatuses[t.Status], Attempts: int32(t.Attempts), RuntimeVersion: t.RuntimeVersion,
			QuestionOpen: t.QuestionOpen, CreatedAt: stamp(t.Created), StartedAt: stamp(t.Started), EndedAt: stamp(t.Ended), MoreSteps: t.MoreSteps}
		for _, st := range t.Steps {
			turn.Steps = append(turn.Steps, &botcorev1.StepSummary{Key: st.Key, Effect: effects[st.Effect], Status: stepStatuses[st.Status],
				Attempts: int32(st.Attempts), BeganAt: stamp(st.Began)})
		}
		out.Turns = append(out.Turns, turn)
	}
	return connect.NewResponse(out), nil
}
