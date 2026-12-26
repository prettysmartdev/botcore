package rpc

import (
	"context"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

var (
	turnStatuses = map[model.TurnStatus]botcorev1.TurnStatus{
		model.TurnQueued:    botcorev1.TurnStatus_TURN_STATUS_QUEUED,
		model.TurnRunning:   botcorev1.TurnStatus_TURN_STATUS_RUNNING,
		model.TurnParked:    botcorev1.TurnStatus_TURN_STATUS_PARKED,
		model.TurnDone:      botcorev1.TurnStatus_TURN_STATUS_DONE,
		model.TurnFailed:    botcorev1.TurnStatus_TURN_STATUS_FAILED,
		model.TurnCancelled: botcorev1.TurnStatus_TURN_STATUS_CANCELLED,
	}
	stepStatuses = map[model.StepStatus]botcorev1.StepStatus{
		model.StepIsRunning:    botcorev1.StepStatus_STEP_STATUS_RUNNING,
		model.StepIsDone:       botcorev1.StepStatus_STEP_STATUS_DONE,
		model.StepIsFailed:     botcorev1.StepStatus_STEP_STATUS_FAILED,
		model.StepIsUnknown:    botcorev1.StepStatus_STEP_STATUS_UNKNOWN,
		model.StepIsUnfinished: botcorev1.StepStatus_STEP_STATUS_UNFINISHED,
	}
	stepEffects = map[model.Effect]botcorev1.Effect{
		model.EffectPure:       botcorev1.Effect_EFFECT_PURE,
		model.EffectIdempotent: botcorev1.Effect_EFFECT_IDEMPOTENT,
		model.EffectOnce:       botcorev1.Effect_EFFECT_ONCE,
	}
)

// stamp is a time, or nothing for one that has not come.
func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func (s *clientServer) ListTurns(ctx context.Context, req *connect.Request[botcorev1.ListTurnsRequest]) (*connect.Response[botcorev1.ListTurnsResponse], error) {
	id := caller(ctx)
	m := req.Msg
	list, cerr := s.cmds.ListTurns(ctx, id, m.GetThreadId(), int(m.GetLimit()), m.GetPageToken())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListTurnsResponse{NextPageToken: list.Next}
	for _, t := range list.Turns {
		turn := &botcorev1.TurnSummary{Id: t.ID, Status: turnStatuses[t.Status], Attempts: int32(t.Attempts), RuntimeVersion: t.RuntimeVersion,
			QuestionOpen: t.QuestionOpen, CreatedAt: stamp(t.CreatedAt), StartedAt: stamp(t.StartedAt), EndedAt: stamp(t.EndedAt), MoreSteps: t.More}
		for _, st := range t.Steps {
			turn.Steps = append(turn.Steps, &botcorev1.StepSummary{Key: st.Key, Effect: stepEffects[st.Effect], Status: stepStatuses[st.Status],
				Attempts: int32(st.Attempts), BeganAt: stamp(st.BeganAt)})
		}
		out.Turns = append(out.Turns, turn)
	}
	return connect.NewResponse(out), nil
}
