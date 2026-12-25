package wire

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// TurnSummary is a turn as a list shows it.
type TurnSummary struct {
	ID                      core.TurnID
	Status                  string
	Attempts                int
	RuntimeVersion          string
	QuestionOpen            bool
	Created, Started, Ended time.Time // zero for what has not come
	Steps                   []StepSummary
	MoreSteps               string
}

// StepSummary is a step as a list shows it.
type StepSummary struct {
	Key      string
	Effect   string
	Status   string
	Attempts int
	Began    time.Time
}

// What this version doesn't know has no name.
var (
	turnStatuses = map[botcorev1.TurnStatus]string{
		botcorev1.TurnStatus_TURN_STATUS_QUEUED:    "queued",
		botcorev1.TurnStatus_TURN_STATUS_RUNNING:   "running",
		botcorev1.TurnStatus_TURN_STATUS_PARKED:    "parked",
		botcorev1.TurnStatus_TURN_STATUS_DONE:      "done",
		botcorev1.TurnStatus_TURN_STATUS_FAILED:    "failed",
		botcorev1.TurnStatus_TURN_STATUS_CANCELLED: "cancelled",
	}
	stepStatuses = map[botcorev1.StepStatus]string{
		botcorev1.StepStatus_STEP_STATUS_RUNNING:    "running",
		botcorev1.StepStatus_STEP_STATUS_DONE:       "done",
		botcorev1.StepStatus_STEP_STATUS_FAILED:     "failed",
		botcorev1.StepStatus_STEP_STATUS_UNKNOWN:    "unknown",
		botcorev1.StepStatus_STEP_STATUS_UNFINISHED: "unfinished",
	}
	effects = map[botcorev1.Effect]string{
		botcorev1.Effect_EFFECT_PURE:       "pure",
		botcorev1.Effect_EFFECT_IDEMPOTENT: "idempotent",
		botcorev1.Effect_EFFECT_ONCE:       "once",
	}
)

func fromStamp(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

// ListTurns reads one page of the list of a thread's turns, and the token of the
// next page.
func (c *Conn) ListTurns(ctx context.Context, th core.ThreadID, limit int, page string) (turns []TurnSummary, next string, err error) {
	res, err := repeat(ctx, c, clientRetryFor, c.client.ListTurns, &botcorev1.ListTurnsRequest{ThreadId: string(th), Limit: clamp(limit), PageToken: page})
	if err != nil {
		return nil, "", err
	}
	for _, t := range res.GetTurns() {
		out := TurnSummary{ID: core.TurnID(t.GetId()), Status: turnStatuses[t.GetStatus()], Attempts: int(t.GetAttempts()), RuntimeVersion: t.GetRuntimeVersion(),
			QuestionOpen: t.GetQuestionOpen(), Created: fromStamp(t.GetCreatedAt()), Started: fromStamp(t.GetStartedAt()), Ended: fromStamp(t.GetEndedAt()),
			MoreSteps: t.GetMoreSteps()}
		for _, s := range t.GetSteps() {
			out.Steps = append(out.Steps, StepSummary{Key: s.GetKey(), Effect: effects[s.GetEffect()], Status: stepStatuses[s.GetStatus()],
				Attempts: int(s.GetAttempts()), Began: fromStamp(s.GetBeganAt())})
		}
		turns = append(turns, out)
	}
	return turns, res.GetNextPageToken(), nil
}
