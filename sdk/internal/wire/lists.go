package wire

import (
	"context"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// ThreadQuery is what ListThreads sends. Empty fields filter nothing.
type ThreadQuery struct {
	Under    core.Scope
	Runtime  string
	Status   string
	IDPrefix string
	Limit    int
	Page     string
}

// ThreadSummary is a thread as a list shows it.
type ThreadSummary struct {
	ID              core.ThreadID
	Scope           core.Scope
	Runtime         string
	Bot             string
	BotVersion      int
	Status          string
	UnfinishedTurns int
	RuntimeVersion  string
	QuestionOpen    bool
	Runner          string
	LeaseExpired    bool
	Created, Active time.Time
}

var threadStatuses = map[string]botcorev1.ThreadStatus{
	"":        botcorev1.ThreadStatus_THREAD_STATUS_UNSPECIFIED,
	"idle":    botcorev1.ThreadStatus_THREAD_STATUS_IDLE,
	"queued":  botcorev1.ThreadStatus_THREAD_STATUS_QUEUED,
	"running": botcorev1.ThreadStatus_THREAD_STATUS_RUNNING,
	"parked":  botcorev1.ThreadStatus_THREAD_STATUS_PARKED,
}

// fromStatus names a status. One that this version doesn't know is empty.
func fromStatus(s botcorev1.ThreadStatus) string {
	for name, known := range threadStatuses {
		if known == s {
			return name
		}
	}
	return ""
}

// ListThreads reads one page of a list of threads, and the token of the next page.
func (c *Conn) ListThreads(ctx context.Context, q ThreadQuery) (threads []ThreadSummary, next string, err error) {
	status, ok := threadStatuses[q.Status]
	if !ok {
		return nil, "", &core.Error{Code: core.CodeInvalid, Message: "there is no thread status \"" + ErrorText(q.Status) + "\""}
	}
	req := &botcorev1.ListThreadsRequest{Runtime: q.Runtime, Status: status, IdPrefix: q.IDPrefix, Limit: clamp(q.Limit), PageToken: q.Page}
	if q.Under != nil {
		req.Under = &botcorev1.ScopePath{Tiers: q.Under}
	}
	res, err := repeat(ctx, c, clientRetryFor, c.client.ListThreads, req)
	if err != nil {
		return nil, "", err
	}
	for _, t := range res.GetThreads() {
		threads = append(threads, ThreadSummary{
			ID: core.ThreadID(t.GetId()), Scope: t.GetScope(), Runtime: t.GetRuntime(), Bot: t.GetBot(), BotVersion: int(t.GetBotVersion()),
			Status: fromStatus(t.GetStatus()), UnfinishedTurns: int(t.GetUnfinishedTurns()), RuntimeVersion: t.GetRuntimeVersion(),
			QuestionOpen: t.GetQuestionOpen(), Runner: t.GetRunnerId(), LeaseExpired: t.GetLeaseExpired(),
			Created: t.GetCreatedAt().AsTime(), Active: t.GetActiveAt().AsTime(),
		})
	}
	return threads, res.GetNextPageToken(), nil
}

// ConnectedRunner is a runner that is connected to botcore.
type ConnectedRunner struct {
	ID, Token       string
	Runtimes        []RuntimeInfo
	Tenants         []string
	MaxThreads      int
	HeldThreads     int
	Connected, Seen time.Time
	Instance        string
	Protocol        string
}

// ListRunners reads one page of the list of runners, and the token of the next
// page.
func (c *Conn) ListRunners(ctx context.Context, limit int, page string) (runners []ConnectedRunner, next string, err error) {
	res, err := repeat(ctx, c, clientRetryFor, c.client.ListRunners, &botcorev1.ListRunnersRequest{Limit: clamp(limit), PageToken: page})
	if err != nil {
		return nil, "", err
	}
	for _, r := range res.GetRunners() {
		out := ConnectedRunner{
			ID: r.GetId(), Token: r.GetTokenId(), Tenants: r.GetTenants(), MaxThreads: int(r.GetMaxThreads()), HeldThreads: int(r.GetHeldThreads()),
			Connected: r.GetConnectedAt().AsTime(), Seen: r.GetSeenAt().AsTime(), Instance: r.GetInstanceId(), Protocol: r.GetProtocolVersion(),
		}
		for _, rt := range r.GetRuntimes() {
			caps := rt.GetCapabilities()
			out.Runtimes = append(out.Runtimes, RuntimeInfo{Name: rt.GetName(), Version: rt.GetVersion(),
				Replay: caps.GetReplay(), Steer: caps.GetSteer(), Park: caps.GetPark()})
		}
		runners = append(runners, out)
	}
	return runners, res.GetNextPageToken(), nil
}
