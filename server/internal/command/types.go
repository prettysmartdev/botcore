package command

import (
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// The variables that set limits, for the errors that say so.
const (
	EnvMaxInput  = config.EnvMaxInput
	EnvMaxResult = config.EnvMaxResult
	EnvMaxEvent  = config.EnvMaxEvent
	EnvMaxOutbox = config.EnvMaxOutbox
	EnvMaxText   = config.EnvMaxText
)

// The values a frontend passes in and gets back. They are defined in the
// layers below; a frontend names them through this package only.
type (
	Limits = config.Limits

	CancelTarget = store.CancelTarget
	ThreadFilter = store.ThreadFilter
	LeaseState   = store.LeaseState

	Assignment  = turn.Assignment
	Offer       = turn.Offer
	RuntimeInfo = turn.Runtime
	StepSpec    = turn.Spec
	StepOutcome = turn.Outcome
	AskSpec     = turn.Ask
	SpawnSpec   = turn.Spawn
	JoinSpec    = turn.Join
	SteerSpec   = turn.Steer

	// RunnerConn is implemented by the frontend that holds a runner's
	// stream.
	RunnerConn   = dispatch.RunnerConn
	RunnerWork   = dispatch.Work
	RunnerCancel = dispatch.Cancel
	RunnerWake   = dispatch.Wake
)
