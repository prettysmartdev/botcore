package runner

// The types of the events the runtime writes. Where the ACP runtime has a type
// for the same thing, this is that type, so that a client needs no special
// case.
const (
	// EventStart is the first event of a turn. Its data is a Start.
	EventStart = "awman.start"
	// EventMessage is the agent's last message of the turn. Its data is a Text.
	EventMessage = "message"
	// EventThinking is a short summary of a piece of the agent's thinking. Its
	// data is a Text.
	EventThinking = "thinking"
	// EventToolCall says that the agent began to use a tool. Its data is a
	// ToolCall. awman doesn't say which call a result belongs to, so there is
	// no later event with the same id.
	EventToolCall = "tool_call"
	// EventActivity is anything else that awman reports of the agent. Its data
	// is an Activity.
	EventActivity = "x.awman.activity"
	// EventStop is the last event of a turn that the runner saw the end of.
	// Its data is a Stop.
	EventStop = "awman.stop"
)

// How the agent got its memory, for Start.Conversation and Stop.Recovered.
const (
	// Fresh: a new conversation that knows nothing of the thread.
	Fresh = "fresh"
	// Resumed: the agent's own conversation, from where the last turn left it.
	Resumed = "resumed"
	// Replayed: the turn ran again, in a new conversation, and what the agent
	// had finished before came back from the journal.
	Replayed = "replayed"
)

// StreamText is the value of Start.Stream for an agent whose tool calls and
// plans awman doesn't pass on in full.
const StreamText = "text"

// Start is the data of an EventStart.
type Start struct {
	// Agent is awman's name for the agent.
	Agent string `json:"agent"`
	// Conversation is Fresh, Resumed or Replayed.
	Conversation string `json:"conversation"`
	// Stream says what the turn's events can hold. It is always StreamText:
	// text, and summaries of what the agent does.
	Stream string `json:"stream"`
}

// Text is the data of an EventMessage and an EventThinking.
type Text struct {
	Text string `json:"text"`
}

// ToolCall is the data of an EventToolCall.
type ToolCall struct {
	// ID is the runner's own number for the call in this turn. With a journal,
	// the number of the turn's command comes before it.
	ID string `json:"id"`
	// Title is awman's summary of the call, of 200 characters at most.
	Title  string `json:"title,omitempty"`
	Status string `json:"status,omitempty"`
}

// Activity is the data of an EventActivity.
type Activity struct {
	// Kind is awman's name for it, such as "tool_result".
	Kind    string `json:"kind"`
	Summary string `json:"summary,omitempty"`
}

// Stop is the data of an EventStop.
type Stop struct {
	// Recovered says how the agent got its memory for this turn: Fresh, Resumed
	// or Replayed.
	Recovered string `json:"recovered"`
	// Error is awman's code for why the command failed, or empty.
	Error string `json:"error,omitempty"`
	// Pushed says that the files of the turn are on the remote.
	Pushed bool `json:"pushed"`
	// Unsaved says that the turn's files are only on the machine that it ran
	// on: awman could not store a snapshot of them.
	Unsaved bool `json:"unsaved,omitempty"`
}
