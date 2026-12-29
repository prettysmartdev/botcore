package report

// HostTurn is what the control pod of the agent hosts' suite knows of a turn: what it
// submitted, and what the thread's log says of it.
type HostTurn struct {
	Bot    string `json:"bot"`
	Thread string `json:"thread"`
	Turn   string `json:"turn"`
	Name   string `json:"name"`
	// Starts and Ends count the events turn.started and turn.ended.
	Starts int `json:"starts"`
	Ends   int `json:"ends"`
	// Status and Error are those of the end.
	Status string `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
	// Said are the titles of the agent's tool calls and its last message, in their order.
	Said []string `json:"said,omitempty"`
}

// HostTurns asks for many turns: on each thread one after the other, until Turns were
// submitted in all or it is told to stop.
type HostTurns struct {
	Bot     string `json:"bot"`
	Threads int    `json:"threads"`
	Turns   int    `json:"turns"`
	// Prompt has "NAME" where the turn's name goes, and Name is how all these names begin.
	Prompt string `json:"prompt"`
	Name   string `json:"name"`
}

// Act is what an agent of the stand-in told the ledger.
type Act struct {
	Kind    string `json:"kind"` // start, act, mark or clone
	ID      string `json:"id"`
	Command string `json:"command"`
	Attempt string `json:"attempt"`
}
