package acp

import (
	"bytes"
	"encoding/json"
	"strings"
)

// The types of the events the runtime writes, besides those that start with
// ExtensionPrefix. Together with botcore's own "turn.started" and "step.text"
// they are enough to rebuild the conversation.
const (
	// EventSession says that the turn runs in a new agent process, and how the
	// agent got its memory. Its data is a SessionInfo, without the session's
	// id: that is in the ref RefSession, which subscribers don't get.
	EventSession = "acp.session"
	// EventMessage is a finished message of the agent. Its data is a Text, and
	// its id is the agent's id for the message, if it gave one. While the
	// message is written, its text is in "step.text" events of the same step.
	EventMessage = "message"
	// EventThinking is a piece of the agent's thinking. Its data is a Text. A
	// long thought is cut into several events, about one a second.
	EventThinking = "thinking"
	// EventToolCall reports a tool the agent runs. Its data is a ToolCall, and
	// its id is the call's. Later events with the same id hold only the fields
	// that changed.
	EventToolCall = "tool_call"
	// EventPlan is the agent's plan. Its data is a Plan, which replaces the one
	// before.
	EventPlan = "plan"
	// EventUsage says how full the agent's context is. Its data is a Usage.
	EventUsage = "usage"
	// EventMode says that the agent changed its mode. Its data is a Mode. This
	// is lossy: the modes there are aren't stored, and a new session starts in
	// the agent's default one.
	EventMode = "mode"
	// EventStop is how the agent answered the prompt. Its data is a Stop.
	EventStop = "acp.stop"
	// ExtensionPrefix starts the type of every other update from the agent. The
	// rest of the type is ACP's name for it, and the data is ACP's own JSON.
	ExtensionPrefix = "x.acp."
)

// The ways an agent gets its memory, for SessionInfo.Path.
const (
	PathNew    = "new"    // a new session, and nothing to remember
	PathResume = "resume" // the agent resumed its own session
	PathLoad   = "load"   // the agent loaded its own session
	PathSeeded = "seeded" // a session that starts with the transcript
)

// SessionInfo is the data of an EventSession.
type SessionInfo struct {
	Path string `json:"path"`
	// Agent and Version are what the agent calls itself.
	Agent   string `json:"agent,omitempty"`
	Version string `json:"version,omitempty"`
	// Tried says why the ways before Path didn't work.
	Tried []string `json:"tried,omitempty"`
	// TranscriptBytes is how much of the log the agent was given.
	TranscriptBytes int `json:"transcript_bytes,omitempty"`
}

// Text is the data of an EventMessage and an EventThinking.
type Text struct {
	Text string `json:"text"`
}

// ToolCall is the data of an EventToolCall. Only ID is always set.
type ToolCall struct {
	ID    string `json:"id"`
	Name  string `json:"name,omitempty"`
	Title string `json:"title,omitempty"`
	Kind  string `json:"kind,omitempty"`
	// Status is pending, in_progress, completed or failed.
	Status string          `json:"status,omitempty"`
	Input  json.RawMessage `json:"input,omitempty"`
	Output json.RawMessage `json:"output,omitempty"`
	// Content and Locations are lists in ACP's own JSON.
	Content   json.RawMessage `json:"content,omitempty"`
	Locations json.RawMessage `json:"locations,omitempty"`
}

// merge applies a later report on the same call.
func (c *ToolCall) merge(u ToolCall) {
	set := func(to *string, v string) {
		if v != "" {
			*to = v
		}
	}
	raw := func(to *json.RawMessage, v json.RawMessage) {
		if v != nil {
			*to = v
		}
	}
	set(&c.Name, u.Name)
	set(&c.Title, u.Title)
	set(&c.Kind, u.Kind)
	set(&c.Status, u.Status)
	raw(&c.Input, u.Input)
	raw(&c.Output, u.Output)
	raw(&c.Content, u.Content)
	raw(&c.Locations, u.Locations)
}

// Plan is the data of an EventPlan.
type Plan struct {
	Entries []PlanEntry `json:"entries"`
}

// PlanEntry is one item of a Plan.
type PlanEntry struct {
	Content  string `json:"content"`
	Priority string `json:"priority,omitempty"`
	Status   string `json:"status,omitempty"`
}

// Usage is the data of an EventUsage.
type Usage struct {
	// Used and Size are tokens in the agent's context, and how many fit.
	Used int64 `json:"used"`
	Size int64 `json:"size"`
	// Cost is what the session has cost so far, in ACP's own JSON.
	Cost json.RawMessage `json:"cost,omitempty"`
}

// Mode is the data of an EventMode.
type Mode struct {
	ID string `json:"id"`
}

// Stop is the data of an EventStop.
type Stop struct {
	// Reason is ACP's stop reason, such as end_turn, max_tokens or refusal. It
	// is empty if the prompt failed, and then Error is set.
	Reason string `json:"reason,omitempty"`
	Error  string `json:"error,omitempty"`
	// Usage is the tokens the prompt used, in ACP's own JSON.
	Usage json.RawMessage `json:"usage,omitempty"`
}

// Permission is the Data of the question that a request for permission becomes.
// The answer is a PermissionAnswer.
type Permission struct {
	Kind     string             `json:"kind"` // always "permission"
	ToolCall ToolCall           `json:"tool_call"`
	Options  []PermissionOption `json:"options"`
}

// PermissionOption is one way to answer a Permission.
type PermissionOption struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	// Kind is allow_once, allow_always, reject_once or reject_always.
	Kind string `json:"kind"`
}

// PermissionAnswer is how a client answers a Permission.
type PermissionAnswer struct {
	// Option is the ID of the option chosen.
	Option string `json:"option"`
}

// Result is what a turn passes to SetResult, and so what a parent thread gets.
type Result struct {
	// Text is the agent's last message.
	Text string `json:"text"`
	// StopReason is ACP's stop reason.
	StopReason string `json:"stop_reason"`
}

// cleanText replaces the zero character, which botcore's database can't store.
func cleanText(s string) string { return strings.ReplaceAll(s, "\x00", "\uFFFD") }

// cleanJSON does the same in every string of a JSON value, and replaces half
// surrogate pairs, which the database refuses too. A tool's output can have
// both. It returns nil for null and for what isn't JSON.
func cleanJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	if !bytes.Contains(raw, []byte(`\u`)) {
		if string(raw) == "null" {
			return nil
		}
		return raw
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return nil
	}
	out, err := json.Marshal(cleanValue(v))
	if err != nil {
		return nil
	}
	return out
}

func cleanValue(v any) any {
	switch v := v.(type) {
	case string:
		return cleanText(v)
	case []any:
		for i := range v {
			v[i] = cleanValue(v[i])
		}
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[cleanText(k)] = cleanValue(e)
		}
		return out
	}
	return v
}

// encode turns a value of the ACP library into clean JSON.
func encode(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return cleanJSON(raw)
}
