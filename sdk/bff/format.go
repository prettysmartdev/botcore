package bff

import (
	"encoding/json"
	"net/http"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// The native format, byte for byte as aspec/architecture/apis.md has it. The BFF
// of every SDK writes the same. encoding/json is its reference: it writes the
// fields in this order, takes the white space out of data, and escapes <, >, &,
// U+2028 and U+2029.

type event struct {
	Thread  core.ThreadID   `json:"thread"`
	Seq     int64           `json:"seq"`
	Turn    core.TurnID     `json:"turn,omitempty"`
	StepKey string          `json:"step_key,omitempty"`
	Type    string          `json:"type"`
	ID      string          `json:"id,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
	Time    string          `json:"time"`
}

func toEvent(e core.Event) event {
	return event{e.Thread, e.Seq, e.Turn, e.StepKey, e.Type, e.ID, e.Data, e.Time.UTC().Format("2006-01-02T15:04:05.000Z")}
}

type earlyText struct {
	Thread  core.ThreadID `json:"thread"`
	Turn    core.TurnID   `json:"turn"`
	StepKey string        `json:"step_key"`
	Attempt int           `json:"attempt"`
	Offset  int64         `json:"offset"`
	Text    string        `json:"text"`
}

type checkpoint struct {
	Live bool `json:"live"`
}

type problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Status  int    `json:"status,omitempty"`
	// RetryAfter is for the end of a stream, which has no header of its own.
	RetryAfter int `json:"retry_after,omitempty"`
}

// retryAfter is how many seconds a browser is asked to wait after a status, or 0.
// Many readers wait longer, each a random time.
func retryAfter(status int) int {
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		return 1
	}
	return 0
}

// heartbeat is a comment, which every reader passes over.
const heartbeat = ": ping\n\n"

// frame is the server-sent event for an update of a subscription.
func frame(u client.Update) ([]byte, error) {
	switch {
	case u.Event != nil:
		name := "event"
		if u.Event.Type == "step.retried" {
			name = "void"
		}
		return sse(u.Cursor, name, toEvent(*u.Event))
	case u.Text != nil:
		return sse("", "text", earlyText(*u.Text))
	case u.Reload:
		return sse(u.Cursor, "reload", struct{}{})
	}
	return sse(u.Cursor, "checkpoint", checkpoint{u.Live})
}

// endFrame is the last one of a stream that ended with an error. It says what the
// answer to a request would, so that a browser knows whether to come back.
func endFrame(why *refusal) ([]byte, error) {
	return sse("", "end", problem{Code: why.code, Message: why.message, Status: why.status, RetryAfter: retryAfter(why.status)})
}

func sse(id, name string, data any) ([]byte, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	var b []byte
	if id != "" {
		b = append(append(append(b, "id: "...), id...), '\n')
	}
	b = append(append(append(b, "event: "...), name...), "\ndata: "...)
	return append(append(b, raw...), "\n\n"...), nil
}
