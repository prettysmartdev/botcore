package openresponses

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

type session struct {
	r    *Runtime
	past conversation
}

func (s *session) Close() error { return nil }

// RunTurn is the loop. Everything it decides follows from the log and from
// results of steps, so a rerun takes the same way.
func (s *session) RunTurn(ctx context.Context, t runtime.Turn) error {
	if err := s.past.read(ctx, t); err != nil {
		return err
	}
	items := append(slices.Clone(s.past.items), messageItems(t.Input())...)
	for n := range s.r.cfg.MaxModelCalls {
		msgs, err := t.Steer(ctx, fmt.Sprintf("steer/%d", n))
		if err != nil {
			return err
		}
		items = append(items, messageItems(msgs)...)

		out, err := s.r.callModel(ctx, t, n, items)
		if err != nil {
			return err
		}
		items = append(items, out.raw...)
		if len(out.calls) == 0 {
			t.SetResult(out.text)
			return nil
		}
		for i, c := range out.calls {
			output, err := s.r.callTool(ctx, t, fmt.Sprintf("%d/%d/%s", n, i, c.CallID), c)
			if err != nil {
				return err
			}
			items = append(items, outputItem(c.CallID, output))
		}
	}
	return &core.Error{
		Code:    core.CodeLimitExceeded,
		Message: fmt.Sprintf("openresponses: the turn made %d model calls and is not finished", s.r.cfg.MaxModelCalls),
		Fix:     "raise the runtime's limit on model calls if the task needs more",
	}
}

// output is what the loop needs of a model call's result.
type output struct {
	raw   []json.RawMessage
	calls []item
	text  string // all messages, or the refusals if there is nothing else
}

func readOutput(raw []json.RawMessage) (output, error) {
	out := output{raw: raw}
	var texts, refusals []string
	for _, r := range raw {
		it, err := parseItem(r)
		if err != nil {
			return output{}, err
		}
		switch it.Type {
		case "function_call":
			out.calls = append(out.calls, it)
		case "message":
			text, refusal := it.text()
			if text != "" {
				texts = append(texts, text)
			}
			if refusal != "" {
				refusals = append(refusals, refusal)
			}
		}
	}
	if texts == nil {
		texts = refusals
	}
	out.text = strings.Join(texts, "\n\n")
	return out, nil
}

func (r *Runtime) callModel(ctx context.Context, t runtime.Turn, n int, items []json.RawMessage) (output, error) {
	stored, err := t.Step(ctx, fmt.Sprintf("model/%d", n), runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
		resp, err := r.request(ctx, items, s.Text)
		if err != nil {
			return nil, err
		}
		if err := emitResponse(s, resp); err != nil {
			return nil, err
		}
		return itemsData{Items: resp.Output}, nil
	})
	if err != nil {
		return output{}, err
	}
	var data itemsData
	if err := json.Unmarshal(stored, &data); err != nil {
		return output{}, fmt.Errorf("openresponses: reading the result of model call %d: %w", n, err)
	}
	return readOutput(data.Items)
}

// emitResponse adds a model call's events to its step. It fails if an item
// can't be read, before anything is stored.
func emitResponse(s *runtime.Step, resp *response) error {
	for _, x := range resp.extensions {
		s.Emit(eventExtension+x.typ, "", x.data)
	}
	if len(resp.Output) > 0 {
		s.Emit(eventItems, "", itemsData{Items: resp.Output})
	}
	for _, raw := range resp.Output {
		it, err := parseItem(raw)
		if err != nil {
			return err
		}
		switch it.Type {
		case "message":
			text, refusal := it.text()
			s.Emit(eventMessage, it.ID, struct {
				Role    string `json:"role"`
				Text    string `json:"text"`
				Refusal string `json:"refusal,omitempty"`
			}{"assistant", text, refusal})
		case "reasoning":
			if text := it.summary(); text != "" {
				s.Emit(eventReasoning, it.ID, map[string]string{"text": text})
			}
		case "function_call":
			s.Emit(eventToolCall, it.CallID, map[string]string{"call_id": it.CallID, "name": it.Name, "arguments": it.Arguments})
		default:
			s.Emit(eventExtension+it.Type, it.ID, raw)
		}
	}
	if len(resp.Usage) > 0 && string(resp.Usage) != "null" {
		s.Emit(eventUsage, "", map[string]any{"response_id": resp.ID, "model": resp.Model, "usage": resp.Usage})
	}
	return nil
}

// toolResult is the stored result of a tool step.
type toolResult struct {
	Output string `json:"output"`
	Error  bool   `json:"error,omitempty"`
	// Unknown: Func said that it can't tell what happened. Output is its error,
	// and not for the model.
	Unknown bool `json:"unknown,omitempty"`
}

// What the model is told if the tool's own code breaks when its error or its result is
// read. The SDK of every language says the same, so what broke is only in the runner's
// log.
const (
	unreadableError  = "The tool failed, and its error can't be read."
	unreadableResult = "The tool ran, but its result can't be written as JSON."
)

// logOf is the log of the turn's runner.
func logOf(t runtime.Turn) *slog.Logger {
	if l, ok := t.(interface{ Logger() *slog.Logger }); ok {
		return l.Logger()
	}
	return slog.Default()
}

// failedTool turns the error of a tool into its result. s is the tool's step, and ctx
// the one that the tool ran with.
func failedTool(ctx context.Context, s interface{ Interrupted() bool }, log *slog.Logger, err error) (toolResult, error) {
	if ctx.Err() != nil || s.Interrupted() {
		// The tool was probably cut short, because the turn has to stop or the
		// runner stood still. That is no result.
		return toolResult{}, err
	}
	text, unknown, broken := readError(err)
	switch {
	case broken != nil:
		log.Warn("the error of a tool can't be read", "type", fmt.Sprintf("%T", err), "error", broken)
		return toolResult{Output: unreadableError, Error: true}, nil
	case unknown:
		return toolResult{Output: clean(text), Unknown: true}, nil
	default:
		return toolResult{Output: clean("The tool failed: " + text), Error: true}, nil
	}
}

// readError returns the text of a tool's error, and whether it says that the outcome is
// unknown. Its methods are the tool's code, and can panic, on a nil pointer for example.
// broken says how.
func readError(err error) (text string, unknown bool, broken error) {
	defer func() {
		if p := recover(); p != nil {
			broken = fmt.Errorf("panic: %v", p)
		}
	}()
	return err.Error(), errors.Is(err, core.ErrOutcomeUnknown), nil
}

// callTool runs a tool, or finds out why it can't be run, and returns what the
// model is told. place names the call in the turn, the same on every run.
func (r *Runtime) callTool(ctx context.Context, t runtime.Turn, place string, it item) (string, error) {
	key := "tool/" + place
	tool, ok := r.tools[it.Name]
	if !ok {
		return r.skip(ctx, t, key, it, fmt.Sprintf("There is no tool named %q.", it.Name))
	}
	args := json.RawMessage(it.Arguments)
	if strings.TrimSpace(it.Arguments) == "" {
		args = json.RawMessage("{}")
	}
	if !json.Valid(args) {
		return r.skip(ctx, t, key, it, "The arguments are not valid JSON, so the tool did not run.")
	}
	if tool.Approval {
		answer, err := t.Ask(ctx, "approve/"+place, runtime.Question{
			Text: fmt.Sprintf("Run the tool %q with %s?", tool.Name, args),
			Data: mustMarshal(map[string]any{"tool": tool.Name, "call_id": it.CallID, "arguments": args}),
		})
		if err != nil {
			return "", err
		}
		if approved, reason := readApproval(answer.Data); !approved {
			text := "The call was not approved, so the tool did not run."
			if reason != "" {
				text += " Reason: " + reason
			}
			return r.skip(ctx, t, key, it, text)
		}
	}

	call := Call{ID: it.CallID, Tool: tool.Name, Arguments: args, IdempotencyKey: string(t.ID()) + "/" + key}
	log := logOf(t).With("tool", tool.Name, "call", it.CallID)
	res, err := toolStep(ctx, t, key, tool.Effect, it, func(ctx context.Context, s *runtime.Step) (toolResult, error) {
		v, err := tool.Func(ctx, call)
		if err != nil {
			return failedTool(ctx, s, log, err)
		}
		return encodeOutput(log, v)
	})
	if err == nil && res.Unknown {
		err = &core.Error{Code: core.CodeOutcomeUnknown, Message: "the outcome is unknown: " + res.Output}
	}
	if !errors.Is(err, core.ErrOutcomeUnknown) {
		return res.Output, err
	}
	if tool.Unknown == nil {
		return "", fmt.Errorf("openresponses: tool %q, call %s: %w", tool.Name, it.CallID, err)
	}
	res, err = toolStep(ctx, t, key+"/unknown", runtime.Pure, it, func(ctx context.Context, _ *runtime.Step) (toolResult, error) {
		v, err := tool.Unknown(ctx, call)
		if err != nil {
			return toolResult{}, fmt.Errorf("openresponses: looking up the outcome of tool %q, call %s: %w", tool.Name, it.CallID, err)
		}
		return encodeOutput(log, v)
	})
	return res.Output, err
}

// skip records what the model is told about a call that isn't run.
func (r *Runtime) skip(ctx context.Context, t runtime.Turn, key string, it item, text string) (string, error) {
	res, err := toolStep(ctx, t, key+"/skipped", runtime.Pure, it, func(context.Context, *runtime.Step) (toolResult, error) {
		return toolResult{Output: clean(text), Error: true}, nil
	})
	return res.Output, err
}

// toolStep runs fn as a step and logs the output it gives the call.
func toolStep(ctx context.Context, t runtime.Turn, key string, e runtime.Effect, it item, fn func(context.Context, *runtime.Step) (toolResult, error)) (toolResult, error) {
	stored, err := t.Step(ctx, key, e, func(ctx context.Context, s *runtime.Step) (any, error) {
		res, err := fn(ctx, s)
		if err != nil || res.Unknown {
			return res, err
		}
		s.Emit(eventItems, "", itemsData{Items: []json.RawMessage{outputItem(it.CallID, res.Output)}})
		s.Emit(eventToolResult, it.CallID, struct {
			CallID string `json:"call_id"`
			Name   string `json:"name"`
			Output string `json:"output"`
			Error  bool   `json:"error,omitempty"`
		}{it.CallID, it.Name, res.Output, res.Error})
		return res, nil
	})
	if err != nil {
		return toolResult{}, err
	}
	var res toolResult
	if err := json.Unmarshal(stored, &res); err != nil {
		return toolResult{}, fmt.Errorf("openresponses: reading the result of step %q: %w", key, err)
	}
	return res, nil
}

// encodeOutput turns what a tool returned into text. The tool has done its work
// by then, so a value that can't be encoded is reported to the model and not as
// a failure of the step.
func encodeOutput(log *slog.Logger, v any) (toolResult, error) {
	if s, ok := v.(string); ok {
		return toolResult{Output: clean(s)}, nil
	}
	text, wrong := plainJSON(v)
	if wrong != "" {
		log.Warn("the result of a tool can't be written as JSON", "type", fmt.Sprintf("%T", v), "error", wrong)
		return toolResult{Output: unreadableResult, Error: true}, nil
	}
	return toolResult{Output: text}, nil
}

// plainJSON encodes a tool's value, or says what is wrong with it. Its methods are
// the tool's code, and can panic.
func plainJSON(v any) (text, wrong string) {
	defer func() {
		if p := recover(); p != nil {
			text, wrong = "", fmt.Sprintf("panic: %v", p)
		}
	}()
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	// The model reads this text, and the SDK of another language writes the same:
	// only what JSON itself asks for is escaped.
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err.Error()
	}
	return lineSeparators.Replace(strings.TrimSuffix(b.String(), "\n")), ""
}

// lineSeparators takes back the two escapes that an Encoder can't be told to
// leave out. A backslash that is escaped itself is passed over.
var lineSeparators = strings.NewReplacer(`\\`, `\\`, `\u2028`, "\u2028", `\u2029`, "\u2029")

// clean replaces NUL characters, which botcore's database can't store. A tool
// that has done its work must not lose its result to one.
func clean(s string) string { return strings.ReplaceAll(s, "\x00", "\uFFFD") }

// readApproval reads the answer to an approval. Only a clear yes is one.
func readApproval(data json.RawMessage) (approved bool, reason string) {
	if json.Unmarshal(data, &approved) == nil {
		return approved, ""
	}
	var v struct {
		Approve *bool  `json:"approve"`
		Reason  string `json:"reason"`
	}
	if err := json.Unmarshal(data, &v); err != nil || v.Approve == nil {
		return false, "the answer could not be read as an approval."
	}
	return *v.Approve, v.Reason
}
