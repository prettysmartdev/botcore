package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// awRuntime runs "aw -s" for each turn, which speaks Open Responses over stdin and
// stdout. The conversation is aw's own session in the thread's directory. There is no
// journal, so a turn that loses its runner fails, and the next one goes on.
type awRuntime struct {
	command, manifest, root string
	// approval is the mode of aw's gate for "--approval". Empty is its own, in which it
	// asks about every tool call.
	approval string
}

func (awRuntime) Name() string                       { return "aw" }
func (awRuntime) Capabilities() runtime.Capabilities { return runtime.Capabilities{} }

func (r awRuntime) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	dir := filepath.Join(r.root, string(th.ID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &awSession{r, dir}, nil
}

type awSession struct {
	awRuntime
	dir string
}

func (*awSession) Close() error { return nil }

// awEvent has the fields of aw's lines that are used here.
type awEvent struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Text    string `json:"text"`
	Delta   string `json:"delta"`
	Choices []struct{ Key, Label string }
	// ToolCall is the call that a question is about, with all its arguments. Text
	// leaves out the end of a long one.
	ToolCall struct {
		Name      string
		Arguments json.RawMessage
	} `json:"tool_call"`
	Item struct {
		Type, Name, Arguments, Status string
		CallID                        string `json:"call_id"`
	}
	Response struct {
		Error struct{ Code, Message string }
	}
	Error struct{ Code, Message string }
}

func (s *awSession) RunTurn(ctx context.Context, t runtime.Turn) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	args := []string{"run", "-s", "-m", s.manifest}
	if s.approval != "" { // on every turn: aw starts anew for each one
		args = append(args, "--approval", s.approval)
	}
	begun := s.dir + ".begun" // there once aw has a session in this directory
	if _, err := os.Stat(begun); err == nil {
		args = append(args, "--resume", "last")
	}
	cmd := exec.CommandContext(ctx, s.command, args...)
	cmd.Dir, cmd.Stderr = s.dir, os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 10 * time.Second
	cmd.Env = withoutBotcore()
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() {
		_ = in.Close()
		cancel()
		_ = cmd.Wait()
	}()

	var input []string
	for _, m := range t.Input() {
		input = append(input, m.Text)
	}
	say := json.NewEncoder(in)
	if err := say.Encode(map[string]any{"type": "response.create", "input": strings.Join(input, "\n\n")}); err != nil {
		return err
	}
	lines := bufio.NewReader(out)
	for part := 0; ; part++ {
		var question, end awEvent
		// What aw says up to its next question, or to the end of its answer.
		_, err := t.Step(ctx, fmt.Sprintf("part/%d", part), runtime.Once, func(ctx context.Context, step *runtime.Step) (any, error) {
			for {
				line, err := lines.ReadBytes('\n')
				if err != nil {
					if err == io.EOF {
						err = errors.New("aw ended before its answer did: the runner's output says why")
					}
					return nil, err
				}
				var e awEvent
				if err := json.Unmarshal(line, &e); err != nil {
					return nil, err
				}
				switch e.Type {
				case "response.created":
					if err := os.WriteFile(begun, nil, 0o600); err != nil {
						return nil, err
					}
				case "response.output_text.delta":
					step.Text(e.Delta)
				case "response.output_item.added", "response.output_item.done":
					if e.Item.Type == "aw:tool_call" {
						step.Emit(acp.EventToolCall, e.Item.CallID, acp.ToolCall{
							ID: e.Item.CallID, Title: e.Item.Name + " " + e.Item.Arguments, Status: e.Item.Status})
					}
				case "aw:approval_request":
					question = e
					return nil, nil
				case "response.completed", "response.incomplete", "response.failed", "error":
					end = e
					return nil, nil
				}
			}
		})
		if err != nil {
			return err
		}
		switch end.Type {
		case "response.completed":
			return nil
		case "response.incomplete":
			return errors.New("aw's answer was cut short")
		case "response.failed", "error":
			return errors.New("aw failed: " + cmp.Or(end.Response.Error.Message, end.Error.Message, end.Response.Error.Code))
		}
		ask := acp.Permission{Kind: "permission", ToolCall: acp.ToolCall{ID: question.ID, Title: question.Text, Name: question.ToolCall.Name, Input: question.ToolCall.Arguments}}
		kinds := map[string]string{"y": "allow_once", "n": "reject_once", "a": "allow_always"}
		for _, c := range question.Choices {
			ask.Options = append(ask.Options, acp.PermissionOption{ID: c.Key, Name: c.Label, Kind: kinds[c.Key]})
		}
		data, err := json.Marshal(ask)
		if err != nil {
			return err
		}
		answer, err := t.Ask(ctx, fmt.Sprintf("ask/%d", part), runtime.Question{Text: question.Text, Data: data})
		if err != nil {
			return err
		}
		var chosen acp.PermissionAnswer
		if err := answer.Decode(&chosen); err != nil {
			return err
		}
		if err := say.Encode(map[string]any{"type": "aw:approval_response", "id": question.ID, "choice": chosen.Option}); err != nil {
			return err
		}
	}
}
