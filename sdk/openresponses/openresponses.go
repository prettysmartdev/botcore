// Package openresponses is a ready-made runtime for any model behind an Open
// Responses endpoint (POST {base}/responses, streamed as server-sent events).
// The package runs the agent loop: call the model, run the tools it asks for,
// call it again with their results, until it asks for none.
//
//	rt, err := openresponses.New(openresponses.Config{
//		Name: "helper", BaseURL: "https://api.example.com/v1", APIKey: key, Model: "some-model",
//		Tools: []openresponses.Tool{{Name: "weather", Effect: runtime.Pure, Func: weather}},
//	})
//	...
//	err = runtime.Run(ctx, runtime.Config{URL: url, Runtimes: []runtime.Runtime{rt}})
//
// # Durability
//
// Each model call is a Pure step and each tool call is a step with the tool's
// own effect. A turn that lost its runner runs again from the top on another
// one: the steps that finished give their stored results, and the work goes on
// from there. Tool calls run one at a time, in the order the model gave them.
//
// Nothing is kept at the endpoint. Every request says store: false, asks for
// the encrypted reasoning, and carries the whole conversation as the raw items
// the endpoint sent. Those items are in the thread's log, so any runner can
// rebuild the conversation from the log alone. An open Session keeps what it
// already read as a cache and reads only what is new.
//
// The keys of the steps are, for the n-th model call of a turn and the i-th
// tool call it asked for, both from 0:
//
//	steer/n                      input that was sent while the turn ran
//	model/n                      the model call
//	approve/n/i/<call_id>        the question, if the tool needs approval
//	tool/n/i/<call_id>           the tool
//	tool/n/i/<call_id>/skipped   a call that was refused or could not be run
//	tool/n/i/<call_id>/unknown   Tool.Unknown, looking up a lost outcome
//
// Changing the tools or updating this package can change the steps of a turn
// that is under way. Set Config.Version, and change it with them, to have such
// a turn finish on a runner that still has the old version.
//
// # Events
//
// Besides botcore's own, a thread's log gets these events. The first is what
// the conversation is rebuilt from; the others are for readers. The id is that
// of the endpoint's item, or the call's id for the two about tools.
//
//	openresponses.items  {"items":[...]}  raw items the step added to the conversation
//	message              {"role":"assistant","text":s,"refusal":s}  refusal is left out if empty
//	reasoning            {"text":s}  the summary, if there is one
//	tool.call            {"call_id":s,"name":s,"arguments":s}
//	tool.result          {"call_id":s,"name":s,"output":s,"error":true}  error is left out if false
//	usage                {"response_id":s,"model":s,"usage":{...}}  usage as the endpoint sent it
//	x.<type>             an item or a stream event this package doesn't know, as it was sent
//
// The text of a message also goes out while the model writes it. What people
// said is in botcore's own turn.started and turn.steered events.
//
// If a turn ends while a tool call has no result, because it failed or was
// cancelled, later requests give that call an output that says so. Endpoints
// refuse a call without an output.
//
// # Protocol coverage
//
// The package was written from knowledge of the OpenAI Responses API that Open
// Responses is derived from, without access to the text of the specification.
// It was tried with one real endpoint, Ollama's: aspec/devops/localdev.md says
// with what.
// Covered: streamed and plain JSON responses; message, reasoning,
// function_call and function_call_output items; text deltas; the terminal
// events response.completed, response.failed, response.incomplete and error;
// and a stream closed by [DONE]. Items are stored and sent back whole, with
// every field the package doesn't know.
//
// Tools that the provider runs on its side can be offered with
// Config.HostedTools. botcore can't journal them: they run inside the model
// call, so if that call is interrupted and repeated, they run again. Their
// items pass through. One that waits for an answer, such as a hosted tool's own
// approval request, isn't supported.
//
// Not covered: input other than text, tool output other than text, background
// responses, and conversations stored by the provider.
package openresponses

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

const (
	defaultMaxModelCalls = 50
	defaultStallTimeout  = 10 * time.Minute
)

// Config describes one agent.
type Config struct {
	// Name is what threads refer to the runtime by.
	Name string
	// Version is optional. A crashed or parked turn resumes only on the
	// version that started it.
	Version string

	// BaseURL is the endpoint without its last part, "/responses".
	BaseURL string
	// APIKey is sent as a bearer token. Leave it empty for an endpoint without
	// one, or one that takes it in a header of its own.
	APIKey string
	// Header is added to every request.
	Header http.Header
	// Model is the name of the model.
	Model string
	// Instructions is the system prompt. It is sent with each request and is
	// not part of the log.
	Instructions string

	// Tools are the tools that run here, as steps.
	Tools []Tool
	// HostedTools are definitions of tools the provider runs, added to the
	// request as they are. See the package comment for what that means.
	HostedTools []json.RawMessage
	// Extra is added to the body of each request, for example "reasoning" or
	// "temperature". It can't set what the package itself decides: model,
	// instructions, input, tools, stream and store, nor anything that keeps the
	// conversation at the provider. If it has "include", that replaces the
	// default, ["reasoning.encrypted_content"]: some models refuse that value.
	// Without it a model that reasons may refuse its own items later.
	Extra map[string]any

	// MaxModelCalls limits the model calls in one turn. The default is 50. A
	// turn that needs more fails with core.ErrLimitExceeded.
	MaxModelCalls int
	// StallTimeout is how long the endpoint may send nothing before the call
	// fails. The default is 10 minutes, and a negative value means no limit.
	StallTimeout time.Duration
	// HTTPClient makes the requests. The default is http.DefaultClient.
	//
	// The package never repeats a request by itself, so a failed one fails the
	// turn. A model call has no effect that a repeat would double, so a client
	// whose Transport retries, for example on status 429, is safe.
	HTTPClient *http.Client
}

// Tool is a function the model can call.
type Tool struct {
	Name        string
	Description string
	// Parameters is the JSON schema of the arguments. The default is an object
	// without properties.
	Parameters json.RawMessage
	// Strict asks the endpoint to hold the model to the schema.
	Strict bool
	// Effect says what running the tool does to the world. It has to be set.
	Effect runtime.Effect
	// Approval makes the turn ask before each call and wait for the answer. The
	// question's data is {"tool":s,"call_id":s,"arguments":{...}}. The answer
	// {"approve":true}, or just true, lets the tool run. Every other answer
	// refuses the call, and the model is told, with the answer's "reason" if it
	// has one.
	Approval bool
	// Func runs the tool. A string is given to the model as it is, and anything
	// else as JSON.
	//
	// An error is given to the model too, as the call's result, and the model
	// may then call the tool again. So return an error only if the tool did
	// nothing. If it may have done something, return an error that matches
	// core.ErrOutcomeUnknown: the turn then goes on as it does after a crash.
	Func func(ctx context.Context, c Call) (any, error)
	// Unknown is optional. It is called when nobody knows whether Func did its
	// work: a Once tool was interrupted, or Func said so itself. It looks the
	// outcome up in the outside system, usually by Call.IdempotencyKey, and
	// returns what the model should be told, which can also be that the call
	// did not take effect. If it can't tell, it returns an error, and the turn
	// fails with that. Without Unknown the turn fails with
	// core.ErrOutcomeUnknown.
	//
	// It must only look: it runs again if it is interrupted. The interrupted
	// request may still be on its way when it runs.
	Unknown func(ctx context.Context, c Call) (any, error)
}

// Call is one call of a tool.
type Call struct {
	// ID is the model's id for the call.
	ID string
	// Tool is the tool's name.
	Tool string
	// Arguments is valid JSON, but it need not match the tool's schema.
	Arguments json.RawMessage
	// IdempotencyKey is unique to the call, and the same each time the call
	// runs and when Tool.Unknown looks it up.
	IdempotencyKey string
}

// Decode stores the arguments in the value v points to, as json.Unmarshal does.
func (c Call) Decode(v any) error { return json.Unmarshal(c.Arguments, v) }

// Runtime is the runtime for one agent. It is safe for concurrent use.
type Runtime struct {
	cfg    Config
	url    string
	client *http.Client
	tools  map[string]Tool
	// base is the request body without the input.
	base map[string]json.RawMessage
}

var _ runtime.Runtime = (*Runtime)(nil)

// New checks the configuration and builds the runtime. It makes no request.
func New(cfg Config) (*Runtime, error) {
	invalid := func(format string, args ...any) error {
		return &core.Error{Code: core.CodeInvalid, Message: "openresponses: " + fmt.Sprintf(format, args...)}
	}
	if cfg.Name == "" {
		return nil, invalid("the runtime needs a name")
	}
	if cfg.Model == "" {
		return nil, invalid("the runtime needs a model")
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, invalid("BaseURL has to be an http or https URL")
	}
	if cfg.MaxModelCalls < 0 {
		return nil, invalid("MaxModelCalls is negative")
	}
	if cfg.MaxModelCalls == 0 {
		cfg.MaxModelCalls = defaultMaxModelCalls
	}
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = defaultStallTimeout
	}
	cfg.Header = cfg.Header.Clone()

	r := &Runtime{
		cfg:    cfg,
		url:    u.JoinPath("responses").String(),
		client: cfg.HTTPClient,
		tools:  make(map[string]Tool, len(cfg.Tools)),
	}
	if r.client == nil {
		r.client = http.DefaultClient
	}

	body := map[string]any{"include": []string{"reasoning.encrypted_content"}}
	for k := range cfg.Extra {
		switch k {
		case "model", "instructions", "input", "tools", "stream", "store",
			"previous_response_id", "conversation", "background":
			return nil, invalid("Extra can't set %q", k)
		}
	}
	maps.Copy(body, cfg.Extra)
	body["model"], body["stream"], body["store"] = cfg.Model, true, false
	if cfg.Instructions != "" {
		body["instructions"] = cfg.Instructions
	}
	var tools []any
	for _, t := range cfg.Tools {
		if _, dup := r.tools[t.Name]; dup || t.Name == "" {
			return nil, invalid("tool name %q is empty or used twice", t.Name)
		}
		if t.Func == nil {
			return nil, invalid("tool %q has no Func", t.Name)
		}
		switch t.Effect {
		case runtime.Pure, runtime.Idempotent, runtime.Once:
		default:
			return nil, invalid("tool %q has no Effect", t.Name)
		}
		if t.Parameters == nil {
			t.Parameters = json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)
		}
		if !json.Valid(t.Parameters) {
			return nil, invalid("the Parameters of tool %q are not JSON", t.Name)
		}
		r.tools[t.Name] = t
		tools = append(tools, map[string]any{
			"type": "function", "name": t.Name, "description": t.Description,
			"parameters": t.Parameters, "strict": t.Strict,
		})
	}
	for i, h := range cfg.HostedTools {
		if !json.Valid(h) {
			return nil, invalid("hosted tool %d is not JSON", i)
		}
		tools = append(tools, h)
	}
	if tools != nil {
		body["tools"] = tools
	}
	r.base = make(map[string]json.RawMessage, len(body)+1)
	for k, v := range body {
		if r.base[k], err = json.Marshal(v); err != nil {
			return nil, invalid("encoding %q: %v", k, err)
		}
	}
	return r, nil
}

// Name is Config.Name.
func (r *Runtime) Name() string { return r.cfg.Name }

// Version is Config.Version.
func (r *Runtime) Version() string { return r.cfg.Version }

// Capabilities are all of them: a turn can be replayed, steered between model
// calls, and parked at an approval.
func (r *Runtime) Capabilities() runtime.Capabilities {
	return runtime.Capabilities{Replay: true, Steer: true, Park: true}
}

// Open returns a session that starts with nothing. The conversation is read
// from the log when a turn runs, so there are no refs to restore from.
func (r *Runtime) Open(context.Context, runtime.Thread) (runtime.Session, error) {
	return &session{r: r}, nil
}
