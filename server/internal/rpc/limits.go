package rpc

import (
	"context"
	"math"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// limiter checks each message against the limits before its operation runs. It
// goes over all fields, so one that is new has a limit too: text may be as long
// as a name, a list may have as many entries as any other, and bytes may be
// none. What may be more has a rule in fields.
type limiter struct{ config.Limits }

func (l limiter) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if err := l.check(req.Any()); err != nil {
			return nil, toConnect(err)
		}
		return next(ctx, req)
	}
}

func (l limiter) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		return next(ctx, limitedConn{conn, l})
	}
}

func (l limiter) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

type limitedConn struct {
	connect.StreamingHandlerConn
	limiter
}

func (c limitedConn) Receive(m any) error {
	if err := c.StreamingHandlerConn.Receive(m); err != nil {
		return err
	}
	if err := c.check(m); err != nil {
		return toConnect(err)
	}
	return nil
}

// rule is the limit of a field. 0 leaves one to the rule for all fields.
type rule struct {
	bytes, entries int
	key            int // bytes in the key of a map's entry; bytes is for its value
	env            string
	// together is for the input: its messages count as one.
	together bool
}

// noLimit is for a list that only the size of the request limits.
const noLimit = math.MaxInt

// maxPageToken is more than any page token has. The longest have a scope or the key
// of a step, and about 2600 bytes is the most that an index on Postgres takes. In a
// token they take 16 bytes for 9, and the seal adds 28.
const maxPageToken = 16 << 10

// fields are the rules, by message and field.
func (l limiter) fields(name protoreflect.FullName) rule {
	switch name {
	case "botcore.v1.Message.text", "botcore.v1.Message.role":
		return rule{bytes: l.Input, env: config.EnvMaxInput, together: true}
	case "botcore.v1.StepResult.value", "botcore.v1.StepError.message", "botcore.v1.EndTurnRequest.result", "botcore.v1.EndTurnRequest.error",
		"botcore.v1.AskSpec.question", "botcore.v1.AnswerRequest.answer":
		return rule{bytes: l.Result, env: config.EnvMaxResult}
	case "botcore.v1.NewEvent.data":
		return rule{bytes: l.Event, env: config.EnvMaxEvent}
	case "botcore.v1.OutboxJob.data":
		return rule{bytes: l.Outbox, env: config.EnvMaxOutbox}
	case "botcore.v1.StreamTextRequest.text":
		return rule{bytes: l.Text, env: config.EnvMaxText}
	case "botcore.v1.CreateThreadRequest.labels":
		return rule{bytes: l.LabelValue, key: l.LabelKey, entries: l.Labels}
	case "botcore.v1.CreateThreadRequest.scope", "botcore.v1.ScopePath.tiers":
		return rule{entries: l.Tiers}
	case "botcore.v1.ListThreadsRequest.page_token", "botcore.v1.ListRunnersRequest.page_token",
		"botcore.v1.ListTurnsRequest.page_token", "botcore.v1.ListTenantsRequest.page_token", "botcore.v1.ListRuntimesRequest.page_token":
		return rule{bytes: maxPageToken}
	case "botcore.v1.SpawnSpec.refs", "botcore.v1.CommitStepRequest.refs", "botcore.v1.SaveRefsRequest.refs", "botcore.v1.PutBotRequest.refs":
		return rule{bytes: model.MaxRefBytes}
	case "botcore.v1.HeartbeatRequest.leases":
		// A runner sends all it holds at once, and would lose what is left out.
		return rule{entries: noLimit}
	}
	return rule{}
}

func (l limiter) check(m any) *command.Error {
	msg, ok := m.(proto.Message)
	if !ok {
		return nil
	}
	c := checking{l: l, together: map[string]int{}}
	c.message(msg.ProtoReflect())
	return c.err
}

// checking goes over one message, up to the first thing that is too much.
type checking struct {
	l        limiter
	together map[string]int // bytes so far, by the variable that limits them
	err      *command.Error
	// at is where in the message this is. It becomes text only for an error.
	at []place
}

// place is a field, or with an empty name, an entry of the field before it.
type place struct {
	field protoreflect.Name
	entry string // of a map
	index int    // of a list
}

func (c *checking) in(p place, do func()) {
	c.at = append(c.at, p)
	do()
	c.at = c.at[:len(c.at)-1]
}

func (c *checking) message(m protoreflect.Message) {
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		c.in(place{field: f.Name()}, func() { c.field(f, v, c.l.fields(f.FullName())) })
		return c.err == nil
	})
}

func (c *checking) field(f protoreflect.FieldDescriptor, v protoreflect.Value, r rule) {
	switch {
	case f.IsMap():
		c.count(v.Map().Len(), r)
		if c.err != nil {
			return
		}
		v.Map().Range(func(k protoreflect.MapKey, e protoreflect.Value) bool {
			c.size("a key of ", len(k.String()), rule{bytes: r.key})
			if c.err == nil {
				c.in(place{entry: k.String()}, func() { c.value(f.MapValue(), e, r) })
			}
			return c.err == nil
		})
	case f.IsList():
		c.count(v.List().Len(), r)
		for i := 0; i < v.List().Len() && c.err == nil; i++ {
			c.in(place{index: i}, func() { c.value(f, v.List().Get(i), r) })
		}
	default:
		c.value(f, v, r)
	}
}

func (c *checking) value(f protoreflect.FieldDescriptor, v protoreflect.Value, r rule) {
	switch f.Kind() {
	case protoreflect.StringKind:
		c.size("", len(v.String()), r)
	case protoreflect.BytesKind:
		c.size("", len(v.Bytes()), r)
	case protoreflect.MessageKind:
		c.message(v.Message())
	}
}

func (c *checking) size(what string, n int, r rule) {
	if r.bytes == 0 {
		r.bytes = c.l.Name
	}
	if r.together {
		c.together[r.env] += n
		n = c.together[r.env]
	}
	if n > r.bytes {
		if what += c.where(); r.together {
			what = "the input"
		}
		c.err = command.TooMuch(what, n, r.bytes, "bytes", r.env)
	}
}

func (c *checking) count(n int, r rule) {
	if r.entries == 0 {
		r.entries = c.l.Items
	}
	if n > r.entries {
		c.err = command.TooMuch(c.where(), n, r.entries, "entries", "")
	}
}

// where is the place as text, such as events[2].data.
func (c *checking) where() string {
	at := c.at
	if len(at) > 20 { // only a selector can be nested this deep
		at = at[len(at)-20:]
	}
	var out strings.Builder
	for _, p := range at {
		switch {
		case p.field != "":
			if out.Len() > 0 {
				out.WriteByte('.')
			}
			out.WriteString(string(p.field))
		case p.entry != "":
			out.WriteString("[" + strconv.Quote(p.entry) + "]")
		default:
			out.WriteString("[" + strconv.Itoa(p.index) + "]")
		}
	}
	return out.String()
}
