package config

import (
	"strconv"
	"time"
)

// Limits are what one call may carry and how many streams a token may have
// open. The table below has every one of them with its default. The RPC frontend
// checks messages against them, and aspec/devops/operations.md lists them for
// operators.
type Limits struct {
	// In bytes.
	Request    int // a request's body, as it arrives and unpacked
	Input      int // all messages of a submit or a spawn together
	Result     int // the value or error of a step or a turn, a question, an answer
	Event      int // the data of one event
	Outbox     int // the data of one job
	Text       int // one piece of a step's text
	Header     int // a request's headers together
	Name       int // any other text, such as a name, a key or an id
	LabelKey   int
	LabelValue int

	// In number.
	Tiers  int // of a scope
	Labels int // of a thread
	Items  int // of any other list or map

	// Streams is how many a token may have open at one instance, of runners and
	// of subscribers together.
	Streams int

	// RequestTime is how long a caller may take to send a request's body.
	RequestTime time.Duration
}

// The variables that set the limits which callers run into.
const (
	EnvMaxRequest = "BOTCORE_MAX_REQUEST_BYTES"
	EnvMaxInput   = "BOTCORE_MAX_INPUT_BYTES"
	EnvMaxResult  = "BOTCORE_MAX_RESULT_BYTES"
	EnvMaxEvent   = "BOTCORE_MAX_EVENT_BYTES"
	EnvMaxOutbox  = "BOTCORE_MAX_OUTBOX_BYTES"
	EnvMaxText    = "BOTCORE_MAX_TEXT_BYTES"
	EnvMaxStreams = "BOTCORE_MAX_STREAMS"
)

// limits is the one table of limits. Those with a name are settings.
//
// A runner sends the text that it collected since the last piece that was
// stored, which can be a lot after an outage. A piece that is refused fails its
// step, so that limit is a wide one. So is that for lists, because no list but
// labels and tiers costs more than its bytes.
var limits = []struct {
	field     func(*Limits) *int
	value     int
	name, env string
	help      string
}{
	{field: func(l *Limits) *int { return &l.Request }, value: 8 << 20, name: "max-request-bytes", env: EnvMaxRequest,
		help: "bytes in the body of one request; the other limits in bytes only matter below it"},
	{field: func(l *Limits) *int { return &l.Input }, value: 1 << 20, name: "max-input-bytes", env: EnvMaxInput,
		help: "bytes in the input of one turn"},
	{field: func(l *Limits) *int { return &l.Result }, value: 4 << 20, name: "max-result-bytes", env: EnvMaxResult,
		help: "bytes in the result or the error of a step or a turn, in a question and in an answer"},
	{field: func(l *Limits) *int { return &l.Event }, value: 1 << 20, name: "max-event-bytes", env: EnvMaxEvent,
		help: "bytes in the data of one event"},
	{field: func(l *Limits) *int { return &l.Outbox }, value: 1 << 20, name: "max-outbox-bytes", env: EnvMaxOutbox,
		help: "bytes in the data of one job for an app's queue"},
	{field: func(l *Limits) *int { return &l.Text }, value: 4 << 20, name: "max-text-bytes", env: EnvMaxText,
		help: "bytes in one piece of a step's text"},
	{field: func(l *Limits) *int { return &l.Streams }, value: 10000, name: "max-streams", env: EnvMaxStreams,
		help: "how many streams one token may have open at this instance, of runners and of live readers together"},

	{field: func(l *Limits) *int { return &l.Header }, value: 64 << 10},
	// The longest key that every database can index.
	{field: func(l *Limits) *int { return &l.Name }, value: 2600},
	{field: func(l *Limits) *int { return &l.LabelKey }, value: 256},
	{field: func(l *Limits) *int { return &l.LabelValue }, value: 1 << 10},
	{field: func(l *Limits) *int { return &l.Tiers }, value: 16},
	{field: func(l *Limits) *int { return &l.Labels }, value: 64},
	{field: func(l *Limits) *int { return &l.Items }, value: 10000},
}

// OrDefault puts the default in the place of every limit that is 0.
func (l Limits) OrDefault() Limits {
	for _, row := range limits {
		if v := row.field(&l); *v == 0 {
			*v = row.value
		}
	}
	if l.RequestTime == 0 {
		l.RequestTime = time.Minute
	}
	return l
}

// limitSettings are the limits that can be set, as settings.
func limitSettings() []Setting {
	var out []Setting
	for _, row := range limits {
		if row.name == "" {
			continue
		}
		out = append(out, Setting{Name: row.name, Env: row.env, Default: strconv.Itoa(row.value), Help: row.help,
			set: positive(func(c *Config) *int { return row.field(&c.Limits) })})
	}
	return out
}
