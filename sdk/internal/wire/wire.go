// Package wire is the one place in the SDK that talks to botcore. It connects,
// attaches the token, protocol version and lease, repeats calls where that is
// safe, and turns generated messages and error codes into plain types.
package wire

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"time"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// ProtocolVersion is the version of the schema this SDK speaks.
	ProtocolVersion = "2"
	// VersionHeader carries ProtocolVersion on every request.
	VersionHeader = "Botcore-Protocol-Version"
	// GrantHeader carries the grant of a call, if it has one.
	GrantHeader = "Botcore-Grant"

	// clientRetryFor bounds how long an app's call is repeated. Calls under a
	// lease are bounded by the lease's length instead.
	clientRetryFor = 5 * time.Second
	// attemptTimeout ends one attempt of a call that may be repeated, so that
	// a dead connection doesn't use up all the time there is.
	attemptTimeout = 10 * time.Second
	minBackoff     = 50 * time.Millisecond
	maxBackoff     = time.Second
)

// ErrCrashed, as the cause of the context that a runner runs under, makes the
// runner drop its threads the way a crash would: nothing is paused, stored or
// given up. It is for tests, which can't kill a runner in their own process.
var ErrCrashed = errors.New("the runner crashed")

// Options say which botcore to talk to, and as whom.
type Options struct {
	URL, Token string
	// Handler, instead of URL and HTTPClient, is a botcore in this process.
	Handler http.Handler
	// HTTPClient is optional. It must not have a Timeout if Work is used,
	// because that would also end the stream.
	HTTPClient *http.Client
	// Grant is optional. It goes with every call.
	Grant *core.Grant
	// TracerProvider and MeterProvider are optional. Without them, it is the
	// global ones of OpenTelemetry.
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider

	telemetry *Telemetry // shared by the Conns that WithGrant makes
}

// Conn makes calls to one botcore. It is safe for concurrent use.
type Conn struct {
	o       Options // with HTTPClient set, and no Handler
	err     error   // why no call can work
	runtime botcorev1connect.RuntimeServiceClient
	client  botcorev1connect.ClientServiceClient
}

// Err is what is wrong with the options, if anything. Every call returns it.
func (c *Conn) Err() error { return c.err }

// Telemetry records what the user of the Conn does.
func (c *Conn) Telemetry() *Telemetry { return c.o.telemetry }

// New returns a Conn. It doesn't connect until the first call.
func New(o Options) *Conn {
	switch {
	case o.Handler != nil:
		o.HTTPClient, o.URL, o.Handler = inMemory(o.Handler), "http://botcore", nil
	case o.HTTPClient == nil:
		o.HTTPClient = defaultHTTPClient()
	}
	if o.telemetry == nil {
		o.telemetry = newTelemetry(o.TracerProvider, o.MeterProvider)
	}
	h := headers{token: o.Token}
	if o.Grant != nil {
		h.grant = o.Grant.String() // never empty
	}
	auth := connect.WithInterceptors(h)
	through := transport{o.HTTPClient}
	return &Conn{
		o:       o,
		err:     CheckURL(o.URL),
		runtime: botcorev1connect.NewRuntimeServiceClient(through, o.URL, auth),
		client:  botcorev1connect.NewClientServiceClient(through, o.URL, auth),
	}
}

// WithGrant returns a Conn whose calls carry the grant. It shares c's
// connections.
func (c *Conn) WithGrant(g core.Grant) *Conn {
	o := c.o
	o.Grant = &g
	return New(o)
}

func defaultHTTPClient() *http.Client {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return &http.Client{}
	}
	t := base.Clone()
	// A runner makes many small calls at once, all to the same host.
	t.MaxIdleConnsPerHost = 64
	return &http.Client{Transport: t}
}

// headers puts the token, the protocol version, and the grant and the trace if there
// are any, on every request.
type headers struct{ token, grant string }

func (h headers) set(ctx context.Context, to http.Header) {
	to.Set("Authorization", "Bearer "+h.token)
	to.Set(VersionHeader, ProtocolVersion)
	if h.grant != "" {
		to.Set(GrantHeader, h.grant)
	}
	setTrace(ctx, to)
}

func (h headers) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		h.set(ctx, req.Header())
		return next(ctx, req)
	}
}

func (h headers) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		h.set(ctx, conn.RequestHeader())
		return conn
	}
}

func (h headers) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

// unary is the shape of every generated unary call.
type unary[Req, Res any] func(context.Context, *connect.Request[Req]) (*connect.Response[Res], error)

// once makes a call that isn't safe to repeat.
func once[Req, Res any](ctx context.Context, c *Conn, call unary[Req, Res], req *Req) (*Res, error) {
	if c.err != nil {
		return nil, c.err
	}
	res, err := call(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, fromConnect(ctx, err)
	}
	return res.Msg, nil
}

// repeat makes a call that is safe to repeat. It tries again after transport
// errors and while botcore is unavailable, for about as long as limit, and gives
// up early when ctx ends.
func repeat[Req, Res any](ctx context.Context, c *Conn, limit time.Duration, call unary[Req, Res], req *Req) (*Res, error) {
	if c.err != nil {
		return nil, c.err
	}
	deadline := time.Now().Add(limit)
	for try := 0; ; try++ {
		attempt, cancel := context.WithTimeout(ctx, min(attemptTimeout, max(limit/2, minBackoff)))
		res, err := call(attempt, connect.NewRequest(req))
		cancel()
		if err == nil {
			return res.Msg, nil
		}
		// Judged by the caller's ctx: the end of one attempt is a reason to
		// try again, and the end of ctx isn't.
		err = fromConnect(ctx, err)
		wait := Backoff(try, minBackoff, maxBackoff)
		if !IsPassing(err) || time.Now().Add(wait).After(deadline) {
			return nil, err
		}
		if err := Sleep(ctx, wait); err != nil {
			return nil, err
		}
	}
}

// stubbornFor is how long insist repeats a call that botcore answers with an
// internal error.
const stubbornFor = time.Minute

const (
	// firstWarning is how long a call that insists goes without an answer before it is
	// logged. A restart of botcore is mostly over by then.
	firstWarning = 10 * time.Second
	// maxWarning is the longest time between two such warnings. It doubles up to that.
	maxWarning = 10 * time.Minute
)

// insist makes a call whose answer matters more than anything else the caller
// could do. It repeats it until botcore gives a definite answer or ctx ends,
// however long that takes. An internal error counts as definite when nothing else
// came for a minute: a lasting fault in botcore must not hold the caller for
// good. It also returns when the last attempt was sent. While it waits, it says so in the
// log now and then: from outside, the caller looks healthy. name is the call's.
func insist[Req, Res any](ctx context.Context, h *Held, name string, call unary[Req, Res], req *Req) (*Res, time.Time, error) {
	if h.conn.err != nil {
		return nil, time.Time{}, h.conn.err
	}
	begun, warned, pause := time.Now(), time.Now(), firstWarning
	var internal time.Time // since when there were only internal errors
	for try := 0; ; try++ {
		sent := time.Now()
		attempt, cancel := context.WithTimeout(ctx, min(attemptTimeout, max(h.limit/2, minBackoff)))
		res, err := call(attempt, connect.NewRequest(req))
		cancel()
		if err == nil {
			return res.Msg, sent, nil
		}
		err = fromConnect(ctx, err)
		switch {
		case ctx.Err() != nil:
			return nil, sent, err
		case IsRetryable(err):
			internal = time.Time{}
		case !errors.Is(err, core.ErrInternal):
			return nil, sent, err
		case internal.IsZero():
			internal = time.Now()
		case time.Since(internal) >= stubbornFor:
			return nil, sent, err
		}
		if time.Since(warned) >= pause {
			h.log.Warn("botcore gives no definite answer, trying again", "call", name, "for", time.Since(begun).Round(time.Second), "error", err)
			warned, pause = time.Now(), min(2*pause, maxWarning)
		}
		if err := Sleep(ctx, Backoff(try, minBackoff, maxBackoff)); err != nil {
			return nil, sent, err
		}
	}
}

// Backoff returns how long to wait after failed attempt number try, counted
// from 0. It doubles from lowest up to highest, and is spread at random so that
// many callers don't come back at the same moment.
func Backoff(try int, lowest, highest time.Duration) time.Duration {
	d := highest
	if try < 16 {
		d = min(lowest<<try, highest)
	}
	return d/2 + rand.N(d/2+1)
}

// Sleep waits for d. If ctx ends first, it returns the cause.
func Sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
