// Package rpc is the Connect frontend. It reads the token, decodes a message
// of limited size, runs the operation and encodes the result. It decides
// nothing: validation, defaults, limits, access and error text are the command
// layer's.
package rpc

import (
	"context"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
)

// VersionHeader carries the protocol version of the caller.
const VersionHeader = "Botcore-Protocol-Version"

// GrantHeader carries a grant that narrows what the token allows.
const GrantHeader = "Botcore-Grant"

// Options configure the frontend.
type Options struct {
	// Ping is how often an idle Work stream sends a ping.
	Ping time.Duration
	// Stopping ends when the instance is about to stop. Then the calls that last
	// end as unavailable, so that their callers go on at another instance, and
	// the others go on. Nil if it never does.
	Stopping context.Context
}

// NewHandler builds the HTTP handler for both services.
func NewHandler(cmds *command.Commands, access *command.Access, o Options) http.Handler {
	if o.Ping <= 0 {
		o.Ping = 10 * time.Second
	}
	if o.Stopping == nil {
		o.Stopping = context.Background()
	}
	limits := access.Limits()
	services := connect.NewServer(catching(access), challenge, limiter{limits}.intercept)
	botcorev1connect.RegisterRuntimeServiceHandler(services, &runtimeServer{cmds: cmds, ping: o.Ping, stopping: o.Stopping})
	botcorev1connect.RegisterClientServiceHandler(services, &clientServer{cmds: cmds, stopping: o.Stopping})
	calls := procedures{}
	connecthttp.Mount(calls, services, connecthttp.WithReadMaxBytes(0), // the edge has the limit
		connecthttp.WithCompressors(unpacking{connectgzip.New(), limits.Request}))
	mux := http.NewServeMux()
	e := &edge{next: calls, access: access, limits: limits, errs: connecthttp.NewErrorWriter()}
	mux.Handle("/"+botcorev1connect.RuntimeServiceName+"/", e)
	mux.Handle("/"+botcorev1connect.ClientServiceName+"/", e)
	return mux
}

// procedures has the handler of each procedure by its path. Anything else below a
// service is 404 in every protocol, also what looks like a call: connect would
// answer that with 501, by the patterns that end in a slash.
type procedures map[string]http.Handler

func (p procedures) Handle(pattern string, h http.Handler) {
	if !strings.HasSuffix(pattern, "/") {
		p[pattern] = h
	}
}

func (p procedures) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h := p[r.URL.Path]; h != nil {
		if r.Header.Get("Upgrade") != "" {
			// botcore has no WebSockets. Without this header, connect takes a request for
			// one as any other GET, which gets a 405, and not a 400.
			r = r.WithContext(r.Context())
			r.Header = r.Header.Clone()
			r.Header.Del("Upgrade")
		}
		h.ServeHTTP(w, r)
		return
	}
	http.NotFound(w, r)
}

// authenticate names the kind of token that botcore wants, which HTTP asks for with
// a 401.
const authenticate, bearer = "WWW-Authenticate", "Bearer"

// challenge says so in a call that ends that way. The edge does for one that it
// doesn't let in, but a token can also be revoked during a call. Then the headers of
// a stream are out, and it goes where the error goes.
func challenge(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		err := next(ctx, spec, stream)
		info, ok := connect.CallInfoForServerContext(ctx)
		if !ok || err == nil || connect.CodeOf(err) != connect.CodeUnauthenticated {
			return err
		}
		to := info.ResponseTrailer()
		if info.Protocol == connect.ProtocolNameConnect && spec.StreamType == connect.StreamTypeUnary {
			to = info.ResponseHeader()
		}
		to.Set(authenticate, bearer)
		return err
	}
}

// catching answers a call that panics. net/http would only cut the call off. Its
// caller would take that for a lost connection, and repeat what fails each time
// without end.
func catching(access *command.Access) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) (err error) {
			defer func() {
				switch p := recover(); p {
				case nil:
				case http.ErrAbortHandler: // which asks net/http to cut the call off
					panic(p)
				default:
					err = toConnect(access.Caught(ctx, spec.Procedure, p))
				}
			}()
			return next(ctx, spec, stream)
		}
	}
}

type localKey struct{}

// Local marks a call as one from the program that holds the database, which
// needs no token. Only the program itself can: nothing that a caller sends
// becomes a value of the context.
func Local(ctx context.Context) context.Context { return context.WithValue(ctx, localKey{}, true) }

var codes = map[command.Code]struct {
	connect connect.Code
	proto   botcorev1.ErrorCode
}{
	command.CodeInternal:           {connect.CodeInternal, botcorev1.ErrorCode_ERROR_CODE_INTERNAL},
	command.CodeLeaseLost:          {connect.CodeAborted, botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST},
	command.CodeBusy:               {connect.CodeResourceExhausted, botcorev1.ErrorCode_ERROR_CODE_BUSY},
	command.CodeDenied:             {connect.CodePermissionDenied, botcorev1.ErrorCode_ERROR_CODE_DENIED},
	command.CodeUnauthenticated:    {connect.CodeUnauthenticated, botcorev1.ErrorCode_ERROR_CODE_DENIED},
	command.CodeNotFound:           {connect.CodeNotFound, botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND},
	command.CodeUnsupportedVersion: {connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION},
	command.CodeInvalid:            {connect.CodeInvalidArgument, botcorev1.ErrorCode_ERROR_CODE_INVALID},
	command.CodeLimitExceeded:      {connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED},
	command.CodeHasChildren:        {connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_HAS_CHILDREN},
	command.CodeUnavailable:        {connect.CodeUnavailable, botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE},
}

// toConnect encodes a command error. The code every SDK shares travels as
// an ErrorDetail. That is also what tells an unavailable database from a
// botcore that can't be reached: a proxy's or the transport's error has none.
func toConnect(e *command.Error) error {
	if e == nil {
		return nil
	}
	c, ok := codes[e.Code]
	if !ok {
		c = codes[command.CodeInternal]
	}
	ce := connect.NewError(c.connect, e.Error()).WithCause(e)
	if d, err := connectproto.NewErrorDetail(&botcorev1.ErrorDetail{Code: c.proto, Message: e.Message, Fix: e.Fix}); err == nil {
		ce = ce.WithDetail(d)
	}
	return ce
}

// errStopping ends a stream when the instance stops. It carries no detail, as
// when the connection breaks: the caller connects again.
func errStopping() error {
	return connect.NewError(connect.CodeUnavailable, "this botcore is stopping")
}

func ctxErr(ctx context.Context) error {
	if ctx.Err() != nil {
		return connect.NewError(connect.CodeCanceled, ctx.Err().Error())
	}
	return nil
}
