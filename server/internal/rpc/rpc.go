// Package rpc is the Connect frontend. It reads the token, decodes a message
// of limited size, runs the operation and encodes the result. It decides
// nothing: validation, defaults, limits, access and error text are the command
// layer's.
package rpc

import (
	"context"
	"errors"
	"net/http"
	"time"

	"connectrpc.com/connect"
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
	// net/http would only cut the call off. Its caller would take that for a lost
	// connection, and repeat what fails each time without end.
	caught := connect.WithRecover(func(ctx context.Context, s connect.Spec, _ http.Header, p any) error {
		return toConnect(access.Caught(ctx, s.Procedure, p))
	})
	opts := connect.WithHandlerOptions(caught, connect.WithInterceptors(limiter{limits}), unpacking(limits.Request))
	mux := http.NewServeMux()
	serve := func(path string, h http.Handler) {
		mux.Handle(path, &edge{next: h, access: access, limits: limits, errs: connect.NewErrorWriter()})
	}
	serve(botcorev1connect.NewRuntimeServiceHandler(&runtimeServer{cmds: cmds, ping: o.Ping, stopping: o.Stopping}, opts))
	serve(botcorev1connect.NewClientServiceHandler(&clientServer{cmds: cmds, stopping: o.Stopping}, opts))
	return mux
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
	ce := connect.NewError(c.connect, e)
	if e.Code == command.CodeUnauthenticated {
		ce.Meta().Set("WWW-Authenticate", "Bearer") // which HTTP wants with a 401
	}
	if d, err := connect.NewErrorDetail(&botcorev1.ErrorDetail{Code: c.proto, Message: e.Message, Fix: e.Fix}); err == nil {
		ce.AddDetail(d)
	}
	return ce
}

// errStopping ends a stream when the instance stops. It carries no detail, as
// when the connection breaks: the caller connects again.
func errStopping() error {
	return connect.NewError(connect.CodeUnavailable, errors.New("this botcore is stopping"))
}

func ctxErr(ctx context.Context) error {
	if ctx.Err() != nil {
		return connect.NewError(connect.CodeCanceled, ctx.Err())
	}
	return nil
}
