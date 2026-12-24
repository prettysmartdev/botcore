// Package rpc is the Connect frontend. It decodes a message, reads the
// token, runs the operation and encodes the result. It decides nothing:
// validation, defaults, access and error text are the command layer's.
package rpc

import (
	"context"
	"net/http"
	"strings"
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
}

// NewHandler builds the HTTP handler for both services.
func NewHandler(cmds *command.Commands, access *command.Access, o Options) http.Handler {
	if o.Ping <= 0 {
		o.Ping = 10 * time.Second
	}
	mux := http.NewServeMux()
	mux.Handle(botcorev1connect.NewRuntimeServiceHandler(&runtimeServer{cmds: cmds, access: access, ping: o.Ping}))
	mux.Handle(botcorev1connect.NewClientServiceHandler(&clientServer{cmds: cmds, access: access}))
	return mux
}

type localKey struct{}

// Local marks a call as one from the program that holds the database, which
// needs no token. Only the program itself can: nothing that a caller sends
// becomes a value of the context.
func Local(ctx context.Context) context.Context { return context.WithValue(ctx, localKey{}, true) }

// identify reads the token, the grant and the protocol version from a
// request's headers.
func identify(ctx context.Context, access *command.Access, h http.Header) (command.Identity, error) {
	c := command.Credentials{Grants: h.Values(GrantHeader), Version: h.Get(VersionHeader)}
	if auth := h.Get("Authorization"); len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		c.Token = auth[7:]
	}
	var id command.Identity
	var cerr *command.Error
	if ctx.Value(localKey{}) != nil {
		id, cerr = access.Local(c)
	} else {
		id, cerr = access.Identify(ctx, c)
	}
	if cerr != nil {
		return id, toConnect(cerr)
	}
	return id, nil
}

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
}

// toConnect encodes a command error. The code every SDK shares travels as
// an ErrorDetail. An unavailable error has none: it is the transport's.
func toConnect(e *command.Error) error {
	if e == nil {
		return nil
	}
	if e.Code == command.CodeUnavailable {
		return connect.NewError(connect.CodeUnavailable, e)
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

func ctxErr(ctx context.Context) error {
	if ctx.Err() != nil {
		return connect.NewError(connect.CodeCanceled, ctx.Err())
	}
	return nil
}
