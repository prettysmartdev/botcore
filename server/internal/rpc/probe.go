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

// probeTimeout is how long the calls of Probe may take together.
const probeTimeout = 10 * time.Second

// Probe calls the botcore at a URL as a client and as a runner, and changes nothing
// there. The client reads a thread that nobody has. The runner names no runtime,
// which botcore refuses once it has let the runner in, so it is given no turn.
func Probe(ctx context.Context, url, token string) command.Probed {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	headers := connect.WithInterceptors(probing{token})
	// A redirect or another page is no botcore.
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	var got command.Probed
	_, err := botcorev1connect.NewClientServiceClient(hc, url, headers).ListEvents(ctx,
		connect.NewRequest(&botcorev1.ListEventsRequest{ThreadId: "00000000-0000-0000-0000-000000000000"}))
	if got.Client, got.Other = answered(err); got.Other != nil {
		return got
	}
	if got.Client != nil && got.Client.Code == command.CodeNotFound {
		got.Client = nil
	}
	work, err := botcorev1connect.NewRuntimeServiceClient(hc, url, headers).Work(ctx,
		connect.NewRequest(&botcorev1.WorkRequest{RunnerId: "botcore-doctor", MaxTurns: 1}))
	if err == nil {
		for work.Receive() {
		}
		err = work.Err()
		_ = work.Close()
	}
	if got.Runner, got.Other = answered(err); got.Runner != nil && got.Runner.Code == command.CodeInvalid {
		got.Runner = nil
	}
	return got
}

// answered splits an error into one that botcore gave and one of anybody else.
func answered(err error) (*command.Error, error) {
	if err == nil {
		return nil, nil
	}
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return nil, err
	}
	for _, d := range ce.Details() {
		v, verr := d.Value()
		if detail, ok := v.(*botcorev1.ErrorDetail); verr == nil && ok {
			e := &command.Error{Code: command.CodeInternal, Message: detail.GetMessage(), Fix: detail.GetFix()}
			for code, c := range codes {
				// Two codes are the same to an SDK, and not in HTTP.
				if c.proto == detail.GetCode() && c.connect == ce.Code() {
					e.Code = code
				}
			}
			return e, nil
		}
	}
	return nil, err
}

// probing adds what every call carries.
type probing struct{ token string }

func (p probing) headers(h http.Header) {
	h.Set(VersionHeader, command.ProtocolVersion)
	if p.token != "" {
		h.Set("Authorization", "Bearer "+p.token)
	}
}

func (p probing) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, r connect.AnyRequest) (connect.AnyResponse, error) {
		p.headers(r.Header())
		return next(ctx, r)
	}
}

func (p probing) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, s connect.Spec) connect.StreamingClientConn {
		c := next(ctx, s)
		p.headers(c.RequestHeader())
		return c
	}
}

func (p probing) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}
