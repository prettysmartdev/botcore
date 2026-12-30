package rpc

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
)

// probeTimeout is how long the calls of Probe may take together.
const probeTimeout = 10 * time.Second

// Probe calls the botcore at a URL as a client and as a runner, and changes nothing
// there. The client reads a thread that nobody has. The runner names no runtime,
// which botcore refuses once it has let the runner in, so it is given no turn.
func Probe(ctx context.Context, at, token string) command.Probed {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	// A redirect or another page is no botcore.
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	calls := connect.NewClient(transport(hc, at), probing{token}.intercept)

	var got command.Probed
	_, err := botcorev1connect.NewClientServiceClient(calls).ListEvents(ctx, &botcorev1.ListEventsRequest{ThreadId: "00000000-0000-0000-0000-000000000000"})
	if got.Client, got.Other = answered(err); got.Other != nil {
		return got
	}
	if got.Client != nil && got.Client.Code == command.CodeNotFound {
		got.Client = nil
	}
	work, err := botcorev1connect.NewRuntimeServiceClient(calls).Work(ctx, &botcorev1.WorkRequest{RunnerId: "botcore-doctor", MaxTurns: 1})
	if err == nil {
		for err == nil {
			_, err = work.Receive()
		}
		_ = work.Close()
		if err == io.EOF { // the end, and not an error that comes from one
			err = nil
		}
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
		v, verr := connectproto.UnmarshalErrorDetail(d)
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

func (p probing) intercept(next connect.ClientFunc) connect.ClientFunc {
	return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
		if info, ok := connect.CallInfoForClientContext(ctx); ok {
			info.RequestHeader().Set(VersionHeader, command.ProtocolVersion)
			if p.token != "" {
				info.RequestHeader().Set("Authorization", "Bearer "+p.token)
			}
		}
		return next(ctx, spec)
	}
}

// transport calls the botcore at a base URL as it is written. connect would lose
// what is escaped in its path. The SDK does the same, and for the same reason.
func transport(hc *http.Client, base string) connect.Transport {
	base = strings.TrimRight(base, "/")
	if at, err := url.Parse(base); err == nil {
		root := url.URL{Scheme: at.Scheme, User: at.User, Host: at.Host}
		return connecthttp.NewTransport(below{hc, at}, root.String(), connecthttp.WithReadMaxBytes(0))
	}
	return connecthttp.NewTransport(hc, base, connecthttp.WithReadMaxBytes(0)) // which says what is wrong with it
}

// below sends requests to paths below that of base.
type below struct {
	*http.Client
	base *url.URL
}

func (b below) Do(r *http.Request) (*http.Response, error) {
	to := *r.URL
	to.Path, to.RawPath = b.base.Path+r.URL.Path, b.base.EscapedPath()+r.URL.EscapedPath()
	r = r.WithContext(r.Context())
	r.URL = &to
	return b.Client.Do(r)
}
