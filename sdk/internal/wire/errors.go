package wire

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// TransportError means botcore couldn't be reached or the connection broke. It
// isn't known whether botcore handled the call.
type TransportError struct{ Err error }

func (e *TransportError) Error() string { return "can't reach botcore: " + e.Err.Error() }

func (e *TransportError) Unwrap() error { return e.Err }

// IsTransport reports whether err is a TransportError.
func IsTransport(err error) bool {
	var t *TransportError
	return errors.As(err, &t)
}

// IsRetryable reports whether err is one that can go away by itself: botcore
// can't be reached, is unavailable or is busy.
func IsRetryable(err error) bool { return IsPassing(err) || errors.Is(err, core.ErrBusy) }

// IsPassing reports whether a call that is safe to repeat is repeated after err.
// Busy isn't among them: it can last, and the caller has to know. If such a call
// gives up with one, it isn't known whether botcore did what it asked for.
func IsPassing(err error) bool { return IsTransport(err) || errors.Is(err, core.ErrUnavailable) }

// fromConnect turns an error from a call into a *core.Error, a TransportError
// or, if ctx has ended, the reason it did.
func fromConnect(ctx context.Context, err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		// With ctx, the call that botcore did for it is cut short too.
		if e := fromDetail(ce); e != nil && (e.Code != core.CodeUnavailable || ctx.Err() == nil) {
			return e
		}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if ce == nil {
		return &TransportError{Err: err}
	}
	switch ce.Code() {
	case connect.CodeUnavailable, connect.CodeDeadlineExceeded:
		return &TransportError{Err: err}
	}
	if isNetwork(ce) {
		// The connection broke while the answer was being read.
		return &TransportError{Err: err}
	}
	return &core.Error{Code: core.CodeInternal, Message: ce.Message()}
}

// marking is a client that marks what fails below the messages: the request, and
// reading the answer.
// Connect gives some of these failures the code of an error that a server returns. A
// proxy that resets an HTTP/2 stream with INTERNAL_ERROR, as Envoy does at its time
// limit, would look like an internal error of botcore then. What botcore returns is a
// message, and never comes from here.
type marking struct{ *http.Client }

func (t marking) Do(req *http.Request) (*http.Response, error) {
	res, err := t.Client.Do(req)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, err.Error()).WithCause(err)
	}
	res.Body = answer{res.Body}
	return res, nil
}

type answer struct{ io.ReadCloser }

func (a answer) Read(p []byte) (int, error) {
	n, err := a.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		err = connect.NewError(connect.CodeUnavailable, err.Error()).WithCause(err)
	}
	return n, err
}

func isNetwork(err error) bool {
	var ne net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) || errors.As(err, &ne)
}

func fromDetail(ce *connect.Error) *core.Error {
	for _, d := range ce.Details() {
		v, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			continue
		}
		if detail, ok := v.(*botcorev1.ErrorDetail); ok {
			e := &core.Error{Code: fromCode(detail.GetCode()), Message: detail.GetMessage(), Fix: detail.GetFix()}
			if e.Message == "" {
				e.Message = ce.Message()
			}
			return e
		}
	}
	return nil
}

// fromCode maps a code to the SDK's own. A code this SDK doesn't know, from a
// newer botcore, becomes an internal error and keeps its message.
func fromCode(c botcorev1.ErrorCode) core.Code {
	switch c {
	case botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST:
		return core.CodeLeaseLost
	case botcorev1.ErrorCode_ERROR_CODE_PARKED:
		return core.CodeParked
	case botcorev1.ErrorCode_ERROR_CODE_BUSY:
		return core.CodeBusy
	case botcorev1.ErrorCode_ERROR_CODE_DENIED:
		return core.CodeDenied
	case botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND:
		return core.CodeNotFound
	case botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION:
		return core.CodeUnsupportedVersion
	case botcorev1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN:
		return core.CodeOutcomeUnknown
	case botcorev1.ErrorCode_ERROR_CODE_INVALID:
		return core.CodeInvalid
	case botcorev1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED:
		return core.CodeLimitExceeded
	case botcorev1.ErrorCode_ERROR_CODE_HAS_CHILDREN:
		return core.CodeHasChildren
	case botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE:
		return core.CodeUnavailable
	default:
		return core.CodeInternal
	}
}
