package rpc

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
)

// Every error has its code in a detail, unavailable too: without one, an SDK
// takes a database that is away for a botcore that can't be reached.
func TestErrorCodes(t *testing.T) {
	for code, want := range map[command.Code]botcorev1.ErrorCode{
		command.CodeInternal:           botcorev1.ErrorCode_ERROR_CODE_INTERNAL,
		command.CodeLeaseLost:          botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST,
		command.CodeBusy:               botcorev1.ErrorCode_ERROR_CODE_BUSY,
		command.CodeDenied:             botcorev1.ErrorCode_ERROR_CODE_DENIED,
		command.CodeUnauthenticated:    botcorev1.ErrorCode_ERROR_CODE_DENIED,
		command.CodeNotFound:           botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND,
		command.CodeUnsupportedVersion: botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION,
		command.CodeInvalid:            botcorev1.ErrorCode_ERROR_CODE_INVALID,
		command.CodeLimitExceeded:      botcorev1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED,
		command.CodeHasChildren:        botcorev1.ErrorCode_ERROR_CODE_HAS_CHILDREN,
		command.CodeUnavailable:        botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE,
	} {
		var ce *connect.Error
		if !errors.As(toConnect(&command.Error{Code: code, Message: "m", Fix: "f"}), &ce) || len(ce.Details()) != 1 {
			t.Errorf("code %d: got %v without one detail", code, ce)
			continue
		}
		v, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
		detail, ok := v.(*botcorev1.ErrorDetail)
		if err != nil || !ok || detail.GetCode() != want || detail.GetMessage() != "m" || detail.GetFix() != "f" {
			t.Errorf("code %d: got %v, %v; want %v", code, v, err, want)
		}
		if unavailable := code == command.CodeUnavailable; unavailable != (ce.Code() == connect.CodeUnavailable) {
			t.Errorf("code %d travels as %v", code, ce.Code())
		}
	}
}
