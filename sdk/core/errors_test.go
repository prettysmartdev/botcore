package core

import (
	"errors"
	"fmt"
	"testing"
)

func TestErrorMatchesByCode(t *testing.T) {
	err := fmt.Errorf("begin step: %w", &Error{Code: CodeBusy, Message: "queue full", Fix: "retry later"})
	if !errors.Is(err, ErrBusy) {
		t.Error("an error with another message should match its sentinel")
	}
	if errors.Is(err, ErrDenied) {
		t.Error("errors with different codes should not match")
	}
	if got, want := err.Error(), "begin step: queue full (retry later)"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if got := (&Error{Code: CodeInvalid}).Error(); got != "invalid" {
		t.Errorf("Error() without a message = %q", got)
	}
}
