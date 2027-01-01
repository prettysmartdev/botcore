package model_test

import (
	"regexp"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Every instance makes the same identifier for a runner, and each runner has another one.
func TestRunnerID(t *testing.T) {
	a := model.RunnerID("8f0gk2mnq1zz/HJ4RT")
	if !regexp.MustCompile(`^rn_[0-9a-f]{16}$`).MatchString(a) || a != model.RunnerID("8f0gk2mnq1zz/HJ4RT") {
		t.Errorf("the identifier is %s", a)
	}
	if a == model.RunnerID("8f0gk2mnq1zz/HJ4RU") {
		t.Error("another runner has the same one")
	}
}
