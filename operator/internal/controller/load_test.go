package controller

import (
	"testing"

	"github.com/prettysmartdev/botcore/operator/internal/scaling"
)

func TestSumOf(t *testing.T) {
	type all = map[string]scaling.Load
	for name, c := range map[string]struct {
		all     all
		ready   int64
		unknown bool
	}{
		"both":                       {all{"a": {Ready: 2}, "b": {Ready: 3}, "other": {Ready: 9}}, 5, false},
		"one has nothing":            {all{"a": {Ready: 2}, "b": {}}, 2, false},
		"one isn't there":            {all{"a": {Ready: 2}}, 0, true},
		"the others have nothing":    {all{"a": {Ready: 2}, "other": {}}, 0, true},
		"it can be among the others": {all{"a": {Ready: 2}, "other": {Ready: 1}}, 0, true},
		"others run":                 {all{"a": {Ready: 2}, "other": {Running: 1}}, 0, true},
	} {
		got, err := sumOf(c.all, []string{"a", "b"})
		if int64(got.Ready) != c.ready || (err != nil) != c.unknown {
			t.Errorf("%s: got %+v, %v", name, got, err)
		}
	}
}
