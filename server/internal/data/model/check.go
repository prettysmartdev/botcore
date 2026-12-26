package model

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// The checks of input that more than one layer makes. An operation makes them
// before anything else, and a store makes them again, because it is also used
// without the layers above. Each returns nil or an error that wraps ErrInvalid.

// invalidError is wrong input, in words that say so by themselves.
type invalidError string

func (e invalidError) Error() string { return string(e) }

// Unwrap returns ErrInvalid.
func (e invalidError) Unwrap() error { return ErrInvalid }

// Invalid returns an error that wraps ErrInvalid and whose text is only the message.
func Invalid(format string, args ...any) error {
	return invalidError(fmt.Sprintf(format, args...))
}

// Check refuses a target that doesn't name exactly one thing.
func (t CancelTarget) Check() error {
	set := 0
	for _, id := range []string{t.Turn, t.Thread, t.Tree} {
		if id != "" {
			set++
		}
	}
	if set != 1 {
		return Invalid("cancel names one turn, one thread or one tree")
	}
	return nil
}

// CheckAgent refuses a thread that has neither a runtime nor a bot, or both.
func CheckAgent(runtime, bot string) error {
	if (runtime == "") == (bot == "") {
		return Invalid("a thread needs a runtime or a bot, and not both")
	}
	return nil
}

// CheckBot refuses a bot without a name or a runtime.
func CheckBot(name, runtime string) error {
	if name == "" || runtime == "" {
		return Invalid("a bot needs a name and a runtime")
	}
	return nil
}

// LongRef returns the name of the first ref, in the order of names, whose value is
// over MaxRefBytes. It is false if there is none.
func LongRef(refs map[string]string) (name string, long bool) {
	for _, k := range slices.Sorted(maps.Keys(refs)) {
		if len(refs[k]) > MaxRefBytes {
			return k, true
		}
	}
	return "", false
}

// CheckRefs refuses values over the limit.
func CheckRefs(refs map[string]string) error {
	if k, long := LongRef(refs); long {
		return fmt.Errorf("%w: ref %q has %d bytes, and the most is %d", ErrInvalid, k, len(refs[k]), MaxRefBytes)
	}
	return nil
}

// CheckAnswer refuses an answer that is empty or not JSON. CheckJSON finds what is
// JSON and can't be stored.
func CheckAnswer(raw json.RawMessage) error {
	if !json.Valid(raw) {
		return Invalid("the answer is not JSON")
	}
	return nil
}

// CheckOwner refuses a claim that names no owner.
func CheckOwner(owner string) error {
	if owner == "" {
		return fmt.Errorf("%w: a claim needs an owner", ErrInvalid)
	}
	return nil
}

// CheckJobs refuses jobs for the outbox that have no queue, or whose data is not
// JSON.
func CheckJobs(jobs []OutboxJob) error {
	for _, j := range jobs {
		if j.Queue == "" {
			return fmt.Errorf("%w: an outbox job names no queue", ErrInvalid)
		}
		if len(j.Data) > 0 && !json.Valid(j.Data) {
			return fmt.Errorf("%w: the data of an outbox job for queue %q is not JSON", ErrInvalid, j.Queue)
		}
	}
	return nil
}

// CheckEvents refuses events of a runner that have no type or one of botcore's, or
// whose data is not JSON.
func CheckEvents(events []NewEvent) error {
	for _, e := range events {
		if e.Type == "" || reserved(e.Type) {
			return fmt.Errorf("%w: event type %q is empty or one of botcore's own", ErrInvalid, e.Type)
		}
		if len(e.Data) > 0 && !json.Valid(e.Data) {
			return fmt.Errorf("%w: the data of event %q is not JSON", ErrInvalid, e.Type)
		}
	}
	return nil
}

// reserved reports whether an event type is one botcore writes itself.
func reserved(typ string) bool {
	for _, p := range []string{"turn.", "step.", "child.", "question."} {
		if strings.HasPrefix(typ, p) {
			return true
		}
	}
	return typ == EventQuestion || typ == EventAnswer
}
