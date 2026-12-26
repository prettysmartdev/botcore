package rpc

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestFieldLimits(t *testing.T) {
	l := limiter{config.Limits{Input: 20, Result: 21, Event: 22, Outbox: 23, Text: 24, Name: 25, LabelKey: 5, LabelValue: 6,
		Tiers: 2, Labels: 2, Items: 3}}
	long := func(n int) string { return strings.Repeat("x", n) }
	said := func(texts ...string) (out []*botcorev1.Message) {
		for _, text := range texts {
			out = append(out, &botcorev1.Message{Role: "user", Text: text})
		}
		return out
	}
	labels := func(n int) map[string]string {
		out := map[string]string{}
		for i := range n {
			out[strconv.Itoa(i)] = ""
		}
		return out
	}
	commit := func(value int, events ...int) *botcorev1.CommitStepRequest {
		out := &botcorev1.CommitStepRequest{Result: &botcorev1.StepResult{Result: &botcorev1.StepResult_Value{Value: make([]byte, value)}}}
		for _, n := range events {
			out.Events = append(out.Events, &botcorev1.NewEvent{Data: make([]byte, n)})
		}
		return out
	}
	for _, tc := range []struct {
		field     string
		most      int
		fits, not proto.Message
	}{
		{"the input", 20, &botcorev1.SubmitRequest{Input: said(long(6), long(6))}, &botcorev1.SubmitRequest{Input: said(long(6), long(7))}},
		{"the input", 20, &botcorev1.BeginStepRequest{Step: &botcorev1.BeginStepRequest_Spawn{Spawn: &botcorev1.SpawnSpec{Input: said(long(16))}}},
			&botcorev1.BeginStepRequest{Step: &botcorev1.BeginStepRequest_Spawn{Spawn: &botcorev1.SpawnSpec{Input: said(long(17))}}}},
		{"key", 25, &botcorev1.SubmitRequest{Key: long(25)}, &botcorev1.SubmitRequest{Key: long(26)}},
		{"lease.thread_id", 25, &botcorev1.ListEventsRequest{Lease: &botcorev1.Lease{ThreadId: long(25)}}, &botcorev1.ListEventsRequest{Lease: &botcorev1.Lease{ThreadId: long(26)}}},
		{"lease.runner_id", 25, &botcorev1.ListEventsRequest{Lease: &botcorev1.Lease{RunnerId: long(25)}}, &botcorev1.ListEventsRequest{Lease: &botcorev1.Lease{RunnerId: long(26)}}},
		{"input", 3, &botcorev1.SubmitRequest{Input: said("", "", "")}, &botcorev1.SubmitRequest{Input: said("", "", "", "")}},
		{"labels", 2, &botcorev1.CreateThreadRequest{Labels: labels(2)}, &botcorev1.CreateThreadRequest{Labels: labels(3)}},
		{"a key of labels", 5, &botcorev1.CreateThreadRequest{Labels: map[string]string{long(5): ""}}, &botcorev1.CreateThreadRequest{Labels: map[string]string{long(6): ""}}},
		{`labels["k"]`, 6, &botcorev1.CreateThreadRequest{Labels: map[string]string{"k": long(6)}}, &botcorev1.CreateThreadRequest{Labels: map[string]string{"k": long(7)}}},
		{"scope", 2, &botcorev1.CreateThreadRequest{Scope: []string{"a", "b"}}, &botcorev1.CreateThreadRequest{Scope: []string{"a", "b", "c"}}},
		{"selector.under.tiers", 2, &botcorev1.SubscribeRequest{Selector: &botcorev1.Selector{Rule: &botcorev1.Selector_Under{Under: &botcorev1.ScopePath{Tiers: []string{"a"}}}}},
			&botcorev1.SubscribeRequest{Selector: &botcorev1.Selector{Rule: &botcorev1.Selector_Under{Under: &botcorev1.ScopePath{Tiers: []string{"a", "b", "c"}}}}}},
		{"answer", 21, &botcorev1.AnswerRequest{Answer: make([]byte, 21)}, &botcorev1.AnswerRequest{Answer: make([]byte, 22)}},
		{"ask.question", 21, &botcorev1.BeginStepRequest{Step: &botcorev1.BeginStepRequest_Ask{Ask: &botcorev1.AskSpec{Question: make([]byte, 21)}}},
			&botcorev1.BeginStepRequest{Step: &botcorev1.BeginStepRequest_Ask{Ask: &botcorev1.AskSpec{Question: make([]byte, 22)}}}},
		{"result.value", 21, commit(21), commit(22)},
		{"events[1].data", 22, commit(0, 22, 22, 22), commit(0, 22, 23)},
		{"events", 3, commit(0, 0, 0, 0), commit(0, 0, 0, 0, 0)},
		{"outbox[0].data", 23, &botcorev1.CommitStepRequest{Outbox: []*botcorev1.OutboxJob{{Data: make([]byte, 23)}}},
			&botcorev1.CommitStepRequest{Outbox: []*botcorev1.OutboxJob{{Data: make([]byte, 24)}}}},
		{"page_token", maxPageToken, &botcorev1.ListThreadsRequest{PageToken: long(maxPageToken)}, &botcorev1.ListThreadsRequest{PageToken: long(maxPageToken + 1)}},
		{"page_token", maxPageToken, &botcorev1.ListTurnsRequest{PageToken: long(maxPageToken)}, &botcorev1.ListTurnsRequest{PageToken: long(maxPageToken + 1)}},
		{"page_token", maxPageToken, &botcorev1.ListTenantsRequest{PageToken: long(maxPageToken)}, &botcorev1.ListTenantsRequest{PageToken: long(maxPageToken + 1)}},
		{"page_token", maxPageToken, &botcorev1.ListRuntimesRequest{PageToken: long(maxPageToken)}, &botcorev1.ListRuntimesRequest{PageToken: long(maxPageToken + 1)}},
		{"under.tiers", 2, &botcorev1.ListThreadsRequest{Under: &botcorev1.ScopePath{Tiers: []string{"a"}}}, &botcorev1.ListThreadsRequest{Under: &botcorev1.ScopePath{Tiers: []string{"a", "b", "c"}}}},
		{"text", 24, &botcorev1.StreamTextRequest{Text: long(24)}, &botcorev1.StreamTextRequest{Text: long(25)}},
		{"result", 21, &botcorev1.EndTurnRequest{Result: make([]byte, 21)}, &botcorev1.EndTurnRequest{Result: make([]byte, 22)}},
		{"error", 21, &botcorev1.EndTurnRequest{Error: long(21)}, &botcorev1.EndTurnRequest{Error: long(22)}},
	} {
		if e := l.check(tc.fits); e != nil {
			t.Errorf("%s within its limit: %v", tc.field, e)
		}
		e := l.check(tc.not)
		if e == nil {
			t.Errorf("%s over its limit was accepted", tc.field)
		} else if e.Code != command.CodeInvalid || !strings.Contains(e.Message, tc.field+" has ") || !strings.HasSuffix(e.Message, " "+strconv.Itoa(tc.most)) {
			t.Errorf("%s: %d, %q; want an invalid error with the field and %d", tc.field, e.Code, e.Message, tc.most)
		}
	}
	// A runner that holds many threads must be able to keep them all.
	if e := l.check(&botcorev1.HeartbeatRequest{Leases: make([]*botcorev1.Lease, 100)}); e != nil {
		t.Errorf("many leases: %v", e)
	}
}

// bytes in a message are data of somebody's, for which a name's limit is a
// wrong one. So each such field has a rule.
func TestDataHasRules(t *testing.T) {
	l := limiter{config.Limits{}.OrDefault()}
	var seen []protoreflect.FullName
	var visit func(m protoreflect.MessageDescriptor)
	visit = func(m protoreflect.MessageDescriptor) {
		if slices.Contains(seen, m.FullName()) {
			return
		}
		seen = append(seen, m.FullName())
		for i := range m.Fields().Len() {
			f := m.Fields().Get(i)
			if f.Kind() == protoreflect.BytesKind && l.fields(f.FullName()).bytes == 0 {
				t.Errorf("%s has no rule", f.FullName())
			}
			if f.Message() != nil {
				visit(f.Message())
			}
		}
	}
	for _, file := range []protoreflect.FileDescriptor{botcorev1.File_botcore_v1_client_proto, botcorev1.File_botcore_v1_runtime_proto} {
		methods := file.Services().Get(0).Methods()
		for i := range methods.Len() {
			visit(methods.Get(i).Input())
		}
	}
	if len(seen) < 20 {
		t.Errorf("looked only at %v", seen)
	}
}
