package wiretest

import (
	"context"
	"net/http"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
)

// stuck is a botcore whose lists go round in a circle.
type stuck struct {
	botcorev1connect.UnimplementedClientServiceHandler
	calls int
}

// Stuck serves lists that go round in a circle, and counts the calls.
func Stuck() (calls *int, h http.Handler) {
	s := &stuck{}
	_, h = botcorev1connect.NewClientServiceHandler(s)
	return &s.calls, h
}

func (s *stuck) next() string { s.calls++; return []string{"a", "b"}[s.calls%2] }

func (s *stuck) ListThreads(context.Context, *connect.Request[botcorev1.ListThreadsRequest]) (*connect.Response[botcorev1.ListThreadsResponse], error) {
	return connect.NewResponse(&botcorev1.ListThreadsResponse{NextPageToken: s.next()}), nil
}

func (s *stuck) ListRunners(context.Context, *connect.Request[botcorev1.ListRunnersRequest]) (*connect.Response[botcorev1.ListRunnersResponse], error) {
	return connect.NewResponse(&botcorev1.ListRunnersResponse{NextPageToken: s.next()}), nil
}

func (s *stuck) ListTenants(context.Context, *connect.Request[botcorev1.ListTenantsRequest]) (*connect.Response[botcorev1.ListTenantsResponse], error) {
	return connect.NewResponse(&botcorev1.ListTenantsResponse{NextPageToken: s.next()}), nil
}

func (s *stuck) ListRuntimes(context.Context, *connect.Request[botcorev1.ListRuntimesRequest]) (*connect.Response[botcorev1.ListRuntimesResponse], error) {
	return connect.NewResponse(&botcorev1.ListRuntimesResponse{NextPageToken: s.next()}), nil
}

// The steps of its turns go on without end too.
func (s *stuck) ListTurns(context.Context, *connect.Request[botcorev1.ListTurnsRequest]) (*connect.Response[botcorev1.ListTurnsResponse], error) {
	return connect.NewResponse(&botcorev1.ListTurnsResponse{Turns: []*botcorev1.TurnSummary{{Id: "u", MoreSteps: s.next()}}}), nil
}
