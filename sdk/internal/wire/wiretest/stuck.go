package wiretest

import (
	"context"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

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
	service, mux := connect.NewServer(), http.NewServeMux()
	botcorev1connect.RegisterClientServiceHandler(service, s)
	connecthttp.Mount(mux, service)
	return &s.calls, mux
}

func (s *stuck) next() string { s.calls++; return []string{"a", "b"}[s.calls%2] }

func (s *stuck) ListThreads(context.Context, *botcorev1.ListThreadsRequest) (*botcorev1.ListThreadsResponse, error) {
	return &botcorev1.ListThreadsResponse{NextPageToken: s.next()}, nil
}

func (s *stuck) ListRunners(context.Context, *botcorev1.ListRunnersRequest) (*botcorev1.ListRunnersResponse, error) {
	return &botcorev1.ListRunnersResponse{NextPageToken: s.next()}, nil
}

func (s *stuck) ListTenants(context.Context, *botcorev1.ListTenantsRequest) (*botcorev1.ListTenantsResponse, error) {
	return &botcorev1.ListTenantsResponse{NextPageToken: s.next()}, nil
}

func (s *stuck) ListRuntimes(context.Context, *botcorev1.ListRuntimesRequest) (*botcorev1.ListRuntimesResponse, error) {
	return &botcorev1.ListRuntimesResponse{NextPageToken: s.next()}, nil
}

// The steps of its turns go on without end too.
func (s *stuck) ListTurns(context.Context, *botcorev1.ListTurnsRequest) (*botcorev1.ListTurnsResponse, error) {
	return &botcorev1.ListTurnsResponse{Turns: []*botcorev1.TurnSummary{{Id: "u", MoreSteps: s.next()}}}, nil
}
