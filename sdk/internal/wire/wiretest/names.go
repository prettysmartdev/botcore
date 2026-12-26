package wiretest

import (
	"context"
	"slices"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// NameQuery is what ListTenants or ListRuntimes was asked for.
type NameQuery struct {
	Call  string
	IDs   []string
	Limit int
	Page  string
}

// names is what the calls for tenants and runtimes return and were asked for.
type names struct {
	tenants, runtimes []wire.KnownName
	asked             []NameQuery
}

// SetNames sets what ListTenants and ListRuntimes return, in pages of two unless
// asked for fewer.
func (s *Server) SetNames(tenants, runtimes []wire.KnownName) {
	s.record(func() { s.names.tenants, s.names.runtimes = tenants, runtimes })
}

// NameQueries returns what ListTenants and ListRuntimes were asked for.
func (s *Server) NameQueries() []NameQuery { return recorded(s, &s.names.asked) }

func (s clientService) listNames(q NameQuery, from *[]wire.KnownName) (some []wire.KnownName, next string, err error) {
	if err := s.enter(q.Call); err != nil {
		return nil, "", toError(err)
	}
	var all []wire.KnownName
	s.record(func() {
		s.names.asked = append(s.names.asked, q)
		for _, n := range *from {
			if len(q.IDs) == 0 || slices.Contains(q.IDs, n.ID) {
				all = append(all, n)
			}
		}
	})
	if some, next, err = page(all, q.Page, int32(q.Limit)); err != nil {
		return nil, "", toError(err)
	}
	return some, next, nil
}

func (s clientService) ListTenants(_ context.Context, req *connect.Request[botcorev1.ListTenantsRequest]) (*connect.Response[botcorev1.ListTenantsResponse], error) {
	m := req.Msg
	some, next, err := s.listNames(NameQuery{"ListTenants", m.GetIds(), int(m.GetLimit()), m.GetPageToken()}, &s.names.tenants)
	if err != nil {
		return nil, err
	}
	out := &botcorev1.ListTenantsResponse{NextPageToken: next}
	for _, n := range some {
		out.Tenants = append(out.Tenants, &botcorev1.Tenant{Id: n.ID, Name: n.Name})
	}
	return connect.NewResponse(out), nil
}

func (s clientService) ListRuntimes(_ context.Context, req *connect.Request[botcorev1.ListRuntimesRequest]) (*connect.Response[botcorev1.ListRuntimesResponse], error) {
	m := req.Msg
	some, next, err := s.listNames(NameQuery{"ListRuntimes", m.GetIds(), int(m.GetLimit()), m.GetPageToken()}, &s.names.runtimes)
	if err != nil {
		return nil, err
	}
	out := &botcorev1.ListRuntimesResponse{NextPageToken: next}
	for _, n := range some {
		out.Runtimes = append(out.Runtimes, &botcorev1.Runtime{Id: n.ID, Name: n.Name})
	}
	return connect.NewResponse(out), nil
}
