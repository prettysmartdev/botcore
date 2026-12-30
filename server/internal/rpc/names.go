package rpc

import (
	"context"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

func (s *clientServer) ListTenants(ctx context.Context, req *botcorev1.ListTenantsRequest) (*botcorev1.ListTenantsResponse, error) {
	id := caller(ctx)
	list, cerr := s.cmds.ListTenants(ctx, id, req.GetIds(), int(req.GetLimit()), req.GetPageToken())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListTenantsResponse{NextPageToken: list.Next}
	for _, n := range list.Names {
		out.Tenants = append(out.Tenants, &botcorev1.Tenant{Id: n.ID, Name: n.Name})
	}
	return out, nil
}

func (s *clientServer) ListRuntimes(ctx context.Context, req *botcorev1.ListRuntimesRequest) (*botcorev1.ListRuntimesResponse, error) {
	id := caller(ctx)
	list, cerr := s.cmds.ListRuntimes(ctx, id, req.GetIds(), int(req.GetLimit()), req.GetPageToken())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListRuntimesResponse{NextPageToken: list.Next}
	for _, n := range list.Names {
		out.Runtimes = append(out.Runtimes, &botcorev1.Runtime{Id: n.ID, Name: n.Name})
	}
	return out, nil
}
