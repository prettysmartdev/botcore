package rpc

import (
	"context"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

func (s *clientServer) ListTenants(ctx context.Context, req *connect.Request[botcorev1.ListTenantsRequest]) (*connect.Response[botcorev1.ListTenantsResponse], error) {
	id := caller(ctx)
	list, cerr := s.cmds.ListTenants(ctx, id, req.Msg.GetIds(), int(req.Msg.GetLimit()), req.Msg.GetPageToken())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListTenantsResponse{NextPageToken: list.Next}
	for _, n := range list.Names {
		out.Tenants = append(out.Tenants, &botcorev1.Tenant{Id: n.ID, Name: n.Name})
	}
	return connect.NewResponse(out), nil
}

func (s *clientServer) ListRuntimes(ctx context.Context, req *connect.Request[botcorev1.ListRuntimesRequest]) (*connect.Response[botcorev1.ListRuntimesResponse], error) {
	id := caller(ctx)
	list, cerr := s.cmds.ListRuntimes(ctx, id, req.Msg.GetIds(), int(req.Msg.GetLimit()), req.Msg.GetPageToken())
	if cerr != nil {
		return nil, toConnect(cerr)
	}
	out := &botcorev1.ListRuntimesResponse{NextPageToken: list.Next}
	for _, n := range list.Names {
		out.Runtimes = append(out.Runtimes, &botcorev1.Runtime{Id: n.ID, Name: n.Name})
	}
	return connect.NewResponse(out), nil
}
