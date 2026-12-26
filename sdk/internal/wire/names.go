package wire

import (
	"context"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// KnownName is a tenant or a runtime, with its identifier in the metrics.
type KnownName struct{ ID, Name string }

type known interface {
	GetId() string
	GetName() string
}

func fromKnown[T known](all []T) (out []KnownName) {
	for _, n := range all {
		out = append(out, KnownName{ID: n.GetId(), Name: n.GetName()})
	}
	return out
}

// ListTenants reads a page of the tenants, or of those with the given identifiers.
func (c *Conn) ListTenants(ctx context.Context, ids []string, limit int, page string) (tenants []KnownName, next string, err error) {
	res, err := repeat(ctx, c, clientRetryFor, c.client.ListTenants, &botcorev1.ListTenantsRequest{Ids: ids, Limit: clamp(limit), PageToken: page})
	if err != nil {
		return nil, "", err
	}
	return fromKnown(res.GetTenants()), res.GetNextPageToken(), nil
}

// ListRuntimes reads a page of the runtimes, or of those with the given identifiers.
func (c *Conn) ListRuntimes(ctx context.Context, ids []string, limit int, page string) (runtimes []KnownName, next string, err error) {
	res, err := repeat(ctx, c, clientRetryFor, c.client.ListRuntimes, &botcorev1.ListRuntimesRequest{Ids: ids, Limit: clamp(limit), PageToken: page})
	if err != nil {
		return nil, "", err
	}
	return fromKnown(res.GetRuntimes()), res.GetNextPageToken(), nil
}
