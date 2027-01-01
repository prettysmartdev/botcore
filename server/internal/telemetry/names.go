package telemetry

import (
	"cmp"

	"go.opentelemetry.io/otel/attribute"
)

// /metrics needs no token, and a collector can belong to others. So labels and spans
// don't have the names of tenants, runtimes and runners, but identifiers that say
// nothing to whoever may not ask for the names. This file is the only place that puts one
// there: the methods of Metrics for LabelTenant and LabelRuntime, and identified for a span.

// IDs gives tenants, runtimes and runners the identifiers that labels and spans have.
// names.IDs is what botcore uses. Several goroutines may use it at once. An empty one says
// that it isn't known.
type IDs interface {
	Tenant(name string) string
	Runtime(name string) string
	Runner(name string) string
}

// Other is the label of what must not or can't be named: the runtime of a turn that
// no runner has ever started, because anybody may have made that up, or of one that no
// token names and no runner offers, all tenants together that are too many to have
// a series each, and what has no identifier that is known. No identifier looks like it.
const Other = "other"

// tenant and runtime are labels. An empty name is Other.
func (m *Metrics) tenant(name string) attribute.KeyValue {
	if name != "" {
		name = m.ids.Tenant(name)
	}
	return tenantID(name)
}

func (m *Metrics) runtime(name string) attribute.KeyValue {
	if name != "" {
		name = m.ids.Runtime(name)
	}
	return runtimeID(name)
}

func tenantID(id string) attribute.KeyValue { return attribute.String(LabelTenant, cmp.Or(id, Other)) }
func runtimeID(id string) attribute.KeyValue {
	return attribute.String(LabelRuntime, cmp.Or(id, Other))
}

// identified is a with identifiers in the place of names. Without ids it has neither.
func (a Attrs) identified(ids IDs) Attrs {
	if ids == nil {
		a.Tenant, a.Runtime, a.Runner = "", "", ""
		return a
	}
	if a.Tenant != "" {
		a.Tenant = ids.Tenant(a.Tenant)
	}
	if a.Runtime != "" {
		a.Runtime = ids.Runtime(a.Runtime)
	}
	if a.Runner != "" {
		a.Runner = ids.Runner(a.Runner)
	}
	return a
}
