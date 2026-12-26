package sqlite

import "github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"

// The queries of a submit, for a test that asks for their plans.
var (
	admitQuery  = dialect.Text(ops.AdmitQuery)
	tenantQuery = dialect.Text(ops.TenantQuery)
	rowsQuery   = dialect.Text(ops.RowsQuery)
	foundQuery  = dialect.Text(ops.FoundQuery)
)
