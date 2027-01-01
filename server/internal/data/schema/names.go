package schema

// A trigger on threads stores the names of each in known_names, and the runtime with its
// tenant in known_runtimes. The stores look both up, and add names that no thread has yet.
//
// A name gets its identifier when it is stored: t_ or r_ and 16 random
// hexadecimal digits, which the database makes. So every instance reads the same one,
// and a backup has it too.

// NewIDPostgres makes an identifier for a name of the kind that an expression gives, and
// NewIDSQLite is the same. The trigger on threads, in the migrations, has the same text.
func NewIDPostgres(kind string) string {
	return `left(` + kind + `, 1) || '_' || replace(substr(gen_random_uuid()::text, 20), '-', '')`
}

// NewIDSQLite is NewIDPostgres in the words of SQLite.
func NewIDSQLite(kind string) string {
	return `substr(` + kind + `, 1, 1) || '_' || lower(hex(randomblob(8)))`
}

// TenantKeyPostgres is known_runtimes.tenant_key for a tenant.
func TenantKeyPostgres(tenant string) string {
	return `encode(substr(sha256(convert_to(` + tenant + `, 'UTF8')), 1, 16), 'hex')::uuid`
}
