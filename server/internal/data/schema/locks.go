package schema

// The first keys of botcore's advisory locks on Postgres, which say that they are
// botcore's. All of them have two keys, and Postgres keeps those apart from the
// locks with one. The second key is an oid, which is unique in the database that
// the lock belongs to.
const (
	// FeedLock goes with the oid of the events table. Whoever stores in the same
	// table finds the same lock, whatever its search_path is, and nobody else does.
	FeedLock = 0x626f7463 // "botc"
	// MigrationLock goes with the oid of the Postgres schema that the tables are in.
	MigrationLock = 0x626f7464 // "botd"
)
