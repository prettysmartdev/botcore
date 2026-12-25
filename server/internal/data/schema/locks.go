package schema

// The first keys of botcore's advisory locks on Postgres, which say that they are
// botcore's. All of them have two keys, and Postgres keeps those apart from the
// locks with one. The second key of the first two is an oid, which is unique in the
// database that the lock belongs to.
const (
	// AppendLock goes with the oid of the events table. Whoever stores in the same
	// table finds the same lock, whatever its search_path is, and nobody else does.
	AppendLock = 0x626f7463 // "botc"
	// MigrationLock goes with the oid of the Postgres schema that the tables are in.
	MigrationLock = 0x626f7464 // "botd"
	// TurnLock goes with a hash of a thread's id. Who writes to the thread shares
	// it, and who waits for the thread wants it alone, and so is the next.
	TurnLock = 0x626f7465 // "bote"
)
