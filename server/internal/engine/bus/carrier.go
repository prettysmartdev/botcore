package bus

import "context"

// Carrier moves messages between the instances of one installation. It is
// the only part of a bus outside the database that differs from one such bus to
// the next: the embedded NATS is one, and Redis can be another. All that is the
// same for them is in carried: what a message holds, the seal, the labels, who
// listens to what, and what happens to a message that arrives.
//
// A carrier knows nothing of what it carries. It may lose, repeat and reorder
// messages, and deliver those of strangers. It must not block a caller: what it
// can't send now, it drops.
type Carrier interface {
	// Run connects to the other instances and stays connected until ctx ends. It
	// hands what arrives to r, also this instance's own messages if it gets them
	// back.
	Run(ctx context.Context, r Receiver)
	// Wake sends a message to all other instances, now or never.
	Wake(msg []byte)
	// Text sends a message once, to the instances that listen to one of its two
	// labels, now or never.
	Text(tenant, root Label, msg []byte)
	// Listen asks for the messages of Text that have this label, until Unlisten.
	// It is remembered through any loss of the connection, and may come before
	// Run. Each label is asked for once.
	Listen(of Of, l Label)
	Unlisten(of Of, l Label)
	// Settle returns when what Listen asked for so far is in place, or ctx ends,
	// or it can't be for now.
	Settle(ctx context.Context)
	// Flush tries to get what was sent on its way before ctx ends.
	Flush(ctx context.Context)
	// Status is how it stands with the connection to the others.
	Status() Status
}

// Private is for a Carrier on which a message goes straight from one instance of the
// installation to another, over a connection that only those two can read and write, such as
// mutual TLS between them. Then messages are sealed only if the operator asks for it.
// Any other carrier gets sealed messages and nothing else. One with a server in between
// is not private, also with TLS to that server, because the server reads along.
type Private interface {
	Carrier
	Private()
}

// Receiver takes what a carrier delivers. Its methods don't block, and may be
// called from several goroutines.
type Receiver interface {
	Wake(msg []byte)
	Text(msg []byte)
}

// Status is how a bus stands with the other instances.
type Status struct {
	State State
	// Alive is how many instances the database lists as alive, this one among
	// them, and Connected how many of those this one hears, itself among them.
	// Both are 0 for a bus that can't tell.
	Alive, Connected int
	// Joined counts the times that this instance began to hear another one. What
	// that one sent before is lost, so the instance looks at the database then.
	Joined uint64
}
