package config

import (
	"fmt"
	"time"
)

// Tuning are the values that are no settings, because nobody has had a reason to
// set one. Whoever builds a part of botcore passes them on. No part has a default of
// its own.
type Tuning struct {
	// QueueBatch is how many threads one look for ready ones takes, and QueuePerTenant
	// how many of one tenant.
	QueueBatch, QueuePerTenant int
	// OutboxBatch is how many jobs of a queue an instance takes at once. OutboxRetry
	// is how long one waits after its first failure. The wait doubles with each
	// further one, up to OutboxRetryMost.
	OutboxBatch                  int
	OutboxRetry, OutboxRetryMost time.Duration
	// DeletionBatch is few enough for a runner's stream to take at once.
	DeletionBatch int
	// InboxThreads is how many threads one look at the inbox takes, InboxRows how many
	// rows of each before others get their turn, and InboxWorkers how many threads
	// are moved side by side.
	InboxThreads, InboxRows, InboxWorkers int
	// InboxIdle is about how long a submit in an app's transaction waits at most
	// before it is in the queue, if nothing else keeps it. The sweep interval counts
	// if that is less. InboxRetry is the wait after a look that failed.
	InboxIdle, InboxRetry time.Duration
	// SubmitWait is how long a submit waits at most for a locked thread.
	SubmitWait time.Duration
	// FeedPage is how many events one read of the log looks at, FeedRecent how many are
	// kept for readers who come back, and FeedQueue how many may wait for one reader.
	FeedPage, FeedRecent, FeedQueue int
	// FeedCheckpoint is how long a live reader may hear nothing.
	FeedCheckpoint time.Duration
	// BridgeRetry is the wait before a bridge receives again after a failure.
	BridgeRetry time.Duration
	// WaitRetry is how long a runtime that can't park waits before it asks again.
	WaitRetry time.Duration
	// EventPage is how many events a page of a thread's log holds at most.
	EventPage int
	// MetricsInterval is how often the database is asked for the metrics that come from
	// it. All scrapes get the last answer.
	MetricsInterval time.Duration
}

// Tuned returns the values in use.
func Tuned() Tuning {
	return Tuning{
		QueueBatch: 64, QueuePerTenant: 4,
		OutboxBatch: 16, OutboxRetry: time.Second, OutboxRetryMost: time.Minute,
		DeletionBatch: 16,
		InboxThreads:  64, InboxRows: 16, InboxWorkers: 4,
		InboxIdle: 100 * time.Millisecond, InboxRetry: time.Second, SubmitWait: 10 * time.Second,
		FeedPage: 500, FeedRecent: 4096, FeedQueue: 1024, FeedCheckpoint: 10 * time.Second,
		BridgeRetry: time.Second, WaitRetry: time.Second,
		EventPage: 500, MetricsInterval: 15 * time.Second,
	}
}

// Need refuses a value that a part can't do without and that is missing. what names
// it, such as "the sweep interval".
func Need[T int | time.Duration](what string, v T) error {
	if v <= 0 {
		return fmt.Errorf("%s must be positive", what)
	}
	return nil
}
