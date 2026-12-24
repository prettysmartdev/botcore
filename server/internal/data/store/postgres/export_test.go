package postgres

import "time"

// SetSubmitWait is for tests that don't want to wait as long as a program does.
func (s *Store) SetSubmitWait(d time.Duration) { s.submitWait = d }

// BeginFeed is for a test that does what it does in another order.
var BeginFeed = beginFeed
