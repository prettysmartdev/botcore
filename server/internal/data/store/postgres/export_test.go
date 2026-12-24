package postgres

import "time"

// SetSubmitWait is for tests that don't want to wait as long as a program does.
func (s *Store) SetSubmitWait(d time.Duration) { s.submitWait = d }
