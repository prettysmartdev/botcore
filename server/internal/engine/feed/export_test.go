package feed

// Deletes is the store's count of deletes that the feed has acted on.
func (f *Feed) Deletes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deletes
}
