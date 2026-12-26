package feed

// Stumble makes the feed panic when it hands out an event of the thread, until the
// returned function is called.
func (f *Feed) Stumble(thread string) (stop func()) {
	set := func(readers map[*reader]struct{}) func() {
		return func() { f.locked(func() { f.readers.threads[thread] = readers }) }
	}
	set(map[*reader]struct{}{nil: {}})()
	return set(nil)
}

// Deletes is the store's count of deletes that the feed has acted on.
func (f *Feed) Deletes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deletes
}
