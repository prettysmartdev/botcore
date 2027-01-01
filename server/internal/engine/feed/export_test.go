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

// StumbleAtReload makes the feed panic when it has its readers start over, before
// any of them does, until the returned function is called.
func (f *Feed) StumbleAtReload() (stop func()) {
	var all map[*reader]struct{}
	f.locked(func() { all, f.readers.all = f.readers.all, map[*reader]struct{}{nil: {}} })
	return func() { f.locked(func() { f.readers.all = all }) }
}

// Deletes is the store's count of deletes that the feed has acted on.
func (f *Feed) Deletes() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deletes
}

// Forget has the feed let go of all that it only keeps for a while: the turns that
// ended, the threads that went and the steps that are quiet, as a minute does.
func (f *Feed) Forget() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sweep(0)
}
