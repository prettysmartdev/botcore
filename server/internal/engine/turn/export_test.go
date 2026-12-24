package turn

// EarlyWaiting is how many pieces of early text wait for the next query.
func (t *Turns) EarlyWaiting() (n int) {
	t.early.mu.Lock()
	defer t.early.mu.Unlock()
	for _, b := range t.early.waiting {
		n += len(b.keys)
	}
	return n
}
