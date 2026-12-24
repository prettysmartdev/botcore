package model

import "errors"

// Errors the data layer returns. Layer 2 maps them to codes; anything else
// becomes an internal error. Wrap them with %w to add what and why.
var (
	// ErrLeaseLost: the epoch or owner no longer matches, or the thread is
	// gone. The whole transaction was rolled back.
	ErrLeaseLost = errors.New("lease lost")
	ErrNotFound  = errors.New("not found")
	// ErrBusy: a queue limit is reached.
	ErrBusy = errors.New("busy")
	// ErrInvalid: the input is wrong and a retry won't help.
	ErrInvalid = errors.New("invalid")
	// ErrLimit: a tree limit is reached.
	ErrLimit = errors.New("limit exceeded")
	// ErrHasChildren: a thread with children can only be deleted as a tree.
	ErrHasChildren = errors.New("thread has children")
)
