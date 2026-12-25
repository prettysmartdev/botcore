package ops

import (
	"context"
)

var threadThere = SQL(`SELECT EXISTS (SELECT 1 FROM threads WHERE id = $1)`)

// CheckThread refuses a thread that isn't there.
func CheckThread(ctx context.Context, r Reader, id string) error {
	var there bool
	err := get(ctx, r, []any{&there}, threadThere, Ident(id))
	if err == nil && !there {
		return NotFound("thread", id)
	}
	return err
}
