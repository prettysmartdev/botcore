package postgres_test

import (
	"errors"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

func TestUsableServers(t *testing.T) {
	for _, c := range []struct {
		recovering bool
		version    int
		want       error
	}{
		{false, 150000, nil},
		{false, 180001, nil},
		{false, 140015, postgres.ErrOldServer},
		{true, 140015, postgres.ErrOldServer},
		{true, 160004, postgres.ErrStandby},
	} {
		err := postgres.Usable(c.recovering, c.version)
		var fix *model.FixError
		if !errors.Is(err, c.want) || c.want != nil && !errors.As(err, &fix) {
			t.Errorf("version %d, recovering %v: %v; want %v", c.version, c.recovering, err, c.want)
		}
	}
}
