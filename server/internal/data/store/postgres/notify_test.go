package postgres_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// A pooler gives the session of the sender to other transactions too, and botcore's
// must wait for the disk. So nothing that the sender sets may stay in the session.
func TestSenderLeavesDurabilityAlone(t *testing.T) {
	cfg, err := pgxpool.ParseConfig(dbtest.Postgres(t).URL)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	st := postgres.New(pool)
	defer st.Close()
	sender, err := st.Notifier().Sender(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	check := func(when string) {
		t.Helper()
		var mode string
		if err := postgres.SenderConn(sender).QueryRow(t.Context(), `SHOW synchronous_commit`).Scan(&mode); err != nil {
			t.Fatal(err)
		}
		if mode != "on" {
			t.Errorf("%s, synchronous_commit is %s in the session", when, mode)
		}
	}
	check("before the first message")
	if err := sender.Send(t.Context(), "hello"); err != nil {
		t.Fatal(err)
	}
	check("after a message")
}
