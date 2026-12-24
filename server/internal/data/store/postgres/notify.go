package postgres

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const (
	// maxPayload is under Postgres's limit, which is that a payload is shorter
	// than 8000 bytes.
	maxPayload = 7900
	// quietCheck is how long a listener waits for a message before it asks
	// whether the connection still works.
	quietCheck = 10 * time.Second
	// answerWithin is how long the answer to that may take.
	answerWithin = 5 * time.Second
)

// notifier implements store.Notifier with LISTEN and NOTIFY. Each side has one
// connection outside the pool. They show in pg_stat_activity with the name of
// the channel, which belongs to one Postgres schema, so that installations in
// one database don't hear each other.
type notifier struct{ s *Store }

// Notifier implements store.Store.
func (s *Store) Notifier() store.Notifier { return notifier{s} }

// MaxPayload implements store.Notifier.
func (notifier) MaxPayload() int { return maxPayload }

// connect opens a connection and names it. suffix tells the two apart.
func (n notifier) connect(ctx context.Context, suffix string) (conn *pgx.Conn, channel string, err error) {
	cfg := n.s.pool.Config().ConnConfig.Copy()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if conn, err = pgx.ConnectConfig(ctx, cfg); err != nil {
		return nil, "", err
	}
	// A message that a crash loses is as good as one that was lost on its way,
	// so the sender needn't wait for the disk.
	err = conn.QueryRow(ctx, `WITH c AS (SELECT 'botcore_' || md5(current_schema()) AS channel)
		SELECT channel, set_config('application_name', channel || $1, false), set_config('synchronous_commit', 'off', false)
		FROM c`, suffix).Scan(&channel, nil, nil)
	if err != nil {
		_ = conn.Close(context.WithoutCancel(ctx))
		return nil, "", err
	}
	return conn, channel, nil
}

// Listen implements store.Notifier.
func (n notifier) Listen(ctx context.Context, ready func(), fn func(string)) error {
	conn, channel, err := n.connect(ctx, "/listen")
	if err != nil {
		return dbErr(ctx, err)
	}
	defer func() {
		closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = conn.Close(closing)
	}()
	if _, err := conn.Exec(ctx, `LISTEN `+pgx.Identifier{channel}.Sanitize()); err != nil {
		return dbErr(ctx, err)
	}
	ready()
	for {
		wait, cancel := context.WithTimeout(ctx, quietCheck)
		msg, err := conn.WaitForNotification(wait)
		quiet := wait.Err() != nil && ctx.Err() == nil
		cancel()
		if err == nil {
			fn(msg.Payload)
			continue
		}
		var network net.Error
		if !quiet || conn.IsClosed() || !(pgconn.Timeout(err) || errors.As(err, &network) && network.Timeout()) {
			return dbErr(ctx, err)
		}
		// A connection whose other end vanished looks the same as a quiet one.
		check, cancel := context.WithTimeout(ctx, answerWithin)
		_, err = conn.Exec(check, `SELECT 1`)
		cancel()
		if err != nil {
			return dbErr(ctx, err)
		}
	}
}

// Sender implements store.Notifier.
func (n notifier) Sender(ctx context.Context) (store.Sender, error) {
	conn, channel, err := n.connect(ctx, "/notify")
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	return &sender{conn: conn, channel: channel}, nil
}

type sender struct {
	conn    *pgx.Conn
	channel string
}

// Send implements store.Sender. One statement is one transaction, and Postgres
// lets transactions that notify commit one at a time in the whole cluster.
func (s *sender) Send(ctx context.Context, payloads []string) error {
	_, err := s.conn.Exec(ctx, `SELECT pg_notify($1, p) FROM unnest($2::text[]) p`, s.channel, payloads)
	return dbErr(ctx, err)
}

// Close implements store.Sender.
func (s *sender) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = s.conn.Close(ctx)
}
