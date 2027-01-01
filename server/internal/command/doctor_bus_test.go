package command

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

// The check of the bus tries every instance that is alive at its address, and
// tells which don't answer as a NATS server does.
func TestDoctorBus(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	look := func() Check {
		t.Helper()
		d := &doctor{}
		d.bus(t.Context(), db.Store)
		if len(d.checks) != 1 || d.checks[0].Name != "bus" || (d.checks[0].Status == CheckFailed) != (d.checks[0].Fix != "") {
			t.Fatalf("the checks are %+v", d.checks)
		}
		return d.checks[0]
	}
	if c := look(); c.Status != CheckOK || !strings.Contains(c.Message, "no instance") {
		t.Errorf("without instances: %+v", c)
	}
	listen := func(says string) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				_, _ = conn.Write([]byte(says))
				_ = conn.Close()
			}
		}()
		return ln.Addr().String()
	}
	beat := func(id, address string) {
		t.Helper()
		if _, err := db.Store.Beat(t.Context(), id, address, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	beat("a", listen("INFO {\"server_id\":\"x\"}\r\n"))
	beat("b", listen("INFO {}\r\n"))
	beat("on another bus", "")
	if c := look(); c.Status != CheckOK || !strings.Contains(c.Message, "the 2 instances") || !strings.Contains(c.Message, "1 more") {
		t.Errorf("with two that answer: %+v", c)
	}
	gone := listen("")
	other := listen("HTTP/1.1 400 Bad Request\r\n\r\n")
	beat("c", gone)
	beat("d", other)
	nobody, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := nobody.Addr().String()
	_ = nobody.Close()
	beat("e", closed)
	c := look()
	if c.Status != CheckFailed || !strings.Contains(c.Message, "3 of the 5") {
		t.Errorf("with three that don't answer: %+v", c)
	}
	for _, address := range []string{gone, other, closed} {
		if !strings.Contains(c.Message, address) {
			t.Errorf("the message doesn't name %s: %s", address, c.Message)
		}
	}
	if !strings.Contains(c.Message, "refused") || strings.Count(c.Message, closed) != 1 {
		t.Errorf("the message is %s", c.Message)
	}
	// One that stopped a while ago is not asked.
	db.Exec(t, `UPDATE instances SET seen_at = seen_at - interval '1 minute' WHERE id IN ('c', 'd', 'e')`)
	if c := look(); c.Status != CheckOK {
		t.Errorf("after they stopped: %+v", c)
	}
}
