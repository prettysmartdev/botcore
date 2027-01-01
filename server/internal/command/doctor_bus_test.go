package command

import (
	"crypto/tls"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// The check of the bus tries every instance that is alive at its address, and
// tells which don't answer as an instance of this installation does: over mutual
// TLS with a certificate from the same key, and then as a NATS server.
func TestDoctorBus(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	look := func() Check {
		t.Helper()
		d := &doctor{key: dbtest.Key}
		d.bus(t.Context(), db.Store)
		if len(d.checks) != 1 || d.checks[0].Name != "bus" || (d.checks[0].Status == CheckFailed) != (d.checks[0].Fix != "") {
			t.Fatalf("the checks are %+v", d.checks)
		}
		return d.checks[0]
	}
	if c := look(); c.Status != CheckOK || !strings.Contains(c.Message, "no instance") {
		t.Errorf("without instances: %+v", c)
	}
	// listen answers with says, inside TLS with a certificate of the key if there is one.
	listen := func(key instkey.Key, says string) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		if !key.IsZero() {
			certified, err := key.BusTLS(nil)
			if err != nil {
				t.Fatal(err)
			}
			ln = tls.NewListener(ln, certified)
		}
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				go func() {
					defer func() { _ = conn.Close() }()
					if _, err := conn.Write([]byte(says)); err == nil {
						_, _ = conn.Read(make([]byte, 1)) // until the other side has read
					}
				}()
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
	beat("a", listen(dbtest.Key, "INFO {\"server_id\":\"x\"}\r\n"))
	beat("b", listen(dbtest.Key, "INFO {}\r\n"))
	beat("on another bus", "")
	if c := look(); c.Status != CheckOK || !strings.Contains(c.Message, "the 2 instances") || !strings.Contains(c.Message, "1 more") {
		t.Errorf("with two that answer: %+v", c)
	}
	gone := listen(dbtest.Key, "")
	other := listen(instkey.Key{}, "HTTP/1.1 400 Bad Request\r\n\r\n")
	plain := listen(instkey.Key{}, "INFO {}\r\n") // a NATS server without TLS
	foreign := listen(instkey.New(), "INFO {}\r\n")
	web := listen(dbtest.Key, "HTTP/1.1 400 Bad Request\r\n\r\n")
	beat("c", gone)
	beat("d", other)
	beat("f", plain)
	beat("g", foreign)
	beat("h", web)
	nobody, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := nobody.Addr().String()
	_ = nobody.Close()
	beat("e", closed)
	c := look()
	if c.Status != CheckFailed || !strings.Contains(c.Message, "6 of the 8") {
		t.Errorf("with three that don't answer: %+v", c)
	}
	for _, address := range []string{gone, other, closed, plain, foreign, web} {
		if !strings.Contains(c.Message, address) {
			t.Errorf("the message doesn't name %s: %s", address, c.Message)
		}
	}
	if !strings.Contains(c.Message, foreign+" (an instance with another installation key") || strings.Count(c.Message, "another installation key") != 1 {
		t.Errorf("the message doesn't tell the other installation apart: %s", c.Message)
	}
	if !strings.Contains(c.Message, "refused") || strings.Count(c.Message, closed) != 1 {
		t.Errorf("the message is %s", c.Message)
	}
	// One that stopped a while ago is not asked.
	db.Exec(t, `UPDATE instances SET seen_at = seen_at - interval '1 minute' WHERE id IN ('c', 'd', 'e', 'f', 'g', 'h')`)
	if c := look(); c.Status != CheckOK {
		t.Errorf("after they stopped: %+v", c)
	}
	// Without the key there is no certificate to show, and nothing is tried.
	d := &doctor{}
	d.bus(t.Context(), db.Store)
	if len(d.checks) != 1 || d.checks[0].Status != CheckSkipped || !strings.Contains(d.checks[0].Message, "installation key") {
		t.Errorf("without a key: %+v", d.checks)
	}
	// A real instance of another installation is told apart too: there the other
	// side refuses this one's certificate.
	stranger, err := instkey.New().BusTLS(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := natsThere(t.Context(), listen(dbtest.Key, "INFO {}\r\n"), stranger); err == nil || !strings.Contains(err.Error(), "another installation key") {
		t.Errorf("with another key: %v", err)
	}
}
