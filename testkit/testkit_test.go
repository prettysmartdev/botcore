//go:build unix

package testkit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The programs of these tests are this one, which TESTKIT_PLAYS gives a part.
func TestMain(m *testing.M) {
	switch part := os.Getenv("TESTKIT_PLAYS"); part {
	case "":
		os.Exit(m.Run())
	case "server":
		serve(os.Getenv("TESTKIT_LISTEN"))
	case "suite": // that starts one of each and hangs
		for _, part := range []string{"polite", "deaf"} {
			if _, err := Start(bare{}, play(part, os.Getenv("TESTKIT_AT")), filepath.Join(os.Getenv("TESTKIT_DIR"), "log")); err != nil {
				log.Fatal(err)
			}
		}
		select {}
	default:
		// The test sees by the end of the connection that this process is gone.
		c, err := net.Dial("tcp", os.Getenv("TESTKIT_AT"))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Fprintf(c, "%-6s", part)
		if part == "polite" {
			_, _ = io.Copy(io.Discard, os.Stdin)
			os.Exit(1)
		}
		_, _ = io.Copy(io.Discard, c)
	}
}

func serve(addr string) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("botcore is serving listen=%s", ln.Addr())
	for {
		if c, err := ln.Accept(); err == nil {
			_ = c.Close()
		}
	}
}

func play(part, at string) *exec.Cmd {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "TESTKIT_PLAYS="+part, "TESTKIT_AT="+at)
	return cmd
}

// bare is the test of a suite that never gets to its end.
type bare struct{ testing.TB }

func (bare) Helper()        {}
func (bare) Cleanup(func()) {}

// interrupted starts a suite, has a signal end it, and returns the connections of
// the two processes that it had started.
func interrupted(t *testing.T, s syscall.Signal) map[string]net.Conn {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	suite := play("suite", ln.Addr().String())
	suite.Env = append(suite.Env, "TESTKIT_DIR="+t.TempDir())
	if err := suite.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = suite.Process.Kill() })
	conns := map[string]net.Conn{}
	for range 2 {
		_ = ln.(*net.TCPListener).SetDeadline(time.Now().Add(time.Minute))
		c, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() }) // which ends the process if nothing else has
		part := make([]byte, 6)
		if _, err := io.ReadFull(c, part); err != nil {
			t.Fatal(err)
		}
		conns[strings.TrimSpace(string(part))] = c
	}
	if err := suite.Process.Signal(s); err != nil {
		t.Fatal(err)
	}
	_ = suite.Wait()
	if got := suite.ProcessState.Sys().(syscall.WaitStatus); !got.Signaled() || got.Signal() != s {
		t.Errorf("the suite ended with %v, want %v", got, s)
	}
	return conns
}

// ended waits until the process behind a connection is gone.
func ended(t *testing.T, name string, c net.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(time.Minute))
	if _, err := c.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("the %s process outlives its suite: %v", name, err)
	}
}

// A suite that is interrupted takes its processes with it.
func TestInterrupted(t *testing.T) {
	for _, s := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(s.String(), func(t *testing.T) {
			for name, c := range interrupted(t, s) {
				ended(t, name, c)
			}
		})
	}
}

// One that is killed can't, but a runner sees that its input has ended.
func TestKilledSuite(t *testing.T) {
	ended(t, "polite", interrupted(t, syscall.SIGKILL)["polite"])
}

func server(t *testing.T, addr *Addr) (*Botcore, error) {
	return Serve(t, addr, filepath.Join(t.TempDir(), "log"), func(listen string) *exec.Cmd {
		cmd := play("server", "")
		cmd.Env = append(cmd.Env, "TESTKIT_LISTEN="+listen)
		return cmd
	})
}

func reachable(b *Botcore) error {
	c, err := net.Dial("tcp", strings.TrimPrefix(b.URL(), "http://"))
	if err == nil {
		_ = c.Close()
	}
	return err
}

// An address stays the test's while its server is down.
func TestReserve(t *testing.T) {
	b, err := server(t, Reserve(t))
	if err != nil {
		t.Fatal(err)
	}
	at := b.URL()
	if err := reachable(b); err != nil {
		t.Fatal(err)
	}
	b.Crash()
	if err := reachable(b); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Errorf("a server that is down: %v; want a refused connection", err)
	}
	if runtime.GOOS == "linux" {
		nobodyElseGets(t, strings.TrimPrefix(at, "http://"))
	}
	b.Start()
	if err := reachable(b); err != nil || b.URL() != at {
		t.Errorf("after the restart it is at %s, %v; want %s", b.URL(), err, at)
	}
}

// nobodyElseGets asks the system for a free port, for a server and for a
// connection, about as often as there are ports for it to give.
func nobodyElseGets(t *testing.T, reserved string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	for i := range 20_000 {
		free, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listening := free.Addr().String()
		_ = free.Close()
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		calling := c.LocalAddr().String()
		_ = c.(*net.TCPConn).SetLinger(0) // so that the port is free again at once
		_ = c.Close()
		if listening == reserved || calling == reserved {
			t.Fatalf("somebody else got %s after %d tries", reserved, i)
		}
	}
}

// Somebody else's server at the address isn't taken for one's own.
func TestServeAtTakenAddress(t *testing.T) {
	first, err := server(t, Reserve(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server(t, &Addr{hp: first.addr.String(), known: true}); err == nil || !strings.Contains(err.Error(), inUse) {
		t.Errorf("a second server at %s: %v; want %q", first.URL(), err, inUse)
	}
}

// Where nothing keeps the port, the server chooses it and says so.
func TestAddressFromLog(t *testing.T) {
	b, err := server(t, &Addr{hp: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	if err := reachable(b); err != nil {
		t.Errorf("%s: %v", b.URL(), err)
	}
}

func TestRetry(t *testing.T) {
	down, wrong := errors.New("down"), errors.New("wrong")
	var tries int
	call := func(errs ...error) func() (int, error) {
		tries = 0
		return func() (int, error) { tries++; return tries, errs[min(tries, len(errs))-1] }
	}
	final := func(err error) bool { return errors.Is(err, wrong) }
	if n, err := Retry(t.Context(), call(down, down, nil), final); n != 3 || err != nil {
		t.Errorf("Retry = %d, %v; want the third answer", n, err)
	}
	if n, err := Retry(t.Context(), call(down, wrong, nil), final); n != 2 || !errors.Is(err, wrong) {
		t.Errorf("Retry = %d, %v; want the final error", n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Retry(ctx, call(down), final); !errors.Is(err, context.Canceled) || !errors.Is(err, down) {
		t.Errorf("Retry = %v; want both errors", err)
	}
}

func TestToken(t *testing.T) {
	if a, b := Token("x"), Token("x"); a == b || len(a) < 64 || !strings.HasPrefix(a, "x-") {
		t.Errorf("tokens %q and %q", a, b)
	}
}
