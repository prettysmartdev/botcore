package instance

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

// authorized returns a context for one call that carries the token.
func authorized(ctx context.Context) context.Context {
	ctx, info := connect.NewClientContext(ctx)
	info.RequestHeader().Set("Authorization", "Bearer "+testToken)
	info.RequestHeader().Set(rpc.VersionHeader, command.ProtocolVersion)
	return ctx
}

func clientOf(hc connecthttp.HTTPClient, url string) botcorev1connect.ClientServiceClient {
	return botcorev1connect.NewClientServiceClient(connect.NewClient(connecthttp.NewTransport(hc, url)))
}

// follow opens a subscription and waits until it is there.
func follow(t *testing.T, client connecthttp.HTTPClient, url string) botcorev1connect.ClientServiceSubscribeClientStream {
	t.Helper()
	s, err := clientOf(client, url).Subscribe(authorized(t.Context()), &botcorev1.SubscribeRequest{Selector: &botcorev1.Selector{
		Rule: &botcorev1.Selector_Under{Under: &botcorev1.ScopePath{Tiers: []string{"acme"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Receive(); err != nil {
		t.Fatalf("the stream doesn't begin: %v", err)
	}
	return s
}

func createOn(t *testing.T, client connecthttp.HTTPClient, url string) error {
	t.Helper()
	_, err := clientOf(client, url).CreateThread(authorized(t.Context()),
		&botcorev1.CreateThreadRequest{Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: "rt"}})
	return err
}

// dials counts the connections of a client.
type dials struct{ n chan struct{} }

func (d dials) http1() *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: d.dial}}
}

func (d dials) http2() *http.Client {
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: &http.Transport{Protocols: p, DialContext: d.dial, TLSClientConfig: &tls.Config{}}}
}

func (d dials) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	d.n <- struct{}{}
	return (&net.Dialer{}).DialContext(ctx, network, addr)
}

// While an instance drains, it says that it isn't ready and does everything all the same.
// Callers get new connections for their next calls, so that these can go elsewhere, and
// a stream goes on until the drain is over.
func TestDrain(t *testing.T) {
	for name, client := range map[string]func(dials) *http.Client{"HTTP/1.1": dials.http1, "HTTP/2": dials.http2} {
		t.Run(name, func(t *testing.T) {
			const delay = 2 * time.Second
			r := newRig(t, true, command.AppOptions{}, func(r *rig) { r.in.drain = delay })
			r.free()
			d := dials{make(chan struct{}, 100)}
			c := client(d)
			events := follow(t, c, r.url)
			defer events.Close()
			for range 3 {
				if err := createOn(t, c, r.url); err != nil {
					t.Fatal(err)
				}
			}
			before := len(d.n)
			if before > 2 {
				t.Fatalf("%d connections for a stream and three calls", before)
			}
			began := time.Now()
			r.stop()
			await.Until(t, "it to be unready", func() bool { status, _ := ask(t, "GET", r.url+"/readyz", ""); return status == 503 })
			if status, text := ask(t, "GET", r.url+"/readyz", ""); text != isStopping {
				t.Errorf("in a drain /readyz is %d %q", status, text)
			}
			// The first closes its connection when it is over, and so the others need new ones.
			for range 3 {
				if err := createOn(t, c, r.url); err != nil {
					t.Errorf("a call in a drain: %v", err)
				}
			}
			if n := len(d.n); n < before+2 {
				t.Errorf("three calls in a drain made %d new connections", n-before)
			}
			if r.refusesCalls() || time.Since(began) > delay {
				t.Error("the drain was over too soon for this test")
			}
			var ended error
			for n := 0; ended == nil; n++ {
				if n > 1000 {
					t.Fatal("the stream doesn't end")
				}
				_, ended = events.Receive()
			}
			if took := time.Since(began); took < delay {
				t.Errorf("the stream ended after %v, in the drain", took)
			}
			if connect.CodeOf(ended) != connect.CodeUnavailable {
				t.Errorf("the stream ended with %v", ended)
			}
			if err := r.result(); err != nil {
				t.Error(err)
			}
		})
	}
}

// Nobody can use an instance whose tables a newer botcore has changed, so it stops working
// in a drain too, and the drain is over.
func TestDrainEndsWhenOutdated(t *testing.T) {
	r := newRig(t, true, command.AppOptions{}, func(r *rig) { r.in.drain = 10 * patience })
	r.free()
	await.Until(t, "it to be ready", func() bool { status, _ := ask(t, "GET", r.url+"/readyz", ""); return status == 200 })
	r.stop()
	await.Until(t, "the drain", r.in.leaving.Load)
	if err := createOn(t, http.DefaultClient, r.url); err != nil {
		t.Errorf("a call in the drain: %v", err)
	}
	r.db.Exec(t, `UPDATE botcore_schema SET version = version + 1000 WHERE version = (SELECT max(version) FROM botcore_schema)`)
	if err := r.result(); err != nil {
		t.Error(err)
	}
	if !strings.Contains(r.out.String(), "a newer botcore has migrated the database") {
		t.Error("the log doesn't say why the drain ended")
	}
	r.db.Exec(t, `UPDATE botcore_schema SET version = version - 1000 WHERE version > 1000`)
}

// What fails ends the drain, and a failure has none.
func TestDrainEndsWithAFailure(t *testing.T) {
	for _, asked := range []bool{true, false} {
		q := &queue{fail: make(chan struct{})}
		r := newRig(t, false, command.AppOptions{Queue: q}, func(r *rig) { r.in.drain = 10 * patience })
		r.free()
		if asked {
			r.stop()
			await.Until(t, "the drain", r.in.leaving.Load)
		}
		close(q.fail)
		if err := r.result(); err == nil || !strings.Contains(err.Error(), errQueue.Error()) {
			t.Errorf("Run returned %v; want the queue's error", err)
		}
	}
}

// However the database hangs, the stop ends in time. The health endpoints answer until
// then.
func TestStopEndsWithoutTheDatabase(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	at, err := url.Parse(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, away := range []struct {
		how   string
		cut   bool
		drain time.Duration
	}{{"gone", true, 0}, {"silent", false, 0}, {"silent in a drain", false, time.Second}} {
		t.Run(away.how, func(t *testing.T) {
			l := newLink(t, at.Host)
			through := *at
			through.Host = l.Addr().String()
			cfg, _, err := config.Resolve([]string{"--listen=127.0.0.1:0", "--ops-listen=127.0.0.1:0", "--stop-timeout=4s", "--drain-delay=" + away.drain.String()},
				func(k string) string {
					return map[string]string{"BOTCORE_TOKEN": testToken, "BOTCORE_DATABASE_URL": through.String()}[k]
				})
			if err != nil {
				t.Fatal(err)
			}
			cfg.InstallationKey = dbtest.Key
			out := &output{}
			finished := make(chan struct{})
			in, err := Open(t.Context(), cfg, Options{App: command.AppOptions{Logger: out.log()}, Listen: true, Finish: func(context.Context) { close(finished) }})
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			done := make(chan error, 1)
			go func() { done <- in.Run(ctx) }()
			ops := "http://" + in.OpsAddr()
			await.Until(t, "it to be ready", func() bool { status, _ := ask(t, "GET", ops+"/readyz", ""); return status == 200 })
			events := follow(t, http.DefaultClient, "http://"+in.Addr())
			defer events.Close()
			if away.cut {
				l.set(true, false)
			} else {
				l.hang()
			}
			// A call that waits for the database, and hears nothing of it.
			waiting := make(chan error, 1)
			go func() { waiting <- createOn(t, http.DefaultClient, "http://"+in.Addr()) }()
			await.Until(t, "the calls to begin", func() bool { return away.cut || in.calls.count() == 2 })
			began := time.Now()
			stop()
			await.Until(t, "it to be unready", func() bool {
				if away.cut { // it can be over before anybody connects
					w := httptest.NewRecorder()
					in.ops.Handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), "GET", "/readyz", nil))
					return w.Code == 503
				}
				status, _ := ask(t, "GET", ops+"/readyz", "")
				return status == 503
			})
			if err := await.Get(t, "Run to return", done); err != nil {
				t.Errorf("a stop that was asked for returned %v", err)
			}
			if took := time.Since(began); took > away.drain+4*time.Second+time.Second {
				t.Errorf("the stop took %v\n%s", took, out)
			}
			await.Get(t, "the telemetry to end", finished)
			if err := await.Get(t, "the call to be cut off", waiting); err == nil {
				t.Error("a call got through without a database")
			}
		})
	}
}

// hang lets the connections stay and passes nothing on any more.
func (l *link) hang() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.mute = true
}

// An instance that a newer botcore has left behind does nothing any more, for good, and
// can be asked why.
func TestOutdatedInstance(t *testing.T) {
	ways(t, func(t *testing.T, listen bool) {
		var ready http.Handler
		r := newRig(t, listen, command.AppOptions{}, func(r *rig) { ready = r.in.Readyz() })
		r.free()
		says := func() (int, string) {
			w := httptest.NewRecorder()
			ready.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
			return w.Code, strings.TrimSpace(w.Body.String())
		}
		await.Until(t, "it to be ready", func() bool { status, _ := says(); return status == 200 })
		events := follow(t, http.DefaultClient, r.url)
		defer events.Close()
		r.db.Exec(t, `UPDATE botcore_schema SET version = version + 1000 WHERE version = (SELECT max(version) FROM botcore_schema)`)
		var ended error
		for ended == nil {
			_, ended = events.Receive()
		}
		if connect.CodeOf(ended) != connect.CodeUnavailable {
			t.Errorf("the stream ended with %v", ended)
		}
		await.Get(t, "the bridge to be told", r.bridge.told)
		await.Until(t, "it to say why", func() bool { status, text := says(); return status == 503 && text == isOutdated })
		if err := createOn(t, http.DefaultClient, r.url); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Errorf("a call got %v", err)
		}
		r.db.Exec(t, `UPDATE botcore_schema SET version = version - 1000 WHERE version > 1000`)
		select {
		case err := <-r.ended:
			t.Fatalf("Run returned %v; want it to go on so that it can be asked", err)
		case <-time.After(2 * time.Second):
		}
		if status, text := says(); status != 503 || text != isOutdated {
			t.Errorf("later it says %d %q", status, text)
		}
		r.stop()
		if err := r.result(); err != nil {
			t.Error(err)
		}
		if log := r.out.String(); strings.Count(log, "a newer botcore has migrated the database") != 1 {
			t.Error("the log doesn't say it once")
		}
	})
}
