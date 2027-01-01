package rpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// edge stands before the services. It lets a caller in by the headers alone and
// bounds what it may send, so a request without a good token costs no more than
// its headers, however big it is.
type edge struct {
	next   http.Handler
	access *command.Access
	limits config.Limits
	errs   *connecthttp.ErrorWriter
}

func (e *edge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn := http.NewResponseController(w)
	b := &body{ReadCloser: r.Body, conn: conn, quota: quota{most: e.limits.Request}}
	if r.Body != nil && r.Body != http.NoBody {
		// Also for a caller that is refused, because net/http reads some of what
		// is left before it answers. A writer that knows no deadline has no
		// connection that could hang.
		_ = conn.SetReadDeadline(time.Now().Add(e.limits.RequestTime))
	}
	id, cerr := identify(r, e.access)
	if cerr == nil && r.ContentLength > int64(e.limits.Request) {
		cerr = command.RequestTooBig(e.limits.Request)
	}
	if cerr != nil {
		e.refuse(w, r, b, cerr)
		return
	}
	e.access.Called(r.Context(), r.URL.Path == botcorev1connect.RuntimeServiceWorkProcedure || r.URL.Path == botcorev1connect.ClientServiceSubscribeProcedure)
	// The handler's request is a copy. Go 1.26's net/http looks at the body of
	// its own one to tell how much of it is left, and can't with another in there:
	// it would wait for the rest before it answers, and keep the connection after.
	ctx := telemetry.FromHeaders(context.WithValue(r.Context(), callerKey{}, id), r.Header)
	let := r.WithContext(ctx)
	if r.Body != nil && r.Body != http.NoBody {
		let.Body = b
	}
	e.next.ServeHTTP(&gate{w, b}, let)
	if b.over() {
		clear(w.Header())
		e.refuse(w, r, b, command.RequestTooBig(e.limits.Request))
	}
}

const (
	// net/http reads this much of a body that nobody wanted, and answers then.
	unreadMost = 256 << 10
	// How much of a refused request is read and thrown away after the answer: so
	// many times the limit, but at least dropLeast, and for no longer than dropTime.
	dropTimes = 4
	dropLeast = 32 << 20
	dropTime  = 5 * time.Second
)

// refuse answers a request of which the body may still be coming. If the
// connection of HTTP/1.1 were closed then, what comes would reset it, and the
// caller could lose the answer and take botcore for unreachable. So the whole
// answer goes out first, for a caller that reads while it sends, and then the
// rest of the body is read and dropped, for one that reads after it. HTTP/2 can
// end one request without the connection.
func (e *edge) refuse(w http.ResponseWriter, r *http.Request, b *body, cerr *command.Error) {
	if cerr.Code == command.CodeUnauthenticated {
		w.Header().Set(authenticate, bearer)
	}
	// If an answer can't be written, the caller has gone.
	small := r.ContentLength >= 0 && r.ContentLength <= unreadMost && !b.over()
	if r.ProtoMajor != 1 || small || b.conn.EnableFullDuplex() != nil {
		_ = e.errs.Write(w, r, toConnect(cerr))
		return
	}
	a := &answer{ResponseWriter: w, status: http.StatusOK}
	_ = e.errs.Write(a, r, toConnect(cerr))
	// With its length, the caller knows that it has all of it.
	w.Header().Set("Content-Length", strconv.Itoa(a.Len()))
	w.Header().Set("Connection", "close")
	w.WriteHeader(a.status)
	_, _ = w.Write(a.Bytes())
	if b.conn.Flush() != nil || b.conn.SetReadDeadline(time.Now().Add(dropTime)) != nil {
		return
	}
	_, _ = io.CopyN(io.Discard, b.ReadCloser, max(dropTimes*int64(e.limits.Request), dropLeast))
}

// answer keeps an answer until its length is known.
type answer struct {
	http.ResponseWriter
	bytes.Buffer
	status int
}

func (a *answer) WriteHeader(status int)      { a.status = status }
func (a *answer) Write(p []byte) (int, error) { return a.Buffer.Write(p) }

// gate drops what the handler answers to a request that was too big, because
// the edge answers it. The handler reads the one message before it answers, so
// nothing has gone out by then.
type gate struct {
	http.ResponseWriter
	body *body
}

func (g *gate) WriteHeader(status int) {
	if !g.body.over() {
		g.ResponseWriter.WriteHeader(status)
	}
}

func (g *gate) Write(p []byte) (int, error) {
	if g.body.over() {
		return len(p), nil
	}
	return g.ResponseWriter.Write(p)
}

func (g *gate) Flush() {
	if !g.body.over() {
		_ = g.body.conn.Flush()
	}
}

type callerKey struct{}

// caller is who the edge let in. Without it, it is nobody, who may do nothing.
func caller(ctx context.Context) command.Identity {
	id, _ := ctx.Value(callerKey{}).(command.Identity)
	return id
}

// identify reads the token, the grant and the protocol version from a
// request's headers.
func identify(r *http.Request, access *command.Access) (command.Identity, *command.Error) {
	h := r.Header
	c := command.Credentials{From: r.RemoteAddr, Origin: h.Get("Origin"), Grants: h.Values(GrantHeader), Version: h.Get(VersionHeader)}
	if auth := h.Get("Authorization"); len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		c.Token = auth[7:]
	}
	if r.Context().Value(localKey{}) != nil {
		return access.Local(c)
	}
	return access.Identify(r.Context(), c)
}

// quota counts what is read against a limit. Connect has a limit of its own,
// but its error carries no code of botcore's, and it reads all of what is too
// big to say how much it was.
type quota struct{ most, read int }

func (q *quota) over() bool { return q.read > q.most }

// from reads up to one byte more than is allowed, and that one is an error.
// Connect passes an error of its own type on as it is.
func (q *quota) from(r io.Reader, p []byte) (int, error) {
	left := q.most - q.read
	if left < 0 {
		return 0, toConnect(command.RequestTooBig(q.most))
	}
	if len(p) > left+1 {
		p = p[:left+1]
	}
	n, err := r.Read(p)
	if q.read += n; q.over() {
		return n - 1, toConnect(command.RequestTooBig(q.most))
	}
	return n, err
}

// body is a request's body with a limit on its size and on the time it takes.
type body struct {
	io.ReadCloser
	conn *http.ResponseController
	quota
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.from(b.ReadCloser, p)
	if err == io.EOF {
		// The answer may take longer, and net/http reads on to notice if the
		// caller goes. Not every version of it clears the deadline for that.
		_ = b.conn.SetReadDeadline(time.Time{})
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = connect.NewError(connect.CodeDeadlineExceeded, "sending the request took too long")
	}
	return n, err
}

// Close leaves a body that was too big open, for refuse to read the rest.
func (b *body) Close() error {
	if b.over() {
		return nil
	}
	return b.ReadCloser.Close()
}

// unpacking is gzip that is unpacked up to a limit, and no further.
type unpacking struct {
	*connectgzip.Compressor
	most int
}

func (u unpacking) Decompress(from io.Reader) (io.ReadCloser, error) {
	r, err := u.Compressor.Decompress(from)
	if err != nil {
		return nil, err
	}
	return &unpacker{r, quota{most: u.most}}, nil
}

type unpacker struct {
	io.ReadCloser
	quota
}

func (u *unpacker) Read(p []byte) (int, error) { return u.from(u.ReadCloser, p) }
