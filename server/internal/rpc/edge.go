package rpc

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/prettysmartdev/botcore/server/internal/command"
)

// edge stands before the services. It lets a caller in by the headers alone and
// bounds what it may send, so a request without a good token costs no more than
// its headers, however big it is.
type edge struct {
	next   http.Handler
	access *command.Access
	limits command.Limits
	errs   *connect.ErrorWriter
}

func (e *edge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn := http.NewResponseController(w)
	if r.Body != nil && r.Body != http.NoBody {
		// Also for a caller that is refused, because net/http reads some of what
		// is left before it answers. A writer that knows no deadline has no
		// connection that could hang.
		_ = conn.SetReadDeadline(time.Now().Add(e.limits.RequestTime))
		r.Body = &body{ReadCloser: r.Body, conn: conn, quota: quota{most: e.limits.Request}}
	}
	id, cerr := identify(r, e.access)
	if cerr == nil && r.ContentLength > int64(e.limits.Request) {
		cerr = command.RequestTooBig(e.limits.Request)
	}
	if cerr != nil {
		// If this can't be written, the caller has gone.
		_ = e.errs.Write(w, r, toConnect(cerr))
		return
	}
	e.next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerKey{}, id)))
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
	c := command.Credentials{From: r.RemoteAddr, Grants: h.Values(GrantHeader), Version: h.Get(VersionHeader)}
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
	if q.read += n; q.read > q.most {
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
		err = connect.NewError(connect.CodeDeadlineExceeded, errors.New("sending the request took too long"))
	}
	return n, err
}

// unpacking makes the handlers unpack gzip up to a limit, and stop there.
func unpacking(most int) connect.HandlerOption {
	return connect.WithCompression("gzip",
		func() connect.Decompressor { return &unpacker{quota: quota{most: most}} },
		func() connect.Compressor { return gzip.NewWriter(io.Discard) })
}

type unpacker struct {
	gz gzip.Reader
	quota
}

func (u *unpacker) Read(p []byte) (int, error) { return u.from(&u.gz, p) }
func (u *unpacker) Close() error               { return u.gz.Close() }
func (u *unpacker) Reset(r io.Reader) error {
	u.read = 0
	return u.gz.Reset(r)
}
