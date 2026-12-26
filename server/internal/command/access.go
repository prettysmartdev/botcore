package command

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// The values of access that a frontend and the public packages name.
type (
	Grant = model.Grant
	Verb  = model.Verb
)

// The verbs.
const (
	VerbRead   = model.VerbRead
	VerbWrite  = model.VerbWrite
	VerbDecide = model.VerbDecide
)

// Identity is a caller that Access has let in, and what it may do. The zero
// Identity may do nothing.
type Identity struct {
	// kind is empty for nobody.
	kind model.TokenKind
	// grant is what a service may do.
	grant Grant
	// serves is what a runner may run.
	serves model.Serves
	// token is the id of the stored token that the caller showed. Empty for a
	// caller without one.
	token string
	// access is what let the caller in. Nil for Local.
	access *Access
}

// Local is the identity of a program that holds the database itself, so a
// token would prove nothing. It may do everything. Narrow gives it a grant.
func Local() Identity { return Identity{kind: model.TokenAdmin} }

// Allows reports whether the caller may use the verb on the threads of a scope,
// which are those at the scope and below it.
func (id Identity) Allows(v Verb, scope model.Scope) bool {
	return id.kind == model.TokenAdmin || id.kind == model.TokenService && id.grant.Allows(v, scope)
}

// Narrow returns the identity with a grant. A grant that is not within what the
// identity already has is refused, because a caller that asks for more must not
// think that it got it.
func (id Identity) Narrow(g Grant) (Identity, *Error) {
	if err := g.Check(); err != nil {
		return Identity{}, &Error{Code: CodeInvalid, Message: err.Error()}
	}
	switch id.kind {
	case model.TokenAdmin:
	case model.TokenService:
		if !id.grant.Contains(g) {
			return Identity{}, &Error{Code: CodeDenied,
				Message: fmt.Sprintf("the grant %q goes beyond the token's, which is %q", g, id.grant),
				Fix:     "ask for a scope and verbs within the token's grant, or use a token that has more"}
		}
	case model.TokenRunner:
		return Identity{}, &Error{Code: CodeDenied, Message: "a runner token has no grant that could be narrowed",
			Fix: "make client calls with a service token"}
	default:
		return Identity{}, nobody()
	}
	id.kind, id.grant = model.TokenService, g
	return id, nil
}

// Watch returns a context for a call that lasts. It ends with ctx, and within
// tokenTTL after the caller's token was revoked. Then its cause is an *Error.
func (id Identity) Watch(ctx context.Context) (context.Context, context.CancelFunc) {
	if id.token == "" {
		return context.WithCancel(ctx)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	leave := id.access.watch(id.token, func() { cancel(revoked()) })
	context.AfterFunc(ctx, leave)
	return ctx, func() { cancel(context.Canceled) }
}

// stream counts a call that lasts against the most that the caller's token may
// have open here, until leave. The program that holds the database has no limit:
// it could only shut out itself.
func (id Identity) stream() (leave func(), e *Error) {
	a := id.access
	if a == nil {
		return func() {}, nil
	}
	most := a.limits.Streams
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.streams[id.token] >= most {
		return nil, &Error{Code: CodeBusy, Message: fmt.Sprintf("the token has %d streams open at this instance, which is the most", most),
			Fix: "close some, use more tokens, or raise " + config.EnvMaxStreams + " at botcore"}
	}
	a.streams[id.token]++
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.streams[id.token]--; a.streams[id.token] == 0 {
			delete(a.streams, id.token)
		}
	}, nil
}

// tokenName names the caller's token in the log.
func (id Identity) tokenName() string {
	switch {
	case id.access == nil:
		return "none, in this process"
	case id.token == "":
		return "BOTCORE_TOKEN"
	}
	return id.token
}

// can refuses a caller that doesn't have the verb for anything. It says so
// before the thread is looked at, so the answer tells nothing about that.
func (id Identity) can(v Verb) *Error {
	switch id.kind {
	case model.TokenAdmin:
		return nil
	case model.TokenService:
		if id.grant.Has(v) {
			return nil
		}
		return &Error{Code: CodeDenied, Message: fmt.Sprintf("this call needs the verb %q, and the grant has only %q", v, id.grant.Verbs),
			Fix: fmt.Sprintf("use a token and a grant with the verb %q", v)}
	case model.TokenRunner:
		return &Error{Code: CodeDenied, Message: "a runner token doesn't allow this call",
			Fix: "make client calls with a service token"}
	}
	return nobody()
}

// admin refuses everyone who may not do everything.
func (id Identity) admin(what string) *Error {
	switch id.kind {
	case model.TokenAdmin:
		return nil
	case "":
		return nobody()
	}
	return &Error{Code: CodeDenied, Message: what + " needs an admin token, and no grant with the call", Fix: "use an admin token"}
}

// runs refuses everyone who may not run threads.
func (id Identity) runs() *Error {
	switch id.kind {
	case model.TokenAdmin, model.TokenRunner:
		return nil
	case "":
		return nobody()
	}
	return &Error{Code: CodeDenied, Message: "only a runner token or an admin token allows to run threads",
		Fix: "create a runner token with \"botcore token create runner\""}
}

// owner is the name under which a runner owns threads. A runner chooses its own
// id, so the token is a part of the name. That makes the check of the owner,
// which every write under a lease has in its transaction, a check of the token
// as well: a thread is only ever claimed for a runner whose token names it, and
// no other token can use that lease.
func (id Identity) owner(runner string) string { return id.prefix() + runner }

func (id Identity) prefix() string {
	if id.kind != model.TokenRunner {
		return ""
	}
	return id.token + "/"
}

// lease checks a lease that the caller sent and gives it the owner's name.
func (id Identity) lease(l *model.Lease) *Error {
	if e := id.runs(); e != nil {
		return e
	}
	if l.Thread == "" || l.Owner == "" || l.Epoch < 1 {
		return invalid("the call carries no lease")
	}
	l.Owner = id.owner(l.Owner)
	return nil
}

// ownConn gives a runner its leases with the id that it knows itself by.
type ownConn struct {
	RunnerConn
	id Identity
}

func (c ownConn) Send(ctx context.Context, w model.Work) error {
	w.Offer = c.id.ownOffer(w.Offer)
	return c.RunnerConn.Send(ctx, w)
}

func (id Identity) own(a *model.Assignment) *model.Assignment {
	if a == nil {
		return nil
	}
	out := *a
	out.Lease.Owner = strings.TrimPrefix(a.Lease.Owner, id.prefix())
	return &out
}

func (id Identity) ownOffer(o *model.Offer) *model.Offer {
	if o == nil {
		return nil
	}
	out := *o
	out.Lease.Owner = strings.TrimPrefix(o.Lease.Owner, id.prefix())
	return &out
}

// nobody refuses a call that Access never saw. No frontend lets one get here.
func nobody() *Error { return &Error{Code: CodeDenied, Message: "the call carries no identity"} }

func revoked() *Error {
	return &Error{Code: CodeUnauthenticated, Message: "the token was revoked", Fix: "use another token"}
}

// tokenTTL is how long an instance goes on with what it read about a token. So
// this is how long a revoked token can still work.
const tokenTTL = 5 * time.Second

// An instance remembers for missTTL that there is no token with an id, so that
// a caller which repeats one costs no more than a read per second. A token that
// is created right after a call with its id works after that at the latest. Only
// so many ids are remembered, because a caller can make up any number of them.
const (
	missTTL  = time.Second
	missesOf = 1024
	// looksAtOnce is how many ids that the instance hasn't seen are read at once.
	looksAtOnce = 8
)

// Access turns the token and the grant of a call into an Identity.
type Access struct {
	st store.Store
	// bootstrap is the hash of the admin token that the instance was started
	// with. Nil if there is none.
	bootstrap []byte
	limits    config.Limits
	log       *slog.Logger
	metrics   *telemetry.Metrics // off if it is nil
	// beside has the goroutine that looks after watched. It is the instance's.
	beside *pace.Tasks

	ttl    time.Duration
	mu     sync.Mutex
	tokens map[string]cached // those that were found, by id
	// missing are ids that no token has, with when the database said so.
	missing map[string]time.Time
	// watched are the calls that last, by their token's id. While there are any,
	// one goroutine looks after all of them until stop. Each new one wakes it.
	watched map[string]map[*func()]struct{}
	stop    context.CancelFunc
	added   pace.Nudge
	// streams counts the calls that last, by their token's id. That of the
	// bootstrap token is empty.
	streams map[string]int
	tries   *tries
	// refusalDelay is how long a refusal waits if its address had too many.
	refusalDelay time.Duration
	// looking has room for the reads of unknown ids that may go on at once.
	looking pace.Places
	// refused logs the tokens that weren't let in.
	refused *refusals
}

type cached struct {
	token model.Token
	read  time.Time
}

// newAccess checks calls against the tokens in the store. bootstrap is an admin
// token besides those, or empty.
func newAccess(st store.Store, bootstrap string, log *slog.Logger) *Access {
	a := &Access{st: st, limits: config.Limits{}.OrDefault(), log: log, beside: pace.NewTasks(), ttl: tokenTTL, tokens: map[string]cached{},
		watched: map[string]map[*func()]struct{}{}, streams: map[string]int{},
		missing: map[string]time.Time{}, tries: newTries(),
		refusalDelay: refusalWait, looking: pace.NewPlaces(looksAtOnce)}
	a.refused = newRefusals(log)
	if bootstrap != "" {
		h := sha256.Sum256([]byte(bootstrap))
		a.bootstrap = h[:]
	}
	return a
}

// Closed reports whether nobody can get in with a token, because there is none
// that isn't revoked. If the database doesn't say, it is false.
func (a *Access) Closed(ctx context.Context) bool {
	if a.bootstrap != nil {
		return false
	}
	all, err := a.st.Tokens(ctx)
	return err == nil && !slices.ContainsFunc(all, func(t model.Token) bool { return t.RevokedAt.IsZero() })
}

// Limits are what a caller may send to this instance. The frontend that reads a
// message checks it against them, before anything is done with it.
func (a *Access) Limits() config.Limits { return a.limits }

// Credentials are what a call carries.
type Credentials struct {
	Token string
	// From is the address that the call came from.
	From string
	// Origin is what a browser says about the page that makes the call. It is empty
	// for every other program.
	Origin string
	// Grants are the values of the grant header: none, or one that narrows the
	// call.
	Grants []string
	// Version is the caller's protocol version. A call that names none is
	// refused: nobody knows what it would make of the answer.
	Version string
}

// Identify checks a call that came over a network. The rule for versions is to
// accept the previous one too, but version 1 can't be served: its EndTurn gave
// the thread up, and a runner that counts on that would hold every thread it
// ever ran until the lease runs out.
func (a *Access) Identify(ctx context.Context, c Credentials) (Identity, *Error) {
	if e := checkVersion(c.Version); e != nil {
		return Identity{}, e
	}
	if c.Token == config.DevToken && c.Origin != "" {
		// Everybody knows this token, and a page of any site can bring the browser of
		// a developer to call the developer's own machine.
		return Identity{}, &Error{Code: CodeDenied, Message: "botcore dev takes no calls from browsers",
			Fix: "have the page call your app's backend, which calls botcore; the SDK's bff package is made for that"}
	}
	id, e := a.identify(ctx, c.Token, c.From)
	if e != nil {
		return Identity{}, e
	}
	return id.narrowTo(c.Grants)
}

// Local checks a call from the program that holds the database. It needs no
// token, and a grant that it carries is kept.
func (a *Access) Local(c Credentials) (Identity, *Error) {
	if e := checkVersion(c.Version); e != nil {
		return Identity{}, e
	}
	return Local().narrowTo(c.Grants)
}

func checkVersion(version string) *Error {
	if version != ProtocolVersion {
		return UnsupportedVersion(version)
	}
	return nil
}

func (id Identity) narrowTo(grants []string) (Identity, *Error) {
	switch len(grants) {
	case 0:
		return id, nil
	case 1:
		g, err := model.ParseGrant(grants[0])
		if err != nil {
			return Identity{}, &Error{Code: CodeInvalid, Message: err.Error()}
		}
		return id.Narrow(g)
	}
	return Identity{}, invalid("the call carries %d grants, and it can carry one", len(grants))
}

func (a *Access) identify(ctx context.Context, token, from string) (Identity, *Error) {
	refused := Unauthenticated("the token is missing or wrong")
	if token == "" {
		return Identity{}, refused
	}
	name, stored := tokenID(token)
	// Only an answer that turns out as a refusal is held back, and never a look
	// at a token: everyone behind a proxy has one address, so a right token has to
	// get in whatever others there send. If it didn't, runners would lose their
	// leases after a failover, on an instance that hasn't seen their tokens yet.
	wrong := func(why string) (Identity, *Error) {
		a.refused.add(from, why, name)
		if a.tries.wrong(from) {
			pace.Sleep(ctx, a.refusalDelay)
		}
		return Identity{}, refused
	}
	sum := sha256.Sum256([]byte(token))
	if a.bootstrap != nil && subtle.ConstantTimeCompare(sum[:], a.bootstrap) == 1 {
		return Identity{kind: model.TokenAdmin, access: a}, nil
	}
	if !stored {
		name = "" // who knows what it is
		if token == config.DevToken {
			refused.Fix = "this is the token of \"botcore dev\", which no other botcore takes; send one that \"botcore token create\" printed"
		}
		return wrong("wrong")
	}
	t, err := a.find(ctx, name)
	if errors.Is(err, model.ErrNotFound) {
		return wrong("unknown")
	}
	if err != nil {
		return Identity{}, counted(ctx, a.metrics, err, errorFrom(ctx, a.log, "read token", err))
	}
	if subtle.ConstantTimeCompare([]byte(hex.EncodeToString(sum[:])), []byte(t.Hash)) != 1 {
		return wrong("wrong")
	}
	if !t.RevokedAt.IsZero() {
		a.refused.add(from, "revoked", name)
		return Identity{}, revoked()
	}
	return Identity{kind: t.Kind, grant: t.Grant, serves: t.Serves, token: t.ID, access: a}, nil
}

// find is read, unless that was less than the TTL ago. Few reads of ids that this
// instance has not seen go on at once, so that made-up ones can't take all
// connections to the database. The others wait. What is known doesn't.
func (a *Access) find(ctx context.Context, id string) (model.Token, error) {
	t, known, err, done := a.remembered(id)
	if done {
		return t, err
	}
	if !known {
		if err := a.looking.Take(ctx); err != nil {
			return model.Token{}, err
		}
		defer a.looking.Give()
		// Another call may have found out meanwhile.
		if t, _, err, done := a.remembered(id); done {
			return t, err
		}
		// A read that hangs must not keep its place.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, tokenTTL)
		defer cancel()
	}
	return a.read(ctx, id)
}

// remembered returns what is known about an id: whether there ever was a token
// with it, and if done, the answer without a read.
func (a *Access) remembered(id string) (t model.Token, known bool, err error, done bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c, known := a.tokens[id]
	if known && time.Since(c.read) < a.ttl {
		return c.token, true, nil, true
	}
	if missed, ok := a.missing[id]; ok && time.Since(missed) < missTTL {
		return model.Token{}, known, model.ErrNotFound, true
	}
	return model.Token{}, known, nil, false
}

func (a *Access) read(ctx context.Context, id string) (model.Token, error) {
	c := cached{read: time.Now()} // before the database looks, so that the TTL counts from there
	var err error
	if c.token, err = a.st.Token(ctx, id); err != nil {
		if errors.Is(err, model.ErrNotFound) {
			a.miss(id, c.read)
		}
		return model.Token{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	// A slower read must not bring back what was there before a newer one.
	if old, ok := a.tokens[id]; !ok || old.read.Before(c.read) {
		a.tokens[id] = c
	}
	delete(a.missing, id)
	return c.token, nil
}

func (a *Access) miss(id string, at time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.missing) >= missesOf {
		maps.DeleteFunc(a.missing, func(_ string, at time.Time) bool { return time.Since(at) >= missTTL })
	}
	if len(a.missing) < missesOf {
		a.missing[id] = at
	}
}

// watch calls revoked once if the token is found to be no good, until leave.
func (a *Access) watch(token string, revoked func()) (leave func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.watched) == 0 {
		ctx, stop := context.WithCancel(context.Background())
		added := pace.NewNudge()
		a.stop, a.added = stop, added
		// It looks at once, when this call is on the list. After the end of the
		// instance nobody does.
		a.beside.Go(func(life context.Context) {
			defer context.AfterFunc(life, stop)()
			a.lookAfter(ctx, added)
		})
	} else {
		a.added.Poke()
	}
	calls := a.watched[token]
	if calls == nil {
		calls = map[*func()]struct{}{}
		a.watched[token] = calls
	}
	me := &revoked
	calls[me] = struct{}{}
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if _, ok := calls[me]; !ok {
			return
		}
		delete(calls, me)
		if len(calls) == 0 {
			delete(a.watched, token)
		}
		if len(a.watched) == 0 {
			a.stop()
		}
	}
}

// lookAfter reads all watched tokens at once: every TTL, and when a call is
// added, because what let that one in can be as old as the TTL already. Without
// an answer, nobody knows of a revocation. The calls go on for as long as that
// lasts, because ending them would turn every outage of the database into one of
// all runners. The log says so, once when it starts and once when it ends.
func (a *Access) lookAfter(ctx context.Context, added pace.Nudge) {
	var blind time.Time // since when there is no answer
	pace.Poller{Every: a.ttl, Nudge: added, Log: a.log, Doing: "checking the tokens of open streams"}.Run(ctx, func(ctx context.Context) (bool, error) {
		a.mu.Lock()
		ids := slices.Collect(maps.Keys(a.watched))
		a.mu.Unlock()
		look, cancel := context.WithTimeout(ctx, tokenTTL)
		found, err := a.st.GoodTokens(look, ids)
		cancel()
		if err != nil {
			if blind.IsZero() && ctx.Err() == nil {
				blind = time.Now()
				a.log.Warn("the tokens of open streams can't be checked: a revoked one goes on until they can", "tokens", len(ids), "err", err.Error())
			}
			return false, err
		}
		if !blind.IsZero() {
			a.log.Info("the tokens of open streams are checked again", "after", time.Since(blind).Round(time.Millisecond))
			blind = time.Time{}
		}
		good := map[string]bool{}
		for _, id := range found {
			good[id] = true
		}
		var ended []func()
		a.mu.Lock()
		for _, id := range ids {
			if good[id] {
				continue
			}
			delete(a.tokens, id) // so that the next call finds out too
			for call := range a.watched[id] {
				ended = append(ended, *call)
			}
		}
		a.mu.Unlock()
		for _, end := range ended {
			end()
		}
		return false, nil
	})
}

// A token is "bct_", its id, "_" and its secret. The id finds the row and is no
// secret. The secret has 130 random bits, so a plain hash of the token gives
// nothing away.
const (
	tokenPrefix = "bct_"
	idLength    = 12
)

func newToken() (id, token string) {
	id = strings.ToLower(rand.Text()[:idLength])
	return id, tokenPrefix + id + "_" + rand.Text()
}

// tokenID finds the id in a token. False if it has not the form of one.
func tokenID(token string) (string, bool) {
	id, secret, ok := strings.Cut(strings.TrimPrefix(token, tokenPrefix), "_")
	ok = ok && strings.HasPrefix(token, tokenPrefix) && len(id) == idLength && secret != "" &&
		!strings.ContainsFunc(id, func(r rune) bool { return (r < 'a' || r > 'z') && (r < '0' || r > '9') })
	return id, ok
}
