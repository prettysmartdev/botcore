package command

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus/natsbus"
	"io"
	"io/fs"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/devdir"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// The results of a check.
const (
	CheckOK      = "ok"
	CheckFailed  = "failed"
	CheckSkipped = "skipped"
)

// Check is one thing that "botcore doctor" looked at.
type Check struct {
	Name string `json:"name"`
	// Status is CheckOK, CheckFailed or CheckSkipped.
	Status  string `json:"status"`
	Message string `json:"message"`
	// Fix is what to change.
	Fix string `json:"fix,omitempty"`
}

// Probed is what became of calls to an address. Nil is a call that was let in.
type Probed struct {
	// Other is set if what answers there is no botcore, or if nobody answers.
	Other error
	// Client and Runner are the answers to a call of a client that reads, and to a
	// runner that dials in.
	Client, Runner *Error
}

// Prober makes these calls. The frontend for calls implements it, because it knows
// what they look like.
type Prober func(ctx context.Context, url, token string) Probed

// DoctorOptions are what "botcore doctor" is told.
type DoctorOptions struct {
	// URL is the botcore to look at. Empty means BOTCORE_URL, or the one that
	// "botcore dev" has or had in Dir.
	URL string
	// Dir is the directory of "botcore dev". Empty means config.DevDir.
	Dir   string
	Probe Prober
}

// clockOff is how far apart the clocks of the database and of this host may be.
const clockOff = 5 * time.Second

type doctor struct {
	o      DoctorOptions
	getenv func(string) string
	cfg    config.Config
	checks []Check
	// key is the installation key, if the settings have a right one, and keyErr what
	// is wrong with them.
	key    instkey.Key
	keyErr error
}

func (d *doctor) add(name, status, message, fix string) {
	d.checks = append(d.checks, Check{name, status, message, fix})
}

// Doctor looks at what botcore needs, changes nothing, and reports whether all is
// well. An error is one of the settings.
func Doctor(ctx context.Context, o DoctorOptions, getenv func(string) string) (checks []Check, well bool, err error) {
	o.Dir = cmp.Or(o.Dir, config.DevDir)
	// BOTCORE_TOKEN is the one to connect with here, and can be that of botcore dev.
	// The installation key is a check of its own, so a wrong one is no mistake in the
	// command line here.
	cfg, _, err := config.Resolve(nil, func(name string) string {
		if name == "BOTCORE_TOKEN" || name == instkey.Env || name == instkey.EnvFile {
			return ""
		}
		return getenv(name)
	})
	if err != nil {
		return nil, false, err
	}
	d := &doctor{o: o, getenv: getenv, cfg: cfg}
	text, file := getenv(instkey.Env), getenv(instkey.EnvFile)
	if text == "" && file == "" && cfg.DatabaseURL == "" {
		file = devdir.KeyFile(o.Dir) // that of botcore dev
	}
	d.key, d.keyErr = instkey.FromSettings(text, file)
	d.database(ctx)
	if err := d.address(ctx); err != nil {
		return nil, false, err
	}
	well = true
	for _, c := range d.checks {
		well = well && c.Status != CheckFailed
	}
	return d.checks, well, nil
}

// database looks at the database, its schema and its clock.
func (d *doctor) database(ctx context.Context) {
	what := "the database in " + config.DatabaseEnv
	if d.cfg.DatabaseURL == "" {
		file := devdir.Database(d.o.Dir)
		what, d.cfg.DatabaseURL = file, "sqlite:"+file
	}
	skip := func(names ...string) {
		for _, name := range names {
			if name == "bus" {
				d.installationKey(ctx, nil) // before it, in every list
			}
			d.add(name, CheckSkipped, "it needs the database", "")
		}
	}
	db, err := openDatabase(ctx, d.cfg)
	var version *model.SchemaError
	switch {
	case errors.Is(err, fs.ErrNotExist):
		fix := "start \"botcore dev\", or set " + config.DatabaseEnv + " if there is a database elsewhere"
		if d.getenv(config.DatabaseEnv) != "" {
			fix = "correct " + config.DatabaseEnv + ", or run \"botcore migrate\", which makes the file"
		}
		d.add("database", CheckFailed, what+" isn't there", fix)
		skip("schema", "clock", "bus")
		return
	case errors.As(err, &version):
		d.add("database", CheckOK, what+" can be reached", "")
		fix := versionFix(version)
		if d.getenv(config.DatabaseEnv) == "" {
			fix = "start \"botcore dev --reset\", which deletes the database with all its threads"
			if errors.Is(err, model.ErrNotMigrated) {
				fix = "start \"botcore dev\", which brings it to this version"
			} else if errors.Is(err, model.ErrSchemaTooNew) {
				fix = "use a newer botcore, or " + fix
			}
		}
		d.add("schema", CheckFailed, version.Error(), fix)
		d.add("clock", CheckSkipped, "it needs the schema", "")
		d.installationKey(ctx, nil)
		d.add("bus", CheckSkipped, "it needs the schema", "")
		return
	case err != nil:
		fix := "look whether the database runs and can be reached from here, and whether the URL, the user and the password are right"
		if errors.Is(err, ErrConfig) {
			fix = "correct " + config.DatabaseEnv
		}
		d.add("database", CheckFailed, err.Error(), fix)
		skip("schema", "clock", "bus")
		return
	}
	defer func() { _ = db.Close() }() // it only looked
	d.add("database", CheckOK, what+" can be reached", "")
	d.add("schema", CheckOK, fmt.Sprintf("the schema is at version %d, as this botcore needs it", model.SchemaVersion), "")

	d.clock(ctx, db.Store)
	d.installationKey(ctx, db.Store)
	d.bus(ctx, db.Store)
}

// installationKey says whether the installation key is there, has the right form and
// is the one that the database was set up with. Without a store it can't compare. No
// message has a part of the key.
func (d *doctor) installationKey(ctx context.Context, st store.Store) {
	const name = "key"
	how := "set " + instkey.EnvFile + " to the file with the installation key, or " + instkey.Env + " to the key; \"botcore init\" makes one for a new installation"
	if d.keyErr != nil {
		msg := d.keyErr.Error()
		if errors.Is(d.keyErr, instkey.ErrMissing) {
			msg = "no installation key is set, and no instance starts without one"
		} else if errors.Is(d.keyErr, fs.ErrNotExist) {
			msg = "the file of the installation key isn't there"
			if d.getenv(instkey.EnvFile) == "" {
				how = "start \"botcore dev\", which makes the key of its project, or " + how
			}
		}
		d.add(name, CheckFailed, msg, how)
		return
	}
	if st == nil {
		d.add(name, CheckOK, "the installation key is there and has the right form; whether it is the database's can't be told without the database", "")
		return
	}
	install, err := newInstallation(d.key)
	if err == nil {
		err = install.compare(ctx, st)
	}
	switch {
	case errors.Is(err, ErrWrongKey):
		d.add(name, CheckFailed, "the installation key has the right form, but it is not the one that the database was set up with",
			"give this botcore the key that the other instances have; if that key is lost, stop all instances and run \"botcore key replace\" with a new one")
	case err != nil:
		d.add(name, CheckFailed, err.Error(), "look whether the database is still there")
	default:
		stored, _ := st.KeyCheck(ctx, nil)
		if stored == nil {
			d.add(name, CheckOK, "the installation key is there and has the right form; the database has none to compare with yet, and the first instance that starts decides", "")
			return
		}
		d.add(name, CheckOK, "the installation key is there, has the right form and is the one that the database was set up with", "")
	}
}

// clock compares the clock of the database with that of this host.
func (d *doctor) clock(ctx context.Context, st store.Store) {
	began := time.Now()
	now, err := st.Now(ctx)
	if err != nil {
		d.add("clock", CheckFailed, err.Error(), "look whether the database is still there")
		return
	}
	took := time.Since(began)
	off := now.Sub(began.Add(took / 2)).Round(time.Millisecond)
	if off.Abs() > clockOff+took {
		d.add("clock", CheckFailed, fmt.Sprintf("the database's clock and this host's are %s apart", off.Abs()),
			"let a time service set both; leases go by the database's clock, so nothing is lost, but the times in the log don't fit")
		return
	}
	d.add("clock", CheckOK, "the database's clock and this host's agree", "")
}

// busWithin is how long an instance may take to answer at its bus.
const busWithin = 3 * time.Second

// bus looks which instances are alive on the database, and tries the address of
// each one's bus. It joins nothing: it does the TLS handshake as an instance of this
// installation, and reads what a NATS server says first.
func (d *doctor) bus(ctx context.Context, st store.Store) {
	if st.Notifier() == nil {
		d.add("bus", CheckSkipped, "a SQLite database has one instance", "")
		return
	}
	if d.keyErr != nil || d.key.IsZero() {
		d.add("bus", CheckSkipped, "instances speak to each other with certificates made from the installation key, and there is none here", "")
		return
	}
	certified, err := d.key.BusTLS(nil)
	if err != nil {
		d.add("bus", CheckFailed, err.Error(), "")
		return
	}
	alive, err := st.Instances(ctx, natsbus.Alive)
	if err != nil {
		d.add("bus", CheckFailed, err.Error(), "look whether the database is still there")
		return
	}
	if len(alive) == 0 {
		d.add("bus", CheckOK, "no instance of botcore is alive on this database", "")
		return
	}
	type answer struct {
		address string
		err     error
	}
	answers := make(chan answer, len(alive))
	asked, without := 0, 0
	for _, i := range alive {
		if i.Address == "" {
			without++
			continue
		}
		asked++
		go func() { answers <- answer{i.Address, natsThere(ctx, i.Address, certified)} }()
	}
	var away []string
	for range asked {
		if a := <-answers; a.err != nil {
			away = append(away, fmt.Sprintf("%s (%v)", a.address, a.err))
		}
	}
	slices.Sort(away)
	others := ""
	if without > 0 {
		others = fmt.Sprintf("; %d more have no address there, because their BOTCORE_BUS is not nats or they can't listen, and their log says which", without)
	}
	if len(away) > 0 {
		d.add("bus", CheckFailed, fmt.Sprintf("%d of the %d instances that are alive and say where their bus is don't answer there from here: %s%s", len(away), asked, strings.Join(away, ", "), others),
			"let the instances reach each other at that port, which BOTCORE_BUS_LISTEN sets and a firewall or a NetworkPolicy can close, and set BOTCORE_BUS_ADVERTISE if the address is not one that the others can use; "+
				"run this where the instances run: from another network it can fail while they hear each other, and botcore_bus_instances_connected says what each one hears")
		return
	}
	d.add("bus", CheckOK, fmt.Sprintf("the %d instances that are alive and say where their bus is answer there%s", asked, others), "")
}

// natsThere reports whether an instance of this installation answers at the address.
// Instances speak mutual TLS 1.3 there before anything else, so it does that
// handshake with a certificate made from the key, and only then reads what a NATS
// server says first.
func natsThere(ctx context.Context, address string, certified *tls.Config) error {
	ctx, cancel := context.WithTimeout(ctx, busWithin)
	defer cancel()
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Err != nil {
			err = op.Err // without the address once more
		}
		return err
	}
	defer func() { _ = raw.Close() }()
	_ = raw.SetDeadline(time.Now().Add(busWithin))
	conn := tls.Client(raw, certified)
	if err := conn.HandshakeContext(ctx); err != nil {
		if errors.Is(err, instkey.ErrNotOurs) {
			return errors.New("an instance with another installation key answers there")
		}
		return errors.New("something else than a botcore answers there")
	}
	first := make([]byte, 5)
	if _, err := io.ReadFull(conn, first); err != nil {
		// In TLS 1.3 the other side refuses a certificate after the handshake.
		var alert tls.AlertError
		if errors.As(err, &alert) {
			return errors.New("an instance with another installation key answers there")
		}
		return errors.New("something else than a botcore answers there")
	}
	if string(first) != "INFO " {
		return errors.New("something else than a botcore answers there")
	}
	return nil
}

// address looks at where botcore listens, and connects.
func (d *doctor) address(ctx context.Context) error {
	skip := func(why string) {
		d.add("client", CheckSkipped, why, "")
		d.add("runner", CheckSkipped, why, "")
	}
	// expected says that a botcore should be there.
	at, expected := cmp.Or(d.o.URL, d.getenv("BOTCORE_URL")), true
	token := d.getenv("BOTCORE_TOKEN")
	var listen string // what botcore would listen on
	if at == "" {
		expected = false
		last, err := devdir.Last(d.o.Dir)
		if at = last.URL; err != nil || at == "" {
			host, port, err := net.SplitHostPort(d.cfg.Listen)
			if err != nil {
				return config.Invalid(fmt.Errorf("BOTCORE_LISTEN: %w", err))
			}
			at, listen = "http://"+net.JoinHostPort(reachable(cmp.Or(host, "127.0.0.1")), port), d.cfg.Listen
		} else {
			token = cmp.Or(token, config.DevToken)
		}
	}
	u, err := address(at)
	if err != nil {
		return err
	}
	at = u.Redacted()
	port := cmp.Or(u.Port(), map[string]string{"http": "80", "https": "443"}[u.Scheme])
	var dial net.Dialer
	reaching, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c, err := dial.DialContext(reaching, "tcp", net.JoinHostPort(u.Hostname(), port))
	if err != nil {
		if expected {
			d.add("port", CheckFailed, "nobody answers at "+at+": "+err.Error(), "start botcore, or correct the URL")
		} else if ln, err := net.Listen("tcp", cmp.Or(listen, net.JoinHostPort(u.Hostname(), port))); err != nil {
			// Somebody can have a port without answering, or it isn't allowed.
			d.add("port", CheckFailed, "no botcore runs, and none could: can't listen on port "+port+": "+err.Error(),
				"stop the program that has the port, or give botcore another one: \"botcore dev\" finds one by itself, and \"botcore serve\" takes --listen")
		} else {
			_ = ln.Close()
			d.add("port", CheckOK, "no botcore runs, and the port "+port+" is free for one", "")
		}
		skip("no botcore runs there")
		return nil
	}
	_ = c.Close()
	// Whoever has the port must not get the token before it has shown to be a
	// botcore.
	got := d.o.Probe(ctx, u.String(), "")
	if got.Other == nil && token != "" {
		got = d.o.Probe(ctx, u.String(), token)
	}
	if got.Other != nil {
		fix := "stop the program that has the port, or give botcore another one: \"botcore dev\" finds one by itself, and \"botcore serve\" takes --listen"
		if expected {
			fix = "correct the URL; if it is that of a proxy, look whether botcore runs behind it"
		}
		d.add("port", CheckFailed, "what answers at "+at+" is no botcore: "+got.Other.Error(), fix)
		skip("no botcore runs there")
		return nil
	}
	d.add("port", CheckOK, "botcore answers at "+at, "")
	switch {
	case token == "":
		d.add("client", CheckFailed, "there is no token to connect with", "set BOTCORE_TOKEN to one that \"botcore token create\" printed, or for \"botcore dev\" to the one in dev.env")
		d.add("runner", CheckSkipped, "there is no token to connect with", "")
	case got.Client != nil && got.Runner != nil:
		d.add("client", CheckFailed, got.Client.Message, got.Client.Fix)
		d.add("runner", CheckFailed, got.Runner.Message, got.Runner.Fix)
	default:
		// A token is for clients or for runners. Only an admin token is for both.
		d.connects("client", got.Client, "the token is one for runners, so clients need another")
		d.connects("runner", got.Runner, "the token is one for clients, so runners need another")
	}
	return nil
}

// address reads the URL of a botcore. The error doesn't repeat it, because it could
// hold a password.
func address(at string) (*url.URL, error) {
	u, err := url.Parse(at)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" {
		return nil, config.Invalid(errors.New("the URL has to be such as http://127.0.0.1:8080"))
	}
	return u, nil
}

func (d *doctor) connects(who string, refused *Error, other string) {
	switch {
	case refused == nil:
		d.add(who, CheckOK, "a "+who+" can connect with the token", "")
	case refused.Code == CodeDenied:
		d.add(who, CheckSkipped, other, "")
	default:
		d.add(who, CheckFailed, refused.Message, refused.Fix)
	}
}
