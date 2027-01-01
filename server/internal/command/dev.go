package command

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"net"
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/devdir"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// firstPort is the lowest port that "botcore dev" takes by itself, and portsOf how
// many there are.
const (
	firstPort = 8080
	portsOf   = 100
)

// DevOptions are what "botcore dev" is told.
type DevOptions struct {
	// Dir holds what belongs to the project. Empty means config.DevDir.
	Dir string
	// Port is 0 for one that is free.
	Port int
	// Reset begins with an empty database.
	Reset bool
	// Postgres is the URL of a database to use instead of the SQLite file.
	Postgres string
	// Listen is the host to listen on. Empty means 127.0.0.1.
	Listen string
	// UnsafeListen allows one that other machines can reach.
	UnsafeListen bool
}

// DevInfo is what an app needs to know about a "botcore dev" that serves.
type DevInfo struct {
	PID   int    `json:"pid"`
	URL   string `json:"url"`
	Token string `json:"token"`
	// Database says where the data is, without a password.
	Database string `json:"database"`
	// EnvFile has the lines of Env.
	EnvFile string   `json:"env_file"`
	Env     []string `json:"-"`
}

// Dev is a botcore for one project on a developer's machine: the same instance as
// that of "botcore serve", with a database, a port and a token that nobody has to
// choose.
type Dev struct {
	o      DevOptions
	cfg    config.Config
	unused []string
	dir    *devdir.Dir
	log    *slog.Logger
}

// NewDev checks the options and the environment, and touches nothing. Its errors
// are ErrConfig.
func NewDev(o DevOptions, getenv func(string) string, log *slog.Logger) (*Dev, error) {
	if o.Dir == "" {
		o.Dir = config.DevDir
	}
	if o.Port < 0 || o.Port > 65535 {
		return nil, config.Invalid(fmt.Errorf("--port: %d is no port", o.Port))
	}
	host, err := devHost(o.Listen, o.UnsafeListen)
	if err != nil {
		return nil, config.Invalid(err)
	}
	o.Listen = host
	if o.Postgres != "" && !strings.HasPrefix(o.Postgres, "postgres://") && !strings.HasPrefix(o.Postgres, "postgresql://") {
		return nil, config.Invalid(errors.New("--postgres takes a URL such as postgres://localhost/botcore_dev"))
	}
	if o.Postgres != "" && o.Reset {
		return nil, config.Invalid(errors.New("--reset is for the SQLite file of botcore dev and doesn't empty a Postgres database, because it can hold more than botcore's tables; " +
			"give --postgres a new database, or drop and create that one yourself"))
	}
	cfg, unused, err := config.ResolveDev(getenv)
	if err != nil {
		return nil, err
	}
	return &Dev{o: o, cfg: cfg, unused: unused, log: log}, nil
}

// devHost refuses an address that others can reach, because everybody knows the
// token.
func devHost(host string, unsafe bool) (string, error) {
	if host == "" || host == "localhost" {
		return "127.0.0.1", nil
	}
	bare := strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	ip, err := netip.ParseAddr(bare)
	if err != nil {
		if _, _, err := net.SplitHostPort(host); err == nil {
			return "", fmt.Errorf("--listen: %q has a port; give that with --port", host)
		}
		return "", fmt.Errorf("--listen: %q is no IP address", host)
	}
	if !ip.Unmap().IsLoopback() && !unsafe {
		return "", fmt.Errorf("--listen: %s can be reached from other machines, and everybody knows the token of botcore dev, which may do everything; "+
			"use \"botcore serve\" with a token of your own, or add --unsafe-listen if nobody else can get to that address, as in a container", bare)
	}
	return bare, nil
}

// Prepare takes the project's directory and brings the database to this version.
// After that, Close has to be called.
func (d *Dev) Prepare(ctx context.Context) error {
	dir, err := devdir.Take(d.o.Dir)
	var running *devdir.RunningError
	if errors.As(err, &running) {
		where := "at " + running.State.URL
		if running.State.URL == "" {
			where = "and about to serve"
		}
		return &Error{Code: CodeBusy, Message: fmt.Sprintf("botcore dev is already running for %s, %s (process %d)", d.o.Dir, where, running.State.PID),
			Fix: "use that one, or stop it first; with --dir, another one has a directory and a database of its own"}
	}
	if errors.Is(err, devdir.ErrNoLock) {
		return &Error{Code: CodeInvalid, Message: fmt.Sprintf("botcore dev doesn't use the directory %s, and changed nothing in it: %v", d.o.Dir, err),
			Fix: "if botcore dev made that directory, make an empty file " + devdir.LockFile(d.o.Dir) + " and start again, and the threads are there; if not, name another directory with --dir"}
	}
	if errors.Is(err, devdir.ErrForeign) || errors.Is(err, devdir.ErrNoFile) {
		return &Error{Code: CodeInvalid, Message: fmt.Sprintf("botcore dev doesn't use the directory %s, and changed nothing in it: %v", d.o.Dir, err),
			Fix: "leave --dir out, or name a directory that is empty or not there yet, such as " + filepath.Join(d.o.Dir, "dev")}
	}
	if err != nil {
		return fmt.Errorf("can't use the directory %s: %w", d.o.Dir, err)
	}
	d.dir = dir
	if err := d.prepare(ctx); err != nil {
		d.Close()
		return err
	}
	return nil
}

func (d *Dev) prepare(ctx context.Context) error {
	for _, name := range d.unused {
		d.log.Warn(name + " is set, and botcore dev doesn't use it")
	}
	if d.o.UnsafeListen {
		if ip, err := netip.ParseAddr(d.o.Listen); err == nil && !ip.Unmap().IsLoopback() {
			d.log.Warn("other machines may reach this botcore, and everybody knows its token, which may do everything", "listen", d.o.Listen)
		}
	}
	if d.o.Reset {
		if err := d.dir.Reset(); err != nil {
			return &Error{Code: CodeUnavailable, Message: fmt.Sprintf("can't remove the database: %v", err), Fix: "close every program that has the file open"}
		}
	}
	// The key of this project's botcore, which it makes at the first start. It is in
	// no variable, so the runners that are started from here don't get it.
	key, err := d.dir.Key()
	if err != nil {
		return &Error{Code: CodeInvalid, Message: fmt.Sprintf("can't use the installation key of botcore dev: %v", err),
			Fix: "start with --reset, which deletes " + d.dir.KeyFile() + " with the database and all its threads"}
	}
	d.cfg.InstallationKey = key
	d.cfg.DatabaseURL = "sqlite:" + d.dir.Database()
	if d.o.Postgres != "" {
		d.cfg.DatabaseURL = d.o.Postgres
	}
	applied, err := database.Migrate(ctx, d.cfg.DatabaseURL, false)
	if err != nil {
		return d.advise(err)
	}
	if len(applied) > 0 {
		d.log.Info("the database now has the tables of this botcore", "schema", model.SchemaVersion)
	}
	return nil
}

// advise says what helps against tables that can't be brought to this version. A
// developer's database can simply be thrown away.
func (d *Dev) advise(err error) error {
	var version *model.SchemaError
	if d.o.Postgres != "" || !errors.As(err, &version) {
		return withFix(err)
	}
	e := &Error{Code: CodeUnsupportedVersion, Message: version.Error(), Fix: "start with --reset, which deletes " + devdir.Database(d.o.Dir) + " with all its threads"}
	if errors.Is(err, model.ErrSchemaTooNew) {
		e.Fix = "use a botcore that is at least as new as the one that ran here last, or " + e.Fix
	}
	return e
}

// Open calls open with the configuration of the instance until one gets its port:
// the one that was asked for, else the one that this project had last, else the
// first that is free from its usual one on.
func (d *Dev) Open(open func(config.Config) error) error {
	ports := []int{d.o.Port}
	if d.o.Port == 0 {
		ports = portsFor(d.dir.Real(), d.dir.Port())
	}
	for _, port := range ports {
		cfg := d.cfg
		cfg.Listen = net.JoinHostPort(d.o.Listen, strconv.Itoa(port))
		if answers(d.o.Listen, port) {
			continue
		}
		err := open(cfg)
		var listening *net.OpError
		if d.o.Port == 0 && port == d.dir.Port() && errors.As(err, &listening) && listening.Op == "listen" {
			continue // for example a low port, from a run with other rights
		}
		if !errors.Is(err, ErrPortTaken) {
			return err
		}
	}
	if d.o.Port != 0 {
		return &Error{Code: CodeBusy, Message: fmt.Sprintf("another program has the port %d", d.o.Port),
			Fix: "stop that program, or leave --port out: botcore dev then finds a free one"}
	}
	return &Error{Code: CodeBusy, Message: fmt.Sprintf("other programs have the ports %d to %d", firstPort, firstPort+portsOf-1),
		Fix: "name a free one with --port"}
}

// portsFor are the ports to try for a directory. Each directory begins at one of its
// own. A runner that is left over from another project goes on calling the port that
// it knows, with the token that is the same everywhere, and would get the turns of
// whoever came there next.
func portsFor(dir string, last int) []int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(dir))
	usual := int(h.Sum32() % portsOf)
	var ports []int
	if last > 0 && last <= 65535 {
		ports = append(ports, last)
	}
	for i := range portsOf {
		if p := firstPort + (usual+i)%portsOf; p != last {
			ports = append(ports, p)
		}
	}
	return ports
}

// answers reports whether somebody listens on the port already. On some systems a
// program can listen on 127.0.0.1 although another one has the port on all
// addresses, and would take its calls away.
func answers(host string, port int) bool {
	c, err := net.DialTimeout("tcp", net.JoinHostPort(reachable(host), strconv.Itoa(port)), 200*time.Millisecond)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}

// reachable is the address at which this machine finds what listens on host.
func reachable(host string) string {
	switch ip, err := netip.ParseAddr(host); {
	case err != nil || !ip.IsUnspecified():
		return host
	case ip.Is4():
		return "127.0.0.1"
	}
	return "::1"
}

// Serving is called with the address of the instance once it has it. It writes
// down where botcore serves, and returns that.
func (d *Dev) Serving(addr string) (DevInfo, error) {
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		return DevInfo{}, err
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		return DevInfo{}, err
	}
	url := "http://" + net.JoinHostPort(reachable(d.o.Listen), p)
	info := DevInfo{PID: d.dir.PID(), URL: url, Token: config.DevToken, Database: d.dir.Database(), EnvFile: d.dir.EnvFile(),
		Env: []string{"BOTCORE_URL=" + url, "BOTCORE_TOKEN=" + config.DevToken}}
	if d.o.Postgres != "" {
		info.Database = "the Postgres database that --postgres names"
	}
	if err := d.dir.Serving(url, port, info.Env); err != nil {
		return DevInfo{}, fmt.Errorf("can't write to %s: %w", d.o.Dir, err)
	}
	return info, nil
}

// Close lets the next one have the directory. The instance must have stopped.
func (d *Dev) Close() {
	if d.dir != nil {
		_ = d.dir.Close() // the process is about to end, which frees it too
	}
}
