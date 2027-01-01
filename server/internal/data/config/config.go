// Package config defines every setting once, with its name, environment
// variable, flag, default and whether it is secret, and the one function
// that resolves them. It takes the environment as a value.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Config is the resolved configuration of one botcore instance.
type Config struct {
	DatabaseURL string
	Listen      string
	// Wait is for how long an instance that starts goes on trying to reach a database
	// that it can't reach. 0 is to try once.
	Wait time.Duration
	// TLSCert and TLSKey are files. Both are set, or neither.
	TLSCert, TLSKey string
	// Token is an admin token besides those in the database. Empty means none.
	Token string
	// InstallationKey is the key of the installation, from which every other key is
	// made. It is the zero value if the settings name none: commands that need none
	// work without it, and an instance refuses to start. NeedKey says which.
	InstallationKey instkey.Key
	// InstallationKeyFile is the file that the key came from, if it came from one.
	InstallationKeyFile string
	LeaseTTL            time.Duration
	SweepInterval       time.Duration
	Workers             int
	MaxAttempts         int
	MaxQueued           int
	// MaxTenantTurns is how many unfinished turns one tenant may have.
	MaxTenantTurns int
	Tree           model.TreeLimits
	// AskHoldLimit is how long a question may hold a runtime that can't
	// park.
	AskHoldLimit time.Duration
	// DeletionRedelivery is how long a runner has to confirm a deletion.
	DeletionRedelivery time.Duration
	// OutboxRedelivery is how long an instance has the jobs it took to send.
	OutboxRedelivery time.Duration
	// Bus names the bus between instances. Empty is the best one that the
	// database has.
	Bus string
	// BusListen is where the bus "nats" takes the connections of the other
	// instances, and BusAdvertise where they reach it, if that differs.
	BusListen, BusAdvertise string
	// BusEncrypt has the bus "nats" seal its messages inside of its mutual TLS.
	BusEncrypt bool
	// PollInterval is how often to look for events for live readers without
	// being told.
	PollInterval time.Duration
	// CatchUps is how many reads of the database for single live readers may run
	// at once, and TenantCatchUps how many of them for one tenant. 0 is a share
	// of what there is.
	CatchUps       int
	TenantCatchUps int
	// NoRunnerAfter is how long a turn waits before the log says that no runner
	// here serves its runtime.
	NoRunnerAfter time.Duration
	// Limits are what one call may carry and how many streams a token may have.
	Limits Limits
	// DBIdleTimeout is how long a transaction on Postgres may sit idle before the
	// server ends it, and DBLockTimeout how long one may wait for a lock.
	DBIdleTimeout time.Duration
	DBLockTimeout time.Duration
	// DrainDelay is how long the instance goes on working after it was told to stop,
	// while it already says that it isn't ready. StopTimeout is how long the stop may
	// take after that.
	DrainDelay  time.Duration
	StopTimeout time.Duration
	// DBPoolSize is the size of the pool on Postgres. 0 leaves it to the URL.
	DBPoolSize int
	// OpsListen is where the health endpoints and the metrics are. Empty means at
	// Listen.
	OpsListen string
	// NoTenantLabels leaves the tenant out of the metrics.
	NoTenantLabels bool
	// TraceBackground is the share of the work besides turns that gets a span, from
	// 0 to 1.
	TraceBackground float64
}

// The defaults of MaxQueued and MaxTenantTurns. A program that submits in its
// own transaction uses them without the other settings.
const (
	DefaultMaxQueued      = 100
	DefaultMaxTenantTurns = 10000
)

// DatabaseEnv is the one setting that every command needs.
const DatabaseEnv = "BOTCORE_DATABASE_URL"

// MinToken is how long the admin token in the environment must be at least.
const MinToken = 16

// storedToken is how a token of "botcore token" begins.
const storedToken = "bct_"

// ForClients reports whether a token in BOTCORE_TOKEN is there for a runner or a client,
// which read the same variable, and not as an admin token for an instance.
func ForClients(token string) bool {
	return token == DevToken || strings.HasPrefix(token, storedToken)
}

// Setting is one setting. A secret is read from the environment only, so
// it doesn't show up in a process list.
type Setting struct {
	Name    string // the flag, such as "lease-ttl"
	Env     string // the environment variable
	Default string
	Secret  bool
	// EmptyIsNone says that the variable may be there and empty, which means
	// that there is no such thing. CheckEnviron refuses other empty ones.
	EmptyIsNone bool
	Help        string
	set         func(*Config, string) error
}

// Settings lists every setting, in the order help shows them.
func Settings() []Setting {
	return append([]Setting{
		{Name: "database-url", Env: DatabaseEnv, Secret: true,
			Help: "Postgres URL, or a SQLite file as sqlite:PATH",
			set:  func(c *Config, v string) error { c.DatabaseURL = v; return nil }},
		{Name: "installation-key-file", Env: instkey.EnvFile,
			Help: "file with the installation key, which \"botcore init\" or \"botcore key create\" makes; every instance of an installation needs the same key",
			set: func(c *Config, v string) (err error) {
				c.InstallationKeyFile = v
				c.InstallationKey, err = instkey.FromSettings("", v)
				return unnamed(err)
			}},
		{Name: "installation-key", Env: instkey.Env, Secret: true,
			Help: "the installation key itself, in place of the file",
			set: func(c *Config, v string) (err error) {
				if c.InstallationKeyFile != "" {
					return errors.New(instkey.EnvFile + " is set too: set one of the two")
				}
				c.InstallationKey, err = instkey.FromSettings(v, "")
				return unnamed(err)
			}},
		{Name: "wait", Env: "BOTCORE_WAIT", Default: "0s",
			Help: "if the database can't be reached at the start, try again every second for this long, such as 30s",
			set:  duration(func(c *Config) *time.Duration { return &c.Wait }, 0)},
		{Name: "listen", Env: "BOTCORE_LISTEN", Default: "127.0.0.1:8080",
			Help: "address to listen on",
			set:  func(c *Config, v string) error { c.Listen = v; return nil }},
		{Name: "tls-cert", Env: "BOTCORE_TLS_CERT",
			Help: "file with the certificate to serve TLS with, and those that signed it, in PEM; needs tls-key",
			set:  func(c *Config, v string) error { c.TLSCert = v; return nil }},
		{Name: "tls-key", Env: "BOTCORE_TLS_KEY",
			Help: "file with the certificate's private key, in PEM",
			set:  func(c *Config, v string) error { c.TLSKey = v; return nil }},
		{Name: "token", Env: "BOTCORE_TOKEN", Secret: true, EmptyIsNone: true,
			Help: "an admin token besides those of \"botcore token\"",
			set: func(c *Config, v string) error {
				if v == DevToken {
					return errors.New("this is the token of \"botcore dev\", which everybody knows; use a long random one, such as \"openssl rand -hex 24\" prints, or none")
				}
				if ForClients(v) {
					return errors.New("this is a token that \"botcore token\" made, for a runner or a client; here it would be an admin token that nobody can revoke, whatever it allows now. Leave it out: the database has it already")
				}
				if len(v) < MinToken {
					return fmt.Errorf("the token is shorter than %d bytes, so it could be guessed; use a long random one, such as \"openssl rand -hex 24\" prints, or none", MinToken)
				}
				c.Token = v
				return nil
			}},
		{Name: "lease-ttl", Env: "BOTCORE_LEASE_TTL", Default: "30s",
			Help: "how long a runner's lease lasts without a heartbeat",
			set:  duration(func(c *Config) *time.Duration { return &c.LeaseTTL }, time.Second)},
		{Name: "sweep-interval", Env: "BOTCORE_SWEEP_INTERVAL", Default: "1s",
			Help: "how often to look for ready threads, deletions and jobs without being told",
			set:  duration(func(c *Config) *time.Duration { return &c.SweepInterval }, 10*time.Millisecond)},
		{Name: "workers", Env: "BOTCORE_WORKERS", Default: "8",
			Help: "how many threads this instance looks at in parallel",
			set:  positive(func(c *Config) *int { return &c.Workers })},
		{Name: "max-attempts", Env: "BOTCORE_MAX_ATTEMPTS", Default: "5",
			Help: "how many runners may be lost on one turn before it is failed",
			set:  positive(func(c *Config) *int { return &c.MaxAttempts })},
		{Name: "max-queued", Env: "BOTCORE_MAX_QUEUED", Default: strconv.Itoa(DefaultMaxQueued),
			Help: "how many unfinished turns one thread may hold",
			set:  positive(func(c *Config) *int { return &c.MaxQueued })},
		{Name: "max-tenant-turns", Env: "BOTCORE_MAX_TENANT_TURNS", Default: strconv.Itoa(DefaultMaxTenantTurns),
			Help: "about how many unfinished turns one tenant may have before a submit is refused; each instance counts by itself",
			set:  positive(func(c *Config) *int { return &c.MaxTenantTurns })},
		{Name: "tree-depth", Env: "BOTCORE_TREE_DEPTH", Default: strconv.Itoa(model.DefaultTreeLimits.Depth),
			Help: "levels in a tree of threads, the root included",
			set:  positive(func(c *Config) *int { return &c.Tree.Depth })},
		{Name: "tree-children", Env: "BOTCORE_TREE_CHILDREN", Default: strconv.Itoa(model.DefaultTreeLimits.Children),
			Help: "unfinished children per parent thread",
			set:  positive(func(c *Config) *int { return &c.Tree.Children })},
		{Name: "tree-threads", Env: "BOTCORE_TREE_THREADS", Default: strconv.Itoa(model.DefaultTreeLimits.Threads),
			Help: "unfinished threads per tree",
			set:  positive(func(c *Config) *int { return &c.Tree.Threads })},
		{Name: "ask-hold-limit", Env: "BOTCORE_ASK_HOLD_LIMIT", Default: "15m",
			Help: "how long a question may hold a runner whose runtime can't park",
			set:  duration(func(c *Config) *time.Duration { return &c.AskHoldLimit }, time.Second)},
		{Name: "deletion-redelivery", Env: "BOTCORE_DELETION_REDELIVERY", Default: "1m",
			Help: "how long a runner has to confirm a deleted thread before another is told",
			set:  duration(func(c *Config) *time.Duration { return &c.DeletionRedelivery }, time.Second)},
		{Name: "outbox-redelivery", Env: "BOTCORE_OUTBOX_REDELIVERY", Default: "1m",
			Help: "how long an instance keeps a job for a bridge before another may send it; a send may take a quarter",
			set:  duration(func(c *Config) *time.Duration { return &c.OutboxRedelivery }, time.Second)},
		{Name: "drain-delay", Env: "BOTCORE_DRAIN_DELAY", Default: "0s",
			Help: "how long to go on taking calls after the signal to stop, while /readyz already says no, so that load balancers have time to notice",
			set:  duration(func(c *Config) *time.Duration { return &c.DrainDelay }, 0)},
		{Name: "stop-timeout", Env: "BOTCORE_STOP_TIMEOUT", Default: "15s",
			Help: "how long the stop may take after that, also if the database hangs",
			set:  duration(func(c *Config) *time.Duration { return &c.StopTimeout }, time.Second)},
		{Name: "bus", Env: "BOTCORE_BUS",
			Help: "how instances tell each other of news and pass on live text: nats (a NATS server inside each instance, which needs bus-listen to be reachable from the others), " +
				"postgres (news only, by LISTEN and NOTIFY), memory (only within this one) or poll (not at all); by default nats on Postgres and memory on SQLite",
			set: func(c *Config, v string) error {
				if v != "nats" && v != "postgres" && v != "memory" && v != "poll" {
					return fmt.Errorf("must be nats, postgres, memory or poll")
				}
				c.Bus = v
				return nil
			}},
		{Name: "bus-listen", Env: "BOTCORE_BUS_LISTEN", Default: ":6222",
			Help: "address where the bus nats takes the connections of the other instances; only they need to reach it",
			set: func(c *Config, v string) error {
				if _, _, err := net.SplitHostPort(v); err != nil {
					return fmt.Errorf("must be host:port or :port")
				}
				c.BusListen = v
				return nil
			}},
		{Name: "bus-advertise", Env: "BOTCORE_BUS_ADVERTISE",
			Help: "host:port where the other instances reach the bus of this one; by default the host of bus-listen, or else an address of this machine, and the port of bus-listen",
			set:  func(c *Config, v string) error { c.BusAdvertise = v; return nil }},
		{Name: "bus-encrypt", Env: "BOTCORE_BUS_ENCRYPT", Default: "false",
			Help: "whether the bus nats seals each message once more inside of the mutual TLS between the instances; they hear each other whatever each one has here",
			set: func(c *Config, v string) error {
				if v != "true" && v != "false" {
					return errors.New("must be true or false")
				}
				c.BusEncrypt = v == "true"
				return nil
			}},
		{Name: "poll-interval", Env: "BOTCORE_POLL_INTERVAL", Default: "1s",
			Help: "how often to look for events for live readers without being told",
			set:  duration(func(c *Config) *time.Duration { return &c.PollInterval }, 10*time.Millisecond)},
		{Name: "no-runner-after", Env: "BOTCORE_NO_RUNNER_AFTER", Default: "10s",
			Help: "how long a turn waits before the log says that no runner here serves its runtime",
			set:  duration(func(c *Config) *time.Duration { return &c.NoRunnerAfter }, 100*time.Millisecond)},
		{Name: "db-idle-timeout", Env: "BOTCORE_DB_IDLE_TIMEOUT", Default: "10s",
			Help: "how long a transaction of botcore's own may sit idle before Postgres ends it",
			set:  duration(func(c *Config) *time.Duration { return &c.DBIdleTimeout }, time.Second)},
		{Name: "db-lock-timeout", Env: "BOTCORE_DB_LOCK_TIMEOUT", Default: "10s",
			Help: "how long a transaction of botcore's own may wait for a lock in Postgres",
			set:  duration(func(c *Config) *time.Duration { return &c.DBLockTimeout }, time.Second)},
		{Name: "db-pool-size", Env: "BOTCORE_DB_POOL_SIZE",
			Help: "how many connections to Postgres the pool for calls may have; by default pool_max_conns in the URL, or else one more than there are cores, and at least 5",
			set:  positive(func(c *Config) *int { return &c.DBPoolSize })},
		{Name: "catch-ups", Env: "BOTCORE_CATCH_UPS",
			Help: "how many live readers that are behind may read the database at once; by default half of the size of the connection pool, or 4 on SQLite",
			set:  positive(func(c *Config) *int { return &c.CatchUps })},
		{Name: "tenant-catch-ups", Env: "BOTCORE_TENANT_CATCH_UPS",
			Help: "how many of these may be for one tenant; by default half",
			set:  positive(func(c *Config) *int { return &c.TenantCatchUps })},
		{Name: "ops-listen", Env: "BOTCORE_OPS_LISTEN",
			Help: "address for /livez, /readyz and /metrics, which need no token; by default they are at the address of listen, and with this only here",
			set:  func(c *Config, v string) error { c.OpsListen = v; return nil }},
		{Name: "metrics-tenant-labels", Env: "BOTCORE_METRICS_TENANT_LABELS", Default: "true",
			Help: "whether metrics have a label for the tenant; false is for very many tenants",
			set: func(c *Config, v string) error {
				if v != "true" && v != "false" {
					return errors.New("must be true or false")
				}
				c.NoTenantLabels = v == "false"
				return nil
			}},
		{Name: "trace-background-ratio", Env: "BOTCORE_TRACE_BACKGROUND_RATIO", Default: "0.01",
			Help: "the share of the work besides turns that is traced, from 0 to 1, if traces are exported",
			set: func(c *Config, v string) error {
				r, err := strconv.ParseFloat(v, 64)
				if err != nil {
					return err
				}
				if !(r >= 0 && r <= 1) { // which NaN isn't either
					return errors.New("must be from 0 to 1")
				}
				c.TraceBackground = r
				return nil
			}},
	}, limitSettings()...)
}

func duration(field func(*Config) *time.Duration, min time.Duration) func(*Config, string) error {
	return func(c *Config, v string) error {
		d, err := time.ParseDuration(v)
		if err != nil {
			return err
		}
		if d < min {
			return fmt.Errorf("must be at least %s", min)
		}
		*field(c) = d
		return nil
	}
}

func positive(field func(*Config) *int) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := strconv.Atoi(v)
		if err != nil {
			return err
		}
		if n < 1 {
			return fmt.Errorf("must be at least 1")
		}
		*field(c) = n
		return nil
	}
}

// Invalid makes err a model.ErrConfig. Its text stays the same.
func Invalid(err error) error { return invalid{err} }

// NeedKey is the error of a command that needs the installation key and has none. what
// says what it needs it for.
func (c Config) NeedKey(what string) error {
	if !c.InstallationKey.IsZero() {
		return nil
	}
	return Invalid(fmt.Errorf("%s needs the installation key, and none is set: %s", what, instkey.HowToMake))
}

// unnamed takes the name of the setting from the front of an error of instkey, because
// the caller puts it there.
func unnamed(err error) error {
	if err == nil {
		return nil
	}
	for _, name := range []string{instkey.EnvFile, instkey.Env} {
		if rest, ok := strings.CutPrefix(err.Error(), name+": "); ok {
			return errors.New(rest)
		}
	}
	return err
}

type invalid struct{ error }

func (e invalid) Unwrap() []error { return []error{e.error, model.ErrConfig} }

// oneDash is a flag in an error of the package flag, after the words before it.
var oneDash = regexp.MustCompile(`^(flag provided but not defined: |flag needs an argument: |invalid (?:boolean )?value ".*" for (?:flag )?)-`)

// FlagError is an error of the package flag with the name of the flag as botcore has it:
// that package writes it with one dash, and botcore with two.
func FlagError(err error) error {
	if text := oneDash.ReplaceAllString(err.Error(), "$1--"); text != err.Error() {
		return errors.New(text)
	}
	return err
}

// Resolve reads the settings from flags, then the environment, then the
// defaults. A flag wins over the environment. It returns the arguments
// that are not flags. Any error but flag.ErrHelp is a model.ErrConfig.
func Resolve(args []string, getenv func(string) string) (Config, []string, error) {
	c, rest, err := resolve(args, getenv)
	if err == nil {
		err = c.check()
	}
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		err = Invalid(err)
	}
	return c, rest, err
}

// check is for what one setting alone can't tell.
func (c Config) check() error {
	if (c.TLSCert == "") != (c.TLSKey == "") {
		return errors.New("TLS needs both BOTCORE_TLS_CERT and BOTCORE_TLS_KEY, and only one of them is set")
	}
	// With port 0, each gets another one.
	if c.OpsListen != "" && c.OpsListen == c.Listen && !strings.HasSuffix(c.Listen, ":0") {
		return errors.New("BOTCORE_OPS_LISTEN and BOTCORE_LISTEN are the same address; leave BOTCORE_OPS_LISTEN out to have both there")
	}
	return nil
}

func resolve(args []string, getenv func(string) string) (Config, []string, error) {
	c := Config{Limits: Limits{}.OrDefault()}
	fs := flag.NewFlagSet("botcore", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	flags := map[string]*string{}
	for _, s := range Settings() {
		if !s.Secret {
			flags[s.Name] = fs.String(s.Name, "", s.Help)
		}
	}
	if err := fs.Parse(args); err != nil {
		return c, nil, FlagError(err)
	}
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	for _, s := range Settings() {
		v, from := s.Default, "the default of "+s.Name
		if e := getenv(s.Env); e != "" {
			v, from = e, s.Env
		}
		if given[s.Name] {
			v, from = *flags[s.Name], "--"+s.Name
			if v == "" {
				return c, nil, fmt.Errorf("--%s is empty; leave the flag out to use %s or the default", s.Name, s.Env)
			}
		}
		if v == "" {
			continue
		}
		if err := s.set(&c, v); err != nil {
			if s.Secret || instkey.IsText(v) {
				return c, nil, fmt.Errorf("%s: %v", from, err)
			}
			return c, nil, fmt.Errorf("%s: %q: %v", from, v, err)
		}
	}
	return c, fs.Args(), nil
}
