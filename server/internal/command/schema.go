package command

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
)

// SchemaResult is how it stands with botcore's tables, in a word for programs.
type SchemaResult string

const (
	SchemaUpToDate    SchemaResult = "up_to_date"
	SchemaMigrated    SchemaResult = "migrated"
	SchemaNeeded      SchemaResult = "migration_needed"
	SchemaNewer       SchemaResult = "newer"
	SchemaOldLayout   SchemaResult = "old_layout"
	SchemaUnreachable SchemaResult = "unreachable"
	SchemaFailed      SchemaResult = "failed"
)

// SchemaState is what is known about botcore's tables.
type SchemaState struct {
	Result SchemaResult `json:"result"`
	// Needs is the version that this build works with, and Has the one of the
	// tables: 0 without any, and nil if it isn't known.
	Needs int  `json:"needs"`
	Has   *int `json:"has,omitempty"`
	// Generation is the store's. It is text, because it is above what a number in
	// JSON can hold everywhere. Empty if it isn't known.
	Generation string `json:"generation,omitempty"`
	// Applied are the versions that a migration has reached, also one that failed.
	Applied []int `json:"applied,omitempty"`
}

// CheckSchema looks at botcore's tables and changes nothing. The error is nil only if
// they are at this build's version.
func CheckSchema(ctx context.Context, cfg config.Config) (SchemaState, error) {
	s := SchemaState{Result: SchemaUpToDate, Needs: schema.Version}
	if err := checkDatabase(cfg); err != nil {
		return s.after(err)
	}
	has, generation, err := database.Inspect(ctx, cfg.DatabaseURL)
	if err != nil {
		return s.after(err)
	}
	s.Has = &has
	if generation != nil {
		s.Generation = strconv.FormatInt(*generation, 10)
	}
	if has != schema.Version {
		return s.after(&model.SchemaError{Found: has})
	}
	return s, nil
}

// MigrateSchema brings botcore's tables to this build's version. With onlyNew it
// refuses to change tables of an older version, because instances may still work on
// them, and only does it in a database without any.
func MigrateSchema(ctx context.Context, cfg config.Config, onlyNew bool) (SchemaState, error) {
	if onlyNew {
		// This waits for no migration that runs, and Migrate looks again.
		s, err := CheckSchema(ctx, cfg)
		if err != nil && (s.Has == nil || *s.Has != 0) {
			return s, notNew(s, err)
		}
	}
	s := SchemaState{Result: SchemaMigrated, Needs: schema.Version}
	if err := checkDatabase(cfg); err != nil {
		return s.after(err)
	}
	applied, err := database.Migrate(ctx, cfg.DatabaseURL, onlyNew)
	s.Applied = applied
	if err != nil {
		if n := len(applied); n > 0 {
			s.Has = &applied[n-1]
		}
		s, err := s.after(err)
		if onlyNew {
			err = notNew(s, err)
		}
		return s, err
	}
	// Nothing but the generation is still missing, and it can do without.
	if now, err := CheckSchema(ctx, cfg); err == nil {
		s.Generation = now.Generation
	}
	has := schema.Version
	s.Has = &has
	if len(applied) == 0 {
		s.Result = SchemaUpToDate
	}
	return s, nil
}

// notNew is the error of a migration for new databases only. If the tables are older, it
// doesn't have the advice of withFix, which is to migrate at once.
func notNew(s SchemaState, err error) error {
	var version *model.SchemaError
	if s.Result != SchemaNeeded || !errors.As(err, &version) {
		return err
	}
	return &Error{Code: CodeInvalid, Message: version.Error(),
		Fix: "stop every instance, run \"botcore migrate\" without --only-new, and start the new ones"}
}

// SchemaAfter is the state after an error of AwaitDatabase.
func SchemaAfter(err error) (SchemaState, error) {
	return SchemaState{Needs: schema.Version}.after(err)
}

// after is the state after an error.
func (s SchemaState) after(err error) (SchemaState, error) {
	s.Result = SchemaFailed
	var version *model.SchemaError
	if errors.As(err, &version) {
		s.Has = &version.Found
	}
	switch {
	case errors.Is(err, ErrSchemaTooNew):
		s.Result = SchemaNewer
	case errors.Is(err, ErrOldLayout):
		s.Result = SchemaOldLayout
	case errors.Is(err, ErrNotMigrated):
		s.Result = SchemaNeeded
	case errors.Is(err, ErrUnreachable):
		s.Result = SchemaUnreachable
	}
	return s, withFix(err)
}

const (
	// newerEvery is how often an instance looks whether a newer botcore has migrated
	// the database, and newerAgain how soon it looks again if so.
	newerEvery = 5 * time.Second
	newerAgain = time.Second
	// newerWithin is how long one look may take.
	newerWithin = 2 * time.Second
)

// AwaitNewer waits until the database's tables are newer than this build, and reports
// true then. That is for good, because a schema never goes back. It reports false if ctx
// ends first. It has to have returned before Close.
func (a *App) AwaitNewer(ctx context.Context) bool {
	if a.db == nil {
		<-ctx.Done()
		return false
	}
	return awaitNewer(ctx, a.log, a.db.Check)
}

func awaitNewer(ctx context.Context, log *slog.Logger, check func(context.Context) error) (newer bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	seen := false
	pace.Poller{Every: newerEvery, Backoff: pace.Backoff{First: newerAgain, Most: newerAgain}, Log: log, Doing: "looking for tables of a newer botcore"}.Run(ctx, func(ctx context.Context) (bool, error) {
		looking, done := context.WithTimeout(ctx, newerWithin)
		defer done()
		err := check(looking)
		if !errors.Is(err, model.ErrSchemaTooNew) {
			seen = false
			return false, nil // whatever else is wrong shows elsewhere
		}
		if seen {
			newer = true
			cancel()
		}
		seen = true
		return false, err
	})
	return newer
}

// String says in a line what a migration without an error has done.
func (s SchemaState) String() string {
	version := strconv.Itoa(s.Needs)
	switch n := len(s.Applied); n {
	case 0:
		return "nothing to do: the schema was already at version " + version
	case 1:
		return "applied version " + strconv.Itoa(s.Applied[0]) + "; the schema is now at version " + version
	default:
		return "applied versions " + strconv.Itoa(s.Applied[0]) + " to " + strconv.Itoa(s.Applied[n-1]) + "; the schema is now at version " + version
	}
}
