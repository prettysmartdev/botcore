package command

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/subtle"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/bus/natsbus"
)

// ErrWrongKey: the installation key of this botcore is not the one that the database
// was set up with. Trying again doesn't help: the setting has to change.
var ErrWrongKey = errors.New("this botcore has another installation key than the one that the database was set up with")

// installation has what is made of the key of the installation. Without a key it has
// nothing, and says so to whoever asks: commands that work on the database alone need
// none.
type installation struct {
	key *installationKey
	// check is what the database must have for this key.
	check []byte
}

type installationKey struct {
	pages cipher.AEAD    // seals page tokens
	ids   *model.NameIDs // for the metrics, the spans and the runners
}

// newInstallation derives what the commands need of the key. The zero key gives an
// installation without any.
func newInstallation(k instkey.Key) (*installation, error) {
	if k.IsZero() {
		return &installation{}, nil
	}
	block, err := aes.NewCipher(k.Pages())
	if err != nil {
		return nil, err
	}
	pages, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &installation{key: &installationKey{pages: pages, ids: model.NewNameIDs(k.IDs())}, check: k.Check()}, nil
}

func (i *installation) get(context.Context) (*installationKey, error) {
	if i.key == nil {
		return nil, config.Invalid(errors.New("this needs the installation key, and none is set: " + instkey.HowToMake))
	}
	return i.key, nil
}

// verify compares the key with the check value of the database, and stores that value
// if the database has none: the first instance that starts on a database decides which
// key the installation has. An instance does this before it serves, joins the bus or
// takes work.
func (i *installation) verify(ctx context.Context, st store.Store) error {
	return i.compared(ctx, st, i.check)
}

// compare does the same for a command that is no instance: it stores nothing, and a
// database without a check value is fine for it.
func (i *installation) compare(ctx context.Context, st store.Store) error {
	return i.compared(ctx, st, nil)
}

func (i *installation) compared(ctx context.Context, st store.Store, store []byte) error {
	if i.key == nil {
		return config.Invalid(instkey.ErrMissing)
	}
	stored, err := st.KeyCheck(ctx, store)
	if err != nil {
		return fmt.Errorf("compare the installation key with the database: %w", err)
	}
	if stored == nil && store == nil {
		return nil
	}
	if subtle.ConstantTimeCompare(stored, i.check) != 1 {
		return fmt.Errorf("%w; every instance of an installation needs the same key: look at %s or %s of this one. If the key is lost, \"botcore key replace\" stores a new one while no instance runs", ErrWrongKey, instkey.EnvFile, instkey.Env)
	}
	return nil
}

// ErrInstancesRun: the key can't be replaced while instances work with the old one.
var ErrInstancesRun = errors.New("instances of botcore are running on this database")

// ReplaceKey makes the key in cfg the installation's, in place of the one that the
// database was set up with: it stores its check value and empties the identifiers that
// the old key made. That is for a key that was lost, or one that somebody else has seen.
// It refuses while an instance is alive on the database. It reports false if the
// database has this key already.
func ReplaceKey(ctx context.Context, cfg config.Config) (replaced bool, err error) {
	install, err := newInstallation(cfg.InstallationKey)
	if err != nil {
		return false, err
	}
	if install.key == nil {
		return false, cfg.NeedKey("replacing the installation key")
	}
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return false, err
	}
	defer func() { _ = db.Close() }()
	if err := db.Check(ctx); err != nil {
		return false, withFix(err)
	}
	stored, err := db.Store.KeyCheck(ctx, nil)
	if err != nil {
		return false, err
	}
	if stored != nil && subtle.ConstantTimeCompare(stored, install.check) == 1 {
		return false, nil
	}
	// An instance says every few seconds that it is alive. One that was killed counts
	// for as long as the others would wait for it.
	running, err := db.Store.ReplaceKeyCheck(ctx, install.check, natsbus.Alive)
	if err != nil {
		return false, err
	}
	if running > 0 {
		return false, &Error{Code: CodeUnavailable, Message: fmt.Sprintf("%v: %d were alive within the last %s, and all of them have the old key", ErrInstancesRun, running, natsbus.Alive),
			Fix: "stop every instance, wait until that time has passed, and run this again; then start them with the new key"}
	}
	return true, nil
}
