// Package installation has the key of a botcore installation, for programs that embed
// botcore or work beside it.
//
// Every installation has one key. The person who installs botcore makes it, with
// "botcore init" or "botcore key create", and gives the same one to every instance, from
// outside the database. A program that embeds botcore passes it in server.Options.
package installation

import (
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Key is the key of an installation. The zero value is no key. Printing one shows a
// placeholder and never the key.
type Key struct{ k instkey.Key }

// NewKey makes a key from the system's random numbers. Keep what Reveal returns in a
// safe place: botcore stores it nowhere.
func NewKey() Key { return Key{instkey.New()} }

// ParseKey reads the text of a key, as "botcore key create" prints it. It takes no
// other text: a password can't be a key. The error says what is wrong, without any part
// of the text.
func ParseKey(text string) (Key, error) {
	k, err := instkey.Parse(text)
	return Key{k}, err
}

// IsZero reports whether there is no key.
func (k Key) IsZero() bool { return k.k.IsZero() }

// String is a placeholder.
func (k Key) String() string { return k.k.String() }

// GoString is the same placeholder.
func (k Key) GoString() string { return k.k.String() }

// Format prints the placeholder for every verb: without it, one for numbers would print
// the bytes.
func (k Key) Format(f fmt.State, verb rune) { k.k.Format(f, verb) }

// Reveal is the text of the key, for the program that made it to store.
func (k Key) Reveal() string { return k.k.Reveal() }

// RuntimeID is the identifier that the metrics and the traces of the installation have
// for the runtime with this name. A runtime needs no thread for that.
func (k Key) RuntimeID(name string) string { return model.NewNameIDs(k.k.IDs()).Runtime(name) }
