package model

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base32"
	"strings"
	"sync"
)

// A NameKind is a kind of names that have identifiers.
type NameKind string

const (
	// NameTenant is the first tier of scopes.
	NameTenant  NameKind = "tenant"
	NameRuntime NameKind = "runtime"
)

// KnownName is the name of a tenant or a runtime that a thread had, with its
// identifier.
type KnownName struct{ ID, Name string }

// NameIDs gives tenants, runtimes and runners the identifiers that stand for them where names
// must not be, such as in the labels of metrics and in spans. They say nothing to whoever doesn't
// have the installation's key. All instances on one database have the same ones.
//
// Those of tenants and runtimes are also stored with the names, so another way to make
// them needs a migration.
type NameIDs struct{ tenants, runtimes, runners known }

// idsUse is what makes the key of the identifiers another one than the installation's,
// which has uses of its own.
const idsUse = "botcore metric ids v1"

// idLength is in characters of base32: 60 bits, so that no two of a million names are
// likely to have one.
const idLength = 12

// NewNameIDs takes the key of the installation.
func NewNameIDs(installation []byte) *NameIDs {
	key := sum(installation, idsUse)
	return &NameIDs{tenants: known{key: key, kind: NameTenant, prefix: "t_"}, runtimes: known{key: key, kind: NameRuntime, prefix: "r_"},
		runners: known{key: key, kind: "runner", prefix: "rn_"}}
}

// Tenant is the identifier of the tenant with this name.
func (i *NameIDs) Tenant(name string) string { return i.tenants.id(name) }

// Runtime is the identifier of the runtime with this name.
func (i *NameIDs) Runtime(name string) string { return i.runtimes.id(name) }

// Runner is the identifier of the runner that owns threads under this name.
func (i *NameIDs) Runner(name string) string { return i.runners.id(name) }

// Of is the identifier of a name of this kind.
func (i *NameIDs) Of(kind NameKind, name string) string {
	if kind == NameTenant {
		return i.Tenant(name)
	}
	return i.Runtime(name)
}

func sum(key []byte, text string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(text))
	return h.Sum(nil)
}

// mostKnown is how many names of a kind are remembered. The others are worked out
// each time.
const mostKnown = 10000

// known has the identifiers of one kind that were asked for.
type known struct {
	key    []byte
	kind   NameKind
	prefix string
	mu     sync.RWMutex
	ids    map[string]string
}

func (k *known) id(name string) string {
	k.mu.RLock()
	id, ok := k.ids[name]
	k.mu.RUnlock()
	if ok {
		return id
	}
	hash := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum(k.key, string(k.kind)+"\x00"+name))
	id = k.prefix + strings.ToLower(hash[:idLength])
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.ids == nil {
		k.ids = map[string]string{}
	}
	if len(k.ids) < mostKnown {
		k.ids[strings.Clone(name)] = id // name can be a piece of a whole request
	}
	return id
}
