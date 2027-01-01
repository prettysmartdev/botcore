package model

import (
	"crypto/sha256"
	"encoding/hex"
)

// A NameKind is a kind of names that have identifiers.
type NameKind string

const (
	// NameTenant is the first tier of scopes.
	NameTenant  NameKind = "tenant"
	NameRuntime NameKind = "runtime"
)

// KnownName is the name of a tenant or a runtime, with the identifier that stands for it
// where names must not be, such as in the labels of metrics and in spans.
type KnownName struct{ ID, Name string }

// RunnerID is the identifier of the runner that owns threads under this name. The name has
// the random id of the process, and the id of its token if it has one, so nobody can work
// it out from the identifier by trying names.
func RunnerID(owner string) string {
	sum := sha256.Sum256([]byte("botcore runner\x00" + owner))
	return "rn_" + hex.EncodeToString(sum[:8])
}
