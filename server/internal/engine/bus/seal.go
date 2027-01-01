package bus

import (
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// Keys are what a bus outside the database needs of the key of the installation.
// Every instance on one database makes the same ones, and nobody else can.
//
// A carrier sees no name: a label is a keyed hash, sealed or not. And it sees none of
// the content of a message that is sealed, which each one is unless the carrier is
// Private. So the carrier can be any network, and a program that got onto it learns how
// many messages there are and how big, and can send some of its own, which are dropped.
type Keys struct {
	seal   cipher.AEAD
	labels []byte
}

// NewKeys takes the keys that are derived from the key of the installation, each for
// its one purpose here: instkey makes them.
func NewKeys(from instkey.Bus) (*Keys, error) {
	if len(from.Labels) < 32 {
		return nil, errors.New("the keys of the bus are not those that the key of the installation makes")
	}
	seal, err := instkey.NewAEAD(from.Seal)
	if err != nil {
		return nil, fmt.Errorf("the key that seals the messages of the bus: %w", err)
	}
	return &Keys{seal: seal, labels: from.Labels}, nil
}

// Label is the name of a tenant or of the root of a tree, as a carrier sees it.
type Label [16]byte

// String is the form for a carrier that names things with text.
func (l Label) String() string { return hex.EncodeToString(l[:]) }

// Of says what a label names.
type Of byte

const (
	// OfTenant: all text of a tenant.
	OfTenant Of = 't'
	// OfRoot: the text of one tree of threads.
	OfRoot Of = 'r'
)

// Label hashes a name. The two kinds never give the same label.
func (k *Keys) Label(of Of, name string) Label {
	h := hmac.New(sha256.New, k.labels)
	h.Write([]byte{byte(of)})
	h.Write([]byte(name))
	var l Label
	copy(l[:], h.Sum(nil))
	return l
}

// The first bytes of a message. They are not secret, and the seal covers them, so a
// message of one kind can't pass as one of another.
const (
	notSealed   = 0
	sealVersion = 1
	sealedWake  = 'w'
	sealedText  = 't'
	sealHead    = 2
)

var (
	// errStranger is for a message that no instance of this installation made, or
	// that was changed on the way.
	errStranger = errors.New("the message is not from an instance of this installation")
	// errUnreadable is for one that an instance made in a form that this version
	// doesn't know.
	errUnreadable = errors.New("the message has a form that this version of botcore doesn't know")
)

// plain returns the message for a Private carrier.
func plain(kind byte, content []byte) []byte {
	return append([]byte{notSealed, kind}, content...)
}

// openPlain returns what a message of this kind holds that nobody sealed.
func openPlain(kind byte, msg []byte) ([]byte, error) {
	if len(msg) < sealHead || msg[1] != kind {
		return nil, errStranger
	}
	return msg[sealHead:], nil
}

// sealed returns the message for the carrier.
func (k *Keys) sealed(kind byte, plain []byte) []byte {
	n := k.seal.NonceSize()
	out := make([]byte, sealHead+n, sealHead+n+len(plain)+k.seal.Overhead())
	out[0], out[1] = sealVersion, kind
	// 24 random bytes, so that two messages never share one in any number that
	// instances can send.
	if _, err := rand.Read(out[sealHead:]); err != nil {
		panic(fmt.Sprintf("bus: no random bytes: %v", err)) // which crypto/rand doesn't let happen
	}
	return k.seal.Seal(out, out[sealHead:], plain, out[:sealHead])
}

// open returns what a message of this kind holds, if an instance of this
// installation sealed it.
func (k *Keys) open(kind byte, msg []byte) ([]byte, error) {
	n := k.seal.NonceSize()
	if len(msg) < sealHead+n+k.seal.Overhead() || msg[1] != kind {
		return nil, errStranger
	}
	plain, err := k.seal.Open(nil, msg[sealHead:sealHead+n], msg[sealHead+n:], msg[:sealHead])
	if err != nil {
		return nil, errStranger
	}
	if msg[0] != sealVersion {
		return nil, errUnreadable
	}
	return plain, nil
}
