package bus

import (
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"

	"golang.org/x/crypto/chacha20poly1305"
)

// Keys are what a bus outside the database needs of the key of the installation.
// Every instance on one database makes the same ones, and nobody else can.
//
// Whatever carries the messages sees none of their content, and no name: a message
// is sealed, and a label is a keyed hash. So the carrier can be any network, and a
// program that got onto it learns how many messages there are and how big, and can
// send some of its own, which are dropped.
type Keys struct {
	seal   cipher.AEAD
	labels []byte
	// Join is what a carrier asks of another instance before it takes it in.
	Join Join
}

// Join is how the instances of one installation know each other on a carrier.
type Join struct {
	// Name is the same for all instances of the installation, and says nothing
	// about it.
	Name string
	// Secret is known to them only. It is not the key that seals messages, so a
	// carrier that gives it away gives away no content.
	Secret string
}

// What each key is for. A change to how one is used takes another name here, so
// that no key ever serves two purposes.
const (
	forSeal   = "botcore bus: seal messages, 1"
	forLabels = "botcore bus: hash labels, 1"
	forJoin   = "botcore bus: join the carrier, 1"
	forName   = "botcore bus: name the carrier, 1"
)

// NewKeys derives the keys from the key of the installation.
func NewKeys(installation []byte) (*Keys, error) {
	if len(installation) < 32 {
		return nil, errors.New("the key of the installation is shorter than 32 bytes")
	}
	derive := func(purpose string, n int) ([]byte, error) {
		return hkdf.Key(sha256.New, installation, nil, purpose, n)
	}
	seal, err := derive(forSeal, chacha20poly1305.KeySize)
	if err != nil {
		return nil, err
	}
	k := &Keys{}
	if k.seal, err = chacha20poly1305.NewX(seal); err != nil {
		return nil, err
	}
	if k.labels, err = derive(forLabels, 32); err != nil {
		return nil, err
	}
	join, err := derive(forJoin, 32)
	if err != nil {
		return nil, err
	}
	name, err := derive(forName, 8)
	if err != nil {
		return nil, err
	}
	k.Join = Join{Name: "botcore-" + hex.EncodeToString(name), Secret: base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(join)}
	return k, nil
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

// The first bytes of a sealed message. They are not secret, and the seal covers
// them, so a message of one kind can't pass as one of another.
const (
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
