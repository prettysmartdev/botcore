// Package instkey has the key of the installation, and makes every other key from it.
//
// The person who installs botcore makes the key, and gives it to every instance from
// outside the database. Nothing outside this package sees its bytes: the rest of
// botcore gets keys that are derived from it, each for one purpose, and none of them
// leads to another or back to the key.
package instkey

import (
	"bytes"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"strings"
	"unique"
)

// Size is the length of the key in bytes.
const Size = 32

// The text of a key is Prefix, the version of the form, the key and a checksum:
//
//	bck_1_<52 characters>_<8 characters>
//
// The characters are those of base32, A to Z and 2 to 7. The prefix lets a scanner of
// secrets find one that leaked, and the checksum tells a key that was cut off or
// mistyped from another installation's.
const (
	Prefix      = "bck_"
	formVersion = "1"
	keyChars    = 52
	sumBytes    = 5
	sumChars    = 8
	sumUse      = "botcore installation key: checksum of the text, 1"
)

// The settings that give an instance its key.
const (
	Env     = "BOTCORE_INSTALLATION_KEY"
	EnvFile = "BOTCORE_INSTALLATION_KEY_FILE"
)

// HowToMake is what an error says to somebody who has no key.
const HowToMake = "make one with \"botcore init\", or \"botcore key create\" in a script, and give every instance of the installation the same one in " + EnvFile + " or " + Env

var enc = base32.StdEncoding.WithPadding(base32.NoPadding)

// Key is the key of an installation. The zero value is no key.
//
// The bytes are behind a handle. fmt doesn't call the methods below for a field that isn't
// exported, and prints what is in it: then that is an address and not the key. Two equal
// keys have the same handle, so == works.
type Key struct{ k unique.Handle[[Size]byte] }

func keyOf(k [Size]byte) Key { return Key{unique.Make(k)} }

// bytes is the key itself. There must be one.
func (k Key) bytes() []byte {
	b := k.k.Value()
	return b[:]
}

// New makes a key from the system's random numbers.
func New() Key {
	var k [Size]byte
	if _, err := rand.Read(k[:]); err != nil {
		panic(fmt.Sprintf("instkey: no random bytes: %v", err)) // which crypto/rand doesn't let happen
	}
	return keyOf(k)
}

// IsZero reports whether there is no key.
func (k Key) IsZero() bool { return k == Key{} }

// String is a placeholder, so that a key that is printed or logged by mistake isn't there.
func (k Key) String() string {
	if k.IsZero() {
		return "[no installation key]"
	}
	return "[installation key]"
}

// GoString is the same placeholder, for %#v.
func (k Key) GoString() string { return k.String() }

// Format prints the placeholder for every verb.
func (k Key) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(k.String())) }

// MarshalText is the same placeholder, so that no encoder writes a key.
func (k Key) MarshalText() ([]byte, error) { return []byte(k.String()), nil }

// Reveal is the text of the key, for the one who made it to store. Nothing else calls it.
func (k Key) Reveal() string {
	if k.IsZero() {
		return ""
	}
	return Prefix + formVersion + "_" + enc.EncodeToString(k.bytes()) + "_" + enc.EncodeToString(checksum(k.bytes()))
}

// Equal compares two keys in constant time.
func (k Key) Equal(o Key) bool {
	if k.IsZero() || o.IsZero() {
		return k.IsZero() && o.IsZero()
	}
	return subtle.ConstantTimeCompare(k.bytes(), o.bytes()) == 1
}

func checksum(key []byte) []byte {
	h := sha256.New()
	h.Write([]byte(sumUse))
	h.Write(key)
	return h.Sum(nil)[:sumBytes]
}

// What is wrong with a text that should be a key. None of the messages has a part of
// the text.
var (
	ErrEmpty     = errors.New("the installation key is empty")
	ErrForm      = errors.New("this is not an installation key: one begins with \"" + Prefix + "\" and is made by botcore, and a password or another secret can't be used in its place")
	ErrVersion   = errors.New("the installation key has a form that this version of botcore doesn't know: its version is not " + formVersion)
	ErrCutOff    = errors.New("the installation key is not whole: it has another length than a key has, so a part is missing or was added")
	ErrCharacter = errors.New("the installation key has a wrong character: its checksum doesn't match, so it was mistyped or changed")
)

// Parse reads the text of a key. Space around it, such as the end of a line in a file,
// doesn't count.
func Parse(text string) (Key, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return Key{}, ErrEmpty
	}
	rest, ok := strings.CutPrefix(text, Prefix)
	if !ok {
		return Key{}, ErrForm
	}
	version, rest, ok := strings.Cut(rest, "_")
	if !ok {
		return Key{}, ErrCutOff
	}
	if version != formVersion {
		for _, c := range version {
			if c < '0' || c > '9' {
				return Key{}, ErrForm
			}
		}
		if version == "" {
			return Key{}, ErrForm
		}
		return Key{}, ErrVersion
	}
	if len(rest) != keyChars+1+sumChars || rest[keyChars] != '_' {
		return Key{}, ErrCutOff
	}
	key, err := enc.DecodeString(rest[:keyChars])
	if err != nil || enc.EncodeToString(key) != rest[:keyChars] {
		return Key{}, ErrCharacter
	}
	sum, err := enc.DecodeString(rest[keyChars+1:])
	if err != nil || !bytes.Equal(sum, checksum(key)) {
		return Key{}, ErrCharacter
	}
	return keyOf([Size]byte(key)), nil
}

// keyLike finds a key of any version in a text, also one that is not whole.
var keyLike = regexp.MustCompile(Prefix + `[0-9]+_`)

// IsText reports whether a text has a key in it, right or wrong, and so must not be
// repeated in a message: somebody can set the key where the name of its file belongs.
func IsText(text string) bool { return keyLike.MatchString(text) }

// keyWhole finds a key of any version in a text with all that belongs to it.
var keyWhole = regexp.MustCompile(Prefix + `[0-9]+_[A-Za-z0-9_]*`)

// Hide puts a placeholder in the place of every key in a text, right or wrong. It is for
// messages that repeat what somebody has typed.
func Hide(text string) string { return keyWhole.ReplaceAllString(text, "[installation key]") }

// FromSettings reads the key that the settings name: the text itself, or a file that
// holds it. Both at once is an error, and so is neither.
func FromSettings(text, file string) (Key, error) {
	switch {
	case text != "" && file != "":
		return Key{}, errors.New(Env + " and " + EnvFile + " are both set: set one of them")
	case file != "":
		if IsText(file) { // the error of the system would repeat it
			return Key{}, fmt.Errorf("%s: this is an installation key and not the name of a file: a key goes into %s", EnvFile, Env)
		}
		b, err := os.ReadFile(file)
		if uid := os.Geteuid(); errors.Is(err, fs.ErrPermission) && uid >= 0 {
			// In a container that is seldom the user who made the file.
			return Key{}, fmt.Errorf("%s: read the file of the installation key: %w; botcore runs as the user %d here, who has to be able to read it", EnvFile, err, uid)
		}
		if err != nil {
			return Key{}, fmt.Errorf("%s: read the file of the installation key: %w", EnvFile, err)
		}
		k, err := Parse(string(b))
		if errors.Is(err, ErrEmpty) {
			return Key{}, fmt.Errorf("%s: the file %s is empty", EnvFile, file)
		}
		if err != nil {
			return Key{}, fmt.Errorf("%s: %w", EnvFile, err)
		}
		return k, nil
	case text != "":
		k, err := Parse(text)
		if err != nil {
			return Key{}, fmt.Errorf("%s: %w", Env, err)
		}
		return k, nil
	}
	return Key{}, ErrMissing
}

// ErrMissing is for an instance that was given no key.
var ErrMissing = errors.New("this botcore has no installation key: " + HowToMake)

// What each derived key is for. A change to how one is used takes another name here, so
// that no key ever serves two purposes. The tests have the first bytes of each for a
// fixed key, so that no change goes unnoticed.
const (
	forCheck     = "botcore: check value of the installation key, 1"
	forPages     = "botcore: seal page tokens, 1"
	forIDs       = "botcore: identifiers of tenants, runtimes and runners, 1"
	forSeal      = "botcore bus: seal messages, 1"
	forLabels    = "botcore bus: hash labels, 1"
	forJoin      = "botcore bus: join the carrier, 1"
	forName      = "botcore bus: name the carrier, 1"
	forAuthority = "botcore bus: certificate authority, 2"
)

// derive makes n bytes for one purpose, with HKDF-SHA256.
func (k Key) derive(purpose string, n int) []byte {
	if k.IsZero() {
		panic("instkey: a key is derived from no installation key")
	}
	out, err := hkdf.Key(sha256.New, k.bytes(), nil, purpose, n)
	if err != nil {
		panic(fmt.Sprintf("instkey: %v", err)) // only for a length that HKDF can't make
	}
	return out
}

// Check is the value that the database keeps in place of the key: every instance on a
// database must have the same one. The key can't be worked out from it.
func (k Key) Check() []byte { return k.derive(forCheck, 32) }

// Pages is the key that seals page tokens, for AES-256.
func (k Key) Pages() []byte { return k.derive(forPages, 32) }

// IDs is the key of the identifiers of tenants, runtimes and runners.
func (k Key) IDs() []byte { return k.derive(forIDs, 32) }

// Bus are the keys of a bus outside the database.
type Bus struct {
	// Seal is for XChaCha20-Poly1305, and Labels for HMAC-SHA256.
	Seal, Labels []byte
	// Join is the secret that an instance asks of another one, and Name what all of
	// them call their cluster. The name is no secret, and says nothing about the key.
	Join, Name []byte
}

// Bus derives the keys of the bus.
func (k Key) Bus() Bus {
	return Bus{Seal: k.derive(forSeal, 32), Labels: k.derive(forLabels, 32), Join: k.derive(forJoin, 32), Name: k.derive(forName, 8)}
}
