// Package token makes tokens in the form that botcore takes.
//
// A program that hands out tokens by itself, such as an operator in Kubernetes, makes
// one with New and keeps it where its runner or service finds it. botcore gets only the
// id and the hash, with "botcore token add". So whoever stores a token in the database
// never sees it.
//
// A token is "bct_", an id of 12 characters, "_" and a secret. The id is no secret: it
// is in lists and logs. The hash is SHA-256 of the whole token.
package token

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
)

const (
	prefix   = "bct_"
	idLength = 12
)

// New makes a token that nobody has.
func New() (id, token string) {
	id = strings.ToLower(rand.Text()[:idLength])
	return id, prefix + id + "_" + rand.Text()
}

// Hash is what botcore stores of a token: SHA-256 of all of it, in hex with lower-case
// letters.
func Hash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// ID finds the id in a token. It is false for what has not the form of a token.
func ID(token string) (string, bool) {
	rest, ok := strings.CutPrefix(token, prefix)
	id, secret, cut := strings.Cut(rest, "_")
	if !ok || !cut || secret == "" || CheckID(id) != nil {
		return "", false
	}
	return id, true
}

// CheckID refuses what can't be the id of a token. The error doesn't repeat it, because
// it may be a whole token by mistake.
func CheckID(id string) error {
	if len(id) != idLength || strings.Trim(id, "abcdefghijklmnopqrstuvwxyz0123456789") != "" {
		return errors.New("the id of a token has 12 characters, which are lower-case letters and digits")
	}
	return nil
}

// CheckHash refuses what Hash doesn't return. The error doesn't repeat it.
func CheckHash(hash string) error {
	if len(hash) != hex.EncodedLen(sha256.Size) || strings.Trim(hash, "0123456789abcdef") != "" {
		return errors.New("the hash of a token is SHA-256 of the whole token, as 64 hex digits with lower-case letters")
	}
	return nil
}
