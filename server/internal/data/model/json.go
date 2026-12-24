package model

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// What a store can hold is what Postgres can: text and jsonb as it has them.
// Every store checks with the functions here, so that a value which works on
// one database works on all.

const (
	// maxWhole and maxFraction are the most digits that Postgres keeps before
	// and after the decimal point of a number in JSON.
	maxWhole    = 131072
	maxFraction = 16383
)

// CheckText refuses, with ErrInvalid, bytes that are not text or that have a
// zero byte.
func CheckText(s string) error {
	if strings.IndexByte(s, 0) >= 0 || !utf8.ValidString(s) {
		return fmt.Errorf("%w: a value contains a zero byte or text that is not UTF-8", ErrInvalid)
	}
	return nil
}

// CheckJSON refuses, with ErrInvalid, what is not JSON, strings in it that are
// not text (with a zero byte or half a surrogate pair), and numbers that are
// too large or too precise to store.
func CheckJSON(b []byte) error {
	if !json.Valid(b) {
		return fmt.Errorf("%w: a value is not valid JSON", ErrInvalid)
	}
	if err := CheckText(string(b)); err != nil {
		return err
	}
	for i := 0; i < len(b); {
		switch c := b[i]; {
		case c == '"':
			n, err := checkString(b[i:])
			if err != nil {
				return err
			}
			i += n
		case c == '-' || c >= '0' && c <= '9':
			n := 1
			for i+n < len(b) && strings.IndexByte("0123456789+-.eE", b[i+n]) >= 0 {
				n++
			}
			if !storable(string(b[i : i+n])) {
				return fmt.Errorf("%w: a number is out of range", ErrInvalid)
			}
			i += n
		default:
			i++
		}
	}
	return nil
}

// checkString checks the escapes of the JSON string that b starts with, and
// returns its length.
func checkString(b []byte) (int, error) {
	unit := func(i int) uint64 {
		if b[i] != '\\' || b[i+1] != 'u' { // a string never ends with a backslash
			return 0
		}
		u, _ := strconv.ParseUint(string(b[i+2:i+6]), 16, 16)
		return u
	}
	i := 1
	for ; b[i] != '"'; i++ {
		if b[i] != '\\' {
			continue
		}
		if b[i+1] != 'u' {
			i++
			continue
		}
		u := unit(i)
		i += 5
		high, low := u >= 0xd800 && u < 0xdc00, u >= 0xdc00 && u < 0xe000
		if high {
			if next := unit(i + 1); next >= 0xdc00 && next < 0xe000 {
				i += 6
				continue
			}
		}
		if u == 0 || high || low {
			return 0, fmt.Errorf("%w: a value contains a zero byte or text that is not UTF-8", ErrInvalid)
		}
	}
	return i + 1, nil
}

// storable reports whether Postgres can store a JSON number.
func storable(number string) bool {
	digits := strings.TrimPrefix(number, "-")
	exp := 0
	if i := strings.IndexAny(digits, "eE"); i >= 0 {
		var err error
		if exp, err = strconv.Atoi(digits[i+1:]); err != nil || exp > math.MaxInt32/2 || exp < -math.MaxInt32/2 {
			return false
		}
		digits = digits[:i]
	}
	whole, fraction, _ := strings.Cut(digits, ".")
	if len(fraction)-exp > maxFraction {
		return false
	}
	all := whole + fraction
	leading := len(all) - len(strings.TrimLeft(all, "0"))
	return leading == len(all) || len(whole)-leading+exp <= maxWhole
}
