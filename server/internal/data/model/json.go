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
	// growth is how many bytes the numbers of a value may take for each byte of it,
	// next to the room for one number of maxWhole digits. Postgres stores a number
	// with all its digits, so that "1e1000" takes a thousand bytes when it is read.
	growth = 4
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
// too large or too precise to store, or take too much room together once their
// exponents are written out.
func CheckJSON(b []byte) error {
	if !json.Valid(b) {
		return fmt.Errorf("%w: a value is not valid JSON", ErrInvalid)
	}
	if err := CheckText(string(b)); err != nil {
		return err
	}
	room := growth*len(b) + maxWhole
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
			digits, ok := stored(string(b[i : i+n]))
			if !ok {
				return fmt.Errorf("%w: a number is out of range", ErrInvalid)
			}
			if room -= digits; room < 0 {
				return fmt.Errorf("%w: the numbers of a value are too long once their exponents are written out; send such numbers as text", ErrInvalid)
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

// stored returns how many digits Postgres stores of a JSON number, and whether it
// can store it.
func stored(number string) (digits int, ok bool) {
	written := strings.TrimPrefix(number, "-")
	exp := 0
	if i := strings.IndexAny(written, "eE"); i >= 0 {
		var err error
		if exp, err = strconv.Atoi(written[i+1:]); err != nil || exp > math.MaxInt32/2 || exp < -math.MaxInt32/2 {
			return 0, false
		}
		written = written[:i]
	}
	whole, fraction, _ := strings.Cut(written, ".")
	after := max(len(fraction)-exp, 0)
	all := whole + fraction
	leading := len(all) - len(strings.TrimLeft(all, "0"))
	before := 1 // a zero
	if leading < len(all) {
		before = max(len(whole)-leading+exp, 1)
	}
	return before + after, after <= maxFraction && before <= maxWhole
}
