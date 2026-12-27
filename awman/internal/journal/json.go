package journal

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// This file reads JSON without losing its bytes. encoding/json is not strict
// enough for a journal: it takes "KEY" for "key", lets the last of two fields
// with one name win, and turns text that isn't Unicode into something else, so
// two inputs that differ could be taken for one.

// maxDepth is how deep a body may nest.
const maxDepth = 512

// What a body may be made of. Values that take a few bytes in a body cost far more
// time and memory to read than their bytes, so there is a limit beside that of the
// size. A conversation of aw's has about one value for each 20 bytes, and a body of
// 8 MiB with nothing but short tool calls has half of these.
const (
	maxValues = 1_000_000
	// maxFields is for the objects in what is compared by its value: a call's
	// arguments, params and meta. All their fields are in memory at once. A model
	// writes the arguments, and would need hours for this many.
	maxFields = 100_000
)

// Hash is a SHA-256.
type Hash [sha256.Size]byte

// String is the hash as the protocol writes it, in lowercase hex.
func (h Hash) String() string { return hex.EncodeToString(h[:]) }

// ParseHash reads a hash in lowercase hex.
func ParseHash(text string) (Hash, bool) {
	var h Hash
	if len(text) != 2*len(h) || strings.ToLower(text) != text {
		return Hash{}, false
	}
	if _, err := hex.Decode(h[:], []byte(text)); err != nil {
		return Hash{}, false
	}
	return h, true
}

// reader goes over JSON text once, from its start to its end.
type reader struct {
	data  []byte
	at    int
	depth int
	// values counts the items of arrays and the fields of objects, and fields
	// those that hash keeps.
	values, fields int
	// strict refuses what is well formed and has no value: a number that is
	// too large, and half of a surrogate pair. It could not be compared with
	// what a rerun sends.
	strict bool
}

func (r *reader) fail(format string, args ...any) error {
	return fmt.Errorf("%s at byte %d", fmt.Sprintf(format, args...), r.at)
}

func (r *reader) space() {
	for r.at < len(r.data) {
		switch r.data[r.at] {
		case ' ', '\t', '\n', '\r':
			r.at++
		default:
			return
		}
	}
}

// next is the byte that comes, or 0 at the end.
func (r *reader) next() byte {
	if r.at < len(r.data) {
		return r.data[r.at]
	}
	return 0
}

// end says whether nothing but white space is left.
func (r *reader) end() error {
	if r.space(); r.at < len(r.data) {
		return r.fail("something comes after the value")
	}
	return nil
}

// value goes over one value and returns its bytes, without the white space
// around it.
func (r *reader) value() ([]byte, error) {
	r.space()
	start := r.at
	var err error
	switch c := r.next(); {
	case c == '{':
		err = r.object(nil)
	case c == '[':
		err = r.array(nil)
	case c == '"':
		_, err = r.str()
	case c == '-' || c >= '0' && c <= '9':
		_, err = r.number()
	default:
		err = r.word()
	}
	if err != nil {
		return nil, err
	}
	return r.data[start:r.at:r.at], nil
}

func (r *reader) word() error {
	for _, word := range []string{"null", "true", "false"} {
		if bytes.HasPrefix(r.data[r.at:], []byte(word)) {
			r.at += len(word)
			return nil
		}
	}
	return r.fail("there is no value")
}

// object goes over an object. member, which may be nil, is called with the
// reader before the value of each field, and has to go over that value.
func (r *reader) object(member func(name []byte) error) error {
	return r.list('{', '}', func() error {
		if r.next() != '"' {
			return r.fail("a field has no name")
		}
		name, err := r.str()
		if err != nil {
			return err
		}
		if r.space(); r.next() != ':' {
			return r.fail("a field has no value")
		}
		r.at++
		r.space()
		if member != nil {
			return member(name)
		}
		_, err = r.value()
		return err
	})
}

// array goes over an array. item is like member of object.
func (r *reader) array(item func() error) error {
	return r.list('[', ']', func() error {
		if item != nil {
			return item()
		}
		_, err := r.value()
		return err
	})
}

func (r *reader) list(open, end byte, item func() error) error {
	if r.space(); r.next() != open {
		return r.fail("there is no %q", open)
	}
	if r.depth++; r.depth > maxDepth {
		return r.fail("it nests too deep")
	}
	defer func() { r.depth-- }()
	r.at++
	if r.space(); r.next() == end {
		r.at++
		return nil
	}
	for {
		if r.values++; r.values > maxValues {
			return r.fail("it has more than %d values", maxValues)
		}
		r.space()
		if err := item(); err != nil {
			return err
		}
		r.space()
		switch r.next() {
		case ',':
			r.at++
		case end:
			r.at++
			return nil
		default:
			return r.fail("there is no %q", end)
		}
	}
}

// str goes over a string and returns it with its quotes.
func (r *reader) str() ([]byte, error) {
	start := r.at
	r.at++
	for r.at < len(r.data) {
		switch c := r.data[r.at]; {
		case c == '"':
			r.at++
			return r.data[start:r.at], nil
		case c < ' ':
			return nil, r.fail("a string has a control character")
		case c != '\\':
			r.at++
		default:
			if err := r.escape(); err != nil {
				return nil, err
			}
		}
	}
	return nil, r.fail("a string has no end")
}

func (r *reader) escape() error {
	r.at++
	c := r.next()
	if c == 0 || !strings.ContainsRune(`"\/bfnrtu`, rune(c)) {
		return r.fail("a string has an unknown escape")
	}
	r.at++
	if c != 'u' {
		return nil
	}
	unit, err := r.hex()
	if err != nil || !r.strict || unit < 0xd800 || unit > 0xdfff {
		return err
	}
	if unit < 0xdc00 && bytes.HasPrefix(r.data[r.at:], []byte(`\u`)) {
		r.at += 2
		low, err := r.hex()
		if err != nil {
			return err
		}
		if low >= 0xdc00 && low <= 0xdfff {
			return nil
		}
	}
	return r.fail("a string has half of a character")
}

func (r *reader) hex() (uint64, error) {
	if len(r.data)-r.at < 4 {
		return 0, r.fail("a string has an unknown escape")
	}
	var unit uint64
	for _, c := range r.data[r.at : r.at+4] {
		digit := bytes.IndexByte([]byte("0123456789abcdef"), c|0x20)
		if digit < 0 || c < '0' {
			return 0, r.fail("a string has an unknown escape")
		}
		unit = unit<<4 | uint64(digit)
	}
	r.at += 4
	return unit, nil
}

func (r *reader) number() ([]byte, error) {
	start := r.at
	if r.next() == '-' {
		r.at++
	}
	digits := func() bool {
		from := r.at
		for c := r.next(); c >= '0' && c <= '9'; c = r.next() {
			r.at++
		}
		return r.at > from
	}
	if r.next() == '0' {
		r.at++
	} else if !digits() {
		return nil, r.fail("a number has no digits")
	}
	if r.next() == '.' {
		if r.at++; !digits() {
			return nil, r.fail("a number has no digits")
		}
	}
	if r.next()|0x20 == 'e' {
		r.at++
		if c := r.next(); c == '+' || c == '-' {
			r.at++
		}
		if !digits() {
			return nil, r.fail("a number has no digits")
		}
	}
	text := r.data[start:r.at]
	if r.strict {
		if _, err := strconv.ParseFloat(string(text), 64); err != nil {
			return nil, r.fail("a number is out of range")
		}
	}
	return text, nil
}

// whole goes over data, which has to be one value and nothing else, and
// returns the bytes of the value.
func whole(data []byte, strict bool) ([]byte, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("it is not UTF-8")
	}
	r := &reader{data: data, strict: strict}
	value, err := r.value()
	if err != nil {
		return nil, err
	}
	return value, r.end()
}

// unquote is the text of a string that a reader has gone over.
func unquote(quoted []byte) string {
	if inner := quoted[1 : len(quoted)-1]; !bytes.Contains(inner, []byte(`\`)) {
		return string(inner)
	}
	var text string
	// It cannot fail on what the reader has let through.
	_ = json.Unmarshal(quoted, &text)
	return text
}

// fields are the values of the fields of an object that the protocol knows, as
// they stand there. One that isn't there, or is null, is nil.
type fields map[string][]byte

// readFields finds the fields with these names in the object raw. Names have to
// match exactly. A known field that comes twice is an error, because two
// readers could each go by another one of them. All other fields are ignored.
func readFields(raw []byte, names ...string) (fields, error) {
	r := &reader{data: raw}
	found := make(fields, len(names))
	seen := make(map[string]bool, len(names))
	err := r.object(func(quoted []byte) error {
		name := unquote(quoted)
		value, err := r.value()
		if err != nil || !slices.Contains(names, name) {
			return err
		}
		if seen[name] {
			return fmt.Errorf("it has the field `%s` twice", name)
		}
		if seen[name] = true; string(value) != "null" {
			found[name] = value
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return found, r.end()
}

// need is the value of a field that has to be there.
func (f fields) need(name string) ([]byte, error) {
	if f[name] == nil {
		return nil, fmt.Errorf("it has no `%s`", name)
	}
	return f[name], nil
}

// text is the value of a field that is a string.
func (f fields) text(name string) (string, error) {
	raw, err := f.need(name)
	if err != nil {
		return "", err
	}
	if _, err := whole(raw, true); err != nil || raw[0] != '"' {
		return "", fmt.Errorf("its `%s` is not a string", name)
	}
	return unquote(raw), nil
}

// items calls item for each value in an array.
func items(raw []byte, item func(value []byte) error) error {
	r := &reader{data: raw}
	err := r.array(func() error {
		value, err := r.value()
		if err != nil {
			return err
		}
		return item(value)
	})
	if err != nil {
		return err
	}
	return r.end()
}

// valueHash is a hash that two JSON texts share only if they have the same
// value: the order of an object's fields, white space and how a string is
// escaped don't count.
//
// Where it isn't clear whether two values are the same, they are not: 1 and 1.0
// are two, since a tool may tell them apart, and so are an object with a field
// twice and the one with only the last of them. raw has to be something that
// whole has let through as strict.
func valueHash(raw []byte) (Hash, error) {
	r := &reader{data: raw}
	h, err := r.hash()
	if err != nil {
		return Hash{}, err
	}
	return h, r.end()
}

func (r *reader) hash() (Hash, error) {
	r.space()
	sum := func(kind string, text []byte) Hash {
		return sha256.Sum256(append([]byte(kind), text...))
	}
	switch c := r.next(); {
	case c == '{':
		type member struct {
			name  string
			value Hash
		}
		var members []member
		err := r.object(func(quoted []byte) error {
			if r.fields++; r.fields > maxFields {
				return r.fail("it has more than %d fields", maxFields)
			}
			value, err := r.hash()
			members = append(members, member{unquote(quoted), value})
			return err
		})
		if err != nil {
			return Hash{}, err
		}
		slices.SortStableFunc(members, func(a, b member) int { return strings.Compare(a.name, b.name) })
		h := sha256.New()
		h.Write([]byte("object "))
		for _, m := range members {
			name := sha256.Sum256([]byte(m.name))
			h.Write(name[:])
			h.Write(m.value[:])
		}
		return Hash(h.Sum(nil)), nil
	case c == '[':
		h := sha256.New()
		h.Write([]byte("array "))
		err := r.array(func() error {
			item, err := r.hash()
			h.Write(item[:])
			return err
		})
		return Hash(h.Sum(nil)), err
	case c == '"':
		quoted, err := r.str()
		if err != nil {
			return Hash{}, err
		}
		return sum("string ", []byte(unquote(quoted))), nil
	case c == '-' || c >= '0' && c <= '9':
		text, err := r.number()
		if err != nil {
			return Hash{}, err
		}
		return sum("number ", []byte(plain(string(text)))), nil
	default:
		word, err := r.value()
		if err != nil {
			return Hash{}, err
		}
		return sum("word ", word), nil
	}
}

// plain writes a number so that 1.10, 1.1 and 11e-1 are the same, down to the
// last digit. An integer stays as it is.
func plain(number string) string {
	if !strings.ContainsAny(number, ".eE") {
		return number
	}
	sign := ""
	if number[0] == '-' {
		sign, number = "-", number[1:]
	}
	digits, exponent := number, new(big.Int)
	if at := strings.IndexAny(number, "eE"); at >= 0 {
		digits = number[:at]
		// The digits of an exponent could be most of a body, and big.Int takes
		// long over that many.
		if len(number)-at > 100 {
			return sign + number
		}
		exponent.SetString(strings.TrimPrefix(number[at+1:], "+"), 10)
	}
	before, after, _ := strings.Cut(digits, ".")
	digits = strings.TrimLeft(before+after, "0")
	short := strings.TrimRight(digits, "0")
	if short == "" {
		return sign + "0e"
	}
	exponent.Add(exponent, big.NewInt(int64(len(digits)-len(short)-len(after))))
	return sign + short + "e" + exponent.String()
}

// count reads a number of messages.
func count(raw []byte) (int, bool) {
	n, err := strconv.ParseUint(string(raw), 10, 64)
	if err != nil || n > math.MaxInt {
		return 0, false
	}
	return int(n), true
}

// Chain is the name of the messages that before names, followed by message,
// over its bytes as they are. The name of no messages is 32 zero bytes.
func Chain(before Hash, message []byte) Hash {
	one := sha256.Sum256(message)
	return sha256.Sum256(append(before[:], one[:]...))
}
