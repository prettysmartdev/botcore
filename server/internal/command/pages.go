package command

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// pagePlace is where a list goes on. It can name a thread that the caller may not
// see, and where a list ends says how many follow it. So a page token is this,
// sealed with the key of the installation: the caller can neither read it nor choose
// a place. That is all the token is for. The caller's access is checked for each page.
type pagePlace struct {
	Of string `json:"of"` // the list, which must be the same for all pages
	// Key is bytes, which take the same room whatever is in them. In a string, JSON
	// writes some characters with six.
	Key []byte `json:"key,omitempty"`
	ID  string `json:"id,omitempty"`
}

// base is strict, so that one token is not two texts.
var base = base64.RawURLEncoding.Strict()

func (c *Commands) pageToken(ctx context.Context, p pagePlace) (string, *Error) {
	key, err := c.install.get(ctx)
	if err != nil {
		return "", c.fail(ctx, "make a page token", err)
	}
	raw, _ := json.Marshal(p) // strings and bytes only
	nonce := make([]byte, key.pages.NonceSize(), key.pages.NonceSize()+len(raw)+key.pages.Overhead())
	rand.Read(nonce) // it never fails
	return base.EncodeToString(key.pages.Seal(nonce, nonce, raw, nil)), nil
}

func (c *Commands) readPage(ctx context.Context, token, of string) (p pagePlace, _ *Error) {
	if token == "" {
		return p, nil
	}
	key, err := c.install.get(ctx)
	if err != nil {
		return p, c.fail(ctx, "read a page token", err)
	}
	sealed, err := base.DecodeString(token)
	if err != nil {
		return p, notAPage()
	}
	n := key.pages.NonceSize()
	if len(sealed) < n {
		return p, notAPage()
	}
	raw, err := key.pages.Open(nil, sealed[:n], sealed[n:], nil)
	if err != nil || json.Unmarshal(raw, &p) != nil || model.CheckText(string(p.Key)) != nil {
		return pagePlace{}, notAPage()
	}
	if p.Of != of {
		return pagePlace{}, &Error{Code: CodeInvalid, Message: "the page token is from a list with other filters or another grant",
			Fix: "send the filters of the first page with each page, or begin again without a page token"}
	}
	return p, nil
}

func notAPage() *Error {
	return &Error{Code: CodeInvalid, Message: "that is not a page token", Fix: "send next_page_token as it was returned, or none to begin"}
}

// listOf tells a list from one with other filters.
func listOf(parts ...any) string {
	raw, _ := json.Marshal(parts) // strings only
	sum := sha256.Sum256(raw)
	return base.EncodeToString(sum[:9])
}
