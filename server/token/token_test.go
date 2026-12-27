package token_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/token"
)

func TestToken(t *testing.T) {
	id, tok := token.New()
	if !regexp.MustCompile(`^bct_[a-z2-7]{12}_[A-Z2-7]{26}$`).MatchString(tok) || !strings.HasPrefix(tok, "bct_"+id+"_") {
		t.Errorf("made %q with the id %q", tok, id)
	}
	if got, ok := token.ID(tok); !ok || got != id {
		t.Errorf("the id of %q is %q, %v", tok, got, ok)
	}
	if _, other := token.New(); other == tok {
		t.Error("two tokens are the same")
	}
	if err := token.CheckHash(token.Hash(tok)); err != nil {
		t.Error(err)
	}
	// Whoever makes tokens in another language can check itself with this.
	const known = "bct_abcdefgh2345_ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	if got := token.Hash(known); got != "f852aa581fc380f8bb52d2f3a17b4cf0ddd8a80d9d65acc3a2c762f1632c16f7" {
		t.Errorf("the hash is %s", got)
	}
}

func TestWrong(t *testing.T) {
	for _, tok := range []string{"", "bct_", "bct_abcdefgh2345", "bct_abcdefgh2345_", "xyz_abcdefgh2345_A", "abcdefgh2345_A",
		"bct_abcdefgh234_A", "bct_ABCDEFGH2345_A", "bct_abcde-gh2345_A"} {
		if id, ok := token.ID(tok); ok || id != "" {
			t.Errorf("%q has the id %q", tok, id)
		}
	}
	good := token.Hash("x")
	for _, hash := range []string{"", good[1:], good + "0", strings.ToUpper(good), "g" + good[1:], good[:30] + " " + good[31:]} {
		if err := token.CheckHash(hash); err == nil {
			t.Errorf("%q is taken for a hash", hash)
		} else if hash != "" && strings.Contains(err.Error(), hash) {
			t.Errorf("the error repeats %q", hash)
		}
	}
}
