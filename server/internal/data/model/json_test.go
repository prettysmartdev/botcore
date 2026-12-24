package model_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// The store suite checks the same limits against the databases.
func TestCheckJSON(t *testing.T) {
	for _, ok := range []string{`{"a":[1,-2.5e3,true,null,"x\\u0000 \" 1e999999"]}`, `"\ud83d\ude00"`, `"\\"`, `1e131071`, `0.01e131073`,
		`0e400000`, `1e-16383`, `-1.5E-16382`, `[0,0]`, " 7 "} {
		if err := model.CheckJSON([]byte(ok)); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{``, `{`, `01`, `"\u0000"`, `"\ud83d"`, `"\ud83d\u0041"`, `"\ude00"`, "\"\xff\"", `1e131072`, `12e131071`,
		`[1,1e400000]`, `{"a":-1e-16384}`, `1.5e-16383`, `0.0e-16383`, `0e2000000000`, `1e99999999999999999999`,
		strings.Repeat("1", 131073), "1." + strings.Repeat("0", 16384)} {
		if err := model.CheckJSON([]byte(bad)); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("%.40s: %v; want ErrInvalid", bad, err)
		}
	}
}
