package wire

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// CheckURL refuses what can't be botcore's base URL. No retry heals that, so it
// is an error at once.
func CheckURL(raw string) error {
	u, err := url.Parse(raw)
	if err == nil && u.Port() != "" {
		_, err = strconv.ParseUint(u.Port(), 10, 16)
	}
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" ||
		strings.ContainsAny(raw, "?# \\") {
		return &core.Error{Code: core.CodeInvalid,
			Message: fmt.Sprintf("%q is not a URL of botcore; it has to be like http://localhost:8080", raw)}
	}
	return nil
}
