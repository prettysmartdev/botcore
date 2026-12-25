package wire

import (
	"fmt"
	"net/netip"
	"regexp"
	"strconv"
	"strings"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// The rule is written out, because the URL parsers of Go and of JavaScript don't
// agree on odd ones. The SDK for TypeScript has the same expressions.
var (
	baseURL = regexp.MustCompile(`^(?i:https?)://(?:[A-Za-z0-9._~!$&'()*+,;=:%-]*@)?(?:([A-Za-z0-9._-]+)|\[([0-9A-Fa-f:.]+)\])(?::([0-9]*))?(?:/[!-~]*)?$`)
	// numeric is a host that a browser and Node read as an IPv4 address.
	numeric = regexp.MustCompile(`^(?:.*\.)?(?:[0-9]+|0[xX][0-9A-Fa-f]*)\.?$`)
	escape  = regexp.MustCompile(`%[0-9A-Fa-f]{2}`)
)

// CheckURL refuses what can't be botcore's base URL. No retry heals that, so it
// is an error at once.
func CheckURL(raw string) error {
	if !isBaseURL(raw) {
		return &core.Error{Code: core.CodeInvalid,
			Message: fmt.Sprintf("%q is not a URL of botcore; it has to be like http://localhost:8080", raw)}
	}
	return nil
}

func isBaseURL(raw string) bool {
	m := baseURL.FindStringSubmatch(raw)
	if m == nil || strings.ContainsAny(raw, `?#\`) || strings.Contains(escape.ReplaceAllString(raw, ""), "%") {
		return false
	}
	host, ip6, port := m[1], m[2], m[3]
	if port != "" {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return false
		}
	}
	if ip6 == "" && !numeric.MatchString(host) {
		return true
	}
	ip, err := netip.ParseAddr(host + ip6)
	return err == nil && ip.Is4() == (ip6 == "")
}
