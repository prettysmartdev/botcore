package bff

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
)

// origins takes a scheme and a host with its port. A browser leaves the usual
// port out, so one that has it would never be the same.
var (
	origins   = regexp.MustCompile(`^[a-z][a-z0-9+.-]*://[^/?#@*\s]+$`)
	usualPort = regexp.MustCompile(`^(http://.*:80|https://.*:443)$`)
)

// allowed checks Config.AllowedOrigins, and returns it as a set.
func allowed(list []string) (map[string]bool, error) {
	set := map[string]bool{}
	for _, origin := range list {
		o := strings.ToLower(origin)
		if !origins.MatchString(o) || usualPort.MatchString(o) {
			return nil, fmt.Errorf("bff: Config.AllowedOrigins has %q; an origin is like https://app.example.com, without a path or the usual port", origin)
		}
		set[o] = true
	}
	return set, nil
}

// fromElsewhere reports whether a page of another site sent the request. It
// goes by what a browser says and no script can change: Sec-Fetch-Site and, from
// a browser that doesn't have it or on a page without TLS, Origin. A request with
// neither is not from a page of another site, because a browser sends Origin with
// every POST that comes from one.
func (h *Handler) fromElsewhere(r *http.Request) bool {
	origin := strings.ToLower(strings.Join(r.Header.Values("Origin"), ", "))
	if h.origins[origin] {
		return false
	}
	switch site := r.Header.Values("Sec-Fetch-Site"); {
	case len(site) > 0:
		s := strings.Join(site, ", ")
		return s != "same-origin" && s != "none"
	case origin == "":
		return false
	}
	_, host, _ := strings.Cut(origin, "://")
	return host == "" || host != strings.ToLower(r.Host)
}
