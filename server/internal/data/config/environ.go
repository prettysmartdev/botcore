package config

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// The names that begin with BOTCORE_ belong to botcore, so one that it doesn't
// know is most likely a setting that is spelt wrong. These are not:
const (
	prefix = "BOTCORE_"
	// testPrefix is for what only botcore's own tests read.
	testPrefix = "BOTCORE_TEST_"
)

// elsewhere are the variables that runners and clients read and the server
// doesn't. One file of variables can serve all of them.
var elsewhere = []string{"BOTCORE_URL"}

// Kubernetes gives every pod variables for each service in its namespace, named
// after the service. One that is called botcore, or botcore-db, gives names
// such as BOTCORE_SERVICE_HOST, BOTCORE_PORT and BOTCORE_DB_PORT_5432_TCP.
var (
	kubernetes     = regexp.MustCompile(`^BOTCORE_(\w+_)?(SERVICE_HOST|SERVICE_PORT(_\w+)?|PORT_\d+_(TCP|UDP|SCTP)(_(PROTO|PORT|ADDR))?)$`)
	kubernetesPort = regexp.MustCompile(`^BOTCORE_(\w+_)?PORT=(tcp|udp|sctp)://`)
)

// CheckEnviron refuses an environment, in the form of os.Environ, that has a
// BOTCORE_ variable which is no setting, or a setting that is empty although
// that means nothing. Resolve can't see either: it asks for the names it knows,
// and takes an empty value for none. The error is a model.ErrConfig, names all of
// them and shows no value.
func CheckEnviron(environ []string) error {
	settings := Settings()
	var wrong []string
	for _, kv := range environ {
		name, value, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(name, prefix) || strings.HasPrefix(name, testPrefix) || slices.Contains(elsewhere, name) ||
			kubernetes.MatchString(name) || kubernetesPort.MatchString(kv) {
			continue
		}
		i := slices.IndexFunc(settings, func(s Setting) bool { return s.Env == name })
		switch {
		case i < 0:
			why := name + " is not a setting of botcore"
			if near := nearest(name, settings); near != "" {
				why += "; did you mean " + near + "?"
			}
			wrong = append(wrong, why)
		case value == "" && !settings[i].EmptyIsNone:
			wrong = append(wrong, fmt.Sprintf("%s is empty; give it a value, or remove it", name))
		}
	}
	if wrong == nil {
		return nil
	}
	slices.Sort(wrong) // an environment has no order
	return Invalid(errors.New(strings.Join(wrong, "\n")))
}

// nearest returns the setting that name most likely means, or "" if none is
// like it.
func nearest(name string, settings []Setting) string {
	best, at := "", len(name[len(prefix):])/3+1
	for _, s := range settings {
		if d := distance(name, s.Env); d <= at && (best == "" || d < at) {
			best, at = s.Env, d
		}
	}
	if best == "" {
		// Half a name, such as BOTCORE_DATABASE, if it can be only one.
		longer := func(s Setting) bool { return strings.HasPrefix(s.Env, name+"_") }
		if i := slices.IndexFunc(settings, longer); i >= 0 && !slices.ContainsFunc(settings[i+1:], longer) {
			best = settings[i].Env
		}
	}
	return best
}

// distance is how many letters have to be added, removed or changed to make b
// out of a.
func distance(a, b string) int {
	row := make([]int, len(b)+1)
	for j := range row {
		row[j] = j
	}
	for i := range len(a) {
		diagonal := row[0]
		row[0] = i + 1
		for j := range len(b) {
			change := diagonal
			if a[i] != b[j] {
				change++
			}
			diagonal = row[j+1]
			row[j+1] = min(change, row[j]+1, row[j+1]+1)
		}
	}
	return row[len(b)]
}
