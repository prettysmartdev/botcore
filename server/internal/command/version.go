package command

import (
	"encoding/json"
	"runtime/debug"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/schema"
)

// Build says what a botcore binary is.
type Build struct {
	Version string `json:"version"`
	// Commit is empty if nobody knows it.
	Commit   string      `json:"commit"`
	Schema   int         `json:"schema_version"`
	Protocol json.Number `json:"protocol_version"`
}

// BuildOf takes the version and the commit that a release was built with. Where
// they are empty, it takes what Go noted: "go install" knows the version, and a
// build in a clone the commit. info can be nil.
func BuildOf(version, commit string, info *debug.BuildInfo) Build {
	b := Build{Version: version, Commit: commit, Schema: schema.Version, Protocol: ProtocolVersion}
	if info != nil {
		if b.Version == "" {
			b.Version = strings.Trim(info.Main.Version, "()") // "(devel)"
		}
		changed := ""
		for _, s := range info.Settings {
			switch {
			case s.Key == "vcs.revision" && commit == "":
				b.Commit = s.Value
			case s.Key == "vcs.modified" && s.Value == "true":
				changed = " with changes"
			}
		}
		if commit == "" && b.Commit != "" {
			b.Commit += changed
		}
	}
	if b.Version == "" {
		b.Version = "devel"
	}
	return b
}
