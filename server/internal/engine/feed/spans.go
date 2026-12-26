package feed

import (
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
)

// read ends the span of a read of the log.
func read(span telemetry.Span, p store.Page, err error) {
	a := telemetry.Attrs{Events: len(p.Events)}
	if err != nil {
		a.Error = "unavailable"
	}
	span.Set(a)
	span.End()
}
