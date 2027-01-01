package bus

import "github.com/prettysmartdev/botcore/server/internal/telemetry"

// Measure has a bus count what it does. It is called before the bus is used. Only one
// that reaches other instances has something to count.
func Measure(b Bus, m *telemetry.Metrics) {
	switch b := b.(type) {
	case *notify:
		b.metrics = m
	case *carried:
		b.metrics = m
	}
}
