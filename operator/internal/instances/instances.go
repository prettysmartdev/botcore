// Package instances reads the metrics of running instances of botcore, which need no
// token.
package instances

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/prettysmartdev/botcore/operator/internal/scaling"
)

// The metrics of botcore that are read. aspec/devops/operations.md has them.
const (
	generation = "botcore_store_generation"
	outdated   = "botcore_schema_outdated"
	ready      = "botcore_runtime_turns_ready"
	oldest     = "botcore_runtime_oldest_ready_seconds"
	running    = "botcore_runtime_turns_running"
)

const (
	timeout = 3 * time.Second
	// An answer is read line by line, and what the operator doesn't need is dropped at
	// once. So these bound the memory that it takes, and not only the answer. More is an
	// error, because half of the numbers would look like less load.

	// largest is more than the metrics of an instance with thousands of tenants are.
	largest = 64 << 20
	// most is how much of that may be about the metrics above. Botcore has 2000 series of
	// each at most, with less than 200 bytes a line.
	most = 4 << 20
	// longest is more than a line of botcore's metrics.
	longest = 64 << 10
)

// errTooLarge says that an answer isn't one that botcore gives.
var errTooLarge = errors.New("the answer is larger than any of botcore's is")

// Reading is what one instance says.
type Reading struct {
	// Generation of the store, as a float and so without its last digits. 0 is unknown.
	Generation float64
	// Outdated says that the tables are newer than this instance.
	Outdated bool
	// Runtimes has the load by runtime_id. It is nil if the instance doesn't know it, for
	// example because the database is away. A runtime of a valid token is in it although
	// it has nothing to do.
	Runtimes map[string]scaling.Load
}

// Reader reads the metrics of an instance.
type Reader interface {
	Read(ctx context.Context, url string) (Reading, error)
}

// HTTP is the Reader for real instances.
type HTTP struct{ client http.Client }

// NewHTTP returns one that goes to the instances directly and never through a proxy.
func NewHTTP() *HTTP {
	return &HTTP{client: http.Client{Timeout: timeout, Transport: &http.Transport{MaxIdleConnsPerHost: 1, IdleConnTimeout: time.Minute},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

// Read gets the metrics at a URL such as http://10.0.0.7:9090/metrics.
func (h *HTTP) Read(ctx context.Context, url string) (Reading, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Reading{}, err
	}
	res, err := h.client.Do(req)
	if err != nil {
		return Reading{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return Reading{}, fmt.Errorf("%s answers with status %d", url, res.StatusCode)
	}
	return parse(&bounded{r: res.Body, left: largest})
}

// bounded fails once more than left was read.
type bounded struct {
	r    io.Reader
	left int64
}

func (b *bounded) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if b.left -= int64(n); b.left < 0 {
		return 0, errTooLarge
	}
	return n, err
}

// wanted returns the lines of a text with metrics that are about those that are read.
func wanted(r io.Reader) (*bytes.Buffer, error) {
	var out bytes.Buffer
	lines, metrics := bufio.NewScanner(r), false
	lines.Buffer(make([]byte, 0, 4<<10), longest)
	for lines.Scan() {
		line, comment := bytes.CutPrefix(lines.Bytes(), []byte("# TYPE "))
		metrics = metrics || comment
		name := line
		if i := bytes.IndexAny(line, "{ "); i >= 0 {
			name = line[:i]
		}
		switch string(name) {
		case generation, outdated, ready, oldest, running:
			if out.Len()+len(lines.Bytes()) > most {
				return nil, errTooLarge
			}
			out.Write(lines.Bytes())
			out.WriteByte('\n')
		}
	}
	if err := lines.Err(); errors.Is(err, bufio.ErrTooLong) {
		return nil, errTooLarge
	} else if err != nil {
		return nil, err
	}
	if !metrics {
		return nil, errors.New("there are none")
	}
	return &out, nil
}

func parse(r io.Reader) (Reading, error) {
	text, err := wanted(r)
	if err != nil {
		return Reading{}, fmt.Errorf("the metrics can't be read: %w", err)
	}
	p := expfmt.NewTextParser(model.UTF8Validation)
	all, err := p.TextToMetricFamilies(text)
	if err != nil {
		return Reading{}, fmt.Errorf("the metrics can't be read: %w", err)
	}
	var out Reading
	for _, m := range all[generation].GetMetric() {
		out.Generation = max(out.Generation, value(m))
	}
	for _, m := range all[outdated].GetMetric() {
		out.Outdated = out.Outdated || value(m) == 1
	}
	if all[ready] == nil || all[running] == nil {
		return out, nil
	}
	out.Runtimes = map[string]scaling.Load{}
	for name, set := range map[string]func(*scaling.Load, float64){
		ready:   func(l *scaling.Load, v float64) { l.Ready = int64(v) },
		running: func(l *scaling.Load, v float64) { l.Running = int64(v) },
		oldest:  func(l *scaling.Load, v float64) { l.Oldest = time.Duration(v * float64(time.Second)) },
	} {
		for _, m := range all[name].GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "runtime_id" {
					l := out.Runtimes[label.GetValue()]
					set(&l, value(m))
					out.Runtimes[label.GetValue()] = l
				}
			}
		}
	}
	return out, nil
}

func value(m *dto.Metric) float64 {
	return m.GetGauge().GetValue() + m.GetUntyped().GetValue()
}
