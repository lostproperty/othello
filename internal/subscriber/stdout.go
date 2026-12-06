package subscriber

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"sync"

	"github.com/lostproperty/othello/internal/config"
)

// StdoutExporter writes normalized AIEvents as NDJSON lines for local development and debugging.
type StdoutExporter struct {
	name string
	w    io.Writer
	mu   sync.Mutex
}

// NewStdoutExporter creates a StdoutExporter (defaults to os.Stdout if w is nil).
func NewStdoutExporter(cfg config.SubscriberConfig, w io.Writer) *StdoutExporter {
	if w == nil {
		w = os.Stdout
	}
	return &StdoutExporter{name: cfg.Name, w: w}
}

func (e *StdoutExporter) Export(_ context.Context, b Batch) (int, error) {
	if len(b.Events) == 0 {
		return 0, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	total := 0
	for _, ev := range b.Events {
		line, err := json.Marshal(ev)
		if err != nil {
			return total, err
		}
		line = append(line, '\n')
		n, err := e.w.Write(line)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (e *StdoutExporter) Close(_ context.Context) error { return nil }
