package subscriber

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"time"

	"github.com/lostproperty/othello/internal/config"
)

// ExecExporter is a zero-dependency subprocess bridge sink (`type: exec`) that pipes
// filtered/redacted normalized AIEvent NDJSON lines to stdin of any CLI or script
// (e.g., `aws sns publish`, Python/Bun scripts, DuckDB loaders, or custom internal bridges).
type ExecExporter struct {
	command string
	args    []string
	env     []string
	timeout time.Duration
	logger  *slog.Logger
}

// NewExecExporter constructs an ExecExporter.
func NewExecExporter(cfg config.SubscriberConfig, logger *slog.Logger) (*ExecExporter, error) {
	if cfg.Exec.Command == "" {
		return nil, fmt.Errorf("exec.command is required")
	}
	timeout := time.Duration(cfg.Exec.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	env := os.Environ()
	for k, v := range cfg.Exec.Env {
		env = append(env, k+"="+v)
	}
	return &ExecExporter{
		command: cfg.Exec.Command,
		args:    cfg.Exec.Args,
		env:     env,
		timeout: timeout,
		logger:  logger,
	}, nil
}

func (e *ExecExporter) Export(ctx context.Context, b Batch) (int, error) {
	if len(b.Events) == 0 {
		return 0, nil
	}

	var stdinBuf bytes.Buffer
	enc := json.NewEncoder(&stdinBuf)
	enc.SetEscapeHTML(false)
	for _, ev := range b.Events {
		if err := enc.Encode(ev); err != nil {
			return 0, fmt.Errorf("encode exec NDJSON: %w", err)
		}
	}

	runCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, e.command, e.args...)
	cmd.Env = e.env
	cmd.Stdin = bytes.NewReader(stdinBuf.Bytes())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return 0, fmt.Errorf("exec %q failed: %w (stderr: %s)", e.command, err, stderr.String())
	}
	return stdinBuf.Len(), nil
}

func (e *ExecExporter) Close(_ context.Context) error { return nil }
