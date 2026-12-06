package subscriber

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"

	"github.com/lostproperty/othello/pkg/controlapi"
)

// External Plugin Protocol (Terraform-inspired, language-agnostic):
//
// Drop any executable named `othello-sink-<type>` into `./plugins/`, `~/.othello/plugins/`,
// a configured `server.plugin_dirs` path, or anywhere in `$PATH`.
//
// Othello spawns one persistent child process per subscriber and exchanges 1-line JSON
// frames over stdin -> stdout (stderr is forwarded to Othello logs):
//
//   1. Init handshake:
//      Othello -> plugin: {"op":"init","subscriber":"team-sns","type":"sns","options":{...}}
//      Plugin  -> Othello: {"ok":true}
//
//   2. Export batch:
//      Othello -> plugin: {"op":"export","signal":"logs","events":[{...AIEvent...}]}
//      Plugin  -> Othello: {"ok":true,"bytes_out":420}
//
//   3. Graceful shutdown:
//      Othello -> plugin: {"op":"close"}
//      Plugin  -> Othello: {"ok":true}
//
// Plugins can be written in Go, TypeScript/Bun, Python, or Rust without recompiling Othello
// and without bloating Othello's lean core binary with cloud SDKs.

type pluginRequest struct {
	Op         string               `json:"op"`
	Subscriber string               `json:"subscriber,omitempty"`
	Type       string               `json:"type,omitempty"`
	Options    map[string]any       `json:"options,omitempty"`
	Signal     controlapi.Signal    `json:"signal,omitempty"`
	Events     []controlapi.AIEvent `json:"events,omitempty"`
}

type pluginResponse struct {
	OK       bool   `json:"ok"`
	BytesOut int    `json:"bytes_out,omitempty"`
	Error    string `json:"error,omitempty"`
}

// DiscoverExternalPlugin locates an executable `othello-sink-<typeName>` in configured
// pluginDirs, `./plugins`, `~/.othello/plugins`, or `$PATH`.
func DiscoverExternalPlugin(typeName string, pluginDirs []string) (string, error) {
	binName := "othello-sink-" + typeName

	searchDirs := append([]string{}, pluginDirs...)
	if len(searchDirs) == 0 {
		searchDirs = append(searchDirs, "./plugins")
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			searchDirs = append(searchDirs, filepath.Join(home, ".othello", "plugins"))
		}
	}

	for _, dir := range searchDirs {
		if dir == "" {
			continue
		}
		if len(dir) > 1 && dir[:2] == "~/" {
			if home, err := os.UserHomeDir(); err == nil {
				dir = filepath.Join(home, dir[2:])
			}
		}
		candidate := filepath.Join(dir, binName)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return candidate, nil
		}
	}

	if path, err := exec.LookPath(binName); err == nil {
		return path, nil
	}
	return "", fmt.Errorf("executable %q not found in plugin_dirs or PATH", binName)
}

// ExternalPluginSink runs a persistent `othello-sink-<type>` child process speaking
// Othello's line-delimited JSON plugin protocol (with automatic crash restart).
type ExternalPluginSink struct {
	subscriber string
	pluginType string
	binPath    string
	options    map[string]any
	logger     *slog.Logger

	mu     sync.Mutex
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Scanner
	closed bool
}

// NewExternalPluginSink launches and handshakes with an external sink plugin binary.
func NewExternalPluginSink(subscriberName, pluginType, binPath string, options map[string]any, logger *slog.Logger) (*ExternalPluginSink, error) {
	if logger == nil {
		logger = slog.Default()
	}
	s := &ExternalPluginSink{
		subscriber: subscriberName,
		pluginType: pluginType,
		binPath:    binPath,
		options:    options,
		logger:     logger.With("subscriber", subscriberName, "plugin", binPath),
	}
	if err := s.startLocked(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *ExternalPluginSink) startLocked() error {
	cmd := exec.Command(s.binPath)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("plugin stdin pipe: %w", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("plugin stdout pipe: %w", err)
	}
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start plugin %q: %w", s.binPath, err)
	}

	sc := bufio.NewScanner(stdoutPipe)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)

	s.cmd = cmd
	s.stdin = stdin
	s.stdout = sc

	resp, err := s.roundTripLocked(pluginRequest{
		Op:         "init",
		Subscriber: s.subscriber,
		Type:       s.pluginType,
		Options:    s.options,
	})
	if err != nil {
		s.killLocked()
		return fmt.Errorf("plugin %q init handshake failed: %w", s.binPath, err)
	}
	if !resp.OK {
		s.killLocked()
		return fmt.Errorf("plugin %q init rejected: %s", s.binPath, resp.Error)
	}
	return nil
}

func (s *ExternalPluginSink) roundTripLocked(req pluginRequest) (pluginResponse, error) {
	line, err := json.Marshal(req)
	if err != nil {
		return pluginResponse{}, err
	}
	line = append(line, '\n')
	if _, err := s.stdin.Write(line); err != nil {
		return pluginResponse{}, err
	}
	if !s.stdout.Scan() {
		if err := s.stdout.Err(); err != nil {
			return pluginResponse{}, err
		}
		return pluginResponse{}, io.EOF
	}
	var resp pluginResponse
	if err := json.Unmarshal(s.stdout.Bytes(), &resp); err != nil {
		return pluginResponse{}, fmt.Errorf("invalid plugin JSON response: %w", err)
	}
	return resp, nil
}

func (s *ExternalPluginSink) killLocked() {
	if s.stdin != nil {
		_ = s.stdin.Close()
		s.stdin = nil
	}
	if s.cmd != nil {
		if s.cmd.Process != nil {
			_ = s.cmd.Process.Kill()
		}
		_ = s.cmd.Wait()
		s.cmd = nil
	}
	s.stdout = nil
}

func (s *ExternalPluginSink) Export(_ context.Context, b Batch) (int, error) {
	if len(b.Events) == 0 {
		return 0, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, fmt.Errorf("plugin closed")
	}
	if s.cmd == nil {
		if err := s.startLocked(); err != nil {
			return 0, err
		}
	}

	resp, err := s.roundTripLocked(pluginRequest{
		Op:     "export",
		Signal: b.Signal,
		Events: b.Events,
	})
	if err != nil {
		// Plugin process crashed or closed pipe: kill and mark for restart on next retry.
		s.killLocked()
		return 0, fmt.Errorf("plugin %q export IPC error: %w", s.pluginType, err)
	}
	if !resp.OK {
		return 0, fmt.Errorf("plugin %q export error: %s", s.pluginType, resp.Error)
	}
	return resp.BytesOut, nil
}

func (s *ExternalPluginSink) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.cmd != nil {
		_, _ = s.roundTripLocked(pluginRequest{Op: "close"})
		_ = s.stdin.Close()
		_ = s.cmd.Wait()
		s.cmd = nil
		s.stdin = nil
		s.stdout = nil
	}
	return nil
}
