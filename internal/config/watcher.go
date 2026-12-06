package config

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
)

// ReloadFunc is called whenever a validated config update is detected.
type ReloadFunc func(cfg *Config, hash string) error

// Watch monitors a config file via fsnotify (watching parent directory to handle
// atomic editor renames) and SIGHUP, validating before invoking onReload.
func Watch(ctx context.Context, path string, logger *slog.Logger, onReload ReloadFunc) error {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	dir := filepath.Dir(absPath)
	base := filepath.Base(absPath)

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer watcher.Close()

	if err := watcher.Add(dir); err != nil {
		return err
	}

	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	defer signal.Stop(sighup)

	reload := func(reason string) {
		cfg, hash, err := LoadFile(absPath)
		if err != nil {
			logger.Error("config reload rejected; keeping active config", "reason", reason, "error", err)
			return
		}
		if err := onReload(cfg, hash); err != nil {
			logger.Error("config reload apply failed; keeping active config", "reason", reason, "error", err)
			return
		}
		logger.Info("config reloaded", "reason", reason, "hash", hash, "subscribers", len(cfg.Subscribers))
	}

	var debounce *time.Timer
	var debounceCh <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			if debounce != nil {
				debounce.Stop()
			}
			return nil
		case <-sighup:
			reload("SIGHUP")
		case event, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			if filepath.Base(event.Name) != base {
				continue
			}
			if event.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) != 0 {
				if debounce != nil {
					debounce.Stop()
				}
				debounce = time.NewTimer(150 * time.Millisecond)
				debounceCh = debounce.C
			}
		case <-debounceCh:
			debounceCh = nil
			reload("file_change")
		case watchErr, ok := <-watcher.Errors:
			if !ok {
				return nil
			}
			logger.Warn("config watcher error", "error", watchErr)
		}
	}
}
