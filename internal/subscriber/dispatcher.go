// Package subscriber implements Othello's pluggable telemetry sinks and isolated
// per-subscriber async delivery queues (fault isolation + retry + metrics).
package subscriber

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/plugin"
)

// Type aliases to pkg/plugin so internal callers and external Go plugins share one contract.
type Batch = plugin.Batch
type Exporter = plugin.Sink
type ObjectWriter = plugin.ObjectWriter

// NeedsOTLP reports whether a subscriber requires cloned OTLP proto batches in addition
// to normalized AIEvents.
func NeedsOTLP(cfg config.SubscriberConfig) bool {
	if reg, ok := plugin.LookupSink(cfg.Type); ok && reg.NeedsOTLP != nil {
		return reg.NeedsOTLP(cfg.ToSinkSpec())
	}
	return false
}

// Build constructs a Sink plugin for cfg:
//  1. Checks the in-process pkg/plugin registry (built-ins + compile-time Go plugins).
//  2. Falls back to Terraform-style external plugin discovery (`othello-sink-<type>`).
func Build(cfg config.SubscriberConfig, pluginDirs []string, logger *slog.Logger) (Exporter, error) {
	if logger == nil {
		logger = slog.Default()
	}
	spec := cfg.ToSinkSpec()
	if reg, ok := plugin.LookupSink(cfg.Type); ok {
		if cfg.Type == "exec" {
			return NewExecExporter(cfg, logger)
		}
		return reg.Build(spec, logger)
	}

	binPath, err := DiscoverExternalPlugin(cfg.Type, pluginDirs)
	if err != nil {
		return nil, fmt.Errorf("subscriber type %q is neither a registered plugin (%v) nor an installed external plugin othello-sink-%s (%w) — run `othello init -c othello.yaml` to install missing plugins",
			cfg.Type, plugin.SinkTypes(), cfg.Type, err)
	}
	return NewExternalPluginSink(cfg.Name, cfg.Type, binPath, cfg.Options, logger)
}

// Dispatcher wraps an Exporter with a bounded async queue, worker goroutines,
// exponential backoff retries, and lock-free operational metrics so a slow or
// unreachable downstream never stalls ingestion or sibling subscribers.
type Dispatcher struct {
	name             string
	subType          string
	exporter         Exporter
	logger           *slog.Logger
	queue            chan Batch
	retryMaxAttempts int
	retryBase        time.Duration

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
	closed atomic.Bool

	queueDropped atomic.Uint64
	exportErrors atomic.Uint64
	bytesOut     atomic.Uint64
	exportCount  atomic.Uint64
	latencyNsSum atomic.Uint64
}

// NewDispatcher starts worker goroutines for the given Exporter.
func NewDispatcher(cfg config.SubscriberConfig, exp Exporter, logger *slog.Logger) *Dispatcher {
	ctx, cancel := context.WithCancel(context.Background())
	d := &Dispatcher{
		name:             cfg.Name,
		subType:          cfg.Type,
		exporter:         exp,
		logger:           logger.With("subscriber", cfg.Name, "type", cfg.Type),
		queue:            make(chan Batch, cfg.Queue.MaxBatches),
		retryMaxAttempts: cfg.Queue.RetryMaxAttempts,
		retryBase:        time.Duration(cfg.Queue.RetryBaseMs) * time.Millisecond,
		ctx:              ctx,
		cancel:           cancel,
	}
	workers := cfg.Queue.Workers
	if workers <= 0 {
		workers = 1
	}
	for i := 0; i < workers; i++ {
		d.wg.Add(1)
		go d.worker()
	}
	return d
}

// Enqueue attempts a non-blocking send to the subscriber's queue.
// Returns false if the queue is full or closed (recording a queue drop).
func (d *Dispatcher) Enqueue(b Batch) bool {
	if d.closed.Load() {
		d.queueDropped.Add(1)
		return false
	}
	select {
	case d.queue <- b:
		return true
	default:
		d.queueDropped.Add(1)
		return false
	}
}

func (d *Dispatcher) worker() {
	defer d.wg.Done()
	for b := range d.queue {
		d.deliverWithRetry(b)
	}
}

func (d *Dispatcher) deliverWithRetry(b Batch) {
	attempts := d.retryMaxAttempts
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			backoff := d.retryBase << (attempt - 1)
			select {
			case <-time.After(backoff):
			case <-d.ctx.Done():
				return
			}
		}
		start := time.Now()
		n, err := d.exporter.Export(d.ctx, b)
		elapsed := time.Since(start)
		if err == nil {
			d.bytesOut.Add(uint64(n))
			d.exportCount.Add(1)
			d.latencyNsSum.Add(uint64(elapsed.Nanoseconds()))
			return
		}
		lastErr = err
	}
	d.exportErrors.Add(1)
	d.logger.Warn("subscriber export failed after retries", "error", lastErr, "attempts", attempts)
}

// Close stops accepting new batches, drains queued batches up to ctx deadline,
// and closes the underlying Exporter.
func (d *Dispatcher) Close(ctx context.Context) error {
	if !d.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(d.queue)

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		d.cancel()
		<-done
	}
	d.cancel()
	return d.exporter.Close(ctx)
}

// Metrics returns the dispatcher's delivery counters.
func (d *Dispatcher) Metrics() (queueDropped, exportErrors, bytesOut uint64, avgLatencyMs float64) {
	qd := d.queueDropped.Load()
	ee := d.exportErrors.Load()
	bo := d.bytesOut.Load()
	cnt := d.exportCount.Load()
	if cnt > 0 {
		avgLatencyMs = float64(d.latencyNsSum.Load()) / float64(cnt) / float64(time.Millisecond)
	}
	return qd, ee, bo, avgLatencyMs
}
