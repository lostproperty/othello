package subscriber

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
)

// LocalFSWriter writes partitioned objects atomically to a local directory (temp file + rename).
// Cloud bucket sinks (S3, GCS, R2) or Snowflake stage writers implement plugin.ObjectWriter
// and register via plugin.RegisterObjectWriter("s3", ...).
type LocalFSWriter struct {
	BaseDir string
}

func (w LocalFSWriter) WriteObject(_ context.Context, key string, data []byte) error {
	fullPath := filepath.Join(w.BaseDir, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", filepath.Dir(fullPath), err)
	}
	tmpPath := fullPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := os.Rename(tmpPath, fullPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("atomic rename: %w", err)
	}
	return nil
}

// JSONLBatchExporter buffers normalized AIEvents into Hive-partitioned NDJSON (.jsonl or .jsonl.gz)
// objects flushed by event count, flush interval, or graceful shutdown — ideal for S3/GCS buckets,
// DuckDB queries, and Snowflake COPY INTO / Snowpipe ingestion.
type JSONLBatchExporter struct {
	writer        ObjectWriter
	partitionBy   string
	compress      bool
	maxEvents     int
	flushInterval time.Duration
	logger        *slog.Logger

	mu      sync.Mutex
	buffers map[string][]controlapi.AIEvent
	stopCh  chan struct{}
	doneCh  chan struct{}
	closed  bool
}

// NewJSONLBatchExporter creates and starts a background flush loop for partitioned JSONL batching.
// If writer is nil, LocalFSWriter rooted at cfg.BatchSink.Dir is used.
func NewJSONLBatchExporter(cfg config.SubscriberConfig, writer ObjectWriter, logger *slog.Logger) (*JSONLBatchExporter, error) {
	interval, err := cfg.BatchSink.ParsedFlushInterval()
	if err != nil {
		return nil, err
	}
	if writer == nil {
		writer = LocalFSWriter{BaseDir: cfg.BatchSink.Dir}
	}
	if logger == nil {
		logger = slog.Default()
	}
	e := &JSONLBatchExporter{
		writer:        writer,
		partitionBy:   cfg.BatchSink.PartitionBy,
		compress:      cfg.BatchSink.ShouldCompress(),
		maxEvents:     cfg.BatchSink.MaxEvents,
		flushInterval: interval,
		logger:        logger.With("subscriber", cfg.Name, "sink", "jsonl_batch"),
		buffers:       make(map[string][]controlapi.AIEvent),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go e.flushLoop()
	return e, nil
}

func (e *JSONLBatchExporter) Export(ctx context.Context, b Batch) (int, error) {
	if len(b.Events) == 0 {
		return 0, nil
	}

	var toFlush []partitionFlush
	e.mu.Lock()
	for _, ev := range b.Events {
		part := e.partitionPrefix(ev)
		e.buffers[part] = append(e.buffers[part], ev)
		if len(e.buffers[part]) >= e.maxEvents {
			toFlush = append(toFlush, partitionFlush{
				prefix: part,
				events: e.buffers[part],
			})
			delete(e.buffers, part)
		}
	}
	e.mu.Unlock()

	totalBytes := 0
	for _, pf := range toFlush {
		n, err := e.writePartition(ctx, pf.prefix, pf.events)
		if err != nil {
			return totalBytes, err
		}
		totalBytes += n
	}
	return totalBytes, nil
}

func (e *JSONLBatchExporter) Close(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	close(e.stopCh)
	e.mu.Unlock()

	<-e.doneCh
	_, err := e.FlushAll(ctx)
	return err
}

// FlushAll flushes all currently buffered partitions immediately.
func (e *JSONLBatchExporter) FlushAll(ctx context.Context) (int, error) {
	e.mu.Lock()
	if len(e.buffers) == 0 {
		e.mu.Unlock()
		return 0, nil
	}
	pending := make([]partitionFlush, 0, len(e.buffers))
	for prefix, events := range e.buffers {
		if len(events) > 0 {
			pending = append(pending, partitionFlush{prefix: prefix, events: events})
		}
	}
	e.buffers = make(map[string][]controlapi.AIEvent)
	e.mu.Unlock()

	totalBytes := 0
	var firstErr error
	for _, pf := range pending {
		n, err := e.writePartition(ctx, pf.prefix, pf.events)
		totalBytes += n
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return totalBytes, firstErr
}

func (e *JSONLBatchExporter) flushLoop() {
	defer close(e.doneCh)
	ticker := time.NewTicker(e.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if _, err := e.FlushAll(context.Background()); err != nil {
				e.logger.Warn("periodic jsonl batch flush failed", "error", err)
			}
		case <-e.stopCh:
			return
		}
	}
}

type partitionFlush struct {
	prefix string
	events []controlapi.AIEvent
}

func (e *JSONLBatchExporter) partitionPrefix(ev controlapi.AIEvent) string {
	ts := ev.Timestamp.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	src := string(ev.Source)
	if src == "" {
		src = "unknown"
	}
	switch e.partitionBy {
	case "flat":
		return ""
	case "hour":
		return fmt.Sprintf("dt=%s/hr=%02d", ts.Format("2006-01-02"), ts.Hour())
	default: // source_and_hour
		return fmt.Sprintf("source=%s/dt=%s/hr=%02d", src, ts.Format("2006-01-02"), ts.Hour())
	}
}

func (e *JSONLBatchExporter) writePartition(ctx context.Context, prefix string, events []controlapi.AIEvent) (int, error) {
	var raw bytes.Buffer
	enc := json.NewEncoder(&raw)
	enc.SetEscapeHTML(false)
	for _, ev := range events {
		if err := enc.Encode(ev); err != nil {
			return 0, fmt.Errorf("encode AIEvent JSONL: %w", err)
		}
	}

	payload := raw.Bytes()
	ext := ".jsonl"
	if e.compress {
		var gzBuf bytes.Buffer
		gw := gzip.NewWriter(&gzBuf)
		if _, err := gw.Write(payload); err != nil {
			_ = gw.Close()
			return 0, fmt.Errorf("gzip jsonl batch: %w", err)
		}
		if err := gw.Close(); err != nil {
			return 0, fmt.Errorf("close gzip writer: %w", err)
		}
		payload = gzBuf.Bytes()
		ext = ".jsonl.gz"
	}

	filename := fmt.Sprintf("events-%d-%s%s", time.Now().UTC().UnixMilli(), shortRandHex(), ext)
	key := filename
	if prefix != "" {
		key = prefix + "/" + filename
	}
	if err := e.writer.WriteObject(ctx, key, payload); err != nil {
		return 0, err
	}
	return len(payload), nil
}

func shortRandHex() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
