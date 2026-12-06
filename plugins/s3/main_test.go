package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
)

type putRecord struct {
	bucket   string
	key      string
	encoding string
	body     []byte
}

type mockPutter struct {
	mu      sync.Mutex
	records []putRecord
}

func (m *mockPutter) PutObject(_ context.Context, bucket, key, _, contentEncoding string, body []byte) error {
	m.mu.Lock()
	m.records = append(m.records, putRecord{bucket: bucket, key: key, encoding: contentEncoding, body: append([]byte{}, body...)})
	m.mu.Unlock()
	return nil
}

func TestS3Sink_PartitionAndGzipUpload(t *testing.T) {
	mp := &mockPutter{}
	sink, err := newS3Sink(context.Background(), map[string]any{
		"bucket":         "ai-lake",
		"prefix":         "othello",
		"partition_by":   "source_and_hour",
		"compress":       true,
		"max_events":     2,
		"flush_interval": "1m",
	}, mp)
	if err != nil {
		t.Fatalf("newS3Sink failed: %v", err)
	}

	ev1 := json.RawMessage(`{"timestamp":"2026-12-07T14:10:00Z","source":"claude_code","tool_name":"Bash"}`)
	ev2 := json.RawMessage(`{"timestamp":"2026-12-07T14:15:00Z","source":"claude_code","tool_name":"Edit"}`)
	ev3 := json.RawMessage(`{"timestamp":"2026-12-07T14:20:00Z","source":"codex","tool_name":"shell"}`)

	if _, err := sink.export(context.Background(), []json.RawMessage{ev1, ev2, ev3}); err != nil {
		t.Fatalf("export failed: %v", err)
	}
	if err := sink.close(context.Background()); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	mp.mu.Lock()
	defer mp.mu.Unlock()
	if len(mp.records) != 2 {
		t.Fatalf("expected 2 uploaded objects (claude_code + codex), got %d", len(mp.records))
	}
	for _, rec := range mp.records {
		if rec.bucket != "ai-lake" || rec.encoding != "gzip" {
			t.Fatalf("unexpected upload meta: %+v", rec)
		}
		if !strings.HasPrefix(rec.key, "othello/source=") || !strings.Contains(rec.key, "dt=2026-12-07/hr=14/") {
			t.Fatalf("unexpected Hive S3 key: %q", rec.key)
		}
		gz, err := gzip.NewReader(bytes.NewReader(rec.body))
		if err != nil {
			t.Fatalf("invalid gzip payload: %v", err)
		}
		raw, _ := io.ReadAll(gz)
		_ = gz.Close()
		if len(bytes.TrimSpace(raw)) == 0 {
			t.Fatal("expected non-empty JSONL body")
		}
	}
}
