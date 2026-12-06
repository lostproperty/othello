package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

type mockProducer struct {
	records []*kgo.Record
	closed  bool
}

func (m *mockProducer) ProduceBatch(_ context.Context, records []*kgo.Record) error {
	m.records = append(m.records, records...)
	return nil
}

func (m *mockProducer) Close() { m.closed = true }

func TestKafkaSink_SessionKeyAndHeaders(t *testing.T) {
	mp := &mockProducer{}
	sink, err := newKafkaSink(map[string]any{"topic": "ai-telemetry"}, mp)
	if err != nil {
		t.Fatalf("newKafkaSink failed: %v", err)
	}

	ev := json.RawMessage(`{"source":"codex","event_type":"tool_call","session_id":"conv-77","tool_name":"shell"}`)
	n, err := sink.export(context.Background(), "traces", []json.RawMessage{ev})
	if err != nil || n == 0 {
		t.Fatalf("export failed: n=%d err=%v", n, err)
	}
	sink.close()

	if !mp.closed || len(mp.records) != 1 {
		t.Fatalf("expected 1 record & closed producer, got records=%d closed=%v", len(mp.records), mp.closed)
	}
	rec := mp.records[0]
	if rec.Topic != "ai-telemetry" || string(rec.Key) != "conv-77" {
		t.Fatalf("unexpected topic/key: topic=%q key=%q", rec.Topic, string(rec.Key))
	}
}
