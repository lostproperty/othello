// Command othello-sink-kafka is the official Othello external sink plugin for
// Apache Kafka and Redpanda (pure-Go via franz-go, zero CGO).
//
// It produces normalized AIEvent JSON records keyed by `session_id` (falling back
// to `source`) so all events in one AI session preserve partition ordering, and
// attaches `ai.source` / `ai.event_type` Kafka headers for lightweight routing.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type pluginRequest struct {
	Op         string            `json:"op"`
	Subscriber string            `json:"subscriber,omitempty"`
	Type       string            `json:"type,omitempty"`
	Options    map[string]any    `json:"options,omitempty"`
	Signal     string            `json:"signal,omitempty"`
	Events     []json.RawMessage `json:"events,omitempty"`
}

type pluginResponse struct {
	OK       bool   `json:"ok"`
	BytesOut int    `json:"bytes_out,omitempty"`
	Error    string `json:"error,omitempty"`
}

type eventKeyMeta struct {
	Source    string `json:"source"`
	EventType string `json:"event_type"`
	SessionID string `json:"session_id"`
}

type recordProducer interface {
	ProduceBatch(ctx context.Context, records []*kgo.Record) error
	Close()
}

type kgoProducer struct{ client *kgo.Client }

func (p *kgoProducer) ProduceBatch(ctx context.Context, records []*kgo.Record) error {
	return p.client.ProduceSync(ctx, records...).FirstErr()
}

func (p *kgoProducer) Close() { p.client.Close() }

type kafkaSink struct {
	producer recordProducer
	topic    string
}

func newKafkaSink(opts map[string]any, prod recordProducer) (*kafkaSink, error) {
	topic := optString(opts, "topic", "")
	if topic == "" {
		return nil, fmt.Errorf("options.topic is required")
	}
	brokers := optStringSlice(opts, "brokers")
	if len(brokers) == 0 && prod == nil {
		return nil, fmt.Errorf("options.brokers is required (list of host:port)")
	}

	if prod == nil {
		kgoOpts := []kgo.Opt{
			kgo.SeedBrokers(brokers...),
			kgo.DefaultProduceTopic(topic),
			kgo.ClientID(optString(opts, "client_id", "othello-sink-kafka")),
		}
		if optBool(opts, "tls", false) {
			kgoOpts = append(kgoOpts, kgo.DialTLSConfig(&tls.Config{
				InsecureSkipVerify: optBool(opts, "tls_insecure_skip_verify", false),
			}))
		}
		user := optString(opts, "sasl_username", "")
		pass := optString(opts, "sasl_password", "")
		if user != "" {
			mech := strings.ToUpper(optString(opts, "sasl_mechanism", "PLAIN"))
			switch mech {
			case "PLAIN":
				kgoOpts = append(kgoOpts, kgo.SASL(plain.Auth{User: user, Pass: pass}.AsMechanism()))
			case "SCRAM-SHA-256":
				kgoOpts = append(kgoOpts, kgo.SASL(scram.Auth{User: user, Pass: pass}.AsSha256Mechanism()))
			case "SCRAM-SHA-512":
				kgoOpts = append(kgoOpts, kgo.SASL(scram.Auth{User: user, Pass: pass}.AsSha512Mechanism()))
			default:
				return nil, fmt.Errorf("unsupported options.sasl_mechanism %q (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)", mech)
			}
		}

		client, err := kgo.NewClient(kgoOpts...)
		if err != nil {
			return nil, fmt.Errorf("create kafka client: %w", err)
		}
		prod = &kgoProducer{client: client}
	}

	return &kafkaSink{producer: prod, topic: topic}, nil
}

func (s *kafkaSink) export(ctx context.Context, signal string, events []json.RawMessage) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	records := make([]*kgo.Record, 0, len(events))
	totalBytes := 0
	for _, raw := range events {
		var meta eventKeyMeta
		_ = json.Unmarshal(raw, &meta)
		key := meta.SessionID
		if key == "" {
			key = meta.Source
		}
		val := []byte(raw)
		totalBytes += len(val)
		records = append(records, &kgo.Record{
			Topic: s.topic,
			Key:   []byte(key),
			Value: val,
			Headers: []kgo.RecordHeader{
				{Key: "ai.signal", Value: []byte(signal)},
				{Key: "ai.source", Value: []byte(meta.Source)},
				{Key: "ai.event_type", Value: []byte(meta.EventType)},
			},
		})
	}
	if err := s.producer.ProduceBatch(ctx, records); err != nil {
		return 0, err
	}
	return totalBytes, nil
}

func (s *kafkaSink) close() {
	if s.producer != nil {
		s.producer.Close()
	}
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key].(string); ok && v != "" {
		return v
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key].(bool); ok {
		return v
	}
	return def
}

func optStringSlice(m map[string]any, key string) []string {
	if m == nil {
		return nil
	}
	switch v := m[key].(type) {
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return v
	case string:
		if v != "" {
			return strings.Split(v, ",")
		}
	}
	return nil
}

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 32*1024*1024)
	enc := json.NewEncoder(os.Stdout)

	var sink *kafkaSink

	for sc.Scan() {
		var req pluginRequest
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
			continue
		}
		switch req.Op {
		case "init":
			var err error
			sink, err = newKafkaSink(req.Options, nil)
			if err != nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
				continue
			}
			_ = enc.Encode(pluginResponse{OK: true})
		case "export":
			if sink == nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: "plugin not initialized"})
				continue
			}
			n, err := sink.export(context.Background(), req.Signal, req.Events)
			if err != nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
				continue
			}
			_ = enc.Encode(pluginResponse{OK: true, BytesOut: n})
		case "close":
			if sink != nil {
				sink.close()
			}
			_ = enc.Encode(pluginResponse{OK: true})
			return
		default:
			_ = enc.Encode(pluginResponse{OK: false, Error: "unknown op: " + req.Op})
		}
	}
}
