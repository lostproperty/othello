// Command othello-sink-s3 is the official Othello external sink plugin for
// Amazon S3, Cloudflare R2, MinIO, and any S3-compatible object store.
//
// It buffers normalized AIEvents into Hive-partitioned NDJSON (.jsonl or .jsonl.gz)
// objects (`<prefix>/source=<src>/dt=YYYY-MM-DD/hr=HH/events-<ts>-<rand>.jsonl.gz`)
// ready for DuckDB, Snowflake COPY INTO / Snowpipe, Athena, or ClickHouse.
package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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

type eventMeta struct {
	Timestamp time.Time `json:"timestamp"`
	Source    string    `json:"source"`
}

// objectPut abstracts s3.Client.PutObject for unit testing.
type objectPut interface {
	PutObject(ctx context.Context, bucket, key, contentType, contentEncoding string, body []byte) error
}

type awsS3Putter struct {
	client *s3.Client
}

func (p *awsS3Putter) PutObject(ctx context.Context, bucket, key, contentType, contentEncoding string, body []byte) error {
	in := &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(body),
		ContentType: aws.String(contentType),
	}
	if contentEncoding != "" {
		in.ContentEncoding = aws.String(contentEncoding)
	}
	_, err := p.client.PutObject(ctx, in)
	return err
}

type s3Sink struct {
	putter        objectPut
	bucket        string
	prefix        string
	partitionBy   string
	compress      bool
	maxEvents     int
	flushInterval time.Duration

	mu      sync.Mutex
	buffers map[string][]json.RawMessage
	stopCh  chan struct{}
	doneCh  chan struct{}
}

func newS3Sink(ctx context.Context, opts map[string]any, putter objectPut) (*s3Sink, error) {
	bucket := optString(opts, "bucket", "")
	if bucket == "" {
		return nil, fmt.Errorf("options.bucket is required")
	}
	region := optString(opts, "region", "us-east-1")
	endpoint := optString(opts, "endpoint", "")
	prefix := strings.Trim(optString(opts, "prefix", ""), "/")
	partitionBy := optString(opts, "partition_by", "source_and_hour")
	compress := optBool(opts, "compress", true)
	forcePathStyle := optBool(opts, "force_path_style", endpoint != "")
	maxEvents := optInt(opts, "max_events", 500)
	flushStr := optString(opts, "flush_interval", "10s")
	flushInterval, err := time.ParseDuration(flushStr)
	if err != nil || flushInterval <= 0 {
		return nil, fmt.Errorf("invalid options.flush_interval %q", flushStr)
	}

	if putter == nil {
		var loadOpts []func(*awsconfig.LoadOptions) error
		loadOpts = append(loadOpts, awsconfig.WithRegion(region))
		accessKey := optString(opts, "access_key_id", "")
		secretKey := optString(opts, "secret_access_key", "")
		sessionTok := optString(opts, "session_token", "")
		if accessKey != "" && secretKey != "" {
			loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(accessKey, secretKey, sessionTok),
			))
		}
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
		if err != nil {
			return nil, fmt.Errorf("load AWS config: %w", err)
		}
		client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
			if endpoint != "" {
				o.BaseEndpoint = aws.String(endpoint)
			}
			o.UsePathStyle = forcePathStyle
		})
		putter = &awsS3Putter{client: client}
	}

	s := &s3Sink{
		putter:        putter,
		bucket:        bucket,
		prefix:        prefix,
		partitionBy:   partitionBy,
		compress:      compress,
		maxEvents:     maxEvents,
		flushInterval: flushInterval,
		buffers:       make(map[string][]json.RawMessage),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go s.flushLoop()
	return s, nil
}

func (s *s3Sink) flushLoop() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if _, err := s.flushAll(context.Background()); err != nil {
				fmt.Fprintf(os.Stderr, "[othello-sink-s3] periodic flush error: %v\n", err)
			}
		case <-s.stopCh:
			return
		}
	}
}

func (s *s3Sink) export(ctx context.Context, events []json.RawMessage) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	type pendingBatch struct {
		part   string
		events []json.RawMessage
	}
	var toFlush []pendingBatch

	s.mu.Lock()
	for _, raw := range events {
		part := s.partitionFor(raw)
		s.buffers[part] = append(s.buffers[part], raw)
		if len(s.buffers[part]) >= s.maxEvents {
			toFlush = append(toFlush, pendingBatch{part: part, events: s.buffers[part]})
			delete(s.buffers, part)
		}
	}
	s.mu.Unlock()

	total := 0
	for _, pb := range toFlush {
		n, err := s.upload(ctx, pb.part, pb.events)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (s *s3Sink) flushAll(ctx context.Context) (int, error) {
	s.mu.Lock()
	if len(s.buffers) == 0 {
		s.mu.Unlock()
		return 0, nil
	}
	pending := s.buffers
	s.buffers = make(map[string][]json.RawMessage)
	s.mu.Unlock()

	total := 0
	var firstErr error
	for part, evs := range pending {
		if len(evs) == 0 {
			continue
		}
		n, err := s.upload(ctx, part, evs)
		total += n
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return total, firstErr
}

func (s *s3Sink) close(ctx context.Context) error {
	close(s.stopCh)
	<-s.doneCh
	_, err := s.flushAll(ctx)
	return err
}

func (s *s3Sink) partitionFor(raw json.RawMessage) string {
	var m eventMeta
	_ = json.Unmarshal(raw, &m)
	ts := m.Timestamp.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	src := m.Source
	if src == "" {
		src = "unknown"
	}
	switch s.partitionBy {
	case "flat":
		return ""
	case "hour":
		return fmt.Sprintf("dt=%s/hr=%02d", ts.Format("2006-01-02"), ts.Hour())
	default:
		return fmt.Sprintf("source=%s/dt=%s/hr=%02d", src, ts.Format("2006-01-02"), ts.Hour())
	}
}

func (s *s3Sink) upload(ctx context.Context, part string, events []json.RawMessage) (int, error) {
	var rawBuf bytes.Buffer
	for _, ev := range events {
		rawBuf.Write(bytes.TrimSpace(ev))
		rawBuf.WriteByte('\n')
	}

	payload := rawBuf.Bytes()
	ext := ".jsonl"
	contentEncoding := ""
	if s.compress {
		var gzBuf bytes.Buffer
		gw := gzip.NewWriter(&gzBuf)
		if _, err := gw.Write(payload); err != nil {
			_ = gw.Close()
			return 0, err
		}
		if err := gw.Close(); err != nil {
			return 0, err
		}
		payload = gzBuf.Bytes()
		ext = ".jsonl.gz"
		contentEncoding = "gzip"
	}

	filename := fmt.Sprintf("events-%d-%s%s", time.Now().UTC().UnixMilli(), randHex(), ext)
	var parts []string
	if s.prefix != "" {
		parts = append(parts, s.prefix)
	}
	if part != "" {
		parts = append(parts, part)
	}
	parts = append(parts, filename)
	key := strings.Join(parts, "/")

	if err := s.putter.PutObject(ctx, s.bucket, key, "application/x-ndjson", contentEncoding, payload); err != nil {
		return 0, fmt.Errorf("s3 PutObject s3://%s/%s: %w", s.bucket, key, err)
	}
	return len(payload), nil
}

func randHex() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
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

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	switch v := m[key].(type) {
	case float64:
		if int(v) > 0 {
			return int(v)
		}
	case int:
		if v > 0 {
			return v
		}
	}
	return def
}

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 32*1024*1024)
	enc := json.NewEncoder(os.Stdout)

	var sink *s3Sink

	for sc.Scan() {
		var req pluginRequest
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
			continue
		}

		switch req.Op {
		case "init":
			var err error
			sink, err = newS3Sink(context.Background(), req.Options, nil)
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
			n, err := sink.export(context.Background(), req.Events)
			if err != nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
				continue
			}
			_ = enc.Encode(pluginResponse{OK: true, BytesOut: n})

		case "close":
			if sink != nil {
				if err := sink.close(context.Background()); err != nil {
					_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
					return
				}
			}
			_ = enc.Encode(pluginResponse{OK: true})
			return

		default:
			_ = enc.Encode(pluginResponse{OK: false, Error: "unknown op: " + req.Op})
		}
	}
}
