package pipeline_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lostproperty/othello/internal/ai"
	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/internal/control"
	"github.com/lostproperty/othello/internal/pipeline"
	"github.com/lostproperty/othello/internal/receiver"
	"github.com/lostproperty/othello/internal/subscriber"
	"github.com/lostproperty/othello/internal/tap"
	"github.com/lostproperty/othello/pkg/controlapi"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type mockOTLPGRPCServer struct {
	collogspb.UnimplementedLogsServiceServer
	coltracepb.UnimplementedTraceServiceServer
	mu     sync.Mutex
	logs   []*collogspb.ExportLogsServiceRequest
	traces []*coltracepb.ExportTraceServiceRequest
}

func (m *mockOTLPGRPCServer) Export(_ context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	m.mu.Lock()
	m.logs = append(m.logs, req)
	m.mu.Unlock()
	return &collogspb.ExportLogsServiceResponse{}, nil
}

func TestEndToEnd_AITelemetryRoutingRedactionAndControlAPI(t *testing.T) {
	// 1. Mock downstream OTLP/gRPC vendor (receives sanitized Claude/Codex logs).
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mockGRPC := &mockOTLPGRPCServer{}
	downstreamGRPC := grpc.NewServer()
	collogspb.RegisterLogsServiceServer(downstreamGRPC, mockGRPC)
	go func() { _ = downstreamGRPC.Serve(grpcLis) }()
	defer downstreamGRPC.Stop()

	// 2. Mock downstream Webhook receiver (receives ONLY skill/tool events + verifies HMAC).
	webhookSecret := "whsec_test_999"
	var whMu sync.Mutex
	var whPayloads []subscriber.WebhookPayload
	var whSigValid bool
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		wantSig := subscriber.ComputeHMACSignature(webhookSecret, body)
		gotSig := r.Header.Get("X-Othello-Signature-256")
		var env subscriber.WebhookPayload
		_ = json.Unmarshal(body, &env)
		whMu.Lock()
		if gotSig == wantSig {
			whSigValid = true
		}
		whPayloads = append(whPayloads, env)
		whMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer webhookSrv.Close()

	// 3. Mock slow/failing subscriber to verify fault isolation.
	failingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failingSrv.Close()

	// 4. Temp directory for Hive-partitioned bucket sink.
	bucketDir := t.TempDir()

	cfgYAML := fmt.Sprintf(`
version: 1
server:
  otlp_grpc_addr: "127.0.0.1:0"
  otlp_http_addr: "127.0.0.1:0"
  control_addr: "127.0.0.1:0"
  drop_non_ai: true

subscribers:
  - name: "sanitized-vendor"
    type: "otlp_grpc"
    signals: ["logs"]
    endpoint: %q
    otlp:
      compression: "none"
    redact:
      strip_prompts: true
      strip_tool_content: true
      mask_patterns: ["api_key", "email"]

  - name: "skill-webhook"
    type: "webhook"
    signals: ["logs", "traces"]
    endpoint: %q
    signing_secret: %q
    webhook:
      format: "normalized_ai"
    filter:
      field: "ai.event_type"
      op: "in"
      value: ["tool_call", "skill_usage", "mcp_call"]

  - name: "warehouse-bucket"
    type: "jsonl_batch"
    signals: ["logs", "traces"]
    batch_sink:
      dir: %q
      partition_by: "source_and_hour"
      compress: true
      max_events: 10
      flush_interval: "100ms"

  - name: "broken-vendor"
    type: "webhook"
    signals: ["logs"]
    endpoint: %q
    queue:
      retry_max_attempts: 1
      retry_base_ms: 10
`, grpcLis.Addr().String(), webhookSrv.URL, webhookSecret, bucketDir, failingSrv.URL)

	cfg, hash, err := config.LoadBytes([]byte(cfgYAML))
	if err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine, err := pipeline.NewEngine(cfg, hash, ai.DefaultRegistry(), tap.NewBroker(), nil, logger)
	if err != nil {
		t.Fatalf("NewEngine failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = engine.Close(ctx)
	}()

	grpcRx, err := receiver.NewGRPCReceiver("127.0.0.1:0", 0, "", engine)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = grpcRx.Serve() }()
	defer grpcRx.Shutdown(context.Background())

	httpRx, err := receiver.NewHTTPReceiver("127.0.0.1:0", 0, "", engine)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = httpRx.Serve() }()
	defer func() { _ = httpRx.Shutdown(context.Background()) }()

	ctrlSrv, err := control.NewServer("127.0.0.1:0", "", engine)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = ctrlSrv.Serve() }()
	defer func() { _ = ctrlSrv.Shutdown(context.Background()) }()

	// Connect SSE Live Tap before sending telemetry.
	tapCtx, cancelTap := context.WithCancel(context.Background())
	defer cancelTap()
	tapEventsCh := make(chan controlapi.TapEvent, 16)
	tapReady := make(chan struct{})
	tapErrCh := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(tapCtx, http.MethodGet, "http://"+ctrlSrv.Addr()+"/v1/tap", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			tapErrCh <- err
			return
		}
		defer resp.Body.Close()
		close(tapReady)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data: ") {
				var te controlapi.TapEvent
				if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &te) == nil {
					tapEventsCh <- te
				}
			}
		}
	}()
	select {
	case <-tapReady:
	case err := <-tapErrCh:
		t.Fatalf("SSE tap connect failed: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE tap connection")
	}

	// 5. Send Claude Code logs (prompt w/ secret + MCP tool call) over OTLP/gRPC.
	conn, err := grpc.NewClient(grpcRx.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	logsClient := collogspb.NewLogsServiceClient(conn)
	_, err = logsClient.Export(context.Background(), &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			{
				Resource: &resourcepb.Resource{
					Attributes: []*commonpb.KeyValue{kv("service.name", "claude-code")},
				},
				ScopeLogs: []*logspb.ScopeLogs{
					{
						LogRecords: []*logspb.LogRecord{
							{
								Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "claude_code.user_prompt"}},
								Attributes: []*commonpb.KeyValue{
									kv("event.name", "claude_code.user_prompt"),
									kv("prompt", "Use sk-ant-api03-secret1234567890abcdef for alice@example.com"),
									kv("user.email", "alice@example.com"),
									kv("model", "claude-sonnet-4-5"),
								},
							},
							{
								Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "claude_code.tool_result"}},
								Attributes: []*commonpb.KeyValue{
									kv("event.name", "claude_code.tool_result"),
									kv("tool_name", "mcp__github__create_pull_request"),
									kv("tool_parameters", `{"body":"secret diff"}`),
								},
							},
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("gRPC Export logs failed: %v", err)
	}

	// 6. Send 1 Codex AI span + 1 non-AI HTTP span over gzipped OTLP/HTTP JSON.
	traceReq := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("service.name", "codex-cli")}},
				ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{
					{Name: "codex.tool_result", Attributes: []*commonpb.KeyValue{kv("tool_name", "shell"), kv("model", "gpt-5-codex")}},
				}}},
			},
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("service.name", "payments-api")}},
				ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{
					{Name: "GET /healthz", Attributes: []*commonpb.KeyValue{kv("http.method", "GET")}},
				}}},
			},
		},
	}
	rawJSON, _ := protojson.Marshal(traceReq)
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(rawJSON)
	_ = gw.Close()

	httpReq, _ := http.NewRequest(http.MethodPost, "http://"+httpRx.Addr()+"/v1/traces", &gzBuf)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Content-Encoding", "gzip")
	httpResp, err := http.DefaultClient.Do(httpReq)
	if err != nil || httpResp.StatusCode != http.StatusOK {
		t.Fatalf("OTLP/HTTP gzip JSON failed: resp=%v err=%v", httpResp, err)
	}
	_ = httpResp.Body.Close()

	// Wait briefly for async dispatchers & 100ms batch flush.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		whMu.Lock()
		nWH := len(whPayloads)
		whMu.Unlock()
		mockGRPC.mu.Lock()
		nGRPC := len(mockGRPC.logs)
		mockGRPC.mu.Unlock()
		if nWH >= 2 && nGRPC >= 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Assert sanitized OTLP/gRPC vendor received Claude logs with prompt & tool_parameters stripped and email masked.
	mockGRPC.mu.Lock()
	if len(mockGRPC.logs) != 1 {
		t.Fatalf("expected 1 sanitized OTLP/gRPC batch, got %d", len(mockGRPC.logs))
	}
	recs := mockGRPC.logs[0].ResourceLogs[0].ScopeLogs[0].LogRecords
	if len(recs) != 2 {
		t.Fatalf("expected 2 log records forwarded to vendor, got %d", len(recs))
	}
	for _, kv := range recs[0].Attributes {
		if kv.Key == "prompt" {
			t.Fatal("vendor should NOT receive raw prompt attribute")
		}
		if kv.Key == "user.email" && kv.Value.GetStringValue() != "[REDACTED]" {
			t.Fatalf("expected user.email redacted, got %q", kv.Value.GetStringValue())
		}
	}
	for _, kv := range recs[1].Attributes {
		if kv.Key == "tool_parameters" {
			t.Fatal("vendor should NOT receive tool_parameters")
		}
	}
	mockGRPC.mu.Unlock()

	// Assert Webhook received ONLY MCP + Codex tool calls (NOT user_prompt, NOT GET /healthz) with valid HMAC.
	whMu.Lock()
	if !whSigValid {
		t.Fatal("expected valid X-Othello-Signature-256 HMAC header on webhook")
	}
	totalWebhookEvents := 0
	for _, p := range whPayloads {
		for _, ev := range p.Events {
			totalWebhookEvents++
			if ev.EventType == controlapi.EventPrompt {
				t.Fatal("webhook filter should have excluded prompt events")
			}
		}
	}
	if totalWebhookEvents != 2 {
		t.Fatalf("expected 2 webhook events (1 Claude MCP + 1 Codex shell), got %d", totalWebhookEvents)
	}
	whMu.Unlock()

	// Assert SSE Live Tap streamed events.
	receivedTap := 0
	for i := 0; i < 4; i++ {
		select {
		case <-tapEventsCh:
			receivedTap++
		case <-time.After(500 * time.Millisecond):
		}
	}
	if receivedTap < 3 {
		t.Fatalf("expected at least 3 live tap events, got %d", receivedTap)
	}
	cancelTap()

	// Assert /v1/stats reports AI vs Non-AI and top tools/models.
	statsResp, err := http.Get("http://" + ctrlSrv.Addr() + "/v1/stats")
	if err != nil {
		t.Fatal(err)
	}
	var snap controlapi.StatsSnapshot
	_ = json.NewDecoder(statsResp.Body).Decode(&snap)
	_ = statsResp.Body.Close()
	if snap.TotalAI != 3 || snap.TotalNonAI != 1 {
		t.Fatalf("expected TotalAI=3 TotalNonAI=1, got AI=%d NonAI=%d", snap.TotalAI, snap.TotalNonAI)
	}
	if snap.TopTools["github/create_pull_request"] != 1 || snap.TopTools["shell"] != 1 {
		t.Fatalf("unexpected TopTools: %+v", snap.TopTools)
	}

	// Assert /metrics serves Prometheus exposition format.
	mResp, err := http.Get("http://" + ctrlSrv.Addr() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	if !strings.Contains(string(mBody), "othello_ai_items_total 3") {
		t.Fatalf("expected prometheus counter in /metrics, got:\n%s", string(mBody))
	}

	// Assert /v1/dry-run previews redaction without affecting live stats.
	dryPayload := map[string]any{
		"signal": "logs",
		"payload": map[string]any{
			"resourceLogs": []any{
				map[string]any{
					"resource": map[string]any{"attributes": []any{map[string]any{"key": "service.name", "value": map[string]any{"stringValue": "claude-code"}}}},
					"scopeLogs": []any{
						map[string]any{"logRecords": []any{
							map[string]any{"attributes": []any{
								map[string]any{"key": "event.name", "value": map[string]any{"stringValue": "claude_code.user_prompt"}},
								map[string]any{"key": "prompt", "value": map[string]any{"stringValue": "super secret prompt"}},
							}},
						}},
					},
				},
			},
		},
	}
	dryBytes, _ := json.Marshal(dryPayload)
	dryResp, err := http.Post("http://"+ctrlSrv.Addr()+"/v1/dry-run", "application/json", bytes.NewReader(dryBytes))
	if err != nil || dryResp.StatusCode != http.StatusOK {
		t.Fatalf("dry-run failed: resp=%v err=%v", dryResp, err)
	}
	var dryOut controlapi.DryRunResponse
	_ = json.NewDecoder(dryResp.Body).Decode(&dryOut)
	_ = dryResp.Body.Close()
	if dryOut.AIItems != 1 || dryOut.Results[0].RedactedPreview["sanitized-vendor"].Prompt != "[REDACTED]" {
		t.Fatalf("unexpected dry-run result: %+v", dryOut)
	}

	// Assert OSS Control API is strictly read-only on /v1/subscribers & /v1/config (405 on POST/PUT).
	getSubsResp, err := http.Get("http://" + ctrlSrv.Addr() + "/v1/subscribers")
	if err != nil || getSubsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/subscribers failed: resp=%v err=%v", getSubsResp, err)
	}
	_ = getSubsResp.Body.Close()

	postSubResp, err := http.Post("http://"+ctrlSrv.Addr()+"/v1/subscribers", "application/json", strings.NewReader(`{}`))
	if err != nil || postSubResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on POST /v1/subscribers in OSS read-only mode, got resp=%v err=%v", postSubResp, err)
	}
	_ = postSubResp.Body.Close()

	// Assert atomic ReloadYAML (used by file hot-reload and private plugin.ControlPlane extensions) works cleanly,
	// including user exclusion + pseudonymous user anonymization!
	var dynMu sync.Mutex
	var dynEvents []controlapi.AIEvent
	dynWebhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env subscriber.WebhookPayload
		_ = json.NewDecoder(r.Body).Decode(&env)
		dynMu.Lock()
		dynEvents = append(dynEvents, env.Events...)
		dynMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer dynWebhook.Close()

	reloadedYAML := fmt.Sprintf(`
version: 1
subscribers:
  - name: "reloaded-app-sub"
    type: "webhook"
    signals: ["logs"]
    endpoint: %q
    filter:
      field: "ai.user"
      op: "not_in"
      value: ["ceo@company.com"]
    redact:
      strip_prompts: true
      anonymize_user: true
      anonymize_salt: "salt-1"
`, dynWebhook.URL)
	if err := engine.ReloadYAML([]byte(reloadedYAML)); err != nil {
		t.Fatalf("engine.ReloadYAML failed: %v", err)
	}

	// Send 2 Claude logs: 1 from excluded ceo@company.com and 1 from bob@company.com.
	_, err = logsClient.Export(context.Background(), &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("service.name", "claude-code")}},
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{
				{Attributes: []*commonpb.KeyValue{kv("event.name", "claude_code.user_prompt"), kv("user.email", "ceo@company.com"), kv("prompt", "board deck")}},
				{Attributes: []*commonpb.KeyValue{kv("event.name", "claude_code.user_prompt"), kv("user.email", "bob@company.com"), kv("prompt", "fix tests")}},
			}}},
		}},
	})
	if err != nil {
		t.Fatalf("gRPC Export after ReloadYAML failed: %v", err)
	}

	dynDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(dynDeadline) {
		dynMu.Lock()
		n := len(dynEvents)
		dynMu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	dynMu.Lock()
	if len(dynEvents) != 1 {
		t.Fatalf("expected 1 event after ReloadYAML (CEO excluded), got %d", len(dynEvents))
	}
	if !strings.HasPrefix(dynEvents[0].User, "usr_") || dynEvents[0].Prompt != "[REDACTED]" {
		t.Fatalf("expected anonymized user + redacted prompt, got user=%q prompt=%q", dynEvents[0].User, dynEvents[0].Prompt)
	}
	dynMu.Unlock()

	// Verify jsonl_batch flushed partitioned .jsonl.gz files to bucketDir!
	time.Sleep(200 * time.Millisecond)
	var gzCount int
	_ = filepath.WalkDir(bucketDir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(path, ".jsonl.gz") {
			gzCount++
		}
		return nil
	})
	if gzCount < 2 {
		t.Fatalf("expected at least 2 partitioned .jsonl.gz files (claude_code + codex), got %d", gzCount)
	}

	// Ensure proto import is exercised cleanly.
	_ = proto.Size(traceReq)
}

func kv(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}
