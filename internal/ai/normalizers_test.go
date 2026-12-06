package ai

import (
	"testing"

	"github.com/lostproperty/othello/pkg/controlapi"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func strKV(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func intKV(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}}
}

func dblKV(k string, v float64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: v}}}
}

func boolKV(k string, v bool) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: v}}}
}

func TestClaudeCodeNormalizer(t *testing.T) {
	reg := DefaultRegistry()
	res := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{strKV("service.name", "claude-code")}}

	t.Run("skill invocation log", func(t *testing.T) {
		rec := &logspb.LogRecord{
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "claude_code.tool_result"}},
			Attributes: []*commonpb.KeyValue{
				strKV("event.name", "claude_code.tool_result"),
				strKV("session.id", "sess-1"),
				strKV("tool_name", "Skill"),
				strKV("tool_parameters", `{"skill":"deploy-prod"}`),
				boolKV("success", true),
				dblKV("duration_ms", 142),
			},
		}
		ev, ok := reg.NormalizeLog(res, nil, rec)
		if !ok {
			t.Fatal("expected Claude Code event to be classified as AI")
		}
		if ev.Source != controlapi.SourceClaudeCode {
			t.Fatalf("expected source claude_code, got %s", ev.Source)
		}
		if ev.EventType != controlapi.EventSkillUsage {
			t.Fatalf("expected event_type skill_usage, got %s", ev.EventType)
		}
		if ev.SkillName != "deploy-prod" {
			t.Fatalf("expected skill_name deploy-prod, got %q", ev.SkillName)
		}
	})

	t.Run("MCP tool parsing", func(t *testing.T) {
		rec := &logspb.LogRecord{
			Attributes: []*commonpb.KeyValue{
				strKV("event.name", "claude_code.tool_result"),
				strKV("tool_name", "mcp__github__create_pull_request"),
				boolKV("success", true),
			},
		}
		ev, ok := reg.NormalizeLog(res, nil, rec)
		if !ok {
			t.Fatal("expected AI event")
		}
		if ev.EventType != controlapi.EventMCPCall {
			t.Fatalf("expected mcp_call, got %s", ev.EventType)
		}
		if ev.MCPServer != "github" || ev.ToolName != "create_pull_request" {
			t.Fatalf("expected mcp=github tool=create_pull_request, got mcp=%q tool=%q", ev.MCPServer, ev.ToolName)
		}
	})

	t.Run("token usage metric", func(t *testing.T) {
		m := &metricspb.Metric{
			Name: "claude_code.token.usage",
			Unit: "tokens",
			Data: &metricspb.Metric_Sum{
				Sum: &metricspb.Sum{
					DataPoints: []*metricspb.NumberDataPoint{
						{
							Value: &metricspb.NumberDataPoint_AsInt{AsInt: 1200},
							Attributes: []*commonpb.KeyValue{
								strKV("type", "input"),
								strKV("model", "claude-sonnet-4-5"),
							},
						},
					},
				},
			},
		}
		dps := ExtractMetricDataPoints(m)
		ev, ok := reg.NormalizeMetric(res, nil, m, dps[0])
		if !ok {
			t.Fatal("expected AI metric")
		}
		if ev.Tokens == nil || ev.Tokens.Input != 1200 || ev.Model != "claude-sonnet-4-5" {
			t.Fatalf("unexpected token metric normalization: %+v", ev)
		}
	})
}

func TestCodexNormalizer(t *testing.T) {
	reg := DefaultRegistry()
	res := &resourcepb.Resource{Attributes: []*commonpb.KeyValue{strKV("service.name", "codex_cli_rs")}}

	rec := &logspb.LogRecord{
		EventName: "codex.tool_result",
		Attributes: []*commonpb.KeyValue{
			strKV("conversation_id", "conv-42"),
			strKV("model", "gpt-5-codex"),
			strKV("tool_name", "shell"),
			boolKV("success", false),
			strKV("error", "exit status 1"),
		},
	}
	ev, ok := reg.NormalizeLog(res, nil, rec)
	if !ok {
		t.Fatal("expected Codex event to be classified as AI")
	}
	if ev.Source != controlapi.SourceCodex || ev.Provider != "openai" || ev.ToolName != "shell" {
		t.Fatalf("unexpected Codex normalization: %+v", ev)
	}
	if ev.Success == nil || *ev.Success {
		t.Fatalf("expected success=false, got %v", ev.Success)
	}

	startRec := &logspb.LogRecord{EventName: "codex.conversation_starts"}
	startEv, ok := reg.NormalizeLog(res, nil, startRec)
	if !ok || startEv.EventType != controlapi.EventSession {
		t.Fatalf("expected codex.conversation_starts -> EventSession, got ok=%v ev=%+v", ok, startEv)
	}
}

func TestGenAINormalizerAndNonAIRejection(t *testing.T) {
	reg := DefaultRegistry()

	aiSpan := &tracepb.Span{
		Name: "execute_tool search_docs",
		Attributes: []*commonpb.KeyValue{
			strKV("gen_ai.operation.name", "execute_tool"),
			strKV("gen_ai.provider.name", "openai"),
			strKV("gen_ai.request.model", "gpt-4.1"),
			strKV("gen_ai.tool.name", "search_docs"),
			intKV("gen_ai.usage.input_tokens", 500),
			intKV("gen_ai.usage.output_tokens", 120),
		},
	}
	ev, ok := reg.NormalizeSpan(nil, nil, aiSpan)
	if !ok {
		t.Fatal("expected gen_ai span to be classified as AI")
	}
	if ev.Source != controlapi.SourceGenAI || ev.EventType != controlapi.EventToolCall || ev.ToolName != "search_docs" {
		t.Fatalf("unexpected GenAI normalization: %+v", ev)
	}
	if ev.Tokens == nil || ev.Tokens.Total != 620 {
		t.Fatalf("expected total tokens 620, got %+v", ev.Tokens)
	}

	httpSpan := &tracepb.Span{
		Name: "GET /healthz",
		Attributes: []*commonpb.KeyValue{
			strKV("http.method", "GET"),
			intKV("http.status_code", 200),
		},
	}
	_, isAI := reg.NormalizeSpan(nil, nil, httpSpan)
	if isAI {
		t.Fatal("expected generic HTTP span to be classified as non-AI")
	}
}
