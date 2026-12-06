package ai

import (
	"encoding/hex"
	"strings"

	"github.com/lostproperty/othello/pkg/controlapi"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// CodexNormalizer parses OpenTelemetry telemetry emitted by OpenAI Codex CLI
// (codex.* events, spans, and metrics).
type CodexNormalizer struct{}

func (CodexNormalizer) Name() string { return string(controlapi.SourceCodex) }

func isCodex(resAttrs map[string]any, scope *commonpb.InstrumentationScope, name string, attrs map[string]any) bool {
	if strings.HasPrefix(name, "codex.") {
		return true
	}
	if evName := getString(attrs, "event.name"); strings.HasPrefix(evName, "codex.") {
		return true
	}
	svc := strings.ToLower(getString(resAttrs, "service.name"))
	if strings.Contains(svc, "codex") {
		return true
	}
	if scope != nil && strings.Contains(strings.ToLower(scope.Name), "codex") {
		return true
	}
	return false
}

func (CodexNormalizer) NormalizeLog(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, rec *logspb.LogRecord) (controlapi.AIEvent, bool) {
	if rec == nil {
		return controlapi.AIEvent{}, false
	}
	resAttrs := ResourceAttrs(res)
	attrs := KeyValuesToMap(rec.Attributes)
	body := logBodyString(rec)
	eventName := rec.GetEventName()
	if eventName == "" {
		eventName = getString(attrs, "event.name")
	}
	if eventName == "" {
		eventName = body
	}
	if !isCodex(resAttrs, scope, eventName, attrs) {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  nanosToTime(rec.TimeUnixNano),
		Source:     controlapi.SourceCodex,
		Name:       eventName,
		Provider:   "openai",
		SessionID:  getString(attrs, "conversation.id", "conversation_id", "session.id", "session_id"),
		User:       getString(attrs, "user.email", "user.id", "auth_mode"),
		Model:      getString(attrs, "model", "slug"),
		Severity:   rec.SeverityText,
		TraceID:    hex.EncodeToString(rec.TraceId),
		SpanID:     hex.EncodeToString(rec.SpanId),
		Resource:   resAttrs,
		Attributes: attrs,
	}

	if dur, ok := getFloat64(attrs, "duration_ms", "e2e_duration_ms"); ok {
		ev.DurationMs = dur
	}
	if s, ok := getBool(attrs, "success"); ok {
		ev.Success = boolPtr(s)
	}
	ev.Tokens = extractCodexTokens(attrs)

	switch {
	case strings.HasSuffix(eventName, "conversation_starts"):
		ev.EventType = controlapi.EventSession
	case strings.HasSuffix(eventName, "user_prompt"):
		ev.EventType = controlapi.EventPrompt
		ev.Prompt = getString(attrs, "prompt", "user_prompt")
		if ev.Prompt == "" && body != eventName {
			ev.Prompt = body
		}
	case strings.HasSuffix(eventName, "sse_event"):
		ev.EventType = controlapi.EventChat
	case strings.HasSuffix(eventName, "tool_result") || strings.HasSuffix(eventName, "tool_call"):
		ev.EventType = controlapi.EventToolCall
		populateCodexTool(&ev, attrs)
		ev.ErrorMessage = getString(attrs, "error")
	case strings.HasSuffix(eventName, "tool_decision"):
		ev.EventType = controlapi.EventToolDecision
		populateCodexTool(&ev, attrs)
		ev.Decision = getString(attrs, "decision")
		ev.DecisionSrc = getString(attrs, "source")
	case strings.HasSuffix(eventName, "api_request"):
		ev.EventType = controlapi.EventAPIRequest
		if status, ok := getInt64(attrs, "http.response.status_code", "status_code"); ok && status >= 400 {
			ev.Success = boolPtr(false)
			ev.EventType = controlapi.EventAPIError
		} else if ev.Success == nil {
			ev.Success = boolPtr(true)
		}
	case strings.HasSuffix(eventName, "turn_ttft"):
		ev.EventType = controlapi.EventTurnTTFT
	default:
		ev.EventType = controlapi.EventOther
		populateCodexTool(&ev, attrs)
	}

	return ev, true
}

func (CodexNormalizer) NormalizeSpan(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, span *tracepb.Span) (controlapi.AIEvent, bool) {
	if span == nil {
		return controlapi.AIEvent{}, false
	}
	resAttrs := ResourceAttrs(res)
	attrs := KeyValuesToMap(span.Attributes)
	if !isCodex(resAttrs, scope, span.Name, attrs) {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  nanosToTime(span.StartTimeUnixNano),
		Source:     controlapi.SourceCodex,
		Name:       span.Name,
		Provider:   "openai",
		SessionID:  getString(attrs, "conversation.id", "conversation_id", "session.id"),
		Model:      getString(attrs, "model", "gen_ai.request.model"),
		TraceID:    hex.EncodeToString(span.TraceId),
		SpanID:     hex.EncodeToString(span.SpanId),
		DurationMs: spanDurationMs(span),
		Resource:   resAttrs,
		Attributes: attrs,
	}
	if span.Status != nil && span.Status.Code == tracepb.Status_STATUS_CODE_ERROR {
		ev.Success = boolPtr(false)
		ev.ErrorMessage = span.Status.Message
	} else {
		ev.Success = boolPtr(true)
	}
	ev.Tokens = extractCodexTokens(attrs)

	lower := strings.ToLower(span.Name)
	switch {
	case strings.Contains(lower, "tool") || getString(attrs, "tool_name", "call_name") != "":
		ev.EventType = controlapi.EventToolCall
		populateCodexTool(&ev, attrs)
	case strings.Contains(lower, "prompt"):
		ev.EventType = controlapi.EventPrompt
	case strings.Contains(lower, "api") || strings.Contains(lower, "response"):
		ev.EventType = controlapi.EventAPIRequest
	case strings.Contains(lower, "ttft"):
		ev.EventType = controlapi.EventTurnTTFT
	default:
		ev.EventType = controlapi.EventOther
	}
	return ev, true
}

func (CodexNormalizer) NormalizeMetric(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, metric *metricspb.Metric, dp MetricDataPointInfo) (controlapi.AIEvent, bool) {
	if metric == nil {
		return controlapi.AIEvent{}, false
	}
	resAttrs := ResourceAttrs(res)
	if !isCodex(resAttrs, scope, metric.Name, dp.Attrs) {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  dp.Timestamp,
		Source:     controlapi.SourceCodex,
		EventType:  controlapi.EventMetric,
		Name:       metric.Name,
		MetricName: metric.Name,
		MetricUnit: metric.Unit,
		Provider:   "openai",
		SessionID:  getString(dp.Attrs, "conversation.id", "session.id"),
		Model:      getString(dp.Attrs, "model"),
		Resource:   resAttrs,
		Attributes: dp.Attrs,
	}
	if dp.HasValue {
		ev.MetricValue = floatPtr(dp.Value)
	}

	switch metric.Name {
	case "codex.turn.token_usage":
		if dp.HasValue {
			tokType := getString(dp.Attrs, "token_type", "type")
			n := int64(dp.Value)
			tu := &controlapi.TokenUsage{Total: n}
			switch tokType {
			case "input":
				tu.Input = n
			case "output":
				tu.Output = n
			case "cached_input":
				tu.CacheRead = n
			case "cache_write_input":
				tu.CacheCreation = n
			}
			ev.Tokens = tu
		}
	case "codex.turn.e2e_duration_ms":
		if dp.HasValue {
			ev.DurationMs = dp.Value
		}
	}

	return ev, true
}

func populateCodexTool(ev *controlapi.AIEvent, attrs map[string]any) {
	rawTool := getString(attrs, "tool_name", "call_name", "name")
	if rawTool == "" {
		return
	}
	if srv, tool, isMCP := ParseMCPToolName(rawTool); isMCP {
		ev.MCPServer = srv
		ev.ToolName = tool
		if ev.EventType == controlapi.EventToolCall {
			ev.EventType = controlapi.EventMCPCall
		}
		return
	}
	ev.ToolName = rawTool
	if skill := ExtractSkillFromParams(attrs); skill != "" {
		ev.SkillName = skill
	}
}

func extractCodexTokens(attrs map[string]any) *controlapi.TokenUsage {
	in, hasIn := getInt64(attrs, "input_token_count", "input_tokens")
	out, hasOut := getInt64(attrs, "output_token_count", "output_tokens")
	cached, hasCached := getInt64(attrs, "cached_token_count", "cached_input_tokens")
	if !hasIn && !hasOut && !hasCached {
		return nil
	}
	return &controlapi.TokenUsage{
		Input:     in,
		Output:    out,
		CacheRead: cached,
		Total:     in + out + cached,
	}
}
