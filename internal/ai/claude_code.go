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

// ClaudeCodeNormalizer parses OpenTelemetry telemetry emitted by Anthropic's Claude Code
// (CLAUDE_CODE_ENABLE_TELEMETRY=1): claude_code.* metrics, log events, and beta traces.
type ClaudeCodeNormalizer struct{}

func (ClaudeCodeNormalizer) Name() string { return string(controlapi.SourceClaudeCode) }

func isClaudeCode(resAttrs map[string]any, scope *commonpb.InstrumentationScope, name string, attrs map[string]any) bool {
	if strings.HasPrefix(name, "claude_code.") {
		return true
	}
	if evName := getString(attrs, "event.name"); strings.HasPrefix(evName, "claude_code.") {
		return true
	}
	if svc := strings.ToLower(getString(resAttrs, "service.name")); svc == "claude-code" || svc == "claude_code" {
		return true
	}
	if scope != nil && strings.Contains(strings.ToLower(scope.Name), "claude_code") {
		return true
	}
	if scope != nil && strings.Contains(strings.ToLower(scope.Name), "claude-code") {
		return true
	}
	return false
}

func (ClaudeCodeNormalizer) NormalizeLog(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, rec *logspb.LogRecord) (controlapi.AIEvent, bool) {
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
	if !isClaudeCode(resAttrs, scope, eventName, attrs) {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  nanosToTime(rec.TimeUnixNano),
		Source:     controlapi.SourceClaudeCode,
		Name:       eventName,
		Provider:   "anthropic",
		SessionID:  getString(attrs, "session.id", "session_id"),
		User:       getString(attrs, "user.email", "user.id", "user.account_uuid"),
		Model:      getString(attrs, "model"),
		Severity:   rec.SeverityText,
		TraceID:    hex.EncodeToString(rec.TraceId),
		SpanID:     hex.EncodeToString(rec.SpanId),
		Resource:   resAttrs,
		Attributes: attrs,
	}

	if dur, ok := getFloat64(attrs, "duration_ms"); ok {
		ev.DurationMs = dur
	}
	if cost, ok := getFloat64(attrs, "cost_usd"); ok {
		ev.CostUSD = cost
	}
	if s, ok := getBool(attrs, "success"); ok {
		ev.Success = boolPtr(s)
	}
	ev.Tokens = extractClaudeTokens(attrs)

	switch {
	case strings.HasSuffix(eventName, "user_prompt"):
		ev.EventType = controlapi.EventPrompt
		ev.Prompt = getString(attrs, "prompt", "user_prompt")
		if ev.Prompt == "" && body != eventName {
			ev.Prompt = body
		}
		if strings.HasPrefix(strings.TrimSpace(ev.Prompt), "/") {
			parts := strings.Fields(strings.TrimSpace(ev.Prompt))
			if len(parts) > 0 {
				ev.SkillName = strings.TrimPrefix(parts[0], "/")
			}
		}

	case strings.HasSuffix(eventName, "tool_result"):
		ev.EventType = controlapi.EventToolCall
		populateClaudeToolAndSkill(&ev, attrs)
		ev.ErrorMessage = getString(attrs, "error")

	case strings.HasSuffix(eventName, "tool_decision"):
		ev.EventType = controlapi.EventToolDecision
		populateClaudeToolAndSkill(&ev, attrs)
		ev.Decision = getString(attrs, "decision")
		ev.DecisionSrc = getString(attrs, "source")

	case strings.HasSuffix(eventName, "api_request"):
		ev.EventType = controlapi.EventAPIRequest
		if ev.Success == nil {
			ev.Success = boolPtr(true)
		}

	case strings.HasSuffix(eventName, "api_error"):
		ev.EventType = controlapi.EventAPIError
		ev.Success = boolPtr(false)
		ev.ErrorMessage = getString(attrs, "error", "error.message", "status_code")

	default:
		ev.EventType = controlapi.EventOther
		populateClaudeToolAndSkill(&ev, attrs)
	}

	return ev, true
}

func (ClaudeCodeNormalizer) NormalizeSpan(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, span *tracepb.Span) (controlapi.AIEvent, bool) {
	if span == nil {
		return controlapi.AIEvent{}, false
	}
	resAttrs := ResourceAttrs(res)
	attrs := KeyValuesToMap(span.Attributes)
	if !isClaudeCode(resAttrs, scope, span.Name, attrs) {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  nanosToTime(span.StartTimeUnixNano),
		Source:     controlapi.SourceClaudeCode,
		Name:       span.Name,
		Provider:   "anthropic",
		SessionID:  getString(attrs, "session.id", "session_id", "gen_ai.conversation.id"),
		User:       getString(attrs, "user.email", "user.id"),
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
	if cost, ok := getFloat64(attrs, "cost_usd"); ok {
		ev.CostUSD = cost
	}
	ev.Tokens = extractClaudeTokens(attrs)

	lowerName := strings.ToLower(span.Name)
	switch {
	case strings.Contains(lowerName, "tool") || getString(attrs, "tool_name", "gen_ai.tool.name") != "":
		ev.EventType = controlapi.EventToolCall
		populateClaudeToolAndSkill(&ev, attrs)
	case strings.Contains(lowerName, "prompt") || strings.Contains(lowerName, "interaction"):
		ev.EventType = controlapi.EventPrompt
		ev.Prompt = getString(attrs, "prompt", "user_prompt")
	case strings.Contains(lowerName, "api") || strings.Contains(lowerName, "llm") || strings.Contains(lowerName, "chat"):
		ev.EventType = controlapi.EventAPIRequest
	case strings.Contains(lowerName, "agent"):
		ev.EventType = controlapi.EventAgentInvoke
		ev.AgentName = getString(attrs, "agent.name", "gen_ai.agent.name")
	default:
		ev.EventType = controlapi.EventOther
	}

	return ev, true
}

func (ClaudeCodeNormalizer) NormalizeMetric(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, metric *metricspb.Metric, dp MetricDataPointInfo) (controlapi.AIEvent, bool) {
	if metric == nil {
		return controlapi.AIEvent{}, false
	}
	resAttrs := ResourceAttrs(res)
	if !isClaudeCode(resAttrs, scope, metric.Name, dp.Attrs) {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  dp.Timestamp,
		Source:     controlapi.SourceClaudeCode,
		EventType:  controlapi.EventMetric,
		Name:       metric.Name,
		MetricName: metric.Name,
		MetricUnit: metric.Unit,
		Provider:   "anthropic",
		SessionID:  getString(dp.Attrs, "session.id", "session_id"),
		User:       getString(dp.Attrs, "user.email", "user.id"),
		Model:      getString(dp.Attrs, "model"),
		Resource:   resAttrs,
		Attributes: dp.Attrs,
	}
	if dp.HasValue {
		ev.MetricValue = floatPtr(dp.Value)
	}

	switch metric.Name {
	case "claude_code.token.usage":
		if dp.HasValue {
			tokType := getString(dp.Attrs, "type")
			tu := &controlapi.TokenUsage{}
			n := int64(dp.Value)
			switch tokType {
			case "input":
				tu.Input = n
			case "output":
				tu.Output = n
			case "cacheRead", "cache_read":
				tu.CacheRead = n
			case "cacheCreation", "cache_creation":
				tu.CacheCreation = n
			}
			tu.Total = n
			ev.Tokens = tu
		}
	case "claude_code.cost.usage":
		if dp.HasValue {
			ev.CostUSD = dp.Value
		}
	case "claude_code.session.count":
		ev.EventType = controlapi.EventSession
	}

	return ev, true
}

func populateClaudeToolAndSkill(ev *controlapi.AIEvent, attrs map[string]any) {
	rawTool := getString(attrs, "tool_name", "gen_ai.tool.name")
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
	if strings.EqualFold(rawTool, "Skill") || strings.EqualFold(rawTool, "SlashCommand") {
		if skill := ExtractSkillFromParams(attrs); skill != "" {
			ev.SkillName = skill
		}
		if ev.EventType == controlapi.EventToolCall {
			ev.EventType = controlapi.EventSkillUsage
		}
	} else if skill := getString(attrs, "skill_name", "skill"); skill != "" {
		ev.SkillName = skill
	}
}

func extractClaudeTokens(attrs map[string]any) *controlapi.TokenUsage {
	in, hasIn := getInt64(attrs, "input_tokens", "gen_ai.usage.input_tokens")
	out, hasOut := getInt64(attrs, "output_tokens", "gen_ai.usage.output_tokens")
	cr, hasCR := getInt64(attrs, "cache_read_tokens", "cache_read_input_tokens")
	cc, hasCC := getInt64(attrs, "cache_creation_tokens", "cache_creation_input_tokens")
	if !hasIn && !hasOut && !hasCR && !hasCC {
		return nil
	}
	return &controlapi.TokenUsage{
		Input:         in,
		Output:        out,
		CacheRead:     cr,
		CacheCreation: cc,
		Total:         in + out + cr + cc,
	}
}
