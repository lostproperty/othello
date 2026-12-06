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

// GenAINormalizer parses OpenTelemetry GenAI Semantic Conventions (gen_ai.*),
// Model Context Protocol (mcp.*), and Gemini CLI (gemini_cli.*) telemetry.
// This covers LangGraph, OpenAI Agents SDK, Vercel AI SDK, PydanticAI, CrewAI,
// AutoGen, MCP servers/clients, and Gemini CLI out of the box.
type GenAINormalizer struct{}

func (GenAINormalizer) Name() string { return string(controlapi.SourceGenAI) }

func detectGenAISource(resAttrs map[string]any, scope *commonpb.InstrumentationScope, name string, attrs map[string]any) (controlapi.AISource, bool) {
	if strings.HasPrefix(name, "gemini_cli.") || strings.Contains(strings.ToLower(getString(resAttrs, "service.name")), "gemini-cli") {
		return controlapi.SourceGeminiCLI, true
	}
	if strings.HasPrefix(name, "mcp.") || getString(attrs, "mcp.method.name", "mcp.session.id") != "" {
		return controlapi.SourceMCP, true
	}
	if strings.HasPrefix(name, "gen_ai.") || hasAttrPrefix(attrs, "gen_ai.") {
		return controlapi.SourceGenAI, true
	}
	if hasAttrPrefix(attrs, "mcp.") {
		return controlapi.SourceMCP, true
	}
	if hasAttrPrefix(attrs, "llm.") || hasAttrPrefix(attrs, "openinference.") {
		return controlapi.SourceGenAI, true
	}
	if scope != nil {
		lowerScope := strings.ToLower(scope.Name)
		if strings.Contains(lowerScope, "genai") || strings.Contains(lowerScope, "gen_ai") ||
			strings.Contains(lowerScope, "openai") || strings.Contains(lowerScope, "anthropic") ||
			strings.Contains(lowerScope, "langchain") || strings.Contains(lowerScope, "langgraph") ||
			strings.Contains(lowerScope, "vercel.ai") || strings.Contains(lowerScope, "mcp") {
			return controlapi.SourceGenAI, true
		}
	}
	return "", false
}

func hasAttrPrefix(attrs map[string]any, prefix string) bool {
	for k := range attrs {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

func (GenAINormalizer) NormalizeSpan(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, span *tracepb.Span) (controlapi.AIEvent, bool) {
	if span == nil {
		return controlapi.AIEvent{}, false
	}
	resAttrs := ResourceAttrs(res)
	attrs := KeyValuesToMap(span.Attributes)
	src, ok := detectGenAISource(resAttrs, scope, span.Name, attrs)
	if !ok {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  nanosToTime(span.StartTimeUnixNano),
		Source:     src,
		Name:       span.Name,
		Provider:   getString(attrs, "gen_ai.provider.name", "gen_ai.system"),
		Model:      getString(attrs, "gen_ai.response.model", "gen_ai.request.model", "llm.model_name"),
		AgentName:  getString(attrs, "gen_ai.agent.name"),
		SessionID:  getString(attrs, "gen_ai.conversation.id", "mcp.session.id", "session.id"),
		User:       getString(attrs, "enduser.id", "user.id", "user.email"),
		MCPServer:  getString(attrs, "mcp.server.name"),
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
	if cost, ok := getFloat64(attrs, "gen_ai.usage.cost", "llm.cost_usd"); ok {
		ev.CostUSD = cost
	}
	ev.Tokens = extractGenAITokens(attrs)

	op := getString(attrs, "gen_ai.operation.name")
	mcpMethod := getString(attrs, "mcp.method.name")
	toolName := getString(attrs, "gen_ai.tool.name")

	switch {
	case mcpMethod != "" || src == controlapi.SourceMCP:
		ev.EventType = controlapi.EventMCPCall
		if toolName != "" {
			ev.ToolName = toolName
		} else {
			ev.ToolName = mcpMethod
		}
	case op == "execute_tool" || toolName != "":
		ev.EventType = controlapi.EventToolCall
		if srv, t, isMCP := ParseMCPToolName(toolName); isMCP {
			ev.MCPServer = srv
			ev.ToolName = t
			ev.EventType = controlapi.EventMCPCall
		} else {
			ev.ToolName = toolName
		}
		if skill := ExtractSkillFromParams(attrs); skill != "" {
			ev.SkillName = skill
		}
	case op == "invoke_agent" || op == "create_agent" || op == "invoke_workflow":
		ev.EventType = controlapi.EventAgentInvoke
	case op == "chat" || op == "text_completion" || op == "generate_content":
		ev.EventType = controlapi.EventChat
	default:
		ev.EventType = controlapi.EventOther
	}

	return ev, true
}

func (GenAINormalizer) NormalizeLog(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, rec *logspb.LogRecord) (controlapi.AIEvent, bool) {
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
	src, ok := detectGenAISource(resAttrs, scope, eventName, attrs)
	if !ok {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  nanosToTime(rec.TimeUnixNano),
		Source:     src,
		Name:       eventName,
		Provider:   getString(attrs, "gen_ai.provider.name", "gen_ai.system"),
		Model:      getString(attrs, "gen_ai.response.model", "gen_ai.request.model", "model"),
		AgentName:  getString(attrs, "gen_ai.agent.name"),
		ToolName:   getString(attrs, "gen_ai.tool.name", "mcp.method.name", "tool_name"),
		MCPServer:  getString(attrs, "mcp.server.name"),
		SessionID:  getString(attrs, "gen_ai.conversation.id", "mcp.session.id", "session.id"),
		User:       getString(attrs, "enduser.id", "user.id", "user.email"),
		Severity:   rec.SeverityText,
		TraceID:    hex.EncodeToString(rec.TraceId),
		SpanID:     hex.EncodeToString(rec.SpanId),
		Resource:   resAttrs,
		Attributes: attrs,
	}
	ev.Tokens = extractGenAITokens(attrs)

	switch {
	case strings.Contains(eventName, "user.message") || strings.Contains(eventName, "user_prompt"):
		ev.EventType = controlapi.EventPrompt
		ev.Prompt = getString(attrs, "gen_ai.input.messages", "prompt")
		if ev.Prompt == "" && body != eventName {
			ev.Prompt = body
		}
	case ev.ToolName != "" || strings.Contains(eventName, "tool"):
		ev.EventType = controlapi.EventToolCall
		if srv, t, isMCP := ParseMCPToolName(ev.ToolName); isMCP {
			ev.MCPServer = srv
			ev.ToolName = t
			ev.EventType = controlapi.EventMCPCall
		}
		if skill := ExtractSkillFromParams(attrs); skill != "" {
			ev.SkillName = skill
		}
	case src == controlapi.SourceMCP:
		ev.EventType = controlapi.EventMCPCall
	case strings.Contains(eventName, "choice") || strings.Contains(eventName, "assistant"):
		ev.EventType = controlapi.EventChat
	default:
		ev.EventType = controlapi.EventOther
	}

	return ev, true
}

func (GenAINormalizer) NormalizeMetric(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, metric *metricspb.Metric, dp MetricDataPointInfo) (controlapi.AIEvent, bool) {
	if metric == nil {
		return controlapi.AIEvent{}, false
	}
	resAttrs := ResourceAttrs(res)
	src, ok := detectGenAISource(resAttrs, scope, metric.Name, dp.Attrs)
	if !ok {
		return controlapi.AIEvent{}, false
	}

	ev := controlapi.AIEvent{
		Timestamp:  dp.Timestamp,
		Source:     src,
		EventType:  controlapi.EventMetric,
		Name:       metric.Name,
		MetricName: metric.Name,
		MetricUnit: metric.Unit,
		Provider:   getString(dp.Attrs, "gen_ai.provider.name", "gen_ai.system"),
		Model:      getString(dp.Attrs, "gen_ai.response.model", "gen_ai.request.model", "model"),
		Resource:   resAttrs,
		Attributes: dp.Attrs,
	}
	if dp.HasValue {
		ev.MetricValue = floatPtr(dp.Value)
		if metric.Name == "gen_ai.client.token.usage" {
			n := int64(dp.Value)
			tu := &controlapi.TokenUsage{Total: n}
			switch getString(dp.Attrs, "gen_ai.token.type") {
			case "input":
				tu.Input = n
			case "output":
				tu.Output = n
			}
			ev.Tokens = tu
		}
	}
	return ev, true
}

func extractGenAITokens(attrs map[string]any) *controlapi.TokenUsage {
	in, hasIn := getInt64(attrs, "gen_ai.usage.input_tokens", "llm.token_count.prompt")
	out, hasOut := getInt64(attrs, "gen_ai.usage.output_tokens", "llm.token_count.completion")
	if !hasIn && !hasOut {
		return nil
	}
	return &controlapi.TokenUsage{
		Input:  in,
		Output: out,
		Total:  in + out,
	}
}
