// Package controlapi defines the public, versioned JSON contract shared between
// the open-source Othello AI telemetry proxy, the CLI, and external control planes
// (such as a commercial Web App or SaaS fleet manager).
package controlapi

import "time"

// APIVersion identifies the schema version of the Othello Control API.
const APIVersion = "v1"

// Signal identifies the OpenTelemetry signal type.
type Signal string

const (
	SignalTraces  Signal = "traces"
	SignalLogs    Signal = "logs"
	SignalMetrics Signal = "metrics"
)

// AISource identifies the normalized AI framework or agent origin.
type AISource string

const (
	SourceClaudeCode AISource = "claude_code"
	SourceCodex      AISource = "codex"
	SourceGenAI      AISource = "genai"
	SourceMCP        AISource = "mcp"
	SourceGeminiCLI  AISource = "gemini_cli"
	SourceUnknown    AISource = "unknown"
)

// AIEventType categorizes normalized AI telemetry events across frameworks.
type AIEventType string

const (
	EventPrompt       AIEventType = "prompt"
	EventAPIRequest   AIEventType = "api_request"
	EventAPIError     AIEventType = "api_error"
	EventToolCall     AIEventType = "tool_call"
	EventToolDecision AIEventType = "tool_decision"
	EventSkillUsage   AIEventType = "skill_usage"
	EventMCPCall      AIEventType = "mcp_call"
	EventAgentInvoke  AIEventType = "agent_invoke"
	EventChat         AIEventType = "chat"
	EventSession      AIEventType = "session"
	EventMetric       AIEventType = "metric"
	EventTurnTTFT     AIEventType = "turn_ttft"
	EventOther        AIEventType = "other"
)

// TokenUsage captures normalized LLM token counts across frameworks.
type TokenUsage struct {
	Input         int64 `json:"input,omitempty"`
	Output        int64 `json:"output,omitempty"`
	CacheRead     int64 `json:"cache_read,omitempty"`
	CacheCreation int64 `json:"cache_creation,omitempty"`
	Total         int64 `json:"total,omitempty"`
}

// AIEvent is the unified, analytics-ready representation of an AI telemetry record
// normalized from Claude Code, OpenAI Codex CLI, OTel GenAI, or MCP OTLP payloads.
type AIEvent struct {
	SchemaVersion string         `json:"schema_version"`
	Timestamp     time.Time      `json:"timestamp"`
	Source        AISource       `json:"source"`
	Signal        Signal         `json:"signal"`
	EventType     AIEventType    `json:"event_type"`
	Name          string         `json:"name,omitempty"`
	SessionID     string         `json:"session_id,omitempty"`
	TraceID       string         `json:"trace_id,omitempty"`
	SpanID        string         `json:"span_id,omitempty"`
	User          string         `json:"user,omitempty"`
	Provider      string         `json:"provider,omitempty"`
	Model         string         `json:"model,omitempty"`
	AgentName     string         `json:"agent_name,omitempty"`
	ToolName      string         `json:"tool_name,omitempty"`
	SkillName     string         `json:"skill_name,omitempty"`
	MCPServer     string         `json:"mcp_server,omitempty"`
	Decision      string         `json:"decision,omitempty"`
	DecisionSrc   string         `json:"decision_source,omitempty"`
	Success       *bool          `json:"success,omitempty"`
	ErrorMessage  string         `json:"error_message,omitempty"`
	DurationMs    float64        `json:"duration_ms,omitempty"`
	CostUSD       float64        `json:"cost_usd,omitempty"`
	Tokens        *TokenUsage    `json:"tokens,omitempty"`
	MetricName    string         `json:"metric_name,omitempty"`
	MetricValue   *float64       `json:"metric_value,omitempty"`
	MetricUnit    string         `json:"metric_unit,omitempty"`
	Prompt        string         `json:"prompt,omitempty"`
	Severity      string         `json:"severity,omitempty"`
	Resource      map[string]any `json:"resource,omitempty"`
	Attributes    map[string]any `json:"attributes,omitempty"`
}

// RouteDecision describes what a specific subscriber did with an event.
type RouteDecision string

const (
	DecisionForwarded      RouteDecision = "forwarded"
	DecisionFilteredOut    RouteDecision = "filtered"
	DecisionSampledOut     RouteDecision = "sampled_out"
	DecisionSignalDisabled RouteDecision = "signal_disabled"
	DecisionNonAIDropped   RouteDecision = "non_ai_dropped"
)

// SubscriberDecision records a subscriber's disposition and redaction count for one event.
type SubscriberDecision struct {
	Subscriber     string        `json:"subscriber"`
	Decision       RouteDecision `json:"decision"`
	RedactedFields int           `json:"redacted_fields,omitempty"`
}

// TapEvent is streamed over /v1/tap (SSE) for real-time inspection in the CLI or Web UI.
type TapEvent struct {
	Timestamp time.Time            `json:"timestamp"`
	Event     AIEvent              `json:"event"`
	Routes    []SubscriberDecision `json:"routes"`
}

// SubscriberStats captures operational and savings counters for a single subscriber.
type SubscriberStats struct {
	Name           string  `json:"name"`
	Type           string  `json:"type"`
	Received       uint64  `json:"received"`
	Forwarded      uint64  `json:"forwarded"`
	FilteredOut    uint64  `json:"filtered_out"`
	SampledOut     uint64  `json:"sampled_out"`
	RedactedFields uint64  `json:"redacted_fields"`
	QueueDropped   uint64  `json:"queue_dropped"`
	ExportErrors   uint64  `json:"export_errors"`
	BytesIn        uint64  `json:"bytes_in"`
	BytesOut       uint64  `json:"bytes_out"`
	AvgLatencyMs   float64 `json:"avg_latency_ms"`
}

// StatsSnapshot is returned by GET /v1/stats and synced to external control planes.
type StatsSnapshot struct {
	APIVersion    string            `json:"api_version"`
	UptimeSeconds int64             `json:"uptime_seconds"`
	ConfigHash    string            `json:"config_hash"`
	TotalReceived uint64            `json:"total_received"`
	TotalAI       uint64            `json:"total_ai"`
	TotalNonAI    uint64            `json:"total_non_ai"`
	BySource      map[string]uint64 `json:"by_source"`
	ByEventType   map[string]uint64 `json:"by_event_type"`
	TopTools      map[string]uint64 `json:"top_tools"`
	TopSkills     map[string]uint64 `json:"top_skills"`
	TopModels     map[string]uint64 `json:"top_models"`
	Subscribers   []SubscriberStats `json:"subscribers"`
}

// ValidationResult is returned by POST /v1/config/validate and PUT /v1/config.
type ValidationResult struct {
	Valid       bool     `json:"valid"`
	ConfigHash  string   `json:"config_hash,omitempty"`
	Errors      []string `json:"errors,omitempty"`
	Subscribers int      `json:"subscribers,omitempty"`
}

// DryRunRequest tests a candidate YAML configuration against an OTLP JSON payload
// without mutating live proxy routing.
type DryRunRequest struct {
	ConfigYAML string `json:"config_yaml,omitempty"`
	Signal     Signal `json:"signal"`
	Payload    any    `json:"payload"`
}

// DryRunItemResult shows the normalized event and per-subscriber outcome for one item.
type DryRunItemResult struct {
	IsAI            bool                 `json:"is_ai"`
	Event           AIEvent              `json:"event"`
	Routes          []SubscriberDecision `json:"routes"`
	RedactedPreview map[string]AIEvent   `json:"redacted_preview,omitempty"`
}

// DryRunResponse is returned by POST /v1/dry-run.
type DryRunResponse struct {
	TotalItems int                `json:"total_items"`
	AIItems    int                `json:"ai_items"`
	NonAIItems int                `json:"non_ai_items"`
	Results    []DryRunItemResult `json:"results"`
}
