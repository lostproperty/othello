// Package ai implements Othello's pluggable AI framework normalizers.
// Each AI tool/framework (Claude Code, OpenAI Codex CLI, OTel GenAI/MCP, etc.)
// implements the Normalizer interface to translate vendor-specific OTLP signals
// into a unified controlapi.AIEvent schema.
package ai

import (
	"encoding/hex"

	"github.com/lostproperty/othello/pkg/controlapi"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// Normalizer detects and converts OTLP items from a specific AI framework into AIEvent.
// Returning (event, true) claims the item as AI telemetry; returning (_, false) passes
// it to the next normalizer in the Registry.
type Normalizer interface {
	Name() string
	NormalizeSpan(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, span *tracepb.Span) (controlapi.AIEvent, bool)
	NormalizeLog(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, rec *logspb.LogRecord) (controlapi.AIEvent, bool)
	NormalizeMetric(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, metric *metricspb.Metric, dp MetricDataPointInfo) (controlapi.AIEvent, bool)
}

// Registry runs an ordered chain of framework normalizers against incoming OTLP telemetry.
type Registry struct {
	normalizers []Normalizer
}

// NewRegistry builds a Registry with the given ordered normalizers.
func NewRegistry(normalizers ...Normalizer) *Registry {
	return &Registry{normalizers: normalizers}
}

// DefaultRegistry returns Othello's built-in AI framework normalizers in priority order:
// Claude Code -> OpenAI Codex CLI -> OTel GenAI / MCP / Gemini CLI.
func DefaultRegistry() *Registry {
	return NewRegistry(
		ClaudeCodeNormalizer{},
		CodexNormalizer{},
		GenAINormalizer{},
	)
}

// Register appends a custom framework normalizer to the registry.
func (r *Registry) Register(n Normalizer) {
	r.normalizers = append(r.normalizers, n)
}

// NormalizeSpan runs all registered normalizers against an OTLP span.
// If none match, it returns a generic non-AI event with isAI=false.
func (r *Registry) NormalizeSpan(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, span *tracepb.Span) (controlapi.AIEvent, bool) {
	for _, n := range r.normalizers {
		if ev, ok := n.NormalizeSpan(res, scope, span); ok {
			ev.SchemaVersion = controlapi.APIVersion
			ev.Signal = controlapi.SignalTraces
			return ev, true
		}
	}
	return fallbackSpanEvent(res, span), false
}

// NormalizeLog runs all registered normalizers against an OTLP log record.
func (r *Registry) NormalizeLog(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, rec *logspb.LogRecord) (controlapi.AIEvent, bool) {
	for _, n := range r.normalizers {
		if ev, ok := n.NormalizeLog(res, scope, rec); ok {
			ev.SchemaVersion = controlapi.APIVersion
			ev.Signal = controlapi.SignalLogs
			return ev, true
		}
	}
	return fallbackLogEvent(res, rec), false
}

// NormalizeMetric runs all registered normalizers against an OTLP metric datapoint.
func (r *Registry) NormalizeMetric(res *resourcepb.Resource, scope *commonpb.InstrumentationScope, metric *metricspb.Metric, dp MetricDataPointInfo) (controlapi.AIEvent, bool) {
	for _, n := range r.normalizers {
		if ev, ok := n.NormalizeMetric(res, scope, metric, dp); ok {
			ev.SchemaVersion = controlapi.APIVersion
			ev.Signal = controlapi.SignalMetrics
			return ev, true
		}
	}
	return fallbackMetricEvent(res, metric, dp), false
}

func fallbackSpanEvent(res *resourcepb.Resource, span *tracepb.Span) controlapi.AIEvent {
	ev := controlapi.AIEvent{
		SchemaVersion: controlapi.APIVersion,
		Source:        controlapi.SourceUnknown,
		Signal:        controlapi.SignalTraces,
		EventType:     controlapi.EventOther,
		Resource:      ResourceAttrs(res),
	}
	if span != nil {
		ev.Timestamp = nanosToTime(span.StartTimeUnixNano)
		ev.Name = span.Name
		ev.TraceID = hex.EncodeToString(span.TraceId)
		ev.SpanID = hex.EncodeToString(span.SpanId)
		ev.DurationMs = spanDurationMs(span)
		ev.Attributes = KeyValuesToMap(span.Attributes)
	}
	return ev
}

func fallbackLogEvent(res *resourcepb.Resource, rec *logspb.LogRecord) controlapi.AIEvent {
	ev := controlapi.AIEvent{
		SchemaVersion: controlapi.APIVersion,
		Source:        controlapi.SourceUnknown,
		Signal:        controlapi.SignalLogs,
		EventType:     controlapi.EventOther,
		Resource:      ResourceAttrs(res),
	}
	if rec != nil {
		ev.Timestamp = nanosToTime(rec.TimeUnixNano)
		ev.Name = logBodyString(rec)
		ev.Severity = rec.SeverityText
		ev.TraceID = hex.EncodeToString(rec.TraceId)
		ev.SpanID = hex.EncodeToString(rec.SpanId)
		ev.Attributes = KeyValuesToMap(rec.Attributes)
	}
	return ev
}

func fallbackMetricEvent(res *resourcepb.Resource, metric *metricspb.Metric, dp MetricDataPointInfo) controlapi.AIEvent {
	ev := controlapi.AIEvent{
		SchemaVersion: controlapi.APIVersion,
		Source:        controlapi.SourceUnknown,
		Signal:        controlapi.SignalMetrics,
		EventType:     controlapi.EventMetric,
		Timestamp:     dp.Timestamp,
		Resource:      ResourceAttrs(res),
		Attributes:    dp.Attrs,
	}
	if metric != nil {
		ev.Name = metric.Name
		ev.MetricName = metric.Name
		ev.MetricUnit = metric.Unit
	}
	if dp.HasValue {
		ev.MetricValue = floatPtr(dp.Value)
	}
	return ev
}
