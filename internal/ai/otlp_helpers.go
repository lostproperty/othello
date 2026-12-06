package ai

import (
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// KeyValuesToMap converts OTLP KeyValue attributes into a plain Go map.
func KeyValuesToMap(kvs []*commonpb.KeyValue) map[string]any {
	if len(kvs) == 0 {
		return nil
	}
	out := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		if kv == nil || kv.Key == "" {
			continue
		}
		out[kv.Key] = AnyValueToGo(kv.Value)
	}
	return out
}

// ResourceAttrs extracts attributes from an OTLP Resource safely.
func ResourceAttrs(res *resourcepb.Resource) map[string]any {
	if res == nil {
		return nil
	}
	return KeyValuesToMap(res.Attributes)
}

// AnyValueToGo converts an OTLP AnyValue into a JSON-friendly Go value.
func AnyValueToGo(v *commonpb.AnyValue) any {
	if v == nil || v.Value == nil {
		return nil
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue
	case *commonpb.AnyValue_IntValue:
		return x.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return x.DoubleValue
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(x.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		if x.ArrayValue == nil {
			return []any{}
		}
		arr := make([]any, 0, len(x.ArrayValue.Values))
		for _, item := range x.ArrayValue.Values {
			arr = append(arr, AnyValueToGo(item))
		}
		return arr
	case *commonpb.AnyValue_KvlistValue:
		if x.KvlistValue == nil {
			return map[string]any{}
		}
		return KeyValuesToMap(x.KvlistValue.Values)
	default:
		return nil
	}
}

func getString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if m == nil {
			return ""
		}
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch s := v.(type) {
		case string:
			if s != "" {
				return s
			}
		case int64:
			return strconv.FormatInt(s, 10)
		case float64:
			return strconv.FormatFloat(s, 'f', -1, 64)
		case bool:
			return strconv.FormatBool(s)
		}
	}
	return ""
}

func getInt64(m map[string]any, keys ...string) (int64, bool) {
	for _, k := range keys {
		if m == nil {
			return 0, false
		}
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case int64:
			return n, true
		case int:
			return int64(n), true
		case float64:
			return int64(n), true
		case string:
			if parsed, err := strconv.ParseInt(n, 10, 64); err == nil {
				return parsed, true
			}
			if parsedF, err := strconv.ParseFloat(n, 64); err == nil {
				return int64(parsedF), true
			}
		}
	}
	return 0, false
}

func getFloat64(m map[string]any, keys ...string) (float64, bool) {
	for _, k := range keys {
		if m == nil {
			return 0, false
		}
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return n, true
		case int64:
			return float64(n), true
		case int:
			return float64(n), true
		case string:
			if parsed, err := strconv.ParseFloat(n, 64); err == nil {
				return parsed, true
			}
		}
	}
	return 0, false
}

func getBool(m map[string]any, keys ...string) (bool, bool) {
	for _, k := range keys {
		if m == nil {
			return false, false
		}
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch b := v.(type) {
		case bool:
			return b, true
		case string:
			if parsed, err := strconv.ParseBool(b); err == nil {
				return parsed, true
			}
		}
	}
	return false, false
}

func boolPtr(b bool) *bool { return &b }

func floatPtr(f float64) *float64 { return &f }

func nanosToTime(nanos uint64) time.Time {
	if nanos == 0 {
		return time.Now().UTC()
	}
	return time.Unix(0, int64(nanos)).UTC()
}

func spanDurationMs(span *tracepb.Span) float64 {
	if span == nil || span.EndTimeUnixNano <= span.StartTimeUnixNano {
		return 0
	}
	return float64(span.EndTimeUnixNano-span.StartTimeUnixNano) / float64(time.Millisecond)
}

func logBodyString(rec *logspb.LogRecord) string {
	if rec == nil || rec.Body == nil {
		return ""
	}
	v := AnyValueToGo(rec.Body)
	if s, ok := v.(string); ok {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// ParseMCPToolName extracts (mcpServer, toolName) from MCP naming conventions like
// "mcp__github__create_pull_request" or "mcp.github.create_pull_request".
func ParseMCPToolName(raw string) (server string, tool string, isMCP bool) {
	if strings.HasPrefix(raw, "mcp__") {
		rest := strings.TrimPrefix(raw, "mcp__")
		parts := strings.SplitN(rest, "__", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			return parts[0], parts[1], true
		}
	}
	if strings.HasPrefix(raw, "mcp.") {
		rest := strings.TrimPrefix(raw, "mcp.")
		parts := strings.SplitN(rest, ".", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			return parts[0], parts[1], true
		}
	}
	return "", raw, false
}

// ExtractSkillFromParams attempts to extract a skill name from tool parameter JSON or maps.
func ExtractSkillFromParams(attrs map[string]any) string {
	if s := getString(attrs, "skill", "skill_name", "ai.skill.name", "command"); s != "" {
		return strings.TrimPrefix(s, "/")
	}
	for _, key := range []string{"tool_parameters", "tool_input", "gen_ai.tool.call.arguments", "arguments"} {
		raw, ok := attrs[key]
		if !ok || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case map[string]any:
			if s := getString(v, "skill", "skill_name", "name"); s != "" {
				return strings.TrimPrefix(s, "/")
			}
		case string:
			trimmed := strings.TrimSpace(v)
			if strings.HasPrefix(trimmed, "{") {
				var parsed map[string]any
				if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
					if s := getString(parsed, "skill", "skill_name", "name"); s != "" {
						return strings.TrimPrefix(s, "/")
					}
				}
			}
		}
	}
	return ""
}

// MetricDataPointInfo summarizes the first/aggregated datapoint of an OTLP Metric.
type MetricDataPointInfo struct {
	Timestamp time.Time
	Value     float64
	HasValue  bool
	Attrs     map[string]any
}

// ExtractMetricDataPoints pulls individual datapoints from an OTLP Metric (Sum, Gauge, Histogram).
func ExtractMetricDataPoints(m *metricspb.Metric) []MetricDataPointInfo {
	if m == nil || m.Data == nil {
		return nil
	}
	var out []MetricDataPointInfo
	switch d := m.Data.(type) {
	case *metricspb.Metric_Sum:
		if d.Sum == nil {
			return nil
		}
		for _, dp := range d.Sum.DataPoints {
			out = append(out, numberDataPoint(dp))
		}
	case *metricspb.Metric_Gauge:
		if d.Gauge == nil {
			return nil
		}
		for _, dp := range d.Gauge.DataPoints {
			out = append(out, numberDataPoint(dp))
		}
	case *metricspb.Metric_Histogram:
		if d.Histogram == nil {
			return nil
		}
		for _, dp := range d.Histogram.DataPoints {
			val := 0.0
			hasVal := false
			if dp.Sum != nil {
				val = *dp.Sum
				hasVal = true
			} else if dp.Count > 0 {
				val = float64(dp.Count)
				hasVal = true
			}
			out = append(out, MetricDataPointInfo{
				Timestamp: nanosToTime(dp.TimeUnixNano),
				Value:     val,
				HasValue:  hasVal,
				Attrs:     KeyValuesToMap(dp.Attributes),
			})
		}
	}
	return out
}

func numberDataPoint(dp *metricspb.NumberDataPoint) MetricDataPointInfo {
	if dp == nil {
		return MetricDataPointInfo{}
	}
	val := 0.0
	hasVal := false
	switch v := dp.Value.(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		val = v.AsDouble
		hasVal = true
	case *metricspb.NumberDataPoint_AsInt:
		val = float64(v.AsInt)
		hasVal = true
	}
	return MetricDataPointInfo{
		Timestamp: nanosToTime(dp.TimeUnixNano),
		Value:     val,
		HasValue:  hasVal,
		Attrs:     KeyValuesToMap(dp.Attributes),
	}
}
