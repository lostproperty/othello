package transform

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

const redactedPlaceholder = "[REDACTED]"

var userIdentityAttributeKeys = map[string]bool{
	"user.email":        true,
	"user.id":           true,
	"user.account_uuid": true,
	"enduser.id":        true,
}

var maskPresetRegexes = map[string]*regexp.Regexp{
	"api_key":      regexp.MustCompile(`(?i)\b(sk-[a-z0-9_-]{16,}|sk-ant-[a-z0-9_-]{16,}|ghp_[a-z0-9]{20,}|gho_[a-z0-9]{20,}|xox[baprs]-[a-z0-9-]{12,}|AIza[0-9A-Za-z_-]{30,})\b`),
	"aws_key":      regexp.MustCompile(`\b(AKIA|ASIA)[0-9A-Z]{16}\b`),
	"bearer_token": regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/-]{12,}=*`),
	"private_key":  regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----`),
	"email":        regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`),
	"credit_card":  regexp.MustCompile(`\b(?:\d[ -]*?){13,16}\b`),
	"ssn":          regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`),
	"ipv4":         regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`),
}

var promptAttributeKeys = map[string]bool{
	"prompt":                   true,
	"user_prompt":              true,
	"user.prompt":              true,
	"gen_ai.input.messages":    true,
	"gen_ai.output.messages":   true,
	"gen_ai.prompt":            true,
	"gen_ai.completion":        true,
	"gen_ai.system_instructions": true,
	"llm.prompts":              true,
	"llm.completions":          true,
	"input.value":              true,
	"output.value":             true,
}

var toolContentAttributeKeys = map[string]bool{
	"tool_parameters":          true,
	"tool_input":               true,
	"tool_output":              true,
	"tool_result":              true,
	"tool_response":            true,
	"gen_ai.tool.call.arguments": true,
	"gen_ai.tool.call.result":  true,
	"arguments":                true,
	"command":                  true,
	"stdout":                   true,
	"stderr":                   true,
	"file_content":             true,
	"diff":                     true,
}

// Redactor applies AI-aware privacy scrubbing (prompts, tool payloads, user anonymization,
// secrets/PII, attribute drop/allowlists) to isolated clones for a single subscriber.
type Redactor struct {
	enabled          bool
	stripPrompts     bool
	stripToolContent bool
	anonymizeUser    bool
	anonymizeSalt    string
	dropExact        map[string]bool
	dropPrefixes     []string
	allowExact       map[string]bool
	allowPrefixes    []string
	hasAllowList     bool
	patterns         []*regexp.Regexp
}

// NewRedactor compiles a RedactConfig into a Redactor.
func NewRedactor(cfg *config.RedactConfig) (*Redactor, error) {
	if cfg == nil {
		return &Redactor{}, nil
	}
	r := &Redactor{
		stripPrompts:     cfg.StripPrompts,
		stripToolContent: cfg.StripToolContent,
		anonymizeUser:    cfg.AnonymizeUser,
		anonymizeSalt:    cfg.AnonymizeSalt,
		dropExact:        make(map[string]bool),
		allowExact:       make(map[string]bool),
	}

	for _, k := range cfg.DropAttributes {
		if strings.HasSuffix(k, "*") {
			r.dropPrefixes = append(r.dropPrefixes, strings.TrimSuffix(k, "*"))
		} else {
			r.dropExact[k] = true
		}
	}
	if len(cfg.AllowAttributes) > 0 {
		r.hasAllowList = true
		for _, k := range cfg.AllowAttributes {
			if strings.HasSuffix(k, "*") {
				r.allowPrefixes = append(r.allowPrefixes, strings.TrimSuffix(k, "*"))
			} else {
				r.allowExact[k] = true
			}
		}
	}
	for _, p := range cfg.MaskPatterns {
		re, ok := maskPresetRegexes[p]
		if !ok {
			return nil, fmt.Errorf("unknown mask preset %q", p)
		}
		r.patterns = append(r.patterns, re)
	}
	for _, cp := range cfg.CustomPatterns {
		re, err := regexp.Compile(cp)
		if err != nil {
			return nil, fmt.Errorf("compile custom mask regex %q: %w", cp, err)
		}
		r.patterns = append(r.patterns, re)
	}

	r.enabled = r.stripPrompts || r.stripToolContent || r.anonymizeUser || len(r.dropExact) > 0 || len(r.dropPrefixes) > 0 || r.hasAllowList || len(r.patterns) > 0
	return r, nil
}

func (r *Redactor) pseudonymizeUser(raw string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(r.anonymizeSalt))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.ToLower(strings.TrimSpace(raw))))
	return "usr_" + hex.EncodeToString(h.Sum(nil))[:12]
}

// Enabled reports whether this redactor performs any transformations.
func (r *Redactor) Enabled() bool {
	return r != nil && r.enabled
}

// RedactEvent returns a deep-copied, redacted AIEvent along with the number of fields modified/dropped.
func (r *Redactor) RedactEvent(ev controlapi.AIEvent) (controlapi.AIEvent, int) {
	if !r.Enabled() {
		return ev, 0
	}
	out := ev
	count := 0

	if r.stripPrompts && out.Prompt != "" {
		out.Prompt = redactedPlaceholder
		count++
	} else if out.Prompt != "" {
		masked, changed := r.maskString(out.Prompt)
		if changed {
			out.Prompt = masked
			count++
		}
	}

	if out.User != "" {
		if r.anonymizeUser {
			out.User = r.pseudonymizeUser(out.User)
			count++
		} else {
			masked, changed := r.maskString(out.User)
			if changed {
				out.User = masked
				count++
			}
		}
	}
	if out.ErrorMessage != "" {
		masked, changed := r.maskString(out.ErrorMessage)
		if changed {
			out.ErrorMessage = masked
			count++
		}
	}

	if len(ev.Attributes) > 0 {
		newAttrs := make(map[string]any, len(ev.Attributes))
		for k, v := range ev.Attributes {
			if r.shouldDropKey(k) {
				count++
				continue
			}
			if r.anonymizeUser && userIdentityAttributeKeys[k] {
				if s, ok := v.(string); ok && s != "" {
					newAttrs[k] = r.pseudonymizeUser(s)
					count++
					continue
				}
			}
			nv, c := r.redactAny(v)
			count += c
			newAttrs[k] = nv
		}
		out.Attributes = newAttrs
	}

	if len(ev.Resource) > 0 {
		newRes := make(map[string]any, len(ev.Resource))
		for k, v := range ev.Resource {
			nv, c := r.redactAny(v)
			count += c
			newRes[k] = nv
		}
		out.Resource = newRes
	}

	return out, count
}

// RedactSpan mutates a cloned OTLP Span in place according to this redactor's rules.
func (r *Redactor) RedactSpan(span *tracepb.Span) int {
	if !r.Enabled() || span == nil {
		return 0
	}
	var count int
	span.Attributes, count = r.redactKeyValues(span.Attributes)
	for _, ev := range span.Events {
		var c int
		ev.Attributes, c = r.redactKeyValues(ev.Attributes)
		count += c
	}
	return count
}

// RedactLogRecord mutates a cloned OTLP LogRecord in place according to this redactor's rules.
func (r *Redactor) RedactLogRecord(rec *logspb.LogRecord, evType controlapi.AIEventType) int {
	if !r.Enabled() || rec == nil {
		return 0
	}
	var count int
	rec.Attributes, count = r.redactKeyValues(rec.Attributes)
	if rec.Body != nil {
		if sv, ok := rec.Body.Value.(*commonpb.AnyValue_StringValue); ok {
			if r.stripPrompts && evType == controlapi.EventPrompt && !strings.HasPrefix(sv.StringValue, "claude_code.") && !strings.HasPrefix(sv.StringValue, "codex.") {
				sv.StringValue = redactedPlaceholder
				count++
			} else {
				masked, changed := r.maskString(sv.StringValue)
				if changed {
					sv.StringValue = masked
					count++
				}
			}
		}
	}
	return count
}

// RedactMetric mutates a cloned OTLP Metric's datapoint attributes in place.
func (r *Redactor) RedactMetric(m *metricspb.Metric) int {
	if !r.Enabled() || m == nil || m.Data == nil {
		return 0
	}
	count := 0
	switch d := m.Data.(type) {
	case *metricspb.Metric_Sum:
		if d.Sum != nil {
			for _, dp := range d.Sum.DataPoints {
				var c int
				dp.Attributes, c = r.redactKeyValues(dp.Attributes)
				count += c
			}
		}
	case *metricspb.Metric_Gauge:
		if d.Gauge != nil {
			for _, dp := range d.Gauge.DataPoints {
				var c int
				dp.Attributes, c = r.redactKeyValues(dp.Attributes)
				count += c
			}
		}
	case *metricspb.Metric_Histogram:
		if d.Histogram != nil {
			for _, dp := range d.Histogram.DataPoints {
				var c int
				dp.Attributes, c = r.redactKeyValues(dp.Attributes)
				count += c
			}
		}
	}
	return count
}

func (r *Redactor) redactKeyValues(kvs []*commonpb.KeyValue) ([]*commonpb.KeyValue, int) {
	if len(kvs) == 0 {
		return kvs, 0
	}
	out := make([]*commonpb.KeyValue, 0, len(kvs))
	count := 0
	for _, kv := range kvs {
		if kv == nil {
			continue
		}
		if r.shouldDropKey(kv.Key) {
			count++
			continue
		}
		if r.anonymizeUser && userIdentityAttributeKeys[kv.Key] && kv.Value != nil {
			if sv, ok := kv.Value.Value.(*commonpb.AnyValue_StringValue); ok && sv.StringValue != "" {
				sv.StringValue = r.pseudonymizeUser(sv.StringValue)
				count++
				out = append(out, kv)
				continue
			}
		}
		c := r.redactAnyValue(kv.Value)
		count += c
		out = append(out, kv)
	}
	return out, count
}

func (r *Redactor) redactAnyValue(v *commonpb.AnyValue) int {
	if v == nil || v.Value == nil {
		return 0
	}
	switch x := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		masked, changed := r.maskString(x.StringValue)
		if changed {
			x.StringValue = masked
			return 1
		}
	case *commonpb.AnyValue_ArrayValue:
		if x.ArrayValue == nil {
			return 0
		}
		c := 0
		for _, item := range x.ArrayValue.Values {
			c += r.redactAnyValue(item)
		}
		return c
	case *commonpb.AnyValue_KvlistValue:
		if x.KvlistValue == nil {
			return 0
		}
		var c int
		x.KvlistValue.Values, c = r.redactKeyValues(x.KvlistValue.Values)
		return c
	}
	return 0
}

func (r *Redactor) shouldDropKey(key string) bool {
	if r.stripPrompts && promptAttributeKeys[key] {
		return true
	}
	if r.stripToolContent && toolContentAttributeKeys[key] {
		return true
	}
	if r.dropExact[key] {
		return true
	}
	for _, p := range r.dropPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	if r.hasAllowList {
		if r.allowExact[key] {
			return false
		}
		for _, p := range r.allowPrefixes {
			if strings.HasPrefix(key, p) {
				return false
			}
		}
		return true
	}
	return false
}

func (r *Redactor) maskString(s string) (string, bool) {
	if len(r.patterns) == 0 || s == "" {
		return s, false
	}
	out := s
	changed := false
	for _, re := range r.patterns {
		if re.MatchString(out) {
			out = re.ReplaceAllString(out, redactedPlaceholder)
			changed = true
		}
	}
	return out, changed
}

func (r *Redactor) redactAny(v any) (any, int) {
	switch x := v.(type) {
	case string:
		masked, changed := r.maskString(x)
		if changed {
			return masked, 1
		}
		return x, 0
	case map[string]any:
		m := make(map[string]any, len(x))
		c := 0
		for k, val := range x {
			if r.shouldDropKey(k) {
				c++
				continue
			}
			nv, nc := r.redactAny(val)
			c += nc
			m[k] = nv
		}
		return m, c
	case []any:
		arr := make([]any, len(x))
		c := 0
		for i, item := range x {
			nv, nc := r.redactAny(item)
			c += nc
			arr[i] = nv
		}
		return arr, c
	default:
		return v, 0
	}
}
