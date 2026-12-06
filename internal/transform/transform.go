package transform

import (
	"fmt"
	"strings"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
	"github.com/lostproperty/othello/pkg/plugin"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// Default AI model pricing (USD per 1M tokens) used when transform.estimate_cost is enabled
// and an event reports tokens without an explicit cost_usd (e.g., Codex CLI or GenAI SDKs).
var defaultModelPrices = map[string]config.ModelPriceRule{
	"claude-opus-4":   {InputPer1M: 15.0, OutputPer1M: 75.0, CacheReadPer1M: 1.5},
	"claude-sonnet-4": {InputPer1M: 3.0, OutputPer1M: 15.0, CacheReadPer1M: 0.3},
	"claude-haiku-4":  {InputPer1M: 0.8, OutputPer1M: 4.0, CacheReadPer1M: 0.08},
	"claude-3-5":      {InputPer1M: 3.0, OutputPer1M: 15.0, CacheReadPer1M: 0.3},
	"gpt-5":           {InputPer1M: 2.5, OutputPer1M: 10.0, CacheReadPer1M: 0.25},
	"gpt-4.1":         {InputPer1M: 2.0, OutputPer1M: 8.0, CacheReadPer1M: 0.5},
	"gpt-4o-mini":     {InputPer1M: 0.15, OutputPer1M: 0.6, CacheReadPer1M: 0.075},
	"gpt-4o":          {InputPer1M: 2.5, OutputPer1M: 10.0, CacheReadPer1M: 1.25},
	"o3":              {InputPer1M: 2.0, OutputPer1M: 8.0, CacheReadPer1M: 0.5},
	"o4-mini":         {InputPer1M: 1.1, OutputPer1M: 4.4, CacheReadPer1M: 0.275},
	"gemini-2.5-pro":  {InputPer1M: 1.25, OutputPer1M: 10.0, CacheReadPer1M: 0.31},
	"gemini-2.5-flash": {InputPer1M: 0.15, OutputPer1M: 0.6, CacheReadPer1M: 0.0375},
}

// Transformer applies declarative per-subscriber mutations (set, rename, delete,
// AI cost estimation) and any registered custom EventTransformer plugins.
type Transformer struct {
	enabled      bool
	set          map[string]any
	rename       map[string]string
	deleteSet    map[string]bool
	estimateCost bool
	prices       map[string]config.ModelPriceRule
	plugins      []plugin.EventTransformer
}

// NewTransformer compiles a TransformConfig into a Transformer.
func NewTransformer(cfg *config.TransformConfig) (*Transformer, error) {
	if cfg == nil {
		return &Transformer{}, nil
	}
	t := &Transformer{
		set:          make(map[string]any, len(cfg.Set)),
		rename:       make(map[string]string, len(cfg.Rename)),
		deleteSet:    make(map[string]bool, len(cfg.Delete)),
		estimateCost: cfg.EstimateCost,
		prices:       make(map[string]config.ModelPriceRule, len(defaultModelPrices)+len(cfg.ModelPrices)),
	}
	for k, v := range cfg.Set {
		t.set[k] = v
	}
	for oldK, newK := range cfg.Rename {
		t.rename[oldK] = newK
	}
	for _, k := range cfg.Delete {
		t.deleteSet[k] = true
	}
	for k, v := range defaultModelPrices {
		t.prices[strings.ToLower(k)] = v
	}
	for k, v := range cfg.ModelPrices {
		t.prices[strings.ToLower(k)] = v
	}
	for _, ref := range cfg.Plugins {
		p, err := plugin.BuildTransformer(ref.Name, ref.Options)
		if err != nil {
			return nil, fmt.Errorf("build transformer plugin %q: %w", ref.Name, err)
		}
		t.plugins = append(t.plugins, p)
	}
	t.enabled = len(t.set) > 0 || len(t.rename) > 0 || len(t.deleteSet) > 0 || t.estimateCost || len(t.plugins) > 0
	return t, nil
}

// Enabled reports whether this transformer performs any work.
func (t *Transformer) Enabled() bool { return t != nil && t.enabled }

// TransformEvent clones and transforms an AIEvent. Returns (event, keep).
func (t *Transformer) TransformEvent(ev controlapi.AIEvent) (controlapi.AIEvent, bool) {
	if !t.Enabled() {
		return ev, true
	}
	out := ev
	attrs := make(map[string]any, len(ev.Attributes)+len(t.set))
	for k, v := range ev.Attributes {
		if t.deleteSet[k] {
			continue
		}
		if newK, ok := t.rename[k]; ok {
			attrs[newK] = v
			continue
		}
		attrs[k] = v
	}
	for k, v := range t.set {
		attrs[k] = v
	}
	if len(attrs) > 0 {
		out.Attributes = attrs
	}

	if t.estimateCost && out.CostUSD == 0 && out.Tokens != nil && out.Model != "" {
		if est := t.calcCost(out.Model, out.Tokens); est > 0 {
			out.CostUSD = est
		}
	}

	for _, p := range t.plugins {
		var keep bool
		out, keep = p.TransformEvent(out)
		if !keep {
			return out, false
		}
	}
	return out, true
}

// TransformSpan applies attribute set/rename/delete on a cloned OTLP Span.
func (t *Transformer) TransformSpan(span *tracepb.Span) {
	if !t.Enabled() || span == nil {
		return
	}
	span.Attributes = t.transformKVs(span.Attributes)
}

// TransformLogRecord applies attribute set/rename/delete on a cloned OTLP LogRecord.
func (t *Transformer) TransformLogRecord(rec *logspb.LogRecord) {
	if !t.Enabled() || rec == nil {
		return
	}
	rec.Attributes = t.transformKVs(rec.Attributes)
}

func (t *Transformer) transformKVs(kvs []*commonpb.KeyValue) []*commonpb.KeyValue {
	if len(t.set) == 0 && len(t.rename) == 0 && len(t.deleteSet) == 0 {
		return kvs
	}
	out := make([]*commonpb.KeyValue, 0, len(kvs)+len(t.set))
	seen := make(map[string]int, len(kvs)+len(t.set))
	for _, kv := range kvs {
		if kv == nil || t.deleteSet[kv.Key] {
			continue
		}
		key := kv.Key
		if newK, ok := t.rename[key]; ok {
			key = newK
			kv = &commonpb.KeyValue{Key: key, Value: kv.Value}
		}
		seen[key] = len(out)
		out = append(out, kv)
	}
	for k, v := range t.set {
		av := goToAnyValue(v)
		if idx, ok := seen[k]; ok {
			out[idx] = &commonpb.KeyValue{Key: k, Value: av}
		} else {
			out = append(out, &commonpb.KeyValue{Key: k, Value: av})
		}
	}
	return out
}

func (t *Transformer) calcCost(model string, tu *controlapi.TokenUsage) float64 {
	lower := strings.ToLower(model)
	var matched config.ModelPriceRule
	bestLen := 0
	for prefix, rule := range t.prices {
		if strings.HasPrefix(lower, prefix) && len(prefix) > bestLen {
			matched = rule
			bestLen = len(prefix)
		}
	}
	if bestLen == 0 {
		return 0
	}
	return (float64(tu.Input)*matched.InputPer1M +
		float64(tu.Output)*matched.OutputPer1M +
		float64(tu.CacheRead)*matched.CacheReadPer1M) / 1_000_000.0
}

func goToAnyValue(v any) *commonpb.AnyValue {
	switch x := v.(type) {
	case string:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: x}}
	case bool:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: x}}
	case int:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(x)}}
	case int64:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: x}}
	case float64:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: x}}
	default:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("%v", x)}}
	}
}
