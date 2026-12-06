package transform

import (
	"math"
	"testing"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
	"github.com/lostproperty/othello/pkg/plugin"
)

type dropShortPromptPlugin struct{ minLen int }

func (p dropShortPromptPlugin) TransformEvent(ev controlapi.AIEvent) (controlapi.AIEvent, bool) {
	if ev.EventType == controlapi.EventPrompt && len(ev.Prompt) < p.minLen {
		return ev, false
	}
	return ev, true
}

func TestTransformer_SetRenameDeleteAndEstimateCost(t *testing.T) {
	plugin.RegisterTransformer("test_min_prompt", func(opts map[string]any) (plugin.EventTransformer, error) {
		return dropShortPromptPlugin{minLen: 5}, nil
	})

	tr, err := NewTransformer(&config.TransformConfig{
		Set:          map[string]any{"team": "platform", "cost_center": "CC-4200"},
		Rename:       map[string]string{"old_key": "new_key"},
		Delete:       []string{"noisy_attr"},
		EstimateCost: true,
		Plugins: []config.TransformerPluginRef{
			{Name: "test_min_prompt"},
		},
	})
	if err != nil {
		t.Fatalf("NewTransformer failed: %v", err)
	}

	ev := controlapi.AIEvent{
		Source:    controlapi.SourceCodex,
		EventType: controlapi.EventAPIRequest,
		Model:     "gpt-5-codex",
		Tokens: &controlapi.TokenUsage{
			Input:     1_000_000,
			Output:    1_000_000,
			CacheRead: 0,
			Total:     2_000_000,
		},
		Attributes: map[string]any{
			"old_key":    "hello",
			"noisy_attr": "drop-me",
		},
	}

	out, keep := tr.TransformEvent(ev)
	if !keep {
		t.Fatal("expected event to be kept")
	}
	if out.Attributes["team"] != "platform" || out.Attributes["cost_center"] != "CC-4200" {
		t.Fatalf("expected stamped tags, got %+v", out.Attributes)
	}
	if out.Attributes["new_key"] != "hello" {
		t.Fatalf("expected old_key renamed to new_key, got %+v", out.Attributes)
	}
	if _, exists := out.Attributes["noisy_attr"]; exists {
		t.Fatal("expected noisy_attr deleted")
	}
	// gpt-5 default pricing: $2.5/1M input + $10.0/1M output = $12.50
	if math.Abs(out.CostUSD-12.5) > 0.0001 {
		t.Fatalf("expected estimated cost $12.50, got %.4f", out.CostUSD)
	}

	// Custom plugin drops short prompt.
	_, keepShort := tr.TransformEvent(controlapi.AIEvent{
		EventType: controlapi.EventPrompt,
		Prompt:    "hi",
	})
	if keepShort {
		t.Fatal("expected custom transformer plugin to drop short prompt")
	}
}
