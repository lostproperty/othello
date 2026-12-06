package filter

import (
	"testing"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
)

func TestMatcher_UnifiedAIFieldsAndCombinators(t *testing.T) {
	rule := &config.FilterRule{
		All: []config.FilterRule{
			{Field: "ai.source", Op: "in", Value: []any{"claude_code", "codex"}},
			{
				Any: []config.FilterRule{
					{Field: "ai.event_type", Op: "eq", Value: "skill_usage"},
					{Field: "ai.cost_usd", Op: "gt", Value: 0.05},
					{Field: "ai.tool.name", Op: "regex", Value: "^(Bash|shell)$"},
				},
			},
			{
				Not: &config.FilterRule{Field: "resource.env", Op: "eq", Value: "test"},
			},
		},
	}

	m, err := Compile(rule)
	if err != nil {
		t.Fatalf("compile failed: %v", err)
	}

	matchEv := &controlapi.AIEvent{
		Source:    controlapi.SourceClaudeCode,
		EventType: controlapi.EventToolCall,
		ToolName:  "Bash",
		Resource:  map[string]any{"env": "prod"},
	}
	if !m.Match(matchEv) {
		t.Fatal("expected Bash prod event to match")
	}

	blockedEnv := &controlapi.AIEvent{
		Source:    controlapi.SourceClaudeCode,
		EventType: controlapi.EventToolCall,
		ToolName:  "Bash",
		Resource:  map[string]any{"env": "test"},
	}
	if m.Match(blockedEnv) {
		t.Fatal("expected test env event to be excluded by NOT rule")
	}

	highCostCodex := &controlapi.AIEvent{
		Source:    controlapi.SourceCodex,
		EventType: controlapi.EventAPIRequest,
		CostUSD:   0.12,
		Resource:  map[string]any{"env": "prod"},
	}
	if !m.Match(highCostCodex) {
		t.Fatal("expected high-cost codex event to match")
	}

	lowCostRead := &controlapi.AIEvent{
		Source:    controlapi.SourceClaudeCode,
		EventType: controlapi.EventToolCall,
		ToolName:  "Read",
		CostUSD:   0.01,
		Resource:  map[string]any{"env": "prod"},
	}
	if m.Match(lowCostRead) {
		t.Fatal("expected low-cost Read event not to match")
	}
}

func TestMatcher_SeverityOrdering(t *testing.T) {
	m, err := Compile(&config.FilterRule{
		Field: "log.severity",
		Op:    "gte",
		Value: "WARN",
	})
	if err != nil {
		t.Fatal(err)
	}
	if m.Match(&controlapi.AIEvent{Severity: "INFO"}) {
		t.Fatal("INFO should not satisfy >= WARN")
	}
	if !m.Match(&controlapi.AIEvent{Severity: "ERROR"}) {
		t.Fatal("ERROR should satisfy >= WARN")
	}
}
