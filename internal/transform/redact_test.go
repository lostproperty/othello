package transform

import (
	"strings"
	"testing"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

func TestRedactor_AIPrivacyScrubbing(t *testing.T) {
	r, err := NewRedactor(&config.RedactConfig{
		StripPrompts:     true,
		StripToolContent: true,
		MaskPatterns:     []string{"api_key", "aws_key", "email", "bearer_token"},
	})
	if err != nil {
		t.Fatalf("NewRedactor failed: %v", err)
	}

	orig := controlapi.AIEvent{
		Source:    controlapi.SourceClaudeCode,
		EventType: controlapi.EventToolCall,
		Model:     "claude-sonnet-4-5",
		ToolName:  "Bash",
		SkillName: "deploy",
		User:      "alice@company.com",
		Prompt:    "Deploy using key sk-ant-api03-1234567890abcdef123456",
		Attributes: map[string]any{
			"tool_name":       "Bash",
			"tool_parameters": `{"command":"curl -H 'Authorization: Bearer supersecrettoken123456'"}`,
			"note":            "contact alice@company.com with AKIAIOSFODNN7EXAMPLE",
		},
	}

	redacted, count := r.RedactEvent(orig)
	if count == 0 {
		t.Fatal("expected redacted fields > 0")
	}
	if redacted.Prompt != "[REDACTED]" {
		t.Fatalf("expected prompt redacted, got %q", redacted.Prompt)
	}
	if redacted.ToolName != "Bash" || redacted.SkillName != "deploy" {
		t.Fatal("expected tool_name and skill_name to be preserved")
	}
	if _, exists := redacted.Attributes["tool_parameters"]; exists {
		t.Fatal("expected tool_parameters to be stripped")
	}
	if redacted.User != "[REDACTED]" {
		t.Fatalf("expected email in User to be masked, got %q", redacted.User)
	}
	note := redacted.Attributes["note"].(string)
	if strings.Contains(note, "alice@company.com") || strings.Contains(note, "AKIAIOSFODNN7EXAMPLE") {
		t.Fatalf("expected email and AWS key masked in note, got %q", note)
	}
	// Verify original event was NOT mutated (sibling subscriber isolation!)
	if orig.Prompt == "[REDACTED]" || orig.Attributes["tool_parameters"] == nil {
		t.Fatal("redaction must not mutate original event")
	}
}

func TestRedactor_OTLPLogRecord(t *testing.T) {
	r, err := NewRedactor(&config.RedactConfig{
		StripPrompts: true,
		MaskPatterns: []string{"api_key"},
	})
	if err != nil {
		t.Fatal(err)
	}

	rec := &logspb.LogRecord{
		Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "Refactor my auth module"}},
		Attributes: []*commonpb.KeyValue{
			{Key: "prompt", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "secret prompt"}}},
			{Key: "debug", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "using sk-proj-abcdef1234567890abcdef"}}},
			{Key: "model", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "claude-sonnet-4-5"}}},
		},
	}
	n := r.RedactLogRecord(rec, controlapi.EventPrompt)
	if n < 3 {
		t.Fatalf("expected at least 3 redactions, got %d", n)
	}
	if rec.Body.GetStringValue() != "[REDACTED]" {
		t.Fatalf("expected prompt log body redacted, got %q", rec.Body.GetStringValue())
	}
	for _, kv := range rec.Attributes {
		if kv.Key == "prompt" {
			t.Fatal("expected prompt attribute dropped")
		}
		if kv.Key == "debug" && strings.Contains(kv.Value.GetStringValue(), "sk-proj-") {
			t.Fatalf("expected api key masked, got %q", kv.Value.GetStringValue())
		}
	}
}

func TestRedactor_AnonymizeUser(t *testing.T) {
	r, err := NewRedactor(&config.RedactConfig{
		AnonymizeUser: true,
		AnonymizeSalt: "org-salt-2026",
	})
	if err != nil {
		t.Fatal(err)
	}

	ev1, c1 := r.RedactEvent(controlapi.AIEvent{
		User:       "Alice@Company.com",
		Attributes: map[string]any{"user.email": "alice@company.com"},
	})
	ev2, _ := r.RedactEvent(controlapi.AIEvent{
		User: "alice@company.com",
	})
	ev3, _ := r.RedactEvent(controlapi.AIEvent{
		User: "bob@company.com",
	})

	if c1 != 2 {
		t.Fatalf("expected 2 anonymized fields, got %d", c1)
	}
	if !strings.HasPrefix(ev1.User, "usr_") || strings.Contains(ev1.User, "alice") {
		t.Fatalf("expected pseudonymous usr_ hash, got %q", ev1.User)
	}
	if ev1.User != ev2.User || ev1.Attributes["user.email"] != ev1.User {
		t.Fatalf("expected deterministic pseudonym for same email: %q vs %q vs %v", ev1.User, ev2.User, ev1.Attributes["user.email"])
	}
	if ev1.User == ev3.User {
		t.Fatal("expected distinct pseudonyms for different users")
	}
}

func TestSampler_DeterministicTraceConsistency(t *testing.T) {
	s := NewSampler("sub-1", &config.SampleConfig{Rate: 0.5})
	ev := &controlapi.AIEvent{TraceID: "0102030405060708090a0b0c0d0e0f10"}
	first := s.Allow(ev)
	for i := 0; i < 50; i++ {
		if s.Allow(ev) != first {
			t.Fatal("expected deterministic sampling decision for same TraceID")
		}
	}
}
