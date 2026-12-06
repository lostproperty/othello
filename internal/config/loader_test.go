package config

import (
	"os"
	"strings"
	"testing"
)

func TestLoadBytes_EnvExpansionAndDefaults(t *testing.T) {
	t.Setenv("TEST_VENDOR_KEY", "secret-123")

	raw := `
version: 1
# Commented secret must NOT trigger missing env error:
# api_key: "${COMMENTED_OUT_SECRET}"
subscribers:
  - name: "vendor"
    type: "otlp_http"
    endpoint: "https://otlp.example.com"
    headers:
      Authorization: "Bearer ${TEST_VENDOR_KEY}"
      X-Env: "${TEST_ENV_UNSET:-staging}"
  - name: "bucket"
    type: "jsonl_batch"
    batch_sink:
      dir: "/tmp/othello-test"
`
	cfg, hash, err := LoadBytes([]byte(raw))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if hash == "" {
		t.Fatal("expected non-empty config hash")
	}
	if !cfg.Server.ShouldDropNonAI() {
		t.Fatal("expected drop_non_ai to default to true")
	}
	if cfg.Subscribers[0].Headers["Authorization"] != "Bearer secret-123" {
		t.Fatalf("unexpected Authorization header: %q", cfg.Subscribers[0].Headers["Authorization"])
	}
	if cfg.Subscribers[0].Headers["X-Env"] != "staging" {
		t.Fatalf("expected default env expansion 'staging', got %q", cfg.Subscribers[0].Headers["X-Env"])
	}
	if cfg.Subscribers[1].BatchSink.PartitionBy != "source_and_hour" {
		t.Fatalf("expected default partition_by source_and_hour, got %q", cfg.Subscribers[1].BatchSink.PartitionBy)
	}
}

func TestLoadBytes_ValidationErrors(t *testing.T) {
	_ = os.Unsetenv("DEFINITELY_MISSING_VAR")

	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name: "missing env var",
			yaml: `
version: 1
subscribers:
  - name: "sub"
    type: "webhook"
    endpoint: "https://hooks.example.com"
    signing_secret: "${DEFINITELY_MISSING_VAR}"
`,
			wantErr: "DEFINITELY_MISSING_VAR",
		},
		{
			name: "duplicate subscriber",
			yaml: `
version: 1
subscribers:
  - name: "dup"
    type: "stdout"
  - name: "dup"
    type: "stdout"
`,
			wantErr: "duplicate subscriber name",
		},
		{
			name: "invalid regex in filter",
			yaml: `
version: 1
subscribers:
  - name: "bad-regex"
    type: "stdout"
    filter:
      field: "ai.tool.name"
      op: "regex"
      value: "[unclosed"
`,
			wantErr: "invalid regex",
		},
		{
			name: "invalid mask preset",
			yaml: `
version: 1
subscribers:
  - name: "bad-mask"
    type: "stdout"
    redact:
      mask_patterns: ["not_a_real_preset"]
`,
			wantErr: "unknown redact.mask_patterns preset",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := LoadBytes([]byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
