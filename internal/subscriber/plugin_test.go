package subscriber

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
)

func TestWebhookExporter_BodyTemplateForSlack(t *testing.T) {
	var gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewWebhookExporter(config.SubscriberConfig{
		Name:     "slack-alerts",
		Type:     "webhook",
		Endpoint: srv.URL,
		Webhook: config.WebhookConfig{
			Format:       "normalized_ai",
			BodyTemplate: `{"text": {{printf "[%s] mcp=%s tool=%s skill=%s" .Source .MCPServer .ToolName .SkillName | json}}}`,
		},
	})
	if err != nil {
		t.Fatalf("NewWebhookExporter failed: %v", err)
	}
	defer exp.Close(context.Background())

	_, err = exp.Export(context.Background(), Batch{
		Signal: controlapi.SignalLogs,
		Events: []controlapi.AIEvent{{
			Source:    controlapi.SourceClaudeCode,
			MCPServer: "github",
			ToolName:  "create_pull_request",
			SkillName: "ship",
		}},
	})
	if err != nil {
		t.Fatalf("Export failed: %v", err)
	}

	var parsed map[string]string
	if err := json.Unmarshal([]byte(gotBody), &parsed); err != nil {
		t.Fatalf("invalid rendered JSON %q: %v", gotBody, err)
	}
	want := "[claude_code] mcp=github tool=create_pull_request skill=ship"
	if parsed["text"] != want {
		t.Fatalf("expected %q, got %q", want, parsed["text"])
	}
}

func TestExecExporter_PipesNDJSON(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "captured.ndjson")
	exp, err := NewExecExporter(config.SubscriberConfig{
		Name: "cat-bridge",
		Type: "exec",
		Exec: config.ExecConfig{
			Command: "/bin/sh",
			Args:    []string{"-c", "cat > " + outFile},
		},
	}, nil)
	if err != nil {
		t.Fatalf("NewExecExporter failed: %v", err)
	}

	_, err = exp.Export(context.Background(), Batch{
		Signal: controlapi.SignalLogs,
		Events: []controlapi.AIEvent{
			{Source: controlapi.SourceClaudeCode, ToolName: "Bash"},
			{Source: controlapi.SourceCodex, ToolName: "shell"},
		},
	})
	if err != nil {
		t.Fatalf("Exec Export failed: %v", err)
	}

	raw, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 NDJSON lines, got %d: %s", len(lines), string(raw))
	}
}

func TestExternalPluginSink_TerraformStyleDiscoveryAndProtocol(t *testing.T) {
	pluginDir := t.TempDir()
	captureFile := filepath.Join(t.TempDir(), "plugin-captured.log")

	// Create a tiny executable script `othello-sink-mockbus` speaking Othello's
	// persistent stdin/stdout JSON plugin protocol (proving language-agnostic plugins!).
	pluginBin := filepath.Join(pluginDir, "othello-sink-mockbus")
	script := `#!/usr/bin/env python3
import sys, json

capture = ""
for line in sys.stdin:
    req = json.loads(line)
    op = req.get("op")
    if op == "init":
        capture = req.get("options", {}).get("capture_file", "")
        print(json.dumps({"ok": True}), flush=True)
    elif op == "export":
        events = req.get("events", [])
        with open(capture, "a") as f:
            for ev in events:
                f.write(json.dumps(ev) + "\n")
        print(json.dumps({"ok": True, "bytes_out": len(line)}), flush=True)
    elif op == "close":
        print(json.dumps({"ok": True}), flush=True)
        break
`
	if err := os.WriteFile(pluginBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	sink, err := Build(config.SubscriberConfig{
		Name: "my-bus",
		Type: "mockbus",
		Options: map[string]any{
			"capture_file": captureFile,
		},
	}, []string{pluginDir}, nil)
	if err != nil {
		t.Fatalf("Build external plugin failed: %v", err)
	}

	n, err := sink.Export(context.Background(), Batch{
		Signal: controlapi.SignalLogs,
		Events: []controlapi.AIEvent{
			{Source: controlapi.SourceClaudeCode, MCPServer: "github", ToolName: "merge_pr"},
		},
	})
	if err != nil || n == 0 {
		t.Fatalf("Export via external plugin failed: n=%d err=%v", n, err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("Close external plugin failed: %v", err)
	}

	raw, err := os.ReadFile(captureFile)
	if err != nil {
		t.Fatal(err)
	}
	var gotEv controlapi.AIEvent
	if err := json.Unmarshal(raw, &gotEv); err != nil {
		t.Fatalf("invalid captured AIEvent JSON %q: %v", string(raw), err)
	}
	if gotEv.MCPServer != "github" || gotEv.ToolName != "merge_pr" {
		t.Fatalf("expected mcp_server=github tool_name=merge_pr, got %+v", gotEv)
	}
}
