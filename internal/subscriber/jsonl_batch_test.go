package subscriber

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
)

func TestJSONLBatchExporter_PartitionAndGzipFlush(t *testing.T) {
	dir := t.TempDir()
	compress := true
	cfg := config.SubscriberConfig{
		Name: "warehouse",
		Type: "jsonl_batch",
		BatchSink: config.BatchSinkConfig{
			Dir:           dir,
			PartitionBy:   "source_and_hour",
			Compress:      &compress,
			MaxEvents:     2,
			FlushInterval: "5s",
		},
	}

	exp, err := NewJSONLBatchExporter(cfg, nil, nil)
	if err != nil {
		t.Fatalf("NewJSONLBatchExporter failed: %v", err)
	}

	ts := time.Date(2026, 12, 5, 14, 30, 0, 0, time.UTC)
	batch := Batch{
		Signal: controlapi.SignalLogs,
		Events: []controlapi.AIEvent{
			{
				SchemaVersion: controlapi.APIVersion,
				Timestamp:     ts,
				Source:        controlapi.SourceClaudeCode,
				EventType:     controlapi.EventSkillUsage,
				SkillName:     "plan",
			},
			{
				SchemaVersion: controlapi.APIVersion,
				Timestamp:     ts,
				Source:        controlapi.SourceClaudeCode,
				EventType:     controlapi.EventMCPCall,
				MCPServer:     "github",
				ToolName:      "list_prs",
			},
			{
				SchemaVersion: controlapi.APIVersion,
				Timestamp:     ts,
				Source:        controlapi.SourceCodex,
				EventType:     controlapi.EventToolCall,
				ToolName:      "shell",
			},
		},
	}

	if _, err := exp.Export(context.Background(), batch); err != nil {
		t.Fatalf("Export failed: %v", err)
	}
	// Close should flush the remaining 1 Codex event cleanly.
	if err := exp.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	var files []string
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".jsonl.gz") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Fatalf("expected 2 partitioned .jsonl.gz files (claude_code + codex), got %d: %v", len(files), files)
	}

	totalDecoded := 0
	for _, f := range files {
		rel, _ := filepath.Rel(dir, f)
		if !strings.Contains(rel, "dt=2026-12-05/hr=14") {
			t.Fatalf("expected Hive date/hour partition in path %q", rel)
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		gz, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("invalid gzip in %s: %v", f, err)
		}
		scanner := bufio.NewScanner(gz)
		for scanner.Scan() {
			var ev controlapi.AIEvent
			if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
				t.Fatalf("invalid AIEvent JSONL line: %v", err)
			}
			totalDecoded++
		}
		_ = gz.Close()
	}
	if totalDecoded != 3 {
		t.Fatalf("expected 3 total AIEvent records across files, got %d", totalDecoded)
	}
}
