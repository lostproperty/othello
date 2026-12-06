package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestSnowflakeSink_KeyPairJWTAndBatchInsert(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(key)
	pemStr := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))

	var mu sync.Mutex
	var statements []string
	var authHeader, tokenTypeHeader string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/statements" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		authHeader = r.Header.Get("Authorization")
		tokenTypeHeader = r.Header.Get("X-Snowflake-Authorization-Token-Type")
		if s, ok := body["statement"].(string); ok {
			statements = append(statements, s)
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"statementHandle":"01b","code":"090001"}`))
	}))
	defer srv.Close()

	sink, err := newSnowflakeSink(context.Background(), map[string]any{
		"endpoint":          srv.URL,
		"account":           "xy12345.us-east-1",
		"user":              "OTHELLO_SVC",
		"database":          "AI_ANALYTICS",
		"schema":            "PUBLIC",
		"table":             "AI_EVENTS",
		"private_key_pem":   pemStr,
		"auto_create_table": true,
		"max_events":        2,
		"flush_interval":    "1m",
	}, srv.Client())
	if err != nil {
		t.Fatalf("newSnowflakeSink failed: %v", err)
	}

	ev1 := json.RawMessage(`{"timestamp":"2026-12-07T14:00:00Z","source":"claude_code","signal":"logs","event_type":"skill_usage","skill_name":"deploy","cost_usd":0.04}`)
	ev2 := json.RawMessage(`{"timestamp":"2026-12-07T14:01:00Z","source":"codex","signal":"traces","event_type":"tool_call","tool_name":"shell","tokens":{"input":100,"output":50,"total":150}}`)

	n, err := sink.export(context.Background(), []json.RawMessage{ev1, ev2})
	if err != nil || n == 0 {
		t.Fatalf("export failed: n=%d err=%v", n, err)
	}
	if err := sink.close(context.Background()); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if !strings.HasPrefix(authHeader, "Bearer ") || len(strings.Split(strings.TrimPrefix(authHeader, "Bearer "), ".")) != 3 {
		t.Fatalf("expected valid 3-part RS256 JWT Bearer header, got %q", authHeader)
	}
	if tokenTypeHeader != "KEYPAIR_JWT" {
		t.Fatalf("expected KEYPAIR_JWT header, got %q", tokenTypeHeader)
	}
	if len(statements) != 2 {
		t.Fatalf("expected 2 SQL statements (DDL + INSERT), got %d", len(statements))
	}
	if !strings.Contains(statements[0], "CREATE TABLE IF NOT EXISTS AI_ANALYTICS.PUBLIC.AI_EVENTS") {
		t.Fatalf("unexpected DDL statement: %s", statements[0])
	}
	if !strings.Contains(statements[1], "INSERT INTO AI_ANALYTICS.PUBLIC.AI_EVENTS") || !strings.Contains(statements[1], "UNION ALL") {
		t.Fatalf("unexpected INSERT statement: %s", statements[1])
	}
}
