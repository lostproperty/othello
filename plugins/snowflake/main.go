// Command othello-sink-snowflake is the official Othello external sink plugin for Snowflake.
//
// It uses Snowflake's SQL REST API v2 (/api/v2/statements) in pure Go (zero CGO,
// zero external dependencies), supporting both Key-Pair JWT RS256 authentication
// (options.private_key_path / options.private_key_pem) and Programmatic Access
// Token / OAuth Bearer auth (options.token).
//
// Events are buffered by count/interval and inserted into a structured + VARIANT
// table so teams can query typed AI columns (SOURCE, TOOL_NAME, SKILL_NAME,
// MCP_SERVER, COST_USD) alongside raw JSON attributes.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

type pluginRequest struct {
	Op         string            `json:"op"`
	Subscriber string            `json:"subscriber,omitempty"`
	Type       string            `json:"type,omitempty"`
	Options    map[string]any    `json:"options,omitempty"`
	Signal     string            `json:"signal,omitempty"`
	Events     []json.RawMessage `json:"events,omitempty"`
}

type pluginResponse struct {
	OK       bool   `json:"ok"`
	BytesOut int    `json:"bytes_out,omitempty"`
	Error    string `json:"error,omitempty"`
}

type aiEventRow struct {
	Timestamp  time.Time `json:"timestamp"`
	Source     string    `json:"source"`
	Signal     string    `json:"signal"`
	EventType  string    `json:"event_type"`
	SessionID  string    `json:"session_id"`
	User       string    `json:"user"`
	Model      string    `json:"model"`
	ToolName   string    `json:"tool_name"`
	SkillName  string    `json:"skill_name"`
	MCPServer  string    `json:"mcp_server"`
	Decision   string    `json:"decision"`
	DurationMs float64   `json:"duration_ms"`
	CostUSD    float64   `json:"cost_usd"`
	Tokens     *struct {
		Input  int64 `json:"input"`
		Output int64 `json:"output"`
		Total  int64 `json:"total"`
	} `json:"tokens"`
}

var safeIdentRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*$`)

type snowflakeSink struct {
	endpoint        string
	account         string
	user            string
	database        string
	schema          string
	table           string
	warehouse       string
	role            string
	token           string
	tokenType       string // "KEYPAIR_JWT" | "OAUTH" | "PROGRAMMATIC_ACCESS_TOKEN"
	privateKey      *rsa.PrivateKey
	pubKeyFP        string
	maxEvents       int
	flushInterval   time.Duration
	autoCreateTable bool
	client          *http.Client

	mu     sync.Mutex
	buffer []json.RawMessage
	stopCh chan struct{}
	doneCh chan struct{}
}

func newSnowflakeSink(ctx context.Context, opts map[string]any, httpClient *http.Client) (*snowflakeSink, error) {
	account := optString(opts, "account", "")
	endpoint := optString(opts, "endpoint", "")
	if endpoint == "" {
		if account == "" {
			return nil, fmt.Errorf("options.account (e.g. xy12345.us-east-1) or options.endpoint is required")
		}
		endpoint = fmt.Sprintf("https://%s.snowflakecomputing.com", strings.ToLower(account))
	}
	endpoint = strings.TrimRight(endpoint, "/")

	database := optString(opts, "database", "")
	schema := optString(opts, "schema", "PUBLIC")
	table := optString(opts, "table", "AI_EVENTS")
	if database == "" {
		return nil, fmt.Errorf("options.database is required")
	}
	for label, ident := range map[string]string{"database": database, "schema": schema, "table": table} {
		if !safeIdentRe.MatchString(ident) {
			return nil, fmt.Errorf("invalid Snowflake %s identifier %q", label, ident)
		}
	}

	token := optString(opts, "token", "")
	user := optString(opts, "user", "")
	privKeyPath := optString(opts, "private_key_path", "")
	privKeyPEM := optString(opts, "private_key_pem", "")

	var privKey *rsa.PrivateKey
	var pubKeyFP string
	tokenType := optString(opts, "token_type", "PROGRAMMATIC_ACCESS_TOKEN")

	if token == "" {
		if privKeyPEM == "" && privKeyPath != "" {
			raw, err := os.ReadFile(privKeyPath)
			if err != nil {
				return nil, fmt.Errorf("read options.private_key_path: %w", err)
			}
			privKeyPEM = string(raw)
		}
		if privKeyPEM == "" {
			return nil, fmt.Errorf("either options.token or options.private_key_path/private_key_pem is required")
		}
		if user == "" || account == "" {
			return nil, fmt.Errorf("options.account and options.user are required for key-pair JWT auth")
		}
		var err error
		privKey, pubKeyFP, err = parseRSAPrivateKey(privKeyPEM)
		if err != nil {
			return nil, err
		}
		tokenType = "KEYPAIR_JWT"
	}

	maxEvents := optInt(opts, "max_events", 200)
	flushStr := optString(opts, "flush_interval", "15s")
	flushInterval, err := time.ParseDuration(flushStr)
	if err != nil || flushInterval <= 0 {
		return nil, fmt.Errorf("invalid options.flush_interval %q", flushStr)
	}

	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}

	s := &snowflakeSink{
		endpoint:        endpoint,
		account:         strings.ToUpper(strings.Split(account, ".")[0]),
		user:            strings.ToUpper(user),
		database:        database,
		schema:          schema,
		table:           table,
		warehouse:       optString(opts, "warehouse", ""),
		role:            optString(opts, "role", ""),
		token:           token,
		tokenType:       tokenType,
		privateKey:      privKey,
		pubKeyFP:        pubKeyFP,
		maxEvents:       maxEvents,
		flushInterval:   flushInterval,
		autoCreateTable: optBool(opts, "auto_create_table", false),
		client:          httpClient,
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
	}

	if s.autoCreateTable {
		if err := s.ensureTable(ctx); err != nil {
			return nil, fmt.Errorf("auto_create_table failed: %w", err)
		}
	}

	go s.flushLoop()
	return s, nil
}

func (s *snowflakeSink) ensureTable(ctx context.Context) error {
	ddl := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s.%s (
  EVENT_TS TIMESTAMP_TZ,
  SOURCE VARCHAR,
  SIGNAL VARCHAR,
  EVENT_TYPE VARCHAR,
  SESSION_ID VARCHAR,
  USER_ID VARCHAR,
  MODEL VARCHAR,
  TOOL_NAME VARCHAR,
  SKILL_NAME VARCHAR,
  MCP_SERVER VARCHAR,
  DECISION VARCHAR,
  DURATION_MS DOUBLE,
  COST_USD DOUBLE,
  TOKENS_INPUT BIGINT,
  TOKENS_OUTPUT BIGINT,
  TOKENS_TOTAL BIGINT,
  RAW_EVENT VARIANT
)`, s.database, s.schema, s.table)
	_, err := s.execSQL(ctx, ddl, nil)
	return err
}

func (s *snowflakeSink) flushLoop() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if _, err := s.flush(context.Background()); err != nil {
				fmt.Fprintf(os.Stderr, "[othello-sink-snowflake] periodic flush error: %v\n", err)
			}
		case <-s.stopCh:
			return
		}
	}
}

func (s *snowflakeSink) export(ctx context.Context, events []json.RawMessage) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	var batch []json.RawMessage
	s.mu.Lock()
	s.buffer = append(s.buffer, events...)
	if len(s.buffer) >= s.maxEvents {
		batch = s.buffer
		s.buffer = nil
	}
	s.mu.Unlock()

	if len(batch) > 0 {
		return s.insertBatch(ctx, batch)
	}
	return 0, nil
}

func (s *snowflakeSink) flush(ctx context.Context) (int, error) {
	s.mu.Lock()
	if len(s.buffer) == 0 {
		s.mu.Unlock()
		return 0, nil
	}
	batch := s.buffer
	s.buffer = nil
	s.mu.Unlock()
	return s.insertBatch(ctx, batch)
}

func (s *snowflakeSink) close(ctx context.Context) error {
	close(s.stopCh)
	<-s.doneCh
	_, err := s.flush(ctx)
	return err
}

func (s *snowflakeSink) insertBatch(ctx context.Context, events []json.RawMessage) (int, error) {
	// Use Snowflake SQL API v2 positional bindings (`?` with 1-based string keys "1", "2", ...).
	// Each row binds 17 parameters safely (zero SQL injection risk).
	const colsPerRow = 17
	var selectRows []string
	bindings := make(map[string]map[string]string, len(events)*colsPerRow)
	idx := 1

	addBind := func(typ, val string) {
		bindings[fmt.Sprintf("%d", idx)] = map[string]string{"type": typ, "value": val}
		idx++
	}

	for _, raw := range events {
		var row aiEventRow
		_ = json.Unmarshal(raw, &row)
		ts := row.Timestamp.UTC()
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		var tokIn, tokOut, tokTot int64
		if row.Tokens != nil {
			tokIn = row.Tokens.Input
			tokOut = row.Tokens.Output
			tokTot = row.Tokens.Total
		}

		selectRows = append(selectRows,
			"SELECT TRY_TO_TIMESTAMP_TZ(?), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, PARSE_JSON(?)",
		)
		addBind("TEXT", ts.Format(time.RFC3339Nano))
		addBind("TEXT", row.Source)
		addBind("TEXT", row.Signal)
		addBind("TEXT", row.EventType)
		addBind("TEXT", row.SessionID)
		addBind("TEXT", row.User)
		addBind("TEXT", row.Model)
		addBind("TEXT", row.ToolName)
		addBind("TEXT", row.SkillName)
		addBind("TEXT", row.MCPServer)
		addBind("TEXT", row.Decision)
		addBind("REAL", fmt.Sprintf("%g", row.DurationMs))
		addBind("REAL", fmt.Sprintf("%g", row.CostUSD))
		addBind("FIXED", fmt.Sprintf("%d", tokIn))
		addBind("FIXED", fmt.Sprintf("%d", tokOut))
		addBind("FIXED", fmt.Sprintf("%d", tokTot))
		addBind("TEXT", string(bytes.TrimSpace(raw)))
	}

	stmt := fmt.Sprintf(
		"INSERT INTO %s.%s.%s (EVENT_TS, SOURCE, SIGNAL, EVENT_TYPE, SESSION_ID, USER_ID, MODEL, TOOL_NAME, SKILL_NAME, MCP_SERVER, DECISION, DURATION_MS, COST_USD, TOKENS_INPUT, TOKENS_OUTPUT, TOKENS_TOTAL, RAW_EVENT) %s",
		s.database, s.schema, s.table, strings.Join(selectRows, " UNION ALL "),
	)
	return s.execSQL(ctx, stmt, bindings)
}

func (s *snowflakeSink) execSQL(ctx context.Context, statement string, bindings map[string]map[string]string) (int, error) {
	payload := map[string]any{
		"statement": statement,
		"timeout":   60,
		"database":  s.database,
		"schema":    s.schema,
	}
	if s.warehouse != "" {
		payload["warehouse"] = s.warehouse
	}
	if s.role != "" {
		payload["role"] = s.role
	}
	if len(bindings) > 0 {
		payload["bindings"] = bindings
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}

	bearer, err := s.authToken()
	if err != nil {
		return 0, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint+"/api/v2/statements", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "othello-sink-snowflake/1")
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("X-Snowflake-Authorization-Token-Type", s.tokenType)

	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("snowflake SQL API returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return len(body), nil
}

func (s *snowflakeSink) authToken() (string, error) {
	if s.token != "" {
		return s.token, nil
	}
	now := time.Now().UTC()
	headerJSON, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	qualifiedUser := s.account + "." + s.user
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss": qualifiedUser + ".SHA256:" + s.pubKeyFP,
		"sub": qualifiedUser,
		"iat": now.Unix(),
		"exp": now.Add(55 * time.Minute).Unix(),
	})
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	h := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, s.privateKey, crypto.SHA256, h[:])
	if err != nil {
		return "", fmt.Errorf("sign Snowflake JWT: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parseRSAPrivateKey(pemText string) (*rsa.PrivateKey, string, error) {
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, "", fmt.Errorf("invalid PEM private key")
	}
	var rsaKey *rsa.PrivateKey
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		var ok bool
		rsaKey, ok = k.(*rsa.PrivateKey)
		if !ok {
			return nil, "", fmt.Errorf("PKCS8 key is not RSA")
		}
	} else if k, err2 := x509.ParsePKCS1PrivateKey(block.Bytes); err2 == nil {
		rsaKey = k
	} else {
		return nil, "", fmt.Errorf("parse RSA private key: %w", err)
	}
	pubDER, err := x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
	if err != nil {
		return nil, "", err
	}
	fp := sha256.Sum256(pubDER)
	return rsaKey, base64.StdEncoding.EncodeToString(fp[:]), nil
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key].(string); ok && v != "" {
		return v
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key].(bool); ok {
		return v
	}
	return def
}

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	switch v := m[key].(type) {
	case float64:
		if int(v) > 0 {
			return int(v)
		}
	case int:
		if v > 0 {
			return v
		}
	}
	return def
}

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 32*1024*1024)
	enc := json.NewEncoder(os.Stdout)

	var sink *snowflakeSink

	for sc.Scan() {
		var req pluginRequest
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
			continue
		}
		switch req.Op {
		case "init":
			var err error
			sink, err = newSnowflakeSink(context.Background(), req.Options, nil)
			if err != nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
				continue
			}
			_ = enc.Encode(pluginResponse{OK: true})
		case "export":
			if sink == nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: "plugin not initialized"})
				continue
			}
			n, err := sink.export(context.Background(), req.Events)
			if err != nil {
				_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
				continue
			}
			_ = enc.Encode(pluginResponse{OK: true, BytesOut: n})
		case "close":
			if sink != nil {
				if err := sink.close(context.Background()); err != nil {
					_ = enc.Encode(pluginResponse{OK: false, Error: err.Error()})
					return
				}
			}
			_ = enc.Encode(pluginResponse{OK: true})
			return
		default:
			_ = enc.Encode(pluginResponse{OK: false, Error: "unknown op: " + req.Op})
		}
	}
}
