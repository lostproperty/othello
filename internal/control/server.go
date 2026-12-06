package control

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/internal/pipeline"
	"github.com/lostproperty/othello/internal/tap"
	"github.com/lostproperty/othello/pkg/controlapi"
)

// Server exposes Othello's local Control & Live-Tap HTTP API (:4319).
type Server struct {
	server *http.Server
	lis    net.Listener
	engine *pipeline.Engine
	token  string
}

// NewHandler builds an http.Handler for Othello's Control API without binding its own port
// (used by single-port cloud mode on $PORT).
func NewHandler(token string, engine *pipeline.Engine) http.Handler {
	s := &Server{
		engine: engine,
		token:  token,
	}
	mux := http.NewServeMux()
	s.registerRoutes(mux)
	return mux
}

// NewServer binds the Control API HTTP listener.
func NewServer(addr string, token string, engine *pipeline.Engine) (*Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &Server{
		lis:    lis,
		engine: engine,
		token:  token,
	}

	mux := http.NewServeMux()
	s.registerRoutes(mux)

	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

func (s *Server) registerRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/metrics", s.withAuth(s.handleMetrics))
	mux.HandleFunc("/v1/stats", s.withAuth(s.handleStats))
	mux.HandleFunc("/v1/subscribers", s.withAuth(s.handleSubscribers))
	mux.HandleFunc("/v1/config", s.withAuth(s.handleConfig))
	mux.HandleFunc("/v1/config/validate", s.withAuth(s.handleConfigValidate))
	mux.HandleFunc("/v1/dry-run", s.withAuth(s.handleDryRun))
	mux.HandleFunc("/v1/tap", s.withAuth(s.handleTap))
}

// Addr returns the bound listener address.
func (s *Server) Addr() string { return s.lis.Addr().String() }

// Serve starts serving Control API requests.
func (s *Server) Serve() error {
	err := s.server.Serve(s.lis)
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown gracefully drains the Control API server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "api_version": controlapi.APIVersion})
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	cfg, hash := s.engine.ActiveConfig()
	if cfg == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "config_hash": hash})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, s.engine.Stats())
}

func (s *Server) handleSubscribers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"api_version": controlapi.APIVersion,
		"subscribers": s.engine.ListSubscribers(),
	})
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw, hash, err := s.engine.ActiveConfigYAML()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	w.Header().Set("X-Othello-Config-Hash", hash)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *Server) handleConfigValidate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 2*1024*1024))
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}
	cfg, hash, err := config.LoadBytes(body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, controlapi.ValidationResult{
			Valid:  false,
			Errors: []string{err.Error()},
		})
		return
	}
	writeJSON(w, http.StatusOK, controlapi.ValidationResult{
		Valid:       true,
		ConfigHash:  hash,
		Subscribers: len(cfg.Subscribers),
	})
}

func (s *Server) handleDryRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req controlapi.DryRunRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("invalid JSON: %v", err), http.StatusBadRequest)
		return
	}
	resp, err := s.engine.DryRun(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTap(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	q := r.URL.Query()
	f := tap.Filter{
		Source:     q.Get("source"),
		EventType:  q.Get("event_type"),
		Signal:     q.Get("signal"),
		Subscriber: q.Get("subscriber"),
	}
	ch, unsub := s.engine.TapBroker().Subscribe(f, 128)
	defer unsub()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, ": connected to othello live tap\n\n")
	flusher.Flush()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			_, _ = fmt.Fprintf(w, ": keepalive\n\n")
			flusher.Flush()
		case ev, ok := <-ch:
			if !ok {
				return
			}
			b, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			_, _ = fmt.Fprintf(w, "event: tap\ndata: %s\n\n", b)
			flusher.Flush()
		}
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	snap := s.engine.Stats()
	var b strings.Builder

	fmt.Fprintf(&b, "# HELP othello_items_received_total Total OTLP items ingested.\n")
	fmt.Fprintf(&b, "# TYPE othello_items_received_total counter\n")
	fmt.Fprintf(&b, "othello_items_received_total %d\n", snap.TotalReceived)

	fmt.Fprintf(&b, "# HELP othello_ai_items_total Total AI telemetry items classified.\n")
	fmt.Fprintf(&b, "# TYPE othello_ai_items_total counter\n")
	fmt.Fprintf(&b, "othello_ai_items_total %d\n", snap.TotalAI)

	fmt.Fprintf(&b, "# HELP othello_non_ai_items_total Total non-AI telemetry items observed.\n")
	fmt.Fprintf(&b, "# TYPE othello_non_ai_items_total counter\n")
	fmt.Fprintf(&b, "othello_non_ai_items_total %d\n", snap.TotalNonAI)

	sources := sortedKeys(snap.BySource)
	if len(sources) > 0 {
		fmt.Fprintf(&b, "# HELP othello_ai_source_items_total AI telemetry items by framework source.\n")
		fmt.Fprintf(&b, "# TYPE othello_ai_source_items_total counter\n")
		for _, src := range sources {
			fmt.Fprintf(&b, "othello_ai_source_items_total{source=%q} %d\n", src, snap.BySource[src])
		}
	}

	fmt.Fprintf(&b, "# HELP othello_subscriber_forwarded_total Items forwarded per subscriber.\n")
	fmt.Fprintf(&b, "# TYPE othello_subscriber_forwarded_total counter\n")
	for _, sub := range snap.Subscribers {
		fmt.Fprintf(&b, "othello_subscriber_forwarded_total{subscriber=%q,type=%q} %d\n", sub.Name, sub.Type, sub.Forwarded)
	}

	fmt.Fprintf(&b, "# HELP othello_subscriber_filtered_total Items filtered out per subscriber.\n")
	fmt.Fprintf(&b, "# TYPE othello_subscriber_filtered_total counter\n")
	for _, sub := range snap.Subscribers {
		fmt.Fprintf(&b, "othello_subscriber_filtered_total{subscriber=%q,type=%q} %d\n", sub.Name, sub.Type, sub.FilteredOut)
	}

	fmt.Fprintf(&b, "# HELP othello_subscriber_redacted_fields_total Fields scrubbed per subscriber.\n")
	fmt.Fprintf(&b, "# TYPE othello_subscriber_redacted_fields_total counter\n")
	for _, sub := range snap.Subscribers {
		fmt.Fprintf(&b, "othello_subscriber_redacted_fields_total{subscriber=%q,type=%q} %d\n", sub.Name, sub.Type, sub.RedactedFields)
	}

	fmt.Fprintf(&b, "# HELP othello_subscriber_export_errors_total Export failures per subscriber.\n")
	fmt.Fprintf(&b, "# TYPE othello_subscriber_export_errors_total counter\n")
	for _, sub := range snap.Subscribers {
		fmt.Fprintf(&b, "othello_subscriber_export_errors_total{subscriber=%q,type=%q} %d\n", sub.Name, sub.Type, sub.ExportErrors)
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}

func sortedKeys(m map[string]uint64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
