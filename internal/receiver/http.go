package receiver

import (
	"compress/gzip"
	"context"
	"crypto/subtle"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// HTTPReceiver serves standard OTLP/HTTP endpoints (/v1/traces, /v1/logs, /v1/metrics)
// supporting application/x-protobuf, application/json, gzip compression, and optional Bearer auth.
type HTTPReceiver struct {
	server       *http.Server
	lis          net.Listener
	ingestor     Ingestor
	ingestToken  string
	maxRecvBytes int64
	mux          *http.ServeMux
}

// NewHTTPHandler builds an http.Handler serving /v1/traces, /v1/logs, and /v1/metrics
// without binding its own port (used by single-port cloud mode on $PORT).
func NewHTTPHandler(maxRecvBytes int, ingestToken string, ingestor Ingestor) http.Handler {
	if maxRecvBytes <= 0 {
		maxRecvBytes = 16 * 1024 * 1024
	}
	r := &HTTPReceiver{
		ingestor:     ingestor,
		ingestToken:  ingestToken,
		maxRecvBytes: int64(maxRecvBytes),
		mux:          http.NewServeMux(),
	}
	r.registerRoutes(r.mux)
	return r.mux
}

// NewHTTPReceiver binds an HTTP listener and configures OTLP/HTTP handlers.
func NewHTTPReceiver(addr string, maxRecvBytes int, ingestToken string, ingestor Ingestor) (*HTTPReceiver, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if maxRecvBytes <= 0 {
		maxRecvBytes = 16 * 1024 * 1024
	}
	r := &HTTPReceiver{
		lis:          lis,
		ingestor:     ingestor,
		ingestToken:  ingestToken,
		maxRecvBytes: int64(maxRecvBytes),
		mux:          http.NewServeMux(),
	}
	r.registerRoutes(r.mux)
	r.server = &http.Server{
		Handler:           r.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return r, nil
}

func (r *HTTPReceiver) registerRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/v1/traces", r.withIngestAuth(r.handleTraces))
	mux.HandleFunc("/v1/logs", r.withIngestAuth(r.handleLogs))
	mux.HandleFunc("/v1/metrics", r.withIngestAuth(r.handleMetrics))
}

func (r *HTTPReceiver) withIngestAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if r.ingestToken != "" {
			provided := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
			provided = strings.TrimPrefix(provided, "bearer ")
			if provided == "" {
				provided = req.Header.Get("X-Othello-Token")
			}
			if subtle.ConstantTimeCompare([]byte(provided), []byte(r.ingestToken)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		next(w, req)
	}
}

// Addr returns the bound listener address.
func (r *HTTPReceiver) Addr() string { return r.lis.Addr().String() }

// Serve starts serving OTLP/HTTP requests.
func (r *HTTPReceiver) Serve() error {
	err := r.server.Serve(r.lis)
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown gracefully drains HTTP connections.
func (r *HTTPReceiver) Shutdown(ctx context.Context) error {
	return r.server.Shutdown(ctx)
}

func (r *HTTPReceiver) handleTraces(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var pb coltracepb.ExportTraceServiceRequest
	isJSON, err := r.decodeBody(req, &pb)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.ingestor.IngestTraces(req.Context(), &pb)
	writeOTLPResponse(w, &coltracepb.ExportTraceServiceResponse{}, isJSON)
}

func (r *HTTPReceiver) handleLogs(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var pb collogspb.ExportLogsServiceRequest
	isJSON, err := r.decodeBody(req, &pb)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.ingestor.IngestLogs(req.Context(), &pb)
	writeOTLPResponse(w, &collogspb.ExportLogsServiceResponse{}, isJSON)
}

func (r *HTTPReceiver) handleMetrics(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var pb colmetricspb.ExportMetricsServiceRequest
	isJSON, err := r.decodeBody(req, &pb)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.ingestor.IngestMetrics(req.Context(), &pb)
	writeOTLPResponse(w, &colmetricspb.ExportMetricsServiceResponse{}, isJSON)
}

func (r *HTTPReceiver) decodeBody(req *http.Request, msg proto.Message) (bool, error) {
	defer req.Body.Close()
	var reader io.Reader = io.LimitReader(req.Body, r.maxRecvBytes+1)
	if strings.EqualFold(req.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return false, fmt.Errorf("invalid gzip body: %w", err)
		}
		defer gz.Close()
		reader = io.LimitReader(gz, r.maxRecvBytes+1)
	}

	raw, err := io.ReadAll(reader)
	if err != nil {
		return false, fmt.Errorf("read body: %w", err)
	}
	if int64(len(raw)) > r.maxRecvBytes {
		return false, fmt.Errorf("payload exceeds max size of %d bytes", r.maxRecvBytes)
	}

	ct := strings.ToLower(req.Header.Get("Content-Type"))
	if strings.Contains(ct, "application/json") {
		err = (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, msg)
		return true, err
	}
	// Default to protobuf per OTLP/HTTP spec.
	if err := proto.Unmarshal(raw, msg); err != nil {
		// Fallback to JSON if Content-Type was omitted but payload is JSON.
		if len(raw) > 0 && raw[0] == '{' {
			if jerr := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, msg); jerr == nil {
				return true, nil
			}
		}
		return false, fmt.Errorf("decode protobuf: %w", err)
	}
	return false, nil
}

func writeOTLPResponse(w http.ResponseWriter, resp proto.Message, isJSON bool) {
	if isJSON {
		b, _ := protojson.Marshal(resp)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)
		return
	}
	b, _ := proto.Marshal(resp)
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}
