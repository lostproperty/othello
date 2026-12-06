package receiver

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
)

type stubIngestor struct{ logsCount int }

func (s *stubIngestor) IngestTraces(context.Context, *coltracepb.ExportTraceServiceRequest)    {}
func (s *stubIngestor) IngestLogs(context.Context, *collogspb.ExportLogsServiceRequest)        { s.logsCount++ }
func (s *stubIngestor) IngestMetrics(context.Context, *colmetricspb.ExportMetricsServiceRequest) {}

func TestHTTPHandler_IngestTokenAuth(t *testing.T) {
	ing := &stubIngestor{}
	h := NewHTTPHandler(0, "super-secret-token", ing)

	// 1. Missing token -> 401
	req1 := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewBufferString(`{}`))
	req1.Header.Set("Content-Type", "application/json")
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec1.Code)
	}

	// 2. Wrong token -> 401
	req2 := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewBufferString(`{}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer wrong-token")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", rec2.Code)
	}

	// 3. Valid Bearer token -> 200
	req3 := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewBufferString(`{}`))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("Authorization", "Bearer super-secret-token")
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid Bearer token, got %d", rec3.Code)
	}
	if ing.logsCount != 1 {
		t.Fatalf("expected 1 ingested logs batch, got %d", ing.logsCount)
	}
}
