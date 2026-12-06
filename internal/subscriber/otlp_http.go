package subscriber

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// OTLPHTTPExporter forwards filtered/redacted OTLP payloads over HTTP/protobuf or HTTP/JSON.
type OTLPHTTPExporter struct {
	baseEndpoint string
	headers      map[string]string
	encoding     string
	useGzip      bool
	client       *http.Client
}

// NewOTLPHTTPExporter initializes an OTLP/HTTP client.
func NewOTLPHTTPExporter(cfg config.SubscriberConfig) (*OTLPHTTPExporter, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.TLS.InsecureSkipVerify {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	headers := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		headers[k] = v
	}
	return &OTLPHTTPExporter{
		baseEndpoint: strings.TrimRight(cfg.Endpoint, "/"),
		headers:      headers,
		encoding:     cfg.OTLP.Encoding,
		useGzip:      cfg.OTLP.Compression == "gzip",
		client: &http.Client{
			Transport: tr,
			Timeout:   15 * time.Second,
		},
	}, nil
}

func (e *OTLPHTTPExporter) Export(ctx context.Context, b Batch) (int, error) {
	var msg proto.Message
	var suffix string

	switch b.Signal {
	case controlapi.SignalTraces:
		if b.Traces == nil || len(b.Traces.ResourceSpans) == 0 {
			return 0, nil
		}
		msg = b.Traces
		suffix = "/v1/traces"
	case controlapi.SignalLogs:
		if b.Logs == nil || len(b.Logs.ResourceLogs) == 0 {
			return 0, nil
		}
		msg = b.Logs
		suffix = "/v1/logs"
	case controlapi.SignalMetrics:
		if b.Metrics == nil || len(b.Metrics.ResourceMetrics) == 0 {
			return 0, nil
		}
		msg = b.Metrics
		suffix = "/v1/metrics"
	default:
		return 0, fmt.Errorf("unsupported signal %q", b.Signal)
	}

	var raw []byte
	var contentType string
	var err error
	if e.encoding == "json" {
		raw, err = protojson.Marshal(msg)
		contentType = "application/json"
	} else {
		raw, err = proto.Marshal(msg)
		contentType = "application/x-protobuf"
	}
	if err != nil {
		return 0, fmt.Errorf("marshal OTLP %s: %w", b.Signal, err)
	}

	body := raw
	if e.useGzip {
		var gzBuf bytes.Buffer
		gw := gzip.NewWriter(&gzBuf)
		if _, err := gw.Write(raw); err != nil {
			_ = gw.Close()
			return 0, err
		}
		if err := gw.Close(); err != nil {
			return 0, err
		}
		body = gzBuf.Bytes()
	}

	endpoint := e.resolveEndpoint(suffix)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", contentType)
	if e.useGzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("otlp_http %s returned status %d", endpoint, resp.StatusCode)
	}
	return len(body), nil
}

func (e *OTLPHTTPExporter) resolveEndpoint(suffix string) string {
	if strings.HasSuffix(e.baseEndpoint, "/v1/traces") ||
		strings.HasSuffix(e.baseEndpoint, "/v1/logs") ||
		strings.HasSuffix(e.baseEndpoint, "/v1/metrics") {
		return e.baseEndpoint
	}
	return e.baseEndpoint + suffix
}

func (e *OTLPHTTPExporter) Close(_ context.Context) error {
	e.client.CloseIdleConnections()
	return nil
}
