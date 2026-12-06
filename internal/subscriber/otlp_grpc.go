package subscriber

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// OTLPGRPCExporter forwards filtered/redacted OTLP payloads over gRPC.
type OTLPGRPCExporter struct {
	conn     *grpc.ClientConn
	traces   coltracepb.TraceServiceClient
	logs     collogspb.LogsServiceClient
	metrics  colmetricspb.MetricsServiceClient
	headers  map[string]string
	useGzip  bool
}

// NewOTLPGRPCExporter dials an OTLP gRPC destination.
func NewOTLPGRPCExporter(cfg config.SubscriberConfig) (*OTLPGRPCExporter, error) {
	var creds credentials.TransportCredentials
	if cfg.TLS.Enabled {
		creds = credentials.NewTLS(&tls.Config{
			InsecureSkipVerify: cfg.TLS.InsecureSkipVerify,
		})
	} else {
		creds = insecure.NewCredentials()
	}

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
	}
	conn, err := grpc.NewClient(cfg.Endpoint, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial otlp_grpc %q: %w", cfg.Endpoint, err)
	}

	headers := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		headers[k] = v
	}

	return &OTLPGRPCExporter{
		conn:    conn,
		traces:  coltracepb.NewTraceServiceClient(conn),
		logs:    collogspb.NewLogsServiceClient(conn),
		metrics: colmetricspb.NewMetricsServiceClient(conn),
		headers: headers,
		useGzip: cfg.OTLP.Compression == "gzip",
	}, nil
}

func (e *OTLPGRPCExporter) Export(ctx context.Context, b Batch) (int, error) {
	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	if len(e.headers) > 0 {
		md := metadata.New(e.headers)
		callCtx = metadata.NewOutgoingContext(callCtx, md)
	}

	var callOpts []grpc.CallOption
	if e.useGzip {
		callOpts = append(callOpts, grpc.UseCompressor(gzip.Name))
	}

	switch b.Signal {
	case controlapi.SignalTraces:
		if b.Traces == nil || len(b.Traces.ResourceSpans) == 0 {
			return 0, nil
		}
		if _, err := e.traces.Export(callCtx, b.Traces, callOpts...); err != nil {
			return 0, err
		}
		return proto.Size(b.Traces), nil
	case controlapi.SignalLogs:
		if b.Logs == nil || len(b.Logs.ResourceLogs) == 0 {
			return 0, nil
		}
		if _, err := e.logs.Export(callCtx, b.Logs, callOpts...); err != nil {
			return 0, err
		}
		return proto.Size(b.Logs), nil
	case controlapi.SignalMetrics:
		if b.Metrics == nil || len(b.Metrics.ResourceMetrics) == 0 {
			return 0, nil
		}
		if _, err := e.metrics.Export(callCtx, b.Metrics, callOpts...); err != nil {
			return 0, err
		}
		return proto.Size(b.Metrics), nil
	default:
		return 0, fmt.Errorf("unsupported signal %q", b.Signal)
	}
}

func (e *OTLPGRPCExporter) Close(_ context.Context) error {
	if e.conn != nil {
		return e.conn.Close()
	}
	return nil
}
