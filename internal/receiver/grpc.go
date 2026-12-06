// Package receiver implements Othello's OTLP gRPC (:4317) and OTLP HTTP (:4318) ingestion servers.
package receiver

import (
	"context"
	"crypto/subtle"
	"net"
	"strings"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip" // Register gzip decompressor for OTLP/gRPC clients.
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Ingestor consumes decoded OTLP service requests.
type Ingestor interface {
	IngestTraces(ctx context.Context, req *coltracepb.ExportTraceServiceRequest)
	IngestLogs(ctx context.Context, req *collogspb.ExportLogsServiceRequest)
	IngestMetrics(ctx context.Context, req *colmetricspb.ExportMetricsServiceRequest)
}

// GRPCReceiver serves standard OTLP Traces, Logs, and Metrics over gRPC.
type GRPCReceiver struct {
	server *grpc.Server
	lis    net.Listener
}

type traceService struct {
	coltracepb.UnimplementedTraceServiceServer
	ingestor Ingestor
}

func (s *traceService) Export(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	s.ingestor.IngestTraces(ctx, req)
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

type logsService struct {
	collogspb.UnimplementedLogsServiceServer
	ingestor Ingestor
}

func (s *logsService) Export(ctx context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	s.ingestor.IngestLogs(ctx, req)
	return &collogspb.ExportLogsServiceResponse{}, nil
}

type metricsService struct {
	colmetricspb.UnimplementedMetricsServiceServer
	ingestor Ingestor
}

func (s *metricsService) Export(ctx context.Context, req *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	s.ingestor.IngestMetrics(ctx, req)
	return &colmetricspb.ExportMetricsServiceResponse{}, nil
}

// NewGRPCReceiver binds a TCP listener and registers OTLP gRPC services.
// If ingestToken is non-empty, callers must pass `authorization: Bearer <token>` or `x-othello-token: <token>`.
func NewGRPCReceiver(addr string, maxRecvBytes int, ingestToken string, ingestor Ingestor) (*GRPCReceiver, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	var opts []grpc.ServerOption
	if maxRecvBytes > 0 {
		opts = append(opts, grpc.MaxRecvMsgSize(maxRecvBytes))
	}
	if ingestToken != "" {
		opts = append(opts, grpc.UnaryInterceptor(grpcAuthInterceptor(ingestToken)))
	}
	srv := grpc.NewServer(opts...)
	coltracepb.RegisterTraceServiceServer(srv, &traceService{ingestor: ingestor})
	collogspb.RegisterLogsServiceServer(srv, &logsService{ingestor: ingestor})
	colmetricspb.RegisterMetricsServiceServer(srv, &metricsService{ingestor: ingestor})
	return &GRPCReceiver{server: srv, lis: lis}, nil
}

func grpcAuthInterceptor(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing authorization metadata")
		}
		var provided string
		if vals := md.Get("authorization"); len(vals) > 0 {
			provided = strings.TrimPrefix(vals[0], "Bearer ")
			provided = strings.TrimPrefix(provided, "bearer ")
		} else if vals := md.Get("x-othello-token"); len(vals) > 0 {
			provided = vals[0]
		}
		if subtle.ConstantTimeCompare([]byte(provided), []byte(token)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid ingest token")
		}
		return handler(ctx, req)
	}
}

// Addr returns the bound listener address (useful when binding ":0" in tests).
func (r *GRPCReceiver) Addr() string { return r.lis.Addr().String() }

// Serve starts serving gRPC requests until Stop/GracefulStop is called.
func (r *GRPCReceiver) Serve() error { return r.server.Serve(r.lis) }

// Shutdown gracefully stops the gRPC server.
func (r *GRPCReceiver) Shutdown(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		r.server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		r.server.Stop()
	}
}
