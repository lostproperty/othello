// Package plugin defines Othello's public extension contracts and compile-time
// registries (the Caddy / OTel Collector Builder pattern).
//
// Core sinks (otlp_grpc, otlp_http, webhook, jsonl_batch, exec, stdout) and
// external/private plugins (e.g. AWS SNS, S3, Kafka, Snowflake, custom internal
// bridges) all register through this exact same API.
package plugin

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"

	"github.com/lostproperty/othello/pkg/controlapi"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
)

// Batch is the unit of telemetry passed to every Sink plugin after filtering,
// sampling, transforming, and redacting for a specific subscriber.
type Batch struct {
	Signal  controlapi.Signal
	Events  []controlapi.AIEvent
	Traces  *coltracepb.ExportTraceServiceRequest
	Logs    *collogspb.ExportLogsServiceRequest
	Metrics *colmetricspb.ExportMetricsServiceRequest
}

// Sink is the interface implemented by every Othello subscriber plugin.
type Sink interface {
	Export(ctx context.Context, b Batch) (bytesOut int, err error)
	Close(ctx context.Context) error
}

// SinkSpec is passed to a SinkFactory when instantiating or validating a sink plugin.
type SinkSpec struct {
	Name          string
	Type          string
	Endpoint      string
	Headers       map[string]string
	SigningSecret string
	TLSEnabled    bool
	TLSInsecure   bool
	OTLPEncoding  string
	OTLPCompress  string
	WebhookFormat string
	WebhookTmpl   string
	WebhookTimout int
	BatchDir      string
	BatchPartBy   string
	BatchCompress bool
	BatchMaxEv    int
	BatchFlush    string
	BatchWriter   string
	Options       map[string]any
}

// SinkRegistration describes a registered Sink plugin.
type SinkRegistration struct {
	// NeedsOTLP indicates whether the pipeline should clone & pass raw OTLP proto batches
	// in addition to normalized AIEvents.
	NeedsOTLP func(spec SinkSpec) bool
	// Validate checks plugin-specific options during config load (before startup).
	Validate func(spec SinkSpec) error
	// Build instantiates the Sink.
	Build func(spec SinkSpec, logger *slog.Logger) (Sink, error)
}

// ObjectWriter abstracts bucket/stage object writes for jsonl_batch (local, s3, gcs, snowflake, etc.).
type ObjectWriter interface {
	WriteObject(ctx context.Context, key string, data []byte) error
}

// ObjectWriterFactory creates an ObjectWriter from a SinkSpec.
type ObjectWriterFactory func(spec SinkSpec, logger *slog.Logger) (ObjectWriter, error)

// EventTransformer mutates or enriches a normalized AIEvent (returning modified event + drop flag).
type EventTransformer interface {
	TransformEvent(ev controlapi.AIEvent) (controlapi.AIEvent, bool)
}

// TransformerFactory builds a named custom EventTransformer from options.
type TransformerFactory func(options map[string]any) (EventTransformer, error)

// ControlPlane is the public extension hook for private/commercial Control Planes
// (such as othello-cloud) to attach dynamic subscriber management, remote fleet sync,
// RBAC, and live tap streaming without forking OSS Othello.
type ControlPlane interface {
	Start(ctx context.Context, reloadYAML func(raw []byte) error, stats func() controlapi.StatsSnapshot) error
}

// ControlPlaneFactory builds a ControlPlane extension from provider config options.
type ControlPlaneFactory func(url, apiKey, agentID string, logger *slog.Logger) (ControlPlane, error)

var (
	mu            sync.RWMutex
	sinks         = map[string]SinkRegistration{}
	objectWriters = map[string]ObjectWriterFactory{}
	transformers  = map[string]TransformerFactory{}
	controlPlanes = map[string]ControlPlaneFactory{}
)

// RegisterSink registers a subscriber Sink plugin under typeName (e.g. "webhook", "sns", "snowflake").
func RegisterSink(typeName string, reg SinkRegistration) {
	mu.Lock()
	defer mu.Unlock()
	sinks[typeName] = reg
}

// LookupSink returns the SinkRegistration for typeName if registered.
func LookupSink(typeName string) (SinkRegistration, bool) {
	mu.RLock()
	defer mu.RUnlock()
	reg, ok := sinks[typeName]
	return reg, ok
}

// SinkTypes returns a sorted list of all registered sink plugin names.
func SinkTypes() []string {
	mu.RLock()
	defer mu.RUnlock()
	out := make([]string, 0, len(sinks))
	for k := range sinks {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// RegisterObjectWriter registers a bucket/warehouse ObjectWriter plugin (e.g. "local", "s3", "gcs", "snowflake").
func RegisterObjectWriter(name string, factory ObjectWriterFactory) {
	mu.Lock()
	defer mu.Unlock()
	objectWriters[name] = factory
}

// LookupObjectWriter returns an ObjectWriterFactory by name.
func LookupObjectWriter(name string) (ObjectWriterFactory, bool) {
	mu.RLock()
	defer mu.RUnlock()
	f, ok := objectWriters[name]
	return f, ok
}

// RegisterTransformer registers a custom EventTransformer plugin by name.
func RegisterTransformer(name string, factory TransformerFactory) {
	mu.Lock()
	defer mu.Unlock()
	transformers[name] = factory
}

// LookupTransformer returns a TransformerFactory by name.
func LookupTransformer(name string) (TransformerFactory, bool) {
	mu.RLock()
	defer mu.RUnlock()
	f, ok := transformers[name]
	return f, ok
}

// BuildTransformer instantiates a registered custom EventTransformer plugin.
func BuildTransformer(name string, options map[string]any) (EventTransformer, error) {
	f, ok := LookupTransformer(name)
	if !ok {
		return nil, fmt.Errorf("unknown transformer plugin %q", name)
	}
	return f(options)
}

// RegisterControlPlane registers a private/external ControlPlane plugin (e.g. "cloud").
func RegisterControlPlane(name string, factory ControlPlaneFactory) {
	mu.Lock()
	defer mu.Unlock()
	controlPlanes[name] = factory
}

// LookupControlPlane looks up a registered ControlPlane plugin by name.
func LookupControlPlane(name string) (ControlPlaneFactory, bool) {
	mu.RLock()
	defer mu.RUnlock()
	f, ok := controlPlanes[name]
	return f, ok
}
