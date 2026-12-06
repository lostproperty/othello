package config

import (
	"fmt"
	"time"
)

// Config is the root declarative configuration for Othello.
type Config struct {
	Version      int                   `yaml:"version" json:"version"`
	Server       ServerConfig          `yaml:"server" json:"server"`
	ControlPlane *ControlPlaneConfig   `yaml:"control_plane,omitempty" json:"control_plane,omitempty"`
	Plugins      map[string]PluginDecl `yaml:"plugins,omitempty" json:"plugins,omitempty"`
	Subscribers  []SubscriberConfig    `yaml:"subscribers" json:"subscribers"`
}

// PluginDecl declares an external Terraform-style sink plugin (`othello-sink-<name>`)
// to be installed automatically by `othello init -c othello.yaml`.
type PluginDecl struct {
	Source  string `yaml:"source,omitempty" json:"source,omitempty"`   // Optional: github.com/owner/repo, https://..., or ./local/path (omitted = official registry)
	Version string `yaml:"version,omitempty" json:"version,omitempty"` // Optional: e.g. v0.1.0 or latest
	SHA256  string `yaml:"sha256,omitempty" json:"sha256,omitempty"`   // Optional expected hex SHA-256 checksum
}

// ServerConfig configures network listeners, AI ingestion policy, and plugin discovery.
type ServerConfig struct {
	OTLPGRPCAddr    string   `yaml:"otlp_grpc_addr" json:"otlp_grpc_addr"`
	OTLPHTTPAddr    string   `yaml:"otlp_http_addr" json:"otlp_http_addr"`
	ControlAddr     string   `yaml:"control_addr" json:"control_addr"`
	ControlToken    string   `yaml:"control_token,omitempty" json:"control_token,omitempty"`
	IngestToken     string   `yaml:"ingest_token,omitempty" json:"ingest_token,omitempty"`
	DropNonAI       *bool    `yaml:"drop_non_ai,omitempty" json:"drop_non_ai,omitempty"`
	MaxRecvMsgBytes int      `yaml:"max_recv_msg_bytes,omitempty" json:"max_recv_msg_bytes,omitempty"`
	PluginDirs      []string `yaml:"plugin_dirs,omitempty" json:"plugin_dirs,omitempty"`
}

// ShouldDropNonAI returns whether non-AI OTLP telemetry should be dropped (defaults to true).
func (s ServerConfig) ShouldDropNonAI() bool {
	if s.DropNonAI == nil {
		return true
	}
	return *s.DropNonAI
}

// ControlPlaneConfig holds optional outbound connection settings for an external
// ControlPlane plugin (registered via pkg/plugin.RegisterControlPlane).
type ControlPlaneConfig struct {
	Provider string `yaml:"provider,omitempty" json:"provider,omitempty"`
	URL      string `yaml:"url" json:"url"`
	APIKey   string `yaml:"api_key" json:"api_key"`
	AgentID  string `yaml:"agent_id,omitempty" json:"agent_id,omitempty"`
}

// SubscriberConfig defines one downstream destination with isolated filtering,
// sampling, transformation, AI privacy redaction, and queueing.
type SubscriberConfig struct {
	Name          string            `yaml:"name" json:"name"`
	Type          string            `yaml:"type" json:"type"` // Built-in (otlp_grpc|otlp_http|webhook|jsonl_batch|exec|stdout) OR any registered/external plugin (e.g. sns, s3, snowflake)
	Enabled       *bool             `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Signals       []string          `yaml:"signals" json:"signals"` // traces | logs | metrics
	Endpoint      string            `yaml:"endpoint,omitempty" json:"endpoint,omitempty"`
	Headers       map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
	TLS           TLSConfig         `yaml:"tls,omitempty" json:"tls,omitempty"`
	SigningSecret string            `yaml:"signing_secret,omitempty" json:"signing_secret,omitempty"`
	Webhook       WebhookConfig     `yaml:"webhook,omitempty" json:"webhook,omitempty"`
	BatchSink     BatchSinkConfig   `yaml:"batch_sink,omitempty" json:"batch_sink,omitempty"`
	OTLP          OTLPConfig        `yaml:"otlp,omitempty" json:"otlp,omitempty"`
	Exec          ExecConfig        `yaml:"exec,omitempty" json:"exec,omitempty"`
	Options       map[string]any    `yaml:"options,omitempty" json:"options,omitempty"` // Plugin-specific config for external/registered plugins
	Filter        *FilterRule       `yaml:"filter,omitempty" json:"filter,omitempty"`
	Sample        *SampleConfig     `yaml:"sample,omitempty" json:"sample,omitempty"`
	Transform     *TransformConfig  `yaml:"transform,omitempty" json:"transform,omitempty"`
	Redact        *RedactConfig     `yaml:"redact,omitempty" json:"redact,omitempty"`
	Queue         QueueConfig       `yaml:"queue,omitempty" json:"queue,omitempty"`
}

// IsEnabled returns true unless explicitly set to false.
func (s SubscriberConfig) IsEnabled() bool {
	if s.Enabled == nil {
		return true
	}
	return *s.Enabled
}

// TLSConfig configures TLS behavior for outbound OTLP/Webhook connections.
type TLSConfig struct {
	Enabled            bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	InsecureSkipVerify bool `yaml:"insecure_skip_verify,omitempty" json:"insecure_skip_verify,omitempty"`
}

// OTLPConfig configures encoding/compression options for OTLP subscribers.
type OTLPConfig struct {
	Encoding    string `yaml:"encoding,omitempty" json:"encoding,omitempty"`       // protobuf (default) | json
	Compression string `yaml:"compression,omitempty" json:"compression,omitempty"` // gzip (default) | none
}

// WebhookConfig configures webhook payload shape and delivery behavior.
type WebhookConfig struct {
	Format         string `yaml:"format,omitempty" json:"format,omitempty"`               // normalized_ai (default) | raw_otlp
	BodyTemplate   string `yaml:"body_template,omitempty" json:"body_template,omitempty"` // Optional Go text/template per event (e.g., for Slack/Discord/PagerDuty)
	TimeoutSeconds int    `yaml:"timeout_seconds,omitempty" json:"timeout_seconds,omitempty"`
}

// ExecConfig configures the built-in zero-dependency subprocess sink (`type: exec`).
type ExecConfig struct {
	Command        string            `yaml:"command,omitempty" json:"command,omitempty"`
	Args           []string          `yaml:"args,omitempty" json:"args,omitempty"`
	Env            map[string]string `yaml:"env,omitempty" json:"env,omitempty"`
	TimeoutSeconds int               `yaml:"timeout_seconds,omitempty" json:"timeout_seconds,omitempty"`
}

// BatchSinkConfig configures partitioned file / bucket batch export.
type BatchSinkConfig struct {
	Dir           string `yaml:"dir,omitempty" json:"dir,omitempty"`
	Writer        string `yaml:"writer,omitempty" json:"writer,omitempty"`             // ObjectWriter plugin name: local (default), s3, gcs, snowflake...
	PartitionBy   string `yaml:"partition_by,omitempty" json:"partition_by,omitempty"` // source_and_hour (default) | hour | flat
	Compress      *bool  `yaml:"compress,omitempty" json:"compress,omitempty"`         // gzip (default true)
	MaxEvents     int    `yaml:"max_events,omitempty" json:"max_events,omitempty"`
	FlushInterval string `yaml:"flush_interval,omitempty" json:"flush_interval,omitempty"`
}

// ShouldCompress returns true unless explicitly disabled.
func (b BatchSinkConfig) ShouldCompress() bool {
	if b.Compress == nil {
		return true
	}
	return *b.Compress
}

// ParsedFlushInterval parses FlushInterval or returns 10s default.
func (b BatchSinkConfig) ParsedFlushInterval() (time.Duration, error) {
	if b.FlushInterval == "" {
		return 10 * time.Second, nil
	}
	d, err := time.ParseDuration(b.FlushInterval)
	if err != nil {
		return 0, fmt.Errorf("invalid flush_interval %q: %w", b.FlushInterval, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("flush_interval must be positive")
	}
	return d, nil
}

// FilterRule is a structured, nestable boolean predicate tree designed for lossless
// round-tripping between YAML config files and visual Web App rule builders.
type FilterRule struct {
	All   []FilterRule `yaml:"all,omitempty" json:"all,omitempty"`
	Any   []FilterRule `yaml:"any,omitempty" json:"any,omitempty"`
	Not   *FilterRule  `yaml:"not,omitempty" json:"not,omitempty"`
	Field string       `yaml:"field,omitempty" json:"field,omitempty"`
	Op    string       `yaml:"op,omitempty" json:"op,omitempty"`
	Value any          `yaml:"value,omitempty" json:"value,omitempty"`
}

// SampleConfig controls per-subscriber deterministic sampling.
type SampleConfig struct {
	Rate float64 `yaml:"rate" json:"rate"` // 0.0 to 1.0
}

// TransformConfig defines declarative per-subscriber AI event transformations
// (applied before redaction) plus optional custom Go transformer plugins.
type TransformConfig struct {
	Set          map[string]any            `yaml:"set,omitempty" json:"set,omitempty"`                     // Stamp static attributes (e.g. team, cost_center)
	Rename       map[string]string         `yaml:"rename,omitempty" json:"rename,omitempty"`               // Rename attribute keys (old -> new)
	Delete       []string                  `yaml:"delete,omitempty" json:"delete,omitempty"`               // Delete noisy attributes
	EstimateCost bool                      `yaml:"estimate_cost,omitempty" json:"estimate_cost,omitempty"` // Estimate ai.cost_usd from model + tokens when missing
	ModelPrices  map[string]ModelPriceRule `yaml:"model_prices,omitempty" json:"model_prices,omitempty"`   // Optional custom USD per 1M token overrides
	Plugins      []TransformerPluginRef    `yaml:"plugins,omitempty" json:"plugins,omitempty"`             // Optional registered Go EventTransformer plugins
}

// ModelPriceRule specifies USD cost per 1M tokens for cost estimation.
type ModelPriceRule struct {
	InputPer1M     float64 `yaml:"input_per_1m" json:"input_per_1m"`
	OutputPer1M    float64 `yaml:"output_per_1m" json:"output_per_1m"`
	CacheReadPer1M float64 `yaml:"cache_read_per_1m,omitempty" json:"cache_read_per_1m,omitempty"`
}

// TransformerPluginRef invokes a custom EventTransformer registered via pkg/plugin.
type TransformerPluginRef struct {
	Name    string         `yaml:"name" json:"name"`
	Options map[string]any `yaml:"options,omitempty" json:"options,omitempty"`
}

// RedactConfig defines per-subscriber AI privacy scrubbing.
type RedactConfig struct {
	StripPrompts     bool     `yaml:"strip_prompts,omitempty" json:"strip_prompts,omitempty"`
	StripToolContent bool     `yaml:"strip_tool_content,omitempty" json:"strip_tool_content,omitempty"`
	AnonymizeUser    bool     `yaml:"anonymize_user,omitempty" json:"anonymize_user,omitempty"`
	AnonymizeSalt    string   `yaml:"anonymize_salt,omitempty" json:"anonymize_salt,omitempty"`
	DropAttributes   []string `yaml:"drop_attributes,omitempty" json:"drop_attributes,omitempty"`
	AllowAttributes  []string `yaml:"allow_attributes,omitempty" json:"allow_attributes,omitempty"`
	MaskPatterns     []string `yaml:"mask_patterns,omitempty" json:"mask_patterns,omitempty"`
	CustomPatterns   []string `yaml:"custom_patterns,omitempty" json:"custom_patterns,omitempty"`
}

// QueueConfig bounds per-subscriber async buffering and retries for fault isolation.
type QueueConfig struct {
	MaxBatches       int `yaml:"max_batches,omitempty" json:"max_batches,omitempty"`
	Workers          int `yaml:"workers,omitempty" json:"workers,omitempty"`
	RetryMaxAttempts int `yaml:"retry_max_attempts,omitempty" json:"retry_max_attempts,omitempty"`
	RetryBaseMs      int `yaml:"retry_base_ms,omitempty" json:"retry_base_ms,omitempty"`
}
