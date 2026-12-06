package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"text/template"

	"github.com/lostproperty/othello/pkg/plugin"
	"gopkg.in/yaml.v3"
)

var envVarPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

var validOperators = map[string]bool{
	"eq":           true,
	"neq":          true,
	"in":           true,
	"not_in":       true,
	"contains":     true,
	"not_contains": true,
	"prefix":       true,
	"suffix":       true,
	"regex":        true,
	"exists":       true,
	"not_exists":   true,
	"gt":           true,
	"gte":          true,
	"lt":           true,
	"lte":          true,
}

var validMaskPresets = map[string]bool{
	"api_key":      true,
	"aws_key":      true,
	"bearer_token": true,
	"private_key":  true,
	"email":        true,
	"credit_card":  true,
	"ssn":          true,
	"ipv4":         true,
}

var builtInSinkTypes = map[string]bool{
	"otlp_grpc":   true,
	"otlp_http":   true,
	"webhook":     true,
	"jsonl_batch": true,
	"exec":        true,
	"stdout":      true,
}

// LoadFile reads, expands env vars, parses, applies defaults, and validates an Othello config file.
func LoadFile(path string) (*Config, string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("read config %q: %w", path, err)
	}
	return LoadBytes(raw)
}

// LoadBytes parses, expands env vars, applies defaults, and validates YAML config bytes.
// It also returns a stable SHA-256 hash of the raw input for tracking config revisions.
func LoadBytes(raw []byte) (*Config, string, error) {
	sum := sha256.Sum256(raw)
	hash := hex.EncodeToString(sum[:8])

	expanded, missing := expandEnv(string(raw))
	if len(missing) > 0 {
		return nil, hash, fmt.Errorf("missing required environment variables: %s", strings.Join(missing, ", "))
	}

	var cfg Config
	dec := yaml.NewDecoder(strings.NewReader(expanded))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, hash, fmt.Errorf("parse YAML: %w", err)
	}

	applyDefaults(&cfg)
	if errs := Validate(&cfg); len(errs) > 0 {
		return nil, hash, errors.New(strings.Join(errs, "; "))
	}

	return &cfg, hash, nil
}

func expandEnv(input string) (string, []string) {
	var missing []string
	seenMissing := map[string]bool{}
	lines := strings.Split(input, "\n")
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		lines[i] = envVarPattern.ReplaceAllStringFunc(line, func(match string) string {
			parts := envVarPattern.FindStringSubmatch(match)
			name := parts[1]
			hasDefault := strings.Contains(match, ":-")
			defVal := parts[2]
			if val, ok := os.LookupEnv(name); ok {
				return val
			}
			if hasDefault {
				return defVal
			}
			if !seenMissing[name] {
				seenMissing[name] = true
				missing = append(missing, name)
			}
			return match
		})
	}
	return strings.Join(lines, "\n"), missing
}

func applyDefaults(cfg *Config) {
	if cfg.Version == 0 {
		cfg.Version = 1
	}
	if cfg.Server.OTLPGRPCAddr == "" {
		cfg.Server.OTLPGRPCAddr = ":4317"
	}
	if cfg.Server.OTLPHTTPAddr == "" {
		cfg.Server.OTLPHTTPAddr = ":4318"
	}
	if cfg.Server.ControlAddr == "" {
		cfg.Server.ControlAddr = "127.0.0.1:4319"
	}
	if cfg.Server.MaxRecvMsgBytes == 0 {
		cfg.Server.MaxRecvMsgBytes = 16 * 1024 * 1024 // 16 MiB
	}
	for i := range cfg.Subscribers {
		ApplySubscriberDefaults(&cfg.Subscribers[i])
	}
}

// ApplySubscriberDefaults fills sensible queue, signal, webhook, OTLP, exec, and batch_sink defaults
// on a single SubscriberConfig (used both during YAML load and dynamic /v1/subscribers registration).
func ApplySubscriberDefaults(s *SubscriberConfig) {
	if len(s.Signals) == 0 {
		s.Signals = []string{"traces", "logs", "metrics"}
	}
	if s.Queue.MaxBatches <= 0 {
		s.Queue.MaxBatches = 1024
	}
	if s.Queue.Workers <= 0 {
		s.Queue.Workers = 2
	}
	if s.Queue.RetryMaxAttempts <= 0 {
		s.Queue.RetryMaxAttempts = 3
	}
	if s.Queue.RetryBaseMs <= 0 {
		s.Queue.RetryBaseMs = 200
	}
	if s.Type == "webhook" {
		if s.Webhook.Format == "" {
			s.Webhook.Format = "normalized_ai"
		}
		if s.Webhook.TimeoutSeconds <= 0 {
			s.Webhook.TimeoutSeconds = 10
		}
	}
	if s.Type == "otlp_http" || s.Type == "otlp_grpc" {
		if s.OTLP.Encoding == "" {
			s.OTLP.Encoding = "protobuf"
		}
		if s.OTLP.Compression == "" {
			s.OTLP.Compression = "gzip"
		}
	}
	if s.Type == "jsonl_batch" {
		if s.BatchSink.Writer == "" {
			s.BatchSink.Writer = "local"
		}
		if s.BatchSink.PartitionBy == "" {
			s.BatchSink.PartitionBy = "source_and_hour"
		}
		if s.BatchSink.MaxEvents <= 0 {
			s.BatchSink.MaxEvents = 500
		}
		if s.BatchSink.FlushInterval == "" {
			s.BatchSink.FlushInterval = "10s"
		}
	}
	if s.Type == "exec" {
		if s.Exec.TimeoutSeconds <= 0 {
			s.Exec.TimeoutSeconds = 15
		}
	}
}

// ToSinkSpec converts a SubscriberConfig into the public plugin.SinkSpec passed to Sink plugins.
func (s SubscriberConfig) ToSinkSpec() plugin.SinkSpec {
	return plugin.SinkSpec{
		Name:          s.Name,
		Type:          s.Type,
		Endpoint:      s.Endpoint,
		Headers:       s.Headers,
		SigningSecret: s.SigningSecret,
		TLSEnabled:    s.TLS.Enabled,
		TLSInsecure:   s.TLS.InsecureSkipVerify,
		OTLPEncoding:  s.OTLP.Encoding,
		OTLPCompress:  s.OTLP.Compression,
		WebhookFormat: s.Webhook.Format,
		WebhookTmpl:   s.Webhook.BodyTemplate,
		WebhookTimout: s.Webhook.TimeoutSeconds,
		BatchDir:      s.BatchSink.Dir,
		BatchPartBy:   s.BatchSink.PartitionBy,
		BatchCompress: s.BatchSink.ShouldCompress(),
		BatchMaxEv:    s.BatchSink.MaxEvents,
		BatchFlush:    s.BatchSink.FlushInterval,
		BatchWriter:   s.BatchSink.Writer,
		Options:       s.Options,
	}
}

var validPluginTypePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

// Validate checks a Config for structural and semantic errors, returning all issues found.
func Validate(cfg *Config) []string {
	var errs []string
	if cfg.Version != 1 {
		errs = append(errs, fmt.Sprintf("unsupported config version %d (expected 1)", cfg.Version))
	}

	names := map[string]bool{}
	for i, s := range cfg.Subscribers {
		prefix := fmt.Sprintf("subscribers[%d]", i)
		if s.Name == "" {
			errs = append(errs, prefix+": name is required")
		} else {
			prefix = fmt.Sprintf("subscriber %q", s.Name)
			if names[s.Name] {
				errs = append(errs, fmt.Sprintf("duplicate subscriber name %q", s.Name))
			}
			names[s.Name] = true
		}

		if s.Type == "" || !validPluginTypePattern.MatchString(s.Type) {
			errs = append(errs, fmt.Sprintf("%s: invalid subscriber type %q", prefix, s.Type))
		} else if reg, ok := plugin.LookupSink(s.Type); ok && reg.Validate != nil {
			if err := reg.Validate(s.ToSinkSpec()); err != nil {
				errs = append(errs, fmt.Sprintf("%s: %v", prefix, err))
			}
		}

		for _, sig := range s.Signals {
			switch sig {
			case "traces", "logs", "metrics":
			default:
				errs = append(errs, fmt.Sprintf("%s: invalid signal %q (must be traces, logs, or metrics)", prefix, sig))
			}
		}

		if builtInSinkTypes[s.Type] {
			errs = append(errs, validateBuiltInSink(prefix, s)...)
		}

		if s.Sample != nil {
			if s.Sample.Rate < 0 || s.Sample.Rate > 1 {
				errs = append(errs, fmt.Sprintf("%s: sample.rate must be between 0.0 and 1.0", prefix))
			}
		}

		if s.Filter != nil {
			errs = append(errs, validateFilterRule(prefix+".filter", s.Filter)...)
		}

		if s.Transform != nil {
			for _, ref := range s.Transform.Plugins {
				if ref.Name == "" {
					errs = append(errs, prefix+".transform.plugins: name is required")
				} else if _, ok := plugin.LookupTransformer(ref.Name); !ok {
					errs = append(errs, fmt.Sprintf("%s.transform.plugins: unknown transformer plugin %q", prefix, ref.Name))
				}
			}
		}

		if s.Redact != nil {
			for _, p := range s.Redact.MaskPatterns {
				if !validMaskPresets[p] {
					errs = append(errs, fmt.Sprintf("%s: unknown redact.mask_patterns preset %q", prefix, p))
				}
			}
			for _, cp := range s.Redact.CustomPatterns {
				if _, err := regexp.Compile(cp); err != nil {
					errs = append(errs, fmt.Sprintf("%s: invalid redact.custom_patterns regex %q: %v", prefix, cp, err))
				}
			}
		}
	}

	return errs
}

func validateBuiltInSink(prefix string, s SubscriberConfig) []string {
	var errs []string
	switch s.Type {
	case "otlp_http", "webhook":
		if s.Endpoint == "" {
			errs = append(errs, prefix+": endpoint is required")
		} else if u, err := url.Parse(s.Endpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Sprintf("%s: invalid HTTP endpoint %q", prefix, s.Endpoint))
		}
	case "otlp_grpc":
		if s.Endpoint == "" {
			errs = append(errs, prefix+": endpoint is required (host:port)")
		}
	case "jsonl_batch":
		if s.BatchSink.Writer == "local" && s.BatchSink.Dir == "" {
			errs = append(errs, prefix+": batch_sink.dir is required for local writer")
		}
		switch s.BatchSink.PartitionBy {
		case "source_and_hour", "hour", "flat":
		default:
			errs = append(errs, fmt.Sprintf("%s: invalid batch_sink.partition_by %q", prefix, s.BatchSink.PartitionBy))
		}
		if _, err := s.BatchSink.ParsedFlushInterval(); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", prefix, err))
		}
	case "exec":
		if s.Exec.Command == "" {
			errs = append(errs, prefix+": exec.command is required")
		}
	}

	if s.Type == "webhook" {
		if s.Webhook.Format != "normalized_ai" && s.Webhook.Format != "raw_otlp" {
			errs = append(errs, fmt.Sprintf("%s: invalid webhook.format %q (must be normalized_ai or raw_otlp)", prefix, s.Webhook.Format))
		}
		if s.Webhook.BodyTemplate != "" {
			if _, err := template.New("check").Funcs(template.FuncMap{"json": func(any) string { return "" }}).Parse(s.Webhook.BodyTemplate); err != nil {
				errs = append(errs, fmt.Sprintf("%s: invalid webhook.body_template: %v", prefix, err))
			}
		}
	}

	if s.Type == "otlp_http" {
		if s.OTLP.Encoding != "protobuf" && s.OTLP.Encoding != "json" {
			errs = append(errs, fmt.Sprintf("%s: invalid otlp.encoding %q (must be protobuf or json)", prefix, s.OTLP.Encoding))
		}
	}
	return errs
}

func validateFilterRule(path string, r *FilterRule) []string {
	var errs []string
	hasGroup := len(r.All) > 0 || len(r.Any) > 0 || r.Not != nil
	hasLeaf := r.Field != "" || r.Op != ""

	if !hasGroup && !hasLeaf {
		return []string{path + ": empty filter rule"}
	}
	if hasGroup && hasLeaf {
		errs = append(errs, path+": cannot mix boolean combinators (all/any/not) with leaf predicate (field/op)")
	}

	for i := range r.All {
		errs = append(errs, validateFilterRule(fmt.Sprintf("%s.all[%d]", path, i), &r.All[i])...)
	}
	for i := range r.Any {
		errs = append(errs, validateFilterRule(fmt.Sprintf("%s.any[%d]", path, i), &r.Any[i])...)
	}
	if r.Not != nil {
		errs = append(errs, validateFilterRule(path+".not", r.Not)...)
	}

	if hasLeaf {
		if r.Field == "" {
			errs = append(errs, path+": field is required")
		}
		if !validOperators[r.Op] {
			errs = append(errs, fmt.Sprintf("%s: unsupported operator %q", path, r.Op))
		}
		if r.Op == "regex" {
			s, ok := r.Value.(string)
			if !ok || s == "" {
				errs = append(errs, path+": regex operator requires a non-empty string value")
			} else if _, err := regexp.Compile(s); err != nil {
				errs = append(errs, fmt.Sprintf("%s: invalid regex %q: %v", path, s, err))
			}
		}
		if r.Op != "exists" && r.Op != "not_exists" && r.Value == nil {
			errs = append(errs, fmt.Sprintf("%s: operator %q requires a value", path, r.Op))
		}
	}
	return errs
}
