package subscriber

import (
	"fmt"
	"log/slog"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/plugin"
)

func init() {
	// Register built-in ObjectWriter for jsonl_batch.
	plugin.RegisterObjectWriter("local", func(spec plugin.SinkSpec, _ *slog.Logger) (plugin.ObjectWriter, error) {
		if spec.BatchDir == "" {
			return nil, fmt.Errorf("batch_sink.dir is required for local writer")
		}
		return LocalFSWriter{BaseDir: spec.BatchDir}, nil
	})

	// Register all built-in sinks through the exact same pkg/plugin registry used by external plugins.
	plugin.RegisterSink("otlp_grpc", plugin.SinkRegistration{
		NeedsOTLP: func(plugin.SinkSpec) bool { return true },
		Build: func(spec plugin.SinkSpec, _ *slog.Logger) (plugin.Sink, error) {
			return NewOTLPGRPCExporter(specToConfig(spec))
		},
	})

	plugin.RegisterSink("otlp_http", plugin.SinkRegistration{
		NeedsOTLP: func(plugin.SinkSpec) bool { return true },
		Build: func(spec plugin.SinkSpec, _ *slog.Logger) (plugin.Sink, error) {
			return NewOTLPHTTPExporter(specToConfig(spec))
		},
	})

	plugin.RegisterSink("webhook", plugin.SinkRegistration{
		NeedsOTLP: func(spec plugin.SinkSpec) bool { return spec.WebhookFormat == "raw_otlp" },
		Build: func(spec plugin.SinkSpec, _ *slog.Logger) (plugin.Sink, error) {
			return NewWebhookExporter(specToConfig(spec))
		},
	})

	plugin.RegisterSink("jsonl_batch", plugin.SinkRegistration{
		NeedsOTLP: func(plugin.SinkSpec) bool { return false },
		Build: func(spec plugin.SinkSpec, logger *slog.Logger) (plugin.Sink, error) {
			writerName := spec.BatchWriter
			if writerName == "" {
				writerName = "local"
			}
			wf, ok := plugin.LookupObjectWriter(writerName)
			if !ok {
				return nil, fmt.Errorf("unknown batch_sink.writer plugin %q", writerName)
			}
			w, err := wf(spec, logger)
			if err != nil {
				return nil, err
			}
			return NewJSONLBatchExporter(specToConfig(spec), w, logger)
		},
	})

	plugin.RegisterSink("exec", plugin.SinkRegistration{
		NeedsOTLP: func(plugin.SinkSpec) bool { return false },
		Build: func(spec plugin.SinkSpec, logger *slog.Logger) (plugin.Sink, error) {
			return NewExecExporter(specToConfig(spec), logger)
		},
	})

	plugin.RegisterSink("stdout", plugin.SinkRegistration{
		NeedsOTLP: func(plugin.SinkSpec) bool { return false },
		Build: func(spec plugin.SinkSpec, _ *slog.Logger) (plugin.Sink, error) {
			return NewStdoutExporter(specToConfig(spec), nil), nil
		},
	})
}

func specToConfig(spec plugin.SinkSpec) config.SubscriberConfig {
	compress := spec.BatchCompress
	return config.SubscriberConfig{
		Name:          spec.Name,
		Type:          spec.Type,
		Endpoint:      spec.Endpoint,
		Headers:       spec.Headers,
		SigningSecret: spec.SigningSecret,
		TLS: config.TLSConfig{
			Enabled:            spec.TLSEnabled,
			InsecureSkipVerify: spec.TLSInsecure,
		},
		OTLP: config.OTLPConfig{
			Encoding:    spec.OTLPEncoding,
			Compression: spec.OTLPCompress,
		},
		Webhook: config.WebhookConfig{
			Format:         spec.WebhookFormat,
			BodyTemplate:   spec.WebhookTmpl,
			TimeoutSeconds: spec.WebhookTimout,
		},
		BatchSink: config.BatchSinkConfig{
			Dir:           spec.BatchDir,
			Writer:        spec.BatchWriter,
			PartitionBy:   spec.BatchPartBy,
			Compress:      &compress,
			MaxEvents:     spec.BatchMaxEv,
			FlushInterval: spec.BatchFlush,
		},
		Options: spec.Options,
	}
}
