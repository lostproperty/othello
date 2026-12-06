package subscriber

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"text/template"
	"time"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// WebhookPayload is the JSON envelope delivered when webhook.format == "normalized_ai"
// and no custom body_template is configured.
type WebhookPayload struct {
	APIVersion string               `json:"api_version"`
	Subscriber string               `json:"subscriber"`
	Signal     controlapi.Signal    `json:"signal"`
	Timestamp  time.Time            `json:"timestamp"`
	Count      int                  `json:"count"`
	Events     []controlapi.AIEvent `json:"events"`
}

// WebhookExporter posts matched AI telemetry to an HTTP endpoint with optional
// HMAC-SHA256 signing (X-Othello-Signature-256) and optional Go text/template body shaping
// (for direct Slack, Discord, PagerDuty, or custom internal APIs).
type WebhookExporter struct {
	subscriberName string
	endpoint       string
	headers        map[string]string
	signingSecret  string
	format         string
	tmpl           *template.Template
	client         *http.Client
}

// NewWebhookExporter constructs a WebhookExporter.
func NewWebhookExporter(cfg config.SubscriberConfig) (*WebhookExporter, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.TLS.InsecureSkipVerify {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	headers := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		headers[k] = v
	}
	timeout := time.Duration(cfg.Webhook.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	var tmpl *template.Template
	if cfg.Webhook.BodyTemplate != "" {
		var err error
		tmpl, err = template.New("webhook_body").Funcs(template.FuncMap{
			"json": func(v any) string {
				b, err := json.Marshal(v)
				if err != nil {
					return "null"
				}
				return string(b)
			},
		}).Parse(cfg.Webhook.BodyTemplate)
		if err != nil {
			return nil, fmt.Errorf("parse webhook.body_template: %w", err)
		}
	}

	return &WebhookExporter{
		subscriberName: cfg.Name,
		endpoint:       cfg.Endpoint,
		headers:        headers,
		signingSecret:  cfg.SigningSecret,
		format:         cfg.Webhook.Format,
		tmpl:           tmpl,
		client: &http.Client{
			Transport: tr,
			Timeout:   timeout,
		},
	}, nil
}

func (e *WebhookExporter) Export(ctx context.Context, b Batch) (int, error) {
	// If body_template is configured, render and POST once per matched AIEvent
	// (ideal for Slack, Discord, PagerDuty, Linear, or custom app webhooks).
	if e.tmpl != nil {
		totalBytes := 0
		for _, ev := range b.Events {
			var buf bytes.Buffer
			if err := e.tmpl.Execute(&buf, ev); err != nil {
				return totalBytes, fmt.Errorf("render webhook.body_template: %w", err)
			}
			n, err := e.post(ctx, b.Signal, buf.Bytes())
			if err != nil {
				return totalBytes, err
			}
			totalBytes += n
		}
		return totalBytes, nil
	}

	var body []byte
	var err error
	if e.format == "raw_otlp" {
		var msg proto.Message
		switch b.Signal {
		case controlapi.SignalTraces:
			msg = b.Traces
		case controlapi.SignalLogs:
			msg = b.Logs
		case controlapi.SignalMetrics:
			msg = b.Metrics
		}
		if msg == nil {
			return 0, nil
		}
		body, err = protojson.Marshal(msg)
		if err != nil {
			return 0, fmt.Errorf("marshal raw_otlp webhook: %w", err)
		}
	} else {
		if len(b.Events) == 0 {
			return 0, nil
		}
		env := WebhookPayload{
			APIVersion: controlapi.APIVersion,
			Subscriber: e.subscriberName,
			Signal:     b.Signal,
			Timestamp:  time.Now().UTC(),
			Count:      len(b.Events),
			Events:     b.Events,
		}
		body, err = json.Marshal(env)
		if err != nil {
			return 0, fmt.Errorf("marshal normalized_ai webhook: %w", err)
		}
	}

	return e.post(ctx, b.Signal, body)
}

func (e *WebhookExporter) post(ctx context.Context, signal controlapi.Signal, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "othello-ai-telemetry-proxy/1")
	req.Header.Set("X-Othello-Subscriber", e.subscriberName)
	req.Header.Set("X-Othello-Signal", string(signal))

	if e.signingSecret != "" {
		req.Header.Set("X-Othello-Signature-256", ComputeHMACSignature(e.signingSecret, body))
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
		return 0, fmt.Errorf("webhook %s returned status %d", e.endpoint, resp.StatusCode)
	}
	return len(body), nil
}

// ComputeHMACSignature returns "sha256=<hex>" for webhook payload authenticity verification.
func ComputeHMACSignature(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func (e *WebhookExporter) Close(_ context.Context) error {
	e.client.CloseIdleConnections()
	return nil
}
