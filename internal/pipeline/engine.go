// Package pipeline implements Othello's hot-reloadable AI telemetry normalization,
// per-subscriber filtering/sampling/redaction, fan-out routing, and dry-run evaluation.
package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lostproperty/othello/internal/ai"
	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/internal/filter"
	"github.com/lostproperty/othello/internal/subscriber"
	"github.com/lostproperty/othello/internal/tap"
	"github.com/lostproperty/othello/internal/transform"
	"github.com/lostproperty/othello/pkg/controlapi"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

// ExporterFactory allows tests to inject custom exporters while defaulting to subscriber.Build.
type ExporterFactory func(cfg config.SubscriberConfig, pluginDirs []string, logger *slog.Logger) (subscriber.Exporter, error)

type compiledSubscriber struct {
	cfg         config.SubscriberConfig
	signals     map[controlapi.Signal]bool
	needsOTLP   bool
	matcher     *filter.Matcher
	sampler     *transform.Sampler
	transformer *transform.Transformer
	redactor    *transform.Redactor
	dispatcher  *subscriber.Dispatcher

	received       atomic.Uint64
	forwarded      atomic.Uint64
	filteredOut    atomic.Uint64
	sampledOut     atomic.Uint64
	redactedFields atomic.Uint64
	bytesIn        atomic.Uint64
}

type compiledPipeline struct {
	cfg         *config.Config
	hash        string
	dropNonAI   bool
	subscribers []*compiledSubscriber
}

// Engine is the central AI telemetry routing engine supporting atomic hot-reload.
type Engine struct {
	registry  *ai.Registry
	tapBroker *tap.Broker
	factory   ExporterFactory
	logger    *slog.Logger
	startedAt time.Time

	active   atomic.Pointer[compiledPipeline]
	reloadMu sync.Mutex

	totalReceived atomic.Uint64
	totalAI       atomic.Uint64
	totalNonAI    atomic.Uint64

	countersMu  sync.RWMutex
	bySource    map[string]uint64
	byEventType map[string]uint64
	topTools    map[string]uint64
	topSkills   map[string]uint64
	topModels   map[string]uint64
}

// NewEngine compiles the initial configuration and starts subscriber dispatchers.
func NewEngine(cfg *config.Config, hash string, reg *ai.Registry, broker *tap.Broker, factory ExporterFactory, logger *slog.Logger) (*Engine, error) {
	if reg == nil {
		reg = ai.DefaultRegistry()
	}
	if broker == nil {
		broker = tap.NewBroker()
	}
	if factory == nil {
		factory = subscriber.Build
	}
	if logger == nil {
		logger = slog.Default()
	}

	e := &Engine{
		registry:    reg,
		tapBroker:   broker,
		factory:     factory,
		logger:      logger,
		startedAt:   time.Now().UTC(),
		bySource:    make(map[string]uint64),
		byEventType: make(map[string]uint64),
		topTools:    make(map[string]uint64),
		topSkills:   make(map[string]uint64),
		topModels:   make(map[string]uint64),
	}

	cp, err := e.compile(cfg, hash, true)
	if err != nil {
		return nil, err
	}
	e.active.Store(cp)
	return e, nil
}

func (e *Engine) compile(cfg *config.Config, hash string, startDispatchers bool) (*compiledPipeline, error) {
	cp := &compiledPipeline{
		cfg:       cfg,
		hash:      hash,
		dropNonAI: cfg.Server.ShouldDropNonAI(),
	}

	for _, sc := range cfg.Subscribers {
		if !sc.IsEnabled() {
			continue
		}
		m, err := filter.Compile(sc.Filter)
		if err != nil {
			e.closeCompiled(context.Background(), cp)
			return nil, fmt.Errorf("subscriber %q filter: %w", sc.Name, err)
		}
		r, err := transform.NewRedactor(sc.Redact)
		if err != nil {
			e.closeCompiled(context.Background(), cp)
			return nil, fmt.Errorf("subscriber %q redact: %w", sc.Name, err)
		}
		tr, err := transform.NewTransformer(sc.Transform)
		if err != nil {
			e.closeCompiled(context.Background(), cp)
			return nil, fmt.Errorf("subscriber %q transform: %w", sc.Name, err)
		}
		sigs := make(map[controlapi.Signal]bool, len(sc.Signals))
		for _, s := range sc.Signals {
			sigs[controlapi.Signal(s)] = true
		}

		needsOTLP := subscriber.NeedsOTLP(sc)

		cs := &compiledSubscriber{
			cfg:         sc,
			signals:     sigs,
			needsOTLP:   needsOTLP,
			matcher:     m,
			sampler:     transform.NewSampler(sc.Name, sc.Sample),
			transformer: tr,
			redactor:    r,
		}
		if startDispatchers {
			exp, err := e.factory(sc, cfg.Server.PluginDirs, e.logger)
			if err != nil {
				e.closeCompiled(context.Background(), cp)
				return nil, fmt.Errorf("subscriber %q init: %w", sc.Name, err)
			}
			cs.dispatcher = subscriber.NewDispatcher(sc, exp, e.logger)
		}
		cp.subscribers = append(cp.subscribers, cs)
	}
	return cp, nil
}

// Reload atomically swaps the active pipeline to a newly validated Config,
// gracefully draining previous subscriber queues in the background.
func (e *Engine) Reload(cfg *config.Config, hash string) error {
	e.reloadMu.Lock()
	defer e.reloadMu.Unlock()
	return e.reloadLocked(cfg, hash)
}

func (e *Engine) reloadLocked(cfg *config.Config, hash string) error {
	next, err := e.compile(cfg, hash, true)
	if err != nil {
		return err
	}
	prev := e.active.Swap(next)
	if prev != nil {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			e.closeCompiled(ctx, prev)
		}()
	}
	return nil
}

// ListSubscribers returns a copy of all currently configured subscribers.
func (e *Engine) ListSubscribers() []config.SubscriberConfig {
	cp := e.active.Load()
	if cp == nil || cp.cfg == nil {
		return nil
	}
	out := make([]config.SubscriberConfig, len(cp.cfg.Subscribers))
	copy(out, cp.cfg.Subscribers)
	return out
}

// ReloadYAML validates raw YAML config bytes and atomically swaps the live pipeline.
// Used by external/private plugin.ControlPlane extensions (such as othello-cloud).
func (e *Engine) ReloadYAML(raw []byte) error {
	cfg, hash, err := config.LoadBytes(raw)
	if err != nil {
		return err
	}
	return e.Reload(cfg, hash)
}

// Close gracefully drains all active subscriber queues and closes exporters.
func (e *Engine) Close(ctx context.Context) error {
	cp := e.active.Swap(nil)
	if cp != nil {
		e.closeCompiled(ctx, cp)
	}
	return nil
}

func (e *Engine) closeCompiled(ctx context.Context, cp *compiledPipeline) {
	var wg sync.WaitGroup
	for _, cs := range cp.subscribers {
		if cs.dispatcher == nil {
			continue
		}
		wg.Add(1)
		go func(d *subscriber.Dispatcher) {
			defer wg.Done()
			_ = d.Close(ctx)
		}(cs.dispatcher)
	}
	wg.Wait()
}

// TapBroker returns the live tap broker attached to this Engine.
func (e *Engine) TapBroker() *tap.Broker { return e.tapBroker }

// ActiveConfig returns the currently active Config and its hash.
func (e *Engine) ActiveConfig() (*config.Config, string) {
	cp := e.active.Load()
	if cp == nil {
		return nil, ""
	}
	return cp.cfg, cp.hash
}

// ActiveConfigYAML renders the active Config as YAML bytes (with secrets intact in memory;
// callers exposing over HTTP should scrub or protect with auth).
func (e *Engine) ActiveConfigYAML() ([]byte, string, error) {
	cfg, hash := e.ActiveConfig()
	if cfg == nil {
		return nil, "", fmt.Errorf("no active config")
	}
	b, err := yaml.Marshal(cfg)
	return b, hash, err
}

// IngestTraces normalizes, filters, samples, redacts, and fans out an OTLP traces batch.
func (e *Engine) IngestTraces(_ context.Context, req *coltracepb.ExportTraceServiceRequest) {
	cp := e.active.Load()
	if cp == nil || req == nil || len(req.ResourceSpans) == 0 {
		return
	}

	type subAcc struct {
		events []controlapi.AIEvent
		rsList []*tracepb.ResourceSpans
	}
	accs := make([]subAcc, len(cp.subscribers))
	tapActive := e.tapBroker.HasListeners()

	for _, rs := range req.ResourceSpans {
		if rs == nil {
			continue
		}
		subRS := make([]*tracepb.ResourceSpans, len(cp.subscribers))

		for _, ss := range rs.ScopeSpans {
			if ss == nil {
				continue
			}
			subSS := make([]*tracepb.ScopeSpans, len(cp.subscribers))

			for _, span := range ss.Spans {
				if span == nil {
					continue
				}
				ev, isAI := e.registry.NormalizeSpan(rs.Resource, ss.Scope, span)
				e.recordIngest(ev, isAI)
				spanBytes := uint64(proto.Size(span))

				if !isAI && cp.dropNonAI {
					if tapActive {
						e.tapBroker.Publish(controlapi.TapEvent{
							Timestamp: time.Now().UTC(),
							Event:     ev,
							Routes:    []controlapi.SubscriberDecision{{Subscriber: "*", Decision: controlapi.DecisionNonAIDropped}},
						})
					}
					continue
				}

				var routes []controlapi.SubscriberDecision
				if tapActive {
					routes = make([]controlapi.SubscriberDecision, 0, len(cp.subscribers))
				}

				for i, cs := range cp.subscribers {
					cs.received.Add(1)
					cs.bytesIn.Add(spanBytes)

					if !cs.signals[controlapi.SignalTraces] {
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSignalDisabled})
						}
						continue
					}
					if !cs.matcher.Match(&ev) {
						cs.filteredOut.Add(1)
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
						}
						continue
					}
					if !cs.sampler.Allow(&ev) {
						cs.sampledOut.Add(1)
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSampledOut})
						}
						continue
					}

					transformedEv, keep := cs.transformer.TransformEvent(ev)
					if !keep {
						cs.filteredOut.Add(1)
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
						}
						continue
					}
					redactedEv, evRedactions := cs.redactor.RedactEvent(transformedEv)
					redactedCount := evRedactions

					if cs.needsOTLP {
						clonedSpan := proto.Clone(span).(*tracepb.Span)
						cs.transformer.TransformSpan(clonedSpan)
						otlpRedactions := cs.redactor.RedactSpan(clonedSpan)
						if otlpRedactions > redactedCount {
							redactedCount = otlpRedactions
						}
						if subRS[i] == nil {
							subRS[i] = &tracepb.ResourceSpans{Resource: rs.Resource, SchemaUrl: rs.SchemaUrl}
							accs[i].rsList = append(accs[i].rsList, subRS[i])
						}
						if subSS[i] == nil {
							subSS[i] = &tracepb.ScopeSpans{Scope: ss.Scope, SchemaUrl: ss.SchemaUrl}
							subRS[i].ScopeSpans = append(subRS[i].ScopeSpans, subSS[i])
						}
						subSS[i].Spans = append(subSS[i].Spans, clonedSpan)
					}

					accs[i].events = append(accs[i].events, redactedEv)
					cs.forwarded.Add(1)
					if redactedCount > 0 {
						cs.redactedFields.Add(uint64(redactedCount))
					}
					if tapActive {
						routes = append(routes, controlapi.SubscriberDecision{
							Subscriber:     cs.cfg.Name,
							Decision:       controlapi.DecisionForwarded,
							RedactedFields: redactedCount,
						})
					}
				}

				if tapActive {
					e.tapBroker.Publish(controlapi.TapEvent{
						Timestamp: time.Now().UTC(),
						Event:     ev,
						Routes:    routes,
					})
				}
			}
		}
	}

	for i, cs := range cp.subscribers {
		if len(accs[i].events) == 0 {
			continue
		}
		batch := subscriber.Batch{
			Signal: controlapi.SignalTraces,
			Events: accs[i].events,
		}
		if cs.needsOTLP && len(accs[i].rsList) > 0 {
			batch.Traces = &coltracepb.ExportTraceServiceRequest{ResourceSpans: accs[i].rsList}
		}
		cs.dispatcher.Enqueue(batch)
	}
}

// IngestLogs normalizes, filters, samples, redacts, and fans out an OTLP logs batch.
func (e *Engine) IngestLogs(_ context.Context, req *collogspb.ExportLogsServiceRequest) {
	cp := e.active.Load()
	if cp == nil || req == nil || len(req.ResourceLogs) == 0 {
		return
	}

	type subAcc struct {
		events []controlapi.AIEvent
		rlList []*logspb.ResourceLogs
	}
	accs := make([]subAcc, len(cp.subscribers))
	tapActive := e.tapBroker.HasListeners()

	for _, rl := range req.ResourceLogs {
		if rl == nil {
			continue
		}
		subRL := make([]*logspb.ResourceLogs, len(cp.subscribers))

		for _, sl := range rl.ScopeLogs {
			if sl == nil {
				continue
			}
			subSL := make([]*logspb.ScopeLogs, len(cp.subscribers))

			for _, rec := range sl.LogRecords {
				if rec == nil {
					continue
				}
				ev, isAI := e.registry.NormalizeLog(rl.Resource, sl.Scope, rec)
				e.recordIngest(ev, isAI)
				recBytes := uint64(proto.Size(rec))

				if !isAI && cp.dropNonAI {
					if tapActive {
						e.tapBroker.Publish(controlapi.TapEvent{
							Timestamp: time.Now().UTC(),
							Event:     ev,
							Routes:    []controlapi.SubscriberDecision{{Subscriber: "*", Decision: controlapi.DecisionNonAIDropped}},
						})
					}
					continue
				}

				var routes []controlapi.SubscriberDecision
				if tapActive {
					routes = make([]controlapi.SubscriberDecision, 0, len(cp.subscribers))
				}

				for i, cs := range cp.subscribers {
					cs.received.Add(1)
					cs.bytesIn.Add(recBytes)

					if !cs.signals[controlapi.SignalLogs] {
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSignalDisabled})
						}
						continue
					}
					if !cs.matcher.Match(&ev) {
						cs.filteredOut.Add(1)
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
						}
						continue
					}
					if !cs.sampler.Allow(&ev) {
						cs.sampledOut.Add(1)
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSampledOut})
						}
						continue
					}

					transformedEv, keep := cs.transformer.TransformEvent(ev)
					if !keep {
						cs.filteredOut.Add(1)
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
						}
						continue
					}
					redactedEv, evRedactions := cs.redactor.RedactEvent(transformedEv)
					redactedCount := evRedactions

					if cs.needsOTLP {
						clonedRec := proto.Clone(rec).(*logspb.LogRecord)
						cs.transformer.TransformLogRecord(clonedRec)
						otlpRedactions := cs.redactor.RedactLogRecord(clonedRec, ev.EventType)
						if otlpRedactions > redactedCount {
							redactedCount = otlpRedactions
						}
						if subRL[i] == nil {
							subRL[i] = &logspb.ResourceLogs{Resource: rl.Resource, SchemaUrl: rl.SchemaUrl}
							accs[i].rlList = append(accs[i].rlList, subRL[i])
						}
						if subSL[i] == nil {
							subSL[i] = &logspb.ScopeLogs{Scope: sl.Scope, SchemaUrl: sl.SchemaUrl}
							subRL[i].ScopeLogs = append(subRL[i].ScopeLogs, subSL[i])
						}
						subSL[i].LogRecords = append(subSL[i].LogRecords, clonedRec)
					}

					accs[i].events = append(accs[i].events, redactedEv)
					cs.forwarded.Add(1)
					if redactedCount > 0 {
						cs.redactedFields.Add(uint64(redactedCount))
					}
					if tapActive {
						routes = append(routes, controlapi.SubscriberDecision{
							Subscriber:     cs.cfg.Name,
							Decision:       controlapi.DecisionForwarded,
							RedactedFields: redactedCount,
						})
					}
				}

				if tapActive {
					e.tapBroker.Publish(controlapi.TapEvent{
						Timestamp: time.Now().UTC(),
						Event:     ev,
						Routes:    routes,
					})
				}
			}
		}
	}

	for i, cs := range cp.subscribers {
		if len(accs[i].events) == 0 {
			continue
		}
		batch := subscriber.Batch{
			Signal: controlapi.SignalLogs,
			Events: accs[i].events,
		}
		if cs.needsOTLP && len(accs[i].rlList) > 0 {
			batch.Logs = &collogspb.ExportLogsServiceRequest{ResourceLogs: accs[i].rlList}
		}
		cs.dispatcher.Enqueue(batch)
	}
}

// IngestMetrics normalizes, filters, samples, redacts, and fans out an OTLP metrics batch.
func (e *Engine) IngestMetrics(_ context.Context, req *colmetricspb.ExportMetricsServiceRequest) {
	cp := e.active.Load()
	if cp == nil || req == nil || len(req.ResourceMetrics) == 0 {
		return
	}

	type subAcc struct {
		events []controlapi.AIEvent
		rmList []*metricspb.ResourceMetrics
	}
	accs := make([]subAcc, len(cp.subscribers))
	tapActive := e.tapBroker.HasListeners()

	for _, rm := range req.ResourceMetrics {
		if rm == nil {
			continue
		}
		subRM := make([]*metricspb.ResourceMetrics, len(cp.subscribers))

		for _, sm := range rm.ScopeMetrics {
			if sm == nil {
				continue
			}
			subSM := make([]*metricspb.ScopeMetrics, len(cp.subscribers))

			for _, metric := range sm.Metrics {
				if metric == nil {
					continue
				}
				dps := ai.ExtractMetricDataPoints(metric)
				if len(dps) == 0 {
					dps = []ai.MetricDataPointInfo{{Timestamp: time.Now().UTC()}}
				}
				metricBytes := uint64(proto.Size(metric))
				perDPBytes := metricBytes / uint64(len(dps))
				addedMetricForSub := make([]bool, len(cp.subscribers))

				for _, dp := range dps {
					ev, isAI := e.registry.NormalizeMetric(rm.Resource, sm.Scope, metric, dp)
					e.recordIngest(ev, isAI)

					if !isAI && cp.dropNonAI {
						if tapActive {
							e.tapBroker.Publish(controlapi.TapEvent{
								Timestamp: time.Now().UTC(),
								Event:     ev,
								Routes:    []controlapi.SubscriberDecision{{Subscriber: "*", Decision: controlapi.DecisionNonAIDropped}},
							})
						}
						continue
					}

					var routes []controlapi.SubscriberDecision
					if tapActive {
						routes = make([]controlapi.SubscriberDecision, 0, len(cp.subscribers))
					}

					for i, cs := range cp.subscribers {
						cs.received.Add(1)
						cs.bytesIn.Add(perDPBytes)

						if !cs.signals[controlapi.SignalMetrics] {
							if tapActive {
								routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSignalDisabled})
							}
							continue
						}
						if !cs.matcher.Match(&ev) {
							cs.filteredOut.Add(1)
							if tapActive {
								routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
							}
							continue
						}
						if !cs.sampler.Allow(&ev) {
							cs.sampledOut.Add(1)
							if tapActive {
								routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSampledOut})
							}
							continue
						}

						transformedEv, keep := cs.transformer.TransformEvent(ev)
						if !keep {
							cs.filteredOut.Add(1)
							if tapActive {
								routes = append(routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
							}
							continue
						}
						redactedEv, evRedactions := cs.redactor.RedactEvent(transformedEv)
						redactedCount := evRedactions

						if cs.needsOTLP && !addedMetricForSub[i] {
							clonedMetric := proto.Clone(metric).(*metricspb.Metric)
							otlpRedactions := cs.redactor.RedactMetric(clonedMetric)
							if otlpRedactions > redactedCount {
								redactedCount = otlpRedactions
							}
							if subRM[i] == nil {
								subRM[i] = &metricspb.ResourceMetrics{Resource: rm.Resource, SchemaUrl: rm.SchemaUrl}
								accs[i].rmList = append(accs[i].rmList, subRM[i])
							}
							if subSM[i] == nil {
								subSM[i] = &metricspb.ScopeMetrics{Scope: sm.Scope, SchemaUrl: sm.SchemaUrl}
								subRM[i].ScopeMetrics = append(subRM[i].ScopeMetrics, subSM[i])
							}
							subSM[i].Metrics = append(subSM[i].Metrics, clonedMetric)
							addedMetricForSub[i] = true
						}

						accs[i].events = append(accs[i].events, redactedEv)
						cs.forwarded.Add(1)
						if redactedCount > 0 {
							cs.redactedFields.Add(uint64(redactedCount))
						}
						if tapActive {
							routes = append(routes, controlapi.SubscriberDecision{
								Subscriber:     cs.cfg.Name,
								Decision:       controlapi.DecisionForwarded,
								RedactedFields: redactedCount,
							})
						}
					}

					if tapActive {
						e.tapBroker.Publish(controlapi.TapEvent{
							Timestamp: time.Now().UTC(),
							Event:     ev,
							Routes:    routes,
						})
					}
				}
			}
		}
	}

	for i, cs := range cp.subscribers {
		if len(accs[i].events) == 0 {
			continue
		}
		batch := subscriber.Batch{
			Signal: controlapi.SignalMetrics,
			Events: accs[i].events,
		}
		if cs.needsOTLP && len(accs[i].rmList) > 0 {
			batch.Metrics = &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: accs[i].rmList}
		}
		cs.dispatcher.Enqueue(batch)
	}
}

func (e *Engine) recordIngest(ev controlapi.AIEvent, isAI bool) {
	e.totalReceived.Add(1)
	if !isAI {
		e.totalNonAI.Add(1)
		return
	}
	e.totalAI.Add(1)

	e.countersMu.Lock()
	e.bySource[string(ev.Source)]++
	e.byEventType[string(ev.EventType)]++
	if ev.ToolName != "" {
		toolKey := ev.ToolName
		if ev.MCPServer != "" {
			toolKey = ev.MCPServer + "/" + ev.ToolName
		}
		e.topTools[toolKey]++
	}
	if ev.SkillName != "" {
		e.topSkills[ev.SkillName]++
	}
	if ev.Model != "" {
		e.topModels[ev.Model]++
	}
	e.countersMu.Unlock()
}

// Stats returns a point-in-time StatsSnapshot for /v1/stats, /metrics, and external control planes.
func (e *Engine) Stats() controlapi.StatsSnapshot {
	cp := e.active.Load()

	e.countersMu.RLock()
	snap := controlapi.StatsSnapshot{
		APIVersion:    controlapi.APIVersion,
		UptimeSeconds: int64(time.Since(e.startedAt).Seconds()),
		TotalReceived: e.totalReceived.Load(),
		TotalAI:       e.totalAI.Load(),
		TotalNonAI:    e.totalNonAI.Load(),
		BySource:      copyCounterMap(e.bySource),
		ByEventType:   copyCounterMap(e.byEventType),
		TopTools:      copyCounterMap(e.topTools),
		TopSkills:     copyCounterMap(e.topSkills),
		TopModels:     copyCounterMap(e.topModels),
	}
	e.countersMu.RUnlock()

	if cp != nil {
		snap.ConfigHash = cp.hash
		snap.Subscribers = make([]controlapi.SubscriberStats, 0, len(cp.subscribers))
		for _, cs := range cp.subscribers {
			qd, ee, bo, avgLat := cs.dispatcher.Metrics()
			snap.Subscribers = append(snap.Subscribers, controlapi.SubscriberStats{
				Name:           cs.cfg.Name,
				Type:           cs.cfg.Type,
				Received:       cs.received.Load(),
				Forwarded:      cs.forwarded.Load(),
				FilteredOut:    cs.filteredOut.Load(),
				SampledOut:     cs.sampledOut.Load(),
				RedactedFields: cs.redactedFields.Load(),
				QueueDropped:   qd,
				ExportErrors:   ee,
				BytesIn:        cs.bytesIn.Load(),
				BytesOut:       bo,
				AvgLatencyMs:   avgLat,
			})
		}
	}
	return snap
}

func copyCounterMap(in map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// DryRun evaluates a candidate YAML config (or the active config if empty) against an
// OTLP JSON payload without delivering to any real subscribers.
func (e *Engine) DryRun(req controlapi.DryRunRequest) (*controlapi.DryRunResponse, error) {
	var cp *compiledPipeline
	if req.ConfigYAML != "" {
		cfg, hash, err := config.LoadBytes([]byte(req.ConfigYAML))
		if err != nil {
			return nil, fmt.Errorf("invalid candidate config: %w", err)
		}
		cp, err = e.compile(cfg, hash, false)
		if err != nil {
			return nil, err
		}
	} else {
		cp = e.active.Load()
		if cp == nil {
			return nil, fmt.Errorf("no active config")
		}
	}

	payloadBytes, err := json.Marshal(req.Payload)
	if err != nil {
		return nil, fmt.Errorf("encode payload: %w", err)
	}

	unmarshaler := protojson.UnmarshalOptions{DiscardUnknown: true}
	type normalizedItem struct {
		ev   controlapi.AIEvent
		isAI bool
	}
	var items []normalizedItem

	switch req.Signal {
	case controlapi.SignalTraces:
		var otlpReq coltracepb.ExportTraceServiceRequest
		if err := unmarshaler.Unmarshal(payloadBytes, &otlpReq); err != nil {
			return nil, fmt.Errorf("decode OTLP traces JSON: %w", err)
		}
		for _, rs := range otlpReq.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				for _, span := range ss.Spans {
					ev, isAI := e.registry.NormalizeSpan(rs.Resource, ss.Scope, span)
					items = append(items, normalizedItem{ev: ev, isAI: isAI})
				}
			}
		}
	case controlapi.SignalLogs:
		var otlpReq collogspb.ExportLogsServiceRequest
		if err := unmarshaler.Unmarshal(payloadBytes, &otlpReq); err != nil {
			return nil, fmt.Errorf("decode OTLP logs JSON: %w", err)
		}
		for _, rl := range otlpReq.ResourceLogs {
			for _, sl := range rl.ScopeLogs {
				for _, rec := range sl.LogRecords {
					ev, isAI := e.registry.NormalizeLog(rl.Resource, sl.Scope, rec)
					items = append(items, normalizedItem{ev: ev, isAI: isAI})
				}
			}
		}
	case controlapi.SignalMetrics:
		var otlpReq colmetricspb.ExportMetricsServiceRequest
		if err := unmarshaler.Unmarshal(payloadBytes, &otlpReq); err != nil {
			return nil, fmt.Errorf("decode OTLP metrics JSON: %w", err)
		}
		for _, rm := range otlpReq.ResourceMetrics {
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					for _, dp := range ai.ExtractMetricDataPoints(m) {
						ev, isAI := e.registry.NormalizeMetric(rm.Resource, sm.Scope, m, dp)
						items = append(items, normalizedItem{ev: ev, isAI: isAI})
					}
				}
			}
		}
	default:
		return nil, fmt.Errorf("unsupported signal %q (expected traces, logs, or metrics)", req.Signal)
	}

	resp := &controlapi.DryRunResponse{
		TotalItems: len(items),
		Results:    make([]controlapi.DryRunItemResult, 0, len(items)),
	}
	for _, it := range items {
		if it.isAI {
			resp.AIItems++
		} else {
			resp.NonAIItems++
		}
		res := controlapi.DryRunItemResult{
			IsAI:            it.isAI,
			Event:           it.ev,
			RedactedPreview: make(map[string]controlapi.AIEvent),
		}
		if !it.isAI && cp.dropNonAI {
			res.Routes = []controlapi.SubscriberDecision{{Subscriber: "*", Decision: controlapi.DecisionNonAIDropped}}
			resp.Results = append(resp.Results, res)
			continue
		}
		for _, cs := range cp.subscribers {
			if !cs.signals[req.Signal] {
				res.Routes = append(res.Routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSignalDisabled})
				continue
			}
			if !cs.matcher.Match(&it.ev) {
				res.Routes = append(res.Routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
				continue
			}
			if !cs.sampler.Allow(&it.ev) {
				res.Routes = append(res.Routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionSampledOut})
				continue
			}
			transformedEv, keep := cs.transformer.TransformEvent(it.ev)
			if !keep {
				res.Routes = append(res.Routes, controlapi.SubscriberDecision{Subscriber: cs.cfg.Name, Decision: controlapi.DecisionFilteredOut})
				continue
			}
			redactedEv, count := cs.redactor.RedactEvent(transformedEv)
			res.Routes = append(res.Routes, controlapi.SubscriberDecision{
				Subscriber:     cs.cfg.Name,
				Decision:       controlapi.DecisionForwarded,
				RedactedFields: count,
			})
			res.RedactedPreview[cs.cfg.Name] = redactedEv
		}
		resp.Results = append(resp.Results, res)
	}
	return resp, nil
}
