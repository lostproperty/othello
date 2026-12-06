package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/lostproperty/othello/internal/ai"
	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/internal/control"
	"github.com/lostproperty/othello/internal/pipeline"
	"github.com/lostproperty/othello/internal/pluginmgr"
	"github.com/lostproperty/othello/internal/receiver"
	_ "github.com/lostproperty/othello/internal/subscriber" // Register built-in sink plugins.
	"github.com/lostproperty/othello/internal/tap"
	"github.com/lostproperty/othello/pkg/controlapi"
	"github.com/lostproperty/othello/pkg/plugin"
)

var version = "0.1.0-dev"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	var err error
	switch os.Args[1] {
	case "serve":
		err = runServe(os.Args[2:])
	case "validate":
		err = runValidate(os.Args[2:])
	case "tap":
		err = runTap(os.Args[2:])
	case "setup":
		err = runSetup(os.Args[2:])
	case "init":
		err = runInit(os.Args[2:])
	case "plugin", "plugins":
		err = runPlugin(os.Args[2:])
	case "version", "-v", "--version":
		fmt.Printf("othello %s\n", version)
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Print(`Othello — Open-Source AI Telemetry Proxy & Subscriber Hub
Own the signal from your AI agents (Claude Code, OpenAI Codex CLI, GenAI & MCP).

Usage:
  othello <command> [flags]

Commands:
  serve     Run the OTLP AI telemetry proxy with hot-reload and live tap
  init      Install all external plugins declared in othello.yaml
  plugin    Manage sink plugins (list, install, remove, search)
  validate  Validate an othello.yaml configuration file
  tap       Stream live normalized AI events and subscriber routing decisions
  setup     Print ready-to-paste telemetry config for Claude Code or Codex CLI
  version   Print Othello version
`)
}

func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	cfgPath := fs.String("c", "othello.yaml", "path to othello config YAML")
	local := fs.Bool("local", false, "install plugins into ./plugins instead of ~/.othello/plugins")
	upgrade := fs.Bool("upgrade", false, "re-download and overwrite already installed plugins")
	registry := fs.String("registry", "", "override plugin registry URL or local registry.json path")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, _, err := config.LoadFile(*cfgPath)
	if err != nil {
		return err
	}
	dir, err := pluginmgr.DefaultInstallDir(*local)
	if err != nil {
		return err
	}

	results, err := pluginmgr.InitFromConfig(context.Background(), cfg, dir, *registry, *upgrade, nil)
	if err != nil {
		return err
	}
	if len(results) == 0 {
		fmt.Println("All configured subscribers use built-in plugins; nothing to install.")
		return nil
	}
	for _, r := range results {
		switch r.Status {
		case "installed":
			fmt.Printf("  [+] installed %s -> %s\n", r.Name, r.Path)
		case "already_installed":
			fmt.Printf("  [=] %s already installed (%s)\n", r.Name, r.Path)
		case "builtin":
			fmt.Printf("  [*] %s (built-in)\n", r.Name)
		}
	}
	return nil
}

func runPlugin(args []string) error {
	if len(args) == 0 || args[0] == "list" {
		fmt.Println("Built-in sink plugins:")
		for _, t := range plugin.SinkTypes() {
			fmt.Printf("  - %s (built-in)\n", t)
		}
		installed := pluginmgr.ListInstalled(nil)
		fmt.Println("\nInstalled external plugins (othello-sink-*):")
		if len(installed) == 0 {
			fmt.Println("  (none installed yet — try `othello plugin install <name|owner/repo|url|./path>`)")
		} else {
			for _, p := range installed {
				fmt.Printf("  - %-16s %s\n", p.Name, p.Path)
			}
		}
		return nil
	}

	switch args[0] {
	case "install":
		fs := flag.NewFlagSet("plugin install", flag.ContinueOnError)
		name := fs.String("name", "", "explicit plugin type name (optional; inferred from source when possible)")
		ver := fs.String("version", "", "plugin version tag (e.g. v0.1.0)")
		sha := fs.String("sha256", "", "expected SHA-256 hex checksum")
		local := fs.Bool("local", false, "install into ./plugins instead of ~/.othello/plugins")
		registry := fs.String("registry", "", "override official plugin registry URL or local JSON path")
		if err := fs.Parse(reorderFlagArgs(args[1:], map[string]bool{"local": true})); err != nil {
			return err
		}
		if fs.NArg() < 1 {
			return fmt.Errorf("usage: othello plugin install [--local] [--name <type>] [--sha256 <hex>] <name[@ver]|owner/repo[@ver]|https://...|./path>")
		}
		dir, err := pluginmgr.DefaultInstallDir(*local)
		if err != nil {
			return err
		}
		res, err := pluginmgr.Install(context.Background(), pluginmgr.InstallOptions{
			Spec:        fs.Arg(0),
			Name:        *name,
			Version:     *ver,
			SHA256:      *sha,
			InstallDir:  dir,
			RegistryRef: *registry,
		})
		if err != nil {
			return err
		}
		fmt.Printf("Installed plugin %q -> %s (sha256=%s)\n", res.Name, res.BinaryPath, res.SHA256[:12]+"...")
		return nil

	case "remove", "rm", "uninstall":
		fs := flag.NewFlagSet("plugin remove", flag.ContinueOnError)
		local := fs.Bool("local", false, "remove from ./plugins instead of ~/.othello/plugins")
		if err := fs.Parse(reorderFlagArgs(args[1:], map[string]bool{"local": true})); err != nil {
			return err
		}
		if fs.NArg() < 1 {
			return fmt.Errorf("usage: othello plugin remove [--local] <name>")
		}
		dir, err := pluginmgr.DefaultInstallDir(*local)
		if err != nil {
			return err
		}
		removed, err := pluginmgr.Remove(fs.Arg(0), dir)
		if err != nil {
			return err
		}
		fmt.Printf("Removed plugin %s\n", removed)
		return nil

	case "search", "registry":
		fs := flag.NewFlagSet("plugin search", flag.ContinueOnError)
		registry := fs.String("registry", "", "override official plugin registry URL or local JSON path")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		reg, err := pluginmgr.LoadRegistry(context.Background(), *registry, nil)
		if err != nil {
			return err
		}
		fmt.Println("Official Othello plugin registry:")
		for k, entry := range reg.Plugins {
			fmt.Printf("  - %-12s (%s) %s\n", k, entry.Latest, entry.Description)
		}
		return nil

	default:
		return fmt.Errorf("unknown plugin subcommand %q (expected list, install, remove, or search)", args[0])
	}
}

func runValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	cfgPath := fs.String("c", "othello.yaml", "path to othello config YAML")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, hash, err := config.LoadFile(*cfgPath)
	if err != nil {
		return err
	}
	fmt.Printf("valid config %s (hash=%s, drop_non_ai=%v, subscribers=%d)\n",
		*cfgPath, hash, cfg.Server.ShouldDropNonAI(), len(cfg.Subscribers))
	for _, s := range cfg.Subscribers {
		fmt.Printf("  - %s (type=%s, signals=%s, enabled=%v)\n",
			s.Name, s.Type, strings.Join(s.Signals, ","), s.IsEnabled())
	}
	return nil
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	cfgPath := fs.String("c", "", "path to othello config YAML (optional if OTHELLO_CONFIG_YAML or default othello.yaml is used)")
	singlePort := fs.String("port", os.Getenv("PORT"), "run in single-port cloud HTTP mode (OTLP HTTP + Control API on :<port>; auto-enabled when PORT env var is set)")
	logLevel := fs.String("log-level", "info", "log level: debug, info, warn, error")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := newLogger(*logLevel)

	cfg, hash, configSource, watchPath, err := loadServeConfig(*cfgPath)
	if err != nil {
		return err
	}

	// Environment variable overrides for cloud platforms (Railway, Render, Fly.io, Cloud Run).
	if tok := os.Getenv("OTHELLO_INGEST_TOKEN"); tok != "" {
		cfg.Server.IngestToken = tok
	}
	if tok := os.Getenv("OTHELLO_CONTROL_TOKEN"); tok != "" {
		cfg.Server.ControlToken = tok
	}

	broker := tap.NewBroker()
	engine, err := pipeline.NewEngine(cfg, hash, ai.DefaultRegistry(), broker, nil, logger)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Optional private/external ControlPlane plugin (e.g. othello-cloud dynamic subscriber sync).
	if cfg.ControlPlane != nil {
		provider := cfg.ControlPlane.Provider
		if provider == "" {
			provider = "cloud"
		}
		cpFactory, ok := plugin.LookupControlPlane(provider)
		if !ok {
			return fmt.Errorf("control_plane provider %q is not registered in this binary", provider)
		}
		cp, err := cpFactory(cfg.ControlPlane.URL, cfg.ControlPlane.APIKey, cfg.ControlPlane.AgentID, logger)
		if err != nil {
			return fmt.Errorf("init control_plane %q: %w", provider, err)
		}
		go func() {
			if cpErr := cp.Start(ctx, engine.ReloadYAML, engine.Stats); cpErr != nil && ctx.Err() == nil {
				logger.Warn("control_plane plugin stopped", "provider", provider, "error", cpErr)
			}
		}()
	}

	if watchPath != "" {
		go func() {
			if watchErr := config.Watch(ctx, watchPath, logger, engine.Reload); watchErr != nil {
				logger.Warn("config hot-reload watcher stopped", "error", watchErr)
			}
		}()
	}

	// Single-port cloud mode (Railway / Render / Cloud Run): serve OTLP/HTTP + Control API on :$PORT.
	if *singlePort != "" {
		return serveSinglePort(ctx, *singlePort, configSource, hash, cfg, engine, logger)
	}

	grpcRx, err := receiver.NewGRPCReceiver(cfg.Server.OTLPGRPCAddr, cfg.Server.MaxRecvMsgBytes, cfg.Server.IngestToken, engine)
	if err != nil {
		return fmt.Errorf("start OTLP gRPC receiver: %w", err)
	}
	httpRx, err := receiver.NewHTTPReceiver(cfg.Server.OTLPHTTPAddr, cfg.Server.MaxRecvMsgBytes, cfg.Server.IngestToken, engine)
	if err != nil {
		return fmt.Errorf("start OTLP HTTP receiver: %w", err)
	}
	ctrlSrv, err := control.NewServer(cfg.Server.ControlAddr, cfg.Server.ControlToken, engine)
	if err != nil {
		return fmt.Errorf("start control API server: %w", err)
	}

	errCh := make(chan error, 3)
	go func() { errCh <- grpcRx.Serve() }()
	go func() { errCh <- httpRx.Serve() }()
	go func() { errCh <- ctrlSrv.Serve() }()

	logger.Info("othello AI telemetry proxy started",
		"version", version,
		"config", configSource,
		"config_hash", hash,
		"otlp_grpc", grpcRx.Addr(),
		"otlp_http", httpRx.Addr(),
		"control_api", ctrlSrv.Addr(),
		"drop_non_ai", cfg.Server.ShouldDropNonAI(),
		"subscribers", len(cfg.Subscribers),
	)

	select {
	case <-ctx.Done():
		logger.Info("shutting down gracefully...")
	case srvErr := <-errCh:
		if srvErr != nil {
			logger.Error("server exited with error", "error", srvErr)
			return srvErr
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	grpcRx.Shutdown(shutCtx)
	_ = httpRx.Shutdown(shutCtx)
	_ = ctrlSrv.Shutdown(shutCtx)
	_ = engine.Close(shutCtx)
	logger.Info("othello stopped cleanly")
	return nil
}

const defaultCloudConfigYAML = `version: 1
server:
  drop_non_ai: true
subscribers:
  - name: "stdout"
    type: "stdout"
    signals: ["logs", "traces", "metrics"]
    redact:
      strip_prompts: true
      strip_tool_content: true
      mask_patterns: ["api_key", "aws_key", "private_key", "bearer_token"]
`

func loadServeConfig(flagPath string) (cfg *config.Config, hash, source, watchPath string, err error) {
	if flagPath != "" {
		cfg, hash, err = config.LoadFile(flagPath)
		return cfg, hash, flagPath, flagPath, err
	}
	if envYAML := strings.TrimSpace(os.Getenv("OTHELLO_CONFIG_YAML")); envYAML != "" {
		cfg, hash, err = config.LoadBytes([]byte(envYAML))
		return cfg, hash, "env:OTHELLO_CONFIG_YAML", "", err
	}
	if _, statErr := os.Stat("othello.yaml"); statErr == nil {
		cfg, hash, err = config.LoadFile("othello.yaml")
		return cfg, hash, "othello.yaml", "othello.yaml", err
	}
	cfg, hash, err = config.LoadBytes([]byte(defaultCloudConfigYAML))
	return cfg, hash, "built-in default", "", err
}

func serveSinglePort(ctx context.Context, port, configSource, hash string, cfg *config.Config, engine *pipeline.Engine, logger *slog.Logger) error {
	addr := port
	if !strings.Contains(addr, ":") {
		addr = ":" + addr
	}

	otlpHandler := receiver.NewHTTPHandler(cfg.Server.MaxRecvMsgBytes, cfg.Server.IngestToken, engine)
	ctrlHandler := control.NewHandler(cfg.Server.ControlToken, engine)

	mux := http.NewServeMux()
	mux.Handle("/v1/traces", otlpHandler)
	mux.Handle("/v1/logs", otlpHandler)
	mux.Handle("/v1/metrics", otlpHandler)
	mux.Handle("/healthz", ctrlHandler)
	mux.Handle("/readyz", ctrlHandler)
	mux.Handle("/metrics", ctrlHandler)
	mux.Handle("/v1/stats", ctrlHandler)
	mux.Handle("/v1/subscribers", ctrlHandler)
	mux.Handle("/v1/config", ctrlHandler)
	mux.Handle("/v1/config/validate", ctrlHandler)
	mux.Handle("/v1/dry-run", ctrlHandler)
	mux.Handle("/v1/tap", ctrlHandler)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"service":   "othello",
			"version":   version,
			"mode":      "single_port",
			"endpoints": []string{"/v1/traces", "/v1/logs", "/v1/metrics", "/healthz", "/v1/stats", "/v1/tap"},
		})
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	logger.Info("othello AI telemetry proxy started (single-port cloud mode)",
		"version", version,
		"addr", addr,
		"config", configSource,
		"config_hash", hash,
		"ingest_auth", cfg.Server.IngestToken != "",
		"control_auth", cfg.Server.ControlToken != "",
		"drop_non_ai", cfg.Server.ShouldDropNonAI(),
		"subscribers", len(cfg.Subscribers),
	)

	select {
	case <-ctx.Done():
		logger.Info("shutting down gracefully...")
	case srvErr := <-errCh:
		if srvErr != nil {
			return srvErr
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	_ = engine.Close(shutCtx)
	logger.Info("othello stopped cleanly")
	return nil
}

func runTap(args []string) error {
	fs := flag.NewFlagSet("tap", flag.ContinueOnError)
	addr := fs.String("addr", "http://127.0.0.1:4319", "Othello Control API base URL")
	source := fs.String("source", "", "filter by AI source (claude_code, codex, genai, mcp, gemini_cli)")
	eventType := fs.String("event", "", "filter by normalized event type (prompt, tool_call, skill_usage, mcp_call, ...)")
	sig := fs.String("signal", "", "filter by OTLP signal (traces, logs, metrics)")
	sub := fs.String("subscriber", "", "filter by subscriber name")
	token := fs.String("token", os.Getenv("OTHELLO_CONTROL_TOKEN"), "optional control bearer token")
	rawJSON := fs.Bool("json", false, "output raw TapEvent JSON lines")
	if err := fs.Parse(args); err != nil {
		return err
	}

	u, err := url.Parse(strings.TrimRight(*addr, "/") + "/v1/tap")
	if err != nil {
		return err
	}
	q := u.Query()
	if *source != "" {
		q.Set("source", *source)
	}
	if *eventType != "" {
		q.Set("event_type", *eventType)
	}
	if *sig != "" {
		q.Set("signal", *sig)
	}
	if *sub != "" {
		q.Set("subscriber", *sub)
	}
	u.RawQuery = q.Encode()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	if *token != "" {
		req.Header.Set("Authorization", "Bearer "+*token)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("connect to %s: %w", u.String(), err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("tap endpoint returned HTTP %d", resp.StatusCode)
	}

	fmt.Fprintf(os.Stderr, "Connected to Othello live tap (%s). Press Ctrl+C to exit.\n", u.String())
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if *rawJSON {
			fmt.Println(payload)
			continue
		}
		var te controlapi.TapEvent
		if err := json.Unmarshal([]byte(payload), &te); err != nil {
			continue
		}
		printTapEvent(te)
	}
	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

func printTapEvent(te controlapi.TapEvent) {
	ev := te.Event
	var details []string
	if ev.Model != "" {
		details = append(details, "model="+ev.Model)
	}
	if ev.MCPServer != "" {
		details = append(details, "mcp="+ev.MCPServer)
	}
	if ev.ToolName != "" {
		details = append(details, "tool="+ev.ToolName)
	}
	if ev.SkillName != "" {
		details = append(details, "skill="+ev.SkillName)
	}
	if ev.Decision != "" {
		details = append(details, "decision="+ev.Decision)
	}
	if ev.Tokens != nil && ev.Tokens.Total > 0 {
		details = append(details, fmt.Sprintf("tokens=%d", ev.Tokens.Total))
	}
	if ev.CostUSD > 0 {
		details = append(details, fmt.Sprintf("cost=$%.4f", ev.CostUSD))
	}
	if ev.DurationMs > 0 {
		details = append(details, fmt.Sprintf("dur=%.0fms", ev.DurationMs))
	}

	routes := make([]string, 0, len(te.Routes))
	for _, r := range te.Routes {
		tag := fmt.Sprintf("%s:%s", r.Subscriber, r.Decision)
		if r.RedactedFields > 0 {
			tag += fmt.Sprintf("(redacted=%d)", r.RedactedFields)
		}
		routes = append(routes, tag)
	}

	fmt.Printf("%s [%s/%s] %-14s %s  -> [%s]\n",
		te.Timestamp.Format("15:04:05"),
		ev.Source,
		ev.Signal,
		ev.EventType,
		strings.Join(details, " "),
		strings.Join(routes, ", "),
	)
}

func runSetup(args []string) error {
	target := "all"
	if len(args) > 0 {
		target = strings.ToLower(args[0])
	}

	claudeSnippet := `# ── Claude Code → Othello (OTLP gRPC :4317) ─────────────────────────────
export CLAUDE_CODE_ENABLE_TELEMETRY=1
export OTEL_METRICS_EXPORTER=otlp
export OTEL_LOGS_EXPORTER=otlp
export OTEL_TRACES_EXPORTER=otlp
export OTEL_EXPORTER_OTLP_PROTOCOL=grpc
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
# Optional: enable rich prompt/tool capture (Othello can scrub before 3rd parties!)
# export OTEL_LOG_USER_PROMPTS=1
# export OTEL_LOG_TOOL_DETAILS=1
`

	codexSnippet := `# ── OpenAI Codex CLI → Othello (add to ~/.codex/config.toml) ────────────
[otel]
environment = "local"
log_user_prompt = false

[otel.exporter.otlp-http]
endpoint = "http://localhost:4318/v1/logs"
protocol = "binary"

[otel.trace_exporter.otlp-http]
endpoint = "http://localhost:4318/v1/traces"
protocol = "binary"

[otel.metrics_exporter.otlp-http]
endpoint = "http://localhost:4318/v1/metrics"
protocol = "binary"
`

	switch target {
	case "claude", "claude-code", "claude_code":
		fmt.Print(claudeSnippet)
	case "codex", "openai-codex":
		fmt.Print(codexSnippet)
	case "all":
		fmt.Print(claudeSnippet)
		fmt.Println()
		fmt.Print(codexSnippet)
	default:
		return fmt.Errorf("unknown setup target %q (expected claude-code, codex, or all)", target)
	}
	return nil
}

func reorderFlagArgs(args []string, boolFlags map[string]bool) []string {
	var flags, positional []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") && a != "-" {
			flags = append(flags, a)
			trimmed := strings.TrimLeft(a, "-")
			if !strings.Contains(trimmed, "=") && !boolFlags[trimmed] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
		} else {
			positional = append(positional, a)
		}
	}
	return append(flags, positional...)
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}
