// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"syscall"
	"time"

	dingo "github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/node"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.uber.org/automaxprocs/maxprocs"
)

const (
	programName = "dingo"
)

func slogPrintf(format string, v ...any) {
	slog.Info(fmt.Sprintf(format, v...),
		"component", programName,
	)
}

var (
	globalFlags = struct {
		debug bool
	}{}
	configFile string
	// logExportShutdown flushes OTLP log export at exit; commonRun sets it.
	logExportShutdown = func(context.Context) error { return nil }
)

// errShutdownRequested reports that a shutdown signal interrupted startup
// before the command began serving. It is not a failure: run exits 0 without
// logging it, as it does for a signal received by a running node.
var errShutdownRequested = errors.New("shutdown requested during startup")

func commonRun(
	ctx context.Context,
	cfg *config.Config,
	migrationConfigs ...*config.Config,
) (*slog.Logger, error) {
	// Configure logger from config. The --debug flag is the highest-precedence
	// override (CLI > env > YAML > defaults): it forces debug level and source
	// locations regardless of the configured level.
	logger, levelOK, formatOK := newLogger(
		os.Stdout,
		cfg.Logging.Format,
		cfg.Logging.Level,
		globalFlags.debug,
	)
	telemetryNetwork := cfg.Network
	telemetryNetworkMagic := cfg.NetworkMagic
	if cfg.HasNamedChains() {
		telemetryNetwork = ""
		telemetryNetworkMagic = 0
	}
	logger, logExportShutdown = withOTLPLogs(
		ctx,
		logger,
		func(ctx context.Context) (*resource.Resource, error) {
			return dingo.NewTelemetryResource(
				ctx,
				cfg.TracingServiceName,
				telemetryNetwork,
				telemetryNetworkMagic,
			)
		},
		os.Stderr,
	)
	slog.SetDefault(logger)
	// Config-validation warnings go to stderr, not the logger: a high
	// configured level (e.g. error) would otherwise suppress them, leaving the
	// operator with no feedback that their value was ignored.
	if !levelOK {
		fmt.Fprintf(
			os.Stderr,
			"%s: unknown logging level %q, using info\n",
			programName, cfg.Logging.Level,
		)
	}
	if !formatOK {
		fmt.Fprintf(
			os.Stderr,
			"%s: unknown logging format %q, using text\n",
			programName, cfg.Logging.Format,
		)
	}
	// After the warnings above, which name the value the operator configured.
	applyDebugLevelOverride(cfg, globalFlags.debug)
	// Configure max processes with our logger wrapper, toss undo func
	_, err := maxprocs.Set(maxprocs.Logger(slogPrintf))
	if err != nil {
		return nil, fmt.Errorf("configuring max processes: %w", err)
	}
	logger.Info(
		"version: "+version.GetVersionString(),
		"component", programName,
	)
	// Before any command opens the consensus store: opening an API-mode store
	// in core mode would otherwise latch the mode before its rows are copied.
	migrationCfg := cfg
	if len(migrationConfigs) > 0 && migrationConfigs[0] != nil {
		migrationCfg = migrationConfigs[0]
	}
	if err := node.MigrateToIndexerDB(ctx, migrationCfg, logger); err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return nil, errShutdownRequested
		}
		return nil, fmt.Errorf("migrate to the IndexerDB layout: %w", err)
	}
	return logger, nil
}

func validateChainsCommand(cmd *cobra.Command, cfg *config.Config) error {
	if !cfg.HasNamedChains() || effectiveRunMode(cmd, cfg).RequiresListeners() {
		return nil
	}
	name := cmd.CommandPath()
	if name == "" {
		name = programName
	}
	return fmt.Errorf(
		"chains config requires a serving node command; %s operates on one node",
		name,
	)
}

// applyDebugLevelOverride records the --debug override in cfg so anything that
// reports the configured level, such as the startup effective-configuration
// line, matches the level the logger actually uses.
func applyDebugLevelOverride(cfg *config.Config, debug bool) {
	if debug {
		cfg.Logging.Level = "debug"
	}
}

// newLogger builds a slog.Logger writing to w. format selects the handler
// ("json" for JSON, anything else for text); level sets the minimum level;
// debug forces debug level and source locations. The two bools report whether
// level/format were recognized so the caller can warn on unknown values.
func newLogger(
	w io.Writer,
	format, level string,
	debug bool,
) (*slog.Logger, bool, bool) {
	logLevel, levelOK := parseLogLevel(level)
	addSource := false
	if debug {
		logLevel = slog.LevelDebug
		addSource = true
	}
	opts := &slog.HandlerOptions{
		AddSource: addSource,
		Level:     logLevel,
	}
	resolvedFormat, formatOK := config.ResolveLogFormat(format)
	var handler slog.Handler
	if resolvedFormat == "json" {
		handler = slog.NewJSONHandler(w, opts)
	} else {
		handler = slog.NewTextHandler(w, opts)
	}
	return slog.New(tracing.NewLogHandler(handler)), levelOK, formatOK
}

// parseLogLevel maps a config level string to a slog.Level. It returns
// ok=false for an unrecognized value so the caller can warn; an empty value
// is treated as the default ("info").
func parseLogLevel(level string) (slog.Level, bool) {
	name, ok := config.ResolveLogLevel(level)
	switch name {
	case "debug":
		return slog.LevelDebug, ok
	case "warn":
		return slog.LevelWarn, ok
	case "error":
		return slog.LevelError, ok
	default:
		return slog.LevelInfo, ok
	}
}

func listAllPlugins() string {
	var buf strings.Builder
	host, err := internalplugins.NewHost()
	if err != nil {
		return fmt.Sprintf("failed to build plugin host: %v\n", err)
	}
	buf.WriteString("Available plugins:\n")
	var previous string
	for _, provider := range host.Providers() {
		capability := provider.Capability.Name()
		if capability != previous {
			fmt.Fprintf(&buf, "\n%s:\n", capability)
			previous = capability
		}
		fmt.Fprintf(&buf, "  %s: %s\n", provider.Name, provider.Description)
	}

	return buf.String()
}

// topLevelCommand returns the top-level subcommand under root for cmd
// (walking up past any nested subcommands such as `mithril list`), or
// nil when cmd is the bare root command itself.
func topLevelCommand(cmd *cobra.Command) *cobra.Command {
	if !cmd.HasParent() {
		return nil
	}
	top := cmd
	for top.Parent().HasParent() {
		top = top.Parent()
	}
	return top
}

// effectiveRunMode reports the run mode a command invocation will
// actually execute, which governs the config it requires. Only the bare
// `dingo` process honors the configured runMode; each explicit
// subcommand runs a fixed operation, so its listener/source requirements
// come from the command (cmd, the leaf being run) rather than cfg.RunMode.
func effectiveRunMode(cmd *cobra.Command, cfg *config.Config) config.RunMode {
	top := topLevelCommand(cmd)
	if top == nil {
		// Bare root command dispatches on the configured run mode,
		// falling through to serve for an empty or unrecognized mode
		// (matching rootCmd's dispatch default). Serving-listener checks
		// therefore still apply to an invalid runMode; the invalid mode
		// itself is reported separately by Validate.
		if cfg.RunMode.Valid() && cfg.RunMode != "" {
			return cfg.RunMode
		}
		return config.RunModeServe
	}
	switch top.Name() {
	case "serve":
		return config.RunModeServe
	case "load":
		return config.RunModeLoad
	case "sync":
		// `dingo sync [--mithril]` runs the Mithril snapshot sync, which
		// starts a metrics listener and an optional pprof debug listener.
		return config.RunModeSync
	case "mithril":
		// `mithril sync` binds the metrics/debug listeners and `mithril
		// serve` binds only the artifact server; `list`, `show`,
		// `snapshot create` and bare `mithril` start nothing.
		switch cmd.Name() {
		case "sync":
			return config.RunModeSync
		case "serve":
			return config.RunModeMithrilServe
		}
		return config.RunModeMithril
	case "database":
		// `dingo database snapshot|restore|truncate` are offline
		// maintenance commands against the local data directory; none of
		// them start any listener.
		return config.RunModeDatabase
	default:
		// No other non-informational top-level command exists today;
		// fall back to full serving validation so a future command's
		// misconfiguration is caught rather than silently skipped.
		return config.RunModeServe
	}
}

// isInformationalCommand reports whether a top-level command only prints
// static information — version, list, and cobra's built-in help and
// completion commands — and therefore needs no runtime configuration at
// all: config loading and validation are skipped for them. (cobra runs
// the root PersistentPreRunE for help and completion too, so without
// the exemption a missing or invalid config would block `dingo help`
// and shell-completion generation.)
func isInformationalCommand(top *cobra.Command) bool {
	if top == nil {
		return false
	}
	switch top.Name() {
	case "version", "list", "help", "completion":
		return true
	default:
		return false
	}
}

func listCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List all available plugins",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Print(listAllPlugins())
		},
	}
	return cmd
}

// closeProfileFile closes f, reporting a close failure to stderr instead of
// silently dropping it -- a truncated profile file is otherwise
// indistinguishable from a clean one until someone tries to load it.
func closeProfileFile(stderr io.Writer, f *os.File, kind string) {
	if err := f.Close(); err != nil {
		fmt.Fprintf(stderr, "could not close %s profile file: %v\n", kind, err)
	}
}

// mergeConfigSources merges YAML, environment and CLI flags, in rising
// precedence, then reads file-backed secrets from the merged result.
func mergeConfigSources(
	cmd *cobra.Command,
	configFile string,
) (*config.Config, error) {
	cfg, err := loadMergedConfig(cmd, configFile)
	if err != nil {
		return nil, err
	}
	if err := cfg.ResolveSecretFiles(); err != nil {
		return nil, fmt.Errorf("reading secret files: %w", err)
	}
	config.PublishConfig(cfg)
	return cfg, nil
}

// loadMergedConfig merges YAML, environment and CLI flags without reading
// secret files, for commands that use no node secrets.
func loadMergedConfig(
	cmd *cobra.Command,
	configFile string,
) (*config.Config, error) {
	cfg, err := config.LoadConfig(configFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load config: %w", err)
	}
	// Provenance is deliberately not populated by LoadConfig: an
	// in-package test DeepEquals the whole struct it returns.
	if err := cfg.RecordSourceProvenance(configFile); err != nil {
		return nil, fmt.Errorf("recording config provenance: %w", err)
	}
	if err := config.ApplyFlags(cmd, cfg); err != nil {
		return nil, fmt.Errorf("applying CLI flags: %w", err)
	}
	return cfg, nil
}

func rejectUnsupportedDevnetRootFlags(cmd *cobra.Command) error {
	var unsupported []string
	rootFlags := cmd.Root().PersistentFlags()
	// Devnet-local flags can shadow root flags with the same name, such as --data-dir.
	localFlags := cmd.LocalNonPersistentFlags()
	rootFlags.VisitAll(func(flag *pflag.Flag) {
		if flag.Name != "debug" &&
			localFlags.Lookup(flag.Name) == nil &&
			cmd.Flags().Changed(flag.Name) {
			unsupported = append(unsupported, "--"+flag.Name)
		}
	})
	if len(unsupported) == 0 {
		return nil
	}
	return fmt.Errorf(
		"dingo devnet does not support root flags: %s",
		strings.Join(unsupported, ", "),
	)
}

func main() {
	// run's body executes as a normal function return -- not os.Exit --
	// specifically so its deferred CPU-profile cleanup always runs before
	// the process actually terminates, on every path out of run().
	os.Exit(run())
}

func run() int {
	// Parse profiling flags before cobra setup (handle both --flag=value and --flag value syntax)
	cpuprofile := ""
	memprofile := ""
	var newArgs []string
	args := os.Args
	if len(args) > 0 {
		args = args[1:] // Skip program name
	} else {
		args = []string{}
	}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case strings.HasPrefix(arg, "--cpuprofile="):
			cpuprofile = strings.TrimPrefix(arg, "--cpuprofile=")
		case arg == "--cpuprofile" && i+1 < len(args):
			cpuprofile = args[i+1]
			i++ // Skip next arg
		case strings.HasPrefix(arg, "--memprofile="):
			memprofile = strings.TrimPrefix(arg, "--memprofile=")
		case arg == "--memprofile" && i+1 < len(args):
			memprofile = args[i+1]
			i++ // Skip next arg
		default:
			// Not a profiling flag, keep it
			newArgs = append(newArgs, arg)
		}
	}
	// Reconstruct os.Args with program name (os.Args[0] is never nil in practice, but nilaway doesn't know this)
	progArg := programName
	if len(os.Args) > 0 {
		progArg = os.Args[0]
	}
	os.Args = append([]string{progArg}, newArgs...)

	// Initialize CPU profiling (starts immediately, stops on exit)
	if cpuprofile != "" {
		cpuprofile = filepath.Clean(cpuprofile)
		fmt.Fprintf(
			os.Stderr,
			"Starting CPU profiling to %q\n",
			cpuprofile,
		) //nolint:gosec // stderr output, no XSS risk
		//nolint:gosec // the operator supplies this local profiling output path
		f, err := os.OpenFile(
			cpuprofile,
			os.O_CREATE|os.O_WRONLY|os.O_TRUNC,
			0o600,
		)
		if err != nil {
			fmt.Fprintf(os.Stderr, "could not create CPU profile: %v\n", err)
			return 1
		}
		defer closeProfileFile(os.Stderr, f, "CPU")
		if err := pprof.StartCPUProfile(f); err != nil {
			fmt.Fprintf(os.Stderr, "could not start CPU profile: %v\n", err)
			return 1
		}
		defer func() {
			pprof.StopCPUProfile()
			fmt.Fprintf(os.Stderr, "CPU profiling stopped\n")
		}()
	}

	rootCmd := &cobra.Command{
		Use:           programName,
		Short:         "Dingo - a Go Cardano node",
		SilenceErrors: true,
		Long: `Dingo - a Go Cardano node by Blink Labs.

Configuration Precedence (highest to lowest):
  1. CLI flags          (e.g. --network preview)
  2. Environment vars   (e.g. CARDANO_NETWORK=preview)
  3. Config file        (dingo.yaml or --config path)
  4. Built-in defaults

Plugins:
  Provider selectors use --blob, --metadata, --mempool,
  --blockfrost-provider, --kupo-provider, --mesh-provider,
  --utxorpc-provider, and --ogmios-provider.
  Provider configuration uses the plugins YAML tree or generic
  DINGO_PLUGINS_* environment variables. Run 'dingo list' to see providers.

Storage Mode:
  --storage-mode sets the global storage mode for all plugins. Use "core"
  for minimal validation data or "api" for full indexing (witnesses,
  scripts, datums, redeemers). Dev mode always enables "api" mode.

Network:
  --network sets the Cardano network name and automatically derives the
  path to the corresponding Cardano node config files (genesis, topology).
  This overrides the CARDANO_NETWORK env var and the network config field.

Database Workers:
  --db-workers controls the worker pool size.`,
		// This feature's fatal startup errors (node settings gate
		// mismatches, restore rejections) are carefully worded to name the
		// exact conflicting values and source; roughly 200 lines of flag
		// help printed underneath buries that message even though the
		// Error: line still prints first. SilenceUsage only affects the
		// automatic usage dump on an error return from RunE/
		// PersistentPreRunE, not explicit `--help` or `-h` output, so this
		// does not touch the help text itself.
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg := config.FromContext(cmd.Context())
			if cfg == nil {
				return errors.New("no config found in context")
			}

			// When no subcommand given, check RunMode from config.
			// cfg.RunMode is a configured mode (validated by
			// RunMode.Valid); the effective-only sync/mithril modes never
			// reach here.
			switch cfg.RunMode { //nolint:exhaustive // sync/mithril are effective-only, never configured
			case config.RunModeLoad:
				// Validate() has already enforced that ImmutableDbPath
				// is set for load mode
				return loadRun(
					cmd.Context(),
					[]string{cfg.ImmutableDbPath},
					cfg,
				)
			case config.RunModeServe, config.RunModeDev, config.RunModeLeios:
				// serve, dev, and leios modes all run the server
				return serveRun(cmd, args, cfg)
			default:
				// Empty or unrecognized RunMode defaults to serve mode
				return serveRun(cmd, args, cfg)
			}
		},
	}
	// Global flags
	rootCmd.PersistentFlags().
		BoolVarP(&globalFlags.debug, "debug", "D", false, "enable debug logging")
	rootCmd.PersistentFlags().
		StringVar(&configFile, "config", "", "path to config file")
	config.RegisterFlags(rootCmd)

	rootCmd.PersistentPreRunE = func(
		cmd *cobra.Command, args []string,
	) (retErr error) {
		top := topLevelCommand(cmd)

		// The informational commands (version, list, help, completion)
		// print static output and read no configuration, so they skip
		// config loading and validation entirely: they must work even
		// when the config file is missing or invalid.
		if isInformationalCommand(top) {
			return nil
		}
		// The devnet command builds an isolated runtime config and invokes this
		// binary again. Loading the caller's config here would make that shortcut
		// depend on whatever node configuration happens to be in the working dir.
		if top != nil && top.Name() == "devnet" {
			return rejectUnsupportedDevnetRootFlags(cmd)
		}

		// `dingo plugin` manages the plugin directory and needs only the
		// plugin store settings: no network, database, listener or node
		// secret, so an unreadable secret file must not stop it.
		if top != nil && top.Name() == "plugin" {
			cfg, err := loadMergedConfig(cmd, configFile)
			if err != nil {
				return err
			}
			if err := cfg.PluginStore.Validate(); err != nil {
				return fmt.Errorf("invalid plugin store configuration: %w", err)
			}
			cmd.SetContext(config.WithContext(cmd.Context(), cfg))
			return nil
		}
		cfg, err := mergeConfigSources(cmd, configFile)
		if err != nil {
			return err
		}
		if err := validateChainsCommand(cmd, cfg); err != nil {
			return err
		}

		// Gated settings persisted in the database supply defaults, so a
		// bare `dingo` resumes the network and storage mode it was created
		// with. This must precede ApplyDefaults, Validate, and topology
		// loading, all of which derive from Network.
		startup, err := resolveStartupSettings(
			cfg, effectiveRunMode(cmd, cfg), slog.Default(),
		)
		if err != nil {
			return fmt.Errorf("resolving persisted node settings: %w", err)
		}
		defer func() {
			if retErr != nil {
				startup.shutdown(cmd.Context())
			}
		}()
		// settingsresolve publishes the config it resolves. Named resolution
		// visits children, so restore the aggregate process snapshot afterward.
		config.PublishConfig(cfg)

		// `dingo load <path>`: the positional argument is the
		// highest-precedence source for ImmutableDbPath; merge it before
		// validation so a config with runMode "load" and no
		// immutableDbPath doesn't fail spuriously.
		if top != nil && top.Name() == "load" && len(args) > 0 {
			if err := cfg.UpdateChainConfigs(func(
				_ string, chainCfg *config.Config,
			) error {
				chainCfg.ImmutableDbPath = args[0]
				return nil
			}); err != nil {
				return err
			}
		}

		// Every configuration source is merged at this point (defaults,
		// YAML, environment, CLI flags, and the load positional
		// argument), so defaults derived from other settings can now be
		// filled in and the final configuration validated.
		cfg.ApplyDefaults()
		config.PublishConfig(cfg)
		mode := effectiveRunMode(cmd, cfg)
		if err := config.ValidateChainProcessSettings(
			cfg,
			cfg.ChainConfigs(),
		); err != nil {
			return fmt.Errorf("invalid chain process settings: %w", err)
		}

		if err := cfg.UpdateChainConfigs(func(
			_ string, chainCfg *config.Config,
		) error {
			return chainCfg.Validate(mode)
		}); err != nil {
			return fmt.Errorf("invalid configuration: %w", err)
		}
		chains := cfg.ChainConfigs()
		if mode.RequiresListeners() {
			if err := config.ValidateChainResources(chains, mode); err != nil {
				return fmt.Errorf("invalid chain resources: %w", err)
			}
		}

		host, err := internalplugins.NewHost()
		if err != nil {
			return fmt.Errorf("create plugin host: %w", err)
		}
		if err := cfg.UpdateChainConfigs(func(
			_ string, chainCfg *config.Config,
		) error {
			return host.ValidateSelection(
				plugin.CapabilityConsensus,
				chainCfg.Plugins.Consensus.Provider,
				chainCfg.Plugins.Consensus.Config,
			)
		}); err != nil {
			return fmt.Errorf("invalid consensus plugin selection: %w", err)
		}

		// Topology derives from the network and topology settings, so it
		// is resolved only now that the merged configuration is final and
		// valid — resolving it earlier could reject a YAML/env value a
		// CLI flag has since repaired.
		//
		// `dingo database snapshot|restore|truncate` never opens a peer
		// connection (see RunModeDatabase's doc comment) and its --network
		// is only used to validate the local data directory's own recorded
		// settings, not to look up bootstrap peers — resolving topology for
		// it would spuriously fail for any network without a bundled
		// static topology.json (e.g. devnet, or any custom network name),
		// even though the command never uses it.
		if effectiveRunMode(cmd, cfg) != config.RunModeDatabase {
			if err := cfg.UpdateChainConfigs(func(
				_ string, chainCfg *config.Config,
			) error {
				_, err := config.LoadTopologyConfigFor(chainCfg)
				return err
			}); err != nil {
				return fmt.Errorf("loading topology: %w", err)
			}
			if !cfg.HasNamedChains() {
				if _, err := config.LoadTopologyConfig(); err != nil {
					return fmt.Errorf("loading topology: %w", err)
				}
			}
		}

		cmd.SetContext(withStartupProbes(
			config.WithContext(cmd.Context(), cfg), startup,
		))
		return nil
	}

	// Subcommands
	rootCmd.AddCommand(serveCommand())
	rootCmd.AddCommand(loadCommand())
	rootCmd.AddCommand(listCommand())
	rootCmd.AddCommand(versionCommand())
	rootCmd.AddCommand(devnetCommand())
	rootCmd.AddCommand(mithrilCommand())
	rootCmd.AddCommand(syncCommand())
	rootCmd.AddCommand(databaseCommand())
	rootCmd.AddCommand(pluginCommand())

	// Execute cobra command
	exitCode := 0
	if err := executeWithSignalContext(rootCmd); err != nil &&
		!errors.Is(err, errShutdownRequested) {
		logExecuteError(slog.Default(), err)
		exitCode = 1
	}
	flushCtx, cancelFlush := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	if err := logExportShutdown(flushCtx); err != nil {
		fmt.Fprintf(
			os.Stderr,
			"%s: flushing exported logs: %v\n",
			programName, err,
		)
	}
	cancelFlush()

	// Finalize memory profiling before exit
	if memprofile != "" {
		memprofile = filepath.Clean(memprofile)
		//nolint:gosec // the operator supplies this local profiling output path
		f, err := os.OpenFile(
			memprofile,
			os.O_CREATE|os.O_WRONLY|os.O_TRUNC,
			0o600,
		)
		if err != nil {
			fmt.Fprintf(os.Stderr, "could not create memory profile: %v\n", err)
		} else {
			if err := pprof.WriteHeapProfile(f); err != nil {
				fmt.Fprintf(os.Stderr, "could not write memory profile: %v\n", err)
			} else {
				fmt.Fprintf(os.Stderr, "Memory profiling complete\n")
			}
			closeProfileFile(os.Stderr, f, "memory")
		}
	}

	return exitCode
}

// logExecuteError logs a command's final error. Errors can embed
// aggregator-controlled text, and slog's JSON handler passes C1 controls such
// as U+009B through unescaped, so the message is escaped here.
func logExecuteError(logger *slog.Logger, err error) {
	logger.Error(mithril.EscapeText(err.Error()))
}

func executeWithSignalContext(cmd *cobra.Command) error {
	parent := cmd.Context()
	if parent == nil {
		parent = context.Background()
	}
	ctx, stop := signal.NotifyContext(
		parent, syscall.SIGINT, syscall.SIGTERM,
	)
	defer stop()
	return cmd.ExecuteContext(ctx)
}
