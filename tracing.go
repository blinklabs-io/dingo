// Copyright 2024 Blink Labs Software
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

package dingo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"

	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/gouroboros/muxer"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	"go.opentelemetry.io/contrib/exporters/autoexport"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	oteltrace "go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// warnIfTracingMisconfigured logs a warning when stdout span export is
// requested while tracing itself is disabled. setupTracing is only called
// when tracing is enabled (see Node.Run), so tracingStdout on its own never
// creates an exporter and would otherwise be silently ignored.
func (n *Node) warnIfTracingMisconfigured() {
	if n.config.tracing || !n.config.tracingStdout {
		return
	}
	n.config.logger.Warn(
		"tracing stdout export is enabled but tracing is disabled, so no spans"+
			" will be exported; enable tracing (yaml tracing: true, --tracing,"+
			" or DINGO_TRACING_ENABLED=true) or turn off the stdout option",
		"component", "tracing",
	)
}

type processTracingRecorders struct {
	chain    string
	writes   *muxer.WriteRecorder
	receives *blockfetch.ReceiveRecorder
}

// ProcessTracing coordinates the process-global tracer with every named
// node's native transport observations.
type ProcessTracing struct {
	ready     chan struct{}
	readyOnce sync.Once
	mu        sync.Mutex
	readyErr  error
	recorders []processTracingRecorders
	shutdown  func(context.Context) error
	stopOnce  sync.Once
	stopErr   error
}

// NewProcessTracing creates tracing coordination for one process host.
func NewProcessTracing() *ProcessTracing {
	return &ProcessTracing{ready: make(chan struct{})}
}

func (p *ProcessTracing) signalReady(err error) {
	if p == nil {
		return
	}
	p.readyOnce.Do(func() {
		p.mu.Lock()
		p.readyErr = err
		p.mu.Unlock()
		close(p.ready)
	})
}

// FailReady unblocks peers when the owner exits before installing tracing.
func (p *ProcessTracing) FailReady(err error) {
	if err == nil {
		err = errors.New("process tracing owner stopped before setup")
	}
	p.signalReady(err)
}

// WaitReady waits until the process tracing owner has installed the provider
// or reports why it could not do so.
func (p *ProcessTracing) WaitReady(ctx context.Context) error {
	if p == nil {
		return nil
	}
	select {
	case <-p.ready:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.readyErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *ProcessTracing) addRecorders(
	chain string,
	writes *muxer.WriteRecorder,
	receives *blockfetch.ReceiveRecorder,
) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recorders = append(p.recorders, processTracingRecorders{
		chain: chain, writes: writes, receives: receives,
	})
}

func (p *ProcessTracing) setShutdown(shutdown func(context.Context) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.shutdown = shutdown
}

// Shutdown replays every named node's native observations, finalizes the
// shared provider, and disables process block tracing. It is idempotent.
func (p *ProcessTracing) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	p.stopOnce.Do(func() {
		defer tracing.Disable()
		p.mu.Lock()
		shutdown := p.shutdown
		p.mu.Unlock()
		if shutdown != nil {
			p.stopErr = shutdown(ctx)
		}
	})
	return p.stopErr
}

func (n *Node) setupTracing(ctx context.Context) error {
	pools := make([][28]byte, 0, len(n.config.tracingAlwaysSamplePools))
	for _, p := range n.config.tracingAlwaysSamplePools {
		pool, err := internalconfig.ParsePoolKeyHash(p)
		if err != nil {
			return fmt.Errorf("tracing always-sample pools: %w", err)
		}
		pools = append(pools, pool)
	}
	if n.config.tracingComplete {
		capacity := n.config.cfg.TracingTransportCapacity
		var err error
		n.requestWriteRecorder, err = muxer.NewWriteRecorder(capacity)
		if err != nil {
			return fmt.Errorf("tracing transport capacity: %w", err)
		}
		n.bodyReceiveRecorder, err = blockfetch.NewReceiveRecorder(capacity)
		if err != nil {
			return fmt.Errorf("tracing receive capacity: %w", err)
		}
		if n.config.processTracing != nil {
			n.config.processTracing.addRecorders(
				n.config.chainInstanceName,
				n.requestWriteRecorder,
				n.bodyReceiveRecorder,
			)
		}
	}
	if n.config.processTracing != nil && !n.config.processTracingOwner {
		return nil
	}
	traceExporter, err := n.traceExporter(ctx)
	if errors.Is(err, errAutoexportFailed) && !n.config.tracingComplete {
		// Only the standard OTEL_* variables chose this exporter; a typo
		// there must not stop the node, so tracing stays off instead.
		n.config.logger.Warn(
			"tracing disabled: cannot build the span exporter the "+
				"OTEL_* environment selects",
			"component", "tracing",
			"OTEL_TRACES_EXPORTER", os.Getenv("OTEL_TRACES_EXPORTER"),
			"error", err,
		)
		return nil
	}
	if err != nil {
		return err
	}
	if n.config.tracingComplete &&
		autoexport.IsNoneSpanExporter(traceExporter) {
		return errors.New(
			"complete tracing requires a span exporter that produces output",
		)
	}
	res, err := n.telemetryResource(ctx)
	if err != nil {
		return errors.Join(err, traceExporter.Shutdown(ctx))
	}
	var tracerProvider *trace.TracerProvider
	if n.config.tracingComplete {
		completion := tracing.NewCompletion(traceExporter)
		tracerProvider = trace.NewTracerProvider(
			trace.WithSpanProcessor(completion),
			trace.WithResource(res),
			trace.WithSampler(completeSampler()),
			trace.WithRawSpanLimits(tracing.CompleteSpanLimits()),
		)
		shutdown := func(ctx context.Context) error {
			replay := trace.NewTracerProvider(
				trace.WithSpanProcessor(completion.ReplayProcessor(ctx)),
				trace.WithResource(res),
				trace.WithSampler(completeSampler()),
				trace.WithRawSpanLimits(tracing.CompleteSpanLimits()),
			)
			var transportErr error
			if n.config.processTracing == nil {
				chainCtx := tracing.WithChainInstance(
					ctx,
					n.config.chainInstanceName,
				)
				transportErr = errors.Join(
					traceRequestWrites(
						chainCtx,
						n.requestWriteRecorder,
						replay,
					),
					traceBodyReceives(
						chainCtx,
						n.bodyReceiveRecorder,
						replay,
					),
				)
			} else {
				n.config.processTracing.mu.Lock()
				recorders := slices.Clone(
					n.config.processTracing.recorders,
				)
				n.config.processTracing.mu.Unlock()
				for _, recorders := range recorders {
					chainCtx := tracing.WithChainInstance(
						ctx,
						recorders.chain,
					)
					transportErr = errors.Join(
						transportErr,
						traceRequestWrites(
							chainCtx,
							recorders.writes,
							replay,
						),
						traceBodyReceives(
							chainCtx,
							recorders.receives,
							replay,
						),
					)
				}
			}
			transportErr = errors.Join(transportErr, replay.Shutdown(ctx))
			if transportErr != nil {
				completion.Invalidate()
			}
			return errors.Join(
				transportErr,
				completion.Finalize(ctx, tracerProvider),
			)
		}
		if n.config.processTracing != nil {
			n.config.processTracing.setShutdown(shutdown)
		} else {
			n.shutdownFuncs = append(n.shutdownFuncs, shutdown)
		}
	} else {
		tracerProvider = newTracerProvider(
			traceExporter,
			res,
			n.config.tracingSampleRatio,
		)
		if n.config.processTracing != nil {
			n.config.processTracing.setShutdown(tracerProvider.Shutdown)
		} else {
			n.shutdownFuncs = append(n.shutdownFuncs, tracerProvider.Shutdown)
		}
	}
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	otel.SetTracerProvider(tracerProvider)
	logger := n.config.logger
	otel.SetErrorHandler(
		otel.ErrorHandlerFunc(
			func(err error) {
				logger.Error(
					"opentelemetry export failed",
					"component", "tracing",
					"error", err,
				)
			},
		),
	)
	tracing.Configure(tracing.Config{
		Complete:          n.config.tracingComplete,
		SampleRatio:       n.config.tracingSampleRatio,
		AlwaysSamplePools: pools,
	})

	return nil
}

// traceExporter selects the span exporter. Explicit dingo settings win:
// stdout, then the configured endpoint. Otherwise the standard
// OTEL_TRACES_EXPORTER and OTEL_EXPORTER_OTLP_* variables decide, with OTLP
// over HTTP as their default.
func (n *Node) traceExporter(ctx context.Context) (trace.SpanExporter, error) {
	if n.config.tracingStdout {
		// One span per line: pretty printing roughly doubles the encoding
		// work, and at load the exporter falls behind and drops spans.
		return stdouttrace.New()
	}
	if n.config.tracingEndpoint != "" {
		endpoint, err := otlpTracesURL(n.config.tracingEndpoint)
		if err != nil {
			return nil, err
		}
		return otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
	}
	exporter, err := autoexport.NewSpanExporter(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errAutoexportFailed, err)
	}
	return exporter, nil
}

// errAutoexportFailed marks an exporter error that came from the standard
// OTEL_* environment rather than from an explicit dingo setting.
var errAutoexportFailed = errors.New("OTEL_* exporter selection failed")

// effectiveServiceName returns the configured service name, else
// OTEL_SERVICE_NAME, else "dingo".
func effectiveServiceName(configured string) string {
	if configured != "" {
		return configured
	}
	if env := os.Getenv("OTEL_SERVICE_NAME"); env != "" {
		return env
	}
	return "dingo"
}

// telemetryResource describes this node for every exported signal. A
// malformed OTEL_RESOURCE_ATTRIBUTES only loses the attributes it could not
// parse: it is reported, never fatal.
func (n *Node) telemetryResource(
	ctx context.Context,
) (*resource.Resource, error) {
	if n.config.tracingResourceNetworkDisabled {
		return n.telemetryResourceForNetwork(ctx, "", 0)
	}
	return n.telemetryResourceForNetwork(
		ctx,
		n.config.network,
		n.config.networkMagic,
	)
}

func (n *Node) telemetryResourceForNetwork(
	ctx context.Context,
	network string,
	networkMagic uint32,
) (*resource.Resource, error) {
	res, err := NewTelemetryResource(
		ctx,
		n.config.tracingServiceName,
		network,
		networkMagic,
	)
	if errors.Is(err, resource.ErrPartialResource) {
		n.config.logger.Warn(
			"ignoring unparsable OTEL_RESOURCE_ATTRIBUTES entries",
			"component", "tracing",
			"error", err,
		)
		return res, nil
	}
	return res, err
}

// NewTelemetryResource returns the OpenTelemetry resource dingo attaches to
// exported traces, logs and metrics. When OTEL_RESOURCE_ATTRIBUTES cannot be
// fully parsed it returns the resource it could build together with an error
// wrapping resource.ErrPartialResource. An empty serviceName falls back to
// OTEL_SERVICE_NAME, then "dingo"; an empty network or zero magic is
// omitted. OTEL_RESOURCE_ATTRIBUTES is honored, but these attributes win
// where the two name the same key.
func NewTelemetryResource(
	ctx context.Context,
	serviceName string,
	network string,
	networkMagic uint32,
) (*resource.Resource, error) {
	serviceVersion := version.Version
	if serviceVersion == "" {
		serviceVersion = "devel"
	}
	attrs := []attribute.KeyValue{
		semconv.ServiceName(effectiveServiceName(serviceName)),
		semconv.ServiceVersion(serviceVersion),
	}
	if network != "" {
		attrs = append(attrs, attribute.String("cardano.network.name", network))
	}
	if networkMagic != 0 {
		attrs = append(
			attrs,
			attribute.Int64("cardano.network.magic", int64(networkMagic)),
		)
	}
	return resource.New(
		ctx,
		resource.WithFromEnv(),
		resource.WithAttributes(attrs...),
	)
}

func newTracerProvider(
	exporter trace.SpanExporter,
	res *resource.Resource,
	sampleRatio float64,
) *trace.TracerProvider {
	return trace.NewTracerProvider(
		trace.WithBatcher(exporter),
		trace.WithResource(res),
		// Honor the caller's sampling decision so one trace is never
		// sampled at some hops and dropped at others. Block traces rely on
		// this: their synthetic parent carries the block's decision.
		trace.WithSampler(
			trace.ParentBased(trace.TraceIDRatioBased(sampleRatio)),
		),
	)
}

// otlpTracesURL returns the OTLP traces URL for endpoint. WithEndpointURL
// uses the path verbatim, so a bare collector address such as
// http://localhost:4318 gets the standard /v1/traces path, as the
// OTEL_EXPORTER_OTLP_ENDPOINT variable would.
//
// Errors never quote endpoint, and the result carries no userinfo, query or
// fragment: the exporter sends only scheme, host and path, so dropping them
// changes nothing on the wire and keeps credentials out of every later
// exporter error.
func otlpTracesURL(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		// Even the cause of a *url.Error quotes input: a '/', '?' or '#'
		// in a password ends the authority early, and the password is then
		// reported as an invalid port.
		return "", errors.New("invalid tracing endpoint: malformed URL")
	}
	// url.Parse reads a bare host:port as a scheme and an opaque part, which
	// the exporter would accept and then send nowhere.
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", errors.New(
			"invalid tracing endpoint: want an http or https URL",
		)
	}
	u.User = nil
	u.RawQuery, u.ForceQuery = "", false
	u.Fragment, u.RawFragment = "", ""
	if u.Path == "" || u.Path == "/" {
		u.Path = "/v1/traces"
	}
	return u.String(), nil
}

// SetupStandaloneTracing installs tracing from cfg for work that runs before
// or without a Node, such as a Mithril bootstrap ahead of serving. It
// returns the function that flushes and removes it again; when cfg does not
// enable tracing, both are no-ops. Cleanup is safe to call more than once.
func SetupStandaloneTracing(
	ctx context.Context,
	cfg Config,
) (func(context.Context) error, error) {
	if !cfg.tracing {
		return func(context.Context) error { return nil }, nil
	}
	if cfg.logger == nil {
		cfg.logger = slog.New(slog.DiscardHandler)
	}
	n := &Node{config: cfg}
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	if err := n.setupTracing(ctx); err != nil {
		return nil, err
	}
	shutdown := func(ctx context.Context) error {
		defer tracing.Disable()
		defer func() {
			otel.SetTextMapPropagator(previousPropagator)
			// A provider that was never configured forwards to the one
			// just shut down, so leave a no-op in its place.
			if sdk, ok := previousProvider.(*trace.TracerProvider); ok {
				otel.SetTracerProvider(sdk)
			} else {
				otel.SetTracerProvider(tracenoop.NewTracerProvider())
			}
		}()
		var errs error
		for _, shutdown := range n.shutdownFuncs {
			errs = errors.Join(errs, shutdown(ctx))
		}
		return errs
	}
	var once sync.Once
	var shutdownErr error
	return func(ctx context.Context) error {
		once.Do(func() { shutdownErr = shutdown(ctx) })
		return shutdownErr
	}, nil
}

// completeSampler records every span except those whose names start with a
// prefix listed in DINGO_TRACING_DROP_SPANS (comma-separated). A dropped name
// is never recorded, so completeness accounting covers only the spans kept;
// this lets a load test skip per-transaction spans its analysis never reads
// instead of overrunning the exporter.
func completeSampler() trace.Sampler {
	var prefixes []string
	for p := range strings.SplitSeq(os.Getenv("DINGO_TRACING_DROP_SPANS"), ",") {
		if p = strings.TrimSpace(p); p != "" {
			prefixes = append(prefixes, p)
		}
	}
	if len(prefixes) == 0 {
		return trace.AlwaysSample()
	}
	return dropByName{prefixes: prefixes}
}

type dropByName struct{ prefixes []string }

func (d dropByName) ShouldSample(p trace.SamplingParameters) trace.SamplingResult {
	for _, prefix := range d.prefixes {
		if strings.HasPrefix(p.Name, prefix) {
			return trace.SamplingResult{
				Decision:   trace.Drop,
				Tracestate: oteltrace.SpanContextFromContext(p.ParentContext).TraceState(),
			}
		}
	}
	return trace.AlwaysSample().ShouldSample(p)
}

func (d dropByName) Description() string {
	return "DropByName{" + strings.Join(d.prefixes, ",") + "}"
}
