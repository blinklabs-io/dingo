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

package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/blinklabs-io/dingo/plugin/pluginrpc"
	"github.com/prometheus/client_golang/prometheus"
)

// Lifecycle events and failure reasons reported in logs and metrics.
const (
	eventLaunch    = "launch"
	eventNegotiate = "negotiate"
	eventReady     = "ready"
	eventFailed    = "failed"

	reasonLaunch    = "launch"
	reasonNegotiate = "negotiate"
	reasonManifest  = "manifest"
	reasonConfig    = "config"
	reasonExit      = "exit"
	reasonKeepalive = "keepalive"
)

// hostMetrics are the host's own metrics about external plugins.
type hostMetrics struct {
	registerer prometheus.Registerer
	events     *prometheus.CounterVec
	failures   *prometheus.CounterVec
}

// SetMetrics sets the registerer external plugins' lifecycle metrics and
// scraped plugin metrics are exported through. Without one a host exports no
// plugin metrics. Call it before resolving providers.
func (h *Host) SetMetrics(reg prometheus.Registerer) error {
	if reg == nil {
		return nil
	}
	m := &hostMetrics{
		registerer: reg,
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dingo_plugin_lifecycle_events_total",
			Help: "External plugin lifecycle events by plugin and event.",
		}, []string{"plugin", "event"}),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dingo_plugin_failures_total",
			Help: "External plugin failures by plugin and reason.",
		}, []string{"plugin", "reason"}),
	}
	// A second host on the same registry reuses the first one's collectors,
	// as the node's other metrics do, so both count into the same series.
	for _, c := range []**prometheus.CounterVec{&m.events, &m.failures} {
		if err := reg.Register(*c); err != nil {
			are, ok := errors.AsType[prometheus.AlreadyRegisteredError](err)
			if !ok {
				return fmt.Errorf("register plugin metrics: %w", err)
			}
			existing, ok := are.ExistingCollector.(*prometheus.CounterVec)
			if !ok {
				return fmt.Errorf(
					"register plugin metrics: %w: existing collector is %T",
					err,
					are.ExistingCollector,
				)
			}
			*c = existing
		}
	}
	h.mu.Lock()
	h.metrics = m
	h.mu.Unlock()
	return nil
}

func (h *Host) hostMetrics() *hostMetrics {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.metrics
}

// event logs a lifecycle event of the instance and counts it.
func (i *externalInstance) event(event string, args ...any) {
	i.host.log().Info(
		"plugin lifecycle",
		append(i.logAttrs("event", event), args...)...,
	)
	if m := i.host.hostMetrics(); m != nil {
		m.events.WithLabelValues(i.name(), event).Inc()
	}
}

// failed logs and counts a failure with a stable reason label.
func (i *externalInstance) failed(reason string, err error) {
	i.host.log().Error(
		"plugin lifecycle",
		append(i.logAttrs("event", eventFailed), "reason", reason, "error", err)...,
	)
	if m := i.host.hostMetrics(); m != nil {
		m.events.WithLabelValues(i.name(), eventFailed).Inc()
		m.failures.WithLabelValues(i.name(), reason).Inc()
	}
}

// logAttrs identifies the plugin on every record about it.
func (i *externalInstance) logAttrs(extra ...any) []any {
	name, version := i.descriptor.Name, ""
	if id := i.ident.Load(); id != nil {
		name, version = id.name, id.version
	}
	attrs := make([]any, 0, 6+len(extra))
	attrs = append(
		attrs,
		"plugin", name,
		"plugin_version", version,
		"capability", i.descriptor.Capability,
	)
	return append(attrs, extra...)
}

type pluginIdent struct{ name, version string }

// stderrLogger turns the lines a plugin writes to standard error into records
// of the host's logger. A line that is a JSON object with level and msg keys,
// as sdk's NewLogger writes, keeps its level and attributes; any other line is
// logged as written.
type stderrLogger struct {
	inst *externalInstance
	// ctx carries the values of the context the plugin was started with to
	// the records it logs, whatever goroutine reads its standard error.
	ctx context.Context
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *stderrLogger) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf.Write(p)
	for {
		line, err := l.buf.ReadString('\n')
		if err != nil {
			// Keep the partial line for the next write.
			l.buf.Reset()
			l.buf.WriteString(line)
			return len(p), nil
		}
		l.emit(strings.TrimRight(line, "\r\n"))
	}
}

// flush logs a final line the plugin wrote without a newline.
func (l *stderrLogger) flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.buf.Len() > 0 {
		l.emit(strings.TrimRight(l.buf.String(), "\r\n"))
		l.buf.Reset()
	}
}

func (l *stderrLogger) emit(line string) {
	if strings.TrimSpace(line) == "" {
		return
	}
	level, msg := slog.LevelInfo, line
	var extra []any
	var rec map[string]json.RawMessage
	if json.Unmarshal([]byte(line), &rec) == nil && rec["msg"] != nil {
		var m string
		if json.Unmarshal(rec["msg"], &m) == nil {
			msg = m
			if raw, ok := rec["level"]; ok {
				var name string
				if json.Unmarshal(raw, &name) == nil {
					_ = level.UnmarshalText([]byte(name))
				}
			}
			for _, k := range slices.Sorted(maps.Keys(rec)) {
				switch k {
				case "time", "level", "msg", "plugin", "plugin_version",
					"capability":
					continue
				}
				var v any
				if json.Unmarshal(rec[k], &v) == nil {
					extra = append(extra, k, v)
				}
			}
		}
	}
	l.inst.host.log().Log(
		l.ctx, level, msg,
		append(l.inst.logAttrs(), extra...)...,
	)
}

// scrapeCollector re-exports a plugin's metrics, scraped over the control
// protocol on every collection, with a plugin label. It declares no
// descriptors because the plugin decides its metrics.
type scrapeCollector struct {
	inst *externalInstance
	// stopped silences the collector once the plugin stops. A collector with
	// no descriptors is unchecked, and a registry cannot unregister an
	// unchecked collector, so it stays registered and reports nothing.
	stopped atomic.Bool
}

func (c *scrapeCollector) Describe(chan<- *prometheus.Desc) {}

func (c *scrapeCollector) Collect(ch chan<- prometheus.Metric) {
	if c.stopped.Load() {
		return
	}
	i := c.inst
	ctx, cancel := context.WithTimeout(context.Background(), i.cfg.KeepaliveTimeout)
	defer cancel()
	resp, err := i.control.Metrics(ctx, &pluginrpc.MetricsRequest{})
	if err != nil {
		i.host.log().Warn(
			"scrape plugin metrics failed",
			append(i.logAttrs(), "error", err)...,
		)
		return
	}
	for _, fam := range resp.GetFamilies() {
		vt := prometheus.GaugeValue
		if fam.GetType() == pluginrpc.MetricFamily_COUNTER {
			vt = prometheus.CounterValue
		}
		for _, s := range fam.GetSamples() {
			names := slices.Sorted(maps.Keys(s.GetLabels()))
			values := make([]string, 0, len(names)+1)
			values = append(values, i.name())
			for _, n := range names {
				values = append(values, s.GetLabels()[n])
			}
			desc := prometheus.NewDesc(
				fam.GetName(), fam.GetHelp(),
				append([]string{"plugin"}, names...), nil,
			)
			m, err := prometheus.NewConstMetric(desc, vt, s.GetValue(), values...)
			if err != nil {
				i.host.log().Warn(
					"skip invalid plugin metric",
					append(i.logAttrs(), "metric", fam.GetName(), "error", err)...,
				)
				continue
			}
			ch <- m
		}
	}
}

func (i *externalInstance) registerMetrics() error {
	m := i.host.hostMetrics()
	if m == nil {
		return nil
	}
	c := &scrapeCollector{inst: i}
	if err := m.registerer.Register(c); err != nil {
		return fmt.Errorf("register plugin metrics: %w", err)
	}
	i.scrape = c
	return nil
}

func (i *externalInstance) unregisterMetrics() {
	if i.scrape != nil {
		i.scrape.stopped.Store(true)
	}
}
