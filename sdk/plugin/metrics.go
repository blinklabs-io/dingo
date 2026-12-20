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
	"log/slog"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
)

// NewLogger returns a logger that writes JSON lines to standard error. The
// node captures a plugin's standard error and re-emits each JSON line through
// its own logger with the plugin's name and version attached, so a plugin
// should log through this rather than formatting its own output. The "time",
// "level" and "msg" keys are honored; every other key becomes an attribute.
func NewLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stderr, nil))
}

// Metrics is a small set of counters and gauges a plugin exposes to the node.
// The node scrapes it through the control protocol and re-exports each value
// with a plugin label. Assign one to Manifest.Metrics.
type Metrics struct {
	mu       sync.Mutex
	counters map[string]*Counter
	gauges   map[string]*Gauge
}

// NewMetrics returns an empty set. The zero Metrics is also an empty set.
func NewMetrics() *Metrics {
	return &Metrics{
		counters: make(map[string]*Counter),
		gauges:   make(map[string]*Gauge),
	}
}

// Counter is a monotonically increasing value.
type Counter struct {
	name, help string
	bits       atomic.Uint64
}

// Add increases the counter by delta. A negative delta is ignored.
func (c *Counter) Add(delta float64) {
	if delta < 0 || math.IsNaN(delta) {
		return
	}
	for {
		old := c.bits.Load()
		next := math.Float64bits(math.Float64frombits(old) + delta)
		if c.bits.CompareAndSwap(old, next) {
			return
		}
	}
}

// Inc increases the counter by one.
func (c *Counter) Inc() { c.Add(1) }

// Gauge is a value that can go up and down.
type Gauge struct {
	name, help string
	bits       atomic.Uint64
}

// Set replaces the gauge's value.
func (g *Gauge) Set(v float64) { g.bits.Store(math.Float64bits(v)) }

// Counter returns the counter registered under name, creating it on first
// use. It panics if name is already a gauge.
func (m *Metrics) Counter(name, help string) *Counter {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.gauges[name]; ok {
		panic("plugin metric " + name + " is already a gauge")
	}
	if m.counters == nil {
		m.counters = make(map[string]*Counter)
	}
	c, ok := m.counters[name]
	if !ok {
		c = &Counter{name: name, help: help}
		m.counters[name] = c
	}
	return c
}

// Gauge returns the gauge registered under name, creating it on first use. It
// panics if name is already a counter.
func (m *Metrics) Gauge(name, help string) *Gauge {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.counters[name]; ok {
		panic("plugin metric " + name + " is already a counter")
	}
	if m.gauges == nil {
		m.gauges = make(map[string]*Gauge)
	}
	g, ok := m.gauges[name]
	if !ok {
		g = &Gauge{name: name, help: help}
		m.gauges[name] = g
	}
	return g
}

type metricValue struct {
	name, help string
	counter    bool
	value      float64
}

// snapshot returns every metric ordered by name.
func (m *Metrics) snapshot() []metricValue {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]metricValue, 0, len(m.counters)+len(m.gauges))
	for _, c := range m.counters {
		out = append(out, metricValue{
			c.name, c.help, true, math.Float64frombits(c.bits.Load()),
		})
	}
	for _, g := range m.gauges {
		out = append(out, metricValue{
			g.name, g.help, false, math.Float64frombits(g.bits.Load()),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}
