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
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// Two hosts registered on one registry, as two nodes sharing a registerer are,
// count into the same series instead of the second failing to register.
func TestSetMetricsReusesCollectorsRegisteredOnTheSameRegistry(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	first, second := NewHost(), NewHost()
	_, setErr := first.SetMetrics(registry)
	require.NoError(t, setErr)
	_, setErr = second.SetMetrics(registry)
	require.NoError(t, setErr)

	require.Same(t, first.hostMetrics().events, second.hostMetrics().events)
	require.Same(t, first.hostMetrics().failures, second.hostMetrics().failures)
}

func TestSetMetricsRejectsAnIncompatibleRegisteredCollector(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "dingo_plugin_lifecycle_events_total",
			Help: "External plugin lifecycle events by plugin and event.",
		},
		[]string{"plugin", "event"},
	)))

	_, err := NewHost().SetMetrics(registry)
	require.ErrorContains(
		t, err, "existing collector is *prometheus.GaugeVec",
	)
}

// A host that fails to register its second collector leaves its first one
// unregistered, so the registry is as it was before the call.
func TestSetMetricsFailureLeavesNothingRegistered(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "dingo_plugin_failures_total",
			Help: "External plugin failures by plugin and reason.",
		},
		[]string{"plugin", "reason"},
	)))

	_, err := NewHost().SetMetrics(registry)
	require.ErrorContains(t, err, "existing collector is *prometheus.GaugeVec")

	require.NoError(t, registry.Register(prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_plugin_lifecycle_events_total",
			Help: "External plugin lifecycle events by plugin and event.",
		},
		[]string{"plugin", "event"},
	)))
}

// A host's rollback unregisters only the collectors it registered and detaches
// the host, so a host that reused another's collectors leaves them in place.
func TestSetMetricsRollbackUnregistersOnlyWhatItRegistered(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	first, second := NewHost(), NewHost()
	rollbackFirst, err := first.SetMetrics(registry)
	require.NoError(t, err)
	rollbackSecond, err := second.SetMetrics(registry)
	require.NoError(t, err)

	probe := func() error {
		return registry.Register(prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_plugin_lifecycle_events_total",
				Help: "External plugin lifecycle events by plugin and event.",
			},
			[]string{"plugin", "event"},
		))
	}
	rollbackSecond()
	require.Nil(t, second.hostMetrics())
	require.Error(t, probe(), "reusing host removed the owner's collector")
	rollbackFirst()
	require.Nil(t, first.hostMetrics())
	require.NoError(t, probe(), "owner rollback left the collector registered")
}

// A host that registered the collectors and rolls back while a later host
// still uses them leaves them registered; the last host to let go removes
// them, and a rollback called twice releases only once.
func TestSetMetricsRollbackKeepsCollectorsAnotherHostAdopted(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	first, second := NewHost(), NewHost()
	rollbackFirst, err := first.SetMetrics(registry)
	require.NoError(t, err)
	rollbackSecond, err := second.SetMetrics(registry)
	require.NoError(t, err)

	// A probe with the host's own descriptor is refused only while a
	// collector with that descriptor is registered.
	registered := func() bool {
		for _, c := range []*prometheus.CounterVec{
			prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "dingo_plugin_lifecycle_events_total",
				Help: "External plugin lifecycle events by plugin and event.",
			}, []string{"plugin", "event"}),
			prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "dingo_plugin_failures_total",
				Help: "External plugin failures by plugin and reason.",
			}, []string{"plugin", "reason"}),
		} {
			if registry.Register(c) == nil {
				return false
			}
		}
		return true
	}

	rollbackFirst()
	rollbackFirst()
	require.True(t, registered(), "owner rollback removed an adopted collector")
	require.NotNil(t, second.hostMetrics())
	second.hostMetrics().events.WithLabelValues("p", "ready").Inc()
	families, err := registry.Gather()
	require.NoError(t, err)
	require.NotEmpty(t, families, "adopting host no longer exports")

	rollbackSecond()
	require.False(t, registered(), "last host left the collectors registered")
}

// A counter child exists only once it has been touched, so a plugin that has
// not failed yet would be absent from a dashboard; creating an instance
// exports every lifecycle event and failure reason at zero.
func TestNewExternalInstanceExportsZeroLifecycleSeries(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	host := NewHost()
	_, err := host.SetMetrics(registry)
	require.NoError(t, err)
	cfg := defaultExternalConfig()
	cfg.Command = "unused"
	cfg.RuntimeDir = h0(t)
	inst, err := newExternalInstance(
		host,
		Descriptor{Capability: externalTestCapability, Name: "zero"},
		cfg,
		externalOptions{command: defaultCommand},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.cleanup() })

	const name = "example.widget/zero"
	for _, event := range []string{"launch", "negotiate", "ready", "failed"} {
		v, ok := gatherValue(
			t, registry, "dingo_plugin_lifecycle_events_total",
			map[string]string{"plugin": name, "event": event},
		)
		require.True(t, ok, "event %s has no series", event)
		require.Zero(t, v, event)
	}
	for _, reason := range []string{
		"launch", "negotiate", "manifest", "config", "exit", "keepalive",
	} {
		v, ok := gatherValue(
			t, registry, "dingo_plugin_failures_total",
			map[string]string{"plugin": name, "reason": reason},
		)
		require.True(t, ok, "reason %s has no series", reason)
		require.Zero(t, v, reason)
	}
}
