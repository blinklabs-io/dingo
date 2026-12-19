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
	require.NoError(t, first.SetMetrics(registry))
	require.NoError(t, second.SetMetrics(registry))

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

	err := NewHost().SetMetrics(registry)
	require.ErrorContains(t, err, "register plugin metrics")
}
