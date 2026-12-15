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

package database

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestDiskSizeSampleOfReplacedSourceIsDiscarded requires a periodic sample
// still reading a store's old source when the store is registered again to
// leave the gauge at the new source's figure.
func TestDiskSizeSampleOfReplacedSourceIsDiscarded(t *testing.T) {
	t.Parallel()
	d := &Database{config: &Config{PromRegistry: prometheus.NewRegistry()}}
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	d.RegisterDiskSizeSource("utxoset", func() (int64, error) {
		// The first call is the sample taken at registration.
		if calls.Add(1) == 2 {
			close(entered)
			<-release
		}
		return 100, nil
	})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		d.sampleExtraDiskSizes()
	}()
	testutil.RequireReceive(t, entered, 5*time.Second,
		"the periodic sample did not read the old source")

	d.RegisterDiskSizeSource("utxoset", func() (int64, error) {
		return 200, nil
	})
	close(release)
	testutil.RequireReceive(t, sampled, 5*time.Second,
		"the periodic sample did not finish")

	d.extraDiskMu.Lock()
	gauge := d.extraDiskSizes["utxoset"].gauge
	d.extraDiskMu.Unlock()
	require.Equal(t, float64(200), promtestutil.ToFloat64(gauge))
}
