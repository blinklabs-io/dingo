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
	"errors"

	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/prometheus/client_golang/prometheus"
)

// immutableDiskSize is the bytes of the chunk, primary, secondary and archive
// files in the ImmutableDB's local directory; a provider that publishes chunks
// elsewhere keeps only its staged files there. It lists that one directory
// instead of walking it and takes no database lock. It is 0 without an
// ImmutableDB or before its directory exists.
func (d *Database) immutableDiskSize() (int64, error) {
	if d.immutableDB == nil {
		return 0, nil
	}
	files, err := immutable.ListFiles(d.immutableDB.Dir())
	if err != nil {
		return 0, err
	}
	var total int64
	for _, f := range files {
		total += f.Size
	}
	return total, nil
}

type extraDiskSize struct {
	gauge  prometheus.Gauge
	source func() (int64, error)
}

// RegisterDiskSizeSource reports source's figure as
// dingo_database_size_bytes{store="<store>"}, sampled with the blob and
// metadata stores' sizes, and once when it is registered. It does nothing
// without a Prometheus registry, and registering a store again replaces its
// source.
func (d *Database) RegisterDiskSizeSource(
	store string,
	source func() (int64, error),
) {
	reg := d.config.PromRegistry
	if reg == nil || source == nil {
		return
	}
	gauge := d.registerDiskSizeGauge(reg, store, source)
	if gauge == nil {
		return
	}
	// The source runs outside extraDiskMu, so a slow one does not hold the
	// lock; it still runs synchronously and delays the caller.
	if size, err := source(); err == nil {
		gauge.Set(float64(size))
	}
}

func (d *Database) registerDiskSizeGauge(
	reg prometheus.Registerer,
	store string,
	source func() (int64, error),
) prometheus.Gauge {
	d.extraDiskMu.Lock()
	defer d.extraDiskMu.Unlock()
	if cur, ok := d.extraDiskSizes[store]; ok {
		cur.source = source
		return cur.gauge
	}
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "dingo_database_size_bytes",
		Help:        "on-disk size of the database in bytes",
		ConstLabels: prometheus.Labels{"store": store},
	})
	if err := reg.Register(gauge); err != nil {
		are, ok := errors.AsType[prometheus.AlreadyRegisteredError](err)
		if !ok {
			return nil
		}
		gauge, ok = are.ExistingCollector.(prometheus.Gauge)
		if !ok {
			return nil
		}
	}
	if d.extraDiskSizes == nil {
		d.extraDiskSizes = map[string]*extraDiskSize{}
	}
	d.extraDiskSizes[store] = &extraDiskSize{gauge: gauge, source: source}
	return gauge
}

// sampleExtraDiskSizes refreshes the gauges RegisterDiskSizeSource added.
func (d *Database) sampleExtraDiskSizes() {
	type sample struct {
		gauge  prometheus.Gauge
		source func() (int64, error)
	}
	d.extraDiskMu.Lock()
	samples := make([]sample, 0, len(d.extraDiskSizes))
	for _, e := range d.extraDiskSizes {
		samples = append(samples, sample{e.gauge, e.source})
	}
	d.extraDiskMu.Unlock()
	for _, e := range samples {
		if size, err := e.source(); err == nil {
			e.gauge.Set(float64(size))
		}
	}
}
