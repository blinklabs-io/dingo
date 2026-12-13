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
	// gen counts the store's registrations. A sample keeps its figure only
	// when gen is unchanged since it read the source, so a read of a replaced
	// source never overwrites the gauge.
	gen uint64
}

// RegisterDiskSizeSource reports source's figure as
// dingo_database_size_bytes{store="<store>"}, sampled with the blob and
// metadata stores' sizes, and once when it is registered. It does nothing
// without a Prometheus registry, and registering a store again replaces its
// source; a sample of the replaced source still in progress is discarded.
func (d *Database) RegisterDiskSizeSource(
	store string,
	source func() (int64, error),
) {
	reg := d.config.PromRegistry
	if reg == nil || source == nil {
		return
	}
	entry, gen := d.registerDiskSizeSource(reg, store, source)
	if entry == nil {
		return
	}
	// The source runs outside extraDiskMu, so a slow one does not hold the
	// lock; it still runs synchronously and delays the caller.
	if size, err := source(); err == nil {
		d.setDiskSize(entry, gen, size)
	}
}

func (d *Database) registerDiskSizeSource(
	reg prometheus.Registerer,
	store string,
	source func() (int64, error),
) (*extraDiskSize, uint64) {
	d.extraDiskMu.Lock()
	defer d.extraDiskMu.Unlock()
	if cur, ok := d.extraDiskSizes[store]; ok {
		cur.source = source
		cur.gen++
		return cur, cur.gen
	}
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "dingo_database_size_bytes",
		Help:        "on-disk size of the database in bytes",
		ConstLabels: prometheus.Labels{"store": store},
	})
	if err := reg.Register(gauge); err != nil {
		are, ok := errors.AsType[prometheus.AlreadyRegisteredError](err)
		if !ok {
			return nil, 0
		}
		gauge, ok = are.ExistingCollector.(prometheus.Gauge)
		if !ok {
			return nil, 0
		}
	}
	if d.extraDiskSizes == nil {
		d.extraDiskSizes = map[string]*extraDiskSize{}
	}
	entry := &extraDiskSize{gauge: gauge, source: source}
	d.extraDiskSizes[store] = entry
	return entry, entry.gen
}

// setDiskSize sets entry's gauge to size, read from the source registered as
// generation gen, unless the store has been registered again since.
func (d *Database) setDiskSize(entry *extraDiskSize, gen uint64, size int64) {
	d.extraDiskMu.Lock()
	defer d.extraDiskMu.Unlock()
	if entry.gen == gen {
		entry.gauge.Set(float64(size))
	}
}

// sampleExtraDiskSizes refreshes the gauges RegisterDiskSizeSource added. The
// sources run outside extraDiskMu.
func (d *Database) sampleExtraDiskSizes() {
	type sample struct {
		entry  *extraDiskSize
		source func() (int64, error)
		gen    uint64
	}
	d.extraDiskMu.Lock()
	samples := make([]sample, 0, len(d.extraDiskSizes))
	for _, e := range d.extraDiskSizes {
		samples = append(samples, sample{e, e.source, e.gen})
	}
	d.extraDiskMu.Unlock()
	for _, s := range samples {
		if size, err := s.source(); err == nil {
			d.setDiskSize(s.entry, s.gen, size)
		}
	}
}
