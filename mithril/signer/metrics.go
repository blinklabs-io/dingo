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

package signer

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

type metrics struct {
	rounds     prometheus.Counter
	signatures prometheus.Counter
	errors     prometheus.Counter
}

// newMetrics registers the signer's counters with reg, which may be nil.
func newMetrics(reg prometheus.Registerer) (*metrics, error) {
	var err error
	m := &metrics{}
	for _, c := range []struct {
		dst  *prometheus.Counter
		opts prometheus.CounterOpts
	}{
		{&m.rounds, prometheus.CounterOpts{
			Name: "dingo_mithril_signer_rounds_total",
			Help: "Signer rounds attempted.",
		}},
		{&m.signatures, prometheus.CounterOpts{
			Name: "dingo_mithril_signer_signatures_submitted_total",
			Help: "Individual signatures accepted by the aggregator.",
		}},
		{&m.errors, prometheus.CounterOpts{
			Name: "dingo_mithril_signer_errors_total",
			Help: "Signer rounds that failed.",
		}},
	} {
		if *c.dst, err = registerCounter(reg, c.opts); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func registerCounter(
	reg prometheus.Registerer,
	opts prometheus.CounterOpts,
) (prometheus.Counter, error) {
	counter := prometheus.NewCounter(opts)
	if reg == nil {
		return counter, nil
	}
	if err := reg.Register(counter); err != nil {
		if alreadyRegistered, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
			existing, ok := alreadyRegistered.ExistingCollector.(prometheus.Counter)
			if ok {
				return existing, nil
			}
		}
		return nil, fmt.Errorf("register metric %s: %w", opts.Name, err)
	}
	return counter, nil
}
