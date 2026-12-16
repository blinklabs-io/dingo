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

package ouroboros

import (
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// leiosMetrics tracks background voting validation and NtC chainsync
// resolution of endorser-block closures for certifying ranking blocks.
type leiosMetrics struct {
	// voteValidationStarted counts attempts, including rounds already obsolete
	// when their worker starts; voteValidationActive counts workers still running.
	voteValidationStarted prometheus.Counter
	voteValidationActive  prometheus.Gauge
	// voteValidationSeconds separates valid, invalid, deadline, cancelled,
	// parent_unavailable, parent_superseded and local_error outcomes.
	voteValidationSeconds *prometheus.HistogramVec
	// certRbOutcomes counts CertRBs handled over NtC by outcome:
	//   merged            - closure was cached, spliced without waiting
	//   merged_after_wait - closure arrived during the bounded wait
	//   unresolved        - closure did not arrive; connection closed (not served)
	certRbOutcomes *prometheus.CounterVec
	// pinWalkFailures counts collection passes that stopped because the pin
	// walk failed. A walk that keeps failing stops all collection of the
	// Leios store, so a rising count needs attention.
	pinWalkFailures prometheus.Counter
	// certRbWaitSeconds records how long the server waited for a missing
	// closure, labelled resolved (closure arrived), timeout (the wait window
	// elapsed), or cancelled (the serving connection ended first).
	certRbWaitSeconds *prometheus.HistogramVec
	// ebArrivalDelay and recentEbArrivals record wall clock minus slot time
	// when an endorser block's manifest and all transactions became available
	// locally; see recordLeiosEbArrival.
	ebArrivalDelay   prometheus.Histogram
	recentEbArrivals *recentEbArrivals
	// votesSentBytes counts the CBOR bytes of votes offered to peers, once
	// per peer, so it is the vote traffic this node sends.
	votesSentBytes prometheus.Counter
}

func (o *Ouroboros) initLeiosMetrics() {
	factory := promauto.With(o.registerer)
	o.leiosMetrics = &leiosMetrics{
		voteValidationStarted: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_leios_vote_validation_started_total",
			Help: "Background Leios voting validation attempts started",
		}),
		voteValidationActive: factory.NewGauge(prometheus.GaugeOpts{
			Name: "dingo_leios_vote_validation_active",
			Help: "Background Leios voting validation attempts in progress",
		}),
		voteValidationSeconds: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dingo_leios_vote_validation_seconds",
			Help:    "Background Leios voting validation duration by outcome",
			Buckets: prometheus.ExponentialBuckets(0.001, 4, 10),
		}, []string{"outcome"}),
		pinWalkFailures: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_leios_pin_walk_failures_total",
			Help: "Leios collection passes skipped because pinning certified endorser blocks failed",
		}),
		certRbOutcomes: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_leios_ntc_certrb_total",
				Help: "certifying ranking blocks handled for NtC chainsync, by endorser-closure resolution outcome",
			},
			[]string{"outcome"},
		),
		certRbWaitSeconds: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: "dingo_leios_ntc_certrb_closure_wait_seconds",
				Help: "time the NtC chainsync server waited for a CertRB endorser block closure, by outcome",
				Buckets: []float64{
					0.01,
					0.05,
					0.1,
					0.25,
					0.5,
					1.0,
					2.0,
					5.0,
					10.0,
					20.0,
				},
			},
			[]string{"outcome"},
		),
		ebArrivalDelay: factory.NewHistogram(prometheus.HistogramOpts{
			Name: "dingo_leios_eb_arrival_delay_seconds",
			Help: "wall clock minus slot time when an at-tip endorser block's manifest and all transactions became available locally; arrivals more than 5 minutes after the slot (backfill) are not recorded",
			Buckets: []float64{
				0.1, 0.25, 0.5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 90,
				120, 300,
			},
		}),
		recentEbArrivals: newRecentEbArrivals(),
		votesSentBytes: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_leios_votes_sent_bytes_total",
			Help: "CBOR bytes of leios votes offered to peers, counted once per peer",
		}),
	}
	o.registerer.MustRegister(o.leiosMetrics.recentEbArrivals)
}

// recordLeiosCertRbOutcome increments the CertRB outcome counter for the given
// outcome. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordLeiosCertRbOutcome(outcome string) {
	if o.leiosMetrics == nil {
		return
	}
	o.leiosMetrics.certRbOutcomes.WithLabelValues(outcome).Inc()
}

// recordLeiosCertRbWait records how long the server waited for a missing
// closure. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordLeiosCertRbWait(outcome string, dur time.Duration) {
	if o.leiosMetrics == nil {
		return
	}
	o.leiosMetrics.certRbWaitSeconds.WithLabelValues(outcome).
		Observe(dur.Seconds())
}

// countLeiosVoteSent adds the size of a queued vote to the sent-bytes
// counter. Entries that are not votes add nothing.
func (o *Ouroboros) countLeiosVoteSent(entry *leiosForgedEBEntry) {
	if o.leiosMetrics == nil || entry == nil || entry.vote == nil {
		return
	}
	raw, err := cbor.Encode(*entry.vote)
	if err != nil {
		return
	}
	o.leiosMetrics.votesSentBytes.Add(float64(len(raw)))
}
