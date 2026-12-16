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

package leios

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type voteManagerMetrics struct {
	votesReceivedTotal           prometheus.Counter
	votesRejectedTotal           *prometheus.CounterVec
	votesNotEmittedTotal         *prometheus.CounterVec
	headerStreamResubscribeTotal prometheus.Counter
	votesEquivocationTotal       prometheus.Counter
	ebQuorumReachedTotal         prometheus.Counter
	certificatesBuiltTotal       prometheus.Counter
	committeeSize                prometheus.Gauge
	voteRecordsCount             prometheus.Gauge
	// voteBytes observes the CBOR size of every vote received from a peer
	// or emitted locally; the two byte counters split the same bytes.
	voteBytes                prometheus.Histogram
	voteReceivedBytesTotal   prometheus.Counter
	voteEmittedBytesTotal    prometheus.Counter
	voteSignSeconds          prometheus.Histogram
	voteVerifySeconds        prometheus.Histogram
	certificateVerifySeconds prometheus.Histogram
}

// signatureSecondsBuckets spans a BLS pairing check and a lattice signature,
// from tens of microseconds to a second.
var signatureSecondsBuckets = prometheus.ExponentialBuckets(0.00001, 2.5, 12)

func initVoteManagerMetrics(reg prometheus.Registerer) *voteManagerMetrics {
	factory := promauto.With(reg)
	m := &voteManagerMetrics{
		votesReceivedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_votes_received_total",
			Help: "number of leios votes received from peers or produced locally",
		}),
		votesRejectedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_votes_rejected_total",
			Help: "number of leios votes rejected, by reason",
		}, []string{"reason"}),
		votesNotEmittedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_votes_not_emitted_total",
			Help: "number of times this node declined to emit its own leios vote, by reason",
		}, []string{"reason"}),
		headerStreamResubscribeTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_header_stream_resubscribe_total",
			Help: "number of times the ordered leios header stream closed unexpectedly and was resubscribed",
		}),
		votesEquivocationTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_votes_equivocation_total",
			Help: "number of equivocating leios votes dropped (same voter and slot, different endorser block)",
		}),
		ebQuorumReachedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_eb_quorum_reached_total",
			Help: "number of endorser blocks whose verified votes met the stake quorum",
		}),
		certificatesBuiltTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_certificates_built_total",
			Help: "number of leios EB certificates built from aggregated votes",
		}),
		committeeSize: factory.NewGauge(prometheus.GaugeOpts{
			Name: "dingo_metrics_leios_committee_size_int",
			Help: "member count of the most recently computed voting committee",
		}),
		voteRecordsCount: factory.NewGauge(prometheus.GaugeOpts{
			Name: "dingo_metrics_leios_vote_records_int",
			Help: "current size of the vote dedup record ledger",
		}),
		voteBytes: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "dingo_metrics_leios_vote_bytes",
			Help:    "CBOR size in bytes of leios votes received from peers or emitted locally",
			Buckets: prometheus.ExponentialBuckets(64, 2, 10),
		}),
		voteReceivedBytesTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_vote_received_bytes_total",
			Help: "CBOR bytes of leios votes received from peers",
		}),
		voteEmittedBytesTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_vote_emitted_bytes_total",
			Help: "CBOR bytes of leios votes emitted locally",
		}),
		voteSignSeconds: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "dingo_metrics_leios_vote_sign_seconds",
			Help:    "time to sign one local leios vote",
			Buckets: signatureSecondsBuckets,
		}),
		voteVerifySeconds: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "dingo_metrics_leios_vote_verify_seconds",
			Help:    "time to verify the signature of one received leios vote",
			Buckets: signatureSecondsBuckets,
		}),
		certificateVerifySeconds: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "dingo_metrics_leios_certificate_verify_seconds",
			Help:    "time to check the stake quorum and signatures of one leios certificate",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2.5, 12),
		}),
	}
	// Materialize every reason label so rate()/increase() have a series
	// from startup rather than only after the first occurrence. The whole
	// point of this counter is to answer "why is this node not voting?" on
	// a node that has never voted.
	for _, reason := range voteNotEmittedReasons {
		m.votesNotEmittedTotal.WithLabelValues(reason).Add(0)
	}
	return m
}

type pipelineMetrics struct {
	ebObservedTotal     prometheus.Counter
	ebEquivocationTotal prometheus.Counter
	ebCertifiedTotal    prometheus.Counter
	certsRejectedTotal  *prometheus.CounterVec
	instancesCount      prometheus.Gauge
	stagesCount         *prometheus.GaugeVec
}

func initPipelineManagerMetrics(reg prometheus.Registerer) *pipelineMetrics {
	factory := promauto.With(reg)
	return &pipelineMetrics{
		ebObservedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_pipeline_eb_observed_total",
			Help: "number of endorser blocks observed into the leios pipeline",
		}),
		ebEquivocationTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_pipeline_eb_equivocation_total",
			Help: "number of slots with equivocating endorser blocks (more than one distinct EB for the same slot)",
		}),
		ebCertifiedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_pipeline_eb_certified_total",
			Help: "number of endorser blocks marked certified in the leios pipeline",
		}),
		certsRejectedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "dingo_metrics_leios_pipeline_certs_rejected_total",
			Help: "number of leios EB certificates rejected by the pipeline, by reason",
		}, []string{"reason"}),
		instancesCount: factory.NewGauge(prometheus.GaugeOpts{
			Name: "dingo_metrics_leios_pipeline_instances_int",
			Help: "current number of tracked leios pipeline instances",
		}),
		stagesCount: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dingo_metrics_leios_pipeline_ebs_by_stage_int",
			Help: "current count of tracked endorser blocks by pipeline stage",
		}, []string{"stage"}),
	}
}
