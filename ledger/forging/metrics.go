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

package forging

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// forgingMetrics holds Prometheus metrics for block forging and KES
// lifecycle monitoring. Metric names match cardano-node where a
// direct equivalent exists, enabling reuse of existing SPO
// dashboards.
type forgingMetrics struct {
	leiosPrebuildTotal   *prometheus.CounterVec
	leiosPrebuildSeconds prometheus.Histogram
	// KES lifecycle (match cardano-node names)
	currentKESPeriod    prometheus.Gauge
	remainingKESPeriods prometheus.Gauge
	opCertStartKES      prometheus.Gauge
	opCertExpiryKES     prometheus.Gauge

	// Forge outcomes (match cardano-node Forge_* names)
	forgeAboutToLead  prometheus.Counter
	forgeNodeIsLeader prometheus.Counter
	forgeNotLeader    prometheus.Counter
	forgeForged       prometheus.Counter
	forgeAdopted      prometheus.Counter
	forgeCouldNot     prometheus.Counter
	// Slots this node won the leader election for and did not turn into a
	// block of its own on the chain.
	forgeMissedLeaderSlots prometheus.Counter
	// Leader slots handed to another pool of the same node that also leads
	// the slot and wins the tiebreak.
	forgeYieldedToOwnPool prometheus.Counter
	// Settled slot battles by whether this pool's block won or lost.
	slotBattleOutcome *prometheus.CounterVec
	// Remote KES signer preparations ahead of a leader slot that failed.
	remoteKESSignerNotReady prometheus.Counter

	// Dingo-specific (no cardano-node equivalent)
	slotBattlesTotal prometheus.Counter
	blockSizeBytes   prometheus.Histogram
	blockTxCount     prometheus.Histogram
	forgeSyncSkip    prometheus.Counter
	// Leader checks refused because ancestry, local block distance, the admitted
	// header frontier, peer height, configured stale-tip evidence, or a shared KES
	// signer without an upstream says forging would be unsafe. Labels distinguish
	// those causes.
	forgeStaleTipSkip *prometheus.CounterVec
	// Pre-materialized children for the reason label values, so the leader
	// check does not resolve a label on every skip and neither series is
	// absent from a dashboard before the first skip.
	forgeStaleTipSkipHashDiverged        prometheus.Counter
	forgeStaleTipSkipPrimaryTipBehind    prometheus.Counter
	forgeStaleTipSkipPrimaryNotAncestor  prometheus.Counter
	forgeStaleTipSkipBlockGap            prometheus.Counter
	forgeStaleTipSkipHeaderFrontier      prometheus.Counter
	forgeStaleTipSkipPeerHeightGap       prometheus.Counter
	forgeStaleTipSkipUnappliedRival      prometheus.Counter
	forgeStaleTipSkipAppliedStale        prometheus.Counter
	forgeStaleTipSkipEbAhead             prometheus.Counter
	forgeStaleTipSkipSharedKESNoUpstream prometheus.Counter
	slotClockErrors                      prometheus.Counter
	tipGapSlots                          prometheus.Gauge

	// Slots refused by the persisted last-forged-slot fence. Any
	// increment means the node was asked to forge a slot it had
	// already committed to, which points at a slot-clock regression
	// or a rolled-back database rather than normal operation.
	forgeFenceBlocked prometheus.Counter

	// Self-validation before adoption (optional, nil when disabled)
	forgeValidationDuration prometheus.Histogram
	forgeValidationFailed   prometheus.Counter

	// Panics recovered from pluggable forging callbacks (leader
	// selection, validation, publication) and from re-validating one pooled
	// transaction (tx_validation), by phase.
	forgePanicRecovered *prometheus.CounterVec

	// Outcomes of forge attempts whose first transaction selection was
	// aborted by the chain moving underneath it, by result. Only
	// incremented when the abort happened, so a quiet producer reports
	// zero on every series.
	forgeSelectionFallback *prometheus.CounterVec

	// Leios EB forging outcomes
	// leiosEbSelectionSeconds records how long endorser-block transaction
	// selection ran, including attempts prepared ahead of the leader slot.
	// The consume span measures the cached path on the forging critical path.
	leiosEbSelectionSeconds prometheus.Histogram
	// leiosEbSelectionTruncated counts passes stopped by their deadline
	// rather than by running out of candidates -- i.e. slots where the
	// budget, not the mempool, decided the endorser block's size.
	leiosEbSelectionTruncated prometheus.Counter
	leiosEbForged             prometheus.Counter
	leiosEbSkipped            *prometheus.CounterVec
	leiosEbFailed             prometheus.Counter
}

// initForgingMetrics initializes all forging metrics using the
// provided Prometheus registerer.
func initForgingMetrics(
	reg prometheus.Registerer,
) *forgingMetrics {
	factory := promauto.With(reg)
	m := &forgingMetrics{}

	// KES lifecycle — names match cardano-node
	m.currentKESPeriod = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_currentKESPeriod_int",
			Help: "current KES period",
		},
	)
	m.remainingKESPeriods = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_remainingKESPeriods_int",
			Help: "KES periods remaining before OpCert expires",
		},
	)
	m.opCertStartKES = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_operationalCertificateStartKESPeriod_int",
			Help: "KES period when the operational certificate was issued",
		},
	)
	m.opCertExpiryKES = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "cardano_node_metrics_operationalCertificateExpiryKESPeriod_int",
			Help: "KES period when the operational certificate expires",
		},
	)

	// Forge outcomes — names match cardano-node Forge_* counters
	m.forgeAboutToLead = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_Forge_about_to_lead_int",
			Help: "slots where this node checked leadership",
		},
	)
	m.forgeNodeIsLeader = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_Forge_node_is_leader_int",
			Help: "slots where this node was the slot leader",
		},
	)
	m.forgeNotLeader = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_Forge_node_not_leader_int",
			Help: "slots where this node was not the slot leader",
		},
	)
	m.forgeForged = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_Forge_forged_int",
			Help: "blocks successfully forged",
		},
	)
	m.forgeAdopted = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_Forge_adopted_int",
			Help: "forged blocks adopted onto the chain",
		},
	)
	m.forgeCouldNot = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "cardano_node_metrics_Forge_could_not_forge_int",
			Help: "slots where forging failed (syncing, build error, etc)",
		},
	)

	m.forgeMissedLeaderSlots = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_forge_missed_leader_slots_total",
			Help: "slots confirmed by leader selection that did not end with a block of this node adopted (build, validation or adoption failure, a lost slot battle, or a post-selection refusal); excludes pre-selection KES and tip safety refusals and slots a shared KES signer had already signed for another producer",
		},
	)

	m.forgeYieldedToOwnPool = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_forge_yielded_to_own_pool_total",
			Help: "leader slots not forged because another pool of this node leads the same slot and wins the tiebreak",
		},
	)

	// Dingo-specific metrics
	m.slotBattlesTotal = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_metrics_slotBattlesTotal_int",
			Help: "battles between locally forged and peer blocks detected by active Praos chain selection",
		},
	)
	m.slotBattleOutcome = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_forge_slot_battle_outcomes_total",
			Help: "slot battles between a block of this pool and a peer block, by settled outcome: won when the pool's block is on the chain a security parameter of blocks later, lost otherwise; dingo_metrics_slotBattlesTotal_int counts battles at detection",
		},
		[]string{"result"},
	)
	// Materialize both results so dashboards see a zero series before the
	// first battle settles.
	for _, result := range []string{slotBattleWon, slotBattleLost} {
		m.slotBattleOutcome.WithLabelValues(result)
	}
	m.remoteKESSignerNotReady = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_forge_remote_kes_signer_not_ready_total",
			Help: "times the remote KES signer could not be prepared ahead of a scheduled leader slot, once per leader slot",
		},
	)
	m.forgeFenceBlocked = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_metrics_forgeFenceBlocked_int",
			Help: "forge attempts refused by the last-forged-slot fence",
		},
	)
	m.blockSizeBytes = factory.NewHistogram(
		prometheus.HistogramOpts{
			Name: "dingo_metrics_forgedBlockSize_bytes",
			Help: "size of forged block bodies in bytes",
			Buckets: prometheus.ExponentialBuckets(
				256, 2, 14,
			), // 256B to ~2MB
		},
	)
	m.blockTxCount = factory.NewHistogram(
		prometheus.HistogramOpts{
			Name: "dingo_metrics_forgedBlockTxCount_int",
			Help: "number of transactions in forged blocks",
			Buckets: prometheus.LinearBuckets(
				0, 10, 20,
			), // 0, 10, 20, ..., 190
		},
	)
	m.forgeSyncSkip = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_forge_sync_skip_total",
			Help: "forging attempts skipped because the local or upstream tip is stale",
		},
	)
	m.slotClockErrors = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_forge_slot_clock_errors_total",
			Help: "errors reading slot clock for forging",
		},
	)
	m.forgeStaleTipSkip = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_forge_stale_tip_skip_total",
			Help: "forging attempts skipped because local chain ancestry, block distance, or the admitted header frontier was unsafe, the corroborated peer was at least K blocks ahead, stale-tip evidence exceeded its bound, or a shared KES signer had no live upstream; by reason",
		},
		[]string{"reason"},
	)
	m.forgeStaleTipSkipHashDiverged = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonHashDiverged,
	)
	m.forgeStaleTipSkipPrimaryTipBehind = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonPrimaryTipBehind,
	)
	m.forgeStaleTipSkipPrimaryNotAncestor = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonPrimaryNotAncestor,
	)
	m.forgeStaleTipSkipBlockGap = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonBlockGap,
	)
	m.forgeStaleTipSkipHeaderFrontier = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonHeaderFrontier,
	)
	m.forgeStaleTipSkipPeerHeightGap = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonPeerHeightGap,
	)
	m.forgeStaleTipSkipUnappliedRival = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonUnappliedRival,
	)
	m.forgeStaleTipSkipAppliedStale = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonAppliedStale,
	)
	m.forgeStaleTipSkipEbAhead = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonEbManifestAhead,
	)
	m.forgeStaleTipSkipSharedKESNoUpstream = m.forgeStaleTipSkip.WithLabelValues(
		forgeStaleTipReasonSharedKESNoUpstream,
	)
	m.tipGapSlots = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "dingo_forge_tip_gap_slots",
			Help: "network-relative forge gap in slots at the last leader check (newest selected block or admitted verified header minus ledger-applied tip)",
		},
	)
	m.forgeValidationDuration = factory.NewHistogram(
		prometheus.HistogramOpts{
			Name: "dingo_forge_validation_duration_seconds",
			Help: "wall-clock time spent in forged-block self-validation (header crypto, body hash, per-tx); only recorded when validation is enabled",
			Buckets: prometheus.ExponentialBuckets(
				0.001, 2, 12,
			), // 1ms to ~4s
		},
	)
	m.forgeValidationFailed = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_forge_validation_failed_total",
			Help: "forged blocks dropped because self-validation failed",
		},
	)
	m.forgePanicRecovered = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_forge_panic_recovered_total",
			Help: "panics recovered from pluggable forging callbacks and transaction re-validation, by phase",
		},
		[]string{"phase"},
	)

	m.leiosPrebuildTotal = factory.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "dingo",
			Subsystem: "forge",
			Name:      "leios_prebuild_total",
			Help:      "Unsigned endorser-block preparation and cache outcomes.",
		},
		[]string{"result"},
	)
	m.leiosPrebuildSeconds = factory.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "dingo",
			Subsystem: "forge",
			Name:      "leios_prebuild_seconds",
			Help:      "Time spent preparing unsigned endorser blocks before leader slots.",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 14),
		},
	)
	for _, result := range []string{"hit", "miss", "parent_changed", "capacity_changed", "stale", "ready", "empty", "failed", "cancelled"} {
		m.leiosPrebuildTotal.WithLabelValues(result)
	}

	m.leiosEbSelectionSeconds = factory.NewHistogram(
		prometheus.HistogramOpts{
			Name: "dingo_forge_eb_selection_seconds",
			Help: "wall-clock time spent selecting transactions for a Leios endorser block; every candidate costs a full ledger re-validation, so this scales with mempool depth",
			Buckets: prometheus.ExponentialBuckets(
				0.001, 2, 14,
			), // 1ms to ~8s
		},
	)
	m.leiosEbSelectionTruncated = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_forge_eb_selection_truncated_total",
			Help: "Leios endorser-block selection passes stopped by their deadline before considering every candidate",
		},
	)

	m.forgeSelectionFallback = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_forge_selection_fallback_total",
			Help: "forge attempts whose transaction selection was aborted by a concurrent ledger publication or chain-tip move, by how the slot ended, counted after local adoption: retried (a later selection attempt produced the adopted block), empty (a transaction-free block was adopted instead), lost (the slot produced no adopted block); a slot that yields to a shared KES signer that already signed it, or that a tip gate refuses before a build, is counted on none",
		},
		[]string{"result"},
	)
	// Materialize every result so dashboards and alerts see a zero series
	// before the first abort rather than a missing one.
	for _, result := range []string{
		forgeSelectionResultRetried,
		forgeSelectionResultEmpty,
		forgeSelectionResultLost,
	} {
		m.forgeSelectionFallback.WithLabelValues(result)
	}
	m.leiosEbForged = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_metrics_leios_forge_eb_forged_total",
			Help: "endorser blocks successfully forged and broadcast",
		},
	)
	m.leiosEbSkipped = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "dingo_metrics_leios_forge_eb_skipped_total",
			Help: "endorser block production attempts skipped, by reason",
		},
		[]string{"reason"},
	)
	m.leiosEbFailed = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "dingo_metrics_leios_forge_eb_failed_total",
			Help: "endorser block production attempts that returned an error",
		},
	)

	return m
}
