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
	"errors"
	"time"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Outcomes for the txsubmission reply size mismatch counter.
const (
	// txsubmissionReplySizeAcceptedWire counts bodies whose advertised size
	// was the wrapped wire size rather than the unwrapped body size. This
	// is the normal, spec-correct case for a cardano-node peer.
	txsubmissionReplySizeAcceptedWire = "accepted_wire_size"
	// txsubmissionReplySizeRejected counts the bodies of replies dropped
	// because an advertised size matched neither the body size nor the
	// wire size. The whole reply is dropped, so every body it carried is
	// counted, keeping the unit the same as the accepted outcome.
	txsubmissionReplySizeRejected = "rejected"
)

// Outcomes for the txsubmission body counter. A body is counted once as
// requested when the request is sent and once as returned or omitted when
// gouroboros hands back the peer's reply. A reply gouroboros itself rejects
// returns no bodies, so the count it reports on the rejection stands in as
// returned.
const (
	txsubmissionBodyRequested = "requested"
	txsubmissionBodyReturned  = "returned"
	// txsubmissionBodyOmitted counts requested bodies the peer left out of its
	// reply, which the protocol permits for a transaction it no longer holds.
	txsubmissionBodyOmitted = "omitted"
)

const (
	txsubmissionRejectCountExceeded = "count_exceeded"
	txsubmissionRejectSizeMismatch  = "size_mismatch"
	txsubmissionRejectDecode        = "decode"
	txsubmissionRejectHashMismatch  = "hash_mismatch"
	txsubmissionRejectDuplicate     = "duplicate"
	txsubmissionRejectEraMismatch   = "era_mismatch"
	txsubmissionRejectOther         = "other"
)

// States of an offered transaction ID when it arrives.
const (
	txsubmissionOfferNew = "new"
	// txsubmissionOfferKnown counts IDs the mempool already holds, so fetching
	// their bodies repeats work another peer or an earlier offer completed.
	txsubmissionOfferKnown = "known"
)

// Messages gouroboros refuses because no request of ours was pending.
const (
	txsubmissionUnsolicitedReplyTxIds = "reply_txids"
	txsubmissionUnsolicitedReplyTxs   = "reply_txs"
)

const (
	txsubmissionAdmissionAccepted       = "accepted"
	txsubmissionAdmissionAlreadyApplied = "already_applied"
	txsubmissionAdmissionRejected       = "rejected"
	// txsubmissionAdmissionTooLarge counts transactions larger than the
	// mempool can ever admit, which are dropped without further retries.
	txsubmissionAdmissionTooLarge = "too_large"
)

const (
	txsubmissionLoopExitConnectionClosed = "connection_closed"
	// txsubmissionLoopExitHeadroomUnavailable is a wait for mempool admission
	// headroom that ended with the connection still open: the mempool
	// stopped, or the transaction can never fit.
	txsubmissionLoopExitHeadroomUnavailable = "headroom_unavailable"
	txsubmissionLoopExitPeerDone            = "peer_done"
	txsubmissionLoopExitRequestTxIds        = "request_txids_failed"
	txsubmissionLoopExitRequestTxs          = "request_txs_failed"
	txsubmissionLoopExitReplyMismatches     = "reply_mismatches"
	txsubmissionLoopExitMempoolStopped      = "mempool_stopped"
)

var (
	txsubmissionOfferStates = []string{
		txsubmissionOfferNew,
		txsubmissionOfferKnown,
	}
	txsubmissionUnsolicitedReplies = []string{
		txsubmissionUnsolicitedReplyTxIds,
		txsubmissionUnsolicitedReplyTxs,
	}
	txsubmissionBodyOutcomes = []string{
		txsubmissionBodyRequested,
		txsubmissionBodyReturned,
		txsubmissionBodyOmitted,
	}
	txsubmissionRejectReasons = []string{
		txsubmissionRejectCountExceeded,
		txsubmissionRejectSizeMismatch,
		txsubmissionRejectDecode,
		txsubmissionRejectHashMismatch,
		txsubmissionRejectDuplicate,
		txsubmissionRejectEraMismatch,
		txsubmissionRejectOther,
	}
	txsubmissionAdmissionOutcomes = []string{
		txsubmissionAdmissionAccepted,
		txsubmissionAdmissionAlreadyApplied,
		txsubmissionAdmissionRejected,
		txsubmissionAdmissionTooLarge,
	}
	txsubmissionLoopExitReasons = []string{
		txsubmissionLoopExitConnectionClosed,
		txsubmissionLoopExitHeadroomUnavailable,
		txsubmissionLoopExitPeerDone,
		txsubmissionLoopExitRequestTxIds,
		txsubmissionLoopExitRequestTxs,
		txsubmissionLoopExitReplyMismatches,
		txsubmissionLoopExitMempoolStopped,
	}
)

type protocolMetrics struct {
	messagesReceived              *prometheus.CounterVec
	messageDuration               *prometheus.HistogramVec
	txsubmissionAdmissionRetries  prometheus.Histogram
	txsubmissionReplySizeMismatch *prometheus.CounterVec
	txsubmissionTxIdReplySize     prometheus.Histogram
	txsubmissionTxIdBytes         prometheus.Counter
	txsubmissionBodies            *prometheus.CounterVec
	txsubmissionClaims            *prometheus.CounterVec
	txsubmissionTxIdsOffered      *prometheus.CounterVec
	txsubmissionUnsolicited       *prometheus.CounterVec
	txsubmissionRepliesRejected   *prometheus.CounterVec
	txsubmissionAdmissions        *prometheus.CounterVec
	txsubmissionRateLimitWaits    prometheus.Counter
	txsubmissionLoopExits         *prometheus.CounterVec
	// keepaliveTimeouts counts connections closed because this node's
	// keep-alive client timed out waiting for a pong, as classified by
	// classifyKeepaliveTimeoutClose. A timeout never reaches
	// instrumentKeepaliveResponse, so messagesReceived{protocol="keepalive"}
	// has no failure outcome to record it under.
	keepaliveTimeouts prometheus.Counter
}

func (o *Ouroboros) initProtocolMetrics() {
	factory := promauto.With(o.registerer)
	o.protocolMetrics = &protocolMetrics{
		messagesReceived: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_protocol_messages_received_total",
				Help: "total mini-protocol messages received, by protocol and callback outcome",
			},
			[]string{"protocol", "outcome"},
		),
		messageDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: "dingo_protocol_message_duration_seconds",
				Help: "duration of mini-protocol callback processing, by protocol and outcome",
				// Default Prometheus buckets start at 5ms, but most
				// callbacks here are sub-ms (event publish, counter Inc,
				// map lookup). Use a sub-ms-to-second range so fast
				// callbacks are distinguishable from slow ones.
				Buckets: []float64{
					0.0001, 0.0005, 0.001, 0.005, 0.01,
					0.025, 0.05, 0.1, 0.25, 0.5, 1.0,
				},
			},
			[]string{"protocol", "outcome"},
		),
		txsubmissionReplySizeMismatch: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_reply_size_mismatch_total",
				Help: "tx-submission reply bodies, counted in bodies not replies, whose length differed from the size the peer advertised: accepted_wire_size counts bodies advertised at the wrapped wire size, rejected counts every body of a reply dropped for a size mismatch since the whole reply is dropped",
			},
			[]string{"outcome"},
		),
		txsubmissionAdmissionRetries: factory.NewHistogram(
			prometheus.HistogramOpts{
				Name: "dingo_txsubmission_admission_retry_streak",
				Help: "consecutive transient mempool admission failures for a peer transaction",
				Buckets: []float64{
					1, 2, 3, 5, 10, 20, 50,
				},
			},
		),
		txsubmissionTxIdReplySize: factory.NewHistogram(
			prometheus.HistogramOpts{
				Name: "dingo_txsubmission_txid_reply_size",
				Help: "number of transaction IDs a peer offered in one reply to a transaction ID request",
				Buckets: []float64{
					1, 2, 3, 5, 10, 20, 50,
				},
			},
		),
		txsubmissionTxIdBytes: factory.NewCounter(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_txid_advertised_bytes_total",
				Help: "transaction bytes peers advertised in their transaction ID replies, as announced and not as later received",
			},
		),
		txsubmissionBodies: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_bodies_total",
				Help: "transaction bodies in tx-submission body requests: requested when asked for, returned or omitted once the peer replies",
			},
			[]string{"outcome"},
		),
		txsubmissionClaims: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_claims_total",
				Help: "decisions of the registry that keeps peers from fetching the same transaction body at once: granted, skipped because already settled, deferred behind another peer's claim, reclaimed after waiting, released, expired, evicted, untracked and forced",
			},
			[]string{"event"},
		),
		txsubmissionTxIdsOffered: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_txids_offered_total",
				Help: "transaction IDs peers offered, by whether the mempool already held the transaction when it was offered",
			},
			[]string{"state"},
		),
		txsubmissionUnsolicited: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_unsolicited_replies_total",
				Help: "tx-submission replies that arrived with no matching request pending, which is a late or unsolicited reply and ends the connection",
			},
			[]string{"message"},
		),
		txsubmissionRepliesRejected: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_replies_rejected_total",
				Help: "tx-submission body replies dropped whole before any admission, by the reason validation failed",
			},
			[]string{"reason"},
		),
		txsubmissionAdmissions: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_admissions_total",
				Help: "peer-offered transactions by mempool admission outcome",
			},
			[]string{"outcome"},
		),
		txsubmissionRateLimitWaits: factory.NewCounter(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_rate_limit_waits_total",
				Help: "times a peer's offered transactions waited on the per-connection rate limiter",
			},
		),
		txsubmissionLoopExits: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dingo_txsubmission_server_loop_exits_total",
				Help: "per-peer tx-submission receive loops that ended, by reason",
			},
			[]string{"reason"},
		),
		keepaliveTimeouts: factory.NewCounter(
			prometheus.CounterOpts{
				Name: "dingo_keepalive_timeout_total",
				Help: "connections closed because this node's keep-alive client timed out waiting for a pong",
			},
		),
	}
	// Pre-materialize both outcomes so a dashboard or alert sees a zero
	// series before the first mismatch rather than a missing one.
	o.protocolMetrics.txsubmissionReplySizeMismatch.
		WithLabelValues(txsubmissionReplySizeAcceptedWire).Add(0)
	o.protocolMetrics.txsubmissionReplySizeMismatch.
		WithLabelValues(txsubmissionReplySizeRejected).Add(0)
	for _, outcome := range txsubmissionBodyOutcomes {
		o.protocolMetrics.txsubmissionBodies.WithLabelValues(outcome).Add(0)
	}
	for _, event := range txsubmissionClaimEvents {
		o.protocolMetrics.txsubmissionClaims.WithLabelValues(event).Add(0)
	}
	for _, state := range txsubmissionOfferStates {
		o.protocolMetrics.txsubmissionTxIdsOffered.
			WithLabelValues(state).Add(0)
	}
	for _, message := range txsubmissionUnsolicitedReplies {
		o.protocolMetrics.txsubmissionUnsolicited.
			WithLabelValues(message).Add(0)
	}
	for _, reason := range txsubmissionRejectReasons {
		o.protocolMetrics.txsubmissionRepliesRejected.
			WithLabelValues(reason).Add(0)
	}
	for _, outcome := range txsubmissionAdmissionOutcomes {
		o.protocolMetrics.txsubmissionAdmissions.
			WithLabelValues(outcome).Add(0)
	}
	for _, reason := range txsubmissionLoopExitReasons {
		o.protocolMetrics.txsubmissionLoopExits.
			WithLabelValues(reason).Add(0)
	}
}

// recordProtocolMessage records one received message and the callback
// duration for the named protocol, labelled with success or error based
// on err. Called by the per-signature instrument helpers in each protocol
// file. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordProtocolMessage(
	protocol string,
	err error,
	dur time.Duration,
) {
	if o.protocolMetrics == nil {
		return
	}
	outcome := "success"
	// A stop sentinel ends the protocol by design, not by failure: a held
	// chainsync message stops the sync loop, and a stopped blocking txid
	// wait answers with MsgDone.
	if err != nil &&
		!errors.Is(err, ochainsync.ErrStopSyncProcess) &&
		!errors.Is(err, txsubmission.ErrStopServerProcess) {
		outcome = "error"
	}
	o.protocolMetrics.messagesReceived.
		WithLabelValues(protocol, outcome).
		Inc()
	o.protocolMetrics.messageDuration.
		WithLabelValues(protocol, outcome).
		Observe(dur.Seconds())
}

// recordTxsubmissionReplySize records count reply bodies resolved with the
// given outcome. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionReplySize(outcome string, count int) {
	if o.protocolMetrics == nil || count <= 0 {
		return
	}
	o.protocolMetrics.txsubmissionReplySizeMismatch.
		WithLabelValues(outcome).
		Add(float64(count))
}

func (o *Ouroboros) recordTxsubmissionAdmissionRetry(streak int) {
	if o.protocolMetrics == nil {
		return
	}
	o.protocolMetrics.txsubmissionAdmissionRetries.Observe(float64(streak))
}

// recordTxsubmissionTxIdReply records the number of IDs in one reply and the
// bytes it advertised. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionTxIdReply(
	txIds []txsubmission.TxIdAndSize,
) {
	if o.protocolMetrics == nil {
		return
	}
	var advertised uint64
	for _, txId := range txIds {
		advertised += uint64(txId.Size)
	}
	o.protocolMetrics.txsubmissionTxIdReplySize.Observe(float64(len(txIds)))
	o.protocolMetrics.txsubmissionTxIdBytes.Add(float64(advertised))
}

// recordTxsubmissionBodies adds count bodies to the given outcome. Safe to
// call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionBodies(outcome string, count int) {
	if o.protocolMetrics == nil || count <= 0 {
		return
	}
	o.protocolMetrics.txsubmissionBodies.
		WithLabelValues(outcome).
		Add(float64(count))
}

// recordTxsubmissionClaim adds count to a claim registry event. Safe to call
// when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionClaim(event string, count int) {
	if o.protocolMetrics == nil || count <= 0 {
		return
	}
	o.protocolMetrics.txsubmissionClaims.
		WithLabelValues(event).
		Add(float64(count))
}

// recordTxsubmissionTxIdsOffered adds count offered IDs to the given state.
// Safe to call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionTxIdsOffered(state string, count int) {
	if o.protocolMetrics == nil || count <= 0 {
		return
	}
	o.protocolMetrics.txsubmissionTxIdsOffered.
		WithLabelValues(state).
		Add(float64(count))
}

// recordTxsubmissionUnsolicitedReply counts one reply gouroboros refused for
// want of a pending request. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionUnsolicitedReply(message string) {
	if o.protocolMetrics == nil {
		return
	}
	o.protocolMetrics.txsubmissionUnsolicited.WithLabelValues(message).Inc()
}

// recordTxsubmissionReplyRejected counts one dropped reply under the reason
// err classifies as. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionReplyRejected(err error) {
	if o.protocolMetrics == nil || err == nil {
		return
	}
	o.protocolMetrics.txsubmissionRepliesRejected.
		WithLabelValues(txsubmissionReplyRejectionReason(err)).
		Inc()
}

// recordTxsubmissionAdmission counts one peer-offered transaction under its
// admission outcome. Safe to call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionAdmission(outcome string) {
	if o.protocolMetrics == nil {
		return
	}
	o.protocolMetrics.txsubmissionAdmissions.WithLabelValues(outcome).Inc()
}

// recordTxsubmissionRateLimitWait counts one wait on the rate limiter. Safe to
// call when metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionRateLimitWait() {
	if o.protocolMetrics == nil {
		return
	}
	o.protocolMetrics.txsubmissionRateLimitWaits.Inc()
}

// recordTxsubmissionLoopExit counts one ended receive loop. Safe to call when
// metrics are not initialized.
func (o *Ouroboros) recordTxsubmissionLoopExit(reason string) {
	if o.protocolMetrics == nil {
		return
	}
	o.protocolMetrics.txsubmissionLoopExits.WithLabelValues(reason).Inc()
}

// recordKeepaliveTimeout increments the keep-alive timeout counter. Safe to
// call when metrics are not initialized.
func (o *Ouroboros) recordKeepaliveTimeout() {
	if o.protocolMetrics == nil {
		return
	}
	o.protocolMetrics.keepaliveTimeouts.Inc()
}
