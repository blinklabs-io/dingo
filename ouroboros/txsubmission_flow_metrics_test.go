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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/txsize"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/gouroboros/muxer"
	"github.com/blinklabs-io/gouroboros/protocol"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func txsubmissionCounter(c *prometheus.CounterVec, label string) float64 {
	return testutil.ToFloat64(c.WithLabelValues(label))
}

func requireTxsubmissionCounterEventually(
	t *testing.T,
	c *prometheus.CounterVec,
	label string,
	want float64,
) {
	t.Helper()
	require.Eventually(
		t,
		func() bool { return txsubmissionCounter(c, label) == want },
		5*time.Second,
		10*time.Millisecond,
		"counter %q did not reach %v", label, want,
	)
}

func TestTxsubmissionFlowMetricsPreMaterialized(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	o := newOuroboros(OuroborosConfig{PromRegistry: reg})
	m := o.protocolMetrics
	// Gather before reading any child: WithLabelValues creates a missing
	// series, which would hide a deleted pre-materialization loop.
	families, err := reg.Gather()
	require.NoError(t, err)
	exported := map[string]map[string]float64{}
	for _, family := range families {
		series := map[string]float64{}
		for _, metric := range family.GetMetric() {
			if len(metric.GetLabel()) != 1 {
				continue
			}
			series[metric.GetLabel()[0].GetValue()] = metric.GetCounter().
				GetValue()
		}
		exported[family.GetName()] = series
	}
	for name, values := range map[string][]string{
		"dingo_txsubmission_txids_offered_total":       txsubmissionOfferStates,
		"dingo_txsubmission_unsolicited_replies_total": txsubmissionUnsolicitedReplies,
		"dingo_txsubmission_bodies_total":              txsubmissionBodyOutcomes,
		"dingo_txsubmission_replies_rejected_total":    txsubmissionRejectReasons,
		"dingo_txsubmission_admissions_total":          txsubmissionAdmissionOutcomes,
		"dingo_txsubmission_server_loop_exits_total":   txsubmissionLoopExitReasons,
	} {
		want := map[string]float64{}
		for _, value := range values {
			want[value] = 0
		}
		require.Equal(t, want, exported[name], name)
	}

	// Recording helpers ignore empty and negative counts.
	o.recordTxsubmissionBodies(txsubmissionBodyOmitted, 0)
	o.recordTxsubmissionBodies(txsubmissionBodyOmitted, -2)
	require.Zero(t, txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyOmitted))
	// Metrics are optional.
	var bare Ouroboros
	bare.recordTxsubmissionTxIdReply(nil)
	bare.recordTxsubmissionBodies(txsubmissionBodyRequested, 1)
	bare.recordTxsubmissionReplyRejected(errTxsubmissionReplySizeMismatch)
	bare.recordTxsubmissionAdmission(txsubmissionAdmissionAccepted)
	bare.recordTxsubmissionRateLimitWait()
	bare.recordTxsubmissionTxIdsOffered(txsubmissionOfferNew, 1)
	bare.recordTxsubmissionUnsolicitedReply(txsubmissionUnsolicitedReplyTxs)
	bare.recordTxsubmissionLoopExit(txsubmissionLoopExitPeerDone)
}

// TestValidateTxsubmissionReplyRejectionReasons pins the reason every
// validation failure is counted under, including the failures that share no
// sentinel error.
func TestValidateTxsubmissionReplyRejectionReasons(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)
	first, second := fixtures[0], fixtures[1]
	idSize := func(f txsubmissionTestFixture) txsubmission.TxIdAndSize {
		return txsubmission.TxIdAndSize{
			TxId: f.txId,
			Size: uint32(len(f.body)), // #nosec G115 -- test fixture
		}
	}
	body := func(f txsubmissionTestFixture) txsubmission.TxBody {
		return txsubmission.TxBody{EraId: f.txId.EraId, TxBody: f.body}
	}
	otherEra := idSize(first)
	otherEra.TxId.EraId++

	for _, tc := range []struct {
		name      string
		requested []txsubmission.TxIdAndSize
		returned  []txsubmission.TxBody
		want      string
	}{
		{
			name:      "count exceeded",
			requested: []txsubmission.TxIdAndSize{idSize(first)},
			returned:  []txsubmission.TxBody{body(first), body(first)},
			want:      txsubmissionRejectCountExceeded,
		},
		{
			name:      "decode",
			requested: []txsubmission.TxIdAndSize{idSize(first)},
			returned: []txsubmission.TxBody{
				{EraId: first.txId.EraId, TxBody: []byte{0xff}},
			},
			want: txsubmissionRejectDecode,
		},
		{
			name:      "hash mismatch",
			requested: []txsubmission.TxIdAndSize{idSize(first)},
			returned:  []txsubmission.TxBody{body(second)},
			want:      txsubmissionRejectHashMismatch,
		},
		{
			name: "duplicate",
			requested: []txsubmission.TxIdAndSize{
				idSize(first),
				idSize(first),
			},
			returned: []txsubmission.TxBody{body(first), body(first)},
			want:     txsubmissionRejectDuplicate,
		},
		{
			name:      "era mismatch",
			requested: []txsubmission.TxIdAndSize{otherEra},
			returned:  []txsubmission.TxBody{body(first)},
			want:      txsubmissionRejectEraMismatch,
		},
		{
			name: "size mismatch",
			requested: []txsubmission.TxIdAndSize{{
				TxId: first.txId,
				Size: uint32(len(first.body)) + 40, // #nosec G115 -- test fixture
			}},
			returned: []txsubmission.TxBody{body(first)},
			want:     txsubmissionRejectSizeMismatch,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := validateTxsubmissionReply(
				tc.requested,
				tc.returned,
				gledger.NewTransactionFromCbor,
			)
			require.Error(t, err)
			require.Equal(t, tc.want, txsubmissionReplyRejectionReason(err))

			o := newOuroboros(OuroborosConfig{
				PromRegistry: prometheus.NewRegistry(),
			})
			o.recordTxsubmissionReplyOutcome(nil, len(tc.returned), err)
			require.Equal(
				t,
				float64(1),
				txsubmissionCounter(
					o.protocolMetrics.txsubmissionRepliesRejected,
					tc.want,
				),
			)
		})
	}
	require.Equal(
		t,
		txsubmissionRejectOther,
		txsubmissionReplyRejectionReason(context.Canceled),
	)
}

// TestTxSubmissionFlowMetricsRelay drives the real pull loop and checks every
// flow counter for one accepted transaction, then the loop's exit reason once
// the connection closes.
func TestTxSubmissionFlowMetricsRelay(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA: reg,
	})
	var closeOnce sync.Once
	closeHarness := func() { closeOnce.Do(func() { h.close(t) }) }
	t.Cleanup(closeHarness)
	fixture := txsubmissionTestFixtures(t)[0]
	addTxSubmissionTestFixtures(t, h.mB, fixture)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	m := h.nodeA.protocolMetrics
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionAdmissions, txsubmissionAdmissionAccepted, 1,
	)
	require.Equal(t, float64(1), txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyRequested))
	require.Equal(t, float64(1), txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyReturned))
	require.Zero(t, txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyOmitted))
	for _, reason := range txsubmissionRejectReasons {
		require.Zero(t, txsubmissionCounter(m.txsubmissionRepliesRejected, reason))
	}
	require.Equal(
		t,
		1,
		testutil.CollectAndCount(m.txsubmissionTxIdReplySize),
		"the reply histogram is a single series",
	)
	// Node B advertises the wrapped wire size of the one body it offered.
	require.Equal(
		t,
		float64(txsubmissionWireSize(fixture.txId.EraId, len(fixture.body))),
		testutil.ToFloat64(m.txsubmissionTxIdBytes),
	)
	require.Zero(t, testutil.ToFloat64(m.txsubmissionRateLimitWaits))
	require.Equal(t, float64(1), txsubmissionCounter(m.txsubmissionTxIdsOffered, txsubmissionOfferNew))
	require.Zero(t, txsubmissionCounter(m.txsubmissionTxIdsOffered, txsubmissionOfferKnown))
	require.Zero(t, txsubmissionCounter(m.txsubmissionLoopExits, txsubmissionLoopExitConnectionClosed))

	closeHarness()
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionLoopExits, txsubmissionLoopExitConnectionClosed, 1,
	)
}

// TestTxSubmissionFlowMetricsKnownOffer offers a transaction the receiving
// mempool already holds and checks it is counted as a known, duplicate offer.
func TestTxSubmissionFlowMetricsKnownOffer(t *testing.T) {
	t.Parallel()

	offered := txsubmissionTestFixtures(t)[0]
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA: prometheus.NewRegistry(),
	})
	defer h.close(t)
	require.NoError(
		t,
		h.mA.AddTransaction(context.Background(), txsubmissionRelayTestEraId, offered.body),
	)
	addTxSubmissionTestFixtures(t, h.mB, offered)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	m := h.nodeA.protocolMetrics
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionTxIdsOffered, txsubmissionOfferKnown, 1,
	)
	require.Zero(t, txsubmissionCounter(m.txsubmissionTxIdsOffered, txsubmissionOfferNew))
}

// TestTxsubmissionUnsolicitedReplyClose checks the connection close error
// gouroboros produces for a reply with no pending request is counted by the
// reply it names, at any depth of the wrap chain, and nothing else is.
func TestTxsubmissionUnsolicitedReplyClose(t *testing.T) {
	t.Parallel()

	violation := func(msg string) error {
		return fmt.Errorf(
			"protocol error: %s: %w",
			msg,
			protocol.ErrProtocolViolationInvalidMessage,
		)
	}
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, ""},
		{"unrelated", errors.New("blockfetch: connection reset by peer"), ""},
		{
			"other invalid message",
			violation("tx-submission: received Done without a blocking TxIds request"),
			"",
		},
		{
			"reply txids not allowed",
			violation("tx-submission: error handling message: tx-submission: error handling protocol state transition: message *txsubmission.MsgReplyTxIds not allowed in current protocol state Init"),
			txsubmissionUnsolicitedReplyTxIds,
		},
		{
			"reply txs not allowed",
			violation("tx-submission: error handling message: tx-submission: error handling protocol state transition: message *txsubmission.MsgReplyTxs not allowed in current protocol state TxIdsBlocking"),
			txsubmissionUnsolicitedReplyTxs,
		},
		{
			"reply txids handler backstop",
			violation("tx-submission: received ReplyTxIds without a pending request"),
			txsubmissionUnsolicitedReplyTxIds,
		},
		{
			"reply txs handler backstop",
			violation("tx-submission: received ReplyTxs without a pending request"),
			txsubmissionUnsolicitedReplyTxs,
		},
		{
			"another protocol",
			violation("chain-sync: message *chainsync.MsgRollForward not allowed in current protocol state Idle"),
			"",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, classifyTxsubmissionUnsolicitedReply(tc.err))

			o := newOuroboros(OuroborosConfig{PromRegistry: prometheus.NewRegistry()})
			o.HandleConnClosedEvent(event.Event{
				Type: connmanager.ConnectionClosedEventType,
				Data: connmanager.ConnectionClosedEvent{
					ConnectionId: txsubmissionTestConnId(t),
					Error:        tc.err,
				},
			})
			for _, message := range txsubmissionUnsolicitedReplies {
				want := float64(0)
				if message == tc.want {
					want = 1
				}
				require.Equal(
					t,
					want,
					txsubmissionCounter(o.protocolMetrics.txsubmissionUnsolicited, message),
					message,
				)
			}
		})
	}
}

func TestTxSubmissionFlowMetricsRejectedAdmission(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA: prometheus.NewRegistry(),
		validatorA: txsubmissionSelectiveRejectingValidator{
			rejectedHash: fixtures[0].hash,
		},
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixtures[0])
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	requireTxsubmissionCounterEventually(
		t,
		h.nodeA.protocolMetrics.txsubmissionAdmissions,
		txsubmissionAdmissionRejected,
		1,
	)
	require.Zero(t, txsubmissionCounter(
		h.nodeA.protocolMetrics.txsubmissionAdmissions,
		txsubmissionAdmissionAccepted,
	))
}

func TestTxSubmissionFlowMetricsAlreadyApplied(t *testing.T) {
	t.Parallel()

	applied := txsubmissionTestFixtures(t)[0]
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA: prometheus.NewRegistry(),
		validatorA: txsubmissionAlreadyAppliedValidator{
			txsubmissionSelectiveRejectingValidator: txsubmissionSelectiveRejectingValidator{
				rejectedHash: applied.hash,
			},
		},
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, applied)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	requireTxsubmissionCounterEventually(
		t,
		h.nodeA.protocolMetrics.txsubmissionAdmissions,
		txsubmissionAdmissionAlreadyApplied,
		1,
	)
}

// TestTxSubmissionFlowMetricsOmittedBody checks a body the peer no longer
// holds is counted as omitted, not as a rejected reply.
func TestTxSubmissionFlowMetricsOmittedBody(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)
	omitted, returned := fixtures[0], fixtures[1]
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA:  prometheus.NewRegistry(),
		omitOfferHash:  omitted.hash,
		batchRequestsA: true,
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, omitted, returned)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	m := h.nodeA.protocolMetrics
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionBodies, txsubmissionBodyOmitted, 1,
	)
	require.Equal(t, float64(2), txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyRequested))
	require.Equal(t, float64(1), txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyReturned))
	for _, reason := range txsubmissionRejectReasons {
		require.Zero(t, txsubmissionCounter(m.txsubmissionRepliesRejected, reason))
	}
}

// TestTxSubmissionFlowMetricsPeerDone checks the loop reports a peer ending
// the protocol, a failure the startup handoff metric cannot see.
func TestTxSubmissionFlowMetricsPeerDone(t *testing.T) {
	t.Parallel()

	var blockingWaits atomic.Int32
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA:     prometheus.NewRegistry(),
		onBlockingNextTxB: func() { blockingWaits.Add(1) },
	})
	defer h.close(t)
	txBytes, err := hex.DecodeString(txsubmissionRelayTestTxHex)
	require.NoError(t, err)
	require.NoError(t, h.mB.AddTransaction(context.Background(), txsubmissionRelayTestEraId, txBytes))
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	require.Eventually(
		t,
		func() bool {
			return len(h.mA.Transactions()) == 1 && blockingWaits.Load() >= 2
		},
		5*time.Second,
		10*time.Millisecond,
	)
	require.NoError(t, h.mB.Stop(context.Background()))

	requireTxsubmissionCounterEventually(
		t,
		h.nodeA.protocolMetrics.txsubmissionLoopExits,
		txsubmissionLoopExitPeerDone,
		1,
	)
}

func TestTxSubmissionFlowMetricsRateLimitWaits(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)[:2]
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA: prometheus.NewRegistry(),
		rateLimiterA:  newTxSubmissionRateLimiter(1, 1),
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	require.Eventually(
		t,
		func() bool {
			return testutil.ToFloat64(
				h.nodeA.protocolMetrics.txsubmissionRateLimitWaits,
			) >= 1
		},
		10*time.Second,
		10*time.Millisecond,
		"expected the second offer to wait on the rate limiter",
	)
}

// TestTxSubmissionUnsolicitedReplyEndsRealSession writes a reply onto node B's
// muxer that node A's server never asked for, bypassing the client state
// checks that would refuse to send it, and checks the close error gouroboros
// itself produces is counted. Unlike the string cases above, a gouroboros
// change to that wording fails here instead of silently zeroing the counter.
func TestTxSubmissionUnsolicitedReplyEndsRealSession(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		// startClient runs the client Init handshake first, leaving node A
		// waiting for transaction IDs, a state that accepts neither reply
		// the test sends.
		startClient bool
		msg         any
		want        string
	}{
		{
			name:        "reply txs while waiting for ids",
			startClient: true,
			msg:         txsubmission.NewMsgReplyTxs(nil),
			want:        txsubmissionUnsolicitedReplyTxs,
		},
		{
			name: "reply txids before init",
			msg:  txsubmission.NewMsgReplyTxIds(nil),
			want: txsubmissionUnsolicitedReplyTxIds,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			closed := make(chan error, 4)
			var blockingWaits atomic.Int32
			h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
				promRegistryA:     prometheus.NewRegistry(),
				onBlockingNextTxB: func() { blockingWaits.Add(1) },
				connClosedA: func(_ ouroboros.ConnectionId, _ bool, err error) {
					closed <- err
				},
			})
			defer h.close(t)
			if tc.startClient {
				require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
				// Node B starts its blocking wait once node A's server has
				// asked for transaction IDs and nothing is on offer.
				require.Eventually(
					t,
					func() bool { return blockingWaits.Load() >= 1 },
					5*time.Second,
					10*time.Millisecond,
				)
			}
			payload, err := cbor.Encode(tc.msg)
			require.NoError(t, err)
			require.NoError(t, h.connB.Muxer().Send(&muxer.Segment{
				SegmentHeader: muxer.SegmentHeader{
					ProtocolId:    txsubmission.ProtocolId,
					PayloadLength: uint16(len(payload)), // #nosec G115 -- tiny message
				},
				Payload: payload,
			}))

			var closeErr error
			select {
			case closeErr = <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("node A did not close the session")
			}
			require.Equal(
				t,
				tc.want,
				classifyTxsubmissionUnsolicitedReply(closeErr),
				"close error: %v", closeErr,
			)
			h.nodeA.HandleConnClosedEvent(event.Event{
				Type: connmanager.ConnectionClosedEventType,
				Data: connmanager.ConnectionClosedEvent{
					ConnectionId: h.connA.Id(),
					Error:        closeErr,
				},
			})
			require.Equal(
				t,
				float64(1),
				txsubmissionCounter(
					h.nodeA.protocolMetrics.txsubmissionUnsolicited,
					tc.want,
				),
			)
		})
	}
}

// TestTxSubmissionFlowMetricsHeadroomUnavailable stops the mempool before the
// loop first waits for admission headroom, so the wait ends without headroom
func TestTxSubmissionFlowMetricsHeadroomUnavailable(t *testing.T) {
	t.Parallel()

	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA: prometheus.NewRegistry(),
	})
	defer h.close(t)
	require.NoError(t, h.mA.Stop(context.Background()))
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	requireTxsubmissionCounterEventually(
		t,
		h.nodeA.protocolMetrics.txsubmissionLoopExits,
		txsubmissionLoopExitHeadroomUnavailable,
		1,
	)
}

// TestTxSubmissionFlowMetricsMempoolStopped stops the mempool after node A
// asked for a body, so the admission that follows ends the loop as
// mempool_stopped rather than as a failed request.
func TestTxSubmissionFlowMetricsMempoolStopped(t *testing.T) {
	t.Parallel()

	fixture := txsubmissionTestFixtures(t)[0]
	asked := make(chan struct{})
	release := make(chan struct{})
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA: prometheus.NewRegistry(),
		holdRequestTxsB: func([]txsubmission.TxId) {
			close(asked)
			<-release
		},
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixture)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	<-asked
	require.NoError(t, h.mA.Stop(context.Background()))
	close(release)

	m := h.nodeA.protocolMetrics
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionLoopExits, txsubmissionLoopExitMempoolStopped, 1,
	)
	require.Zero(t, txsubmissionCounter(m.txsubmissionAdmissions, txsubmissionAdmissionAccepted))
}

// TestTxSubmissionFlowMetricsRequestTxIdsFailed sends an empty reply to a
// blocking request for transaction IDs, a protocol violation that fails the
// request and closes the connection. The loop must report the failed request,
// not the close that follows it.
func TestTxSubmissionFlowMetricsRequestTxIdsFailed(t *testing.T) {
	t.Parallel()

	var blockingWaits atomic.Int32
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA:     prometheus.NewRegistry(),
		onBlockingNextTxB: func() { blockingWaits.Add(1) },
	})
	defer h.close(t)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	require.Eventually(
		t,
		func() bool { return blockingWaits.Load() >= 1 },
		5*time.Second,
		10*time.Millisecond,
	)
	payload, err := cbor.Encode(txsubmission.NewMsgReplyTxIds(nil))
	require.NoError(t, err)
	require.NoError(t, h.connB.Muxer().Send(&muxer.Segment{
		SegmentHeader: muxer.SegmentHeader{
			ProtocolId:    txsubmission.ProtocolId,
			PayloadLength: uint16(len(payload)), // #nosec G115 -- tiny message
		},
		Payload: payload,
	}))

	m := h.nodeA.protocolMetrics
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionLoopExits, txsubmissionLoopExitRequestTxIds, 1,
	)
	require.Zero(t, txsubmissionCounter(m.txsubmissionLoopExits, txsubmissionLoopExitConnectionClosed))
}

// TestTxSubmissionFlowMetricsTooLargeAdmission checks a body the mempool can
// never hold is counted as too_large and does not stop intake of the next one.
func TestTxSubmissionFlowMetricsTooLargeAdmission(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)[:2]
	const capacity = int64(1024 * 1024)
	reg := prometheus.NewRegistry()
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA:        reg,
		capacityA:            capacity,
		permanentFullBodyA:   fixtures[0].body,
		permanentFullTxSizeA: int(capacity) + 1,
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	m := h.nodeA.protocolMetrics
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionAdmissions, txsubmissionAdmissionTooLarge, 1,
	)
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionAdmissions, txsubmissionAdmissionAccepted, 1,
	)
}

// TestTxSubmissionFlowMetricsGouroborosRejectedReply sends node A replies
// gouroboros rejects inside RequestTxs, which returns no bodies, and checks
// each is counted as a rejected reply, has its bodies counted as returned,
// and ends the loop as a failed body request. The replies are written to node B's muxer because its real client
// refuses to send them.
func TestTxSubmissionFlowMetricsGouroborosRejectedReply(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)
	fixture := fixtures[0]
	wanted := txsubmission.TxBody{
		EraId:  fixture.txId.EraId,
		TxBody: fixture.body,
	}
	unrequested := txsubmission.TxBody{
		EraId:  fixtures[1].txId.EraId,
		TxBody: fixtures[1].body,
	}
	for _, tc := range []struct {
		name  string
		reply []txsubmission.TxBody
		want  string
		// bodies is how many bodies the rejected reply carried.
		bodies float64
		// offered is how many of the fixtures the peer offers, and so how
		// many bodies node A requests. Zero means one.
		offered int
		// advertiseDelta skews the sizes the peer announces.
		advertiseDelta int64
	}{
		{
			name: "body that does not decode",
			reply: []txsubmission.TxBody{{
				EraId:  fixture.txId.EraId,
				TxBody: append([]byte{}, fixture.body[:len(fixture.body)-1]...),
			}},
			want:   txsubmissionRejectDecode,
			bodies: 1,
		},
		{
			name:   "more bodies than requested",
			reply:  []txsubmission.TxBody{wanted, wanted},
			want:   txsubmissionRejectCountExceeded,
			bodies: 2,
		},
		{
			name: "empty body",
			reply: []txsubmission.TxBody{{
				EraId:  fixture.txId.EraId,
				TxBody: []byte{},
			}},
			want:   txsubmissionRejectSizeMismatch,
			bodies: 1,
		},
		{
			name:           "size far from the advertised size",
			reply:          []txsubmission.TxBody{wanted},
			want:           txsubmissionRejectSizeMismatch,
			bodies:         1,
			advertiseDelta: 1000,
		},
		{
			name:   "body of a transaction that was not requested",
			reply:  []txsubmission.TxBody{unrequested},
			want:   txsubmissionRejectHashMismatch,
			bodies: 1,
		},
		{
			name:    "same transaction twice",
			reply:   []txsubmission.TxBody{wanted, wanted},
			want:    txsubmissionRejectDuplicate,
			bodies:  2,
			offered: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			offered := max(tc.offered, 1)
			asked := make(chan struct{})
			release := make(chan struct{})
			h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
				promRegistryA:      prometheus.NewRegistry(),
				advertiseSizeDelta: tc.advertiseDelta,
				holdRequestTxsB: func([]txsubmission.TxId) {
					close(asked)
					<-release
				},
			})
			defer h.close(t)
			defer close(release)
			addTxSubmissionTestFixtures(t, h.mB, fixtures[:offered]...)
			require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
			<-asked

			payload, err := cbor.Encode(txsubmission.NewMsgReplyTxs(tc.reply))
			require.NoError(t, err)
			require.NoError(t, h.connB.Muxer().Send(&muxer.Segment{
				SegmentHeader: muxer.SegmentHeader{
					ProtocolId:    txsubmission.ProtocolId,
					PayloadLength: uint16(len(payload)), // #nosec G115 -- small message
				},
				Payload: payload,
			}))

			m := h.nodeA.protocolMetrics
			requireTxsubmissionCounterEventually(
				t, m.txsubmissionRepliesRejected, tc.want, 1,
			)
			requireTxsubmissionCounterEventually(
				t, m.txsubmissionLoopExits, txsubmissionLoopExitRequestTxs, 1,
			)
			require.Equal(t, float64(offered), txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyRequested))
			require.Equal(t, tc.bodies, txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyReturned))
			require.Equal(
				t,
				float64(max(offered-int(tc.bodies), 0)),
				txsubmissionCounter(m.txsubmissionBodies, txsubmissionBodyOmitted),
			)
			require.Zero(t, txsubmissionCounter(m.txsubmissionAdmissions, txsubmissionAdmissionAccepted))
		})
	}
}

// TestTxsubmissionRequestTxsRejection pins which RequestTxs errors count as a
// rejected peer reply.
func TestTxsubmissionRequestTxsRejection(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		err       error
		requested int
		want      string
		ok        bool
	}{
		{"extra bodies", fmt.Errorf("x: %w", protocol.ErrProtocolViolationRequestExceeded), 1, txsubmissionRejectCountExceeded, true},
		{"request over local limit", protocol.ErrProtocolViolationRequestExceeded, txsubmission.MaxUnackedTxIds + 1, "", false},
		{"invalid message", fmt.Errorf("x: %w", protocol.ErrProtocolViolationInvalidMessage), 1, txsubmissionRejectOther, true},
		{"shutdown", protocol.ErrProtocolShuttingDown, 1, "", false},
		{"transport", context.Canceled, 1, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := txsubmissionRequestTxsRejection(tc.err, tc.requested)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// largestTxsubmissionFixture returns the index of the fixture with the
// largest ledger size and a MaxTxSize only that fixture exceeds.
func largestTxsubmissionFixture(
	t *testing.T,
	fixtures []txsubmissionTestFixture,
) (int, uint) {
	t.Helper()
	largest := 0
	sizes := make([]uint, len(fixtures))
	for i, fixture := range fixtures {
		sizes[i] = uint(txsize.FromCBOR(txsubmissionRelayTestEraId, fixture.body))
		if sizes[i] > sizes[largest] {
			largest = i
		}
	}
	limit := sizes[largest] - 1
	for i, size := range sizes {
		if i != largest {
			require.LessOrEqual(t, size, limit)
		}
	}
	return largest, limit
}

// A well-formed transaction over MaxTxSize is the ledger's MaxTxSizeUTxO
// rejection of that transaction, as cardano-node's mempool gives it, not a
// protocol violation: the other transactions of the reply are admitted, the
// reply is not counted as rejected, and the pull loop keeps going.
func TestTxSubmissionOversizedTxRejectedAloneFromReply(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)
	oversized, limit := largestTxsubmissionFixture(t, fixtures)
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		promRegistryA:  prometheus.NewRegistry(),
		batchRequestsA: true,
		decodeLimitsA: func(uint) peerDecodeLimits {
			return peerDecodeLimits{maxTxSize: limit}
		},
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	m := h.nodeA.protocolMetrics
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionAdmissions, txsubmissionAdmissionAccepted,
		float64(len(fixtures)-1),
	)
	requireTxsubmissionCounterEventually(
		t, m.txsubmissionAdmissions, txsubmissionAdmissionRejected, 1,
	)
	for i, fixture := range fixtures {
		require.Equal(
			t,
			i != oversized,
			h.mA.HasTransaction(fixture.hash),
			"fixture %d",
			i,
		)
	}
	for _, reason := range txsubmissionRejectReasons {
		require.Zero(
			t,
			txsubmissionCounter(m.txsubmissionRepliesRejected, reason),
			reason,
		)
	}
	require.Zero(t, txsubmissionCounter(
		m.txsubmissionLoopExits,
		txsubmissionLoopExitReplyMismatches,
	))
}

// An oversized body still has to be the transaction the peer offered: its ID
// is read from the body bytes without the full decode, and one that does not
// match a requested ID is the protocol violation it always was.
func TestValidateTxsubmissionReplyOversizedTxIdentity(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)[:2]
	o := withLimits(t, peerDecodeLimits{maxTxSize: 1})
	body := txsubmission.TxBody{
		EraId:  fixtures[0].txId.EraId,
		TxBody: fixtures[0].body,
	}
	size := uint32(len(fixtures[0].body)) // #nosec G115 -- real fixture

	validated, err := validateTxsubmissionReply(
		[]txsubmission.TxIdAndSize{{TxId: fixtures[0].txId, Size: size}},
		[]txsubmission.TxBody{body},
		o.decodeTxsubmissionTx,
	)
	require.NoError(t, err)
	require.Len(t, validated, 1)
	require.Equal(t, fixtures[0].hash, validated[0].hash.String())
	var sizeErr shelley.MaxTxSizeUtxoError
	require.ErrorAs(t, validated[0].rejection, &sizeErr)

	_, err = validateTxsubmissionReply(
		[]txsubmission.TxIdAndSize{{TxId: fixtures[1].txId, Size: size}},
		[]txsubmission.TxBody{body},
		o.decodeTxsubmissionTx,
	)
	require.Equal(
		t,
		txsubmissionRejectHashMismatch,
		txsubmissionReplyRejectionReason(err),
	)

	_, err = validateTxsubmissionReply(
		[]txsubmission.TxIdAndSize{{TxId: fixtures[0].txId, Size: 3}},
		[]txsubmission.TxBody{{EraId: body.EraId, TxBody: []byte{0x83, 0x01, 0x02}}},
		o.decodeTxsubmissionTx,
	)
	require.Equal(
		t,
		txsubmissionRejectDecode,
		txsubmissionReplyRejectionReason(err),
	)
}
