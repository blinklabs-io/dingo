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
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	gouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	olocaltxsubmission "github.com/blinklabs-io/gouroboros/protocol/localtxsubmission"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func admissionAttrs(
	span sdktrace.ReadOnlySpan,
) map[attribute.Key]attribute.Value {
	ret := map[attribute.Key]attribute.Value{}
	for _, attr := range span.Attributes() {
		ret[attr.Key] = attr.Value
	}
	return ret
}

func TestNativeEmptyReplyDoesNotInventAdmissionGroup(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	fixture := txsubmissionTestFixtures(t)[0]
	var replied atomic.Bool
	var once sync.Once
	backAtIDs := make(chan struct{})
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		omitOfferHash:   fixture.hash,
		batchRequestsA:  true,
		transformReplyB: func([]txsubmission.TxBody) { replied.Store(true) },
		onBlockingNextTxB: func() {
			if replied.Load() {
				once.Do(func() { close(backAtIDs) })
			}
		},
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixture)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	testutil.RequireReceive(
		t,
		backAtIDs,
		testutil.AsyncWait,
		"worker progressed past empty reply to the next ID request",
	)
	var emptyReply bool
	for _, span := range recorder.Ended() {
		a := admissionAttrs(span)
		if span.Name() == "tx.reply" && a["tx.reply.received"].AsInt64() == 0 {
			emptyReply = true
		}
		if span.Name() == "tx.admission.group" {
			require.NotEqual(
				t,
				"tx-submission",
				a["admission.protocol"].AsString(),
				"an empty reply handed no transaction to admission",
			)
		}
	}
	require.True(t, emptyReply)
	require.Empty(t, h.mA.Transactions())
}

func TestNativeLocalSubmissionPreservesWireOutcomes(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	o, _ := newTxSubmissionTestOuroboros(t)
	conn := newNtCTestClientConn(
		t,
		gouroboros.WithLocalTxSubmissionConfig(
			olocaltxsubmission.NewConfig(
				o.localtxsubmissionServerConnOpts()...),
		),
	)
	client := conn.LocalTxSubmission().Client
	fixture := txsubmissionTestFixtures(t)[0]
	for range 2 {
		require.NoError(t, client.SubmitTx(gledger.EraIdConway, fixture.body))
	}
	var rejected olocaltxsubmission.TransactionRejectedError
	require.ErrorAs(
		t,
		client.SubmitTx(gledger.EraIdConway, []byte{0xff, 0, 1}),
		&rejected,
	)
	var groups []map[attribute.Key]attribute.Value
	for _, span := range recorder.Ended() {
		a := admissionAttrs(span)
		if span.Name() == "tx.admission.group" &&
			a["admission.protocol"].AsString() == "local-tx-submission" {
			groups = append(groups, a)
		}
	}
	require.Len(t, groups, 3)
	for i, outcome := range []string{"admitted", "duplicate", "invalid"} {
		require.EqualValues(
			t,
			1,
			groups[i][attribute.Key("admission.group."+outcome)].AsInt64(),
		)
		require.EqualValues(t, 1, groups[i]["admission.group.calls"].AsInt64())
		require.NotEqual(t, "0", groups[i]["protocol.session"].AsString())
		if i < 2 {
			require.Equal(
				t,
				[]string{fixture.hash},
				groups[i]["admission.group.tx_ids"].AsStringSlice(),
			)
		}
	}
	require.Len(t, o.mempool.Transactions(), 1)
}

func TestNativeMalformedReplyCreatesNoAdmissionGroup(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	h := newTxSubmissionRelayHarnessWithOpts(
		t,
		txSubmissionRelayHarnessOpts{
			corruptAllOffers: true,
			batchRequestsA:   true,
		},
	)
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, txsubmissionTestFixtures(t)[0])
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	h.requireSessionEnds(t)
	// The session ends when its connection closes, which can precede the
	// reply procedure's span ending on the protocol goroutine.
	testutil.WaitForCondition(t, func() bool {
		for _, span := range recorder.Ended() {
			a := admissionAttrs(span)
			if span.Name() == "tx.reply" &&
				a["tx.reply.outcome"].AsString() == "transport" {
				return true
			}
		}
		return false
	}, testutil.AsyncWait, "failed reply procedure terminal observation")
	var failedReply bool
	for _, span := range recorder.Ended() {
		a := admissionAttrs(span)
		if span.Name() == "tx.reply" &&
			a["tx.reply.outcome"].AsString() == "transport" {
			failedReply = true
		}
		if span.Name() == "tx.admission.group" {
			require.NotEqual(
				t,
				"tx-submission",
				a["admission.protocol"].AsString(),
				"untrusted reply bodies reached admission",
			)
		}
	}
	require.True(
		t,
		failedReply,
		"failed reply procedure emitted no terminal observation",
	)
	require.Empty(t, h.mA.Transactions())
}

func TestNativeTxSubmissionCountsCallsBeforePoolAdmission(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	h := newTxSubmissionRelayHarnessWithOpts(
		t,
		txSubmissionRelayHarnessOpts{
			pendingStateMovesA: int64(txsubmissionMaxAdmissionRetryStreak + 1),
		},
	)
	defer h.close(t)
	fixture := txsubmissionTestFixtures(t)[0]
	addTxSubmissionTestFixtures(t, h.mB, fixture)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	testutil.WaitForCondition(t, func() bool {
		for _, span := range recorder.Ended() {
			a := admissionAttrs(span)
			if span.Name() == "tx.admission.group" &&
				a["admission.protocol"].AsString() == "tx-submission" {
				return a["admission.group.admitted"].AsInt64() == 1
			}
		}
		return false
	}, testutil.AsyncWait, "terminal group after transient service retries")
	var calls, transient, poolAttempts int
	var group map[attribute.Key]attribute.Value
	for _, span := range recorder.Ended() {
		a := admissionAttrs(span)
		if a["admission.protocol"].AsString() != "tx-submission" {
			continue
		}
		switch span.Name() {
		case "tx.admission.call":
			calls++
			if a["admission.outcome"].AsString() == "transient" {
				transient++
			}
		case "tx.admission.attempt":
			poolAttempts++
		case "tx.admission.group":
			group = a
		}
	}
	require.EqualValues(t, h.transientAdmissionA.attempts.Load(), calls)
	require.Equal(t, txsubmissionMaxAdmissionRetryStreak+1, transient)
	require.Equal(
		t,
		1,
		poolAttempts,
		"service retries must not invent pool executions",
	)
	require.EqualValues(t, calls, group["admission.group.calls"].AsInt64())
}

func TestNativeTxSubmissionDisconnectTerminatesRetainedGroup(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	h := newTxSubmissionRelayHarnessWithOpts(
		t,
		txSubmissionRelayHarnessOpts{pendingStateMovesA: 1 << 20},
	)
	var once sync.Once
	closeHarness := func() { once.Do(func() { h.close(t) }) }
	defer closeHarness()
	addTxSubmissionTestFixtures(t, h.mB, txsubmissionTestFixtures(t)[0])
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	testutil.WaitForCondition(t, func() bool {
		for _, span := range recorder.Ended() {
			if span.Name() == "tx.admission.call" &&
				admissionAttrs(span)["admission.outcome"].AsString() == "transient" {
				return true
			}
		}
		return false
	}, testutil.AsyncWait, "a real retry before disconnect")
	closeHarness()
	testutil.WaitForCondition(t, func() bool {
		for _, span := range recorder.Ended() {
			a := admissionAttrs(span)
			if span.Name() == "tx.admission.group" &&
				a["admission.protocol"].AsString() == "tx-submission" {
				return a["admission.group.cancelled"].AsInt64() == 1 &&
					a["admission.group.completed"].AsInt64() == 1
			}
		}
		return false
	}, testutil.AsyncWait, "cancelled terminal group after disconnect")
}

func TestNativeTxSubmissionGroupsOnlyReturnedWork(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	fixtures := txsubmissionTestFixtures(t)
	h := newTxSubmissionRelayHarnessWithOpts(
		t,
		txSubmissionRelayHarnessOpts{
			omitOfferHash:  fixtures[0].hash,
			batchRequestsA: true,
		},
	)
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixtures[0], fixtures[1])
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	testutil.WaitForCondition(t, func() bool {
		for _, span := range recorder.Ended() {
			attrs := admissionAttrs(span)
			if span.Name() == "tx.admission.group" &&
				attrs["admission.protocol"].AsString() == "tx-submission" &&
				attrs["admission.group.admitted"].AsInt64() == 1 {
				return true
			}
		}
		return false
	}, testutil.AsyncWait, "terminal admission group for the returned subset")
	var group, reply, submission, attempt map[attribute.Key]attribute.Value
	for _, span := range recorder.Ended() {
		attrs := admissionAttrs(span)
		if span.Name() == "tx.reply" &&
			attrs["tx.reply.validated"].AsInt64() == 1 {
			reply = attrs
		}
		if attrs["admission.protocol"].AsString() != "tx-submission" {
			continue
		}
		switch span.Name() {
		case "tx.admission.group":
			group = attrs
		case "tx.admission.submission":
			submission = attrs
		case "tx.admission.attempt":
			attempt = attrs
		}
	}
	require.NotNil(t, group)
	require.NotNil(t, reply)
	require.NotNil(t, submission)
	require.NotNil(t, attempt)
	require.EqualValues(t, 2, reply["tx.reply.requested"].AsInt64())
	require.ElementsMatch(
		t,
		[]string{fixtures[0].hash, fixtures[1].hash},
		reply["tx.reply.requested_ids"].AsStringSlice(),
	)
	require.Equal(
		t,
		[]int64{gledger.EraIdConway, gledger.EraIdConway},
		reply["tx.reply.requested_eras"].AsInt64Slice(),
	)
	require.EqualValues(t, 1, reply["tx.reply.received"].AsInt64())
	require.EqualValues(t, 1, group["admission.group.size"].AsInt64())
	require.Equal(
		t,
		[]string{fixtures[1].hash},
		group["admission.group.tx_ids"].AsStringSlice(),
	)
	require.Equal(t, reply["tx.reply_group"], group["tx.reply_group"])
	require.NotEqual(t, "0", group["protocol.session"].AsString())
	for _, key := range []attribute.Key{"protocol.session", "tx.reply_group", "admission.group"} {
		require.Equal(t, group[key], submission[key])
		require.Equal(t, group[key], attempt[key])
	}
	require.Equal(t, "admitted", submission["admission.outcome"].AsString())
	require.Equal(t, fixtures[1].hash, attempt["tx.hash"].AsString())
}

func TestNativePeerAdmissionReportsAppliedDisposition(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	fixture := txsubmissionTestFixtures(t)[0]
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		validatorA: txsubmissionAlreadyAppliedValidator{
			txsubmissionSelectiveRejectingValidator: txsubmissionSelectiveRejectingValidator{
				rejectedHash: fixture.hash,
			},
		},
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixture)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	testutil.WaitForCondition(t, func() bool {
		for _, span := range recorder.Ended() {
			a := admissionAttrs(span)
			if span.Name() == "tx.admission.group" &&
				a["admission.protocol"].AsString() == "tx-submission" &&
				a["admission.group.already_applied"].AsInt64() == 1 {
				require.Equal(
					t,
					[]string{fixture.hash},
					a["admission.group.tx_ids"].AsStringSlice(),
				)
				require.EqualValues(t, 1, a["admission.group.terminal.already_applied"].AsInt64())
				require.Zero(t, a["admission.group.admitted"].AsInt64())
				return true
			}
		}
		return false
	}, testutil.AsyncWait, "actual peer applied-index disposition")
	_, present := h.mA.GetTransaction(fixture.hash)
	require.False(t, present)
}

// A body over MaxTxSize gets the ledger's verdict before any admission call,
// so its submission is finished as invalid rather than left unclassified.
func TestNativeTxSubmissionOversizedTxFinishesInvalid(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	fixtures := txsubmissionTestFixtures(t)
	oversized, limit := largestTxsubmissionFixture(t, fixtures)
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		batchRequestsA: true,
		decodeLimitsA: func(uint) peerDecodeLimits {
			return peerDecodeLimits{maxTxSize: limit}
		},
	})
	defer h.close(t)
	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	hash := fixtures[oversized].hash
	var group map[attribute.Key]attribute.Value
	var outcome string
	testutil.WaitForCondition(t, func() bool {
		for _, span := range recorder.Ended() {
			a := admissionAttrs(span)
			if a["admission.protocol"].AsString() != "tx-submission" {
				continue
			}
			switch span.Name() {
			case "tx.admission.group":
				if slices.Contains(
					a["admission.group.tx_ids"].AsStringSlice(), hash,
				) {
					group = a
				}
			case "tx.admission.submission":
				if a["tx.hash"].AsString() == hash {
					outcome = a["admission.outcome"].AsString()
				}
			}
		}
		return group != nil && outcome != ""
	}, testutil.AsyncWait, "terminal group of the oversized transaction")
	require.Equal(t, "invalid", outcome)
	require.EqualValues(t, 1, group["admission.group.terminal.invalid"].AsInt64())
	require.Zero(t, group["admission.group.unclassified"].AsInt64())
}
