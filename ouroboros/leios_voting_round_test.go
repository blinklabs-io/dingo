// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package ouroboros

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type roundVoteHandler struct {
	fakeLeiosVoteHandler
	round context.Context
	ready *atomic.Bool
}

func (h *roundVoteHandler) VoteValidationContext(
	parent context.Context, _ uint64, _ lcommon.Blake2b256,
) (context.Context, context.CancelFunc, error) {
	if h.ready != nil && !h.ready.Load() {
		return nil, nil, context.Canceled
	}
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(h.round, cancel)
	return ctx, func() { stop(); cancel() }, nil
}

// Not t.Parallel: installs the process-wide tracing provider.
func TestObsoleteVoteValidationReleasesRequiredValidation(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	header, data := votingRoundTestClosure(t)
	point := data.point
	started := make(chan struct{})
	finished := make(chan error, 1)
	var calls atomic.Int32
	view := &fakeLeiosAnnouncementLedger{
		txValidationFunc: func(ctx context.Context, _ gledger.BlockHeader) error {
			if calls.Add(1) == 1 {
				trace.SpanFromContext(ctx).SetAttributes(
					attribute.Int("leios.validation.transactions_completed", 1))
				close(started)
				<-ctx.Done()
				finished <- ctx.Err()
				return ctx.Err()
			}
			return ctx.Err()
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios: true, LeiosAnnouncementLedger: view,
		PromRegistry:   prometheus.NewRegistry(),
		TracingContext: tracing.WithChainInstance(t.Context(), "test-chain"),
	})
	defer func() { require.NoError(t, o.Close()) }()
	round, cancel := context.WithCancel(t.Context())
	defer cancel()
	o.leiosVotes = &roundVoteHandler{round: round}
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosMu.Lock()
	o.leiosEndorserBlocks[key] = data
	o.leiosMu.Unlock()
	o.scheduleLeiosEndorserBlockValidation(point, data)
	testutil.RequireReceive(t, started, testutil.AsyncWait, "vote validation starts")
	cancel()
	require.ErrorIs(t, testutil.RequireReceive(t, finished, testutil.AsyncWait,
		"obsolete validation stops"), context.Canceled)
	require.NoError(
		t,
		o.ValidateLeiosEndorserBlockForHeader(t.Context(), header,
			ledger.LeiosEndorserBlockBasisHash(header)),
	)
	require.EqualValues(t, 2, calls.Load())
	o.leiosValidationWG.Wait()
	spans := observationSpans(recorder, "leios.vote_validation")
	require.Len(t, spans, 1)
	attrs := observationAttrs(spans[0])
	require.Equal(t, "cancelled", attrs["leios.validation.outcome"].AsString())
	require.EqualValues(
		t,
		1,
		attrs["leios.validation.transactions_completed"].AsInt64(),
	)
	require.Equal(t, "test-chain", attrs["dingo.chain.instance"].AsString())
	require.EqualValues(
		t,
		1,
		promtest.ToFloat64(o.leiosMetrics.voteValidationStarted),
	)
	require.Zero(t, promtest.ToFloat64(o.leiosMetrics.voteValidationActive))
}

func votingRoundTestClosure(t *testing.T) (
	*gdijkstra.DijkstraBlockHeader, *leiosEndorserBlockData,
) {
	t.Helper()
	tx := testDijkstraTx(t, 0)
	raw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(tx),
			TransactionSize: uint32(len(tx)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(81, lcommon.Blake2b256Hash(raw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(t, point.Slot,
		testEbHash(point), uint64(len(raw)))
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	key := leiosBlockKey(point.Slot, point.Hash)
	data := &leiosEndorserBlockData{
		point: point, blockRaw: raw, txCount: 1,
		txsRaw: []cbor.RawMessage{tx}, announcementHeaderRaw: headerRaw,
		insertedAt: time.Now(), slotVerified: true, cacheKeys: []string{key},
	}
	return header, data
}

func TestVotingRoundAdmissionRetriesEarlierValidation(t *testing.T) {
	t.Parallel()
	_, data := votingRoundTestClosure(t)
	ready := &atomic.Bool{}
	done := make(chan struct{}, 1)
	bus := event.NewEventBus(nil, nil)
	defer bus.Close()
	o := newOuroboros(OuroborosConfig{
		EventBus: bus, EnableLeios: true,
		LeiosAnnouncementLedger: &fakeLeiosAnnouncementLedger{
			txValidationFunc: func(context.Context, gledger.BlockHeader) error {
				done <- struct{}{}
				return nil
			},
		},
	})
	defer func() { require.NoError(t, o.Close()) }()
	o.leiosVotes = &roundVoteHandler{round: t.Context(), ready: ready}
	key := leiosBlockKey(data.point.Slot, data.point.Hash)
	o.leiosMu.Lock()
	o.leiosEndorserBlocks[key] = data
	o.leiosMu.Unlock()
	o.scheduleLeiosEndorserBlockValidation(data.point, data)
	o.leiosValidationWG.Wait()
	require.Empty(t, done)
	ready.Store(true)
	bus.Publish(event.LeiosVotingRoundChangedEventType,
		event.NewEvent(event.LeiosVotingRoundChangedEventType,
			event.LeiosVotingRoundChangedEvent{Slot: data.point.Slot}))
	testutil.RequireReceive(t, done, testutil.AsyncWait,
		"round admission retries earlier speculative validation")
}

func TestVotingRoundRetrySubscriptionSurvivesBackpressure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		bus := event.NewEventBus(nil, nil)
		defer bus.Close()
		o := newOuroboros(OuroborosConfig{EventBus: bus})
		defer func() { require.NoError(t, o.Close()) }()
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		defer close(release)
		o.subscribeTrackedLossless(event.LeiosVotingRoundChangedEventType,
			func(event.Event) {
				select {
				case started <- struct{}{}:
				default:
				}
				<-release
			})
		notification := event.NewEvent(event.LeiosVotingRoundChangedEventType, nil)
		bus.Publish(event.LeiosVotingRoundChangedEventType, notification)
		<-started
		for range event.DefaultSubscriberBuffer {
			bus.Publish(event.LeiosVotingRoundChangedEventType, notification)
		}
		done := make(chan error, 1)
		go func() {
			done <- bus.PublishBlocking(
				event.LeiosVotingRoundChangedEventType, notification)
		}()
		<-time.After(event.RemoteDeliverTimeout + time.Second)
		require.Empty(t, done, "round retry must not detach after a slow handler")
	})
}
