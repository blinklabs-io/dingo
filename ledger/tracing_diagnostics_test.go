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

package ledger

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func BenchmarkLedgerPublicationObservations(b *testing.B) {
	previous := otel.GetTracerProvider()
	provider := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(provider)
	b.Cleanup(func() {
		tracing.Disable()
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	for _, complete := range []bool{false, true} {
		name := "disabled"
		if complete {
			name = "native"
		}
		b.Run(name, func(b *testing.B) {
			tracing.Disable()
			if complete {
				tracing.Configure(tracing.Config{Complete: true})
			}
			db, err := dbtest.NewDatabase(b, &database.Config{DataDir: ""})
			require.NoError(b, err)
			ls := &LedgerState{
				db:     db,
				config: LedgerStateConfig{UtxoSet: OpenLiveSetForTest(b, db)},
			}
			b.Run("publication", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					ls.Lock()
					ls.publishSnapshotsLocked()
					ls.Unlock()
				}
			})
			b.Run("admission_commit_guard", func(b *testing.B) {
				stop, done, ready := make(
					chan struct{},
				), make(
					chan struct{},
				), make(
					chan struct{},
				)
				var publications atomic.Uint64
				go func() {
					defer close(done)
					for {
						select {
						case <-stop:
							return
						default:
						}
						ls.Lock()
						ls.publishSnapshotsLocked()
						ls.Unlock()
						if publications.Add(1) == 1 {
							close(ready)
						}
					}
				}()
				<-ready
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					ls.txValidationCommitMutex.Lock()
					ls.txValidationCommitMutex.Unlock()
				}
				b.StopTimer()
				close(stop)
				<-done
				b.ReportMetric(float64(publications.Load()), "publications")
			})
		})
	}
}

func TestNativeValidationUsesLedgerSemanticDisposition(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	fx := loadUtxoMemoPreprodFixture(t)
	originalEra, originalParams := fx.dingoLS.currentEra, fx.dingoLS.currentPParams
	for _, localFailure := range []bool{false, true} {
		name := "semantic"
		if localFailure {
			name = "infrastructure"
		}
		t.Run(name, func(t *testing.T) {
			ls := fx.dingoLS
			ls.currentEra, ls.currentPParams = originalEra, originalParams
			if localFailure {
				ls.currentPParams = nil
			} else {
				ls.currentEra = eras.ByronEraDesc
			}
			ls.publishSnapshotsLocked()
			ctx, verdict := tracing.BeginValidationObservation(t.Context())
			var validationErr error
			err := ls.WithResolvingTxValidationSession(
				ctx,
				func(validate func(gledger.Transaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo, *utxoref.StateOverlay) error, _ func() bool, _ func(func() error) (bool, error), _ func([]models.UtxoId) ([]models.Utxo, error), _ func([]byte) (bool, error)) error {
					validationErr = validate(fx.tx, nil, nil, nil)
					return nil
				},
			)
			require.NoError(t, err)
			require.Error(t, validationErr)
			if localFailure {
				require.Equal(t, "infrastructure", verdict.Outcome())
			} else {
				require.Equal(t, "invalid", verdict.Outcome())
			}
		})
	}
}

func TestNativeLedgerDiagnosticsAcrossActualEraBoundary(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	ls, _, firstShelley := newByronShelleyBoundaryLedger(t)
	require.Equal(t, eras.ByronEraDesc.Id, ls.currentEra.Id)
	results := make(chan readChainResult, 1)
	results <- readChainResult{blocks: []gledger.Block{firstShelley}}
	close(results)
	require.NoError(t, ls.ledgerProcessBlocksFromSource(t.Context(), results))
	require.Equal(t, eras.ShelleyEraDesc.Id, ls.currentEra.Id)
	epoch, err := ls.ledgerDB().GetEpochBySlot(firstShelley.SlotNumber(), nil)
	require.NoError(t, err)
	require.NotNil(t, epoch)
	query, err := ls.queryShelleyUtxoWhole(
		t.Context(),
		QueryPoint{
			Slot: firstShelley.SlotNumber(),
			Hash: firstShelley.Hash().Bytes(),
		},
		nil,
	)
	require.NoError(t, err)
	utxos := requireUtxoWholeMap(t, query)
	var checked bool
	for _, span := range spansNamed(recorder.Ended(), "ledger.view.published") {
		attrs := spanAttributes(span)
		if attrs["ledger.new_tip.hash"].AsString() != firstShelley.Hash().
			String() {
			continue
		}
		require.Equal(
			t,
			strconv.FormatUint(epoch.EpochId, 10),
			attrs["ledger.epoch"].AsString(),
		)
		require.True(t, attrs["ledger.utxo_count.available"].AsBool())
		require.Equal(
			t,
			strconv.Itoa(len(utxos)),
			attrs["ledger.utxo_count"].AsString(),
		)
		require.True(t, attrs["ledger.density.available"].AsBool())
		checked = true
	}
	require.True(
		t,
		checked,
		"committed era transition emitted no point-qualified diagnostics",
	)
}

type diagnosticCountSet struct {
	point         ocommon.Point
	count         uint64
	afterSnapshot func()
}

func (*diagnosticCountSet) ApplyUtxoChanges(*ocommon.Point, []UtxoEvent) error {
	return errors.New("read-only diagnostic fixture")
}

func (s *diagnosticCountSet) Tip() (ocommon.Point, bool, error) { return s.point, true, nil }

func (s *diagnosticCountSet) Count() (uint64, error) { return s.count, nil }
func (s *diagnosticCountSet) SnapshotUtxoSet() (UtxoSetWriter, func(), error) {
	copy := *s
	copy.point.Hash = append([]byte(nil), s.point.Hash...)
	if s.afterSnapshot != nil {
		s.afterSnapshot()
	}
	return &copy, func() {}, nil
}

func TestNativeLedgerDiagnosticsUsePublishedPointAndWindow(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	blocks := []models.Block{
		makeTestBlock(10, 1),
		makeTestBlock(20, 2),
		makeTestBlock(100, 3),
		makeTestBlock(190, 4),
		makeTestBlock(210, 5),
	}
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(block, nil))
	}
	tip := ochainsync.Tip{Point: makeTestPoint(blocks[4]), BlockNumber: 5}
	set := &diagnosticCountSet{point: tip.Point, count: 37}
	ls := &LedgerState{
		db:         db,
		currentTip: tip,
		config:     LedgerStateConfig{UtxoSet: set},
	}
	fxAttachLedgerDB(t, ls)
	ls.metrics.init(prometheus.NewRegistry())
	// The live set may move after the view is pinned; its point and count must
	// still be read from that one immutable view.
	set.afterSnapshot = func() { set.point = ocommon.NewPoint(999, []byte{9}); set.count = 500 }
	ls.Lock()
	ls.updateTipMetrics(ls.chainFragmentDensity(t.Context(), tip, 3))
	ls.publishSnapshotsLocked()
	ls.Unlock()
	spans := spansNamed(recorder.Ended(), "ledger.view.published")
	require.Len(t, spans, 1)
	attrs := spanAttributes(spans[0])
	require.Equal(
		t,
		strconv.FormatUint(ls.snapshotGeneration, 10),
		attrs["ledger.snapshot_generation"].AsString(),
	)
	require.Equal(t, "210", attrs["ledger.new_tip.slot"].AsString())
	require.True(t, attrs["ledger.utxo_count.available"].AsBool())
	require.Equal(t, "37", attrs["ledger.utxo_count"].AsString())
	require.True(t, attrs["ledger.density.available"].AsBool())
	require.Equal(
		t,
		"selected_fragment",
		attrs["ledger.density.source"].AsString(),
	)
	require.Equal(t, "20", attrs["ledger.density.window_start.slot"].AsString())
	require.Equal(t, "210", attrs["ledger.density.window_end.slot"].AsString())
	require.InDelta(t, 3.0/190.0, attrs["ledger.density"].AsFloat64(), 1e-12)
	// A later publication must qualify a set from another point, never pair
	// its newer cardinality with the older published tip.
	ls.Lock()
	ls.publishSnapshotsLocked()
	ls.Unlock()
	spans = spansNamed(recorder.Ended(), "ledger.view.published")
	attrs = spanAttributes(spans[1])
	require.False(t, attrs["ledger.utxo_count.available"].AsBool())
	require.Equal(
		t,
		"different_point",
		attrs["ledger.utxo_count.source"].AsString(),
	)
	_, hasCount := attrs["ledger.utxo_count"]
	require.False(t, hasCount)
	require.NotEqual(
		t,
		spanAttributes(spans[0])["ledger.snapshot_generation"],
		attrs["ledger.snapshot_generation"],
	)
}

func TestNativeDensityQualifiesFallback(t *testing.T) {
	t.Parallel()
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(100, []byte{1}),
		BlockNumber: 10,
	}
	ls := &LedgerState{}
	missing := ls.chainFragmentDensity(context.Background(), tip, 3)
	require.Equal(t, "total_chain_missing_database", missing.source)
	require.Equal(t, 0.1, missing.value)
	require.Equal(t, tip, missing.tip)
	genesis := ls.chainFragmentDensity(
		context.Background(),
		ochainsync.Tip{},
		3,
	)
	require.Equal(t, "genesis", genesis.source)
	require.Zero(t, genesis.value)
}

func TestNativeLedgerCardinalityDoesNotCrossUnpublishedSamePointCommit(
	t *testing.T,
) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	set := &diagnosticCountSet{point: ocommon.Point{}, count: 3}
	ls := &LedgerState{config: LedgerStateConfig{UtxoSet: set}}
	ls.Lock()
	ls.publishSnapshotsLocked()
	ls.Unlock()
	settle := ls.beginTxValidationTransition()
	defer settle()
	// An epoch commit can change the set before its epoch/era mirrors are
	// published, while a concurrent protocol-context publication keeps the tip.
	set.count = 7
	ls.Lock()
	ls.publishSnapshotsLocked()
	ls.Unlock()
	ls.Lock()
	ls.currentEpoch.EpochId = 1
	ls.publishCommittedSnapshotsLocked()
	ls.Unlock()
	spans := spansNamed(recorder.Ended(), "ledger.view.published")
	require.Len(t, spans, 3)
	for i, want := range []struct{ epoch, count string }{{"0", "3"}, {"0", "3"}, {"1", "7"}} {
		a := spanAttributes(spans[i])
		require.True(t, a["ledger.utxo_count.available"].AsBool())
		require.Equal(t, want.epoch, a["ledger.epoch"].AsString())
		require.Equal(
			t,
			want.count,
			a["ledger.utxo_count"].AsString(),
			"publication %d mixed a future durable count with an older published epoch",
			i,
		)
	}
}
