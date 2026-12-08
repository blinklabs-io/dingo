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

package mempool

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type mutationRecorder struct {
	*tracetest.SpanRecorder
	onMutation func(sdktrace.ReadOnlySpan)
}

type revalidationObservationValidator struct {
	*mockValidator
	applied   map[string]bool
	lookupErr error
	active    bool
	queries   int
}

func (v *revalidationObservationValidator) WithResolvingTxValidationSession(
	ctx context.Context,
	fn func(sessionValidateFunc, func() bool, func(func() error) (bool, error), func([]models.UtxoId) ([]models.Utxo, error), func([]byte) (bool, error)) error,
) error {
	v.active = true
	defer func() { v.active = false }()
	validate := func(tx gledger.Transaction, consumed map[utxoref.Key]struct{}, created map[utxoref.Key]lcommon.Utxo, accounts *utxoref.StateOverlay) error {
		err := v.ValidateTxWithOverlay(tx, consumed, created, accounts)
		if err != nil {
			tracing.RecordValidationVerdict(ctx, true)
		}
		return err
	}
	return fn(
		validate,
		func() bool { return true },
		func(commit func() error) (bool, error) { return true, commit() },
		nil,
		func(hash []byte) (bool, error) { v.queries++; return v.applied[hex.EncodeToString(hash)], v.lookupErr },
	)
}

// sessionKindValidator counts the sessions the pool opens by kind, so a test
// can tell revalidation's sessions from admission's.
type sessionKindValidator struct {
	*revalidationObservationValidator
	admissions    int
	revalidations int
}

func (v *sessionKindValidator) WithResolvingTxValidationSession(
	ctx context.Context,
	fn func(sessionValidateFunc, func() bool, func(func() error) (bool, error), func([]models.UtxoId) ([]models.Utxo, error), func([]byte) (bool, error)) error,
) error {
	v.admissions++
	return v.revalidationObservationValidator.WithResolvingTxValidationSession(ctx, fn)
}

func (v *sessionKindValidator) WithResolvingTxRevalidationSession(
	ctx context.Context,
	fn func(sessionValidateFunc, func() bool, func(func() error) (bool, error), func([]models.UtxoId) ([]models.Utxo, error), func([]byte) (bool, error)) error,
) error {
	v.revalidations++
	return v.revalidationObservationValidator.WithResolvingTxValidationSession(ctx, fn)
}

func TestNativeRevalidationAvoidsAdmissionSession(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	parent, child, _, _ := getDependentTestTxBytes(t)
	v := &sessionKindValidator{
		revalidationObservationValidator: &revalidationObservationValidator{
			mockValidator: newMockValidator(),
		},
	}
	pool := newIndexTestPool(t, v, false, nil)
	for _, tx := range [][]byte{parent, child} {
		require.NoError(t, pool.AddTransaction(
			t.Context(), uint(conway.EraIdConway), tx,
		))
	}
	admissions := v.admissions
	require.NoError(t, pool.rebuildOverlay(t.Context()))
	require.Equal(
		t, admissions, v.admissions,
		"revalidation opened an admission session",
	)
	require.Equal(t, 1, v.revalidations)
}

func TestNativeRevalidationSeparatesIncludedInvalidatedAndUnknown(
	t *testing.T,
) {
	// Not t.Parallel: replaces process-global tracing state.
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	for _, dag := range []bool{false, true} {
		for _, unknown := range []bool{false, true} {
			name := "fifo"
			if dag {
				name = "dag"
			}
			if unknown {
				name += "/unknown"
			}
			t.Run(name, func(t *testing.T) {
				recorder := testutil.RecordSpans(t)
				parent, child, parentHash, childHash := getDependentTestTxBytes(
					t,
				)
				v := &revalidationObservationValidator{
					mockValidator: newMockValidator(),
					applied:       map[string]bool{parentHash: true},
				}
				pool := newIndexTestPool(t, v, dag, nil)
				require.NoError(
					t,
					pool.AddTransaction(
						t.Context(),
						uint(conway.EraIdConway),
						parent,
					),
				)
				require.NoError(
					t,
					pool.AddTransaction(
						t.Context(),
						uint(conway.EraIdConway),
						child,
					),
				)
				v.mu.Lock()
				v.failAll = true
				v.mu.Unlock()
				if unknown {
					v.lookupErr = errors.New("applied index unavailable")
				}
				require.NoError(t, pool.rebuildOverlay(t.Context()))
				require.False(
					t,
					v.active,
					"validation session remained held after revalidation",
				)
				require.Equal(
					t,
					2,
					v.queries,
					"each removed ID must be classified within the existing session",
				)
				mutations := admissionSpans(
					recorder.Ended(),
					"mempool.mutation",
				)
				require.Len(t, mutations, 3)
				last := mutations[2]
				require.Equal(
					t,
					"revalidation",
					mutationAttribute(
						t,
						last,
						"mempool.mutation.cause",
					).AsString(),
				)
				require.Zero(
					t,
					mutationAttribute(t, last, "mempool.count").AsInt64(),
				)
				require.Zero(
					t,
					mutationAttribute(
						t,
						last,
						"mempool.transaction_cbor_bytes",
					).AsInt64(),
				)
				if unknown {
					require.ElementsMatch(
						t,
						[]string{parentHash, childHash},
						mutationAttribute(
							t,
							last,
							"mempool.mutation.unclassified_ids",
						).AsStringSlice(),
					)
					require.Empty(
						t,
						mutationAttribute(
							t,
							last,
							"mempool.mutation.included_ids",
						).AsStringSlice(),
					)
					require.Empty(
						t,
						mutationAttribute(
							t,
							last,
							"mempool.mutation.invalidated_ids",
						).AsStringSlice(),
					)
				} else {
					require.Equal(t, []string{parentHash}, mutationAttribute(t, last, "mempool.mutation.included_ids").AsStringSlice())
					require.Equal(t, []string{childHash}, mutationAttribute(t, last, "mempool.mutation.invalidated_ids").AsStringSlice())
					require.Empty(t, mutationAttribute(t, last, "mempool.mutation.unclassified_ids").AsStringSlice())
				}
			})
		}
	}
}

func TestNativeMempoolRemovalCausesAndBytes(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	for _, dag := range []bool{false, true} {
		for _, cause := range []string{"manual", "expired", "reset", "revalidation", "capacity_evicted"} {
			if dag && cause == "capacity_evicted" {
				continue
			} // DAG pools do not perform FIFO capacity eviction.
			name := "fifo/" + cause
			if dag {
				name = "dag/" + cause
			}
			t.Run(name, func(t *testing.T) {
				recorder := testutil.RecordSpans(t)
				pool := newIndexTestPool(t, newMockValidator(), dag, nil)
				parent, child, parentHash, childHash := getDependentTestTxBytes(
					t,
				)
				require.NoError(
					t,
					pool.AddTransaction(
						t.Context(),
						uint(conway.EraIdConway),
						parent,
					),
				)
				require.NoError(
					t,
					pool.AddTransaction(
						t.Context(),
						uint(conway.EraIdConway),
						child,
					),
				)
				var finalCount int64
				var finalBytes int
				switch cause {
				case "manual":
					pool.RemoveTransaction(parentHash)
				case "expired":
					pool.Lock()
					pool.txByHash[parentHash].LastSeen = time.Now().
						Add(-2 * pool.transactionTTL)
					pool.Unlock()
					pool.removeExpiredTransactions(t.Context())
				case "reset":
					require.NoError(t, pool.Stop(context.Background()))
				case "revalidation":
					require.NoError(t, pool.rebuildOverlay(t.Context()))
					finalCount = 2
					finalBytes = len(parent) + len(child)
				case "capacity_evicted":
					body, decoded := buildIndexTx(
						t,
						indexTxSpec{
							outputs: []lcommon.Address{indexTestAddress(t, 99)},
						},
					)
					newBytes := int64(
						len(body),
					) + producedOutputBytes(
						decoded.Produced(),
					)
					capacity := pool.SizeBytes() + newBytes + 1
					childTx, ok := pool.GetTransaction(childHash)
					require.True(t, ok)
					pool.evictionWatermark = float64(
						childTx.retainedBytes()+newBytes+1,
					) / float64(
						capacity,
					)
					pool.capacity.Store(capacity)
					require.NoError(
						t,
						pool.AddTransaction(
							t.Context(),
							uint(conway.EraIdConway),
							body,
						),
					)
					finalCount = 1
					finalBytes = len(body)
				}
				mutations := admissionSpans(
					recorder.Ended(),
					"mempool.mutation",
				)
				require.Greater(t, len(mutations), 2)
				var found bool
				var removed []string
				for _, mutation := range mutations[2:] {
					c := mutationAttribute(
						t,
						mutation,
						"mempool.mutation.cause",
					).AsString()
					found = found || c == cause
					if c != "admitted" {
						removed = append(
							removed,
							mutationAttribute(
								t,
								mutation,
								"mempool.mutation.tx_ids",
							).AsStringSlice()...)
					}
				}
				require.True(
					t,
					found,
					"missing actual removal/rebuild cause %s",
					cause,
				)
				if cause != "revalidation" {
					require.ElementsMatch(
						t,
						[]string{parentHash, childHash},
						removed,
					)
				}
				last := mutations[len(mutations)-1]
				require.Equal(
					t,
					finalCount,
					mutationAttribute(t, last, "mempool.count").AsInt64(),
				)
				require.EqualValues(
					t,
					finalBytes,
					mutationAttribute(
						t,
						last,
						"mempool.transaction_cbor_bytes",
					).AsInt64(),
				)
			})
		}
	}
}

func (r *mutationRecorder) OnEnd(span sdktrace.ReadOnlySpan) {
	if span.Name() == "mempool.mutation" {
		r.onMutation(span)
	}
	r.SpanRecorder.OnEnd(span)
}

func mutationAttribute(
	t testing.TB,
	span sdktrace.ReadOnlySpan,
	key string,
) attribute.Value {
	t.Helper()
	attrs := attribute.NewSet(span.Attributes()...)
	value, ok := attrs.Value(attribute.Key(key))
	require.True(t, ok, "missing mutation attribute %q", key)
	return value
}

func recordedMutations(r *mutationRecorder) []sdktrace.ReadOnlySpan {
	var ret []sdktrace.ReadOnlySpan
	for _, span := range r.Ended() {
		if span.Name() == "mempool.mutation" {
			ret = append(ret, span)
		}
	}
	return ret
}

func TestNativeMempoolMutationHistory(t *testing.T) {
	// Not t.Parallel: replaces the tracer provider and complete-observation mode.
	previous := otel.GetTracerProvider()
	tracing.Configure(tracing.Config{Complete: true})
	t.Cleanup(func() {
		tracing.Disable()
		otel.SetTracerProvider(previous)
	})
	for _, dag := range []bool{false, true} {
		name := "fifo"
		if dag {
			name = "dag"
		}
		t.Run(name, func(t *testing.T) {
			pool := newIndexTestPool(t, newMockValidator(), dag, nil)
			recorder := &mutationRecorder{
				SpanRecorder: tracetest.NewSpanRecorder(),
			}
			provider := sdktrace.NewTracerProvider(
				sdktrace.WithSpanProcessor(recorder),
			)
			otel.SetTracerProvider(provider)
			t.Cleanup(
				func() { require.NoError(t, provider.Shutdown(context.Background())) },
			)
			blocked, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			var first atomic.Bool
			recorder.onMutation = func(sdktrace.ReadOnlySpan) {
				for _, lock := range []struct {
					name string
					try  func() bool
					end  func()
				}{
					{"pool", pool.TryLock, pool.Unlock},
					{"consumer", pool.consumersMutex.TryLock, pool.consumersMutex.Unlock},
					{"mutation", pool.mutationMutex.TryLock, pool.mutationMutex.Unlock},
					{"rebuild", pool.rebuildMutex.TryLock, pool.rebuildMutex.Unlock},
				} {
					if lock.try() {
						lock.end()
					} else {
						t.Errorf("mutation serialization holds the %s lock", lock.name)
					}
				}
				if first.CompareAndSwap(false, true) {
					close(blocked)
					<-release
				}
			}
			parent, child, parentHash, childHash := getDependentTestTxBytes(t)
			parentDone := make(chan error, 1)
			go func() {
				parentDone <- pool.AddTransaction(t.Context(), uint(conway.EraIdConway), parent)
			}()
			testutil.RequireReceive(
				t,
				blocked,
				5*time.Second,
				"first mutation did not reach the subscriber",
			)
			childDone := make(chan error, 1)
			go func() {
				childDone <- pool.AddTransaction(t.Context(), uint(conway.EraIdConway), child)
			}()
			require.NoError(
				t,
				testutil.RequireReceive(t, childDone, 5*time.Second,
					"a delayed observation blocked another admission"),
			)
			require.NoError(
				t,
				pool.AddTransaction(
					t.Context(),
					uint(conway.EraIdConway),
					parent,
				),
			)
			require.Len(
				t,
				recordedMutations(recorder),
				1,
				"duplicate admission mutated occupancy",
			)
			pool.RemoveTxsByHash([]string{parentHash})
			pool.Lock()
			pool.txByHash[childHash].LastSeen = time.Now().
				Add(-2 * pool.transactionTTL)
			pool.Unlock()
			pool.removeExpiredTransactions(t.Context())
			require.Empty(t, pool.Transactions())
			unblock()
			require.NoError(
				t,
				testutil.RequireReceive(t, parentDone, 5*time.Second,
					"the first admission did not drain"),
			)
			require.NoError(t, pool.Stop(t.Context()))
			spans := recordedMutations(recorder)
			slices.SortFunc(spans, func(a, b sdktrace.ReadOnlySpan) int {
				x, err := strconv.ParseUint(
					mutationAttribute(
						t,
						a,
						"mempool.mutation.sequence",
					).AsString(),
					10,
					64,
				)
				require.NoError(t, err)
				y, err := strconv.ParseUint(
					mutationAttribute(
						t,
						b,
						"mempool.mutation.sequence",
					).AsString(),
					10,
					64,
				)
				require.NoError(t, err)
				if x < y {
					return -1
				}
				if x > y {
					return 1
				}
				return 0
			})
			require.Len(t, spans, 5)
			for i, want := range []struct {
				cause string
				count int
				bytes int
				ids   []string
			}{
				{"admitted", 1, len(parent), []string{parentHash}},
				{"admitted", 2, len(parent) + len(child), []string{childHash}},
				{"included", 1, len(child), []string{parentHash}},
				{"expired", 0, 0, []string{childHash}},
				{"reset", 0, 0, []string{}},
			} {
				span := spans[i]
				require.Equal(
					t,
					strconv.Itoa(i+1),
					mutationAttribute(
						t,
						span,
						"mempool.mutation.sequence",
					).AsString(),
				)
				require.Equal(
					t,
					want.cause,
					mutationAttribute(
						t,
						span,
						"mempool.mutation.cause",
					).AsString(),
				)
				require.EqualValues(
					t,
					want.count,
					mutationAttribute(t, span, "mempool.count").AsInt64(),
				)
				require.EqualValues(
					t,
					want.bytes,
					mutationAttribute(
						t,
						span,
						"mempool.transaction_cbor_bytes",
					).AsInt64(),
				)
				require.Equal(
					t,
					want.ids,
					mutationAttribute(
						t,
						span,
						"mempool.mutation.tx_ids",
					).AsStringSlice(),
				)
				require.Equal(t, span.StartTime(), span.EndTime())
			}
			require.Greater(
				t,
				mutationAttribute(
					t,
					spans[0],
					"mempool.retained_bytes",
				).AsInt64(),
				int64(len(parent)),
			)
		})
	}
}
