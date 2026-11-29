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
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func BenchmarkAdmissionObservationOverhead(b *testing.B) {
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
			validator := &fifoRevalidationBenchmarkValidator{
				started: make(chan struct{}),
			}
			pool, _ := newFIFORevalidationBenchmarkPool(b, validator)
			generator := &fifoRevalidationTxGenerator{chainGap: 10}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tx := generator.next(b)
				if err := pool.AddTransaction(context.Background(), uint(conway.EraIdConway), tx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func admissionSpans(
	spans []sdktrace.ReadOnlySpan,
	name string,
) []sdktrace.ReadOnlySpan {
	var ret []sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.Name() == name {
			ret = append(ret, span)
		}
	}
	return ret
}

func TestNativeAdmissionAccountsActualPoolEffects(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	// Not parallel: uses the process-wide tracer provider and native mode.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	pool := newIndexTestPool(t, newMockValidator(), false, nil)
	parent, _, hash, _ := getDependentTestTxBytes(t)
	group := tracing.BeginAdmissionGroup(
		"tx-submission",
		"test-peer",
		42,
		51,
		[]string{hash, hash, "", hash, "cancelled-before-start"},
	)
	defer group.Finish()
	for range 2 {
		ctx, submission := group.Submission(t.Context(), hash)
		require.NoError(
			t,
			pool.AddTransaction(ctx, uint(conway.EraIdConway), parent),
		)
		submission.Finish("")
	}
	ctx, submission := group.Submission(t.Context(), "")
	require.Error(
		t,
		pool.AddTransaction(ctx, uint(conway.EraIdConway), []byte{0xff}),
	)
	submission.Finish("")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ctx, submission = group.Submission(ctx, hash)
	require.ErrorIs(
		t,
		pool.AddTransaction(ctx, uint(conway.EraIdConway), parent),
		context.Canceled,
	)
	submission.Finish("")
	group.Finish()
	groups := admissionSpans(recorder.Ended(), "tx.admission.group")
	require.Len(t, groups, 1)
	for key, want := range map[string]int64{"size": 5, "completed": 5, "calls": 4, "admitted": 1, "duplicate": 1, "invalid": 1, "cancelled": 2, "unclassified": 0} {
		require.Equal(
			t,
			want,
			mutationAttribute(t, groups[0], "admission.group."+key).AsInt64(),
			key,
		)
	}
	submissions := admissionSpans(recorder.Ended(), "tx.admission.submission")
	require.Len(t, submissions, 5)
	for i, want := range []string{"admitted", "duplicate", "invalid", "cancelled", "cancelled"} {
		require.Equal(
			t,
			want,
			mutationAttribute(
				t,
				submissions[i],
				"admission.outcome",
			).AsString(),
		)
		require.Equal(
			t,
			"42",
			mutationAttribute(t, submissions[i], "protocol.session").AsString(),
		)
		require.Equal(
			t,
			"51",
			mutationAttribute(t, submissions[i], "tx.reply_group").AsString(),
		)
		if i > 0 {
			require.NotEqual(
				t,
				mutationAttribute(t, submissions[i-1], "admission.submission"),
				mutationAttribute(t, submissions[i], "admission.submission"),
			)
		}
	}
	attempts := admissionSpans(recorder.Ended(), "tx.admission.attempt")
	require.Len(t, attempts, 4)
	mutations := admissionSpans(recorder.Ended(), "mempool.mutation")
	require.Len(
		t,
		mutations,
		1,
		"duplicate and rejected calls must not create insertion mutations",
	)
	for _, key := range []string{"mempool.id", "mempool.mutation.sequence"} {
		require.Equal(
			t,
			mutationAttribute(t, mutations[0], key),
			mutationAttribute(t, attempts[0], key),
		)
	}
}

func TestNativeAdmissionRetryKeepsOriginalInsertion(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	validator := newMockValidator()
	pool := newIndexTestPool(t, validator, false, nil)
	parent, _, hash, _ := getDependentTestTxBytes(t)
	group := tracing.BeginAdmissionGroup(
		"tx-submission",
		"test-peer",
		42,
		51,
		[]string{hash, hash},
	)
	ctx, submission := group.Submission(t.Context(), hash)
	pool.capacity.Store(1)
	require.Error(t, pool.AddTransaction(ctx, uint(conway.EraIdConway), parent))
	pool.capacity.Store(1 << 20)
	require.NoError(
		t,
		pool.AddTransaction(ctx, uint(conway.EraIdConway), parent),
	)
	require.NoError(
		t,
		pool.AddTransaction(ctx, uint(conway.EraIdConway), parent),
	)
	submission.Finish("")
	// A live submission abandoned between retry bursts still terminates.
	_, _ = group.Submission(t.Context(), hash)
	group.Finish()
	submissions := admissionSpans(recorder.Ended(), "tx.admission.submission")
	require.Len(t, submissions, 2)
	require.Equal(
		t,
		"admitted",
		mutationAttribute(t, submissions[0], "admission.outcome").AsString(),
	)
	require.EqualValues(
		t,
		2,
		mutationAttribute(t, submissions[0], "admission.retries").AsInt64(),
	)
	require.Equal(
		t,
		"cancelled",
		mutationAttribute(t, submissions[1], "admission.outcome").AsString(),
	)
	attempts := admissionSpans(recorder.Ended(), "tx.admission.attempt")
	for i, want := range []string{"capacity", "admitted", "duplicate"} {
		require.Equal(
			t,
			want,
			mutationAttribute(t, attempts[i], "admission.outcome").AsString(),
		)
	}
	groups := admissionSpans(recorder.Ended(), "tx.admission.group")
	require.Len(t, groups, 1)
	for key, want := range map[string]int64{"admitted": 1, "duplicate": 0, "terminal.duplicate": 1, "terminal.cancelled": 1} {
		require.Equal(t, want, mutationAttribute(t, groups[0], "admission.group."+key).AsInt64(), key)
	}
}

func TestNativeDuplicateDoesNotIdentifyAnotherInsertion(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	pool := newIndexTestPool(t, newMockValidator(), false, nil)
	parent, child, parentHash, childHash := getDependentTestTxBytes(t)
	group := tracing.BeginAdmissionGroup("tx-submission", "test-peer", 42, 51,
		[]string{parentHash, childHash, parentHash})
	defer group.Finish()
	for i, tx := range [][]byte{parent, child, parent} {
		hash := parentHash
		if i == 1 {
			hash = childHash
		}
		ctx, submission := group.Submission(t.Context(), hash)
		require.NoError(
			t,
			pool.AddTransaction(ctx, uint(conway.EraIdConway), tx),
		)
		submission.Finish("")
	}
	group.Finish()
	attempts := admissionSpans(recorder.Ended(), "tx.admission.attempt")
	mutations := admissionSpans(recorder.Ended(), "mempool.mutation")
	require.Len(t, attempts, 3)
	require.Len(t, mutations, 2)
	for i := range 2 {
		require.Equal(
			t,
			mutationAttribute(t, mutations[i], "mempool.mutation.sequence"),
			mutationAttribute(t, attempts[i], "mempool.mutation.sequence"),
		)
	}
	require.Equal(
		t,
		"duplicate",
		mutationAttribute(t, attempts[2], "admission.outcome").AsString(),
	)
	for _, attr := range attempts[2].Attributes() {
		require.NotEqual(
			t,
			"mempool.mutation.sequence",
			string(attr.Key),
			"a duplicate has no mutation and must not identify another transaction's insertion",
		)
	}
}

func TestNativeAdmissionSeparatesFailures(t *testing.T) {
	// Not t.Parallel: replaces process-global tracing state.
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	for _, tc := range []struct {
		name    string
		err     error
		outcome string
	}{
		{"unclassified_validator", errors.New("validator supplied no semantic verdict"), "unclassified"},
		{"already_applied", ErrTransactionAlreadyApplied, "already_applied"},
		{"resolver_failure", ErrInputResolution, "infrastructure"},
		{"moved_snapshot", ErrPendingStateMoved, "transient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := testutil.RecordSpans(t)
			validator := newMockValidator()
			pool := newIndexTestPool(t, validator, false, nil)
			parent, _, hash, _ := getDependentTestTxBytes(t)
			validator.errorsByHash[hash] = tc.err
			require.ErrorIs(
				t,
				pool.AddTransaction(
					t.Context(),
					uint(conway.EraIdConway),
					parent,
				),
				tc.err,
			)
			attempts := admissionSpans(recorder.Ended(), "tx.admission.attempt")
			require.Len(t, attempts, 1)
			require.Equal(
				t,
				tc.outcome,
				mutationAttribute(
					t,
					attempts[0],
					"admission.outcome",
				).AsString(),
			)
			for _, mutation := range admissionSpans(recorder.Ended(), "mempool.mutation") {
				require.NotEqual(
					t,
					"admitted",
					mutationAttribute(
						t,
						mutation,
						"mempool.mutation.cause",
					).AsString(),
					"reconciliation may rebuild, but cannot insert the rejected transaction",
				)
				require.Zero(
					t,
					mutationAttribute(t, mutation, "mempool.count").AsInt64(),
				)
				require.Zero(
					t,
					mutationAttribute(
						t,
						mutation,
						"mempool.transaction_cbor_bytes",
					).AsInt64(),
				)
			}
		})
	}
}
