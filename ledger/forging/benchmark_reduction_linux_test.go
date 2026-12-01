//go:build linux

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
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/benchci"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Serial: the production forger uses process-wide tracing configuration.
func TestBenchmarkReducesProductionForgerOutcomes(t *testing.T) {
	for _, name := range []string{"adopted", "not_leader", "checker_panic", "refused", "validation_error", "default_builder", "signed_not_adopted"} {
		t.Run(name, func(t *testing.T) {
			finish := captureBenchmarkForge(t)
			number := uint64(2)
			if name == "signed_not_adopted" {
				number = altTestRivalBlockNumber
			}
			raw := testutil.BuildDecodableConwayBlockBytes(t, 10, number)
			block, err := gledger.NewBlockFromCbor(gledger.BlockTypeConway, raw)
			require.NoError(t, err)
			var logs bytes.Buffer
			clock := newTimingClock()
			validator := &forgerTestValidator{}
			var builder BlockBuilder = &forgerTestBuilder{block: block, cbor: raw}
			if name == "default_builder" {
				builder = newBlockContextTestBuilder(
					t,
					ochainsync.Tip{Point: ocommon.NewPoint(9, testHash32(0xaa)), BlockNumber: 1},
				)
			}
			f := newTimingForger(t, &logs, clock, builder, &forgerTestBroadcaster{}, validator)
			expected := name
			switch name {
			case "not_leader":
				f.leaderChecker = &forgerNotLeader{}
			case "checker_panic":
				f.leaderChecker = &forgerTestPanicOnceLeader{}
			case "refused":
				clock.chainTipSlot = 11
			case "validation_error":
				validator.err = errors.New("invalid candidate")
				expected = "error"
			case "default_builder":
				expected = "adopted"
			case "signed_not_adopted":
				clock.chainTipSlot = 10
				f.chainContext = newAltTestChainContext(10)
				f.siblingAdopter = &forgerTestSiblingAdopter{adopted: false}
				f.fenceStore = &fenceTestStore{}
			}
			err = f.checkAndForgeProduction(t.Context())
			if name == "validation_error" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			result := finish()
			require.Len(t, result.Attempts, 1)
			a := result.Attempts[0]
			require.Equal(t, expected, a.Outcome)
			require.Equal(t, map[string]uint64{expected: 1}, result.Outcomes)
			if name == "adopted" || name == "validation_error" || name == "default_builder" ||
				name == "signed_not_adopted" {
				require.Len(t, a.Candidates, 1)
				require.Equal(t, name == "default_builder", a.Candidates[0].SigningKnown)
				if name != "default_builder" {
					require.Equal(t, block.Hash().String(), a.Candidates[0].Hash)
				}
				if name == "validation_error" || name == "signed_not_adopted" {
					require.Nil(t, a.SelfAdoption)
				} else {
					require.NotNil(t, a.SelfAdoption)
				}
			} else {
				require.Empty(t, a.Candidates)
			}
			for _, p := range a.Phases {
				require.NotNil(t, p.DurationNS)
				require.Empty(t, p.Unavailable)
			}
		})
	}
}

func captureBenchmarkForge(t *testing.T) func() *benchci.NativeForgeAnalysis {
	t.Helper()
	previous := otel.GetTracerProvider()
	var output bytes.Buffer
	exporter, err := stdouttrace.New(stdouttrace.WithWriter(&output), stdouttrace.WithPrettyPrint())
	require.NoError(t, err)
	completion := tracing.NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(completion))
	otel.SetTracerProvider(provider)
	t.Cleanup(
		func() { otel.SetTracerProvider(previous); _ = provider.Shutdown(context.Background()) },
	)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	return func() *benchci.NativeForgeAnalysis {
		for _, name := range []string{"blockfetch.transport.finalize", "blockfetch.receive.finalize"} {
			_, span := provider.Tracer(tracing.Name).
				Start(t.Context(), name, trace.WithAttributes(attribute.Bool("observation.complete", true), attribute.Int("transport.records", 0), attribute.Int("receive.records", 0)))
			span.End()
		}
		require.NoError(t, completion.Finalize(t.Context(), provider))
		var cap experiment.NativeCapture
		var reducer benchci.NativeForgeReducer
		require.NoError(
			t,
			experiment.CaptureStream(
				&output,
				io.Discard,
				experiment.NewJournal(io.Discard),
				"node.stdout",
				1,
				func(row experiment.JSONRecord) error {
					if err := cap.Observe(row.Raw); err != nil {
						return err
					}
					observations, err := experiment.NativeObservations(row.Raw)
					if err != nil {
						return err
					}
					for _, o := range observations {
						if err := reducer.Observe(o); err != nil {
							return err
						}
					}
					return nil
				},
			),
		)
		require.NoError(t, cap.Verify())
		result, err := reducer.Finish()
		require.NoError(t, err)
		return result
	}
}

func TestBenchmarkReducesProductionPrecomputation(t *testing.T) {
	finish := captureBenchmarkForge(t)
	done := make(chan struct{}, 1)
	worker := newLeiosPrebuildWorker(
		t.Context(),
		func(ctx context.Context, request leiosPrebuildRequest) (*preparedLeiosEndorserBlock, error) {
			end := beginForgePhase(ctx, "block.forge.leios.select")
			end()
			return testLeiosPrebuildResult(request), nil
		},
		func(string, time.Duration, error) { done <- struct{}{} },
	)
	t.Cleanup(worker.stop)
	request := testLeiosPrebuildRequest(10, 1)
	request.parent = testHash32(0xaa)
	worker.request(request)
	testutil.RequireReceive(t, done, testutil.AsyncWait, "precompute completion")
	worker.stop()
	result := finish()
	require.Empty(t, result.Attempts)
	require.Len(t, result.Precomputations, 1)
	require.Equal(t, "ready", result.Precomputations[0].Outcome)
	require.Len(t, result.Precomputations[0].Phases, 1)
	require.NotNil(t, result.Precomputations[0].Phases[0].DurationNS)
}
