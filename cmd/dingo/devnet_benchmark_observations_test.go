//go:build linux && devnet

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

package main

import (
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/stretchr/testify/require"
)

func TestLiveReferenceSnapshotPolicyUsesNativeConfiguration(t *testing.T) {
	t.Parallel()
	policy := liveReferenceSnapshotPolicy{
		IntervalSlots:    10,
		OffsetSlots:      2,
		Keep:             3,
		RateLimitSeconds: 4,
		MinDelaySeconds:  5,
		MaxDelaySeconds:  6,
	}
	config, err := policy.configuration()
	require.NoError(t, err)
	require.Equal(
		t,
		map[string]any{
			"SnapshotInterval":   uint64(10),
			"SlotOffset":         uint64(2),
			"NumOfDiskSnapshots": uint64(3),
			"RateLimit":          uint32(4),
			"MinDelay":           uint32(5),
			"MaxDelay":           uint32(6),
		},
		config,
	)
	for _, change := range []func(*liveReferenceSnapshotPolicy){
		func(p *liveReferenceSnapshotPolicy) { p.IntervalSlots = 0 },
		func(p *liveReferenceSnapshotPolicy) { p.Keep = 0 },
		func(p *liveReferenceSnapshotPolicy) { p.MinDelaySeconds = 7 },
	} {
		p := policy
		change(&p)
		config, err = p.configuration()
		require.Error(t, err)
		require.Nil(t, config)
	}
}

func TestLiveActionsConfigureOwnedLocalRuntimeAPIs(t *testing.T) {
	t.Parallel()
	actions := []devnet.NetworkAction{
		{
			ID:                "take",
			Node:              "dingo",
			Kind:              "snapshot",
			BarkURL:           "http://127.0.0.1:5199",
			SnapshotDirectory: "/trial/run/snapshots",
		},
		{
			ID:      "restart",
			Node:    "dingo",
			Kind:    "restart",
			BarkURL: "http://127.0.0.1:5199",
		},
		{
			ID:           "restore",
			Node:         "dingo",
			Kind:         "restore",
			BarkURL:      "http://127.0.0.1:5199",
			SnapshotFrom: "take",
		},
	}
	config := map[string]any{}
	require.NoError(t, configureLiveActions(actions, "/trial/run", config))
	require.Equal(t, "127.0.0.1", config["barkHost"])
	require.Equal(t, uint64(5199), config["barkPort"])
	require.Equal(t, true, config["barkLifecycleEnabled"])
	require.Equal(
		t,
		map[string]any{"snapshotDir": "/trial/run/snapshots"},
		config["databaseLifecycle"],
	)
	for _, change := range []func([]devnet.NetworkAction){
		func(a []devnet.NetworkAction) { a[0].BarkURL = "http://192.0.2.1:5199" },
		func(a []devnet.NetworkAction) { a[0].BarkURL = "http://localhost:5199" },
		func(a []devnet.NetworkAction) { a[0].BarkURL = "https://127.0.0.1:5199" },
		func(a []devnet.NetworkAction) { a[0].BarkURL = "http://127.0.0.1:0" },
		func(a []devnet.NetworkAction) { a[0].BarkURL = "http://u@127.0.0.1:5199" },
		func(a []devnet.NetworkAction) { a[0].SnapshotDirectory = "/outside" },
		func(a []devnet.NetworkAction) { a[1].BarkURL = "http://127.0.0.1:5198" },
		func(a []devnet.NetworkAction) { a[0].Node = "reference" },
		func(a []devnet.NetworkAction) { a[0].Kind = "unknown" },
	} {
		copy := append([]devnet.NetworkAction(nil), actions...)
		change(copy)
		require.Error(
			t,
			configureLiveActions(copy, "/trial/run", map[string]any{}),
		)
	}
}

func TestLiveValueWorkloadPreservesExplicitFeeAndExactPerNodeOutcomes(
	t *testing.T,
) {
	t.Parallel()
	p := liveDevnetBenchmark{TransactionCount: 3}
	fee, outcomes, err := p.valueWorkloadParameters()
	require.NoError(t, err)
	require.EqualValues(t, 2000000, fee)
	require.Equal(
		t,
		devnet.OutcomeExpectation{Confirmed: 3, ConfirmedValid: 3},
		outcomes["dingo"],
	)
	p.TransactionFeeLovelace = new(uint64(0))
	p.ExpectedOutcomes = map[string]devnet.OutcomeExpectation{
		"dingo":     {Outstanding: 3},
		"reference": {Rejected: 3},
	}
	fee, outcomes, err = p.valueWorkloadParameters()
	require.NoError(t, err)
	require.Zero(t, fee)
	require.EqualValues(t, 3, outcomes["reference"].Rejected)
	require.EqualValues(t, 3, outcomes["dingo"].Outstanding)
	for _, bad := range []map[string]devnet.OutcomeExpectation{
		{}, {"dingo": {Outstanding: 3}},
		{"dingo": {Outstanding: 3}, "other": {Rejected: 3}},
		{"dingo": {Outstanding: 3}, "reference": {Rejected: 2}},
		{"dingo": {Outstanding: 3}, "reference": {Confirmed: 1, ConfirmedValid: 2, Rejected: 2}},
		{"dingo": {Outstanding: 3}, "reference": {Rejected: ^uint64(0), Outstanding: 4}},
	} {
		p.ExpectedOutcomes = bad
		_, _, err = p.valueWorkloadParameters()
		require.Error(t, err)
	}
}

func TestLiveProducerConfigurationUsesIndependentPools(t *testing.T) {
	t.Parallel()
	cases := map[string]liveProducerProfile{
		"dingo":     {Pools: 1, DingoPool: "pool1"},
		"reference": {Pools: 1, ReferencePool: "pool1"},
		"both":      {Pools: 2, DingoPool: "pool1", ReferencePool: "pool2"},
	}
	for selection, want := range cases {
		got, err := liveProducerConfiguration(selection)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	for _, bad := range []string{"", "all", "Dingo"} {
		_, err := liveProducerConfiguration(bad)
		require.Error(t, err)
	}
}

func TestLiveDingoObservationBaselineRequiresIndependentConfirmedOutcomes(
	t *testing.T,
) {
	t.Parallel()
	p := liveDevnetBenchmark{TransactionCount: 3}
	_, outcomes, err := p.valueWorkloadParameters()
	require.NoError(t, err)
	enabled, err := p.dingoNativeObservation(outcomes)
	require.NoError(t, err)
	require.True(t, enabled)
	p.DingoNativeObservation = new(bool(true))
	enabled, err = p.dingoNativeObservation(outcomes)
	require.NoError(t, err)
	require.True(t, enabled)
	p.DingoNativeObservation = new(bool(false))
	enabled, err = p.dingoNativeObservation(outcomes)
	require.NoError(t, err)
	require.False(t, enabled)
	for _, bad := range []map[string]devnet.OutcomeExpectation{
		{}, {"dingo": {Confirmed: 3, ConfirmedValid: 3}},
		{"dingo": {Confirmed: 2, ConfirmedValid: 2, Rejected: 1}, "reference": {Confirmed: 3, ConfirmedValid: 3}},
		{"dingo": {Confirmed: 3, ConfirmedValid: 3}, "reference": {Confirmed: 2, ConfirmedValid: 2, Outstanding: 1}},
		{"dingo": {Confirmed: 3, ConfirmedValid: 2}, "reference": {Confirmed: 3, ConfirmedValid: 3}},
	} {
		_, err = p.dingoNativeObservation(bad)
		require.Error(t, err)
	}
	p.Actions = []devnet.NetworkAction{
		{ID: "restart", Kind: "restart", Node: "dingo"},
	}
	_, err = p.dingoNativeObservation(outcomes)
	require.Error(t, err)
}

func TestLivePeerTopologyAllowsTransactionPullInBothDirections(t *testing.T) {
	t.Parallel()
	for _, port := range []int{5101, 5102} {
		topology := livePeerTopology(port)
		require.Equal(t, -1, topology["useLedgerAfterSlot"])
		require.Empty(t, topology["publicRoots"])
		roots := topology["localRoots"].([]map[string]any)
		require.Len(t, roots, 1)
		require.Equal(t, 1, roots[0]["valency"])
		require.Equal(t, true, roots[0]["trustable"])
		require.Equal(t, false, roots[0]["advertise"])
		require.Equal(
			t,
			[]map[string]any{{"address": "127.0.0.1", "port": port}},
			roots[0]["accessPoints"],
		)
	}
}
