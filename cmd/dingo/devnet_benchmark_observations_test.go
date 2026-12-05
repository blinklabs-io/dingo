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
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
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
	require.NoError(t, configureLiveActions(actions, "dingo", "/trial/run", config))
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
		func(a []devnet.NetworkAction) { a[0].Kind = "unknown" },
	} {
		copy := append([]devnet.NetworkAction(nil), actions...)
		change(copy)
		require.Error(
			t,
			configureLiveActions(copy, "dingo", "/trial/run", map[string]any{}),
		)
	}
}

func TestLiveValueWorkloadPreservesExplicitFeeAndExactPerNodeOutcomes(
	t *testing.T,
) {
	t.Parallel()
	p := liveDevnetBenchmark{
		TransactionCount:      3,
		TransactionsPerSecond: 2.5,
		MinimumUTxOLovelace:   1000000,
	}
	names := []string{"dingo", "reference"}
	workload, outcomes, err := p.valueWorkloadParameters(names)
	require.NoError(t, err)
	require.EqualValues(t, 2000000, workload.FeeLovelace)
	require.EqualValues(t, 1000000, workload.MinimumUTxOLovelace)
	require.EqualValues(t, 1, workload.InputsPerTx)
	require.EqualValues(t, 1, workload.OutputsPerTx)
	require.Zero(t, workload.AddTxSize)
	require.EqualValues(t, 1000000, workload.TTL)
	require.Zero(t, workload.InitCooldownSeconds)
	require.EqualValues(t, 3, workload.RequiredFundingOutputs)
	require.EqualValues(t, 3, workload.InitialFundingOutputs)
	require.Equal(
		t,
		devnet.OutcomeExpectation{Confirmed: 3, ConfirmedValid: 3},
		outcomes["dingo"],
	)
	p.TransactionFeeLovelace = new(uint64(0))
	p.InputsPerTx = new(uint64(2))
	p.OutputsPerTx = new(uint64(3))
	p.AddTxSize = new(uint64(64))
	p.TransactionTTL = new(uint64(88))
	p.InitCooldownSeconds = new(float64(1.25))
	p.ExpectedOutcomes = map[string]devnet.OutcomeExpectation{
		"dingo":     {Outstanding: 3},
		"reference": {Rejected: 3},
	}
	workload, outcomes, err = p.valueWorkloadParameters(names)
	require.NoError(t, err)
	require.Zero(t, workload.FeeLovelace)
	require.EqualValues(t, 2, workload.InputsPerTx)
	require.EqualValues(t, 3, workload.OutputsPerTx)
	require.EqualValues(t, 64, workload.AddTxSize)
	require.EqualValues(t, 88, workload.TTL)
	require.Equal(t, 1.25, workload.InitCooldownSeconds)
	require.EqualValues(t, 6, workload.RequiredFundingOutputs)
	require.EqualValues(t, 6, workload.InitialFundingOutputs)
	require.EqualValues(t, 3, outcomes["reference"].Rejected)
	require.EqualValues(t, 3, outcomes["dingo"].Outstanding)
	for _, bad := range []map[string]devnet.OutcomeExpectation{
		{},
		{"dingo": {Outstanding: 3}},
		{"dingo": {Outstanding: 3}, "other": {Rejected: 3}},
		{"dingo": {Outstanding: 3}, "reference": {Rejected: 2}},
		{"dingo": {Outstanding: 3}, "reference": {Confirmed: 1, ConfirmedValid: 2, Rejected: 2}},
		{"dingo": {Outstanding: 3}, "reference": {Rejected: ^uint64(0), Outstanding: 4}},
	} {
		p.ExpectedOutcomes = bad
		_, _, err = p.valueWorkloadParameters(names)
		require.Error(t, err)
	}
	p.ExpectedOutcomes = map[string]devnet.OutcomeExpectation{
		"dingo":     {Outstanding: 3},
		"reference": {Rejected: 3},
	}
	for _, change := range []func(*liveDevnetBenchmark){
		func(plan *liveDevnetBenchmark) { plan.InputsPerTx = new(uint64(0)) },
		func(plan *liveDevnetBenchmark) { plan.OutputsPerTx = new(uint64(0)) },
		func(plan *liveDevnetBenchmark) { plan.MinimumUTxOLovelace = 0 },
		func(plan *liveDevnetBenchmark) {
			plan.InputsPerTx = new(uint64(math.MaxInt64 + 1))
		},
		func(plan *liveDevnetBenchmark) {
			plan.AddTxSize = new(uint64(math.MaxInt64 + 1))
		},
		func(plan *liveDevnetBenchmark) {
			plan.InitCooldownSeconds = new(float64(-1))
		},
		func(plan *liveDevnetBenchmark) {
			plan.InitCooldownSeconds = new(float64(math.Inf(1)))
		},
	} {
		invalid := p
		change(&invalid)
		_, _, err = invalid.valueWorkloadParameters(names)
		require.Error(t, err)
	}
	depleting := p
	depleting.OutputsPerTx = new(uint64(1))
	workload, _, err = depleting.valueWorkloadParameters(names)
	require.NoError(t, err)
	require.EqualValues(
		t,
		6,
		workload.InitialFundingOutputs,
		"three transactions consume six independent inputs",
	)
	tooLarge := depleting
	tooLarge.TransactionCount = 31
	tooLarge.ExpectedOutcomes = map[string]devnet.OutcomeExpectation{
		"dingo":     {Outstanding: 31},
		"reference": {Rejected: 31},
	}
	workload, _, err = tooLarge.valueWorkloadParameters(names)
	require.NoError(t, err)
	require.EqualValues(t, 62, workload.RequiredFundingOutputs)
	require.EqualValues(
		t,
		90,
		workload.InitialFundingOutputs,
		"the upstream 30-output splitter rounds only the final population",
	)
}

func TestLiveBlockTargetUsesActualGeneratorOutcomePopulation(t *testing.T) {
	t.Parallel()
	target := uint64(8)
	p := liveDevnetBenchmark{
		TransactionCount:      3,
		TransactionsPerSecond: 2.5,
		MinimumUTxOLovelace:   1_000_000,
		Termination: &experiment.ChainTermination{
			BlockSynced: &target,
		},
	}
	names := []string{"dingo", "reference"}
	_, outcomes, err := p.valueWorkloadParameters(names)
	require.NoError(t, err)
	require.Equal(t, map[string]devnet.OutcomeExpectation{
		"dingo": {
			Population: devnet.OutcomePopulationActualGeneratorOffers,
		},
		"reference": {
			Population: devnet.OutcomePopulationActualGeneratorOffers,
		},
	}, outcomes)

	p.ExpectedOutcomes = map[string]devnet.OutcomeExpectation{
		"dingo":     {Confirmed: 3, ConfirmedValid: 3},
		"reference": {Confirmed: 3, ConfirmedValid: 3},
	}
	_, _, err = p.valueWorkloadParameters(names)
	require.ErrorContains(t, err, "cannot declare static outcome counts")
}

func TestLiveGeneratorScriptPreservesResolvedValueWorkload(t *testing.T) {
	t.Parallel()
	workload := experiment.ValueWorkloadEvidence{
		TransactionsPerSecond:  2.5,
		TransactionCount:       31,
		InputsPerTx:            2,
		OutputsPerTx:           3,
		FeeLovelace:            9,
		MinimumUTxOLovelace:    1000000,
		AddTxSize:              64,
		TTL:                    88,
		InitCooldownSeconds:    1.25,
		RequiredFundingOutputs: 62,
		InitialFundingOutputs:  90,
		FundingInput:           "abc#0",
		FundingLovelace:        "200000000",
		FundingWallet:          "funds",
		BenchmarkWallet:        "benchmark-inputs",
		DestinationWallet:      "done",
	}
	target := liveBenchmarkNode{
		Name:           "dingo",
		Implementation: "dingo",
		Role:           "producer",
		Port:           5101,
		Eligible:       true,
	}
	script, err := liveGeneratorScript(
		target,
		[]liveBenchmarkNode{target},
		"/trial/run",
		"/trial/cardano",
		workload.FundingInput,
		json.Number(workload.FundingLovelace),
		workload,
	)
	require.NoError(t, err)
	raw, err := json.Marshal(script)
	workload.GeneratorScriptSHA256 = fmt.Sprintf(
		"%x",
		sha256.Sum256(raw),
	)
	require.NoError(
		t,
		experiment.VerifyValueWorkloadScript(raw, workload),
	)
	var markerIndex, finalDelayIndex, benchmarkIndex = -1, -1, -1
	for index, command := range script {
		action := command.(map[string]any)
		if action["LogMsg"] == experiment.ValueWorkloadSetupCompleteMessage {
			require.Equal(t, -1, markerIndex)
			markerIndex = index
		}
		if _, ok := action["Delay"]; ok {
			finalDelayIndex = index
		}
		if submit, ok := action["Submit"].([]any); ok {
			mode, isMap := submit[1].(map[string]any)
			if _, ok = mode["Benchmark"]; isMap && ok {
				benchmarkIndex = index
			}
		}
	}
	require.Equal(t, finalDelayIndex+1, markerIndex)
	require.Less(t, markerIndex, benchmarkIndex)
	withoutMarker := slices.Clone(script)
	withoutMarker = append(
		withoutMarker[:markerIndex],
		withoutMarker[markerIndex+1:]...,
	)
	withoutMarkerRaw, err := json.Marshal(withoutMarker)
	require.NoError(t, err)
	withoutMarkerWorkload := workload
	withoutMarkerWorkload.GeneratorScriptSHA256 = fmt.Sprintf(
		"%x",
		sha256.Sum256(withoutMarkerRaw),
	)
	require.ErrorContains(
		t,
		experiment.VerifyValueWorkloadScript(
			withoutMarkerRaw,
			withoutMarkerWorkload,
		),
		"setup-complete marker",
	)
	_, err = liveGeneratorScript(
		target,
		[]liveBenchmarkNode{target},
		"/trial/run",
		"/trial/cardano",
		workload.FundingInput,
		json.Number("135000485"),
		workload,
	)
	require.ErrorContains(t, err, "cannot cover")
}

func TestLiveIOGeneratorBindsEveryProducerInWorkbenchOrder(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{Topology: experiment.IOProfileTopology{
		Hosts: 3,
	}}
	target := liveBenchmarkNode{
		Name: "dingo", ProfileName: "node-0", Implementation: "dingo",
		Role: "producer", Port: 5101, Eligible: true,
	}
	nodes := liveBenchmarkNodes{
		target,
		{Name: "dingo-3", ProfileName: "node-2", Implementation: "dingo", Role: "producer", Port: 5103, Eligible: true},
		{Name: "reference-verifier", Implementation: "reference", Role: "relay", Port: 5104},
		{Name: "dingo-2", ProfileName: "node-1", Implementation: "dingo", Role: "producer", Port: 5102, Eligible: true},
	}
	destinations, err := nodes.generatorDestinations(profile, target)
	require.NoError(t, err)
	require.Len(t, destinations, 3)
	require.Equal(
		t,
		[]string{"dingo", "dingo-2", "dingo-3"},
		[]string{destinations[0].Name, destinations[1].Name, destinations[2].Name},
	)
	orderingNodes := liveBenchmarkNodes{target}
	for i := 10; i > 0; i-- {
		orderingNodes = append(orderingNodes, liveBenchmarkNode{
			Name: "dingo-" + strconv.Itoa(i+1), ProfileName: "node-" + strconv.Itoa(i),
			Implementation: "dingo", Role: "producer", Port: 5101 + i, Eligible: true,
		})
	}
	ordered, err := orderingNodes.generatorDestinations(
		&experiment.IOProfileResolution{Topology: experiment.IOProfileTopology{Hosts: 11}},
		target,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		[]string{"node-0", "node-1", "node-10", "node-2"},
		[]string{ordered[0].ProfileName, ordered[1].ProfileName, ordered[2].ProfileName, ordered[3].ProfileName},
		"Nix attribute order is lexical rather than numeric",
	)

	workload := experiment.ValueWorkloadEvidence{
		TransactionsPerSecond: 2.5, TransactionCount: 7,
		InputsPerTx: 1, OutputsPerTx: 1, FeeLovelace: 1,
		MinimumUTxOLovelace: 1, TTL: 1, RequiredFundingOutputs: 7,
		InitialFundingOutputs: 7, FundingWallet: "funds",
		BenchmarkWallet: "benchmark-inputs", DestinationWallet: "done",
	}
	script, err := liveGeneratorScript(
		target, destinations, "/trial/run", "/trial/cardano", "abc#0",
		json.Number("100"), workload,
	)
	require.NoError(t, err)
	raw, err := json.Marshal(script)
	require.NoError(t, err)
	require.Contains(
		t,
		string(raw),
		`"Benchmark":[[{"addr":"127.0.0.1","port":5101},{"addr":"127.0.0.1","port":5102},{"addr":"127.0.0.1","port":5103}],2.5,7]`,
		"one Benchmark action retains one total rate/count while listing every producer",
	)

	duplicate := append(liveBenchmarkNodes(nil), nodes...)
	duplicate[3].Port = duplicate[0].Port
	_, err = duplicate.generatorDestinations(profile, target)
	require.ErrorContains(t, err, "duplicate")
	missing := *profile
	missing.Topology.Hosts++
	_, err = nodes.generatorDestinations(&missing, target)
	require.ErrorContains(t, err, "cover every producer")
	_, err = nodes.generatorDestinations(profile, nodes[1])
	require.ErrorContains(t, err, "node-0 producer")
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

func TestLiveStakeDelegatorsResolveIndependentlyFromPools(t *testing.T) {
	t.Parallel()
	producer := liveProducerProfile{Pools: 2}
	p := liveDevnetBenchmark{
		Directory:   "/trial",
		StuffedUTxO: 11,
	}
	count, err := p.resolvedStakeDelegators(producer)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)

	p.StakeDelegators = new(uint64(7))
	count, err = p.resolvedStakeDelegators(producer)
	require.NoError(t, err)
	require.EqualValues(t, 7, count)
	args := referenceGenesisArguments(
		p,
		producer,
		time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		"/trial/shelley-spec.json",
		count,
	)
	flagValue := func(name string) string {
		t.Helper()
		for i := 0; i+1 < len(args); i++ {
			if args[i] == name {
				return args[i+1]
			}
		}
		require.FailNow(t, "missing reference genesis argument", name)
		return ""
	}
	require.Equal(t, "2", flagValue("--pools"))
	require.Equal(t, "7", flagValue("--stake-delegators"))
	require.Equal(t, "11", flagValue("--stuffed-utxo"))

	for _, value := range []uint64{0, math.MaxInt64 + 1} {
		p.StakeDelegators = &value
		_, err = p.resolvedStakeDelegators(producer)
		require.Error(t, err)
	}
	_, err = p.resolvedStakeDelegators(liveProducerProfile{})
	require.Error(t, err)
}

func TestLiveGenesisPopulationVerificationUsesMaterializedStake(t *testing.T) {
	t.Parallel()
	poolA, poolB := strings.Repeat("a", 56), strings.Repeat("b", 56)
	stakeA := strings.Repeat("1", 56)
	stakeB := strings.Repeat("2", 56)
	stakeC := strings.Repeat("3", 56)
	genesis := shelley.ShelleyGenesis{
		NetworkId: "Testnet",
		Staking: shelley.GenesisStaking{
			Pools: map[string]common.PoolRegistrationCertificate{
				poolA: {},
				poolB: {},
			},
			Stake: map[string]string{
				stakeA: poolA,
				stakeB: poolA,
				stakeC: poolB,
			},
		},
	}
	drepA := testCredential(t, strings.Repeat("d", 56))
	drepB := testCredential(t, strings.Repeat("e", 56))
	conwayGenesis := conway.ConwayGenesis{
		InitialDReps: conway.ConwayGenesisInitialDReps{
			drepA: {},
			drepB: {},
		},
		Delegs: conway.ConwayGenesisDelegs{
			testCredential(t, stakeA): testVoteDelegation(drepA),
			testCredential(t, stakeB): testVoteDelegation(drepB),
			testCredential(t, stakeC): testVoteDelegation(drepA),
		},
	}
	require.NoError(
		t,
		verifyLiveGenesisPopulations(genesis, conwayGenesis, 5, 2, 3, 1, 1, 2),
	)
	require.ErrorContains(
		t,
		verifyLiveGenesisPopulations(genesis, conwayGenesis, 5, 1, 3, 1, 1, 2),
		"materialized 2 pools",
	)
	require.ErrorContains(
		t,
		verifyLiveGenesisPopulations(genesis, conwayGenesis, 5, 2, 2, 2, 1, 2),
		"materialized 3 stake delegators",
	)

	genesis.Staking.Stake[stakeC] = strings.Repeat("c", 56)
	require.ErrorContains(
		t,
		verifyLiveGenesisPopulations(genesis, conwayGenesis, 5, 2, 3, 1, 1, 2),
		"unknown pool",
	)
}

func TestLiveGenesisPopulationVerificationFailsClosed(t *testing.T) {
	t.Parallel()
	pool := strings.Repeat("a", 56)
	stake := strings.Repeat("1", 56)
	drep := testCredential(t, strings.Repeat("d", 56))
	genesis := shelley.ShelleyGenesis{
		NetworkId: "Testnet",
		Staking: shelley.GenesisStaking{
			Pools: map[string]common.PoolRegistrationCertificate{pool: {}},
			Stake: map[string]string{stake: pool},
		},
	}
	valid := conway.ConwayGenesis{
		InitialDReps: conway.ConwayGenesisInitialDReps{drep: {}},
		Delegs: conway.ConwayGenesisDelegs{
			testCredential(t, stake): testVoteDelegation(drep),
		},
	}
	requireGenesisPopulationError(
		t,
		verifyLiveGenesisPopulations(genesis, valid, 2, 1, 1, 1, 1, 1),
		"materialized 2 UTxOs, want 3",
	)
	requireGenesisPopulationError(
		t,
		verifyLiveGenesisPopulations(genesis, valid, 3, 1, 1, 1, 1, 2),
		"materialized 1 DReps, want 2",
	)

	missing := valid
	missing.Delegs = conway.ConwayGenesisDelegs{}
	requireGenesisPopulationError(
		t,
		verifyLiveGenesisPopulations(genesis, missing, 3, 1, 1, 1, 1, 1),
		"materialized 0 DRep delegations, want 1",
	)

	unknownStake := valid
	unknownStake.Delegs = conway.ConwayGenesisDelegs{
		testCredential(t, strings.Repeat("2", 56)): testVoteDelegation(drep),
	}
	requireGenesisPopulationError(
		t,
		verifyLiveGenesisPopulations(genesis, unknownStake, 3, 1, 1, 1, 1, 1),
		"unknown stake credential",
	)

	unknownDRep := valid
	unknownDRep.Delegs = conway.ConwayGenesisDelegs{
		testCredential(t, stake): testVoteDelegation(
			testCredential(t, strings.Repeat("e", 56)),
		),
	}
	requireGenesisPopulationError(
		t,
		verifyLiveGenesisPopulations(genesis, unknownDRep, 3, 1, 1, 1, 1, 1),
		"unknown DRep",
	)

	noDReps := conway.ConwayGenesis{}
	require.NoError(
		t,
		verifyLiveGenesisPopulations(genesis, noDReps, 3, 1, 1, 1, 1, 0),
	)
}

func TestLiveGenesisEconomicsPinsEveryPoolBalance(t *testing.T) {
	t.Parallel()
	poolA := strings.Repeat("a", 56)
	poolB := strings.Repeat("b", 56)
	stakeA := bytes.Repeat([]byte{0x31}, common.AddressHashSize)
	stakeB := bytes.Repeat([]byte{0x32}, common.AddressHashSize)
	poolAddress := func(payment byte, stake []byte) string {
		t.Helper()
		address, err := common.NewAddressFromParts(
			common.AddressTypeKeyKey,
			common.AddressNetworkTestnet,
			bytes.Repeat([]byte{payment}, common.AddressHashSize),
			stake,
		)
		require.NoError(t, err)
		raw, err := address.Bytes()
		require.NoError(t, err)
		return hex.EncodeToString(raw)
	}
	fundsAddress := func(payment byte) string {
		t.Helper()
		address, err := common.NewAddressFromParts(
			common.AddressTypeKeyNone,
			common.AddressNetworkTestnet,
			bytes.Repeat([]byte{payment}, common.AddressHashSize),
			nil,
		)
		require.NoError(t, err)
		raw, err := address.Bytes()
		require.NoError(t, err)
		return hex.EncodeToString(raw)
	}
	addressA := poolAddress(0x21, stakeA)
	addressB := poolAddress(0x22, stakeB)
	genesis := shelley.ShelleyGenesis{
		MaxLovelaceSupply: 210,
		InitialFunds: map[string]uint64{
			addressA:           100,
			addressB:           100,
			fundsAddress(0x23): 10,
		},
		Staking: shelley.GenesisStaking{
			Pools: map[string]common.PoolRegistrationCertificate{
				poolA: {},
				poolB: {},
			},
			Stake: map[string]string{
				hex.EncodeToString(stakeA): poolA,
				hex.EncodeToString(stakeB): poolB,
			},
		},
	}
	want := experiment.IOProfileGenesis{
		PerPoolBalance:  100,
		DelegatedSupply: 200,
		FundsBalance:    10,
		TotalSupply:     210,
	}
	require.NoError(t, verifyLiveGenesisEconomics(genesis, want))

	genesis.InitialFunds[addressA] = 99
	genesis.InitialFunds[addressB] = 101
	require.ErrorContains(
		t,
		verifyLiveGenesisEconomics(genesis, want),
		"has balance",
	)
}

func requireGenesisPopulationError(t *testing.T, err error, contains string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), contains) {
		t.Fatalf(
			"expected genesis population error containing %q, got %v",
			contains,
			err,
		)
	}
}

func testCredential(t *testing.T, hash string) *common.Credential {
	t.Helper()
	var credential common.Credential
	require.NoError(
		t,
		json.Unmarshal([]byte(`"keyHash-`+hash+`"`), &credential),
	)
	return &credential
}

func testVoteDelegation(
	drep *common.Credential,
) conway.ConwayGenesisDelegatee {
	return conway.ConwayGenesisDelegatee{
		Type: conway.ConwayGenesisDelegateeTypeVote,
		DRep: common.Drep{
			Type:       common.DrepTypeAddrKeyHash,
			Credential: slices.Clone(drep.Credential[:]),
		},
	}
}

func TestLiveDingoObservationBaselineRequiresIndependentConfirmedOutcomes(
	t *testing.T,
) {
	t.Parallel()
	p := liveDevnetBenchmark{
		TransactionCount:    3,
		MinimumUTxOLovelace: 1000000,
	}
	names := []string{"dingo", "reference"}
	_, outcomes, err := p.valueWorkloadParameters(names)
	require.NoError(t, err)
	enabled, err := p.dingoNativeObservation(outcomes, names)
	require.NoError(t, err)
	require.True(t, enabled)
	p.DingoNativeObservation = new(bool(true))
	enabled, err = p.dingoNativeObservation(outcomes, names)
	require.NoError(t, err)
	require.True(t, enabled)
	p.DingoNativeObservation = new(bool(false))
	enabled, err = p.dingoNativeObservation(outcomes, names)
	require.NoError(t, err)
	require.False(t, enabled)
	for _, bad := range []map[string]devnet.OutcomeExpectation{
		{},
		{"dingo": {Confirmed: 3, ConfirmedValid: 3}},
		{"dingo": {Confirmed: 2, ConfirmedValid: 2, Rejected: 1}, "reference": {Confirmed: 3, ConfirmedValid: 3}},
		{"dingo": {Confirmed: 3, ConfirmedValid: 3}, "reference": {Confirmed: 2, ConfirmedValid: 2, Outstanding: 1}},
		{"dingo": {Confirmed: 3, ConfirmedValid: 2}, "reference": {Confirmed: 3, ConfirmedValid: 3}},
	} {
		_, err = p.dingoNativeObservation(bad, names)
		require.Error(t, err)
	}
	p.Actions = []devnet.NetworkAction{
		{ID: "restart", Kind: "restart", Node: "dingo"},
	}
	_, err = p.dingoNativeObservation(outcomes, names)
	require.Error(t, err)
}

func TestLivePeerTopologyAllowsTransactionPullInBothDirections(t *testing.T) {
	t.Parallel()
	for _, ports := range [][]int{{5101}, {5101, 5102, 5103}} {
		topology := livePeerTopology(ports...)
		require.Equal(t, -1, topology["useLedgerAfterSlot"])
		require.Empty(t, topology["publicRoots"])
		roots := topology["localRoots"].([]map[string]any)
		require.Len(t, roots, 1)
		require.Equal(t, len(ports), roots[0]["valency"])
		require.Equal(t, true, roots[0]["trustable"])
		require.Equal(t, false, roots[0]["advertise"])
		accessPoints := make([]map[string]any, 0, len(ports))
		for _, port := range ports {
			accessPoints = append(accessPoints, map[string]any{
				"address": "127.0.0.1", "port": port,
			})
		}
		require.Equal(t, accessPoints, roots[0]["accessPoints"])
	}
	projected := liveIOPeerTopology(5102, 5103)
	roots := projected["localRoots"].([]map[string]any)
	require.Equal(t, []map[string]any{
		{
			"accessPoints": []map[string]any{{"address": "127.0.0.1", "port": 5102}},
			"advertise":    false, "trustable": true, "valency": 1,
		},
		{
			"accessPoints": []map[string]any{{"address": "127.0.0.1", "port": 5103}},
			"advertise":    false, "trustable": true, "valency": 1,
		},
	}, roots)
}

func TestLiveMeasuredClusterDeclaresExactTopologyAndEligibility(t *testing.T) {
	t.Parallel()
	dingoProducer, err := liveProducerConfiguration("dingo")
	require.NoError(t, err)
	referenceProducer, err := liveProducerConfiguration("reference")
	require.NoError(t, err)
	bothProducers, err := liveProducerConfiguration("both")
	require.NoError(t, err)

	tests := []struct {
		name     string
		cluster  *liveMeasuredCluster
		producer liveProducerProfile
		want     liveBenchmarkNodes
	}{
		{
			name:     "default Dingo producer",
			producer: dingoProducer,
			want: liveBenchmarkNodes{
				{
					Name:           "dingo",
					Implementation: "dingo",
					Role:           "producer",
					Pools:          []string{"pool1"},
					Port:           5101,
					Eligible:       true,
				},
				{
					Name:           "reference",
					Implementation: "reference",
					Role:           "relay",
					Port:           5102,
					Eligible:       true,
				},
			},
		},
		{
			name:     "default reference producer",
			producer: referenceProducer,
			want: liveBenchmarkNodes{
				{
					Name:           "dingo",
					Implementation: "dingo",
					Role:           "relay",
					Port:           5101,
					Eligible:       true,
				},
				{
					Name:           "reference",
					Implementation: "reference",
					Role:           "producer",
					Pools:          []string{"pool1"},
					Port:           5102,
					Eligible:       true,
				},
			},
		},
		{
			name:     "default mixed",
			producer: bothProducers,
			want: liveBenchmarkNodes{
				{
					Name:           "dingo",
					Implementation: "dingo",
					Role:           "producer",
					Pools:          []string{"pool1"},
					Port:           5101,
					Eligible:       true,
				},
				{
					Name:           "reference",
					Implementation: "reference",
					Role:           "producer",
					Pools:          []string{"pool2"},
					Port:           5102,
					Eligible:       true,
				},
			},
		},
		{
			name:     "solo dingo with independent verifier",
			cluster:  &liveMeasuredCluster{Implementation: "dingo", Nodes: 1},
			producer: dingoProducer,
			want: liveBenchmarkNodes{
				{
					Name:           "dingo",
					Implementation: "dingo",
					Role:           "producer",
					Pools:          []string{"pool1"},
					Port:           5101,
					Eligible:       true,
				},
				{
					Name:           "reference-verifier",
					Implementation: "reference",
					Role:           "relay",
					Port:           5102,
				},
			},
		},
		{
			name:     "homogeneous dingo with independent verifier",
			cluster:  &liveMeasuredCluster{Implementation: "dingo", Nodes: 2},
			producer: dingoProducer,
			want: liveBenchmarkNodes{
				{
					Name:           "dingo",
					Implementation: "dingo",
					Role:           "producer",
					Pools:          []string{"pool1"},
					Port:           5101,
					Eligible:       true,
				},
				{
					Name:           "dingo-2",
					Implementation: "dingo",
					Role:           "relay",
					Port:           5102,
					Eligible:       true,
				},
				{
					Name:           "reference-verifier",
					Implementation: "reference",
					Role:           "relay",
					Port:           5103,
				},
			},
		},
		{
			name: "homogeneous reference",
			cluster: &liveMeasuredCluster{
				Implementation: "reference",
				Nodes:          2,
			},
			producer: referenceProducer,
			want: liveBenchmarkNodes{
				{
					Name:           "reference",
					Implementation: "reference",
					Role:           "producer",
					Pools:          []string{"pool1"},
					Port:           5101,
					Eligible:       true,
				},
				{
					Name:           "reference-2",
					Implementation: "reference",
					Role:           "relay",
					Port:           5102,
					Eligible:       true,
				},
			},
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := resolveLiveBenchmarkNodes(test.cluster, test.producer)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}

	for _, bad := range []struct {
		cluster  liveMeasuredCluster
		producer liveProducerProfile
	}{
		{cluster: liveMeasuredCluster{Implementation: "dingo"}, producer: dingoProducer},
		{cluster: liveMeasuredCluster{Implementation: "dingo", Nodes: 70000}, producer: dingoProducer},
		{cluster: liveMeasuredCluster{Implementation: "unknown", Nodes: 1}, producer: dingoProducer},
		{cluster: liveMeasuredCluster{Implementation: "dingo", Nodes: 1}, producer: referenceProducer},
		{cluster: liveMeasuredCluster{Implementation: "reference", Nodes: 1}, producer: bothProducers},
	} {
		_, err := resolveLiveBenchmarkNodes(&bad.cluster, bad.producer)
		require.Error(t, err)
	}

	dingoNodes, err := resolveLiveBenchmarkNodes(
		&liveMeasuredCluster{Implementation: "dingo", Nodes: 2},
		dingoProducer,
	)
	require.NoError(t, err)
	for _, name := range []string{"dingo", "dingo-2"} {
		target, err := dingoNodes.generatorTarget(name)
		require.NoError(t, err)
		require.Equal(t, name, target.Name)
	}
	for _, name := range []string{"reference-verifier", "missing"} {
		_, err := dingoNodes.generatorTarget(name)
		require.Error(t, err)
	}
}

func TestLiveVerifierStaysOutsideMeasuredPeerTopology(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		cluster  *liveMeasuredCluster
		producer liveProducerProfile
		want     map[string][]int
	}{
		{
			name:     "solo dingo",
			cluster:  &liveMeasuredCluster{Implementation: "dingo", Nodes: 1},
			producer: liveProducerProfile{Pools: 1, DingoPool: "pool1"},
			want: map[string][]int{
				"dingo":              {},
				"reference-verifier": {5101},
			},
		},
		{
			name:     "homogeneous dingo",
			cluster:  &liveMeasuredCluster{Implementation: "dingo", Nodes: 2},
			producer: liveProducerProfile{Pools: 1, DingoPool: "pool1"},
			want: map[string][]int{
				"dingo":              {5102},
				"dingo-2":            {5101},
				"reference-verifier": {5101},
			},
		},
		{
			name: "homogeneous reference",
			cluster: &liveMeasuredCluster{
				Implementation: "reference",
				Nodes:          2,
			},
			producer: liveProducerProfile{Pools: 1, ReferencePool: "pool1"},
			want: map[string][]int{
				"reference":   {5102},
				"reference-2": {5101},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			nodes, err := resolveLiveBenchmarkNodes(test.cluster, test.producer)
			require.NoError(t, err)
			for name, want := range test.want {
				require.Equal(t, want, nodes.peerPorts(name), name)
			}
		})
	}
}

func TestLiveWorkloadOutcomesCoverOnlyMeasuredNodes(t *testing.T) {
	t.Parallel()
	p := liveDevnetBenchmark{
		TransactionCount:    4,
		MinimumUTxOLovelace: 1000000,
	}
	names := []string{"dingo", "dingo-2"}
	_, outcomes, err := p.valueWorkloadParameters(names)
	require.NoError(t, err)
	require.Equal(t, map[string]devnet.OutcomeExpectation{
		"dingo":   {Confirmed: 4, ConfirmedValid: 4},
		"dingo-2": {Confirmed: 4, ConfirmedValid: 4},
	}, outcomes)
	require.NotContains(t, outcomes, "reference-verifier")
}
