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

package ledgerstate

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

var babbageFixtureKey = bytes.Repeat([]byte{0xb1}, 28)

// babbageTelescope wraps the current era's [bound, state] entry in a
// telescope of eraIndex past eras, in the nested or the flat encoding.
func babbageTelescope(eraIndex int, current any, nested bool) any {
	bound := []any{uint64(0), uint64(0), uint64(0)}
	if nested {
		node := any([]any{uint64(0), current})
		for range eraIndex {
			node = []any{uint64(1), []any{bound, bound}, node}
		}
		return node
	}
	flat := []any{current}
	for range eraIndex {
		flat = append([]any{[]any{bound, bound}}, flat...)
	}
	return flat
}

// babbageCertState is the Babbage CertState: [PState, DState], the pool state
// first, with one registered account.
func babbageCertState(t *testing.T) cbor.RawMessage {
	t.Helper()
	emptyMap := encodeCborMap(t)
	pState, err := cbor.Encode([]any{
		cbor.RawMessage(emptyMap), cbor.RawMessage(emptyMap),
		cbor.RawMessage(emptyMap), cbor.RawMessage(emptyMap),
	})
	require.NoError(t, err)
	credMap := encodeCredentialMapEntry(
		t,
		testCredentialKey{Type: 0, Hash: toFixed28(babbageFixtureKey)},
		[]any{uint64(4_000_000), uint64(2_000_000)},
	)
	umap, err := cbor.Encode([]any{
		cbor.RawMessage(credMap), cbor.RawMessage(emptyMap),
	})
	require.NoError(t, err)
	// DState = [UMap, futureGenDelegs, genDelegs, instantaneousRewards].
	dState, err := cbor.Encode([]any{
		cbor.RawMessage(umap),
		cbor.RawMessage(emptyMap),
		cbor.RawMessage(emptyMap),
		[]any{
			cbor.RawMessage(emptyMap), cbor.RawMessage(emptyMap),
			uint64(0), uint64(0),
		},
	})
	require.NoError(t, err)
	certState, err := cbor.Encode([]any{
		cbor.RawMessage(pState), cbor.RawMessage(dState),
	})
	require.NoError(t, err)
	return certState
}

// babbageGovState is the Babbage ShelleyGovState: [proposals,
// futureProposals, curPParams, prevPParams, futurePParams].
func babbageGovState(
	t *testing.T,
	proposals, futureProposals, futurePParams any,
) []byte {
	t.Helper()
	pp, err := cbor.Encode(testBabbagePParams())
	require.NoError(t, err)
	data, err := cbor.Encode([]any{
		proposals,
		futureProposals,
		cbor.RawMessage(pp),
		cbor.RawMessage(pp),
		futurePParams,
	})
	require.NoError(t, err)
	return data
}

// babbageUpdate is one genesis-delegate proposal of a protocol-parameter
// update: a ProposedPPUpdates map holding a single minFeeA change.
func babbageUpdate() map[string]any {
	return map[string]any{
		string(bytes.Repeat([]byte{0xd1}, 28)): map[uint64]any{0: uint64(45)},
	}
}

// babbageSnapshotData is a complete Babbage ledger state: the HardFork
// telescope, the NewEpochState and a Praos HeaderState.
func babbageSnapshotData(
	t *testing.T,
	govState []byte,
	nested, utxoHD bool,
) []byte {
	t.Helper()
	emptyMap := map[uint64]uint64{}
	tip := []any{[]any{uint64(1000), uint64(7), make([]byte, 32)}}
	utxoState := []any{
		emptyMap, uint64(2_000_000), uint64(0),
		cbor.RawMessage(govState), emptyMap,
	}
	epochState := []any{
		[]any{uint64(10), uint64(20)},
		[]any{cbor.RawMessage(babbageCertState(t)), utxoState},
		[]any{[]any{emptyMap, emptyMap}, emptyMap, emptyMap},
		[]any{emptyMap, []any{uint64(0), uint64(0)}},
	}
	nes := []any{uint64(77), emptyMap, emptyMap, epochState}
	bound := []any{uint64(0), uint64(0), uint64(0)}
	current := []any{bound, []any{tip, nes, []any{}}}

	neutral := []any{uint64(0)}
	praos := []any{
		uint64(1000), emptyMap,
		neutral, neutral, neutral, neutral, neutral, neutral,
	}
	header := []any{
		[]any{},
		babbageTelescope(
			EraBabbage, []any{bound, praos}, nested,
		),
	}
	var outer any = []any{
		babbageTelescope(EraBabbage, current, nested), header,
	}
	if utxoHD {
		outer = []any{uint64(1), outer}
	}
	data, err := cbor.Encode(outer)
	require.NoError(t, err)
	return data
}

// TestParseSnapshotDataAcceptsBabbageWithoutPendingUpdate pins that a Babbage
// ledger state whose GovState holds no pending protocol-parameter update
// parses: nothing the import would drop.
func TestParseSnapshotDataAcceptsBabbageWithoutPendingUpdate(t *testing.T) {
	t.Parallel()
	futureForms := map[string]any{
		"NoPParamsUpdate":                 []any{uint64(0)},
		"PotentialPParamsUpdate, Nothing": []any{uint64(2), []any{}},
	}
	pp, err := cbor.Encode(testBabbagePParams())
	require.NoError(t, err)
	for name, future := range futureForms {
		for _, nested := range []bool{true, false} {
			for _, utxoHD := range []bool{false, true} {
				gov := babbageGovState(
					t, map[uint64]uint64{}, map[uint64]uint64{}, future,
				)
				data := babbageSnapshotData(t, gov, nested, utxoHD)
				state, err := ParseSnapshotBytes(data)
				require.NoError(
					t, err, "%s, nested %v, UTxO-HD %v",
					name, nested, utxoHD,
				)
				require.Equal(t, EraBabbage, state.EraIndex)
				require.Equal(t, uint64(77), state.Epoch)
				require.Equal(t, pp, []byte(state.PParamsData))
				require.Equal(t, utxoHD, state.UTxOHD)
			}
		}
	}
}

// TestParseSnapshotDataRefusesBabbageWithPendingUpdate pins that a Babbage
// state carrying a pending update proposal or future parameters is still
// refused by name, one field at a time so each case names the rule it hits.
func TestParseSnapshotDataRefusesBabbageWithPendingUpdate(t *testing.T) {
	t.Parallel()
	pp, err := cbor.Encode(testBabbagePParams())
	require.NoError(t, err)
	none := []any{uint64(0)}
	empty := map[uint64]uint64{}
	cases := map[string][3]any{
		"current proposals":  {babbageUpdate(), empty, none},
		"future proposals":   {empty, babbageUpdate(), none},
		"definite future":    {empty, empty, []any{uint64(1), cbor.RawMessage(pp)}},
		"potential future":   {empty, empty, []any{uint64(2), []any{cbor.RawMessage(pp)}}},
		"unknown future tag": {empty, empty, []any{uint64(9)}},
	}
	for name, c := range cases {
		gov := babbageGovState(t, c[0], c[1], c[2])
		data := babbageSnapshotData(t, gov, true, false)
		_, err := ParseSnapshotBytes(data)
		require.ErrorIs(
			t, err, ErrPreConwaySnapshotUnsupported, name,
		)
		require.ErrorContains(t, err, "pending", name)
	}
}

// TestParseSnapshotDataRefusesUnreadableBabbageGovState pins that a Babbage
// state whose pending-update status cannot be established is refused rather
// than imported.
func TestParseSnapshotDataRefusesUnreadableBabbageGovState(t *testing.T) {
	t.Parallel()
	empty := map[uint64]uint64{}
	none := []any{uint64(0)}
	for name, gov := range map[string][]byte{
		"not an array": mustEncodeCbor(t, uint64(1)),
		"too short":    mustEncodeCbor(t, []any{empty, empty}),
		"no future parameters field": mustEncodeCbor(
			t, []any{empty, empty, uint64(0), uint64(0)},
		),
		"proposals not a map": mustEncodeCbor(
			t, []any{uint64(1), empty, uint64(0), uint64(0), none},
		),
		"future parameters not an array": mustEncodeCbor(
			t, []any{empty, empty, uint64(0), uint64(0), uint64(0)},
		),
	} {
		data := babbageSnapshotData(t, gov, true, false)
		_, err := ParseSnapshotBytes(data)
		require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported, name)
	}
}

// TestImportLedgerStateBabbageSnapshot drives a parsed Babbage state through
// the import: the pool and account state come from the two-element CertState.
func TestImportLedgerStateBabbageSnapshot(t *testing.T) {
	t.Parallel()
	gov := babbageGovState(
		t, map[uint64]uint64{}, map[uint64]uint64{}, []any{uint64(0)},
	)
	data := babbageSnapshotData(t, gov, true, false)
	state, err := ParseSnapshotBytes(data)
	require.NoError(t, err)

	db := newFixtureDB(t)
	cfg := snapshotConfig(t, db, fixtureAnchorSlot, false, importSetFor(t, db))
	cfg.State.EraIndex = state.EraIndex
	cfg.State.CertStateData = state.CertStateData
	cfg.State.GovStateData = state.GovStateData
	cfg.State.PParamsData = state.PParamsData
	cfg.State.PrevPParamsData = state.PrevPParamsData
	cfg.State.EraBounds = make([]EraBound, EraBabbage+1)
	cfg.State.Epoch = 100
	require.NoError(t, importLedgerStateForTest(context.Background(), cfg))

	acct, err := importSetFor(t, db).Account(0, babbageFixtureKey)
	require.NoError(t, err)
	require.NotNil(t, acct)
	require.Equal(t, uint64(4_000_000), uint64(acct.Reward))

	// The protocol-parameters phase stores the Babbage-era payload.
	pdb := newFixtureDB(t)
	pcfg := importTargetForTest(t, ImportConfig{
		Database: pdb,
		UtxoSet:  importSetFor(t, pdb),
		Logger:   cfg.Logger,
		State: &RawLedgerState{
			PParamsData:   state.PParamsData,
			Epoch:         100,
			EraIndex:      EraBabbage,
			EraBoundEpoch: 90,
			EraBoundSlot:  9_000,
		},
		EpochLength: cfg.EpochLength,
	})
	require.NoError(t, importPParams(context.Background(), pcfg))
	rows, err := storedPParamsForTest(t, pdb, 100, EraBabbage, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, []byte(state.PParamsData), rows[0].Cbor)
}
