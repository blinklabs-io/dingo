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
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// TestParseSnapshotDataRefusesMisshapenBabbageGovState pins that a Babbage
// GovState is read only in its exact shape: five fields, a future-parameters
// tag that is an unsigned integer, and a potential update that is an array.
// Anything else leaves the pending-update status unknown, so it is refused.
func TestParseSnapshotDataRefusesMisshapenBabbageGovState(t *testing.T) {
	t.Parallel()
	pp, err := cbor.Encode(testBabbagePParams())
	require.NoError(t, err)
	empty := map[uint64]uint64{}
	none := []any{uint64(0)}
	cases := map[string]struct {
		gov  []byte
		want string
	}{
		"six fields": {
			mustEncodeCbor(t, []any{
				empty, empty, cbor.RawMessage(pp), cbor.RawMessage(pp),
				none, uint64(0),
			}),
			"GovState has 6 elements",
		},
		"null future parameters tag": {
			babbageGovState(t, empty, empty, []any{nil}),
			"future parameters tag",
		},
		"null potential future parameters": {
			babbageGovState(t, empty, empty, []any{uint64(2), nil}),
			"potential future parameters",
		},
		"empty future parameters": {
			babbageGovState(t, empty, empty, []any{}),
			"future parameters are empty",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := babbageSnapshotData(t, c.gov, true, false)
			_, err := ParseSnapshotBytes(data)
			require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
			require.ErrorContains(t, err, "cannot establish")
			require.ErrorContains(t, err, c.want)
			require.NotContains(t, err.Error(), "<nil>")
		})
	}
}

// TestParseSnapshotDataRefusesFiveFieldBabbageDState pins that a Babbage
// DState is read only in its four-field shape: a trailing field the import
// does not read leaves its pending effects unknown.
func TestParseSnapshotDataRefusesFiveFieldBabbageDState(t *testing.T) {
	t.Parallel()
	var fields []cbor.RawMessage
	_, err := cbor.Decode(babbageDState(t, babbageDStateParts{}), &fields)
	require.NoError(t, err)
	long, err := cbor.Encode(append(fields, cbor.RawMessage{0x00}))
	require.NoError(t, err)
	data := babbageSnapshotDataWith(
		t, babbageEmptyGov(t), babbageCertStateWith(t, long), true, false,
	)
	_, err = ParseSnapshotBytes(data)
	require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
	require.ErrorContains(t, err, "DState has 5 elements")
}

// TestParseSnapshotDataRefusesUnreadableBabbageBody pins that a Babbage state
// holding nothing pending but whose body cannot be read is refused as an
// unimportable pre-Conway state, as every Babbage state was before, so a
// bootstrap replays it rather than failing.
func TestParseSnapshotDataRefusesUnreadableBabbageBody(t *testing.T) {
	t.Parallel()
	data := babbageSnapshotDataBlocks(
		t, babbageEmptyGov(t), babbageCertState(t), uint64(0), true, false,
	)
	_, err := ParseSnapshotBytes(data)
	require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
	require.ErrorContains(t, err, "blocks made")
}

// TestRequireGenesisDelegatesMalformedGenesis pins that a genesis delegate
// that is not hex is reported as malformed, not as a re-delegation.
func TestRequireGenesisDelegatesMalformedGenesis(t *testing.T) {
	t.Parallel()
	state := &RawLedgerState{
		EraIndex: EraBabbage,
		GenDelegs: map[string]GenesisDelegate{
			"aa": {Delegate: []byte{1}, VRF: []byte{2}},
		},
	}
	for name, genesis := range map[string]map[string]string{
		"delegate": {"delegate": "zz", "vrf": "02"},
		"vrf":      {"delegate": "01", "vrf": "zz"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := state.RequireGenesisDelegates(
				map[string]map[string]string{"aa": genesis},
			)
			require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
			require.ErrorContains(t, err, "malformed")
			require.NotContains(t, err.Error(), "re-delegated")
		})
	}
}

// TestParseSnapshotDataRefusesMisshapenBabbageCertState pins that a null MIR
// delta, which would otherwise decode as zero, and a PState holding no pool
// map, which would otherwise read as no pools, leave the state unread, so it
// is refused.
func TestParseSnapshotDataRefusesMisshapenBabbageCertState(t *testing.T) {
	t.Parallel()
	emptyMap := cbor.RawMessage(encodeCborMap(t))
	noPoolMap := mustEncodeCbor(t, []any{
		uint64(0), uint64(0), uint64(0), uint64(0),
	})
	cases := map[string]struct {
		certState cbor.RawMessage
		want      string
	}{
		"null reserves delta": {
			babbageCertStateWith(t, babbageDState(t, babbageDStateParts{
				irewards: []any{emptyMap, emptyMap, nil, uint64(0)},
			})),
			"MIR delta for reserves",
		},
		"null treasury delta": {
			babbageCertStateWith(t, babbageDState(t, babbageDStateParts{
				irewards: []any{emptyMap, emptyMap, uint64(0), nil},
			})),
			"MIR delta for treasury",
		},
		"PState with no pool map": {
			mustEncodeCbor(t, []any{
				cbor.RawMessage(noPoolMap),
				cbor.RawMessage(babbageDState(t, babbageDStateParts{})),
			}),
			"PState",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := babbageSnapshotDataWith(
				t, babbageEmptyGov(t), c.certState, true, false,
			)
			_, err := ParseSnapshotBytes(data)
			require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
			require.ErrorContains(t, err, "cannot establish")
			require.ErrorContains(t, err, c.want)
		})
	}
}

// TestParseSnapshotDataRefusesBabbageNullAccountsAndExtraTag pins that a
// Babbage DState whose account map is null, which would read as no accounts,
// and a NoPParamsUpdate carrying a payload are refused as unread state.
func TestParseSnapshotDataRefusesBabbageNullAccountsAndExtraTag(t *testing.T) {
	t.Parallel()
	pp, err := cbor.Encode(testBabbagePParams())
	require.NoError(t, err)
	var fields []cbor.RawMessage
	_, err = cbor.Decode(babbageDState(t, babbageDStateParts{}), &fields)
	require.NoError(t, err)
	fields[0] = cbor.RawMessage{0xf6}
	nullAccounts, err := cbor.Encode(fields)
	require.NoError(t, err)
	empty := map[uint64]uint64{}
	cases := map[string]struct {
		data []byte
		want string
	}{
		"null accounts": {
			babbageSnapshotDataWith(
				t, babbageEmptyGov(t),
				babbageCertStateWith(t, nullAccounts), true, false,
			),
			"accounts",
		},
		"NoPParamsUpdate with payload": {
			babbageSnapshotData(t, babbageGovState(
				t, empty, empty, []any{uint64(0), cbor.RawMessage(pp)},
			), true, false),
			"tag 0",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseSnapshotBytes(c.data)
			require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
			require.ErrorContains(t, err, "cannot establish")
			require.ErrorContains(t, err, c.want)
		})
	}
}

// TestParseSnapshotDataRefusesBabbageUnreadableHeaderState pins that a
// Babbage state whose HeaderState cannot be read is refused as unimportable,
// so a bootstrap replays it as it did every Babbage state.
func TestParseSnapshotDataRefusesBabbageUnreadableHeaderState(t *testing.T) {
	t.Parallel()
	var outer []cbor.RawMessage
	_, err := cbor.Decode(
		babbageSnapshotData(t, babbageEmptyGov(t), true, false), &outer,
	)
	require.NoError(t, err)
	outer[1] = cbor.RawMessage{0x80}
	data, err := cbor.Encode(outer)
	require.NoError(t, err)
	_, err = ParseSnapshotBytes(data)
	require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
	require.ErrorContains(t, err, "HeaderState")
}
