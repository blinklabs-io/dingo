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
	"encoding/hex"
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// queryWire sends a Shelley query through Query and returns the reply as it
// goes on the wire.
func queryWire(t *testing.T, ls *LedgerState, query any) string {
	t.Helper()
	result, err := ls.Query(t.Context(), shelleyLeafQuery(query), QueryPoint{})
	require.NoError(t, err)
	wire, err := cbor.Encode(result)
	require.NoError(t, err)
	return hex.EncodeToString(wire)
}

func queryErr(t *testing.T, ls *LedgerState, query any) error {
	t.Helper()
	_, err := ls.Query(t.Context(), shelleyLeafQuery(query), QueryPoint{})
	return err
}

func TestQueryShelleyConstitutionWire(t *testing.T) {
	t.Parallel()

	ls, _ := newGovStateLedger(t, models.Epoch{EpochId: 1, StartSlot: 100})
	// [anchor, null]: the Constitution codec writes no guardrails script as
	// null rather than an empty StrictMaybe list.
	require.Equal(t,
		"81"+"82"+
			"82"+"7824"+hex.EncodeToString(
			[]byte("https://example.com/constitution.txt"),
		)+"5820"+strings.Repeat("62", 32)+
			"f6",
		queryWire(t, ls, &olocalstatequery.ShelleyConstitutionQuery{}),
	)
}

func TestQueryShelleyMaxMajorProtocolVersionWire(t *testing.T) {
	t.Parallel()

	ls, _ := newGovStateLedger(t, models.Epoch{EpochId: 1, StartSlot: 100})
	query := &olocalstatequery.ShelleyMaxMajorProtocolVersionQuery{}
	// Conway's highest major version, which cardano-node 11.2.1 answers.
	require.Equal(t, "810b", queryWire(t, ls, query))
	// With Dijkstra enabled the bound is Dijkstra's, as in the reference
	// golden file Result_Conway_MaxMajorProtocolVersion of
	// ouroboros-consensus-cardano, whose example config enables it.
	ls.activeEras = eras.ActiveEras(true)
	require.Equal(t, "810d", queryWire(t, ls, query))
}

func TestQueryShelleyDRepStakeDistrWire(t *testing.T) {
	t.Parallel()

	ls, _ := newGovStateLedger(t, models.Epoch{EpochId: 1, StartSlot: 100})
	key := stakeCred28(0xc1)
	script := stakeCred28(0xc2)
	recordGovStateBoundary(t, ls,
		models.DRepStakeDistributionEntry{
			DRepType: uint8(models.DrepTypeAlwaysAbstain), Stake: 7,
		},
		models.DRepStakeDistributionEntry{
			Credential: script, Stake: 300,
			DRepType: uint8(models.DrepTypeScriptHash),
		},
		models.DRepStakeDistributionEntry{
			Credential: key, Stake: 5_000_000,
			DRepType: uint8(models.DrepTypeAddrKeyHash),
		},
	)
	all := &olocalstatequery.ShelleyDRepStakeDistrQuery{
		DReps: cbor.NewSetType([]lcommon.Drep{}, true),
	}
	// The map is in DRep's Ord order: key hash, script hash, then the
	// predefined DReps.
	require.Equal(t,
		"81a3"+
			"8200581c"+strings.Repeat("c1", 28)+"1a004c4b40"+
			"8201581c"+strings.Repeat("c2", 28)+"19012c"+
			"8102"+"07",
		queryWire(t, ls, all),
	)
	some := &olocalstatequery.ShelleyDRepStakeDistrQuery{
		DReps: cbor.NewSetType([]lcommon.Drep{
			{Type: lcommon.DrepTypeAbstain},
			{Type: lcommon.DrepTypeScriptHash, Credential: stakeCred28(0xc3)},
		}, true),
	}
	require.Equal(t, "81a1"+"8102"+"07", queryWire(t, ls, some))
}

func TestQueryShelleyDRepStakeDistrRefusesWithoutBoundarySnapshot(
	t *testing.T,
) {
	t.Parallel()

	ls, _ := newGovStateLedger(t, models.Epoch{EpochId: 1, StartSlot: 100})
	recordGovStateBoundaryOf(t, ls, models.Epoch{EpochId: 0})
	err := queryErr(t, ls, &olocalstatequery.ShelleyDRepStakeDistrQuery{
		DReps: cbor.NewSetType([]lcommon.Drep{}, true),
	})
	require.ErrorIs(t, err, ErrQueryNotAnswered)
}

func TestQueryShelleySPOStakeDistr(t *testing.T) {
	t.Parallel()

	ls, db := newGovStateLedger(t, models.Epoch{EpochId: 5, StartSlot: 500})
	pool := repeatedBytes(28, 0x11)
	require.NoError(t, fxSeedSnapshot(t, db,
		&models.PoolStakeSnapshot{
			Epoch:        5,
			SnapshotType: models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:  pool,
			TotalStake:   dbtypes.Uint64(2_000_000),
			CapturedSlot: 499,
		},
	))
	recordGovStateBoundary(t, ls)
	query := &olocalstatequery.ShelleySPOStakeDistrQuery{
		PoolIds: cbor.NewSetType([]ledger.PoolId{}, true),
	}
	require.Equal(t,
		"81a1"+"581c"+strings.Repeat("11", 28)+"1a001e8480",
		queryWire(t, ls, query),
	)

	// A proposal pending at the boundary adds its deposit to a pool's
	// stake: the distribution the boundary recorded answers, and a boundary
	// that recorded none is refused.
	seedProposalAt(t, db, 0x41, 400)
	require.ErrorIs(t, queryErr(t, ls, query), ErrQueryNotAnswered)
	require.NoError(t, ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{
			Epoch:        5,
			BoundarySlot: 500,
			SPODistribution: &[]models.PoolStakeEntry{
				{PoolKeyHash: repeatedBytes(28, 0x22), Stake: 5},
				{PoolKeyHash: pool, Stake: 2_000_100},
			},
		},
		nil,
	))
	require.Equal(t,
		"81a2"+
			"581c"+strings.Repeat("11", 28)+"1a001e84e4"+
			"581c"+strings.Repeat("22", 28)+"05",
		queryWire(t, ls, query),
	)
	filtered := &olocalstatequery.ShelleySPOStakeDistrQuery{
		PoolIds: cbor.NewSetType(
			[]ledger.PoolId{ledger.PoolId(repeatedBytes(28, 0x22))}, true,
		),
	}
	require.Equal(t,
		"81a1"+"581c"+strings.Repeat("22", 28)+"05",
		queryWire(t, ls, filtered),
	)
}

// TestQueryShelleySPOStakeDistrAnswersARecordedEmptyDistribution pins that
// a boundary which recorded an empty pool distribution while a proposal was
// pending answers with no pools rather than refusing as if none was recorded.
func TestQueryShelleySPOStakeDistrAnswersARecordedEmptyDistribution(
	t *testing.T,
) {
	t.Parallel()

	ls, db := newGovStateLedger(t, models.Epoch{EpochId: 5, StartSlot: 500})
	seedProposalAt(t, db, 0x41, 400)
	require.NoError(t, ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{
			Epoch:           5,
			BoundarySlot:    500,
			SPODistribution: &[]models.PoolStakeEntry{},
		},
		nil,
	))
	query := &olocalstatequery.ShelleySPOStakeDistrQuery{
		PoolIds: cbor.NewSetType([]ledger.PoolId{}, true),
	}
	require.Equal(t, "81a0", queryWire(t, ls, query))
}

func TestQueryShelleyRatifyState(t *testing.T) {
	t.Parallel()

	epoch := models.Epoch{EpochId: 1, StartSlot: 100}
	ls, _ := newGovStateLedger(t, epoch)
	first := models.GovernanceActionRef{
		TxHash: repeatedBytes(32, 0xbb), ActionIndex: 0,
	}
	second := models.GovernanceActionRef{
		TxHash: repeatedBytes(32, 0xaa), ActionIndex: 3,
	}
	require.NoError(t, ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{
			Epoch:        epoch.EpochId,
			BoundarySlot: epoch.StartSlot,
			Expired:      []models.GovernanceActionRef{first, second},
		},
		nil,
	))
	wire := queryWire(t, ls, &olocalstatequery.ShelleyGetRatifyStateQuery{})
	// Nothing enacted, the expired actions as a tag-258 set in GovActionId
	// order, and no delay.
	require.True(t, strings.HasSuffix(wire,
		"80"+
			"d90102"+"82"+
			"825820"+strings.Repeat("aa", 32)+"03"+
			"825820"+strings.Repeat("bb", 32)+"00"+
			"f4",
	), wire)
	raw, err := hex.DecodeString(wire)
	require.NoError(t, err)
	var reply struct {
		cbor.StructAsArray
		State olocalstatequery.RatifyStateResult
	}
	_, err = cbor.Decode(raw, &reply)
	require.NoError(t, err)
	require.Zero(t, reply.State.EnactState.Treasury)
	require.Empty(t, reply.State.EnactState.Withdrawals)
	require.Empty(t, reply.State.Enacted)
	require.False(t, reply.State.Delayed)
}

// seedRatifiedAction stores a proposal submitted before the epoch with the
// given action body.
func seedRatifiedAction(
	t *testing.T,
	db *database.Database,
	marker byte,
	actionType lcommon.GovActionType,
	action any,
) *models.GovernanceProposal {
	t.Helper()
	proposal := seedProposalAt(t, db, marker, 50)
	body, err := cbor.Encode(action)
	require.NoError(t, err)
	proposal.ActionType = uint8(actionType)
	proposal.GovActionCbor = body
	require.NoError(t, seedDB(t, db).SetGovernanceProposal(
		t.Context(), proposal, nil,
	))
	return proposal
}

// TestQueryShelleyRatifyStateAppliesTheRatifiedActions completes the pulser
// as ENACT does: each ratified action's body changes the enact state in
// ratification order, the enacted actions carry the votes they had when the
// epoch began, and the treasury a completed pass leaves is zero.
func TestQueryShelleyRatifyStateAppliesTheRatifiedActions(t *testing.T) {
	t.Parallel()

	epoch := models.Epoch{
		EpochId: 1, StartSlot: 100, EraId: eras.ConwayEraDesc.Id,
	}
	ls, db := newGovStateLedger(t, epoch)
	maxTxSize := uint(20_000)
	change := seedRatifiedAction(t, db, 0x41,
		lcommon.GovActionTypeParameterChange,
		&conway.ConwayParameterChangeGovAction{
			Type: uint(lcommon.GovActionTypeParameterChange),
			ParamUpdate: conway.ConwayProtocolParameterUpdate{
				MaxTxSize: &maxTxSize,
			},
		},
	)
	voter := stakeCred28(0x61)
	seedDRepVote(t, db, change, voter, models.VoteYes, 60, 60)
	seedDRepVote(t, db, change, stakeCred28(0x62), models.VoteNo, 150, 150)
	withdrawalAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet,
		nil, stakeCred28(0x71),
	)
	require.NoError(t, err)
	withdrawal := seedRatifiedAction(t, db, 0x51,
		lcommon.GovActionTypeTreasuryWithdrawal,
		&lcommon.TreasuryWithdrawalGovAction{
			Type:        uint(lcommon.GovActionTypeTreasuryWithdrawal),
			Withdrawals: map[*lcommon.Address]uint64{&withdrawalAddr: 7},
		},
	)
	constitution := seedRatifiedAction(t, db, 0x31,
		lcommon.GovActionTypeNewConstitution,
		&lcommon.NewConstitutionGovAction{
			Type: uint(lcommon.GovActionTypeNewConstitution),
			Constitution: struct {
				cbor.StructAsArray
				Anchor     lcommon.GovAnchor
				ScriptHash []byte
			}{Anchor: lcommon.GovAnchor{Url: "https://example.com/new.txt"}},
		},
	)
	ref := func(p *models.GovernanceProposal) models.GovernanceActionRef {
		return models.GovernanceActionRef{
			TxHash: p.TxHash, ActionIndex: p.ActionIndex,
		}
	}
	require.NoError(t, ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{
			Epoch:        epoch.EpochId,
			BoundarySlot: epoch.StartSlot,
			Ratified: []models.GovernanceActionRef{
				ref(change), ref(withdrawal), ref(constitution),
			},
			Delayed: true,
		},
		nil,
	))

	wire := queryWire(t, ls, &olocalstatequery.ShelleyGetRatifyStateQuery{})
	raw, err := hex.DecodeString(wire)
	require.NoError(t, err)
	var reply struct {
		cbor.StructAsArray
		State olocalstatequery.RatifyStateResult
	}
	_, err = cbor.Decode(raw, &reply)
	require.NoError(t, err)
	state := reply.State
	require.Len(t, state.Enacted, 3)
	for i, p := range []*models.GovernanceProposal{
		change, withdrawal, constitution,
	} {
		require.Equal(t, p.TxHash, state.Enacted[i].Id.TransactionId[:])
	}
	require.Equal(t, drepVoteMap(voter, models.VoteYes), state.Enacted[0].DRepVotes)
	require.True(t, state.Delayed)
	require.Zero(t, state.EnactState.Treasury)
	require.Equal(t, map[olocalstatequery.StakeCredential]uint64{
		{Tag: 0, Bytes: lcommon.NewBlake2b224(stakeCred28(0x71))}: 7,
	}, state.EnactState.Withdrawals)
	require.Equal(t,
		"https://example.com/new.txt", state.EnactState.Constitution.Anchor.Url,
	)
	var pparams conway.ConwayProtocolParameters
	_, err = cbor.Decode(state.EnactState.CurPParams, &pparams)
	require.NoError(t, err)
	require.Equal(t, maxTxSize, pparams.MaxTxSize)
	var roots olocalstatequery.PrevGovActionIds
	_, err = cbor.Decode(state.EnactState.PrevActionIds, &roots)
	require.NoError(t, err)
	require.NotNil(t, roots.ParameterChange)
	require.Equal(t, change.TxHash, roots.ParameterChange.TransactionId[:])
	require.NotNil(t, roots.Constitution)
	require.Equal(t, constitution.TxHash, roots.Constitution.TransactionId[:])

	// The next boundary adopts the changed parameters.
	future := queryWire(t, ls, &olocalstatequery.ShelleyFuturePParamsQuery{})
	require.Equal(t,
		"8181"+hex.EncodeToString(state.EnactState.CurPParams), future,
	)
}

func TestQueryShelleyRatifyStateAnswersTheImportedState(t *testing.T) {
	t.Parallel()

	epoch := models.Epoch{EpochId: 1, StartSlot: 100}
	ls, _ := newGovStateLedger(t, epoch)
	imported := []byte{0x84, 0x80, 0x80, 0x80, 0xf5}
	require.NoError(t, ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{
			Epoch:               epoch.EpochId,
			BoundarySlot:        epoch.StartSlot,
			Ratified:            []models.GovernanceActionRef{{TxHash: repeatedBytes(32, 0xaa)}},
			ImportedRatifyState: imported,
		},
		nil,
	))
	require.Equal(t,
		"81"+hex.EncodeToString(imported),
		queryWire(t, ls, &olocalstatequery.ShelleyGetRatifyStateQuery{}),
	)
}

func TestQueryShelleyFuturePParams(t *testing.T) {
	t.Parallel()

	epoch := models.Epoch{
		EpochId: 1, StartSlot: 100, EraId: eras.ConwayEraDesc.Id,
	}
	ls, db := newGovStateLedger(t, epoch)
	info := seedProposalAt(t, db, 0x41, 50)
	save := func(snapshot models.GovernanceBoundarySnapshot) {
		snapshot.Epoch, snapshot.BoundarySlot = epoch.EpochId, epoch.StartSlot
		require.NoError(t, ls.saveGovernanceBoundarySnapshot(&snapshot, nil))
	}
	query := &olocalstatequery.ShelleyFuturePParamsQuery{}

	// Maybe PParams: Nothing is an empty list.
	save(models.GovernanceBoundarySnapshot{})
	require.Equal(t, "8180", queryWire(t, ls, query))

	// An accepted action that changes no parameter predicts none.
	save(models.GovernanceBoundarySnapshot{
		Ratified: []models.GovernanceActionRef{{
			TxHash: info.TxHash, ActionIndex: info.ActionIndex,
		}},
	})
	require.Equal(t, "8180", queryWire(t, ls, query))

	// Within the epoch an import began in, the imported FuturePParams
	// answers: a definite update is Just its parameters.
	save(models.GovernanceBoundarySnapshot{
		FuturePParams: []byte{0x82, 0x01, 0x81, 0x07},
	})
	require.Equal(t, "81"+"81"+"8107", queryWire(t, ls, query))
}

func TestQueryShelleyStakePoolDefaultVoteWire(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	ls.config.CardanoNodeConfig = newTestEraHistoryCfg(t)
	setStakePoolParamsLiveState(ls, 0, 0, 10)
	pool := repeatedBytes(28, 0x11)
	seedStakePoolParamsPool(t, ls, pool, 0)
	query := func(pool []byte) *olocalstatequery.ShelleyStakePoolDefaultVoteQuery {
		return &olocalstatequery.ShelleyStakePoolDefaultVoteQuery{
			PoolId: ledger.PoolId(pool),
		}
	}

	// The reward account is not registered.
	require.Equal(t, "8100", queryWire(t, ls, query(pool)))
	// A pool that is not registered.
	require.Equal(t, "8100", queryWire(t, ls, query(repeatedBytes(28, 0x77))))

	for _, tc := range []struct {
		drepType uint64
		want     string
	}{
		{models.DrepTypeAlwaysNoConfidence, "8102"},
		{models.DrepTypeAlwaysAbstain, "8101"},
		{models.DrepTypeAddrKeyHash, "8100"},
	} {
		var drep []byte
		if tc.drepType == models.DrepTypeAddrKeyHash {
			drep = stakeCred28(0xd1)
		}
		fxImportAccount(t, db, &models.Account{
			StakingKey: repeatedBytes(28, 0x22),
			Drep:       drep,
			DrepType:   tc.drepType,
			Active:     true,
			AddedSlot:  5,
		})
		require.Equal(t, tc.want, queryWire(t, ls, query(pool)))
	}
}

// readBeginHook runs onRead before each read transaction it opens.
type readBeginHook struct {
	ledgerdb.LedgerDB
	onRead func()
}

func (d readBeginHook) Begin(ctx context.Context, readWrite bool) ledgerdb.Txn {
	if !readWrite {
		d.onRead()
	}
	return d.LedgerDB.Begin(ctx, readWrite)
}

// TestQueryShelleyStakePoolDefaultVoteReadsOneState answers a direct query
// from the pool parameters and reward account delegation of one state: a
// delegation change committed once the query has begun does not reach it.
func TestQueryShelleyStakePoolDefaultVoteReadsOneState(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	ls.config.CardanoNodeConfig = newTestEraHistoryCfg(t)
	setStakePoolParamsLiveState(ls, 0, 0, 10)
	pool := repeatedBytes(28, 0x11)
	seedStakePoolParamsPool(t, ls, pool, 0)
	account := func(drepType uint64) *models.Account {
		return &models.Account{
			StakingKey: repeatedBytes(28, 0x22),
			DrepType:   drepType,
			Active:     true,
			AddedSlot:  5,
		}
	}
	fxImportAccount(t, db, account(models.DrepTypeAlwaysAbstain))
	reads := 0
	ls.ldb = readBeginHook{
		LedgerDB: ls.ledgerDB(),
		onRead: func() {
			reads++
			if reads == 2 {
				fxImportAccount(t, db, account(models.DrepTypeAlwaysNoConfidence))
			}
		},
	}

	require.Equal(t, "8101", queryWire(t, ls,
		&olocalstatequery.ShelleyStakePoolDefaultVoteQuery{
			PoolId: ledger.PoolId(pool),
		}))
	require.Equal(t, 1, reads)
}

func TestQueryShelleyDRepDelegationsWire(t *testing.T) {
	t.Parallel()

	ls, db := newGovStateLedger(t, models.Epoch{EpochId: 1, StartSlot: 100})
	drep := stakeCred28(0xc1)
	require.NoError(t, seedCreateDrep(t, db, t.Context(), nil, &models.Drep{
		Credential: drep,
		Active:     true,
		AddedSlot:  10,
	}))
	lonely := stakeCred28(0xc2)
	require.NoError(t, seedCreateDrep(t, db, t.Context(), nil, &models.Drep{
		Credential: lonely,
		Active:     true,
		AddedSlot:  10,
	}))
	fxImportAccount(t, db, &models.Account{
		StakingKey: stakeCred28(0xa2), Drep: drep,
		DrepType: models.DrepTypeAddrKeyHash, Active: true, AddedSlot: 20,
	})
	fxImportAccount(t, db, &models.Account{
		StakingKey: stakeCred28(0xa1), CredentialTag: 1, Drep: drep,
		DrepType: models.DrepTypeAddrKeyHash, Active: true, AddedSlot: 20,
	})
	fxImportAccount(t, db, &models.Account{
		StakingKey: stakeCred28(0xa3),
		DrepType:   models.DrepTypeAlwaysAbstain, Active: true, AddedSlot: 20,
	})
	query := func(dreps ...lcommon.Drep) *olocalstatequery.ShelleyDRepDelegationsQuery {
		return &olocalstatequery.ShelleyDRepDelegationsQuery{
			DReps: cbor.NewSetType(dreps, true),
		}
	}
	keyDRep := "8200581c" + strings.Repeat("c1", 28)
	// Credential's Ord puts the script credential first.
	delegators := "d90102" + "82" +
		"8201581c" + strings.Repeat("a1", 28) +
		"8200581c" + strings.Repeat("a2", 28)

	// Every delegation, the predefined DReps last.
	require.Equal(t,
		"81a2"+keyDRep+delegators+
			"8102"+"d90102"+"81"+"8200581c"+strings.Repeat("a3", 28),
		queryWire(t, ls, query()),
	)
	// Only credentials: each registered DRep's delegators, an empty set for
	// one without any, nothing for one that is not registered.
	require.Equal(t,
		"81a2"+keyDRep+delegators+
			"8200581c"+strings.Repeat("c2", 28)+"d9010280",
		queryWire(t, ls, query(
			lcommon.Drep{Type: lcommon.DrepTypeAddrKeyHash, Credential: drep},
			lcommon.Drep{Type: lcommon.DrepTypeAddrKeyHash, Credential: lonely},
			lcommon.Drep{
				Type: lcommon.DrepTypeAddrKeyHash, Credential: stakeCred28(0xc9),
			},
		)),
	)
	// A predefined DRep in the filter lists accounts, restricted to it.
	require.Equal(t,
		"81a1"+"8102"+"d90102"+"81"+"8200581c"+strings.Repeat("a3", 28),
		queryWire(t, ls, query(lcommon.Drep{Type: lcommon.DrepTypeAbstain})),
	)
}

// TestEncodeDRepDelegationsUsesIndefiniteLengthAboveThreshold pins
// cardano-ledger's variable-length rule: a map or set of more than 23 entries
// gets an indefinite-length header.
func TestEncodeDRepDelegationsUsesIndefiniteLengthAboveThreshold(
	t *testing.T,
) {
	t.Parallel()

	delegators := make([]olocalstatequery.StakeCredential, 24)
	entries := make([]drepDelegators, 24)
	for i := range entries {
		delegators[i] = olocalstatequery.StakeCredential{
			Bytes: lcommon.NewBlake2b224(repeatedBytes(28, byte(i))),
		}
		entries[i] = drepDelegators{drep: lcommon.Drep{
			Type:       lcommon.DrepTypeAddrKeyHash,
			Credential: repeatedBytes(28, byte(i)),
		}}
	}
	entries[0].delegators = delegators
	enc, err := encodeDRepDelegations(entries)
	require.NoError(t, err)
	wire := hex.EncodeToString(enc)
	require.True(t, strings.HasPrefix(
		wire, "bf"+"8200581c"+strings.Repeat("00", 28)+"d901029f",
	), wire)
	require.True(t, strings.HasSuffix(wire, "d9010280ff"), wire)
}

// TestQueryShelleyRatifyStateAppliesCommitteeAndHardFork covers the two
// delaying actions that rewrite the committee and the protocol version.
func TestQueryShelleyRatifyStateAppliesCommitteeAndHardFork(t *testing.T) {
	t.Parallel()

	epoch := models.Epoch{
		EpochId: 1, StartSlot: 100, EraId: eras.ConwayEraDesc.Id,
	}
	ratifyWith := func(
		actionType lcommon.GovActionType,
		action any,
	) olocalstatequery.RatifyStateResult {
		ls, db := newGovStateLedger(t, epoch)
		p := seedRatifiedAction(t, db, 0x41, actionType, action)
		require.NoError(t, ls.saveGovernanceBoundarySnapshot(
			&models.GovernanceBoundarySnapshot{
				Epoch:        epoch.EpochId,
				BoundarySlot: epoch.StartSlot,
				Ratified: []models.GovernanceActionRef{{
					TxHash: p.TxHash, ActionIndex: p.ActionIndex,
				}},
				Delayed: true,
			},
			nil,
		))
		raw, err := hex.DecodeString(queryWire(
			t, ls, &olocalstatequery.ShelleyGetRatifyStateQuery{},
		))
		require.NoError(t, err)
		var reply struct {
			cbor.StructAsArray
			State olocalstatequery.RatifyStateResult
		}
		_, err = cbor.Decode(raw, &reply)
		require.NoError(t, err)
		return reply.State
	}

	member := lcommon.Credential{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: lcommon.NewBlake2b224(stakeCred28(0x81)),
	}
	state := ratifyWith(lcommon.GovActionTypeUpdateCommittee,
		&lcommon.UpdateCommitteeGovAction{
			Type:        uint(lcommon.GovActionTypeUpdateCommittee),
			Credentials: []lcommon.Credential{},
			CredEpochs:  map[*lcommon.Credential]uint64{&member: 90},
			Quorum:      cbor.Rat{Rat: big.NewRat(2, 3)},
		},
	)
	var committee []olocalstatequery.Committee
	_, err := cbor.Decode(state.EnactState.Committee, &committee)
	require.NoError(t, err)
	require.Len(t, committee, 1)
	require.Equal(t, map[olocalstatequery.StakeCredential]uint64{
		{Tag: 1, Bytes: member.Credential}: 90,
	}, committee[0].Members)
	require.Equal(t, big.NewRat(2, 3), committee[0].Threshold.Rat)

	hardFork := &lcommon.HardForkInitiationGovAction{
		Type: uint(lcommon.GovActionTypeHardForkInitiation),
	}
	hardFork.ProtocolVersion.Major = 11
	state = ratifyWith(lcommon.GovActionTypeHardForkInitiation, hardFork)
	var pparams conway.ConwayProtocolParameters
	_, err = cbor.Decode(state.EnactState.CurPParams, &pparams)
	require.NoError(t, err)
	require.Equal(t, uint(11), pparams.ProtocolVersion.Major)
	require.Equal(t, uint(0), pparams.ProtocolVersion.Minor)
}

// TestQueryShelleyDRepStateWireUsesLedgerOrder pins GetDRepState to the
// ledger's layout: the DReps and each one's delegator set in Credential's Ord
// order, script hashes before key hashes.
func TestQueryShelleyDRepStateWireUsesLedgerOrder(t *testing.T) {
	t.Parallel()

	ls, db := newGovStateLedger(t, models.Epoch{EpochId: 1, StartSlot: 100})
	keyDRep, scriptDRep := stakeCred28(0xc1), stakeCred28(0xc2)
	for _, drep := range []*models.Drep{
		{Credential: keyDRep, Active: true, AddedSlot: 10, ExpiryEpoch: 9},
		{
			Credential: scriptDRep, CredentialTag: 1, Active: true,
			AddedSlot: 10, ExpiryEpoch: 9,
		},
	} {
		require.NoError(t, seedCreateDrep(t, db, t.Context(), nil, drep))
	}
	fxImportAccount(t, db, &models.Account{
		StakingKey: stakeCred28(0xa1), Drep: keyDRep,
		DrepType: models.DrepTypeAddrKeyHash, Active: true, AddedSlot: 20,
	})
	fxImportAccount(t, db, &models.Account{
		StakingKey: stakeCred28(0xa2), CredentialTag: 1, Drep: keyDRep,
		DrepType: models.DrepTypeAddrKeyHash, Active: true, AddedSlot: 20,
	})
	wire := queryWire(t, ls, &olocalstatequery.ShelleyDRepStateQuery{
		Credentials: cbor.NewSetType([]lcommon.Credential{}, true),
	})
	scriptAt := strings.Index(wire, "8201581c"+strings.Repeat("c2", 28))
	keyAt := strings.Index(wire, "8200581c"+strings.Repeat("c1", 28))
	require.Positive(t, scriptAt, wire)
	require.Greater(t, keyAt, scriptAt, wire)
	require.Contains(t, wire,
		"d90102"+"82"+
			"8201581c"+strings.Repeat("a2", 28)+
			"8200581c"+strings.Repeat("a1", 28),
	)
}

// TestQueryShelleySPOStakeDistrListsOnlyPoolsWithDelegators pins the pulser's
// pool distribution to the ledger's calculatePoolDistr of the mark snapshot,
// which holds a pool only when some credential delegates to it. A registered
// pool nobody delegates to is left out, while a pool whose delegators hold
// nothing stays at zero stake. A boundary distribution recorded before the
// boundary left such pools out is read the same way.
func TestQueryShelleySPOStakeDistrListsOnlyPoolsWithDelegators(t *testing.T) {
	t.Parallel()

	ls, db := newGovStateLedger(t, models.Epoch{EpochId: 5, StartSlot: 500})
	staked := repeatedBytes(28, 0x11)
	undelegated := repeatedBytes(28, 0x33)
	emptyDelegators := repeatedBytes(28, 0x44)
	for _, row := range []struct {
		pool       []byte
		stake      uint64
		delegators uint64
	}{
		{staked, 2_000_000, 3},
		{undelegated, 0, 0},
		{emptyDelegators, 0, 2},
	} {
		require.NoError(t, fxSeedSnapshot(t, db,
			&models.PoolStakeSnapshot{
				Epoch:          5,
				SnapshotType:   models.PoolStakeSnapshotTypeMark,
				PoolKeyHash:    row.pool,
				TotalStake:     dbtypes.Uint64(row.stake),
				DelegatorCount: row.delegators,
				CapturedSlot:   499,
			},
		))
	}
	recordGovStateBoundary(t, ls)
	query := &olocalstatequery.ShelleySPOStakeDistrQuery{
		PoolIds: cbor.NewSetType([]ledger.PoolId{}, true),
	}
	want := "81a2" +
		"581c" + strings.Repeat("11", 28) + "1a001e8480" +
		"581c" + strings.Repeat("44", 28) + "00"
	require.Equal(t, want, queryWire(t, ls, query))

	seedProposalAt(t, db, 0x41, 400)
	require.NoError(t, ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{
			Epoch:        5,
			BoundarySlot: 500,
			SPODistribution: &[]models.PoolStakeEntry{
				{PoolKeyHash: staked, Stake: 2_000_000},
				{PoolKeyHash: undelegated, Stake: 0},
				{PoolKeyHash: emptyDelegators, Stake: 0},
			},
		},
		nil,
	))
	require.Equal(t, want, queryWire(t, ls, query))
}

// TestQueryShelleySPOStakeDistrRecordedWithoutMarkRows answers a boundary
// distribution recorded as the ledger's from the record alone, so a pool
// whose delegators hold nothing stays listed when the epoch's mark rows are
// gone. A distribution recorded when every registered pool was listed needs
// those rows to tell such a pool from one nobody delegates to, and is
// refused without them.
func TestQueryShelleySPOStakeDistrRecordedWithoutMarkRows(t *testing.T) {
	t.Parallel()

	ls, db := newGovStateLedger(t, models.Epoch{EpochId: 5, StartSlot: 500})
	staked := repeatedBytes(28, 0x11)
	emptyDelegators := repeatedBytes(28, 0x44)
	seedProposalAt(t, db, 0x41, 400)
	record := func(delegated bool) {
		t.Helper()
		require.NoError(t, ls.saveGovernanceBoundarySnapshot(
			&models.GovernanceBoundarySnapshot{
				Epoch:        5,
				BoundarySlot: 500,
				SPODistribution: &[]models.PoolStakeEntry{
					{PoolKeyHash: staked, Stake: 2_000_000},
					{PoolKeyHash: emptyDelegators, Stake: 0},
				},
				SPODistributionDelegated: delegated,
			},
			nil,
		))
	}
	query := &olocalstatequery.ShelleySPOStakeDistrQuery{
		PoolIds: cbor.NewSetType([]ledger.PoolId{}, true),
	}

	record(true)
	require.Equal(t,
		"81a2"+
			"581c"+strings.Repeat("11", 28)+"1a001e8480"+
			"581c"+strings.Repeat("44", 28)+"00",
		queryWire(t, ls, query),
	)

	record(false)
	err := queryErr(t, ls, query)
	require.ErrorIs(t, err, ErrQueryNotAnswered)
	require.ErrorContains(t, err, "GetSPOStakeDistr")
}
