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
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

const (
	// missingBoundarySnapshot is what a query reading the governance
	// boundary snapshot reports when the live UTxO set does not hold the one
	// of the query point's epoch.
	missingBoundarySnapshot = "the governance boundary snapshot of the " +
		"epoch, which the live UTxO set does not hold"
	// missingRatifiedEnactState is what GetRatifyState and
	// GetFuturePParams report when the boundary ratified an action: the
	// enact state the ratified actions produce is not recorded.
	missingRatifiedEnactState = "the enact state the actions ratified at " +
		"the boundary produce, which is not recorded"
	// missingProposalDepositStake is what the queries reading the pulser's
	// pool distribution report for a boundary that did not record it while
	// a governance action was pending.
	missingProposalDepositStake = "the pool distribution with the pending " +
		"proposal deposits, which the boundary did not record"
)

// cborTagSet is the CBOR tag cardano-ledger writes before a Set from
// protocol version 9 on.
const cborTagSet = 258

// ledgerLengthThreshold is cardano-ledger's lengthThreshold: maps, lists and
// sets with more entries get an indefinite-length header.
const ledgerLengthThreshold = 23

// tipQueryPoint returns the point a query reading state at the tip answers
// for. A pinned point is answered only when it is the current tip, which is
// what a reopened view names while the chain has not advanced; the live state
// is then the state at that point.
func (ls *LedgerState) tipQueryPoint(
	txn ledgerdb.Txn,
	at QueryPoint,
	what string,
) (QueryPoint, error) {
	if !at.pinned() {
		return at, nil
	}
	tip, err := ls.ledgerDB().GetTip(txn)
	if err != nil {
		return QueryPoint{}, fmt.Errorf("get chain tip: %w", err)
	}
	if tip.Point.Slot != at.Slot || !bytes.Equal(tip.Point.Hash, at.Hash) {
		return QueryPoint{}, fmt.Errorf(
			"%w: %s as of slot %d cannot be reconstructed -- it is read "+
				"at the tip",
			ErrHistoricalStateUnavailable,
			what,
			at.Slot,
		)
	}
	return QueryPoint{}, nil
}

// epochBoundarySnapshot returns the epoch of the query point and the
// governance boundary snapshot the boundary that opened it recorded, as the
// chain stood at the point.
func (ls *LedgerState) epochBoundarySnapshot(
	txn ledgerdb.Txn,
	at QueryPoint,
	name string,
) (models.Epoch, *models.GovernanceBoundarySnapshot, error) {
	epoch, err := ls.proposalsEpoch(txn, at)
	if err != nil {
		return models.Epoch{}, nil, err
	}
	r := ls.governanceBoundaryReader()
	if r == nil {
		return models.Epoch{}, nil, queryNotAnswered(
			name, missingBoundarySnapshot,
		)
	}
	var asOf *uint64
	if at.pinned() {
		asOf = &at.Slot
	}
	snapshot, ok, err := r.GovernanceBoundarySnapshotAt(epoch.EpochId, asOf)
	if err != nil {
		return models.Epoch{}, nil, fmt.Errorf(
			"read governance boundary snapshot of epoch %d: %w",
			epoch.EpochId, err,
		)
	}
	if !ok || snapshot == nil || snapshot.Epoch != epoch.EpochId {
		return models.Epoch{}, nil, queryNotAnswered(
			name, missingBoundarySnapshot,
		)
	}
	return epoch, snapshot, nil
}

// queryShelleyConstitution answers GetConstitution with the constitution in
// force at the tip.
func (ls *LedgerState) queryShelleyConstitution(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	if _, err := ls.tipQueryPoint(txn, at, "the constitution"); err != nil {
		return nil, err
	}
	constitution, err := ls.govStateConstitution(txn)
	if err != nil {
		return nil, err
	}
	enc, err := encodeConstitution(constitution)
	if err != nil {
		return nil, err
	}
	return []any{enc}, nil
}

// queryShelleyMaxMajorProtocolVersion answers GetMaxMajorProtocolVersion with
// the highest protocol major version this node follows: the last enabled
// era's, which is also the bound its header check applies.
func (ls *LedgerState) queryShelleyMaxMajorProtocolVersion() (any, error) {
	active := ls.eraList()
	if len(active) == 0 {
		return nil, errors.New("no eras are enabled")
	}
	return []any{uint64(active[len(active)-1].MaxMajorVersion)}, nil
}

// queryShelleyDRepStakeDistr answers GetDRepStakeDistr with the DRep stake
// distribution of the DRep pulser, which the boundary that opened the epoch
// fixed and the governance boundary snapshot records, optionally restricted
// to the given DReps.
func (ls *LedgerState) queryShelleyDRepStakeDistr(
	ctx context.Context,
	dreps []lcommon.Drep,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	_, snapshot, err := ls.epochBoundarySnapshot(txn, at, "GetDRepStakeDistr")
	if err != nil {
		return nil, err
	}
	distr := make(
		olocalstatequery.DRepStakeDistrResult,
		0,
		len(snapshot.DRepDistribution),
	)
	for _, entry := range snapshot.DRepDistribution {
		drep := lcommon.Drep{
			Type:       int(entry.DRepType),
			Credential: entry.Credential,
		}
		if len(dreps) > 0 && !slices.ContainsFunc(dreps, func(d lcommon.Drep) bool {
			return sameDRep(d, drep)
		}) {
			continue
		}
		distr = append(distr, olocalstatequery.DRepStakeDistrEntry{
			Drep:  drep,
			Stake: entry.Stake,
		})
	}
	enc, err := distr.MarshalCBOR()
	if err != nil {
		return nil, fmt.Errorf("encode DRep distribution: %w", err)
	}
	// MarshalCBOR writes the reply's one-element wrapper, which the
	// dispatcher adds itself.
	if len(enc) == 0 || enc[0] != 0x81 {
		return nil, errors.New("DRep distribution has no result wrapper")
	}
	return []any{cbor.RawMessage(enc[1:])}, nil
}

// sameDRep reports whether two DReps are the same; the predefined ones carry
// no credential.
func sameDRep(a, b lcommon.Drep) bool {
	if a.Type != b.Type {
		return false
	}
	if a.Type == lcommon.DrepTypeAbstain ||
		a.Type == lcommon.DrepTypeNoConfidence {
		return true
	}
	return bytes.Equal(a.Credential, b.Credential)
}

// queryShelleySPOStakeDistr answers GetSPOStakeDistr, optionally restricted
// to the given pools, with the pool distribution of the DRep pulser the
// boundary that opened the epoch started.
func (ls *LedgerState) queryShelleySPOStakeDistr(
	ctx context.Context,
	pools []ledger.PoolId,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	epoch, snapshot, err := ls.epochBoundarySnapshot(
		txn, at, "GetSPOStakeDistr",
	)
	if err != nil {
		return nil, err
	}
	distr, err := ls.pulserPoolDistribution(
		ctx, "GetSPOStakeDistr", epoch, snapshot, txn,
	)
	if err != nil {
		return nil, err
	}
	keys := make([]ledger.Blake2b224, 0, len(distr))
	for pool := range distr {
		if len(pools) > 0 && !slices.Contains(pools, ledger.PoolId(pool)) {
			continue
		}
		keys = append(keys, pool)
	}
	enc, err := encodePoolCoinMap(distr, keys)
	if err != nil {
		return nil, err
	}
	return []any{enc}, nil
}

// pulserPoolDistribution returns the DRep pulser's pool distribution: each
// pool's mark stake with the deposit of every proposal pending at the
// boundary added to the pool its return account delegates to. The boundary
// records it when a proposal is pending; without one it is the mark
// snapshot. A boundary that recorded none while a proposal was pending is
// refused.
func (ls *LedgerState) pulserPoolDistribution(
	ctx context.Context,
	name string,
	epoch models.Epoch,
	snapshot *models.GovernanceBoundarySnapshot,
	txn ledgerdb.Txn,
) (map[ledger.Blake2b224]uint64, error) {
	if len(snapshot.SPODistribution) > 0 {
		distr := make(
			map[ledger.Blake2b224]uint64, len(snapshot.SPODistribution),
		)
		for _, entry := range snapshot.SPODistribution {
			hash, err := lcommon.NewBlake2b224Checked(entry.PoolKeyHash)
			if err != nil {
				return nil, fmt.Errorf("recorded pool distribution: %w", err)
			}
			distr[hash] = entry.Stake
		}
		return distr, nil
	}
	pending, err := ls.boundaryProposals(ctx, epoch.StartSlot, txn)
	if err != nil {
		return nil, err
	}
	if len(pending) > 0 {
		return nil, queryNotAnswered(name, missingProposalDepositStake)
	}
	distr, err := ls.govStatePoolDistribution(epoch, txn)
	if err != nil {
		if errors.Is(err, ErrQueryNotAnswered) {
			return nil, queryNotAnswered(name, missingBoundaryPoolSnapshot)
		}
		return nil, err
	}
	return distr, nil
}

// encodePoolCoinMap encodes Map (KeyHash StakePool) Coin for keys as the
// ledger does: in key order, with the ledger's header rule.
func encodePoolCoinMap(
	distr map[ledger.Blake2b224]uint64,
	keys []ledger.Blake2b224,
) (cbor.RawMessage, error) {
	slices.SortFunc(keys, func(a, b ledger.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	pairs := make([][2][]byte, 0, len(keys))
	for _, pool := range keys {
		key, err := cbor.Encode(pool[:])
		if err != nil {
			return nil, err
		}
		value, err := cbor.Encode(distr[pool])
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, [2][]byte{key, value})
	}
	return encodeLedgerMap(pairs), nil
}

// queryShelleyRatifyState answers GetRatifyState with the outcome of the
// ratification the DRep pulser runs over the snapshot the boundary that
// opened the epoch took. Within the epoch a snapshot import began in, that
// is the ratify state the imported pulser holds. Otherwise, when the boundary
// ratified nothing, it is the enact state as the epoch began with the
// treasury zeroed, as the ratification pass leaves it, no enacted actions, the
// actions the boundary found expired and no delay. When the boundary
// ratified an action the enact state it produces is not recorded, so the
// query fails with ErrQueryNotAnswered.
func (ls *LedgerState) queryShelleyRatifyState(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	at, err := ls.tipQueryPoint(txn, at, "the ratify state")
	if err != nil {
		return nil, err
	}
	epoch, snapshot, err := ls.epochBoundarySnapshot(txn, at, "GetRatifyState")
	if err != nil {
		return nil, err
	}
	if len(snapshot.ImportedRatifyState) > 0 {
		return []any{cbor.RawMessage(snapshot.ImportedRatifyState)}, nil
	}
	if len(snapshot.Ratified) > 0 || snapshot.Delayed {
		return nil, queryNotAnswered(
			"GetRatifyState", missingRatifiedEnactState,
		)
	}
	enactState, err := ls.startingEnactState(ctx, at, txn, epoch)
	if err != nil {
		return nil, err
	}
	expired, err := encodeGovActionIdSet(snapshot.Expired)
	if err != nil {
		return nil, err
	}
	ratifyState, err := cbor.Encode([]any{
		enactState,
		[]olocalstatequery.GovActionState{},
		expired,
		false,
	})
	if err != nil {
		return nil, fmt.Errorf("encode ratify state: %w", err)
	}
	return []any{cbor.RawMessage(ratifyState)}, nil
}

// startingEnactState encodes the enact state a ratification pass over the
// epoch starts from, with the treasury and withdrawals a pass that ratifies
// nothing leaves. The committee, constitution, roots and protocol parameters
// change only at a boundary, so the ones at the tip are those of the epoch.
func (ls *LedgerState) startingEnactState(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
	epoch models.Epoch,
) (cbor.RawMessage, error) {
	roots, err := ls.govStateRoots(ctx, txn)
	if err != nil {
		return nil, err
	}
	committee, err := ls.govStateCommittee(ctx, txn)
	if err != nil {
		return nil, err
	}
	committeeRaw, err := olocalstatequery.EncodeCommittee(committee)
	if err != nil {
		return nil, fmt.Errorf("encode committee: %w", err)
	}
	constitution, err := ls.govStateConstitution(txn)
	if err != nil {
		return nil, err
	}
	current, prev, err := ls.govStatePParams(ctx, at, txn, epoch)
	if err != nil {
		return nil, err
	}
	return encodeEnactState(committeeRaw, constitution, current, prev, roots)
}

// queryShelleyFuturePParams answers GetFuturePParams with the protocol
// parameters the next boundary adopts, if any. The reference predicts them
// from the ratification outcome of the epoch: they are the enact state's
// parameters when an accepted action changes them, and none otherwise.
// Within the epoch a snapshot import began in, the imported value is
// answered. Otherwise, when the boundary ratified a parameter change or hard
// fork, the parameters it produces are not recorded, so the query fails with
// ErrQueryNotAnswered.
func (ls *LedgerState) queryShelleyFuturePParams(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	_, snapshot, err := ls.epochBoundarySnapshot(txn, at, "GetFuturePParams")
	if err != nil {
		return nil, err
	}
	if len(snapshot.FuturePParams) > 0 {
		return importedFuturePParams(snapshot.FuturePParams)
	}
	for _, ref := range snapshot.Ratified {
		proposal, err := ls.ledgerDB().GetGovernanceProposal(
			ctx, ref.TxHash, ref.ActionIndex, txn,
		)
		if err != nil {
			return nil, fmt.Errorf("get ratified proposal: %w", err)
		}
		if proposal == nil ||
			proposal.ActionType == uint8(lcommon.GovActionTypeParameterChange) ||
			proposal.ActionType == uint8(lcommon.GovActionTypeHardForkInitiation) {
			return nil, queryNotAnswered(
				"GetFuturePParams", missingRatifiedEnactState,
			)
		}
	}
	return []any{[]any{}}, nil
}

// importedFuturePParams answers GetFuturePParams from the ledger's
// FuturePParams an import recorded: [0], [1, pparams] or [2, [] | [pparams]].
func importedFuturePParams(raw []byte) (any, error) {
	var items []cbor.RawMessage
	if _, err := cbor.Decode(raw, &items); err != nil {
		return nil, fmt.Errorf("decode imported future parameters: %w", err)
	}
	if len(items) == 0 {
		return nil, errors.New("imported future parameters have no tag")
	}
	var tag uint64
	if _, err := cbor.Decode(items[0], &tag); err != nil {
		return nil, fmt.Errorf("decode imported future parameters: %w", err)
	}
	switch {
	case tag == 0 && len(items) == 1:
		return []any{[]any{}}, nil
	case tag == 1 && len(items) == 2:
		return []any{[]any{items[1]}}, nil
	case tag == 2 && len(items) == 2:
		return []any{items[1]}, nil
	default:
		return nil, fmt.Errorf(
			"imported future parameters have tag %d and %d fields",
			tag, len(items),
		)
	}
}

// queryShelleyStakePoolDefaultVote answers QueryStakePoolDefaultVote: the
// vote a pool's reward account delegation implies on actions it does not
// vote on. A reward account delegated to AlwaysAbstain abstains and one
// delegated to AlwaysNoConfidence votes no confidence; a pool that is not
// registered, an unregistered reward account and any other delegation vote
// no.
func (ls *LedgerState) queryShelleyStakePoolDefaultVote(
	ctx context.Context,
	pool ledger.PoolId,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	// The pool parameters are read as GetStakePoolParams reads them for the
	// same point and view.
	reply, err := ls.queryShelleyStakePoolParams(
		ctx, []ledger.PoolId{pool}, at, txn,
	)
	if err != nil {
		return nil, err
	}
	wrapped, ok := reply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, fmt.Errorf("stake pool parameters reply has shape %T", reply)
	}
	params, ok := wrapped[0].(map[ledger.PoolId]stakePoolParams)
	if !ok {
		return nil, fmt.Errorf("stake pool parameters hold %T", wrapped[0])
	}
	vote := olocalstatequery.DefaultVoteNo
	if p, ok := params[pool]; ok {
		ref, ok, err := rewardAccountCredential(p.RewardAccount)
		if err != nil {
			return nil, err
		}
		if ok {
			txn, release := ls.readTxn(ctx, txn)
			defer release()
			var accounts map[string]*models.Account
			if at.pinned() {
				accounts, err = ls.ledgerDB().GetAccountsByCredentialAtSlot(
					ctx, []models.StakeCredentialRef{ref}, at.Slot, txn,
				)
			} else {
				accounts, err = ls.ledgerDB().GetAccountsByCredential(
					ctx, []models.StakeCredentialRef{ref}, false, txn,
				)
			}
			if err != nil {
				return nil, err
			}
			if account := accounts[ref.MapKey()]; account != nil {
				switch account.DrepType {
				case models.DrepTypeAlwaysAbstain:
					vote = olocalstatequery.DefaultVoteAbstain
				case models.DrepTypeAlwaysNoConfidence:
					vote = olocalstatequery.DefaultVoteNoConfidence
				}
			}
		}
	}
	return []any{uint8(vote)}, nil
}

// rewardAccountCredential returns the stake credential of a reward address,
// whose header's high nibble is 0xe for a key hash and 0xf for a script hash.
func rewardAccountCredential(
	addr lcommon.Address,
) (models.StakeCredentialRef, bool, error) {
	raw, err := addr.Bytes()
	if err != nil {
		return models.StakeCredentialRef{}, false, err
	}
	if len(raw) != 29 {
		return models.StakeCredentialRef{}, false, nil
	}
	switch raw[0] >> 4 {
	case 0xe:
		return models.StakeCredentialRef{Tag: 0, Key: raw[1:]}, true, nil
	case 0xf:
		return models.StakeCredentialRef{Tag: 1, Key: raw[1:]}, true, nil
	default:
		return models.StakeCredentialRef{}, false, nil
	}
}

// queryShelleyDRepDelegations answers GetDRepDelegations with the stake
// credentials delegated to each DRep. When every requested DRep is a
// credential, the answer is each registered one's delegators, an empty set
// when it has none. When none is requested, or AlwaysAbstain or
// AlwaysNoConfidence is, it is the DRep of every registered account with a
// voting delegation, restricted to the requested DReps; a DRep no account
// delegates to is absent.
func (ls *LedgerState) queryShelleyDRepDelegations(
	ctx context.Context,
	dreps []lcommon.Drep,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	credentialsOnly := len(dreps) > 0
	creds := make([]lcommon.Credential, 0, len(dreps))
	for _, drep := range dreps {
		if drep.Type != lcommon.DrepTypeAddrKeyHash &&
			drep.Type != lcommon.DrepTypeScriptHash {
			credentialsOnly = false
			break
		}
		creds = append(creds, lcommon.Credential{
			CredType:   uint(drep.Type), //nolint:gosec // 0 or 1
			Credential: lcommon.NewBlake2b224(drep.Credential),
		})
	}
	var entries []drepDelegators
	var err error
	if credentialsOnly {
		entries, err = ls.registeredDRepDelegators(ctx, creds, at, txn)
	} else {
		entries, err = ls.accountDRepDelegators(ctx, dreps, at, txn)
	}
	if err != nil {
		return nil, err
	}
	enc, err := encodeDRepDelegations(entries)
	if err != nil {
		return nil, err
	}
	return []any{cbor.RawMessage(enc)}, nil
}

// drepDelegators is one DRep and the stake credentials delegated to it.
type drepDelegators struct {
	drep       lcommon.Drep
	delegators []olocalstatequery.StakeCredential
}

// registeredDRepDelegators returns the delegators of each registered DRep
// among creds, from their DRep state.
func (ls *LedgerState) registeredDRepDelegators(
	ctx context.Context,
	creds []lcommon.Credential,
	at QueryPoint,
	txn ledgerdb.Txn,
) ([]drepDelegators, error) {
	reply, err := ls.queryShelleyDRepState(ctx, creds, at, txn)
	if err != nil {
		return nil, err
	}
	states, err := drepStateFromReply(reply)
	if err != nil {
		return nil, err
	}
	out := make([]drepDelegators, 0, len(states))
	for cred, state := range states {
		out = append(out, drepDelegators{
			drep: lcommon.Drep{
				Type:       int(cred.Tag), //nolint:gosec // 0 or 1
				Credential: cred.Bytes.Bytes(),
			},
			delegators: state.Delegators,
		})
	}
	return out, nil
}

// accountDRepDelegators groups every registered account with a voting
// delegation by its DRep, keeping the DReps in filter when it is not empty.
// The registered accounts are listed as they stand, so a pinned point is
// answered only at the tip.
func (ls *LedgerState) accountDRepDelegators(
	ctx context.Context,
	filter []lcommon.Drep,
	at QueryPoint,
	txn ledgerdb.Txn,
) ([]drepDelegators, error) {
	if _, err := ls.tipQueryPoint(txn, at, "the DRep delegations"); err != nil {
		return nil, err
	}
	refs, err := ls.ledgerDB().GetActiveAccountCredentials(txn)
	if err != nil {
		return nil, err
	}
	byDRep := make(map[string]*drepDelegators)
	for start := 0; start < len(refs); start += allDRepDelegatorsBatchSize {
		batch := refs[start:min(start+allDRepDelegatorsBatchSize, len(refs))]
		accounts, err := ls.ledgerDB().GetAccountsByCredential(
			ctx, batch, false, txn,
		)
		if err != nil {
			return nil, err
		}
		for _, ref := range batch {
			account := accounts[ref.MapKey()]
			if account == nil || account.DrepType > models.DrepTypeAlwaysNoConfidence {
				continue
			}
			drep := lcommon.Drep{Type: int(account.DrepType)} //nolint:gosec // at most 3
			if account.DrepType <= models.DrepTypeScriptHash {
				if len(account.Drep) == 0 {
					continue
				}
				drep.Credential = account.Drep
			}
			if len(filter) > 0 && !slices.ContainsFunc(filter, func(d lcommon.Drep) bool {
				return sameDRep(d, drep)
			}) {
				continue
			}
			credential, err := lcommon.NewBlake2b224Checked(ref.Key)
			if err != nil {
				return nil, fmt.Errorf("drep delegator: %w", err)
			}
			key := string(append([]byte{byte(drep.Type & 0x3)}, drep.Credential...))
			entry := byDRep[key]
			if entry == nil {
				entry = &drepDelegators{drep: drep}
				byDRep[key] = entry
			}
			entry.delegators = append(entry.delegators, olocalstatequery.StakeCredential{
				Tag:   uint64(ref.Tag),
				Bytes: credential,
			})
		}
	}
	out := make([]drepDelegators, 0, len(byDRep))
	for _, entry := range byDRep {
		out = append(out, *entry)
	}
	return out, nil
}

// encodeDRepDelegations encodes Map DRep (Set (Credential Staking)) as the
// ledger does: the DReps in DRep's Ord order (key hash, script hash,
// AlwaysAbstain, AlwaysNoConfidence, a credential compared bytewise within
// its type), each set tagged 258 with its credentials in Credential's Ord
// order (script hashes before key hashes), and a header of either kind
// indefinite above 23 entries.
func encodeDRepDelegations(entries []drepDelegators) ([]byte, error) {
	slices.SortFunc(entries, func(a, b drepDelegators) int {
		if c := cmp.Compare(a.drep.Type, b.drep.Type); c != 0 {
			return c
		}
		return bytes.Compare(a.drep.Credential, b.drep.Credential)
	})
	pairs := make([][2][]byte, 0, len(entries))
	for _, entry := range entries {
		key, err := cbor.Encode(entry.drep)
		if err != nil {
			return nil, fmt.Errorf("encode DRep: %w", err)
		}
		creds := slices.Clone(entry.delegators)
		slices.SortFunc(creds, compareLedgerCredential)
		items := make([][]byte, 0, len(creds))
		for _, cred := range creds {
			enc, err := cbor.Encode(cred)
			if err != nil {
				return nil, fmt.Errorf("encode delegator: %w", err)
			}
			items = append(items, enc)
		}
		pairs = append(pairs, [2][]byte{key, encodeLedgerSet(items)})
	}
	return encodeLedgerMap(pairs), nil
}

// compareLedgerCredential orders credentials as Credential's derived Ord
// does: ScriptHashObj (tag 1) before KeyHashObj (tag 0), then by hash.
func compareLedgerCredential(a, b olocalstatequery.StakeCredential) int {
	if a.Tag != b.Tag {
		return cmp.Compare(b.Tag, a.Tag)
	}
	return bytes.Compare(a.Bytes[:], b.Bytes[:])
}

// encodeGovActionIdSet encodes a set of governance action IDs as the ledger
// does: tagged 258, in GovActionId's Ord order (transaction ID bytewise, then
// index).
func encodeGovActionIdSet(
	refs []models.GovernanceActionRef,
) (cbor.RawMessage, error) {
	sorted := slices.Clone(refs)
	slices.SortFunc(sorted, func(a, b models.GovernanceActionRef) int {
		if c := bytes.Compare(a.TxHash, b.TxHash); c != 0 {
			return c
		}
		return cmp.Compare(a.ActionIndex, b.ActionIndex)
	})
	items := make([][]byte, 0, len(sorted))
	for _, ref := range sorted {
		id, err := lcommon.NewGovActionId(ref.TxHash, ref.ActionIndex)
		if err != nil {
			return nil, fmt.Errorf("governance action id: %w", err)
		}
		enc, err := cbor.Encode(id)
		if err != nil {
			return nil, fmt.Errorf("encode governance action id: %w", err)
		}
		items = append(items, enc)
	}
	return encodeLedgerSet(items), nil
}

// encodeLedgerMap joins encoded key-value pairs, in the order given, into a
// map with the ledger's header rule.
func encodeLedgerMap(pairs [][2][]byte) []byte {
	var buf bytes.Buffer
	indefinite := len(pairs) > ledgerLengthThreshold
	if indefinite {
		buf.WriteByte(0xbf)
	} else {
		buf.WriteByte(0xa0 | byte(len(pairs)&0x1f))
	}
	for _, pair := range pairs {
		buf.Write(pair[0])
		buf.Write(pair[1])
	}
	if indefinite {
		buf.WriteByte(0xff)
	}
	return buf.Bytes()
}

// encodeLedgerSet joins encoded items, in the order given, into a set tagged
// 258 with the ledger's header rule.
func encodeLedgerSet(items [][]byte) []byte {
	var buf bytes.Buffer
	// Tag 258 is a major type 6 head with a two-byte argument.
	buf.Write([]byte{0xd9, byte(cborTagSet >> 8), byte(cborTagSet & 0xff)})
	indefinite := len(items) > ledgerLengthThreshold
	if indefinite {
		buf.WriteByte(0x9f)
	} else {
		buf.WriteByte(0x80 | byte(len(items)&0x1f))
	}
	for _, item := range items {
		buf.Write(item)
	}
	if indefinite {
		buf.WriteByte(0xff)
	}
	return buf.Bytes()
}
