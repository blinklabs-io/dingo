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
	"context"
	"encoding/hex"
	"fmt"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gshelley "github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// blsKeyMinProtocolMajor is the protocol version from which the ledger
// encodes a pool's registered BLS voting key in StakePoolParams.
const blsKeyMinProtocolMajor = 12

// setTagMinProtocolMajor is the protocol version from which the ledger writes
// a set with the tag 258. Below it the ledger decodes a set as a plain array
// and refuses the tag.
const setTagMinProtocolMajor = 9

// poolParamsEncodingAt derives, from the era of the ledger state a query at at
// reads, how the ledger writes StakePoolParams and StakePoolState: whether
// their sets (the owners and the delegators) carry the set tag and whether the
// BLS voting key is present. The reference encodes by the era the state is in,
// at the era's lowest protocol version, so the protocol parameters stored for
// the epoch, which may be missing or unreadable, play no part. A query that
// passed the era check uses the era the check accepted, so an era transition
// after the check cannot change the encoding; a handler called without the
// check reads the era itself.
func (ls *LedgerState) poolParamsEncodingAt(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (tagSets bool, includeBlsKey bool, err error) {
	era, checked := ctx.Value(queryEraKey{}).(*eras.EraDesc)
	if !checked {
		era, err = ls.queryLedgerEra(ctx, at, txn)
		if err != nil {
			return false, false, err
		}
	}
	return era.MinMajorVersion >= setTagMinProtocolMajor,
		era.MinMajorVersion >= blsKeyMinProtocolMajor,
		nil
}

// stakePoolParams is the ledger's StakePoolParams record. The owners are in
// ascending order, a tag-258 set from protocol version 9 and a plain array
// before it; the margin is a tag-30 rational at every version, an absent
// metadata is null, and empty owner and relay lists are empty arrays rather
// than null. A non-nil BlsKey is spliced in as the third element, making a
// ten-element array; it is set only from protocol version 12, and only for
// parameters the ledger holds as a registration certificate (future
// parameters), never for ones converted back from the stored pool state.
type stakePoolParams struct {
	Operator      lcommon.Blake2b224
	VrfKeyHash    lcommon.Blake2b256
	Pledge        uint64
	Cost          uint64
	Margin        *cbor.Rat
	RewardAccount lcommon.Address
	Owners        *cbor.SetType[lcommon.Blake2b224]
	Relays        []lcommon.PoolRelay
	Metadata      *lcommon.PoolMetadata
	BlsKey        *lcommon.LeiosKey
}

// MarshalCBOR encodes the record as a flat array, omitting the BLS key
// element when the pool has none.
func (p stakePoolParams) MarshalCBOR() ([]byte, error) {
	fields := []any{p.Operator, p.VrfKeyHash}
	if p.BlsKey != nil {
		fields = append(fields, p.BlsKey)
	}
	fields = append(
		fields,
		p.Pledge,
		p.Cost,
		p.Margin,
		p.RewardAccount,
		p.Owners,
		p.Relays,
		p.Metadata,
	)
	return cbor.Encode(fields)
}

// newStakePoolParams adapts a registration certificate. rewardAccount is
// passed separately because the certificate keeps only the key hash of the
// reward account, not its credential type. tagOwners selects the set tag,
// which node-to-client results carry and the Shelley-version genesis
// encoding does not.
func newStakePoolParams(
	cert *lcommon.PoolRegistrationCertificate,
	rewardAccount lcommon.Address,
	tagOwners bool,
) stakePoolParams {
	margin := cbor.Rat{Rat: big.NewRat(0, 1)}
	if cert.Margin.Rat != nil {
		margin = cbor.Rat(cert.Margin)
	}
	owners := slices.Clone(cert.PoolOwners)
	slices.SortFunc(owners, func(a, b lcommon.AddrKeyHash) int {
		return bytes.Compare(a[:], b[:])
	})
	ownerHashes := make([]lcommon.Blake2b224, 0, len(owners))
	for _, owner := range owners {
		ownerHashes = append(ownerHashes, lcommon.Blake2b224(owner))
	}
	ownerSet := cbor.NewSetType(ownerHashes, tagOwners)
	relays := make([]lcommon.PoolRelay, 0, len(cert.Relays))
	relays = append(relays, cert.Relays...)
	return stakePoolParams{
		Operator:      lcommon.Blake2b224(cert.Operator),
		VrfKeyHash:    lcommon.Blake2b256(cert.VrfKeyHash),
		Pledge:        cert.Pledge,
		Cost:          cert.Cost,
		Margin:        &margin,
		RewardAccount: rewardAccount,
		Owners:        &ownerSet,
		Relays:        relays,
		Metadata:      cert.PoolMetadata,
		BlsKey:        cert.LeiosKey,
	}
}

// rewardAccountAddress builds the reward address a pool registration names.
func rewardAccountAddress(
	networkID uint8,
	credentialTag uint8,
	keyHash lcommon.AddrKeyHash,
) (lcommon.Address, error) {
	addrType := uint8(lcommon.AddressTypeNoneKey)
	if credentialTag == 1 {
		addrType = lcommon.AddressTypeNoneScript
	}
	return lcommon.NewAddressFromParts(addrType, networkID, nil, keyHash[:])
}

// stakePoolParamsFromRegistration builds the ledger's StakePoolParams from a
// stored registration row. tagOwners writes the owners as a tagged set.
// includeBlsKey splices in the registered BLS voting key, which the ledger
// only encodes from protocol version 12.
func stakePoolParamsFromRegistration(
	reg *models.PoolRegistration,
	networkID uint8,
	tagOwners bool,
	includeBlsKey bool,
) (stakePoolParams, error) {
	cert, err := poolRegistrationCertificate(&models.Pool{
		PoolKeyHash:   reg.PoolKeyHash,
		VrfKeyHash:    reg.VrfKeyHash,
		RewardAccount: reg.RewardAccount,
		Margin:        reg.Margin,
		Pledge:        reg.Pledge,
		Cost:          reg.Cost,
	}, reg)
	if err != nil {
		return stakePoolParams{}, err
	}
	if includeBlsKey &&
		len(reg.LeiosKeyPublic) > 0 &&
		len(reg.LeiosKeyPossessionProof) > 0 {
		cert.LeiosKey = &lcommon.LeiosKey{
			PublicKey:       slices.Clone(reg.LeiosKeyPublic),
			PossessionProof: slices.Clone(reg.LeiosKeyPossessionProof),
		}
	}
	rewardAccount, err := rewardAccountAddress(
		networkID,
		reg.RewardAccountCredentialTag,
		cert.RewardAccount,
	)
	if err != nil {
		return stakePoolParams{}, fmt.Errorf(
			"pool %x reward account: %w",
			reg.PoolKeyHash,
			err,
		)
	}
	return newStakePoolParams(cert, rewardAccount, tagOwners), nil
}

// queryShelleyStakePoolParams answers GetStakePoolParams: the parameters in
// effect for each requested pool that is currently registered, as the
// nine-element record in every era, without a registered BLS key. A
// re-registration made during the current epoch is the ledger's future
// parameters until the next epoch boundary, so it is not reported yet. Pools
// that are not registered are omitted, and an empty request yields an empty
// map.
//
// A pinned at answers for that block: its epoch, the registrations added at
// or before it, and the era of its epoch. A point no epoch record covers
// fails with ErrHistoricalStateUnavailable. An unpinned query
// through a held query view answers for the tip and epoch the view froze, and
// one without a view answers from the live epoch and tip.
func (ls *LedgerState) queryShelleyStakePoolParams(
	ctx context.Context,
	poolIds []ledger.PoolId,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	return ls.stakePoolParams(ctx, poolIds, at, txn, txn != nil)
}

// stakePoolParams answers GetStakePoolParams in txn. held says whether txn is
// a held query view's; one a direct query opened itself answers, as one
// without a transaction does, from the live epoch and tip.
func (ls *LedgerState) stakePoolParams(
	ctx context.Context,
	poolIds []ledger.PoolId,
	at QueryPoint,
	txn ledgerdb.Txn,
	held bool,
) (any, error) {
	result := make(map[ledger.PoolId]stakePoolParams, len(poolIds))
	if len(poolIds) == 0 {
		return []any{result}, nil
	}
	// The era is the one the dispatcher checked the query in. The ledger
	// answers by converting the stored pool state back to parameters, and the
	// state keeps no proof of possession, so the BLS key is never included
	// (cardano-ledger stakePoolStateToStakePoolParams).
	tagSets, _, err := ls.poolParamsEncodingAt(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	consensus, live := ls.loadStateSnapshots()
	epoch := consensus.currentEpoch
	tipSlot := live.currentTip.Point.Slot
	if at.pinned() || held {
		// A pinned point, or a held view's snapshot, answers for its own
		// tip and the epoch containing it rather than the live ones.
		var release func()
		txn, release = ls.readTxn(ctx, txn)
		defer release()
		tip, row, err := ls.epochAtPoint(at, txn)
		if err != nil {
			return nil, err
		}
		if row != nil {
			epoch = *row
		} else if at.pinned() {
			return nil, errEpochNotResolved(at)
		}
		tipSlot = tip.Point.Slot
	} else {
		var release func()
		txn, release = ls.readTxn(ctx, txn)
		defer release()
	}
	networkID := uint8(ls.NewView(txn).NetworkId()) // #nosec G115 -- 0 or 1
	keyHashes := make([]lcommon.PoolKeyHash, 0, len(poolIds))
	for _, poolId := range poolIds {
		keyHashes = append(keyHashes, lcommon.PoolKeyHash(poolId))
	}
	regs, err := ls.ledgerDB().GetPoolRegistrationsAppliedEffectiveForEpoch(
		keyHashes,
		epoch.StartSlot,
		epoch.EpochId,
		tipSlot,
		txn,
	)
	if err != nil {
		return nil, err
	}
	for i := range regs {
		reg := &regs[i]
		params, err := stakePoolParamsFromRegistration(
			reg,
			networkID,
			tagSets,
			false,
		)
		if err != nil {
			return nil, err
		}
		result[ledger.PoolId(params.Operator)] = params
	}
	return []any{result}, nil
}

// shelleyExtraConfigCBOR encodes the genesis injection data as the ledger's
// StrictMaybe ShelleyExtraConfig: an empty array when there is none, else a
// one-element array holding the record of initial funds, stake pools and
// stake credentials. Each member is an embedded InjectionData, [2, map].
//
// The values come from a copy of the genesis without its base funds and
// staking, so the exported genesis accessors yield only the injected entries.
func shelleyExtraConfigCBOR(
	genesis *gshelley.ShelleyGenesis,
	networkID uint8,
) (cbor.RawMessage, error) {
	if genesis.ExtraConfig == nil {
		return cbor.Encode([]any{})
	}
	injected := *genesis
	injected.InitialFunds = nil
	injected.Staking = gshelley.GenesisStaking{}

	utxos, err := injected.GenesisUtxos()
	if err != nil {
		return nil, err
	}
	funds := make(map[cbor.ByteString]uint64, len(utxos))
	for _, utxo := range utxos {
		addr := utxo.Output.Address()
		addrBytes, err := addr.Bytes()
		if err != nil {
			return nil, err
		}
		funds[cbor.NewByteString(addrBytes)] = utxo.Output.Amount().Uint64()
	}

	certs, delegations, err := initialPools(&injected)
	if err != nil {
		return nil, err
	}
	pools := make(map[lcommon.Blake2b224]stakePoolParams, len(certs))
	for _, cert := range certs {
		rewardAccount, err := rewardAccountAddress(
			networkID,
			0,
			cert.RewardAccount,
		)
		if err != nil {
			return nil, err
		}
		pools[lcommon.Blake2b224(cert.Operator)] = newStakePoolParams(
			&cert,
			rewardAccount,
			false,
		)
	}
	credentials := make(map[lcommon.Blake2b224]lcommon.Blake2b224)
	for poolID, addrs := range delegations {
		poolHash, err := hex.DecodeString(poolID)
		if err != nil {
			return nil, err
		}
		for _, addr := range addrs {
			credentials[addr.StakeKeyHash()] = lcommon.NewBlake2b224(poolHash)
		}
	}

	extra := genesis.ExtraConfig
	return cbor.Encode([]any{
		[]any{
			injectionData(extra.InitialFunds.Data != nil, funds),
			injectionData(extra.StakePools.Data != nil, pools),
			injectionData(extra.StakeCredentials.Data != nil, credentials),
		},
	})
}

// injectionData wraps entries as an embedded InjectionData, [2, map], or as
// NoInjection, [0], when the genesis has no data for the section.
func injectionData[M ~map[K]V, K comparable, V any](
	present bool,
	entries M,
) []any {
	if !present {
		return []any{0}
	}
	return []any{2, entries}
}
