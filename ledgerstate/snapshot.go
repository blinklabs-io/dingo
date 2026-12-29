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
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ErrLedgerDirNotFound is returned when the ledger directory cannot
// be located within an extracted snapshot.
var ErrLedgerDirNotFound = errors.New("ledger directory not found")

// ErrByronSnapshotUnsupported is returned for a snapshot whose current era is
// Byron.
var ErrByronSnapshotUnsupported = errors.New(
	"snapshot is in the Byron era: Byron ledger states are not supported",
)

// ErrPreConwaySnapshotUnsupported is returned for a snapshot that is not
// importable from before Conway: one in Shelley through Alonzo, or a Babbage
// one with a pending protocol-parameter update, a pending move of
// instantaneous rewards or a pending genesis delegation, or that cannot be
// read, or whose genesis delegates are not the Shelley
// genesis ones (see RawLedgerState.RequireGenesisDelegates). The import reads
// none of these, so it would drop an update, a reward or pot transfer, or a
// delegation the snapshot's ledger had already agreed on. A Babbage state
// with none of them imports, as do Conway and later states.
var ErrPreConwaySnapshotUnsupported = errors.New(
	"snapshot is in a pre-Conway era that cannot be imported: only a " +
		"Babbage state with no pending protocol-parameter update, " +
		"instantaneous rewards or genesis delegation, and Conway and " +
		"later states, can be imported",
)

// parseSnapshotData decodes the snapshot CBOR data. It handles both
// the legacy format (ExtLedgerState directly) and the UTxO-HD format
// where a version wrapper precedes the state:
//   - Legacy: [<LedgerState>, <HeaderState>]
//   - UTxO-HD: [<version>, [<LedgerState>, <HeaderState>]]
func parseSnapshotData(data []byte) (*RawLedgerState, error) {
	outer, isUTxOHD, err := decodeExtLedgerState(data)
	if err != nil {
		return nil, err
	}

	// Extract all era boundaries from the telescope before
	// navigating to the current era. This gives us the full
	// epoch history needed for SlotToTime/TimeToSlot.
	telescopeData := cbor.RawMessage(outer[0])
	var boundsWarning error
	eraBounds, boundsErr := extractAllEraBounds(telescopeData)
	if boundsErr != nil {
		// Preserve the parsing failure so import can reject the snapshot
		// before mutating the database.
		boundsWarning = boundsErr
		eraBounds = nil
	}

	// Navigate the HardFork telescope to find the current era
	eraIndex, currentState, err := navigateTelescope(
		telescopeData,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"navigating telescope: %w",
			err,
		)
	}

	// A Byron ledger state is not Shelley-shaped and carries the Byron
	// update state a node would have to restore its adopted parameters from,
	// which nothing here reads.
	if eraIndex == EraByron {
		return nil, ErrByronSnapshotUnsupported
	}
	if eraIndex < EraBabbage {
		return nil, fmt.Errorf(
			"%w (current era %s)",
			ErrPreConwaySnapshotUnsupported,
			EraName(eraIndex),
		)
	}
	// Babbage is imported only when its ledger state is shown to hold no
	// pending update proposal, no future parameters, no pending move of
	// instantaneous rewards and no pending genesis delegation.
	var genDelegs map[string]GenesisDelegate
	if eraIndex < EraConway {
		err := requireNoPendingPParamsUpdate(eraIndex, currentState)
		if err == nil {
			genDelegs, err = preConwayDStateEffects(eraIndex, currentState)
		}
		if err != nil {
			return nil, fmt.Errorf(
				"%w (current era %s): %w",
				ErrPreConwaySnapshotUnsupported,
				EraName(eraIndex),
				err,
			)
		}
	}

	// Parse the current era's state
	result, err := parseCurrentEra(eraIndex, currentState)
	if err != nil {
		// A pre-Conway state the import cannot read is unimportable like
		// any other, so a bootstrap replays it.
		if eraIndex < EraConway {
			return nil, fmt.Errorf(
				"%w (current era %s): %w",
				ErrPreConwaySnapshotUnsupported, EraName(eraIndex), err,
			)
		}
		return nil, err
	}
	result.UTxOHD = isUTxOHD
	result.GenDelegs = genDelegs

	result.EraBounds = eraBounds
	result.EraBoundsWarning = boundsWarning

	// Extract nonces from the HeaderState (outer[1]).
	// HeaderState = [WithOrigin AnnTip, ChainDepState telescope]
	nonces, nonceErr := parsePraosNonces(outer[1])
	if nonceErr != nil {
		// Like its era state, a pre-Conway HeaderState the import cannot
		// read leaves the state unimportable, so a bootstrap replays it.
		if result.EraIndex >= EraShelley && result.EraIndex < EraConway {
			return nil, fmt.Errorf(
				"%w (current era %s): extracting Praos HeaderState: %w",
				ErrPreConwaySnapshotUnsupported,
				EraName(result.EraIndex), nonceErr,
			)
		}
		if result.EraIndex >= EraShelley {
			return nil, fmt.Errorf(
				"extracting Praos HeaderState: %w", nonceErr,
			)
		}
		slog.Debug("nonce extraction skipped for pre-Praos state")
	} else if nonces != nil {
		result.EpochNonce = nonces.EpochNonce
		result.EvolvingNonce = nonces.EvolvingNonce
		result.CandidateNonce = nonces.CandidateNonce
		result.LastEpochBlockNonce = nonces.LastEpochBlockNonce
		result.OpCertCounters = nonces.OpCertCounters
	}

	// The import parses the deferred payloads only once a bootstrap has
	// chosen it over a ledger replay, so a pre-Conway state that would fail
	// there is refused here, while a bootstrap can still replay it.
	if result.EraIndex < EraConway {
		if err := validatePreConwayContents(result); err != nil {
			return nil, fmt.Errorf(
				"%w (current era %s): %w",
				ErrPreConwaySnapshotUnsupported,
				EraName(result.EraIndex), err,
			)
		}
	}

	return result, nil
}

// validatePreConwayContents runs the import's checks that need neither the
// node configuration nor the database, including its refusal of era bounds
// that could not be extracted, and decodes the NonMyopic the import
// otherwise reads only after its first write.
func validatePreConwayContents(state *RawLedgerState) error {
	if state.EraBoundsWarning != nil {
		return fmt.Errorf(
			"extracting era bounds: %w", state.EraBoundsWarning,
		)
	}
	if err := validateStateContents(state); err != nil {
		return err
	}
	if len(state.NonMyopicData) > 0 {
		if _, _, err := decodeImportedNonMyopic(
			state.NonMyopicData, state.Epoch,
		); err != nil {
			return err
		}
	}
	return nil
}

// parseCurrentEra decodes the current era wrapper and extracts the
// NewEpochState fields.
func parseCurrentEra(
	eraIndex int,
	data []byte,
) (*RawLedgerState, error) {
	eraBoundSlot, eraBoundEpoch, tip, nes, epoch, err := parseNewEpochStateHead(
		data,
	)
	if err != nil {
		return nil, err
	}

	// nesBprev and nesBcur. Both are mandatory strict fields of
	// NewEpochState, so the length check in parseNewEpochStateHead already
	// guarantees they are present, and a map that will not decode means
	// this is not a NewEpochState rather than a snapshot that omits them.
	blocksPrev, err := parseBlocksMade(nes[1])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding blocks made in previous epoch: %w",
			err,
		)
	}
	blocksCur, err := parseBlocksMade(nes[2])
	if err != nil {
		return nil, fmt.Errorf("decoding blocks made in current epoch: %w", err)
	}

	// EpochState = [AccountState, LedgerState, SnapShots, NonMyopic]
	es, err := decodeRawArray(nes[3])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding EpochState: %w",
			err,
		)
	}
	if len(es) < 4 {
		return nil, fmt.Errorf(
			"EpochState has %d elements, expected at least 4",
			len(es),
		)
	}

	// AccountState = [treasury, reserves]
	var acctState []uint64
	if _, err := cbor.Decode(es[0], &acctState); err != nil {
		return nil, fmt.Errorf(
			"decoding AccountState: %w",
			err,
		)
	}
	if len(acctState) < 2 {
		return nil, fmt.Errorf(
			"AccountState has %d elements, expected at least 2",
			len(acctState),
		)
	}
	treasury := acctState[0]
	reserves := acctState[1]

	// LedgerState_inner = [CertState, UTxOState]
	// Haskell encodes CertState first for sharing optimization.
	ls, err := decodeRawArray(es[1])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding inner LedgerState: %w",
			err,
		)
	}
	if len(ls) < 2 {
		return nil, fmt.Errorf(
			"inner LedgerState has %d elements, expected 2",
			len(ls),
		)
	}

	// UTxOState = [UTxO, deposited, fees, GovState, InstantStake, donation]
	utxoState, err := decodeRawArray(ls[1])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding UTxOState: %w",
			err,
		)
	}
	if len(utxoState) < 1 {
		return nil, fmt.Errorf(
			"UTxOState has %d elements, expected at least 1",
			len(utxoState),
		)
	}

	// UTxOState[2] (utxosFees) is ssFee plus the fees this epoch has
	// collected up to and including the snapshot's anchor block, not a
	// partial "so far" total in isolation -- cardano-ledger's NEWEPOCH rule
	// subtracts ssFee out of it and SNAP resets ssFee from it every epoch, so
	// it only ever grows across a single epoch's ssFee baseline. It is one
	// of the three addends of the reward pot (see ledger/rewards: the pot is
	// incentives + fees), so a reward round computed without it understates
	// every pool's reward. Decoding it is what lets a Mithril bootstrap seed
	// a complete RewardAdaPots row rather than a partial one, and lets
	// seedImportedRewardBasis recover the epoch's pre-anchor fee pot as
	// utxosFees minus ssFee. Older eras may carry a shorter array, so its
	// absence is tolerated and left at zero.
	var fees uint64
	if len(utxoState) > 2 {
		if _, err := cbor.Decode(utxoState[2], &fees); err != nil {
			return nil, fmt.Errorf("decoding UTxOState fees: %w", err)
		}
	}

	// UTxOState[5] (utxosDonation) is the treasury donations collected
	// this epoch up to and including the anchor block. Conway's EPOCH rule
	// moves it into the treasury at the next boundary and zeroes it, so a
	// bootstrap that drops it leaves that boundary's treasury short. Absent
	// in shorter arrays, where it is zero.
	var donation uint64
	if len(utxoState) > 5 {
		if _, err := cbor.Decode(utxoState[5], &donation); err != nil {
			return nil, fmt.Errorf("decoding UTxOState donation: %w", err)
		}
	}

	result := &RawLedgerState{
		EraIndex:      eraIndex,
		Epoch:         epoch,
		Tip:           tip,
		Treasury:      treasury,
		Reserves:      reserves,
		Fees:          fees,
		Donation:      donation,
		EraBoundSlot:  eraBoundSlot,
		EraBoundEpoch: eraBoundEpoch,
		UTxOData:      utxoState[0], // The UTxO map
		CertStateData: ls[0],        // [VState, PState, DState]
		SnapShotsData: es[2],        // mark/set/go
		NonMyopicData: es[3],        // pool likelihoods and reward pot
		BlocksPrev:    blocksPrev,
		BlocksCur:     blocksCur,
	}
	result.PoolDistrData = poolDistrData(nes)
	if result.PoolDistrData == nil {
		derived, err := derivePoolDistrFromSetSnapshot(result.SnapShotsData)
		if err != nil {
			return nil, fmt.Errorf(
				"deriving active pool distribution: %w", err,
			)
		}
		result.PoolDistrData = derived
	}

	// GovState (index 3 in UTxOState)
	if len(utxoState) > 3 {
		result.GovStateData = utxoState[3]
		pparamsData, prevPParamsData, pparamsErr := extractPParamsData(
			eraIndex,
			utxoState[3],
		)
		if pparamsErr != nil {
			return nil, fmt.Errorf(
				"extracting protocol parameters: %w",
				pparamsErr,
			)
		}
		result.PParamsData = pparamsData
		result.PrevPParamsData = prevPParamsData
	}

	return result, nil
}

// parseTip decodes the tip from a ShelleyLedgerState.
//
// The tip uses the WithOrigin encoding:
//   - Origin (genesis): empty array []
//   - At tip: [ShelleyTip] where ShelleyTip = [slot, blockNo, hash]
//
// Legacy format may encode directly as [slot, hash].
func parseTip(data cbor.RawMessage) (*SnapshotTip, error) {
	var tipArr []cbor.RawMessage
	if _, err := cbor.Decode(data, &tipArr); err != nil {
		return nil, fmt.Errorf("decoding tip: %w", err)
	}

	// WithOrigin encoding: empty array = Origin.
	// Mithril snapshots should always have a tip; Origin
	// means no blocks have been applied which is invalid.
	if len(tipArr) == 0 {
		return nil, errors.New("tip is Origin (empty)")
	}

	// WithOrigin At: array(1) containing the ShelleyTip
	if len(tipArr) == 1 {
		var innerTip []cbor.RawMessage
		if _, err := cbor.Decode(
			tipArr[0], &innerTip,
		); err != nil {
			return nil, fmt.Errorf(
				"decoding ShelleyTip: %w", err,
			)
		}
		// ShelleyTip = [slot, blockNo, hash]
		if len(innerTip) < 3 {
			return nil, fmt.Errorf(
				"ShelleyTip has %d elements, expected 3",
				len(innerTip),
			)
		}
		var slot uint64
		if _, err := cbor.Decode(
			innerTip[0], &slot,
		); err != nil {
			return nil, fmt.Errorf(
				"decoding tip slot: %w", err,
			)
		}
		var blockHash []byte
		if _, err := cbor.Decode(
			innerTip[2], &blockHash,
		); err != nil {
			return nil, fmt.Errorf(
				"decoding tip hash: %w", err,
			)
		}
		return &SnapshotTip{
			Slot:      slot,
			BlockHash: blockHash,
		}, nil
	}

	// Legacy format: [slot, hash] directly
	if len(tipArr) < 2 {
		return nil, fmt.Errorf(
			"legacy tip has %d elements, expected at least 2",
			len(tipArr),
		)
	}
	var slot uint64
	if _, err := cbor.Decode(
		tipArr[0], &slot,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding tip slot: %w", err,
		)
	}
	var blockHash []byte
	if _, err := cbor.Decode(
		tipArr[1], &blockHash,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding tip hash: %w", err,
		)
	}
	return &SnapshotTip{
		Slot:      slot,
		BlockHash: blockHash,
	}, nil
}

// parseBound decodes a telescope Bound from CBOR. The Haskell type is:
//
//	Bound = [RelativeTime, SlotNo, EpochNo]
//
// Returns the slot and epoch from the bound.
func parseBound(data []byte) (uint64, uint64, error) {
	var boundArr []cbor.RawMessage
	if _, err := cbor.Decode(data, &boundArr); err != nil {
		return 0, 0, fmt.Errorf("decoding bound array: %w", err)
	}
	if len(boundArr) < 3 {
		return 0, 0, fmt.Errorf(
			"bound has %d elements, expected 3",
			len(boundArr),
		)
	}
	// boundArr[0] is RelativeTime (skip)
	var slot uint64
	if _, err := cbor.Decode(boundArr[1], &slot); err != nil {
		return 0, 0, fmt.Errorf(
			"decoding bound slot: %w", err,
		)
	}
	var epoch uint64
	if _, err := cbor.Decode(boundArr[2], &epoch); err != nil {
		return 0, 0, fmt.Errorf(
			"decoding bound epoch: %w", err,
		)
	}
	return slot, epoch, nil
}

// praosNonces holds the nonces extracted from the PraosState in the
// HeaderState's ChainDepState telescope.
type praosNonces struct {
	// OpCertCounters is the certified per-pool operational-certificate counter
	// state. Keys are 28-byte pool cold-key hashes encoded as strings.
	OpCertCounters map[string]uint64
	// EvolvingNonce is the rolling nonce (eta_v) updated with each
	// block's VRF output. This is needed as the starting nonce for
	// block processing after a mithril snapshot restore.
	EvolvingNonce []byte
	// EpochNonce is the epoch nonce (eta_0) used for VRF leader
	// election in the current epoch.
	EpochNonce []byte
	// CandidateNonce is the current Praos candidate nonce (eta_c)
	// at the imported tip.
	CandidateNonce []byte
	// LastEpochBlockNonce is the Praos last applied block hash used
	// in epoch nonce calculation.
	LastEpochBlockNonce []byte
}

// parsePraosNonces extracts the evolving nonce and epoch nonce from
// the HeaderState CBOR.
//
// HeaderState = [WithOrigin AnnTip, HardForkState ChainDepState]
//
// The ChainDepState telescope has the same structure as the ledger
// telescope. The current era's state (Praos/TPraos) is:
//
//	[lastSlot, ocertCounters, evolvingNonce, candidateNonce,
//	 epochNonce, labNonce, lastEpochBlockNonce]
//
// Nonce encoding: [0] = NeutralNonce, [1, hash] = Nonce(hash)
func parsePraosNonces(headerStateData []byte) (*praosNonces, error) {
	hs, err := decodeRawArray(headerStateData)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding HeaderState: %w", err,
		)
	}
	if len(hs) < 2 {
		return nil, fmt.Errorf(
			"HeaderState has %d elements, expected 2",
			len(hs),
		)
	}

	// Navigate the ChainDepState telescope
	eraIdx, chainDepState, err := navigateTelescope(
		cbor.RawMessage(hs[1]),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"navigating ChainDepState telescope: %w", err,
		)
	}

	// The current era entry is [Bound, PraosState]
	currentEra, err := decodeRawArray(chainDepState)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding ChainDepState current era: %w", err,
		)
	}
	if len(currentEra) < 2 {
		return nil, fmt.Errorf(
			"ChainDepState current has %d elements, "+
				"expected 2 (era=%d)",
			len(currentEra), eraIdx,
		)
	}

	// PraosState may have a version wrapper:
	//   [version, [lastSlot, ocertCounters, nonces...]]
	// Or directly:
	//   [lastSlot, ocertCounters, nonces...]
	praosState, err := decodeRawArray(currentEra[1])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding PraosState: %w", err,
		)
	}

	// Peel version wrapper(s). The wrapped format is
	// [version, [inner...]] where the second element is an
	// array. The flat format is [lastSlot, ocertCounters,
	// nonces...] where lastSlot is also an integer, so we
	// distinguish them by checking whether the second element
	// decodes as an array.
	const maxPraosVersionLayers = 5
	for versionDepth := 0; len(praosState) >= 2 &&
		versionDepth < maxPraosVersionLayers; versionDepth++ {
		var ver uint64
		if _, decErr := cbor.Decode(
			praosState[0], &ver,
		); decErr != nil {
			break // First element is not an integer
		}
		// Try to decode the second element as an array. If it
		// succeeds, the format is [version, [inner...]] and we
		// unwrap. If it fails, the first integer is lastSlot
		// (flat format) and we must not drop it.
		inner, innerErr := decodeRawArray(praosState[1])
		if innerErr != nil {
			break // Flat format — first element is lastSlot
		}
		praosState = inner
	}

	return extractPraosNonces(praosState)
}

// extractPraosNonces extracts the nonce fields from a decoded
// PraosState array. Split out from parsePraosNonces so tests can
// exercise field-index handling without constructing the full
// HeaderState/ChainDepState/Telescope CBOR wrapping.
//
// PraosState (Conway/Babbage, ouroboros-consensus
// Ouroboros.Consensus.Protocol.Praos):
//
//	[0] lastSlot
//	[1] ocertCounters
//	[2] evolvingNonce
//	[3] candidateNonce
//	[4] epochNonce
//	[5] previousEpochNonce
//	[6] labNonce
//	[7] lastEpochBlockNonce
//
// The cardano-ledger epoch-boundary formula uses
// `lastEpochBlockNonce` (index 7), not `labNonce`:
//
//	newEpochNonce = candidateNonce ⭒ lastEpochBlockNonce
//
// Reading the wrong index yields the wrong eta0 for the next
// epoch, which manifests as VRF verification failure on every
// header in the first post-bootstrap epoch.
//
// Older snapshots predating `previousEpochNonce` had a 7-element
// PraosState; in that shape `lastEpochBlockNonce` was at index 6.
// Snapshots taken once the Dijkstra era begins carry a ninth element after
// `lastEpochBlockNonce`: praosStateLeiosAnnouncement, the Leios announcement
// the next header may certify or the reason it may certify none. Indices 0
// through 7 keep their meaning, and Dingo does not use the ninth element. We
// dispatch on length so a Mithril snapshot from any of these shapes produces
// the right value in `result.LastEpochBlockNonce`.
func extractPraosNonces(praosState [][]byte) (*praosNonces, error) {
	// Pick the index of lastEpochBlockNonce for each known shape and reject
	// every other length rather than guess: reading the wrong index yields
	// the wrong nonce without any error. It is index 7 in the 8-field and
	// 9-field shapes and index 6 in the older 7-field shape.
	var lastEpochBlockNonceIdx int
	switch len(praosState) {
	case 9:
		lastEpochBlockNonceIdx = 7
		// The ninth element is not read, but it must have the shape of a
		// Leios announcement so a different ninth field is not mistaken for
		// this one.
		if err := checkLeiosAnnouncement(praosState[8]); err != nil {
			return nil, fmt.Errorf(
				"decoding PraosState Leios announcement: %w", err,
			)
		}
	case 8:
		lastEpochBlockNonceIdx = 7
	case 7:
		lastEpochBlockNonceIdx = 6
	default:
		return nil, fmt.Errorf(
			"unsupported PraosState length %d, expected 7, 8 or 9",
			len(praosState),
		)
	}

	opCertCounters, err := decodeOpCertCounters(praosState[1])
	if err != nil {
		return nil, fmt.Errorf("decoding opcert counters: %w", err)
	}

	result := &praosNonces{OpCertCounters: opCertCounters}

	evolvingNonce, err := decodeNonce(praosState[2])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding evolving nonce: %w", err,
		)
	}
	if evolvingNonce != nil && len(evolvingNonce) != 32 {
		return nil, fmt.Errorf(
			"invalid evolving nonce length %d, expected 32",
			len(evolvingNonce),
		)
	}
	result.EvolvingNonce = evolvingNonce

	candidateNonce, err := decodeNonce(praosState[3])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding candidate nonce: %w", err,
		)
	}
	if candidateNonce != nil && len(candidateNonce) != 32 {
		return nil, fmt.Errorf(
			"invalid candidate nonce length %d, expected 32",
			len(candidateNonce),
		)
	}
	result.CandidateNonce = candidateNonce

	epochNonce, err := decodeNonce(praosState[4])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding epoch nonce: %w", err,
		)
	}
	if epochNonce != nil && len(epochNonce) != 32 {
		return nil, fmt.Errorf(
			"invalid epoch nonce length %d, expected 32",
			len(epochNonce),
		)
	}
	result.EpochNonce = epochNonce

	lastEpochBlockNonce, err := decodeNonce(
		praosState[lastEpochBlockNonceIdx],
	)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding last epoch block nonce: %w", err,
		)
	}
	if lastEpochBlockNonce != nil && len(lastEpochBlockNonce) != 32 {
		return nil, fmt.Errorf(
			"invalid last epoch block nonce length %d, expected 32",
			len(lastEpochBlockNonce),
		)
	}
	result.LastEpochBlockNonce = lastEpochBlockNonce

	return result, nil
}

// checkLeiosAnnouncement verifies the outer shape of a PraosState
// praosStateLeiosAnnouncement item (Either WhyNotCertifiable
// LeiosAnnouncement): [0], [1] or [3] for the reasons nothing can be certified,
// and [2, announcement] when an announcement can be. The announcement itself is
// not inspected.
func checkLeiosAnnouncement(item []byte) error {
	arr, err := decodeRawArray(item)
	if err != nil {
		return err
	}
	if len(arr) == 0 {
		return errors.New("empty Leios announcement item")
	}
	if !isUnsignedInt(arr[0]) {
		return errors.New("non-integer tag in Leios announcement item")
	}
	var tag uint64
	if _, err := cbor.Decode(arr[0], &tag); err != nil {
		return fmt.Errorf("decoding Leios announcement tag: %w", err)
	}
	switch {
	case len(arr) == 1 && (tag == 0 || tag == 1 || tag == 3):
		return nil
	case len(arr) == 2 && tag == 2:
		return nil
	}
	return fmt.Errorf(
		"unknown Leios announcement item: tag %d with %d elements",
		tag, len(arr),
	)
}

// decodeOpCertCounters decodes the Praos ocertCounters map. Every key is a
// BlockIssuer key hash and must therefore be a 28-byte byte string. Rejecting
// malformed and duplicate entries keeps the certified HeaderState an
// unambiguous baseline for subsequent block validation.
func decodeOpCertCounters(data []byte) (map[string]uint64, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, err
	}
	result := make(map[string]uint64, len(entries))
	for i, entry := range entries {
		var poolKeyHash []byte
		if _, err := cbor.Decode(entry.KeyRaw, &poolKeyHash); err != nil {
			return nil, fmt.Errorf("decoding key %d: %w", i, err)
		}
		if len(poolKeyHash) != 28 {
			return nil, fmt.Errorf(
				"key %d has length %d, expected 28", i, len(poolKeyHash),
			)
		}
		var counter uint64
		if _, err := cbor.Decode(entry.ValueRaw, &counter); err != nil {
			return nil, fmt.Errorf("decoding value %d: %w", i, err)
		}
		key := string(poolKeyHash)
		if _, exists := result[key]; exists {
			return nil, fmt.Errorf("duplicate pool key at entry %d", i)
		}
		result[key] = counter
	}
	return result, nil
}

// decodeNonce decodes a Cardano Nonce CBOR value.
// NeutralNonce = [0], Nonce = [1, hash_bytes]
func decodeNonce(data []byte) ([]byte, error) {
	var nonceArr []cbor.RawMessage
	if _, err := cbor.Decode(data, &nonceArr); err != nil {
		return nil, fmt.Errorf("decoding nonce: %w", err)
	}
	if len(nonceArr) == 0 {
		return nil, errors.New("empty nonce array")
	}
	var tag uint64
	if _, err := cbor.Decode(nonceArr[0], &tag); err != nil {
		return nil, fmt.Errorf("decoding nonce tag: %w", err)
	}
	if tag == 0 {
		return nil, nil // NeutralNonce
	}
	if tag == 1 {
		if len(nonceArr) < 2 {
			return nil, fmt.Errorf(
				"nonce tag 1 but missing hash element "+
					"(array length %d)",
				len(nonceArr),
			)
		}
		var hash []byte
		if _, err := cbor.Decode(
			nonceArr[1], &hash,
		); err != nil {
			return nil, fmt.Errorf(
				"decoding nonce hash: %w", err,
			)
		}
		return hash, nil
	}
	return nil, fmt.Errorf("unexpected nonce tag %d", tag)
}

// ParseSnapShots decodes the stake distribution snapshots
// (mark, set, go) from the EpochState.
// SnapShots = [mark, set, go, fee]
// Each SnapShot is [Stake, Delegations, PoolParams] in older ledger
// states. Current UTxO-HD snapshots encode [StakeWithPool, PoolParams],
// where each stake value is [Coin, PoolKeyHash].
func ParseSnapShots(data cbor.RawMessage) (*ParsedSnapShots, error) {
	ss, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf("decoding SnapShots: %w", err)
	}
	if len(ss) < 3 {
		return nil, fmt.Errorf(
			"SnapShots has %d elements, expected at least 3",
			len(ss),
		)
	}

	// Warnings from snapshot parsers indicate skipped entries.
	var warnings []error

	mark, err := parseSnapShot(ss[0])
	if err != nil {
		if mark == nil {
			return nil, fmt.Errorf(
				"parsing mark snapshot: %w", err,
			)
		}
		warnings = append(warnings, fmt.Errorf(
			"mark: %w", err,
		))
	}

	set, err := parseSnapShot(ss[1])
	if err != nil {
		if set == nil {
			return nil, fmt.Errorf(
				"parsing set snapshot: %w", err,
			)
		}
		warnings = append(warnings, fmt.Errorf(
			"set: %w", err,
		))
	}

	goSnap, err := parseSnapShot(ss[2])
	if err != nil {
		if goSnap == nil {
			return nil, fmt.Errorf(
				"parsing go snapshot: %w", err,
			)
		}
		warnings = append(warnings, fmt.Errorf(
			"go: %w", err,
		))
	}

	// The fee field is absent from older encodings. When present it is the
	// fee pot a reward round adds, so an undecodable value is reported
	// rather than read as zero.
	var fee uint64
	if len(ss) > 3 {
		if _, err := cbor.Decode(ss[3], &fee); err != nil {
			warnings = append(warnings, fmt.Errorf("decoding fee: %w", err))
		}
	}

	return &ParsedSnapShots{
		Mark: *mark,
		Set:  *set,
		Go:   *goSnap,
		Fee:  fee,
	}, errors.Join(warnings...)
}

// parseSnapShot decodes a single SnapShot.
// SnapShot = [Stake, Delegations, PoolParams] or
// [StakeWithPool, PoolParams], optionally inside the wrapper record the
// newer ledger uses for each snapshot position.
func parseSnapShot(
	data []byte,
) (*ParsedSnapShot, error) {
	snap, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf("decoding SnapShot: %w", err)
	}
	// The newer ledger wraps each snapshot in a record of its own: the
	// mark, set and go positions carry [SnapShot, ...], where the fields
	// after the snapshot (epoch, committee) are not stake data. The wrapped
	// SnapShot is [StakeWithPool, PoolParams], the compact shape below.
	if len(snap) > 0 && len(snap[0]) > 0 && snap[0][0]>>5 == 4 {
		snap, err = decodeRawArray(snap[0])
		if err != nil {
			return nil, fmt.Errorf("decoding wrapped SnapShot: %w", err)
		}
	}
	if len(snap) < 2 {
		return nil, fmt.Errorf(
			"SnapShot has %d elements, expected at least 2",
			len(snap),
		)
	}

	var warnings []error
	var stake map[string]uint64
	var stakeTags map[string]uint8
	var delegations map[string][]byte
	var poolParams map[string]*ParsedPool

	if len(snap) == 2 {
		stake, stakeTags, delegations, err = parseStakeWithPoolMap(snap[0])
		if err != nil {
			if stake == nil || delegations == nil {
				return nil, fmt.Errorf(
					"parsing stake-with-pool map: %w", err,
				)
			}
			warnings = append(warnings, err)
		}

		poolParams, err = parsePoolParamsMap(snap[1])
		if err != nil {
			if poolParams == nil {
				return nil, fmt.Errorf(
					"parsing pool params map: %w",
					err,
				)
			}
			warnings = append(warnings, err)
		}
	} else {
		// Parse Stake: map[Credential]Coin
		// Warnings from these parsers indicate skipped entries,
		// not fatal errors, so we collect them.
		stake, stakeTags, err = parseStakeMap(snap[0])
		if err != nil {
			if stake == nil {
				return nil, fmt.Errorf(
					"parsing stake map: %w", err,
				)
			}
			warnings = append(warnings, err)
		}

		// Parse Delegations: map[Credential]PoolKeyHash
		delegations, err = parseDelegationMap(snap[1])
		if err != nil {
			if delegations == nil {
				return nil, fmt.Errorf(
					"parsing delegation map: %w", err,
				)
			}
			warnings = append(warnings, err)
		}

		// Parse PoolParams: map[PoolKeyHash]PoolParams
		poolParams, err = parsePoolParamsMap(snap[2])
		if err != nil {
			if poolParams == nil {
				return nil, fmt.Errorf(
					"parsing pool params map: %w", err,
				)
			}
			warnings = append(warnings, err)
		}
	}

	return &ParsedSnapShot{
		Stake:       stake,
		StakeTags:   stakeTags,
		Delegations: delegations,
		PoolParams:  poolParams,
	}, errors.Join(warnings...)
}

// ParseActivePoolDistribution decodes NewEpochState.pool-distr:
// map[PoolKeyHash][UnitInterval, active stake, VrfKeyHash, LeiosKey]. Older
// states omit active stake and/or LeiosKey. The UnitInterval is the exact
// active stake fraction (sigma) used by Praos leader eligibility.
func ParseActivePoolDistribution(
	data cbor.RawMessage,
) ([]ParsedActivePoolStake, error) {
	if len(data) == 0 {
		return nil, nil
	}
	mapData, totalActiveStake, hasTotal, err := activePoolDistributionMapData(
		data,
	)
	if err != nil {
		return nil, err
	}
	entries, err := decodeMapEntries(mapData)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding active pool distribution: %w", err,
		)
	}
	result := make([]ParsedActivePoolStake, 0, len(entries))
	for idx, entry := range entries {
		var poolKeyHash []byte
		if _, err := cbor.Decode(entry.KeyRaw, &poolKeyHash); err != nil {
			return nil, fmt.Errorf(
				"active pool distribution entry %d: decoding pool key hash: %w",
				idx,
				err,
			)
		}
		if len(poolKeyHash) != 28 {
			return nil, fmt.Errorf(
				"active pool distribution entry %d: pool key hash has %d bytes, expected 28",
				idx,
				len(poolKeyHash),
			)
		}

		fields, err := decodeRawArray(entry.ValueRaw)
		if err != nil {
			return nil, fmt.Errorf(
				"active pool distribution entry %d: decoding value: %w",
				idx,
				err,
			)
		}
		if len(fields) < 2 || len(fields) > 4 {
			return nil, fmt.Errorf(
				"active pool distribution entry %d: value has %d fields, expected 2, 3, or 4",
				idx,
				len(fields),
			)
		}

		stakeNumerator, stakeDenominator, ok := parseRational(fields[0])
		if !ok {
			return nil, fmt.Errorf(
				"active pool distribution entry %d: stake fraction is not a non-negative uint64 ratio",
				idx,
			)
		}

		vrfFieldIdx := 1
		if len(fields) >= 3 {
			vrfFieldIdx = 2
			var activeStake uint64
			if _, err := cbor.Decode(fields[1], &activeStake); err != nil {
				return nil, fmt.Errorf(
					"active pool distribution entry %d: decoding active stake: %w",
					idx,
					err,
				)
			}
			if hasTotal {
				actual := new(big.Rat).SetFrac(
					new(big.Int).SetUint64(stakeNumerator),
					new(big.Int).SetUint64(stakeDenominator),
				)
				expected := new(big.Rat).SetFrac(
					new(big.Int).SetUint64(activeStake),
					new(big.Int).SetUint64(totalActiveStake),
				)
				if actual.Cmp(expected) != 0 {
					return nil, fmt.Errorf(
						"active pool distribution entry %d: stake fraction does not match active stake",
						idx,
					)
				}
				stakeNumerator = activeStake
				stakeDenominator = totalActiveStake
			}
		}

		var vrfKeyHash []byte
		if _, err := cbor.Decode(fields[vrfFieldIdx], &vrfKeyHash); err != nil {
			return nil, fmt.Errorf(
				"active pool distribution entry %d: decoding VRF key hash: %w",
				idx,
				err,
			)
		}
		if len(vrfKeyHash) != 32 {
			return nil, fmt.Errorf(
				"active pool distribution entry %d: VRF key hash has %d bytes, expected 32",
				idx,
				len(vrfKeyHash),
			)
		}

		var leiosKey *lcommon.LeiosKey
		var keyRegistrationEpoch *uint64
		if len(fields) == 4 {
			leiosKey, keyRegistrationEpoch, err = decodeOptionalLeiosKey(fields[3])
			if err != nil {
				return nil, fmt.Errorf(
					"active pool distribution entry %d: %w",
					idx,
					err,
				)
			}
		}
		var leiosKeyPublic, leiosKeyPossessionProof []byte
		if leiosKey != nil {
			leiosKeyPublic = append([]byte(nil), leiosKey.PublicKey...)
			leiosKeyPossessionProof = append(
				[]byte(nil), leiosKey.PossessionProof...,
			)
		}

		result = append(result, ParsedActivePoolStake{
			PoolKeyHash:               slices.Clone(poolKeyHash),
			StakeNumerator:            stakeNumerator,
			StakeDenominator:          stakeDenominator,
			VrfKeyHash:                slices.Clone(vrfKeyHash),
			LeiosKeyPublic:            leiosKeyPublic,
			LeiosKeyPossessionProof:   leiosKeyPossessionProof,
			LeiosKeyRegistrationEpoch: keyRegistrationEpoch,
		})
	}
	return result, nil
}

func activePoolDistributionMapData(
	data cbor.RawMessage,
) ([]byte, uint64, bool, error) {
	if len(data) == 0 {
		return nil, 0, false, errors.New("active pool distribution is empty")
	}
	switch data[0] >> 5 {
	case 5:
		return data, 0, false, nil
	case 4:
		fields, err := decodeRawArray(data)
		if err != nil {
			return nil, 0, false, fmt.Errorf(
				"decoding active pool distribution container: %w",
				err,
			)
		}
		if len(fields) != 2 {
			return nil, 0, false, fmt.Errorf(
				"active pool distribution container has %d fields, expected 2",
				len(fields),
			)
		}
		var totalActiveStake uint64
		if _, err := cbor.Decode(fields[1], &totalActiveStake); err != nil {
			return nil, 0, false, fmt.Errorf(
				"decoding active pool distribution total stake: %w",
				err,
			)
		}
		if totalActiveStake == 0 {
			return nil, 0, false, errors.New(
				"active pool distribution total stake is zero",
			)
		}
		return fields[0], totalActiveStake, true, nil
	default:
		return nil, 0, false, fmt.Errorf(
			"decoding active pool distribution: expected map or container array, got major type %d",
			data[0]>>5,
		)
	}
}

// parseStakeMap decodes a credential -> coin map. Handles both
// definite and indefinite-length maps. Returns a warning if any
// entries were skipped due to decode errors.
// parseStakeMap decodes a credential->coin map. The returned tag map carries
// each credential's type alongside, because the result is keyed by hash alone
// and a script credential can share a hash with a key credential; attributing
// a script delegator's stake to a key credential would misdirect both its
// reward and its contribution to leadership stake.
func parseStakeMap(
	data cbor.RawMessage,
) (map[string]uint64, map[string]uint8, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"decoding stake map: %w", err,
		)
	}

	result := make(map[string]uint64, len(entries))
	tags := make(map[string]uint8, len(entries))
	var skipped int
	for _, entry := range entries {
		cred, err := parseCredential(entry.KeyRaw)
		if err != nil {
			skipped++
			continue
		}

		var amount uint64
		if _, err := cbor.Decode(
			entry.ValueRaw, &amount,
		); err != nil {
			skipped++
			continue
		}

		if cred.Hash == nil {
			skipped++
			continue
		}
		key := hex.EncodeToString(cred.Hash)
		result[key] = amount
		// The credential type is discarded by the map key, which is the
		// hash alone. Reward and leadership stake are attributed per
		// credential, and a script credential and a key credential can share
		// a hash, so the type has to travel alongside or a script
		// delegator's stake is credited to a key credential.
		tags[key] = uint8(cred.Type) // #nosec G115 -- 0 or 1
	}

	var warning error
	if skipped > 0 {
		warning = fmt.Errorf(
			"stake map: skipped %d of %d entries",
			skipped, len(entries),
		)
	}
	return result, tags, warning
}

// parseStakeWithPoolMap decodes the UTxO-HD compact snapshot map:
// map[Credential][Coin, PoolKeyHash].
// parseStakeWithPoolMap decodes the compact UTxO-HD shape. It returns the
// credential types alongside for the same reason parseStakeMap does: the maps
// are keyed by credential hash alone, and a script credential can share a hash
// with a key credential, so attributing a script delegator's stake to a key
// credential would misdirect both its reward and its share of leadership
// stake. This is the shape current snapshots use, so it is the path that
// decides whether that attribution is right in practice.
func parseStakeWithPoolMap(
	data cbor.RawMessage,
) (map[string]uint64, map[string]uint8, map[string][]byte, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, nil, nil, fmt.Errorf(
			"decoding stake-with-pool map: %w", err,
		)
	}

	stake := make(map[string]uint64, len(entries))
	tags := make(map[string]uint8, len(entries))
	delegations := make(map[string][]byte, len(entries))
	var skipped int
	for _, entry := range entries {
		cred, err := parseCredential(entry.KeyRaw)
		if err != nil || cred.Hash == nil {
			skipped++
			continue
		}

		value, err := decodeRawArray(entry.ValueRaw)
		if err != nil || len(value) < 2 {
			skipped++
			continue
		}

		var amount uint64
		if _, err := cbor.Decode(value[0], &amount); err != nil {
			skipped++
			continue
		}

		var poolHash []byte
		if _, err := cbor.Decode(
			value[1], &poolHash,
		); err != nil || len(poolHash) != 28 {
			skipped++
			continue
		}

		credKey := hex.EncodeToString(cred.Hash)
		stake[credKey] = amount
		tags[credKey] = uint8(cred.Type) // #nosec G115 -- 0 or 1
		delegations[credKey] = poolHash
	}

	var warning error
	if skipped > 0 {
		warning = fmt.Errorf(
			"stake-with-pool map: skipped %d of %d entries",
			skipped, len(entries),
		)
	}
	return stake, tags, delegations, warning
}

// parseDelegationMap decodes a credential -> pool key hash map.
// Handles both definite and indefinite-length maps. Returns a
// warning if any entries were skipped due to decode errors.
// parseBlocksMade decodes a NewEpochState BlocksMade field: a CBOR map from a
// 28-byte pool cold-key hash to the number of blocks that pool minted in the
// epoch the field describes.
//
// Unlike the stake and delegation maps, a malformed entry is an error rather
// than a skipped one. Those maps drop an entry the node then simply does not
// pay; dropping a block count instead lowers one pool's beta and the epoch
// total that every other pool's beta divides by, so a silently partial map
// yields a complete-looking reward distribution at the wrong amounts for every
// pool at once. An absent map is not representable in the reference either:
// nesBprev and nesBcur are strict, non-optional fields.
func parseBlocksMade(data cbor.RawMessage) (map[string]uint64, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, err
	}
	result := make(map[string]uint64, len(entries))
	for i, entry := range entries {
		var poolKeyHash []byte
		if _, err := cbor.Decode(entry.KeyRaw, &poolKeyHash); err != nil {
			return nil, fmt.Errorf(
				"entry %d: decoding pool key hash: %w",
				i,
				err,
			)
		}
		if len(poolKeyHash) != credentialHashSize {
			return nil, fmt.Errorf(
				"entry %d: pool key hash is %d bytes, expected %d",
				i, len(poolKeyHash), credentialHashSize,
			)
		}
		var blocks uint64
		if _, err := cbor.Decode(entry.ValueRaw, &blocks); err != nil {
			return nil, fmt.Errorf(
				"entry %d: decoding block count for pool %x: %w",
				i, poolKeyHash, err,
			)
		}
		key := string(poolKeyHash)
		if _, dup := result[key]; dup {
			return nil, fmt.Errorf(
				"entry %d: duplicate pool key hash %x", i, poolKeyHash,
			)
		}
		result[key] = blocks
	}
	return result, nil
}

func parseDelegationMap(
	data cbor.RawMessage,
) (map[string][]byte, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding delegation map: %w", err,
		)
	}

	result := make(map[string][]byte, len(entries))
	var skipped int
	for _, entry := range entries {
		cred, err := parseCredential(entry.KeyRaw)
		if err != nil {
			skipped++
			continue
		}

		if cred.Hash == nil {
			skipped++
			continue
		}

		var poolHash []byte
		if _, err := cbor.Decode(
			entry.ValueRaw, &poolHash,
		); err != nil || len(poolHash) != 28 {
			skipped++
			continue
		}

		result[hex.EncodeToString(cred.Hash)] = poolHash
	}

	var warning error
	if skipped > 0 {
		warning = fmt.Errorf(
			"delegation map: skipped %d of %d entries",
			skipped, len(entries),
		)
	}
	return result, warning
}

// parsePoolParamsMap decodes a pool key hash -> pool params map.
// Handles both definite and indefinite-length maps. Returns a
// warning if any entries were skipped due to decode errors.
func parsePoolParamsMap(
	data cbor.RawMessage,
) (map[string]*ParsedPool, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding pool params map: %w", err,
		)
	}

	result := make(
		map[string]*ParsedPool,
		len(entries),
	)
	var skipped int
	for _, entry := range entries {
		var poolKeyHash []byte
		if _, pErr := cbor.Decode(
			entry.KeyRaw, &poolKeyHash,
		); pErr != nil || len(poolKeyHash) != 28 {
			skipped++
			continue
		}

		pool, err := parsePoolParamsOrDistr(
			poolKeyHash, entry.ValueRaw,
		)
		if err != nil {
			skipped++
			continue
		}

		result[hex.EncodeToString(poolKeyHash)] = pool
	}

	var warning error
	if skipped > 0 {
		warning = fmt.Errorf(
			"pool params map: skipped %d of %d entries",
			skipped, len(entries),
		)
	}
	return result, warning
}

// AggregatePoolStake aggregates per-credential stake into per-pool
// totals, producing PoolStakeSnapshot models suitable for database
// storage. Every pool with at least one delegated credential gets a row,
// even when every one of its delegators is at zero stake -- see the loop
// below.
func AggregatePoolStake(
	snap *ParsedSnapShot,
	epoch uint64,
	snapshotType string,
	capturedSlot uint64,
) []*models.PoolStakeSnapshot {
	if snap == nil || snap.Delegations == nil {
		return nil
	}

	// Build per-pool aggregation
	type poolAgg struct {
		totalStake     uint64
		delegatorCount uint64
	}
	poolMap := make(map[string]*poolAgg)

	for credHex, poolHash := range snap.Delegations {
		poolHex := hex.EncodeToString(poolHash)
		agg, ok := poolMap[poolHex]
		if !ok {
			agg = &poolAgg{}
			poolMap[poolHex] = agg
		}

		// Every credential delegated to this pool counts as a delegator,
		// matching the live snapshot-rotation path
		// (calculateLiveStakeDistributionInTxn in ledger/snapshot/calculator.go),
		// which increments DelegatorCount for every reward_live_stake row it
		// reads regardless of that row's stake amount. A credential can be
		// genuinely delegated with zero lovelace behind it at snapshot time
		// (its UTxOs spent, no reward balance) -- that is still a real
		// delegator, not a decode gap, and a real cardano-node's own
		// GetStakeDistribution reply reports the pool anyway (confirmed live
		// against a real Preview cardano-node:
		// it answers with an explicit zero StakeFraction rather than omitting
		// the pool). Gating the count on stake > 0, as this used to, made a
		// pool whose only delegator(s) happened to be at zero stake
		// contribute nothing here at all.
		agg.delegatorCount++
		if stake, ok := snap.Stake[credHex]; ok {
			agg.totalStake += stake
		}
	}
	// The UTxO-HD snapshot lists only credentials with nonzero stake, so the
	// loop above misses every zero-stake delegator: a pool whose delegators
	// all hold nothing has no credential there at all. The record's delegator
	// count covers both kinds, so it replaces the count above and is what
	// still makes such a pool part of the distribution, as calculatePoolDistr
	// requires.
	for poolHex, pool := range snap.PoolParams {
		if pool == nil || pool.NumDelegators == nil ||
			*pool.NumDelegators == 0 {
			continue
		}
		if agg, ok := poolMap[poolHex]; ok {
			agg.delegatorCount = *pool.NumDelegators
			continue
		}
		poolMap[poolHex] = &poolAgg{delegatorCount: *pool.NumDelegators}
	}

	// Convert to models. Every pool with at least one delegator gets a row,
	// including one whose aggregated stake is zero -- dropping those rows (as
	// this used to) is what made a registered, actively-delegated pool vanish
	// from GetStakeDistribution/GetPoolDistr2 entirely after a Mithril
	// bootstrap, rather than reporting it with a zero stake the way a real
	// cardano-node does. The row survives only
	// until the live snapshot-rotation path (which never applied this skip)
	// recomputes the epoch a few epochs later; until then the pool is simply
	// missing.
	snapshots := make(
		[]*models.PoolStakeSnapshot,
		0,
		len(poolMap),
	)
	for poolHex, agg := range poolMap {
		poolKeyHash, err := hex.DecodeString(poolHex)
		if err != nil {
			// poolHex was self-encoded via hex.EncodeToString,
			// so decode should never fail.
			continue
		}

		pool := snap.PoolParams[poolHex]
		var vrfKeyHash, leiosKeyPublic, leiosKeyPossessionProof []byte
		var leiosKeyRegistrationEpoch *uint64
		if pool != nil {
			vrfKeyHash = append([]byte(nil), pool.VrfKeyHash...)
			leiosKeyPublic = append([]byte(nil), pool.LeiosKeyPublic...)
			leiosKeyPossessionProof = append(
				[]byte(nil), pool.LeiosKeyPossessionProof...,
			)
			if pool.LeiosKeyRegistrationEpoch != nil {
				epoch := *pool.LeiosKeyRegistrationEpoch
				leiosKeyRegistrationEpoch = &epoch
			}
		}

		snapshots = append(snapshots, &models.PoolStakeSnapshot{
			Epoch:                     epoch,
			SnapshotType:              snapshotType,
			PoolKeyHash:               poolKeyHash,
			TotalStake:                types.Uint64(agg.totalStake),
			DelegatorCount:            agg.delegatorCount,
			CapturedSlot:              capturedSlot,
			VrfKeyHash:                vrfKeyHash,
			LeiosKeyPublic:            leiosKeyPublic,
			LeiosKeyPossessionProof:   leiosKeyPossessionProof,
			LeiosKeyRegistrationEpoch: leiosKeyRegistrationEpoch,
			CalculationVersion:        models.RewardStakeCalculationVersion,
		})
	}

	return snapshots
}

// parseSnapshotEpoch returns the epoch of the snapshot's ledger state without
// decoding the era state past its NewEpochState epoch, so it accepts the
// Shelley through Babbage states that parseSnapshotData refuses. Data
// longer than maxBytes is refused before it is decoded.
func parseSnapshotEpoch(data []byte, maxBytes int64) (uint64, error) {
	if err := validateSnapshotSize(int64(len(data)), maxBytes); err != nil {
		return 0, err
	}
	outer, _, err := decodeExtLedgerState(data)
	if err != nil {
		return 0, err
	}
	eraIndex, currentState, err := navigateTelescope(
		cbor.RawMessage(outer[0]),
	)
	if err != nil {
		return 0, fmt.Errorf("navigating telescope: %w", err)
	}
	if eraIndex == EraByron {
		return 0, ErrByronSnapshotUnsupported
	}
	_, _, _, _, epoch, err := parseNewEpochStateHead(currentState)
	return epoch, err
}

// decodeExtLedgerState splits the snapshot CBOR into the ledger telescope and
// the header state, stripping the UTxO-HD version wrapper when present.
func decodeExtLedgerState(data []byte) ([][]byte, bool, error) {
	outer, err := decodeRawArray(data)
	if err != nil {
		return nil, false, fmt.Errorf(
			"decoding outer structure: %w",
			err,
		)
	}
	if len(outer) < 2 {
		return nil, false, fmt.Errorf(
			"outer structure has %d elements, expected 2",
			len(outer),
		)
	}

	// Detect UTxO-HD format: first element is a small integer
	// (version number), not an array (the telescope).
	var version uint64
	isUTxOHD := false
	if _, err := cbor.Decode(outer[0], &version); err == nil {
		isUTxOHD = true
		// UTxO-HD format: [version, ExtLedgerState]
		inner, err := decodeRawArray(outer[1])
		if err != nil {
			return nil, false, fmt.Errorf(
				"decoding ExtLedgerState (UTxO-HD v%d): %w",
				version,
				err,
			)
		}
		outer = inner
		if len(outer) < 2 {
			return nil, false, fmt.Errorf(
				"ExtLedgerState has %d elements, expected 2",
				len(outer),
			)
		}
	}
	return outer, isUTxOHD, nil
}

// derivePoolDistrFromSetSnapshot builds the active pool distribution of a
// ledger state that does not store one. cardano-ledger derives it from the
// set snapshot (nesStakePoolDistrG): every pool of the snapshot with at least
// one delegator, with the stake ratio, stake and VRF key the snapshot holds
// for it, over the total active stake. The result has the layout
// ParseActivePoolDistribution reads, [{pool: [ratio, stake, vrf, bls?]}, total],
// and is nil when the snapshot is not in the form that carries those fields.
func derivePoolDistrFromSetSnapshot(
	snapShotsData cbor.RawMessage,
) (cbor.RawMessage, error) {
	activeStakeData, poolEntries, poolFields, ok := newFormSetSnapshot(
		snapShotsData,
	)
	if !ok {
		return nil, nil
	}
	// From here the state is in the newer form, so a bad value is an error.
	stakeEntries, err := decodeMapEntries(activeStakeData)
	if err != nil {
		return nil, fmt.Errorf("decoding active stake: %w", err)
	}
	var total uint64
	for idx, entry := range stakeEntries {
		fields, err := decodeRawArray(entry.ValueRaw)
		if err != nil || len(fields) < 1 {
			return nil, fmt.Errorf("active stake entry %d: bad value", idx)
		}
		var stake uint64
		if _, err := cbor.Decode(fields[0], &stake); err != nil {
			return nil, fmt.Errorf(
				"active stake entry %d: decoding stake: %w", idx, err,
			)
		}
		if total > math.MaxUint64-stake {
			return nil, errors.New("total active stake overflows uint64")
		}
		total += stake
	}

	var pools []byte
	count := 0
	for idx, entry := range poolEntries {
		fields := poolFields[idx]
		var delegators uint64
		if _, err := cbor.Decode(fields[9], &delegators); err != nil {
			return nil, fmt.Errorf(
				"stake pool snapshot %d: decoding delegators: %w", idx, err,
			)
		}
		if delegators == 0 {
			continue
		}
		value := [][]byte{fields[1], fields[0], fields[4]}
		// An unset BLS key is an empty array; a set one is a one-item array.
		if len(fields[5]) > 0 && fields[5][0] != 0x80 {
			value = append(value, fields[5])
		}
		pools = append(pools, entry.KeyRaw...)
		pools = appendRawArray(pools, value)
		count++
	}
	if count == 0 || total == 0 {
		return nil, nil
	}

	out := appendCBORHead(nil, 4, 2)
	out = appendCBORHead(out, 5, uint64(count))
	out = append(out, pools...)
	out = appendCBORHead(out, 0, total)
	return out, nil
}

// newFormSetSnapshot splits the set snapshot of a SnapShots item into its
// active stake map, its per-pool map entries and the 11 fields of each pool
// record. ok is false for anything that is not the newer form, which this runs
// on for every state without a stored pool distribution, including ones the
// snapshot parser rejects: its error is the one to report, not this one's.
func newFormSetSnapshot(
	snapShotsData cbor.RawMessage,
) (activeStake []byte, poolEntries []MapEntry, poolFields [][][]byte, ok bool) {
	if len(snapShotsData) == 0 {
		return nil, nil, nil, false
	}
	snapshots, err := decodeRawArray(snapShotsData)
	if err != nil || len(snapshots) < 2 {
		return nil, nil, nil, false
	}
	snap, err := decodeRawArray(snapshots[1])
	if err != nil {
		return nil, nil, nil, false
	}
	// The set position holds [SnapShot, committee] in the newer ledger.
	if len(snap) > 0 && len(snap[0]) > 0 && snap[0][0]>>5 == 4 {
		if snap, err = decodeRawArray(snap[0]); err != nil {
			return nil, nil, nil, false
		}
	}
	// [ActiveStake, StakePoolsSnapShot] is the form with per-pool stake
	// records; older snapshots have three items and no such records.
	if len(snap) != 2 {
		return nil, nil, nil, false
	}
	poolEntries, err = decodeMapEntries(snap[1])
	if err != nil {
		return nil, nil, nil, false
	}
	// StakePoolSnapShot: [stake, stake ratio, self-delegated owners, their
	// stake, vrf, bls key, pledge, cost, margin, delegators, account]
	poolFields = make([][][]byte, len(poolEntries))
	for idx, entry := range poolEntries {
		fields, err := decodeRawArray(entry.ValueRaw)
		if err != nil || len(fields) != 11 {
			return nil, nil, nil, false
		}
		poolFields[idx] = fields
	}
	return snap[0], poolEntries, poolFields, true
}

// appendRawArray appends a definite-length array of already-encoded items.
func appendRawArray(dst []byte, items [][]byte) []byte {
	dst = appendCBORHead(dst, 4, uint64(len(items)))
	for _, item := range items {
		dst = append(dst, item...)
	}
	return dst
}

// poolDistrData returns the pool-distr item of a NewEpochState, or nil when
// the state stores none. A null item counts as none: parseNewEpochStateHead
// puts one there for ledger states that no longer store the distribution.
func poolDistrData(nes [][]byte) cbor.RawMessage {
	if len(nes) <= 5 || isCborNullOrUndefined(nes[5]) {
		return nil
	}
	return nes[5]
}

// isCborNullOrUndefined reports whether the CBOR item is null or undefined.
func isCborNullOrUndefined(item []byte) bool {
	return len(item) == 1 && (item[0] == 0xf6 || item[0] == 0xf7)
}

// isUnsignedInt reports whether the CBOR item is an unsigned integer
// (major type 0). A null or undefined item decodes into a uint64 without
// error, so callers that need a real integer check the major type first.
func isUnsignedInt(item []byte) bool {
	return len(item) > 0 && item[0]>>5 == 0
}

// parseNewEpochStateHead decodes the current era wrapper down to the epoch of
// its NewEpochState. It returns the era bound slot and epoch, the ledger tip,
// the NewEpochState fields and the epoch.
func parseNewEpochStateHead(
	data []byte,
) (uint64, uint64, *SnapshotTip, [][]byte, uint64, error) {
	// Current = [<Bound>, <ShelleyLedgerState>]
	current, err := decodeRawArray(data)
	if err != nil {
		return 0, 0, nil, nil, 0, fmt.Errorf(
			"decoding Current wrapper: %w",
			err,
		)
	}
	if len(current) < 2 {
		return 0, 0, nil, nil, 0, fmt.Errorf(
			"current wrapper has %d elements, expected 2",
			len(current),
		)
	}

	// Parse the Bound to get the era start slot and epoch.
	// Bound = [RelativeTime, SlotNo, EpochNo]
	eraBoundSlot, eraBoundEpoch, err := parseBound(
		current[0],
	)
	if err != nil {
		return 0, 0, nil, nil, 0, fmt.Errorf("parsing era bound: %w", err)
	}

	// ShelleyLedgerState:
	//   Legacy:  [tip, NewEpochState, transition]
	//   UTxO-HD: [version, [tip, NewEpochState, transition]]
	shelleyState, err := decodeRawArray(current[1])
	if err != nil {
		return 0, 0, nil, nil, 0, fmt.Errorf(
			"decoding ShelleyLedgerState: %w",
			err,
		)
	}
	if len(shelleyState) < 2 {
		return 0, 0, nil, nil, 0, fmt.Errorf(
			"ShelleyLedgerState has %d elements, "+
				"expected at least 2",
			len(shelleyState),
		)
	}

	// Detect UTxO-HD version wrapper(s). The ShelleyLedgerState
	// may have one or more version prefixes:
	//   Wrapped:  [version, [tip, NES, transition]]
	//   Nested:   [version, [version2, [tip, NES, transition]]]
	//   Flat:     [version, tip, NES, transition]
	// Loop to peel off all version layers. Cap iterations to
	// guard against pathological nesting in malformed input.
	const maxVersionLayers = 5
	for versionDepth := 0; len(shelleyState) >= 2 &&
		versionDepth < maxVersionLayers; versionDepth++ {
		var ssVersion uint64
		if _, decErr := cbor.Decode(
			shelleyState[0], &ssVersion,
		); decErr != nil {
			break // First element is not an integer
		}
		if len(shelleyState) == 2 {
			// Wrapped: [version, [inner...]]
			inner, innerErr := decodeRawArray(
				shelleyState[1],
			)
			if innerErr != nil {
				return 0, 0, nil, nil, 0, fmt.Errorf(
					"decoding ShelleyLedgerState "+
						"inner (v%d): %w",
					ssVersion,
					innerErr,
				)
			}
			shelleyState = inner
			continue
		}
		// Flat: [version, tip, NES, transition, ...]
		shelleyState = shelleyState[1:]
		break
	}

	if len(shelleyState) < 2 {
		return 0, 0, nil, nil, 0, fmt.Errorf(
			"ShelleyLedgerState inner has %d elements, "+
				"expected at least 2",
			len(shelleyState),
		)
	}

	// Parse the tip (WithOrigin encoding)
	tip, err := parseTip(cbor.RawMessage(shelleyState[0]))
	if err != nil {
		return 0, 0, nil, nil, 0, fmt.Errorf("parsing tip: %w", err)
	}

	// NewEpochState = [epoch, blocks-prev, blocks-cur, EpochState,
	//                  reward-update, pool-distr, stashed]
	nes, err := decodeRawArray(shelleyState[1])
	if err != nil {
		return 0, 0, nil, nil, 0, fmt.Errorf(
			"decoding NewEpochState: %w",
			err,
		)
	}
	// Newer ledger states start the array with the slot of the state
	// (nesLastTickSlotNo) and no longer store the pool distribution:
	//   [slot, epoch, blocks-prev, blocks-cur, EpochState, reward-update,
	//    stashed-AVVM-addresses]
	// Both of the first two items are then unsigned integers, while the
	// older layout has the blocks-made map second. Drop the slot, and put a
	// null where the pool distribution used to be, so every later index
	// means what it does in the older layout:
	//   [epoch, blocks-prev, blocks-cur, EpochState, reward-update,
	//    pool-distr, stashed-AVVM-addresses]
	if len(nes) >= 5 && isUnsignedInt(nes[0]) && isUnsignedInt(nes[1]) {
		nes = nes[1:]
		if len(nes) == 6 {
			nes = slices.Insert(nes, 5, []byte{0xf6})
		}
	}
	if len(nes) < 4 {
		return 0, 0, nil, nil, 0, fmt.Errorf(
			"NewEpochState has %d elements, expected at least 4",
			len(nes),
		)
	}

	// Decode epoch number. A CBOR null or undefined decodes into a uint64
	// without error and leaves it zero, so the item must be an unsigned
	// integer (major type 0).
	if !isUnsignedInt(nes[0]) {
		return 0, 0, nil, nil, 0, errors.New(
			"decoding epoch: not an unsigned integer",
		)
	}
	var epoch uint64
	if _, err := cbor.Decode(nes[0], &epoch); err != nil {
		return 0, 0, nil, nil, 0, fmt.Errorf("decoding epoch: %w", err)
	}
	return eraBoundSlot, eraBoundEpoch, tip, nes, epoch, nil
}
