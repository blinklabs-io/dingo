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
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ParseCertState decodes the CertState from raw CBOR: the Conway
// [VState, PState, DState], its flattened form, or the pre-Conway
// [PState, DState].
func ParseCertState(data cbor.RawMessage) (*ParsedCertState, error) {
	certState, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf("decoding CertState: %w", err)
	}

	// Conway-era CertState may have 6 elements when encoded
	// as a flat structure:
	// [VState_dreps, VState_committee, VState_dormant,
	//  PState_blob, DState_blob, ???]
	// OR it may be the classic 3-element
	// [VState, PState, DState] structure.
	//
	// Strategy: if we have exactly 3 elements, use them
	// directly. Otherwise, find the structural elements.
	if len(certState) == 3 {
		return parseCertState3(certState)
	}
	// A pre-Conway CertState has no VState: [PState, DState].
	if len(certState) == 2 {
		return parseCertState2(certState)
	}

	// For 6+ element Conway structure, find PState and DState
	// by looking for the large structural elements.
	return parseCertStateConway(certState)
}

// parseCertState3 handles the classic 3-element CertState:
// [VState, PState, DState]
func parseCertState3(
	certState [][]byte,
) (*ParsedCertState, error) {
	result := &ParsedCertState{}
	var warnings []error

	dreps, hotKeys, resignations, dormantEpochs, err := parseVState(certState[0])
	if err != nil {
		return nil, fmt.Errorf("parsing VState: %w", err)
	}
	result.DReps = dreps
	result.DormantEpochs = dormantEpochs
	result.CommitteeHotKeys = hotKeys
	result.CommitteeResignations = resignations
	if vs, err := decodeRawElements(certState[0]); err == nil && len(vs) > 1 {
		result.CommitteeResignationAnchors = committeeResignationAnchors(vs[1:])
	}

	pools, retirements, err := parsePStateWithRetirements(certState[1])
	if err != nil {
		if pools == nil {
			return nil, fmt.Errorf(
				"parsing PState: %w", err,
			)
		}
		warnings = append(warnings, err)
	}
	result.Pools = pools
	result.PendingPoolRetirements = retirements

	accounts, err := parseDState(certState[2])
	if err != nil {
		if accounts == nil {
			return nil, fmt.Errorf(
				"parsing DState: %w", err,
			)
		}
		warnings = append(warnings, err)
	}
	result.Accounts = accounts

	return result, errors.Join(warnings...)
}

// parseCertState2 handles the pre-Conway 2-element CertState, which has no
// VState and holds the pool state first: [PState, DState]
// (Cardano.Ledger.Shelley.State.CertState).
func parseCertState2(
	certState [][]byte,
) (*ParsedCertState, error) {
	result := &ParsedCertState{}
	var warnings []error

	pools, retirements, err := parsePStateWithRetirements(certState[0])
	if err != nil {
		if pools == nil {
			return nil, fmt.Errorf("parsing PState: %w", err)
		}
		warnings = append(warnings, err)
	}
	result.Pools = pools
	result.PendingPoolRetirements = retirements

	accounts, err := parseDState(certState[1])
	if err != nil {
		if accounts == nil {
			return nil, fmt.Errorf("parsing DState: %w", err)
		}
		warnings = append(warnings, err)
	}
	result.Accounts = accounts

	return result, errors.Join(warnings...)
}

// parseCertStateConway handles the 6-element Conway CertState
// where VState, PState, DState are flattened:
//
//	[VState(3 fields), PState(N fields), DState(N fields)]
//
// or VState fields are inlined into the top-level array.
// We identify components by their CBOR types and sizes.
func parseCertStateConway(
	certState [][]byte,
) (*ParsedCertState, error) {
	result := &ParsedCertState{}
	var warnings []error

	// In the Conway-era 6-element structure observed from
	// preview network (node 10.x):
	//   [0] empty map (a0) - VState drep map (empty)
	//   [1] big integer     - VState committee/dormant
	//   [2] uint32          - VState field
	//   [3] array(7)        - PState (pool state blob)
	//   [4] indef-map (bf)  - DState credential map
	//   [5] integer 0       - DState field
	//
	// Find the elements by type signature:
	// - PState blob: large array (the pool state structure)
	// - DState blob: large map or indef-map (credential map)

	// Find the PState: largest array element
	pIdx := -1
	pSize := 0
	for i, elem := range certState {
		if len(elem) == 0 {
			continue
		}
		major := elem[0] >> 5
		if major == 4 && len(elem) > pSize {
			pIdx = i
			pSize = len(elem)
		}
	}

	// An empty DState has no accounts to import and must not claim a DRep
	// or resignation map. Nonempty maps are identified by their value shape.
	dIdx := -1
	for i, elem := range certState {
		if looksLikeAccountMap(elem) {
			dIdx = i
			break
		}
	}

	// Parse VState (DReps): look for a map element that is NOT the
	// DState credential map (dIdx) and not a simple integer/array.
	// In Conway 6-element layout, element [0] is the DRep map.
	// We call parseDRepMap directly because the raw element is a
	// DRep map, not a VState array [drepMap, ccHotKeys, ...].
	drepFound := false
	drepIdx := -1
	for i, elem := range certState {
		if len(elem) == 0 || i == pIdx || i == dIdx {
			continue
		}
		major := elem[0] >> 5
		isMap := major == 5 || elem[0] == 0xbf
		if isMap &&
			looksLikeDRepMap(elem) {
			dreps, vErr := parseDRepMap(elem)
			if vErr != nil {
				// A partial DRep map must not reach the non-reconcile import path,
				// which can otherwise checkpoint CertState with missing DReps.
				return nil, fmt.Errorf("parsing DRep state: %w", vErr)
			}
			result.DReps = dreps
			drepFound = true
			drepIdx = i
			break
		}
	}
	_ = drepFound
	if drepIdx >= 0 && drepIdx+2 < len(certState) &&
		looksLikeFlattenedCommitteeState(certState[drepIdx+1]) &&
		isCborUnsigned(certState[drepIdx+2]) {
		dormant, dormantErr := parseDormantEpochCount(certState[drepIdx+2])
		if dormantErr != nil {
			return nil, fmt.Errorf("parsing VState dormant epoch count: %w", dormantErr)
		}
		result.DormantEpochs = dormant
		if err := addDormancyToDRepExpiries(result.DReps, dormant); err != nil {
			return nil, err
		}
	}

	// Recover the committee hot-key authorizations and resignations. The
	// flattened layout inlines the VState fields into the top-level array, so
	// they are not reached by parseVState the way the 3-element layout is.
	// Try each remaining element as the start of a committee state and keep the
	// first that yields any committee data.
	for i, elem := range certState {
		if len(elem) == 0 || i == pIdx || i == dIdx || i == drepIdx {
			continue
		}
		// Only a credential-to-authorization map can be the committee map.
		// Testing that first keeps a wrong-candidate element from reaching a
		// parser that now fails closed, which would abort the whole import
		// over an element that was never the committee state.
		if !looksLikeCommitteeCredentialMap(
			committeeMapElement(certState[i:]),
		) {
			continue
		}
		hotKeys, resignations, committeeErr := parseCommitteeVState(
			certState[i:],
		)
		if committeeErr != nil {
			// An element that decodes as a committee map but whose
			// entries cannot be read is a real decode failure, not a
			// wrong-candidate miss. Surface it rather than moving on
			// and silently importing an empty committee.
			return nil, fmt.Errorf(
				"parsing committee state: %w",
				committeeErr,
			)
		}
		if len(hotKeys) == 0 && len(resignations) == 0 {
			continue
		}
		result.CommitteeHotKeys = hotKeys
		result.CommitteeResignations = resignations
		result.CommitteeResignationAnchors = committeeResignationAnchors(
			certState[i:],
		)
		break
	}

	// Parse PState if found
	if pIdx >= 0 {
		pools, retirements, err := parsePStateConwayWithRetirements(
			certState[pIdx],
		)
		if err != nil {
			if pools == nil {
				return nil, fmt.Errorf(
					"parsing PState: %w", err,
				)
			}
			warnings = append(warnings, err)
		}
		result.Pools = pools
		result.PendingPoolRetirements = retirements
	} else {
		warnings = append(warnings, fmt.Errorf(
			"could not identify PState in Conway "+
				"CertState (%d elements); "+
				"pools will be empty",
			len(certState),
		))
	}

	// Parse DState if found - the large credential map
	if dIdx >= 0 {
		accounts, err := parseCredentialMap(certState[dIdx])
		if err != nil {
			if accounts == nil {
				return nil, fmt.Errorf(
					"parsing DState: %w", err,
				)
			}
			warnings = append(warnings, err)
		}
		result.Accounts = accounts
	} else {
		warnings = append(warnings, fmt.Errorf(
			"could not identify DState in Conway "+
				"CertState (%d elements); "+
				"accounts will be empty",
			len(certState),
		))
	}

	return result, errors.Join(warnings...)
}

func looksLikeFlattenedCommitteeState(data []byte) bool {
	if looksLikeCommitteeCredentialMap(data) {
		return true
	}
	if entries, err := decodeMapEntries(data); err == nil && len(entries) == 0 {
		return true
	}
	if !isCborArray(data) {
		return false
	}
	fields, err := decodeRawElements(data)
	if err != nil || len(fields) < 2 {
		return false
	}
	if !looksLikeCommitteeCredentialMap(fields[0]) {
		entries, mapErr := decodeMapEntries(fields[0])
		if mapErr != nil || len(entries) != 0 {
			return false
		}
	}
	if _, mapErr := decodeMapEntries(fields[1]); mapErr == nil {
		return true
	}
	_, arrayErr := decodeRawArray(fields[1])
	return arrayErr == nil
}

// parsePStateConway decodes the Conway-era pool state where
// PState is encoded as an array of 7 elements rather than the
// traditional {poolParams, futurePoolParams, retiring, deposits}
// map.
func parsePStateConwayWithRetirements(
	data []byte,
) ([]ParsedPool, map[uint64][][]byte, error) {
	ps, err := decodeRawArray(data)
	if err != nil {
		return nil, nil, fmt.Errorf("decoding PState: %w", err)
	}

	return parsePStateMaps(ps)
}

// parseCertPoolParamsMap decodes a map of pool key hash -> pool
// params for the CertState import path. Handles both definite
// and indefinite-length maps.
func parseCertPoolParamsMap(data []byte) ([]ParsedPool, error) {
	return parseCertPoolParamsMapWith(data, parsePoolParamsOrDistr)
}

func parseCertPoolRegistrationMap(data []byte) ([]ParsedPool, error) {
	return parseCertPoolParamsMapWith(data, parsePoolRegistration)
}

func parseCertPoolParamsMapWith(
	data []byte,
	parse func([]byte, []byte) (*ParsedPool, error),
) ([]ParsedPool, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding pool params map: %w", err,
		)
	}

	pools := make([]ParsedPool, 0, len(entries))
	var skipped int
	for _, entry := range entries {
		var poolKeyHash []byte
		if _, pErr := cbor.Decode(
			entry.KeyRaw, &poolKeyHash,
		); pErr != nil || len(poolKeyHash) != 28 {
			skipped++
			continue
		}

		pool, err := parse(
			poolKeyHash, entry.ValueRaw,
		)
		if err != nil {
			skipped++
			continue
		}

		pools = append(pools, *pool)
	}

	var warning error
	if skipped > 0 {
		warning = fmt.Errorf(
			"pool params map: skipped %d of %d entries",
			skipped, len(entries),
		)
	}
	return pools, warning
}

// parseDState decodes the delegation state.
// Modern ledger snapshots encode DState as:
//
//	[Accounts, FutureGenDelegs, GenDelegs, InstantaneousRewards]
//
// where Accounts is era-specific:
//   - Shelley-family eras: [credentialMap, ptrMap]
//   - Conway-era: direct credentialMap
//
// Historical snapshots may still surface the older unified-map
// layout, so the downstream credential parser accepts all of the
// known account encodings.
func parseDState(data []byte) ([]ParsedAccount, error) {
	ds, err := decodeRawElements(data)
	if err != nil {
		return nil, fmt.Errorf("decoding DState: %w", err)
	}

	if len(ds) < 1 {
		return nil, fmt.Errorf(
			"DState has %d elements, expected at least 1",
			len(ds),
		)
	}

	// Parse the accounts/unified map payload.
	return parseUMap(ds[0])
}

// parseUMap decodes the era-specific account payload:
//   - Shelley-family eras: [credentialMap, ptrMap]
//   - Conway-era: direct credentialMap
//   - Historical snapshots: unified-map-like account payloads
func parseUMap(data []byte) ([]ParsedAccount, error) {
	umapArr, err := decodeRawArray(data)
	if err != nil {
		// If it's not an array, try as a direct map
		return parseCredentialMap(data)
	}

	if len(umapArr) < 1 {
		return nil, nil
	}

	return parseCredentialMap(umapArr[0])
}

// parseCredentialMap decodes the credential -> account-state map
// using decodeMapEntries to handle indefinite-length maps (0xbf)
// and non-comparable array keys. Snapshot imports have surfaced
// multiple account-state encodings over time:
//   - ConwayAccountState = [balance, deposit, pool?, drep?]
//   - ShelleyAccountState = [ptr, balance, deposit, pool?]
//   - Legacy UMElem = [rdPair, pool?, drep?, ...]
func parseCredentialMap(
	data []byte,
) ([]ParsedAccount, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding credential map: %w", err,
		)
	}

	accounts := make([]ParsedAccount, 0, len(entries))
	var skipped int
	var decodeErrors int
	var partialParses int
	for _, entry := range entries {
		cred, err := parseCredential(entry.KeyRaw)
		if err != nil {
			skipped++
			continue
		}

		acct := ParsedAccount{
			StakingKey: cred,
			Active:     true,
		}

		// Decode the account-state payload. If the shape is
		// unknown, the account cannot be reconstructed, so skip
		// the entry entirely.
		var elem []cbor.RawMessage
		if _, err := cbor.Decode(
			entry.ValueRaw, &elem,
		); err != nil {
			decodeErrors++
			continue
		}

		partial, ok := parseAccountState(elem, &acct)
		if !ok {
			decodeErrors++
			continue
		}

		if partial {
			partialParses++
		}

		accounts = append(accounts, acct)
	}

	var warning error
	var parts []string
	if skipped > 0 {
		parts = append(parts, fmt.Sprintf(
			"skipped %d", skipped,
		))
	}
	if decodeErrors > 0 {
		parts = append(parts, fmt.Sprintf(
			"%d decode errors", decodeErrors,
		))
	}
	if partialParses > 0 {
		parts = append(parts, fmt.Sprintf(
			"%d partial parses (some fields zeroed)",
			partialParses,
		))
	}
	if len(parts) > 0 {
		warning = fmt.Errorf(
			"credential map: %s out of %d entries",
			strings.Join(parts, ", "),
			len(entries),
		)
	}
	return accounts, warning
}

func parseAccountState(
	elem []cbor.RawMessage,
	acct *ParsedAccount,
) (bool, bool) {
	if partial, ok := parseConwayAccountState(elem, acct); ok {
		return partial, true
	}
	if partial, ok := parseShelleyAccountState(elem, acct); ok {
		return partial, true
	}
	if partial, ok := parseLegacyUMElem(elem, acct); ok {
		return partial, true
	}
	return false, false
}

func parseConwayAccountState(
	elem []cbor.RawMessage,
	acct *ParsedAccount,
) (bool, bool) {
	if len(elem) < 2 {
		return false, false
	}

	reward, ok := parseUint64(elem[0])
	if !ok {
		return false, false
	}
	deposit, ok := parseUint64(elem[1])
	if !ok {
		return false, false
	}

	acct.Reward = reward
	acct.Deposit = &deposit

	partial := false
	if len(elem) > 2 {
		poolHash, ok := parsePoolDelegation(elem[2])
		if ok {
			acct.PoolKeyHash = poolHash
		} else {
			partial = true
		}
	}
	if len(elem) > 3 && len(elem[3]) > 0 && elem[3][0] != 0xf6 {
		drepCred, err := parseDRepDelegation(elem[3])
		if err == nil {
			acct.DRepCred = drepCred
		} else {
			partial = true
		}
	}
	return partial, true
}

func parseShelleyAccountState(
	elem []cbor.RawMessage,
	acct *ParsedAccount,
) (bool, bool) {
	if len(elem) < 4 {
		return false, false
	}

	reward, ok := parseUint64(elem[1])
	if !ok {
		return false, false
	}
	deposit, ok := parseUint64(elem[2])
	if !ok {
		return false, false
	}

	acct.Reward = reward
	acct.Deposit = &deposit

	poolHash, ok := parsePoolDelegation(elem[3])
	if ok {
		acct.PoolKeyHash = poolHash
		return false, true
	}
	return true, true
}

func parseLegacyUMElem(
	elem []cbor.RawMessage,
	acct *ParsedAccount,
) (bool, bool) {
	if len(elem) < 1 {
		return false, false
	}

	var rdPair []uint64
	if _, err := cbor.Decode(elem[0], &rdPair); err != nil ||
		len(rdPair) == 0 {
		return false, false
	}

	acct.Reward = rdPair[0]
	if len(rdPair) > 1 {
		acct.Deposit = &rdPair[1]
	}

	partial := false
	if len(elem) > 1 {
		poolHash, ok := parsePoolDelegation(elem[1])
		if ok {
			acct.PoolKeyHash = poolHash
		} else {
			partial = true
		}
	}
	if len(elem) > 2 && len(elem[2]) > 0 && elem[2][0] != 0xf6 {
		drepCred, err := parseDRepDelegation(elem[2])
		if err == nil {
			acct.DRepCred = drepCred
		} else {
			partial = true
		}
	}
	return partial, true
}

func parseUint64(data []byte) (uint64, bool) {
	// The decoder reads null as zero, and a null is what puts an anchorless
	// DRepState in the shape of an account: only a CBOR unsigned integer is
	// accepted.
	if len(data) == 0 || data[0]>>5 != 0 {
		return 0, false
	}
	var value uint64
	if _, err := cbor.Decode(data, &value); err != nil {
		return 0, false
	}
	return value, true
}

// parsePoolDelegation decodes stake pool delegation values from UMElem.
// This supports both plain hash encoding and credential-like wrappers.
func parsePoolDelegation(data []byte) ([]byte, bool) {
	if len(data) == 0 || data[0] == 0xf6 {
		return nil, true
	}

	// Common case: raw 28-byte pool key hash.
	var poolHash []byte
	if _, err := cbor.Decode(data, &poolHash); err == nil {
		if len(poolHash) == 0 || len(poolHash) == 28 {
			return poolHash, true
		}
	}

	// Fallback: credential-like [type, hash] encoding.
	if cred, err := parseCredential(data); err == nil && len(cred.Hash) == 28 {
		return cred.Hash, true
	}

	// Fallback: generic 2-element array with hash at index 1.
	var parts []cbor.RawMessage
	if _, err := cbor.Decode(data, &parts); err == nil && len(parts) > 1 {
		var wrapped []byte
		if _, err := cbor.Decode(parts[1], &wrapped); err == nil {
			if len(wrapped) == 0 || len(wrapped) == 28 {
				return wrapped, true
			}
		}
	}

	return nil, false
}

func parsePStateWithRetirements(
	data []byte,
) ([]ParsedPool, map[uint64][][]byte, error) {
	ps, err := decodeRawElements(data)
	if err != nil {
		return nil, nil, fmt.Errorf("decoding PState: %w", err)
	}
	if len(ps) < 1 {
		return nil, nil, nil
	}

	return parsePStateMaps(ps)
}

func parsePStateMaps(ps [][]byte) ([]ParsedPool, map[uint64][][]byte, error) {
	type mapEntry struct {
		idx int
	}
	var maps []mapEntry
	for i, elem := range ps {
		if len(elem) == 0 {
			continue
		}
		major := elem[0] >> 5
		if major == 5 || elem[0] == 0xbf {
			maps = append(maps, mapEntry{idx: i})
		}
	}
	if len(maps) == 0 {
		return nil, nil, nil
	}

	type parsedMap struct {
		idx     int
		pools   []ParsedPool
		warning error
	}
	parsed := make([]parsedMap, 0, len(maps))
	var bestPools []ParsedPool
	var bestWarning error
	bestIdx := -1
	bestIsPoolParams := false
	for _, m := range maps {
		pools, warning := parseCertPoolParamsMap(ps[m.idx])
		parsed = append(parsed, parsedMap{m.idx, pools, warning})
		// poolParams precedes futurePoolParams in every supported layout.
		// Recognize malformed registrations by shape too: otherwise a staged
		// map with more decodable entries can replace the current map.
		isPoolParams := len(pools) > 0 || hasPoolParamsEntries(ps[m.idx])
		if bestIdx < 0 || (isPoolParams && !bestIsPoolParams) {
			bestPools = pools
			bestWarning = warning
			bestIdx = m.idx
			bestIsPoolParams = isPoolParams
		}
	}
	// Four-field PStates are [psVRFKeyHashes, psStakePools,
	// psFutureStakePoolParams, psRetiring] or the older [poolParams,
	// futurePoolParams, retiring, deposits]. The first pool-keyed map is
	// current only at index 0, or at index 1 when its values omit the
	// operator as psStakePools does; futurePoolParams values carry it. A
	// pool-keyed map anywhere else is staged, and the current map is empty.
	if len(ps) == 4 && bestIsPoolParams && bestIdx > 0 &&
		(bestIdx > 1 || poolMapCarriesOperator(ps[bestIdx])) {
		bestPools, bestWarning, bestIdx = nil, nil, bestIdx-1
	}
	// An empty poolParams map has no entries to recognize by shape, so a
	// lone staged map would otherwise be read as the current one. A
	// registered pool always has a deposit, so a pool-keyed map that follows
	// an empty map and has none is futurePoolParams. The four-field layout is
	// excluded: UTxO-HD snapshots put the current pools at index 1 behind an
	// empty map and keep each deposit inside the pool record, so there the
	// two cases cannot be told apart.
	if len(ps) != 4 && bestIsPoolParams && bestIdx > 0 &&
		isEmptyCborMap(ps[bestIdx-1]) &&
		!poolsHaveDeposits(bestPools, ps, bestIdx) {
		bestPools, bestWarning, bestIdx = nil, nil, bestIdx-1
	}
	var mapErrs []error
	if bestWarning != nil {
		mapErrs = append(mapErrs, bestWarning)
	}
	if len(bestPools) > 0 {
		if err := mergePoolDeposits(bestPools, ps, bestIdx); err != nil {
			mapErrs = append(mapErrs, err)
		}
	}
	for _, p := range parsed {
		if p.idx <= bestIdx {
			continue
		}
		// The adjacent future map can contain only malformed entries;
		// zero successfully decoded pools must not erase its warning.
		if len(p.pools) == 0 &&
			(p.idx != bestIdx+1 || p.warning == nil) &&
			!hasPoolParamsEntries(ps[p.idx]) {
			continue
		}
		future, warning := parseCertPoolRegistrationMap(ps[p.idx])
		if err := mergeFuturePoolParams(bestPools, future, warning); err != nil {
			mapErrs = append(mapErrs, err)
		}
		break
	}
	retirementIndices := make([]int, 0, len(ps))
	if len(ps) == 4 && bestIdx == 0 {
		// Shelley PState is [poolParams, futurePoolParams,
		// retiring, poolDeposits]. The field position is the only
		// reliable discriminator when a malformed deposit map contains
		// small values.
		retirementIndices = append(retirementIndices, 2)
	} else {
		for i, elem := range ps {
			if i == bestIdx || len(elem) == 0 {
				continue
			}
			major := elem[0] >> 5
			if major == 5 || elem[0] == 0xbf {
				retirementIndices = append(retirementIndices, i)
			}
		}
	}
	retirements, err := mergePoolRetirements(
		bestPools, ps, retirementIndices,
	)
	if err != nil {
		mapErrs = append(mapErrs, err)
	}
	for i := range bestPools {
		bestPools[i].DepositUnknown = !bestPools[i].depositSeen
	}
	return bestPools, retirements, errors.Join(mapErrs...)
}

// poolMapCarriesOperator reports whether every value in a pool-keyed map
// starts with the operator key hash, as futurePoolParams values do.
func poolMapCarriesOperator(data []byte) bool {
	entries, err := decodeMapEntries(data)
	if err != nil || len(entries) == 0 {
		return false
	}
	for _, entry := range entries {
		var key []byte
		if _, err := cbor.Decode(entry.KeyRaw, &key); err != nil {
			return false
		}
		fields, err := decodeRawArray(entry.ValueRaw)
		if err != nil || len(fields) == 0 {
			return false
		}
		var operator []byte
		if _, err := cbor.Decode(fields[0], &operator); err != nil ||
			!bytes.Equal(operator, key) {
			return false
		}
	}
	return true
}

func isEmptyCborMap(data []byte) bool {
	entries, err := decodeMapEntries(data)
	return err == nil && len(entries) == 0
}

// poolsHaveDeposits reports whether any PState map other than the one at
// poolParamsIdx holds a deposit for one of pools.
func poolsHaveDeposits(
	pools []ParsedPool,
	ps [][]byte,
	poolParamsIdx int,
) bool {
	for i, elem := range ps {
		if i == poolParamsIdx {
			continue
		}
		deposits, _ := parsePoolUint64Map(elem)
		if !looksLikeDeposits(deposits) {
			continue
		}
		for j := range pools {
			if _, ok := deposits[hex.EncodeToString(
				pools[j].PoolKeyHash,
			)]; ok {
				return true
			}
		}
	}
	return false
}

func hasPoolParamsEntries(data []byte) bool {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		var key []byte
		if _, err := cbor.Decode(entry.KeyRaw, &key); err != nil || len(key) != poolKeyHashLen {
			continue
		}
		if _, err := decodeRawArray(entry.ValueRaw); err == nil {
			return true
		}
	}
	return false
}

// mergeFuturePoolParams attaches the PState futurePoolParams entries -- the
// re-registrations staged during the snapshot's epoch and not yet promoted --
// to the pools they re-register. Only the map that decodes as pool parameters
// but is not poolParams can be futurePoolParams: the other PState maps carry
// scalars or VRF keys. The pool's deposit is carried forward because a
// re-registration of a registered pool pays none.
//
// An entry that cannot be decoded or has no registered pool is an error: it
// is a re-registration the node would otherwise never apply.
func mergeFuturePoolParams(
	pools []ParsedPool,
	future []ParsedPool,
	warning error,
) error {
	if pools == nil {
		return errors.New("future pool params without current pool params")
	}
	byHash := make(map[string]int, len(pools))
	for i := range pools {
		byHash[string(pools[i].PoolKeyHash)] = i
	}
	var errs []error
	if warning != nil {
		errs = append(errs, fmt.Errorf("future pool params: %w", warning))
	}
	for i := range future {
		idx, ok := byHash[string(future[i].PoolKeyHash)]
		if !ok {
			errs = append(errs, fmt.Errorf(
				"future pool params for unregistered pool %x",
				future[i].PoolKeyHash,
			))
			continue
		}
		f := future[i]
		f.Deposit = pools[idx].Deposit
		pools[idx].FutureParams = &f
	}
	return errors.Join(errs...)
}

func mergePoolDeposits(
	pools []ParsedPool,
	ps [][]byte,
	poolParamsIdx int,
) error {
	// The Shelley PState is [poolParams, futurePoolParams, retiring,
	// poolDeposits]. Its deposits are taken by position, as its retirements
	// are: the magnitude test below cannot recognize a network whose pool
	// deposit is below one ADA, and a zero deposit is a real one.
	if len(ps) == 4 && poolParamsIdx == 0 {
		deposits, malformed := parsePoolUint64Map(ps[3])
		if deposits != nil {
			if malformed > 0 {
				return fmt.Errorf(
					"pool deposit map: %d malformed entries",
					malformed,
				)
			}
			applyPoolDeposits(pools, deposits)
			return nil
		}
	}
	for i, elem := range ps {
		if i == poolParamsIdx {
			continue
		}
		deposits, malformed := parsePoolUint64Map(elem)
		if deposits == nil || !looksLikeDeposits(deposits) {
			continue
		}
		if malformed > 0 {
			return fmt.Errorf(
				"pool deposit map: %d malformed entries",
				malformed,
			)
		}
		applyPoolDeposits(pools, deposits)
		return nil
	}
	return nil
}

func applyPoolDeposits(pools []ParsedPool, deposits map[string]uint64) {
	for j := range pools {
		if dep, ok := deposits[hex.EncodeToString(
			pools[j].PoolKeyHash,
		)]; ok {
			pools[j].Deposit = dep
			pools[j].depositSeen = true
		}
	}
}

// parsePoolUint64Map decodes a CBOR map of pool key hash -> unsigned
// integer, keyed by hex-encoded pool key hash. Both PState maps that
// carry scalar values have this shape: poolDeposits (lovelace) and
// retiring (epoch numbers). Returns nil when the input is not a map;
// entries whose key or value fails to decode, or whose key is not a
// pool key hash, are left out and counted, which is how maps of a
// different value shape (futurePoolParams, whose values are arrays)
// decode to an empty result rather than an error. A caller that
// selects the map as deposits or retirements must reject a non-zero
// count: dropping an entry loses a deposit or a scheduled retirement.
func parsePoolUint64Map(data []byte) (map[string]uint64, int) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, 0
	}

	values := make(map[string]uint64, len(entries))
	var malformed int
	for _, entry := range entries {
		var keyHash []byte
		if _, err := cbor.Decode(
			entry.KeyRaw, &keyHash,
		); err != nil || len(keyHash) != poolKeyHashLen {
			malformed++
			continue
		}

		var amount uint64
		if _, err := cbor.Decode(
			entry.ValueRaw, &amount,
		); err != nil {
			malformed++
			continue
		}

		values[hex.EncodeToString(keyHash)] = amount
	}

	return values, malformed
}

// looksLikeDeposits returns true if the map values are plausibly
// lovelace deposit amounts rather than epoch numbers. Pool deposits
// are >= 1 ADA (1,000,000 lovelace) on all networks, while epoch
// numbers are small (currently < 1,000). We check whether the
// majority of values exceed this threshold.
func looksLikeDeposits(m map[string]uint64) bool {
	if len(m) == 0 {
		return false
	}
	var large int
	for _, v := range m {
		if v >= minDepositLovelace {
			large++
		}
	}
	// Require at least half the values to look like deposits.
	// Use multiplication to avoid integer division rounding.
	return large*2 >= len(m)
}

// minDepositLovelace separates a pool deposit from a retirement epoch.
// Pool deposits are at least 1 ADA on every network, while epoch numbers
// are small (currently < 1,000), so the two PState maps that share the
// pool-key-hash -> uint64 shape are told apart by magnitude.
const minDepositLovelace = 1_000_000 // 1 ADA

// poolKeyHashLen is the length in bytes of a pool key hash, whose
// hex encoding is twice that.
const poolKeyHashLen = 28

// mergePoolRetirements decodes the selected PState retirement maps -- pool key
// hash -> the epoch the pool is scheduled to retire at -- and records the
// epoch on matching parsed pools. Unknown keys are retained so the importer
// can report a partial pool-parameter decode instead of silently dropping a
// scheduled retirement.
func mergePoolRetirements(
	pools []ParsedPool,
	ps [][]byte,
	retirementIndices []int,
) (map[uint64][][]byte, error) {
	known := make(map[string]struct{}, len(pools))
	for i := range pools {
		known[hex.EncodeToString(pools[i].PoolKeyHash)] = struct{}{}
	}
	for _, i := range retirementIndices {
		elem := ps[i]
		retiring, malformed := parsePoolUint64Map(elem)
		if !looksLikeRetiringEpochs(retiring, known) {
			continue
		}
		if malformed > 0 {
			return nil, fmt.Errorf(
				"pool retirement map: %d malformed entries",
				malformed,
			)
		}
		result := make(map[uint64][][]byte)
		for j := range pools {
			epoch, ok := retiring[hex.EncodeToString(
				pools[j].PoolKeyHash,
			)]
			if !ok {
				continue
			}
			pools[j].RetiringEpoch = &epoch
			result[epoch] = append(
				result[epoch],
				slices.Clone(pools[j].PoolKeyHash),
			)
		}
		for keyHash, epoch := range retiring {
			if _, ok := known[keyHash]; !ok {
				decoded, err := hex.DecodeString(keyHash)
				if err == nil {
					result[epoch] = append(result[epoch], decoded)
				}
			}
		}
		return result, nil
	}
	return nil, nil
}

// looksLikeRetiringEpochs reports whether m is plausibly the PState
// `retiring` map: non-empty, keyed by pool key hashes, every value small
// enough to be an epoch number rather than a lovelace deposit, and mostly
// naming pools that poolParams also registered.
//
// The poolParams check is a majority rather than a requirement on every key.
// A retiring pool whose params entry failed to parse is absent from pools,
// and rejecting the whole map over one such key would drop every other pool's
// retirement too. Unknown keys are retained for import-time validation.
func looksLikeRetiringEpochs(
	m map[string]uint64,
	known map[string]struct{},
) bool {
	if len(m) == 0 {
		return false
	}
	var recognized int
	for keyHash, epoch := range m {
		if len(keyHash) != 2*poolKeyHashLen {
			return false
		}
		if epoch >= minDepositLovelace {
			return false
		}
		if _, ok := known[keyHash]; ok {
			recognized++
		}
	}
	// Use multiplication to avoid integer division rounding.
	return recognized*2 >= len(m)
}

// ErrNotPoolParams signals that the input CBOR is not shaped like a full
// PoolParams registration (either not an array or too short). Callers can
// use errors.Is(err, ErrNotPoolParams) to decide whether to try decoding
// the input as the compact PoolDistr shape. Any other decode failure
// indicates the value looked like PoolParams but was malformed, and must
// not silently fall back.
var ErrNotPoolParams = errors.New("not pool params shape")

// parsePoolParams decodes a single pool's parameters.
// PoolParams = [
//
//	operator,      -- PoolKeyHash (28 bytes)
//	vrfKeyHash,    -- 32 bytes
//	leiosKey,      -- optional [96-byte BLS key, 48-byte PoP] (Dijkstra)
//	pledge,        -- Coin
//	cost,          -- Coin
//	margin,        -- UnitInterval (tag 30, [num, denom])
//	rewardAccount, -- reward address bytes
//	poolOwners,    -- set of key hashes
//	relays,        -- array of relay entries
//	poolMetadata,  -- optional [url, hash]
//
// ]
func parsePoolParams(
	poolKeyHash []byte,
	data []byte,
) (*ParsedPool, error) {
	var params []cbor.RawMessage
	if _, err := cbor.Decode(data, &params); err != nil {
		return nil, fmt.Errorf(
			"%w: decoding pool params array: %w",
			ErrNotPoolParams, err,
		)
	}
	if len(params) < 7 {
		return nil, fmt.Errorf(
			"%w: pool params has %d elements, expected at least 7",
			ErrNotPoolParams, len(params),
		)
	}

	if pool, ok, err := parsePoolParamsWithoutOperator(
		poolKeyHash,
		params,
	); ok || err != nil {
		return pool, err
	}

	pool := &ParsedPool{
		PoolKeyHash: poolKeyHash,
	}

	// VRF key hash (index 1). A valid full PoolParams registration
	// always has a 32-byte hash here; anything else means the value
	// is actually the compact PoolDistr shape (VRF lives elsewhere)
	// and should trigger the fallback via ErrNotPoolParams.
	if _, err := cbor.Decode(
		params[1],
		&pool.VrfKeyHash,
	); err != nil {
		return nil, fmt.Errorf(
			"%w: decoding VRF key hash: %w",
			ErrNotPoolParams, err,
		)
	}
	if len(pool.VrfKeyHash) != 32 {
		return nil, fmt.Errorf(
			"%w: VRF key hash is %d bytes, expected 32",
			ErrNotPoolParams, len(pool.VrfKeyHash),
		)
	}

	leiosOffset, leiosKey, keyRegistrationEpoch, err := optionalLeiosKeyOffset(
		params,
		2,
	)
	if err != nil {
		return nil, err
	}
	if len(params) < 7+leiosOffset {
		return nil, fmt.Errorf(
			"%w: pool params has %d elements, expected at least %d",
			ErrNotPoolParams,
			len(params),
			7+leiosOffset,
		)
	}
	if leiosKey != nil {
		pool.LeiosKeyPublic = leiosKey.PublicKey
		pool.LeiosKeyPossessionProof = leiosKey.PossessionProof
		pool.LeiosKeyRegistrationEpoch = keyRegistrationEpoch
	}

	// Pledge (legacy index 2; Dijkstra index 3 when Leios key/null is present)
	if _, err := cbor.Decode(
		params[2+leiosOffset],
		&pool.Pledge,
	); err != nil {
		return nil, fmt.Errorf("decoding pledge: %w", err)
	}

	// Cost (legacy index 3)
	if _, err := cbor.Decode(
		params[3+leiosOffset],
		&pool.Cost,
	); err != nil {
		return nil, fmt.Errorf("decoding cost: %w", err)
	}

	// Margin (legacy index 4) - CBOR tag 30 [num, denom]
	var marginOK bool
	pool.MarginNum, pool.MarginDen, marginOK = parseRational(
		params[4+leiosOffset],
	)
	if !marginOK {
		return nil, fmt.Errorf("decoding margin for pool %x", poolKeyHash)
	}

	// Reward account (legacy index 5)
	rewardAccount, rewardAccountTag, ok := parseRewardAccount(
		params[5+leiosOffset],
	)
	if !ok {
		return nil, fmt.Errorf(
			"decoding reward account for pool %x",
			poolKeyHash,
		)
	}
	pool.RewardAccount = rewardAccount
	pool.RewardAccountCredentialTag = rewardAccountTag

	// Owners (legacy index 6) - set of 28-byte key hashes
	owners, err := parsePoolOwners(params[6+leiosOffset])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding owners for pool %x: %w",
			poolKeyHash,
			err,
		)
	}
	pool.Owners = owners

	// Relays (legacy index 7) - array of relay entries
	if len(params) > 7+leiosOffset {
		relays, err := parseRelays(params[7+leiosOffset])
		if err != nil {
			return nil, fmt.Errorf(
				"decoding relays for pool %x: %w",
				poolKeyHash,
				err,
			)
		}
		pool.Relays = relays
	}

	// Pool metadata (legacy index 8) - null or [url, hash]
	if len(params) > 8+leiosOffset {
		if err := parsePoolMetadata(params[8+leiosOffset], pool); err != nil {
			return nil, fmt.Errorf(
				"decoding metadata for pool %x: %w",
				poolKeyHash,
				err,
			)
		}
	}

	return pool, nil
}

func parsePoolParamsWithoutOperator(
	poolKeyHash []byte,
	params []cbor.RawMessage,
) (*ParsedPool, bool, error) {
	var vrfKeyHash []byte
	vrfDecoded := false
	if _, decodeErr := cbor.Decode(
		params[0],
		&vrfKeyHash,
	); decodeErr == nil {
		vrfDecoded = true
	}
	if !vrfDecoded || len(vrfKeyHash) != 32 {
		return nil, false, nil
	}

	pool := &ParsedPool{
		PoolKeyHash: slices.Clone(poolKeyHash),
		VrfKeyHash:  vrfKeyHash,
	}

	leiosOffset, leiosKey, keyRegistrationEpoch, err := optionalLeiosKeyOffset(
		params,
		1,
	)
	if err != nil {
		return nil, true, err
	}
	if len(params) < 7+leiosOffset {
		return nil, true, fmt.Errorf(
			"pool state has %d elements, expected at least %d",
			len(params),
			7+leiosOffset,
		)
	}
	if leiosKey != nil {
		pool.LeiosKeyPublic = leiosKey.PublicKey
		pool.LeiosKeyPossessionProof = leiosKey.PossessionProof
		pool.LeiosKeyRegistrationEpoch = keyRegistrationEpoch
	}

	if _, err := cbor.Decode(
		params[1+leiosOffset],
		&pool.Pledge,
	); err != nil {
		return nil, true, fmt.Errorf("decoding pledge: %w", err)
	}
	if _, err := cbor.Decode(
		params[2+leiosOffset],
		&pool.Cost,
	); err != nil {
		return nil, true, fmt.Errorf("decoding cost: %w", err)
	}

	var marginOK bool
	pool.MarginNum, pool.MarginDen, marginOK = parseRational(
		params[3+leiosOffset],
	)
	if !marginOK {
		return nil, true, fmt.Errorf(
			"decoding margin for pool %x",
			poolKeyHash,
		)
	}

	rewardAccount, rewardAccountTag, ok := parseRewardAccount(
		params[4+leiosOffset],
	)
	if !ok {
		return nil, true, fmt.Errorf(
			"decoding reward account for pool %x",
			poolKeyHash,
		)
	}
	pool.RewardAccount = rewardAccount
	pool.RewardAccountCredentialTag = rewardAccountTag

	owners, err := parsePoolOwners(params[5+leiosOffset])
	if err != nil {
		return nil, true, fmt.Errorf(
			"decoding owners for pool %x: %w",
			poolKeyHash,
			err,
		)
	}
	pool.Owners = owners
	if len(params) > 6+leiosOffset {
		relays, err := parseRelays(params[6+leiosOffset])
		if err != nil {
			return nil, true, fmt.Errorf(
				"decoding relays for pool %x: %w",
				poolKeyHash,
				err,
			)
		}
		pool.Relays = relays
	}
	if len(params) > 7+leiosOffset {
		if err := parsePoolMetadata(params[7+leiosOffset], pool); err != nil {
			return nil, true, fmt.Errorf(
				"decoding metadata for pool %x: %w",
				poolKeyHash,
				err,
			)
		}
	}
	if len(params) > 8+leiosOffset {
		if _, err := cbor.Decode(
			params[8+leiosOffset],
			&pool.Deposit,
		); err != nil {
			return nil, true, fmt.Errorf(
				"decoding pool deposit: %w",
				err,
			)
		}
		pool.depositSeen = true
	}

	return pool, true, nil
}

// optionalLeiosKeyOffset reports whether the given pool-parameter position is
// occupied by Dijkstra's optional Leios key, decoding it when present. The
// ledger's PV12 decoder accepts both an omitted field and an explicit null,
// so snapshot import must preserve the same distinction when locating all
// fields that follow it. The returned key is nil unless a real (non-null)
// Leios key was decoded; its proof of possession is not verified here (see
// ParsedPool.LeiosKeyPublic).
func optionalLeiosKeyOffset(
	params []cbor.RawMessage,
	index int,
) (int, *lcommon.LeiosKey, *uint64, error) {
	if len(params) <= index || len(params[index]) == 0 {
		return 0, nil, nil, nil
	}
	if len(params[index]) == 1 && params[index][0] == 0xf6 {
		return 1, nil, nil, nil
	}
	// A legacy pledge/cost is an unsigned integer. Only an array at this
	// position can be the new Leios key; if it is an array, validate its
	// exact key/proof shape through gouroboros rather than shifting on a
	// malformed value.
	if params[index][0]>>5 != 4 {
		return 0, nil, nil, nil
	}
	key, registrationEpoch, err := decodeOptionalLeiosKey(params[index])
	if err != nil {
		return 0, nil, nil, err
	}
	return 1, key, registrationEpoch, nil
}

func parseRewardAccount(data []byte) ([]byte, uint8, bool) {
	var direct []byte
	if _, err := cbor.Decode(data, &direct); err == nil {
		return normalizeRewardAccountBytes(direct)
	}

	if cred, err := parseCredential(data); err == nil && len(cred.Hash) > 0 {
		credentialTag, tagErr := models.CredentialTagFromUint(
			uint(cred.Type),
		)
		if tagErr != nil {
			return nil, 0, false
		}
		return cred.Hash, credentialTag, true
	}

	var parts []cbor.RawMessage
	if _, err := cbor.Decode(data, &parts); err != nil || len(parts) < 2 {
		return nil, 0, false
	}
	if cred, err := parseCredential(parts[1]); err == nil &&
		len(cred.Hash) > 0 {
		credentialTag, tagErr := models.CredentialTagFromUint(
			uint(cred.Type),
		)
		if tagErr != nil {
			return nil, 0, false
		}
		return cred.Hash, credentialTag, true
	}
	if _, err := cbor.Decode(parts[1], &direct); err == nil {
		return normalizeRewardAccountBytes(direct)
	}

	return nil, 0, false
}

func normalizeRewardAccountBytes(data []byte) ([]byte, uint8, bool) {
	switch len(data) {
	case 28:
		return slices.Clone(data), 0, true
	case 29:
		switch data[0] >> 4 {
		case 14:
			return slices.Clone(data[1:]), 0, true
		case 15:
			return slices.Clone(data[1:]), 1, true
		default:
			return nil, 0, false
		}
	default:
		return nil, 0, false
	}
}

// parsePoolOwners decodes a pool's owner key hash set. Every owner must be
// a 28-byte key hash: an owner dropped or misread here changes the owner
// stake the pool's pledge is checked against and its leader rewards.
func parsePoolOwners(data []byte) ([][]byte, error) {
	var owners []cbor.RawMessage
	if _, err := cbor.Decode(data, &owners); err != nil {
		return nil, err
	}
	ret := make([][]byte, 0, len(owners))
	for i, ownerRaw := range owners {
		var ownerHash []byte
		if _, err := cbor.Decode(ownerRaw, &ownerHash); err != nil {
			return nil, fmt.Errorf("owner %d: %w", i, err)
		}
		if len(ownerHash) != credentialHashSize {
			return nil, fmt.Errorf(
				"owner %d hash is %d bytes, expected %d",
				i,
				len(ownerHash),
				credentialHashSize,
			)
		}
		ret = append(ret, ownerHash)
	}
	return ret, nil
}

func parsePoolParamsOrDistr(
	poolKeyHash []byte,
	data []byte,
) (*ParsedPool, error) {
	pool, err := parsePoolRegistration(poolKeyHash, data)
	if err == nil {
		return pool, nil
	}
	// Only fall back to the compact PoolDistr shape when the input
	// clearly isn't a full PoolParams registration. A malformed full
	// registration (e.g. bad VRF key, bad pledge) must surface its
	// own error rather than getting reinterpreted as PoolDistr, whose
	// decoder will happily latch onto any 32-byte field it finds.
	if !errors.Is(err, ErrNotPoolParams) {
		return nil, err
	}
	pool, distrErr := parsePoolDistrEntry(poolKeyHash, data)
	if distrErr == nil {
		return pool, nil
	}
	return nil, fmt.Errorf(
		"parsing pool params: %w; parsing pool distribution: %w",
		err,
		distrErr,
	)
}

func parsePoolRegistration(
	poolKeyHash []byte,
	data []byte,
) (*ParsedPool, error) {
	pool, err := parsePoolParams(poolKeyHash, data)
	if err == nil || !errors.Is(err, ErrNotPoolParams) {
		return pool, err
	}
	fields, fieldsErr := decodeRawArray(data)
	if fieldsErr != nil {
		return nil, err
	}
	pool, snapshotErr := parseSnapshotPoolParams(poolKeyHash, fields)
	if snapshotErr == nil {
		return pool, nil
	}
	return nil, err
}

// snapshotPoolParamsFields is the field count of the UTxO-HD snapshot pool
// record. The layout is the stake pair this record adds -- the pool's stake
// and its share of the total -- followed by the registration parameters:
//
//	0  stake (coin)
//	1  stake share (unit interval)
//	2  owners (set of addr_keyhash)
//	3  reserved: a second stake-shaped figure, unused here
//	4  vrf_keyhash
//	5  optional active Leios key state (w32 and later only)
//	6  pledge (coin)
//	7  cost (coin)
//	8  margin (unit interval)
//	9  delegator count (spssNumDelegators), zero-stake delegators included
//	10 reward account credential
//
// Pre-w32 records omit field 5 and therefore contain ten fields.
const (
	snapshotPoolParamsFieldsLegacy = 10
	snapshotPoolParamsFieldsLeios  = 11
)

const (
	snapshotPoolOwnersIdx   = 2
	snapshotPoolVrfIdx      = 4
	snapshotPoolLeiosKeyIdx = 5
)

// parseSnapshotPoolParams decodes the registration parameters a UTxO-HD
// snapshot keeps alongside each pool's stake.
//
// This is what makes a bootstrapped node able to seed the reward rounds for
// the epochs its snapshots cover. Those epochs' parameters cannot be
// recovered from cert state, which holds only pools registered *now*: a pool
// that held stake in the go or set snapshot and retired before the snapshot's
// own epoch is absent there, so its delegators' stake could not be
// attributed and the whole epoch's basis was dropped. The snapshot describes
// the pool set as it stood in that epoch, retired pools included, which is
// exactly the set the reward round for that epoch needs.
//
// Every field read is checked rather than assumed. The layout is not part of
// any published CDDL -- the on-chain pool_params is a different, 9-field
// shape led by the operator -- so it was established by decoding real
// snapshots, and a future format change must degrade to the VRF-only
// fallback rather than quietly mapping a field onto the wrong parameter.
// Pledge, cost and margin feed reward arithmetic directly, so a wrong value
// there would be credited rather than visibly refused.
func parseSnapshotPoolParams(
	poolKeyHash []byte,
	fields [][]byte,
) (*ParsedPool, error) {
	if len(fields) != snapshotPoolParamsFieldsLegacy &&
		len(fields) != snapshotPoolParamsFieldsLeios {
		return nil, fmt.Errorf(
			"%w: snapshot pool params has %d fields, expected %d or %d",
			ErrNotPoolParams,
			len(fields),
			snapshotPoolParamsFieldsLegacy,
			snapshotPoolParamsFieldsLeios,
		)
	}
	leiosOffset := 0
	var leiosKey *lcommon.LeiosKey
	var keyRegistrationEpoch *uint64
	if len(fields) == snapshotPoolParamsFieldsLeios {
		leiosOffset = 1
		var err error
		leiosKey, keyRegistrationEpoch, err = decodeOptionalLeiosKey(
			fields[snapshotPoolLeiosKeyIdx],
		)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrNotPoolParams, err)
		}
	}
	pledgeIdx := 5 + leiosOffset
	costIdx := 6 + leiosOffset
	marginIdx := 7 + leiosOffset
	delegatorsIdx := 8 + leiosOffset
	rewardAccountIdx := 9 + leiosOffset

	var vrfKeyHash []byte
	if _, err := cbor.Decode(
		fields[snapshotPoolVrfIdx], &vrfKeyHash,
	); err != nil || len(vrfKeyHash) != 32 {
		return nil, fmt.Errorf(
			"%w: no 32-byte VRF key hash at field %d",
			ErrNotPoolParams, snapshotPoolVrfIdx,
		)
	}

	var pledge, cost uint64
	if _, err := cbor.Decode(
		fields[pledgeIdx], &pledge,
	); err != nil {
		return nil, fmt.Errorf(
			"%w: decoding pledge: %w", ErrNotPoolParams, err,
		)
	}
	if _, err := cbor.Decode(fields[costIdx], &cost); err != nil {
		return nil, fmt.Errorf(
			"%w: decoding cost: %w", ErrNotPoolParams, err,
		)
	}

	marginNum, marginDen, ok := parseRational(
		fields[marginIdx],
	)
	// A margin outside [0,1] means this field is not a margin. The gate
	// downstream rejects such a basis anyway; failing here instead keeps a
	// misread from being presented as a pool parameter at all.
	if !ok || marginDen == 0 || marginNum > marginDen {
		return nil, fmt.Errorf(
			"%w: field %d is not a unit interval",
			ErrNotPoolParams, marginIdx,
		)
	}

	rewardAccount, err := parseCredential(
		fields[rewardAccountIdx],
	)
	if err != nil || len(rewardAccount.Hash) != credentialHashSize {
		return nil, fmt.Errorf(
			"%w: field %d is not a credential",
			ErrNotPoolParams, rewardAccountIdx,
		)
	}

	var numDelegators uint64
	if _, err := cbor.Decode(
		fields[delegatorsIdx], &numDelegators,
	); err != nil {
		return nil, fmt.Errorf(
			"%w: decoding delegator count: %w", ErrNotPoolParams, err,
		)
	}

	owners, err := parseSnapshotPoolOwners(fields[snapshotPoolOwnersIdx])
	if err != nil {
		return nil, fmt.Errorf(
			"%w: decoding owners: %w", ErrNotPoolParams, err,
		)
	}

	pool := &ParsedPool{
		PoolKeyHash:   slices.Clone(poolKeyHash),
		VrfKeyHash:    vrfKeyHash,
		Pledge:        pledge,
		Cost:          cost,
		MarginNum:     marginNum,
		MarginDen:     marginDen,
		RewardAccount: slices.Clone(rewardAccount.Hash),
		// #nosec G115 -- credential type is 0 or 1
		RewardAccountCredentialTag: uint8(rewardAccount.Type),
		Owners:                     owners,
		LeiosKeyRegistrationEpoch:  keyRegistrationEpoch,
		NumDelegators:              &numDelegators,
	}
	if leiosKey != nil {
		pool.LeiosKeyPublic = append([]byte(nil), leiosKey.PublicKey...)
		pool.LeiosKeyPossessionProof = append(
			[]byte(nil), leiosKey.PossessionProof...,
		)
	}
	return pool, nil
}

// decodeLeiosKeyState decodes a registered key as a pool state record holds
// it: [publicKey, registrationEpoch]. It reports false when data is not that
// shape, which is how a key with its possession proof is told apart.
func decodeLeiosKeyState(data []byte) (
	*lcommon.LeiosKey,
	*uint64,
	bool,
	error,
) {
	if len(data) == 0 || data[0]>>5 != 4 {
		return nil, nil, false, nil
	}
	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, nil, true, fmt.Errorf(
			"decoding pool state Leios key: %w", err,
		)
	}
	if len(fields) != 2 || len(fields[0]) == 0 || len(fields[1]) == 0 ||
		fields[0][0]>>5 != 2 || fields[1][0]>>5 != 0 {
		return nil, nil, false, nil
	}
	var publicKey []byte
	if _, err := cbor.Decode(fields[0], &publicKey); err != nil {
		return nil, nil, true, fmt.Errorf(
			"decoding pool state Leios public key: %w", err,
		)
	}
	var epoch uint64
	if _, err := cbor.Decode(fields[1], &epoch); err != nil {
		return nil, nil, true, fmt.Errorf(
			"decoding pool state Leios registration epoch: %w", err,
		)
	}
	if len(publicKey) != lcommon.LeiosBlsUncompressedPublicKeySize &&
		len(publicKey) != lcommon.LeiosBlsCompressedPublicKeySize {
		return nil, nil, true, fmt.Errorf(
			"pool state Leios key has a %d-byte public key, expected %d or %d",
			len(publicKey),
			lcommon.LeiosBlsUncompressedPublicKeySize,
			lcommon.LeiosBlsCompressedPublicKeySize,
		)
	}
	return &lcommon.LeiosKey{PublicKey: publicKey}, &epoch, true, nil
}

func decodeOptionalLeiosKey(data []byte) (
	*lcommon.LeiosKey,
	*uint64,
	error,
) {
	if len(data) == 0 || (len(data) == 1 && data[0] == 0xf6) {
		return nil, nil, nil
	}
	if key, epoch, active, err := decodeActiveLeiosKeyState(data); active {
		if err != nil {
			return nil, nil, err
		}
		return key, &epoch, nil
	}
	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, nil, fmt.Errorf("decoding optional Leios key: %w", err)
	}
	if len(fields) == 0 {
		return nil, nil, nil
	}
	keyData := data
	var registrationEpoch *uint64
	switch len(fields) {
	case 1:
		// A pool state record stores its registered key as a one-entry
		// list holding the proven public key and the epoch it was
		// registered in. The proof is not kept once it has been verified.
		if key, epoch, ok, stateErr := decodeLeiosKeyState(
			fields[0],
		); ok || stateErr != nil {
			return key, epoch, stateErr
		}
		keyData = fields[0]
	case 2:
		var epoch uint64
		if _, epochErr := cbor.Decode(fields[1], &epoch); epochErr == nil {
			keyData = fields[0]
			registrationEpoch = &epoch
		}
	default:
		return nil, nil, fmt.Errorf(
			"optional Leios key has %d fields, expected 0, 1, or 2",
			len(fields),
		)
	}
	if key, epoch, active, err := decodeActiveLeiosKeyState(keyData); active {
		if err != nil {
			return nil, nil, err
		}
		if registrationEpoch != nil && *registrationEpoch != epoch {
			return nil, nil, errors.New(
				"active Leios key has conflicting registration epochs",
			)
		}
		return key, &epoch, nil
	}
	var key lcommon.LeiosKey
	if _, err := cbor.Decode(keyData, &key); err != nil {
		return nil, nil, fmt.Errorf("decoding Leios key: %w", err)
	}
	return &key, registrationEpoch, nil
}

// decodeActiveLeiosKeyState recognizes the active pool state tuple
// [publicKey, effectiveEpoch]. The boolean reports whether data has that
// shape; a value of any other shape is not an error here because the caller
// decodes it as a registered key pair and reports a failure from that path.
// A tuple with the right shape but an unsupported key length is an error.
func decodeActiveLeiosKeyState(
	data []byte,
) (*lcommon.LeiosKey, uint64, bool, error) {
	publicKey, epoch, ok := splitActiveLeiosKeyState(data)
	if !ok {
		return nil, 0, false, nil
	}
	if len(publicKey) != lcommon.LeiosBlsCompressedPublicKeySize &&
		len(publicKey) != lcommon.LeiosBlsUncompressedPublicKeySize {
		return nil, 0, true, fmt.Errorf(
			"active Leios public key is %d bytes, expected %d or %d",
			len(publicKey),
			lcommon.LeiosBlsCompressedPublicKeySize,
			lcommon.LeiosBlsUncompressedPublicKeySize,
		)
	}
	// The ledger validates proof of possession when a key is registered and
	// retains only the public key and effective epoch in active pool state.
	key := &lcommon.LeiosKey{PublicKey: slices.Clone(publicKey)}
	return key, epoch, true, nil
}

// splitActiveLeiosKeyState returns the public key bytes and epoch of an
// active key tuple. The epoch must be a CBOR unsigned integer, since the
// decoder reads null and undefined as zero.
func splitActiveLeiosKeyState(data []byte) ([]byte, uint64, bool) {
	var items []cbor.RawMessage
	if _, err := cbor.Decode(data, &items); err != nil || len(items) != 2 {
		return nil, 0, false
	}
	epoch, ok := parseUint64(items[1])
	if !ok {
		return nil, 0, false
	}
	var publicKey []byte
	if _, err := cbor.Decode(items[0], &publicKey); err != nil {
		return nil, 0, false
	}
	return publicKey, epoch, true
}

// parseSnapshotPoolOwners decodes the owner set, which is a CBOR set (tag
// 258) or a plain array of 28-byte key hashes. An empty set is normal and is
// not an error; anything that is not a list of key hashes is.
func parseSnapshotPoolOwners(data []byte) ([][]byte, error) {
	raw, err := decodeRawArray(data)
	if err != nil {
		return nil, err
	}
	owners := make([][]byte, 0, len(raw))
	for _, entry := range raw {
		var hash []byte
		if _, err := cbor.Decode(entry, &hash); err != nil {
			return nil, err
		}
		if len(hash) != credentialHashSize {
			return nil, fmt.Errorf(
				"owner hash is %d bytes, expected %d",
				len(hash), credentialHashSize,
			)
		}
		owners = append(owners, hash)
	}
	return owners, nil
}

// parsePoolDistrEntry decodes the compact PoolDistr/UTxO-HD pool
// state shape used by current snapshots. The full registration
// parameters are not present in the legacy order, but the pool key and
// VRF key are enough to restore pool identity for header validation.
func parsePoolDistrEntry(
	poolKeyHash []byte,
	data []byte,
) (*ParsedPool, error) {
	const preferredVrfFieldIdx = 4

	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf("decoding pool distribution: %w", err)
	}

	var vrfKeyHash []byte
	if len(fields) > preferredVrfFieldIdx {
		if _, err := cbor.Decode(
			fields[preferredVrfFieldIdx],
			&vrfKeyHash,
		); err == nil && len(vrfKeyHash) == 32 {
			return &ParsedPool{
				PoolKeyHash: slices.Clone(poolKeyHash),
				VrfKeyHash:  vrfKeyHash,
			}, nil
		}
	}

	for idx, field := range fields {
		if idx == preferredVrfFieldIdx {
			continue
		}
		var candidate []byte
		if _, err := cbor.Decode(
			field,
			&candidate,
		); err == nil && len(candidate) == 32 {
			slog.Warn(
				"pool distribution VRF key hash found outside preferred field",
				"pool", hex.EncodeToString(poolKeyHash),
				"preferred_index", preferredVrfFieldIdx,
				"actual_index", idx,
			)
			return &ParsedPool{
				PoolKeyHash: slices.Clone(poolKeyHash),
				VrfKeyHash:  candidate,
			}, nil
		}
	}

	return nil, errors.New(
		"pool distribution does not contain a 32-byte VRF key hash",
	)
}

// parseRelays decodes an array of relay entries from CBOR.
func parseRelays(data []byte) ([]ParsedRelay, error) {
	var relayArr []cbor.RawMessage
	if _, err := cbor.Decode(data, &relayArr); err != nil {
		return nil, err
	}
	relays := make([]ParsedRelay, 0, len(relayArr))
	for i, raw := range relayArr {
		relay, err := parseRelay(raw)
		if err != nil {
			return nil, fmt.Errorf("relay %d: %w", i, err)
		}
		relays = append(relays, *relay)
	}
	return relays, nil
}

// parseRelay decodes a single relay entry.
func parseRelay(data []byte) (*ParsedRelay, error) {
	var fields []cbor.RawMessage
	if _, err := cbor.Decode(data, &fields); err != nil {
		return nil, err
	}
	if len(fields) < 1 {
		return nil, errors.New("empty relay array")
	}
	var relayType uint8
	if _, err := cbor.Decode(
		fields[0], &relayType,
	); err != nil {
		return nil, err
	}
	relay := &ParsedRelay{Type: relayType}
	// Port and addresses are nullable; a present value that does not decode
	// is malformed rather than absent.
	decodeField := func(idx int, dst any, name string) error {
		if len(fields) <= idx {
			return nil
		}
		if _, err := cbor.Decode(fields[idx], dst); err != nil {
			return fmt.Errorf("relay %s: %w", name, err)
		}
		return nil
	}
	switch relayType {
	case 0: // SingleHostAddr: [0, port, ipv4, ipv6]
		if err := decodeField(1, &relay.Port, "port"); err != nil {
			return nil, err
		}
		if err := decodeField(2, &relay.IPv4, "ipv4"); err != nil {
			return nil, err
		}
		if err := decodeField(3, &relay.IPv6, "ipv6"); err != nil {
			return nil, err
		}
		if len(relay.IPv4) != 0 && len(relay.IPv4) != 4 {
			return nil, fmt.Errorf("relay ipv4 is %d bytes", len(relay.IPv4))
		}
		if len(relay.IPv6) != 0 && len(relay.IPv6) != 16 {
			return nil, fmt.Errorf("relay ipv6 is %d bytes", len(relay.IPv6))
		}
		// The ledger writes an IPv6 address as four little-endian 32-bit
		// words; store it in network order, as gouroboros decodes chain
		// relays.
		if len(relay.IPv6) == 16 {
			relay.IPv6 = lcommon.PoolRelayIpv6WireOrder(relay.IPv6)
		}
	case 1: // SingleHostName: [1, port, hostname]
		if err := decodeField(1, &relay.Port, "port"); err != nil {
			return nil, err
		}
		if err := decodeField(2, &relay.Hostname, "hostname"); err != nil {
			return nil, err
		}
	case 2: // MultiHostName: [2, hostname]
		if err := decodeField(1, &relay.Hostname, "hostname"); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown relay type %d", relayType)
	}
	return relay, nil
}

// parsePoolMetadata decodes the optional pool metadata field.
// Pool metadata is null or [url, hash].
func parsePoolMetadata(
	data []byte,
	pool *ParsedPool,
) error {
	var meta []cbor.RawMessage
	if _, err := cbor.Decode(data, &meta); err != nil {
		return err
	}
	if len(meta) == 0 {
		absent := false
		pool.MetadataPresent = &absent
		return nil
	}
	if len(meta) == 1 {
		var unwrapped []cbor.RawMessage
		if _, err := cbor.Decode(meta[0], &unwrapped); err != nil {
			return err
		}
		meta = unwrapped
	}
	if len(meta) != 2 {
		return fmt.Errorf("pool metadata has %d fields, expected 2", len(meta))
	}
	var url string
	if _, err := cbor.Decode(meta[0], &url); err != nil {
		return fmt.Errorf("pool metadata url: %w", err)
	}
	var hash []byte
	if _, err := cbor.Decode(meta[1], &hash); err != nil {
		return fmt.Errorf("pool metadata hash: %w", err)
	}
	pool.MetadataUrl = url
	pool.MetadataHash = hash
	present := true
	pool.MetadataPresent = &present
	return nil
}

// parseVState decodes the voting/DRep state.
// VState = [dreps, committeeState, numDormantEpochs, ...].
func parseVState(data []byte) (
	[]ParsedDRep, []ParsedCommitteeHotKey, []Credential, uint64, error,
) {
	vs, err := decodeRawElements(data)
	if err != nil {
		return nil, nil, nil, 0, fmt.Errorf("decoding VState: %w", err)
	}
	if len(vs) < 1 {
		return nil, nil, nil, 0, nil
	}

	// Parse DRep registrations (index 0). Conway's VState stores committee
	// hot-key authorizations and resignations alongside the DRep map; retain
	// the credential tags so imported state cannot alias key and script hashes.
	dreps, warning := parseDRepMap(vs[0])
	hotKeys, resignations, committeeErr := parseCommitteeVState(vs[1:])
	if committeeErr != nil {
		return nil, nil, nil, 0, fmt.Errorf(
			"parsing committee state: %w",
			committeeErr,
		)
	}
	var dormant uint64
	dormantIndex := 2
	if len(vs) > 3 && !isCborArray(vs[1]) {
		_, hotKeysErr := decodeMapEntries(vs[1])
		_, resignationsErr := decodeMapEntries(vs[2])
		if hotKeysErr == nil && resignationsErr == nil {
			// Older encodings flatten CommitteeState into ccHotKeys and ccRes.
			dormantIndex = 3
		}
	}
	if len(vs) > dormantIndex {
		if !isCborUnsigned(vs[dormantIndex]) {
			return nil, nil, nil, 0, errors.New(
				"parsing dormant epoch count: expected unsigned CBOR value",
			)
		}
		dormant, err = parseDormantEpochCount(vs[dormantIndex])
		if err != nil {
			return nil, nil, nil, 0, fmt.Errorf("parsing dormant epoch count: %w", err)
		}
	}
	if err := addDormancyToDRepExpiries(dreps, dormant); err != nil {
		return nil, nil, nil, 0, err
	}
	return dreps, hotKeys, resignations, dormant, warning
}

func parseDormantEpochCount(data []byte) (uint64, error) {
	var count uint64
	if _, err := cbor.Decode(data, &count); err != nil {
		return 0, fmt.Errorf("decode uint: %w", err)
	}
	return count, nil
}

func isCborUnsigned(data []byte) bool {
	return len(data) > 0 && data[0]>>5 == 0
}

func addDormancyToDRepExpiries(dreps []ParsedDRep, dormant uint64) error {
	if dormant == 0 {
		return nil
	}
	for i := range dreps {
		if dreps[i].ExpiryEpoch == 0 {
			continue
		}
		expiry, ok := dbtypes.CheckedAddUint64(dreps[i].ExpiryEpoch, dormant)
		if !ok {
			return fmt.Errorf("DRep %x expiry overflows after dormant epoch adjustment", dreps[i].Credential.Hash)
		}
		dreps[i].ExpiryEpoch = expiry
	}
	return nil
}

// looksLikeCommitteeCredentialMap reports whether a map's entries pair a
// credential key with a credential value, which is the committee hot-key shape.
// DState pairs a credential with an account state, so this separates the two
// regardless of which is larger.
//
// The map is homogeneous, so the first entry settles it. Reading only that
// entry keeps this off the allocation path for a mainnet-scale DState, which
// this classifier is run against before the DState scans.
func looksLikeCommitteeCredentialMap(data []byte) bool {
	entry, ok := firstMapEntry(data)
	if !ok {
		return false
	}
	if _, err := parseCredential(entry.KeyRaw); err != nil {
		return false
	}
	// A resignation is still a committee map entry, so accept it here.
	_, _, err := parseCommitteeAuthorization(entry.ValueRaw)
	return err == nil
}

// isCborArray reports whether data begins a definite or indefinite CBOR array.
func isCborArray(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	return data[0]>>5 == 4 || data[0] == 0x9f
}

// committeeMapElement resolves the element parseCommitteeVState would read as
// the committee hot-key map, unwrapping the historical single-array wrapper the
// parser also accepts. The Conway heuristic scan uses it to test candidacy
// before committing to a parse that fails closed on a malformed entry.
func committeeMapElement(fields [][]byte) []byte {
	if len(fields) == 0 {
		return nil
	}
	if isCborArray(fields[0]) {
		if nested, err := decodeRawElements(fields[0]); err == nil &&
			len(nested) >= 2 {
			return nested[0]
		}
	}
	return fields[0]
}

func parseCommitteeVState(
	fields [][]byte,
) ([]ParsedCommitteeHotKey, []Credential, error) {
	var hotKeys []ParsedCommitteeHotKey
	var resignations []Credential
	if len(fields) == 0 {
		return nil, nil, nil
	}
	// The canonical shape is [ccHotKeys, ccRes]. Some historical encoders wrap
	// those two fields in one committee-state array, which may itself be
	// followed by dormant-epoch or extension fields. Detect the wrapper by its
	// own shape rather than by the absence of trailing fields: ccHotKeys is a
	// map, so an array here can only be the wrapper.
	committeeFields := fields
	if isCborArray(fields[0]) {
		if nested, err := decodeRawElements(fields[0]); err == nil &&
			len(nested) >= 2 {
			committeeFields = nested
		}
	}
	entries, err := decodeMapEntries(committeeFields[0])
	if err == nil && len(entries) > 0 {
		for _, entry := range entries {
			// Fail closed on every entry. Dropping one silently leaves that
			// member's authorization missing, and downstream a missing
			// authorization is the same Conway unknown-voter rejection this
			// parser exists to prevent -- a partial committee is as broken as
			// an empty one, and quieter.
			cold, coldErr := parseCredential(entry.KeyRaw)
			if coldErr != nil {
				return nil, nil, fmt.Errorf(
					"decoding committee cold credential: %w",
					coldErr,
				)
			}
			hot, resigned, hotErr := parseCommitteeAuthorization(
				entry.ValueRaw,
			)
			if hotErr != nil {
				return nil, nil, fmt.Errorf(
					"decoding committee authorization for cold "+
						"credential %x: %w",
					cold.Hash,
					hotErr,
				)
			}
			if resigned {
				resignations = append(resignations, cold)
				continue
			}
			hotKeys = append(
				hotKeys,
				ParsedCommitteeHotKey{Cold: cold, Hot: hot},
			)
		}
	}
	if len(committeeFields) < 2 {
		return hotKeys, resignations, nil
	}
	resignationEntries, resignationErr := decodeMapEntries(committeeFields[1])
	if resignationErr == nil {
		for _, entry := range resignationEntries {
			cold, coldErr := parseCredential(entry.KeyRaw)
			if coldErr == nil {
				resignations = append(resignations, cold)
			}
		}
		return hotKeys, resignations, nil
	}
	if values, arrayErr := decodeRawArray(committeeFields[1]); arrayErr == nil {
		for _, value := range values {
			cold, coldErr := parseCredential(value)
			if coldErr == nil {
				resignations = append(resignations, cold)
			}
		}
	}
	return hotKeys, resignations, nil
}

// committeeResignationAnchors returns the anchor of each resignation in the
// committee map parseCommitteeVState reads from fields that carries one,
// keyed by committeeCredentialKey. A resignation is [1, [] | [anchor]].
func committeeResignationAnchors(fields [][]byte) map[string]ParsedAnchor {
	element := committeeMapElement(fields)
	if element == nil {
		return nil
	}
	entries, err := decodeMapEntries(element)
	if err != nil {
		return nil
	}
	var out map[string]ParsedAnchor
	for _, entry := range entries {
		cold, err := parseCredential(entry.KeyRaw)
		if err != nil {
			continue
		}
		wrapped, err := decodeRawArray(entry.ValueRaw)
		if err != nil || len(wrapped) != 2 {
			continue
		}
		var tag uint64
		if _, err := cbor.Decode(wrapped[0], &tag); err != nil ||
			tag != committeeAuthResigned || !isCborArray(wrapped[1]) {
			continue
		}
		maybe, err := decodeRawArray(wrapped[1])
		if err != nil || len(maybe) != 1 || !isValidAnchor(maybe[0]) {
			continue
		}
		fields, err := decodeRawArray(maybe[0])
		if err != nil {
			continue
		}
		var anchor ParsedAnchor
		if _, err := cbor.Decode(fields[0], &anchor.URL); err != nil {
			continue
		}
		if _, err := cbor.Decode(fields[1], &anchor.Hash); err != nil {
			continue
		}
		if out == nil {
			out = make(map[string]ParsedAnchor)
		}
		out[committeeCredentialKey(cold)] = anchor
	}
	return out
}

// parseCommitteeAuthorization decodes one value of the committee map. The
// ledger encodes it as the CommitteeAuthorization sum type:
//
//	[0, hot_credential]  CommitteeHotCredential -- the member authorized a hot key
//	[1, maybe_anchor]    CommitteeMemberResigned
//
// Older encoders emitted a bare credential or a single-element wrapper, so both
// are still accepted. Returning the resigned flag separately keeps a resignation
// from being mistaken for an authorization, and keeps an unrecognized shape an
// error rather than a silently dropped entry.
func parseCommitteeAuthorization(
	data []byte,
) (Credential, bool, error) {
	if credential, err := parseCredential(data); err == nil {
		return credential, false, nil
	}
	wrapped, err := decodeRawArray(data)
	if err != nil {
		return Credential{}, false, errors.New(
			"decoding committee authorization",
		)
	}
	switch len(wrapped) {
	case 1:
		credential, credErr := parseCredential(wrapped[0])
		return credential, false, credErr
	case 2:
		var tag uint64
		if _, tagErr := cbor.Decode(wrapped[0], &tag); tagErr != nil {
			return Credential{}, false, errors.New(
				"decoding committee authorization tag",
			)
		}
		switch tag {
		case committeeAuthHotCredential:
			credential, credErr := parseCredential(wrapped[1])
			return credential, false, credErr
		case committeeAuthResigned:
			// The payload is StrictMaybe Anchor: absent (null) or an
			// array. Anything else -- an integer, a bare byte string,
			// a bool -- is not a resignation, and accepting it would
			// let an unrelated credential-keyed map pass
			// looksLikeCommitteeCredentialMap and be misread as the
			// committee map by the Conway element scan.
			if !isResignationPayload(wrapped[1]) {
				return Credential{}, false, errors.New(
					"decoding committee resignation payload",
				)
			}
			return Credential{}, true, nil
		}
	}
	return Credential{}, false, errors.New(
		"decoding committee authorization",
	)
}

// CommitteeAuthorization constructor tags.
const (
	committeeAuthHotCredential uint64 = 0
	committeeAuthResigned      uint64 = 1
)

// isValidAnchor reports whether data is an anchor: [url, 32-byte hash]. The
// shape and the hash length match parseConstitution's anchor handling.
func isValidAnchor(data []byte) bool {
	anchor, err := decodeRawArray(data)
	if err != nil || len(anchor) != 2 {
		return false
	}
	var url string
	if _, err := cbor.Decode(anchor[0], &url); err != nil {
		return false
	}
	var hash []byte
	if _, err := cbor.Decode(anchor[1], &hash); err != nil {
		return false
	}
	return len(hash) == 32
}

// isResignationPayload reports whether data is a StrictMaybe Anchor as the
// ledger encodes it. encodeStrictMaybe writes an empty array for SNothing and a
// one-element array wrapping the value for SJust, and decodeStrictMaybe rejects
// every other shape -- including CBOR null and a bare anchor. Accepting those
// would import as resignations two encodings the node never writes and its own
// decoder refuses, so they are rejected here and reach the undecodable-entry
// error path instead.
func isResignationPayload(data []byte) bool {
	// decodeRawArray accepts CBOR null, so check the major type first or the
	// SNothing case below would let null through.
	if !isCborArray(data) {
		return false
	}
	items, err := decodeRawArray(data)
	if err != nil {
		return false
	}
	switch len(items) {
	case 0: // SNothing
		return true
	case 1: // SJust anchor
		return isValidAnchor(items[0])
	}
	return false
}

// parseDRepMap decodes a DRep credential -> DRepState map.
// Handles both definite and indefinite-length maps via
// decodeMapEntries.
func parseDRepMap(data []byte) ([]ParsedDRep, error) {
	entries, err := decodeMapEntries(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding drep map: %w", err,
		)
	}

	dreps := make([]ParsedDRep, 0, len(entries))
	var skipped int
	var firstErr error
	for _, entry := range entries {
		cred, err := parseCredential(entry.KeyRaw)
		if err != nil {
			skipped++
			if firstErr == nil {
				firstErr = fmt.Errorf("DRep credential: %w", err)
			}
			continue
		}

		drep := ParsedDRep{
			Credential: cred,
			Active:     true,
		}

		if err := parseDRepState(entry.ValueRaw, &drep); err != nil {
			skipped++
			if firstErr == nil {
				firstErr = err
			}
			continue
		}

		dreps = append(dreps, drep)
	}

	var warning error
	if skipped > 0 {
		warning = fmt.Errorf(
			"drep map: skipped %d of %d entries (first: %w)",
			skipped, len(entries), firstErr,
		)
	}
	return dreps, warning
}

// looksLikeDRepMap separates valid DRep states from account balances and
// committee authorization tags, including when DState is empty.
func looksLikeDRepMap(data []byte) bool {
	entry, ok := firstMapEntry(data)
	if !ok || !isCredentialArray(entry.KeyRaw) || looksLikeAccountMap(data) ||
		looksLikeCommitteeCredentialMap(data) {
		return false
	}
	return looksLikeDRepStateShape(entry.ValueRaw)
}

// looksLikeDRepStateShape checks only the expiry and anchor positions of a
// DRepState. Classification must not depend on the later fields: a malformed
// deposit or delegator set on the first entry would otherwise make the whole
// map unrecognised and import with no DReps and no error, instead of failing
// in parseDRepState.
func looksLikeDRepStateShape(data []byte) bool {
	var state []cbor.RawMessage
	if _, err := cbor.Decode(data, &state); err != nil || len(state) < 3 {
		return false
	}
	var expiry uint64
	if _, err := cbor.Decode(state[0], &expiry); err != nil {
		return false
	}
	var anchor []cbor.RawMessage
	if _, err := cbor.Decode(state[1], &anchor); err != nil {
		return false
	}
	return true
}

// looksLikeAccountMap reports whether a map's first value decodes as an
// account state, which separates DState from the DRep and committee maps.
// A DRepState leads with an expiry followed by an anchor or null, so it fails
// every account encoding.
func looksLikeAccountMap(data []byte) bool {
	entry, ok := firstMapEntry(data)
	if !ok || !isCredentialArray(entry.KeyRaw) {
		return false
	}
	var elem []cbor.RawMessage
	if _, err := cbor.Decode(entry.ValueRaw, &elem); err != nil {
		return false
	}
	_, ok = parseAccountState(elem, &ParsedAccount{})
	return ok
}

// parseDRepState decodes DRepState = [expiry, anchor, deposit, ...] into
// drep. The anchor is optional (null, or [url, hash] possibly wrapped in a
// one-element array); every other field must decode, since a zeroed expiry
// or deposit would import a DRep whose activity and refund differ from the
// ledger's. A fourth element, when present, is the reverse delegator set and
// must decode as a list of credentials.
func parseDRepState(data []byte, drep *ParsedDRep) error {
	var state []cbor.RawMessage
	if _, err := cbor.Decode(data, &state); err != nil {
		return err
	}
	if len(state) < 3 {
		return fmt.Errorf(
			"DRepState has %d elements, expected at least 3",
			len(state),
		)
	}
	if _, err := cbor.Decode(state[0], &drep.ExpiryEpoch); err != nil {
		return fmt.Errorf("DRep expiry: %w", err)
	}
	var anchor []cbor.RawMessage
	if _, err := cbor.Decode(state[1], &anchor); err != nil {
		return fmt.Errorf("DRep anchor: %w", err)
	}
	if len(anchor) == 1 {
		var unwrapped []cbor.RawMessage
		if _, err := cbor.Decode(anchor[0], &unwrapped); err != nil {
			return fmt.Errorf("DRep anchor: %w", err)
		}
		anchor = unwrapped
	}
	switch len(anchor) {
	case 0:
	case 2:
		if _, err := cbor.Decode(anchor[0], &drep.AnchorURL); err != nil {
			return fmt.Errorf("DRep anchor url: %w", err)
		}
		if _, err := cbor.Decode(anchor[1], &drep.AnchorHash); err != nil {
			return fmt.Errorf("DRep anchor hash: %w", err)
		}
		if len(drep.AnchorHash) != 32 {
			return fmt.Errorf(
				"DRep anchor hash is %d bytes, expected 32",
				len(drep.AnchorHash),
			)
		}
	default:
		return fmt.Errorf("DRep anchor has %d fields, expected 2", len(anchor))
	}
	if _, err := cbor.Decode(state[2], &drep.Deposit); err != nil {
		return fmt.Errorf("DRep deposit: %w", err)
	}
	if len(state) > 3 {
		var rawDelegators []cbor.RawMessage
		if _, err := cbor.Decode(state[3], &rawDelegators); err != nil {
			return fmt.Errorf("decoding DRep delegators: %w", err)
		}
		drep.Delegators = make([]Credential, 0, len(rawDelegators))
		for index, rawDelegator := range rawDelegators {
			delegator, err := parseCredential(rawDelegator)
			if err != nil {
				return fmt.Errorf("decoding DRep delegator %d: %w", index, err)
			}
			drep.Delegators = append(drep.Delegators, delegator)
		}
	}
	return nil
}

// isCredentialArray returns true if data decodes as a CBOR
// array of [type, hash] where type is 0 or 1 and hash is 28
// bytes. Unlike parseCredential, this rejects the plain
// byte-string fallback to avoid matching pool key hashes.
func isCredentialArray(data []byte) bool {
	var cred []cbor.RawMessage
	if _, err := cbor.Decode(data, &cred); err != nil {
		return false
	}
	if len(cred) < 2 {
		return false
	}
	var credType uint64
	if _, err := cbor.Decode(
		cred[0], &credType,
	); err != nil || credType > 1 {
		return false
	}
	var hash []byte
	if _, err := cbor.Decode(
		cred[1], &hash,
	); err != nil || len(hash) != 28 {
		return false
	}
	return true
}

// parseCredential decodes a CBOR-encoded credential.
// Credential = [type, hash] where type is 0 (key) or 1 (script),
// and hash is 28 bytes.
func parseCredential(data []byte) (Credential, error) {
	var cred []cbor.RawMessage
	if _, err := cbor.Decode(data, &cred); err != nil {
		// Try as raw bytes (some encodings use plain byte string)
		var hash []byte
		if _, err2 := cbor.Decode(data, &hash); err2 == nil && len(hash) == 28 {
			// Plain byte string fallback: assume key hash
			return Credential{
				Type: CredentialTypeKey,
				Hash: hash,
			}, nil
		}
		return Credential{}, fmt.Errorf(
			"decoding credential: %w", err,
		)
	}
	if len(cred) < 2 {
		return Credential{}, fmt.Errorf(
			"credential has %d elements, expected 2",
			len(cred),
		)
	}

	// Decode credential type (0 = key, 1 = script)
	var credType uint64
	if _, err := cbor.Decode(
		cred[0], &credType,
	); err != nil {
		return Credential{}, fmt.Errorf(
			"decoding credential type: %w", err,
		)
	}
	if credType > 1 {
		return Credential{}, fmt.Errorf(
			"invalid credential type %d, expected 0 or 1",
			credType,
		)
	}

	var hash []byte
	if _, err := cbor.Decode(cred[1], &hash); err != nil {
		return Credential{}, fmt.Errorf(
			"decoding credential hash: %w", err,
		)
	}
	if len(hash) != 28 {
		return Credential{}, fmt.Errorf(
			"credential hash has %d bytes, expected 28",
			len(hash),
		)
	}

	return Credential{Type: credType, Hash: hash}, nil
}

// parseDRepDelegation decodes a CBOR-encoded DRep delegation target.
// This handles all four DRep types from the Conway era CDDL:
//
//	drep = [0, addr_keyhash]  -- key credential
//	drep = [1, scripthash]    -- script credential
//	drep = [2]                -- AlwaysAbstain pseudo-DRep
//	drep = [3]                -- AlwaysNoConfidence pseudo-DRep
//
// For types 2 and 3 the Credential Hash is nil (no hash in the encoding).
func parseDRepDelegation(data []byte) (Credential, error) {
	var elems []cbor.RawMessage
	if _, err := cbor.Decode(data, &elems); err != nil {
		return Credential{}, fmt.Errorf(
			"decoding drep delegation: %w", err,
		)
	}
	if len(elems) < 1 {
		return Credential{}, errors.New(
			"drep delegation has 0 elements, expected at least 1",
		)
	}

	var drepType uint64
	if _, err := cbor.Decode(elems[0], &drepType); err != nil {
		return Credential{}, fmt.Errorf(
			"decoding drep delegation type: %w", err,
		)
	}

	switch drepType {
	case CredentialTypeKey, CredentialTypeScript:
		// [type, 28-byte-hash]
		if len(elems) < 2 {
			return Credential{}, fmt.Errorf(
				"drep credential type %d requires a hash but "+
					"has only 1 element",
				drepType,
			)
		}
		var hash []byte
		if _, err := cbor.Decode(elems[1], &hash); err != nil {
			return Credential{}, fmt.Errorf(
				"decoding drep credential hash: %w", err,
			)
		}
		return Credential{Type: drepType, Hash: hash}, nil

	case CredentialTypeAbstain, CredentialTypeNoConfidence:
		// [type]  — no hash, just the type tag
		return Credential{Type: drepType}, nil

	default:
		return Credential{}, fmt.Errorf(
			"unknown drep delegation type %d", drepType,
		)
	}
}

// parseRational decodes a CBOR rational number (tag 30, [num, denom]).
// Returns (numerator, denominator, ok). When ok is false the returned
// values are (0, 1) and must not be trusted.
func parseRational(data []byte) (uint64, uint64, bool) {
	// Use gouroboros cbor.Rat which handles tag 30 natively
	var r cbor.Rat
	if _, err := cbor.Decode(data, &r); err == nil {
		rat := r.ToBigRat()
		if rat != nil &&
			rat.Num().IsUint64() &&
			rat.Denom().IsUint64() {
			num := rat.Num().Uint64()
			den := rat.Denom().Uint64()
			if den > 0 {
				return num, den, true
			}
		}
	}

	// Fallback: try as plain array [num, denom]
	var arr []uint64
	if _, err := cbor.Decode(data, &arr); err == nil &&
		len(arr) >= 2 && arr[1] > 0 {
		return arr[0], arr[1], true
	}

	return 0, 1, false
}

// ParsedConstitution holds decoded constitution data.
type ParsedConstitution struct {
	AnchorURL    string
	AnchorHash   []byte // 32 bytes
	PolicyHash   []byte // 28 bytes, nil if no guardrails script
	ParseWarning error  // non-fatal warning from decoding
}

// ParsedCommitteeMember holds a committee member credential
// and expiration.
type ParsedCommitteeMember struct {
	ColdCredential Credential // cold credential (type + hash)
	ExpiresEpoch   uint64
}

// ParsedGovProposal holds a decoded governance proposal.
type ParsedGovProposal struct {
	TxHash       []byte // 32 bytes
	ActionIndex  uint32
	ActionType   uint8
	Deposit      uint64
	ReturnAddr   []byte
	AnchorURL    string
	AnchorHash   []byte
	ProposedIn   uint64
	ExpiresAfter uint64
	// ParentTxHash is the parent gov-action's tx hash for chained action
	// types (ParameterChange, HardForkInitiation, NoConfidence,
	// UpdateCommittee, NewConstitution). Nil for unchained actions
	// (TreasuryWithdrawals, InfoAction) and for chained actions with no
	// prior enacted predecessor (SNothing in cardano-ledger terms).
	ParentTxHash []byte
	// ParentActionIdx is the action index that pairs with ParentTxHash.
	// nil iff ParentTxHash is nil; otherwise points to the parent's
	// uint32 index.
	ParentActionIdx *uint32
	// GovActionCbor is the raw CBOR bytes of the gov action body (the
	// govAction element inside the ProposalProcedure). Persisted on
	// import so the enactment path (ledger/governance/enact.go) can
	// decode the action's payload (e.g. HardForkInitiation's protocol
	// version, ParameterChange's pparam delta) at the boundary tick
	// that enacts a previously-ratified proposal. Without it, ENACT
	// fails to decode and aborts the entire boundary tick, halting
	// the chain at the first enactment after a Mithril boot.
	GovActionCbor []byte
	// Votes are the committee, DRep and stake pool votes the
	// GovActionState records, each voter's latest.
	Votes []ParsedGovVote
}

// ParsedGovVote is one vote of a GovActionState. VoterType uses the
// models.VoterType values (0 committee, 1 DRep, 2 stake pool) and
// CredentialTag the credential's (0 key hash, 1 script hash); a stake pool
// is always a key hash.
type ParsedGovVote struct {
	VoterType     uint8
	CredentialTag uint8
	Credential    []byte
	Vote          uint8
}

// ParsedGovActionId holds a decoded GovActionId (txHash + index).
type ParsedGovActionId struct {
	TxHash      []byte // 32 bytes
	ActionIndex uint32
	// ActionType and ExpiresAfter are populated for IDs decoded from
	// RatifyState.rsEnacted. Per-purpose roots carry only identity.
	ActionType    uint8
	ActionTypeSet bool
	ExpiresAfter  uint64
}

// ParsedPrevGovActionIds holds the per-purpose chain roots from
// cgsProposals's GovRelation (the first element of the proposals
// container). Each pointer is non-nil when the corresponding
// purpose has an enacted predecessor (SJust); nil means SNothing
// (no enacted predecessor for that purpose).
type ParsedPrevGovActionIds struct {
	PParamUpdate *ParsedGovActionId
	HardFork     *ParsedGovActionId
	Committee    *ParsedGovActionId
	Constitution *ParsedGovActionId
}

// ParsedGovState holds all decoded governance state components.
type ParsedGovState struct {
	Constitution        *ParsedConstitution
	Committee           []ParsedCommitteeMember
	CommitteeQuorum     *cbor.Rat
	CommitteeParseError error
	Proposals           []ParsedGovProposal
	// ImportParseError covers a skipped proposal or undecodable
	// constitution policy hash, which would make imported governance state
	// incomplete. Warnings about enacted proposal history remain recoverable.
	ImportParseError     error
	PrevGovActionIds     *ParsedPrevGovActionIds
	RatifiedGovActionIds []ParsedGovActionId
	// ExpiredGovActionIds are completed-pulser verdicts awaiting the next
	// boundary, not a new expiration calculation from proposal lifetimes.
	ExpiredGovActionIds []ParsedGovActionId
	// BoundaryProposals are the proposals of the DRep pulser's snapshot,
	// with their votes as they stood when the epoch began.
	BoundaryProposals []ParsedGovProposal
	// EnactCommittee and EnactCommitteeQuorum are the committee carried
	// by RatifyState.rsEnactState. That is not a second copy of
	// cgsCommittee: RATIFY folds every accepted action into rsEnactState
	// and ConwayEPOCH copies the result into cgsCommittee at the next
	// epoch boundary. See EnactedCommitteeChange.
	EnactCommittee       []ParsedCommitteeMember
	EnactCommitteeQuorum *cbor.Rat
	// EnactCommitteeSet reports that cgsDRepPulsingState was present and
	// decoded far enough to yield rsEnactState's committee field.
	EnactCommitteeSet bool
	// EnactedCommitteeChange reports that RatifyState.rsEnacted carries
	// an action whose enactment rewrites EnactState.ensCommittee, namely
	// NoConfidence (which clears it) or UpdateCommittee. Those are the
	// only two, so cgsCommittee and EnactCommittee are required to agree
	// only when this is false.
	EnactedCommitteeChange bool
	// EnactedActionTypesUnknown reports that at least one rsEnacted
	// proposal could not be decoded, so EnactedCommitteeChange is a
	// lower bound rather than the full answer.
	EnactedActionTypesUnknown bool
	// PulsingStateParseError is set when cgsDRepPulsingState could not be
	// decoded far enough to recover the committee or expiration verdicts.
	// Both are required to preserve the imported boundary state.
	PulsingStateParseError error
}

// parsedPulsingState holds the parts of cgsDRepPulsingState the importer
// consumes. CommitteeErr and ExpiredErr are fail-closed; a failure to
// decode an individual rsEnacted proposal remains warning-grade and is
// returned as the bare error alongside the struct.
type parsedPulsingState struct {
	EnactCommittee            []ParsedCommitteeMember
	EnactCommitteeQuorum      *cbor.Rat
	EnactCommitteeSet         bool
	EnactedCommitteeChange    bool
	EnactedActionTypesUnknown bool
	RatifiedGovActionIds      []ParsedGovActionId
	ExpiredGovActionIds       []ParsedGovActionId
	ExpiredErr                error
	CommitteeErr              error
	// SnapshotProposals are the pulsing snapshot's proposals: the
	// proposals and their votes as they stood when the epoch began.
	SnapshotProposals []ParsedGovProposal
	SnapshotErr       error
}

// ParseGovState decodes governance state from raw CBOR.
// Returns nil, nil for pre-Conway eras (eraIndex < 6).
//
// Conway GovState structure (7 fields):
//
//	[proposals, committee, constitution,
//	 cur_pparams, prev_pparams, future_pparams,
//	 drep_pulsing_state]
//
// Constitution, committee, and proposals are parsed.
// Errors from committee and proposals parsing are collected
// and returned alongside partial results so the caller can
// log them.
func ParseGovState(
	data cbor.RawMessage,
	eraIndex int,
) (*ParsedGovState, error) {
	if eraIndex < EraConway {
		return nil, nil
	}
	if len(data) == 0 {
		return nil, nil
	}

	fields, err := decodeRawElements(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding GovState: %w", err,
		)
	}
	if len(fields) < 3 {
		return nil, fmt.Errorf(
			"GovState has %d elements, expected at least 3",
			len(fields),
		)
	}

	result := &ParsedGovState{}

	// Parse constitution (field 2) — required
	var warnings []error
	constitution, err := parseConstitution(fields[2])
	if err != nil {
		return nil, fmt.Errorf(
			"parsing constitution: %w", err,
		)
	}
	result.Constitution = constitution
	if constitution.ParseWarning != nil {
		result.ImportParseError = errors.Join(
			result.ImportParseError, constitution.ParseWarning,
		)
		warnings = append(
			warnings, constitution.ParseWarning,
		)
	}

	// Parse committee (field 1) — best-effort
	committee, quorum, err := parseCommittee(fields[1])
	if err != nil {
		result.CommitteeParseError = err
		warnings = append(warnings, fmt.Errorf(
			"parsing committee: %w", err,
		))
	}
	result.Committee = committee
	result.CommitteeQuorum = quorum

	// Parse proposals (field 0) — best-effort
	proposals, prevIds, err := parseProposals(fields[0])
	if err != nil {
		result.ImportParseError = errors.Join(
			result.ImportParseError, err,
		)
		warnings = append(warnings, fmt.Errorf(
			"parsing proposals: %w", err,
		))
	}
	result.Proposals = proposals
	result.PrevGovActionIds = prevIds

	// ConwayGovState encodes exactly seven fields, so a shorter record is
	// malformed. It is reported as a warning rather than rejected here
	// because field-count enforcement for the whole record belongs with
	// GovState shape validation, not with the committee corroboration
	// below; a truncated record simply leaves EnactCommitteeSet false and
	// the corroboration unavailable.
	if len(fields) < 7 {
		result.PulsingStateParseError = fmt.Errorf(
			"GovState has %d elements, expected 7; "+
				"cgsDRepPulsingState is absent",
			len(fields),
		)
		warnings = append(warnings, fmt.Errorf(
			"parsing drep pulsing state: %w",
			result.PulsingStateParseError,
		))
	} else {
		pulsing, err := parseDRepPulsingState(fields[6])
		if err != nil {
			warnings = append(warnings, fmt.Errorf(
				"parsing drep pulsing state: %w", err,
			))
		}
		result.EnactCommittee = pulsing.EnactCommittee
		result.EnactCommitteeQuorum = pulsing.EnactCommitteeQuorum
		result.EnactCommitteeSet = pulsing.EnactCommitteeSet
		result.EnactedCommitteeChange = pulsing.EnactedCommitteeChange
		result.EnactedActionTypesUnknown = pulsing.EnactedActionTypesUnknown
		result.RatifiedGovActionIds = pulsing.RatifiedGovActionIds
		result.ExpiredGovActionIds = pulsing.ExpiredGovActionIds
		result.BoundaryProposals = pulsing.SnapshotProposals
		if pulsing.SnapshotErr != nil {
			result.PulsingStateParseError = errors.Join(
				result.PulsingStateParseError, pulsing.SnapshotErr,
			)
			warnings = append(warnings, fmt.Errorf(
				"parsing drep pulsing state: %w", pulsing.SnapshotErr,
			))
		}
		if pulsing.CommitteeErr != nil {
			// Keep the dedicated field for the importer's fail-closed
			// check and surface it through the returned error so every
			// caller of this exported function still sees the failure.
			result.PulsingStateParseError = errors.Join(
				result.PulsingStateParseError, pulsing.CommitteeErr,
			)
			warnings = append(warnings, fmt.Errorf(
				"parsing drep pulsing state: %w",
				pulsing.CommitteeErr,
			))
		}
		if pulsing.ExpiredErr != nil {
			result.PulsingStateParseError = errors.Join(
				result.PulsingStateParseError, pulsing.ExpiredErr,
			)
		}
	}

	return result, errors.Join(warnings...)
}

// parseConstitution decodes a Constitution from CBOR.
// Constitution = [anchor, scriptHash]
// anchor = [url_text, hash_bytes]
//
// Non-fatal issues (e.g. policy hash decode failure) are
// stored in ParsedConstitution.ParseWarning rather than
// returned as a separate error.
func parseConstitution(data []byte) (
	*ParsedConstitution, error,
) {
	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding constitution: %w", err,
		)
	}
	if len(fields) != 2 {
		return nil, fmt.Errorf(
			"constitution has %d elements, expected 2",
			len(fields),
		)
	}

	// Decode anchor = [url, hash]
	anchor, err := decodeRawArray(fields[0])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding constitution anchor: %w", err,
		)
	}
	if len(anchor) < 2 {
		return nil, fmt.Errorf(
			"constitution anchor has %d elements, "+
				"expected 2",
			len(anchor),
		)
	}

	c := &ParsedConstitution{}

	var url string
	if _, err := cbor.Decode(
		anchor[0], &url,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding constitution URL: %w", err,
		)
	}
	c.AnchorURL = url

	var hash []byte
	if _, err := cbor.Decode(
		anchor[1], &hash,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding constitution hash: %w", err,
		)
	}
	if len(hash) != 32 {
		return nil, fmt.Errorf(
			"constitution anchor hash has %d bytes, "+
				"expected 32",
			len(hash),
		)
	}
	c.AnchorHash = hash

	// Decode optional script hash (null or bytes(28)).
	// CBOR null decodes successfully into an empty []byte,
	// so a decode failure here indicates unexpected data.
	var policyHash []byte
	if _, err := cbor.Decode(
		fields[1], &policyHash,
	); err != nil {
		c.ParseWarning = fmt.Errorf(
			"decoding constitution policy hash: %w",
			err,
		)
	} else if len(policyHash) == 28 {
		c.PolicyHash = policyHash
	} else if len(policyHash) > 0 {
		return nil, fmt.Errorf(
			"constitution policy hash has %d bytes, "+
				"expected 28",
			len(policyHash),
		)
	}
	// len == 0 means null/empty: no guardrails script

	return c, nil
}

// parseCommittee decodes a Committee from CBOR.
// The committee field uses Haskell StrictMaybe encoding:
//   - []  (empty array)           = SNothing (no committee)
//   - [committee_body]            = SJust committee
//
// where committee_body = [members_map, quorum].
func parseCommittee(data []byte) (
	[]ParsedCommitteeMember, *cbor.Rat, error,
) {
	outer, err := decodeRawArray(data)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"decoding committee: %w", err,
		)
	}
	// StrictMaybe: empty array = SNothing, 1-element = SJust
	if len(outer) == 0 {
		return nil, nil, nil
	}
	if len(outer) != 1 {
		return nil, nil, fmt.Errorf(
			"StrictMaybe committee has %d elements, "+
				"expected 0 or 1",
			len(outer),
		)
	}

	// SJust: the single element is the committee body
	// [members_map, quorum]
	fields, err := decodeRawArray(outer[0])
	if err != nil {
		return nil, nil, fmt.Errorf(
			"decoding committee body: %w", err,
		)
	}
	if len(fields) < 2 {
		return nil, nil, fmt.Errorf(
			"committee body has %d elements, expected 2",
			len(fields),
		)
	}

	var quorum cbor.Rat
	if _, err := cbor.Decode(fields[1], &quorum); err != nil {
		return nil, nil, fmt.Errorf(
			"decoding committee quorum: %w", err,
		)
	}
	if quorum.Rat == nil {
		return nil, nil, errors.New("committee quorum is nil")
	}
	// The quorum is a UnitInterval; a value outside [0,1] would otherwise
	// reach ratification thresholds.
	if quorum.Sign() < 0 || quorum.Cmp(big.NewRat(1, 1)) > 0 {
		return nil, nil, fmt.Errorf(
			"committee quorum %s is outside [0,1]", quorum.Rat,
		)
	}

	// Decode the committee map using decodeMapEntries to
	// handle credential array keys. Preserve the already-decoded
	// quorum on failure so best-effort governance import can still
	// surface it.
	entries, err := decodeMapEntries(fields[0])
	if err != nil {
		return nil, &quorum, fmt.Errorf(
			"decoding committee members map: %w", err,
		)
	}

	members := make(
		[]ParsedCommitteeMember, 0, len(entries),
	)
	var memberErrs []error
	for _, entry := range entries {
		cred, err := parseCredential(entry.KeyRaw)
		if err != nil {
			memberErrs = append(memberErrs, fmt.Errorf(
				"parsing committee credential: %w", err,
			))
			continue
		}

		var expiresEpoch uint64
		if _, err := cbor.Decode(
			entry.ValueRaw, &expiresEpoch,
		); err != nil {
			memberErrs = append(memberErrs, fmt.Errorf(
				"decoding committee expiry: %w", err,
			))
			continue
		}

		members = append(members, ParsedCommitteeMember{
			ColdCredential: cred,
			ExpiresEpoch:   expiresEpoch,
		})
	}

	// Return parsed members even if some failed
	return members, &quorum, errors.Join(memberErrs...)
}

// parseProposals decodes governance proposals from CBOR.
// The Proposals type encodes as a 2-element tuple:
//
//	[roots, omap]
//
// where roots is a GovRelation StrictMaybe — a 4-element array of
// per-purpose previous governance action IDs in the order
// [PParamUpdate, HardFork, Committee, Constitution] — and omap is
// a flat array of GovActionState values (keys are derived from the
// values via HasOKey during decoding).
//
// Each GovActionState = [govActionId, committeeVotes,
// drepVotes, spoVotes, proposalProcedure, proposedIn,
// expiresAfter].
//
// Returns the proposals slice and the parsed per-purpose roots
// (nil when all SNothing). Errors decoding the roots are surfaced
// as warnings on the joined error so callers can still consume the
// proposal list.
func parseProposals(data []byte) (
	[]ParsedGovProposal, *ParsedPrevGovActionIds, error,
) {
	container, err := decodeRawArray(data)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"decoding proposals container: %w", err,
		)
	}
	if len(container) == 0 {
		return nil, nil, nil
	}
	if len(container) < 2 {
		return nil, nil, fmt.Errorf(
			"proposals container has %d elements, "+
				"expected 0 or at least 2",
			len(container),
		)
	}

	// The OMap is the second element: [roots, omap].
	// OMap encodes as a flat array of GovActionState values.
	proposalSeq := container[1]

	items, err := decodeRawArray(proposalSeq)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"decoding proposals OMap: %w", err,
		)
	}

	proposals := make([]ParsedGovProposal, 0, len(items))
	var propErrs []error
	for _, item := range items {
		prop, err := parseGovActionState(item)
		if err != nil {
			propErrs = append(propErrs, err)
			continue
		}
		if prop != nil {
			proposals = append(proposals, *prop)
		}
	}

	// Parse per-purpose roots (the GovRelation). A failure to
	// decode roots is independently fatal to the chained-proposal
	// ratification path on a Mithril-bootstrapped node, but we
	// still want the proposals list to be returned so the rest of
	// the import can complete. Surface the error as a warning.
	prevIds, rootsErr := parseProposalsRoots(container[0])
	if rootsErr != nil {
		propErrs = append(propErrs, fmt.Errorf(
			"decoding proposals roots: %w", rootsErr,
		))
	}

	return proposals, prevIds, errors.Join(propErrs...)
}

// parseDRepPulsingStateRatifiedIds decodes
// ConwayGovState.cgsDRepPulsingState enough to recover the
// GovActionIds in DRComplete's RatifyState.rsEnacted field.
//
// DRepPulsingState is persisted as DRComplete, even when the node was
// still pulsing in memory:
//
//	[pulsingSnapshot, ratifyState]
//
// RatifyState then encodes as:
//
//	[enactState, enacted, expired, delayed]
//
// The enacted field is a sequence of GovActionState values in the same
// representation used by cgsProposals, so parseGovActionState can
// recover the exact action IDs without decoding the full enact state.
//
// Every shape below the top-level array is fixed in Conway, so a
// missing or short element is malformed input rather than an optional
// encoding: DRepPulsingState always encodes two elements (a pulsing
// pulser is completed before being written), RatifyState always four,
// and EnactState always seven with the committee first. Those shapes are
// therefore recorded in CommitteeErr, which the importer treats as
// fatal, instead of being skipped silently.
func parseDRepPulsingState(
	data []byte,
) (parsedPulsingState, error) {
	var result parsedPulsingState
	if len(data) == 0 {
		result.CommitteeErr = errors.New(
			"DRepPulsingState is empty",
		)
		return result, nil
	}
	fields, err := decodeRawArray(data)
	if err != nil {
		result.CommitteeErr = fmt.Errorf(
			"decoding DRepPulsingState: %w", err,
		)
		return result, nil
	}
	if len(fields) < 2 {
		result.CommitteeErr = fmt.Errorf(
			"DRepPulsingState has %d elements, expected 2",
			len(fields),
		)
		return result, nil
	}

	result.SnapshotProposals, result.SnapshotErr = parseSnapshotProposals(
		fields[0],
	)

	ratifyState, err := decodeRawArray(fields[1])
	if err != nil {
		result.CommitteeErr = fmt.Errorf(
			"decoding RatifyState: %w", err,
		)
		return result, nil
	}
	if len(ratifyState) != 4 {
		result.CommitteeErr = fmt.Errorf(
			"RatifyState has %d elements, expected 4",
			len(ratifyState),
		)
		return result, nil
	}

	enactFields, err := decodeRawArray(ratifyState[0])
	if err != nil {
		result.CommitteeErr = fmt.Errorf(
			"decoding RatifyState enact state: %w", err,
		)
		return result, nil
	}
	if len(enactFields) != 7 {
		result.CommitteeErr = fmt.Errorf(
			"RatifyState enact state has %d elements, expected 7",
			len(enactFields),
		)
		return result, nil
	}
	committee, quorum, err := parseCommittee(enactFields[0])
	if err != nil {
		result.CommitteeErr = fmt.Errorf(
			"decoding enact-state committee: %w", err,
		)
		return result, nil
	}
	result.EnactCommittee = committee
	result.EnactCommitteeQuorum = quorum
	result.EnactCommitteeSet = true

	expired, err := parseExpiredGovActionIDs(ratifyState[2])
	if err != nil {
		result.ExpiredErr = fmt.Errorf(
			"decoding RatifyState expired actions: %w", err,
		)
		return result, result.ExpiredErr
	}
	result.ExpiredGovActionIds = expired

	enacted, err := decodeRawArray(ratifyState[1])
	if err != nil {
		result.EnactedActionTypesUnknown = true
		return result, fmt.Errorf(
			"decoding RatifyState enacted proposals: %w", err,
		)
	}
	var idErrs []error
	ratifiedIds := make([]ParsedGovActionId, 0, len(enacted))
	for _, item := range enacted {
		prop, err := parseGovActionState(item)
		if err != nil {
			// The action type is unrecoverable for this entry, so
			// whether a committee action was enacted is no longer
			// decidable from rsEnacted.
			result.EnactedActionTypesUnknown = true
			idErrs = append(idErrs, fmt.Errorf(
				"decoding enacted proposal: %w", err,
			))
			continue
		}
		if prop.ActionType == govActionTypeNoConfidence ||
			prop.ActionType == govActionTypeUpdateCommittee {
			result.EnactedCommitteeChange = true
		}
		ratifiedIds = append(ratifiedIds, ParsedGovActionId{
			TxHash:        append([]byte(nil), prop.TxHash...),
			ActionIndex:   prop.ActionIndex,
			ActionType:    prop.ActionType,
			ActionTypeSet: true,
			ExpiresAfter:  prop.ExpiresAfter,
		})
	}
	result.RatifiedGovActionIds = ratifiedIds
	expiredIDs := make(map[string]struct{}, len(result.ExpiredGovActionIds))
	for _, expired := range result.ExpiredGovActionIds {
		key := fmt.Sprintf("%x#%d", expired.TxHash, expired.ActionIndex)
		expiredIDs[key] = struct{}{}
	}
	for _, ratified := range ratifiedIds {
		key := fmt.Sprintf("%x#%d", ratified.TxHash, ratified.ActionIndex)
		if _, overlap := expiredIDs[key]; overlap {
			result.ExpiredErr = errors.New(
				"RatifyState action is both enacted and expired",
			)
			return result, errors.Join(errors.Join(idErrs...), result.ExpiredErr)
		}
	}

	return result, errors.Join(idErrs...)
}

func parseExpiredGovActionIDs(data []byte) ([]ParsedGovActionId, error) {
	if len(data) == 0 {
		return nil, errors.New("empty expired action set encoding")
	}
	if data[0]>>5 == 6 {
		var tag cbor.RawTag
		if _, err := cbor.DecodeExact(data, &tag); err != nil {
			return nil, err
		}
		if tag.Number != cbor.CborTagSet {
			return nil, fmt.Errorf(
				"expired action set has tag %d, expected 258",
				tag.Number,
			)
		}
		data = tag.Content
	}
	if len(data) == 0 || data[0]>>5 != 4 {
		return nil, errors.New("expired action set is not an array")
	}
	var items []cbor.RawMessage
	if _, err := cbor.DecodeExact(data, &items); err != nil {
		return nil, err
	}
	ids := make([]ParsedGovActionId, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		if len(item) == 0 || item[0]>>5 != 4 {
			return nil, errors.New("expired GovActionId is not an array")
		}
		fields, err := decodeRawArray(item)
		if err != nil {
			return nil, err
		}
		if len(fields) != 2 {
			return nil, fmt.Errorf(
				"expired GovActionId has %d fields, expected 2",
				len(fields),
			)
		}
		id, err := parseGovActionIdFromFields(fields)
		if err != nil {
			return nil, err
		}
		key := fmt.Sprintf("%x#%d", id.TxHash, id.ActionIndex)
		if _, duplicate := seen[key]; duplicate {
			return nil, errors.New("duplicate expired GovActionId")
		}
		seen[key] = struct{}{}
		ids = append(ids, *id)
	}
	return ids, nil
}

// parseProposalsRoots decodes the GovRelation StrictMaybe at the
// head of a Proposals CBOR container. The canonical encoding is a
// 4-element array of StrictMaybe (GovPurposeId p era) values, in
// the order [PParamUpdate, HardFork, Committee, Constitution].
// StrictMaybe encodes as a 0- or 1-element array; SJust wraps a
// GovActionId = [txHash, actionIndex].
//
// A 0-element top-level array (degenerate "no roots" form some
// historical encoders emit) is accepted as all SNothing. Returns
// nil when every purpose is SNothing.
func parseProposalsRoots(data []byte) (
	*ParsedPrevGovActionIds, error,
) {
	if len(data) == 0 {
		return nil, nil
	}
	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding GovRelation: %w", err,
		)
	}
	if len(fields) == 0 {
		// Degenerate "all SNothing" encoding: nothing to seed.
		return nil, nil
	}
	if len(fields) != 4 {
		return nil, fmt.Errorf(
			"GovRelation has %d elements, expected 4",
			len(fields),
		)
	}

	pp, err := parseStrictMaybeGovActionId(fields[0])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding pparam-update root: %w", err,
		)
	}
	hf, err := parseStrictMaybeGovActionId(fields[1])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding hard-fork root: %w", err,
		)
	}
	cm, err := parseStrictMaybeGovActionId(fields[2])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding committee root: %w", err,
		)
	}
	cn, err := parseStrictMaybeGovActionId(fields[3])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding constitution root: %w", err,
		)
	}

	if pp == nil && hf == nil && cm == nil && cn == nil {
		return nil, nil
	}
	return &ParsedPrevGovActionIds{
		PParamUpdate: pp,
		HardFork:     hf,
		Committee:    cm,
		Constitution: cn,
	}, nil
}

// parseStrictMaybeGovActionId decodes a StrictMaybe (GovPurposeId p
// era) field. SNothing is the empty array; SJust wraps the inner
// GovActionId = [txHash, actionIndex]. Returns nil for SNothing.
//
// Tolerates a CBOR null (0xf6) emitted by some historical encoders
// in lieu of an empty array, and tolerates a directly-encoded
// GovActionId (without the 1-element wrapper) so a non-canonical
// encoder cannot silently drop a root.
func parseStrictMaybeGovActionId(data []byte) (
	*ParsedGovActionId, error,
) {
	if len(data) == 0 {
		return nil, nil
	}
	if len(data) == 1 && data[0] == 0xf6 {
		return nil, nil
	}
	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding StrictMaybe: %w", err,
		)
	}
	switch len(fields) {
	case 0:
		return nil, nil
	case 1:
		// SJust [GovActionId]
		return parseGovActionId(fields[0])
	case 2:
		// Directly-encoded GovActionId = [txHash, actionIndex].
		// Some encoders skip the SJust wrapper; accept this shape
		// rather than dropping the root.
		return parseGovActionIdFromFields(fields)
	default:
		return nil, fmt.Errorf(
			"StrictMaybe has %d elements, expected 0, 1, or 2",
			len(fields),
		)
	}
}

// parseGovActionId decodes a CBOR-encoded GovActionId =
// [txHash, actionIndex].
func parseGovActionId(data []byte) (*ParsedGovActionId, error) {
	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding GovActionId: %w", err,
		)
	}
	return parseGovActionIdFromFields(fields)
}

func parseGovActionIdFromFields(fields [][]byte) (
	*ParsedGovActionId, error,
) {
	if len(fields) < 2 {
		return nil, fmt.Errorf(
			"GovActionId has %d elements, expected 2",
			len(fields),
		)
	}
	id := &ParsedGovActionId{}
	if _, err := cbor.Decode(fields[0], &id.TxHash); err != nil {
		return nil, fmt.Errorf(
			"decoding GovActionId txHash: %w", err,
		)
	}
	if len(id.TxHash) != 32 {
		return nil, fmt.Errorf(
			"GovActionId txHash has %d bytes, expected 32",
			len(id.TxHash),
		)
	}
	if _, err := cbor.Decode(fields[1], &id.ActionIndex); err != nil {
		return nil, fmt.Errorf(
			"decoding GovActionId index: %w", err,
		)
	}
	return id, nil
}

// parseSnapshotProposals decodes the proposals of a PulsingSnapshot,
// [proposals, drepDistr, drepState, poolDistr].
func parseSnapshotProposals(data []byte) ([]ParsedGovProposal, error) {
	snapshot, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf("decoding pulsing snapshot: %w", err)
	}
	if len(snapshot) != 4 {
		return nil, fmt.Errorf(
			"pulsing snapshot has %d elements, expected 4",
			len(snapshot),
		)
	}
	items, err := decodeRawArray(snapshot[0])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding pulsing snapshot proposals: %w", err,
		)
	}
	proposals := make([]ParsedGovProposal, 0, len(items))
	for _, item := range items {
		prop, err := parseGovActionState(item)
		if err != nil {
			return nil, fmt.Errorf(
				"decoding pulsing snapshot proposal: %w", err,
			)
		}
		proposals = append(proposals, *prop)
	}
	return proposals, nil
}

// parseGovActionVotes decodes a GovActionState's committee, DRep and stake
// pool vote maps. The committee and DRep maps are keyed by credential, the
// stake pool map by pool key hash.
func parseGovActionVotes(
	committee, drep, pool []byte,
) ([]ParsedGovVote, error) {
	var votes []ParsedGovVote
	for _, voters := range []struct {
		data      []byte
		voterType uint8
		what      string
	}{
		{committee, 0, "committee"},
		{drep, 1, "DRep"},
		{pool, 2, "stake pool"},
	} {
		entries, err := decodeMapEntries(voters.data)
		if err != nil {
			return nil, fmt.Errorf(
				"decoding %s votes: %w", voters.what, err,
			)
		}
		for _, entry := range entries {
			vote := ParsedGovVote{VoterType: voters.voterType}
			if voters.voterType == 2 {
				if _, err := cbor.Decode(
					entry.KeyRaw, &vote.Credential,
				); err != nil {
					return nil, fmt.Errorf(
						"decoding %s voter: %w", voters.what, err,
					)
				}
				if len(vote.Credential) != 28 {
					return nil, fmt.Errorf(
						"%s voter hash is %d bytes, expected 28",
						voters.what, len(vote.Credential),
					)
				}
			} else {
				cred, err := parseCredential(entry.KeyRaw)
				if err != nil {
					return nil, fmt.Errorf(
						"decoding %s voter: %w", voters.what, err,
					)
				}
				if len(cred.Hash) != 28 {
					return nil, fmt.Errorf(
						"%s voter hash is %d bytes, expected 28",
						voters.what, len(cred.Hash),
					)
				}
				vote.Credential = cred.Hash
				vote.CredentialTag = uint8(cred.Type) //nolint:gosec // parseCredential accepts only 0 and 1
			}
			if _, err := cbor.Decode(
				entry.ValueRaw, &vote.Vote,
			); err != nil {
				return nil, fmt.Errorf(
					"decoding %s vote: %w", voters.what, err,
				)
			}
			if vote.Vote > 2 {
				return nil, fmt.Errorf(
					"%s vote %d, expected 0, 1 or 2",
					voters.what, vote.Vote,
				)
			}
			votes = append(votes, vote)
		}
	}
	return votes, nil
}

// parseGovActionState decodes a single GovActionState.
func parseGovActionState(
	data []byte,
) (*ParsedGovProposal, error) {
	fields, err := decodeRawArray(data)
	if err != nil {
		return nil, fmt.Errorf(
			"decoding GovActionState: %w", err,
		)
	}
	if len(fields) < 7 {
		return nil, fmt.Errorf(
			"GovActionState has %d elements, "+
				"expected 7",
			len(fields),
		)
	}

	prop := &ParsedGovProposal{}

	// govActionId = [txHash, actionIndex]
	govId, err := decodeRawArray(fields[0])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding govActionId: %w", err,
		)
	}
	if len(govId) < 2 {
		return nil, fmt.Errorf(
			"govActionId has %d elements, expected 2",
			len(govId),
		)
	}
	if _, err := cbor.Decode(
		govId[0], &prop.TxHash,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding govActionId txHash: %w", err,
		)
	}
	if len(prop.TxHash) != 32 {
		return nil, fmt.Errorf(
			"govActionId txHash has %d bytes, "+
				"expected 32",
			len(prop.TxHash),
		)
	}
	var actionIdx uint32
	if _, err := cbor.Decode(
		govId[1], &actionIdx,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding govActionId index: %w", err,
		)
	}
	prop.ActionIndex = actionIdx

	votes, err := parseGovActionVotes(fields[1], fields[2], fields[3])
	if err != nil {
		return nil, err
	}
	prop.Votes = votes

	// proposalProcedure = [deposit, returnAddr, govAction, anchor]
	procedure, err := decodeRawArray(fields[4])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding proposalProcedure: %w", err,
		)
	}
	if len(procedure) < 4 {
		return nil, fmt.Errorf(
			"proposalProcedure has %d elements, "+
				"expected 4",
			len(procedure),
		)
	}

	// Deposit
	if _, err := cbor.Decode(
		procedure[0], &prop.Deposit,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding proposal deposit: %w", err,
		)
	}

	// Return address
	if _, err := cbor.Decode(
		procedure[1], &prop.ReturnAddr,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding proposal return address: %w",
			err,
		)
	}

	// Persist the raw gov action CBOR. EnactProposal decodes this
	// payload at the enactment tick to read action-specific fields
	// (HardForkInitiation's protocol version, ParameterChange's
	// pparam delta, etc). Snapshot-imported proposals must carry it
	// or the first enactment after a Mithril bootstrap aborts the
	// whole boundary txn with "decode gov action: ...".
	prop.GovActionCbor = append([]byte(nil), procedure[2]...)

	// govAction = [actionType, ...] - extract actionType
	govAction, err := decodeRawArray(procedure[2])
	if err != nil {
		return nil, fmt.Errorf(
			"decoding govAction: %w", err,
		)
	}
	if len(govAction) == 0 {
		return nil, errors.New(
			"govAction has 0 elements, expected at least 1",
		)
	}
	if _, err := cbor.Decode(
		govAction[0], &prop.ActionType,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding govAction type: %w", err,
		)
	}

	// Parent gov-action ID. Chained actions (ParameterChange=0,
	// HardForkInitiation=1, NoConfidence=3, UpdateCommittee=4,
	// NewConstitution=5) carry the parent at govAction[1] as
	// StrictMaybe(GovActionId); SNothing means no prior enacted
	// predecessor. TreasuryWithdrawals=2 and InfoAction=6 have no
	// parent. Without this, validateParentChain rejects every
	// chained child of a pre-snapshot enactment as if the parent
	// were missing, and chained proposals silently expire instead of
	// ratifying.
	switch prop.ActionType {
	case 0, 1, 3, 4, 5:
		if len(govAction) < 2 {
			return nil, fmt.Errorf(
				"decoding parent gov action id "+
					"for action type %d: missing parent field",
				prop.ActionType,
			)
		}
		parentId, parentErr := parseStrictMaybeGovActionId(
			govAction[1],
		)
		if parentErr != nil {
			return nil, fmt.Errorf(
				"decoding parent gov action id "+
					"for action type %d: %w",
				prop.ActionType,
				parentErr,
			)
		}
		if parentId != nil {
			prop.ParentTxHash = parentId.TxHash
			idx := parentId.ActionIndex
			prop.ParentActionIdx = &idx
		}
	}

	// Conway proposal anchors are mandatory and contain a 32-byte SafeHash.
	anchorArr, err := decodeRawArray(procedure[3])
	if err != nil {
		return nil, fmt.Errorf("decoding gov action anchor: %w", err)
	}
	if len(anchorArr) != 2 {
		return nil, fmt.Errorf(
			"gov action anchor has %d fields, expected 2",
			len(anchorArr),
		)
	}
	if _, err := cbor.Decode(anchorArr[0], &prop.AnchorURL); err != nil {
		return nil, fmt.Errorf("decoding gov action anchor url: %w", err)
	}
	if _, err := cbor.Decode(anchorArr[1], &prop.AnchorHash); err != nil {
		return nil, fmt.Errorf("decoding gov action anchor hash: %w", err)
	}
	if len(prop.AnchorHash) != 32 {
		return nil, fmt.Errorf(
			"gov action anchor hash is %d bytes, expected 32",
			len(prop.AnchorHash),
		)
	}

	// proposedIn (epoch)
	if _, err := cbor.Decode(
		fields[5], &prop.ProposedIn,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding proposedIn: %w", err,
		)
	}

	// expiresAfter (epoch)
	if _, err := cbor.Decode(
		fields[6], &prop.ExpiresAfter,
	); err != nil {
		return nil, fmt.Errorf(
			"decoding expiresAfter: %w", err,
		)
	}

	return prop, nil
}
