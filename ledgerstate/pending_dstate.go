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
	"strings"

	"github.com/blinklabs-io/gouroboros/cbor"
)

// GenesisDelegate is a genesis key's delegate: the delegate's cold key hash
// and VRF key hash.
type GenesisDelegate struct {
	Delegate []byte
	VRF      []byte
}

// preConwayDStateEffects reads the DState of a pre-Conway era state, which
// the import does not otherwise read beyond the accounts, and returns its
// current genesis delegates keyed by the hex genesis key hash. It is an error
// when the DState holds an effect the import would drop: instantaneous
// rewards (MIR) or genesis delegations not yet in force. A state it cannot
// read is an error too.
//
// DState = [accounts, futureGenDelegs, genDelegs, InstantaneousRewards] and
// InstantaneousRewards = [iRReserves, iRTreasury, deltaReserves,
// deltaTreasury] (Cardano.Ledger.Shelley.State.CertState).
func preConwayDStateEffects(
	eraIndex int,
	currentState []byte,
) (map[string]GenesisDelegate, error) {
	fail := func(format string, args ...any) error {
		return fmt.Errorf(
			"cannot establish that no %s DState effect is pending: %s",
			EraName(eraIndex), fmt.Sprintf(format, args...),
		)
	}
	_, _, _, nes, _, err := parseNewEpochStateHead(currentState)
	if err != nil {
		return nil, fail("%v", err)
	}
	ls, err := preConwayLedgerState(nes)
	if err != nil {
		return nil, fail("%v", err)
	}
	certState, err := decodeRawArray(ls[0])
	if err != nil {
		return nil, fail("decoding CertState: %v", err)
	}
	if len(certState) != 2 {
		return nil, fail(
			"CertState has %d elements, expected 2", len(certState),
		)
	}
	if !pStateHasMap(certState[0]) {
		return nil, fail("PState holds no pool map")
	}
	ds, err := decodeRawArray(certState[1])
	if err != nil {
		return nil, fail("decoding DState: %v", err)
	}
	if len(ds) != 4 {
		return nil, fail("DState has %d elements, expected 4", len(ds))
	}
	// The accounts are a [credentials, pointers] UMap; a null would read as
	// no accounts.
	if len(ds[0]) == 0 || ds[0][0]>>5 != 4 {
		return nil, fail("DState accounts are not an array")
	}

	future, err := decodeMapEntries(ds[1])
	if err != nil {
		return nil, fail("decoding future genesis delegations: %v", err)
	}
	if len(future) > 0 {
		return nil, fmt.Errorf(
			"a genesis delegation is pending: %d future genesis delegations",
			len(future),
		)
	}

	mir, err := decodeRawArray(ds[3])
	if err != nil {
		return nil, fail("decoding InstantaneousRewards: %v", err)
	}
	if len(mir) != 4 {
		return nil, fail(
			"InstantaneousRewards has %d elements, expected 4", len(mir),
		)
	}
	for i, name := range []string{"reserves", "treasury"} {
		entries, err := decodeMapEntries(mir[i])
		if err != nil {
			return nil, fail("decoding MIR from %s: %v", name, err)
		}
		if len(entries) > 0 {
			return nil, fmt.Errorf(
				"a move of instantaneous rewards is pending: %d from %s",
				len(entries), name,
			)
		}
	}
	for i, name := range []string{"reserves", "treasury"} {
		var delta int64
		if err := decodeStrictInt(mir[2+i], &delta); err != nil {
			return nil, fail("decoding MIR delta for %s: %v", name, err)
		}
		if delta != 0 {
			return nil, fmt.Errorf(
				"a move of instantaneous rewards is pending: "+
					"delta for %s is %d", name, delta,
			)
		}
	}

	entries, err := decodeMapEntries(ds[2])
	if err != nil {
		return nil, fail("decoding genesis delegates: %v", err)
	}
	ret := make(map[string]GenesisDelegate, len(entries))
	for _, entry := range entries {
		var key []byte
		if _, err := cbor.Decode(entry.KeyRaw, &key); err != nil {
			return nil, fail("decoding genesis key hash: %v", err)
		}
		pair, err := decodeRawArray(entry.ValueRaw)
		if err != nil || len(pair) != 2 {
			return nil, fail("genesis delegate is not a [hash, vrf] pair")
		}
		var d GenesisDelegate
		if _, err := cbor.Decode(pair[0], &d.Delegate); err != nil {
			return nil, fail("decoding genesis delegate hash: %v", err)
		}
		if _, err := cbor.Decode(pair[1], &d.VRF); err != nil {
			return nil, fail("decoding genesis delegate VRF: %v", err)
		}
		ret[hex.EncodeToString(key)] = d
	}
	return ret, nil
}

// pStateHasMap reports whether a PState holds at least one CBOR map, as every
// PState layout does for its pools: one with none would read as no pools.
func pStateHasMap(data []byte) bool {
	fields, err := decodeRawElements(data)
	if err != nil {
		return false
	}
	for _, f := range fields {
		if len(f) > 0 && (f[0]>>5 == 5 || f[0] == 0xbf) {
			return true
		}
	}
	return false
}

// decodeStrictInt decodes a signed integer, refusing a null or undefined that
// would otherwise decode to zero.
func decodeStrictInt(data []byte, v *int64) error {
	if len(data) == 0 || data[0]>>5 > 1 {
		return errors.New("not a CBOR integer")
	}
	_, err := cbor.Decode(data, v)
	return err
}

// RequireGenesisDelegates returns nil unless the state's genesis delegates
// differ from the Shelley genesis delegates (genDelegs of the genesis file:
// genesis key hash to its "delegate" and "vrf" hex strings). An import writes
// no genesis delegation certificate, and the ledger takes the delegate set
// from the genesis file plus the certificates it recorded, so a state whose
// delegates were re-delegated would import with the wrong set. The error
// wraps ErrPreConwaySnapshotUnsupported. A state with no recorded delegates
// (Conway and later) always passes, and a state whose delegate set is empty
// matches a genesis with none.
func (s *RawLedgerState) RequireGenesisDelegates(
	genesis map[string]map[string]string,
) error {
	if s.GenDelegs == nil {
		return nil
	}
	mismatch := func(reason string) error {
		return fmt.Errorf(
			"%w (current era %s): the genesis delegates differ from the "+
				"Shelley genesis: %s",
			ErrPreConwaySnapshotUnsupported, EraName(s.EraIndex), reason,
		)
	}
	want := make(map[string]map[string]string, len(genesis))
	for key, v := range genesis {
		want[strings.ToLower(key)] = v
	}
	if len(want) != len(s.GenDelegs) {
		return mismatch(fmt.Sprintf(
			"%d in the state, %d in the genesis",
			len(s.GenDelegs), len(want),
		))
	}
	for key, got := range s.GenDelegs {
		w, ok := want[key]
		if !ok {
			return mismatch("genesis key " + key + " is not in the genesis")
		}
		delegate, err1 := hex.DecodeString(w["delegate"])
		vrf, err2 := hex.DecodeString(w["vrf"])
		if err := errors.Join(err1, err2); err != nil {
			return mismatch(fmt.Sprintf(
				"genesis key %s has a malformed delegate or VRF in the "+
					"genesis: %v", key, err,
			))
		}
		if !bytes.Equal(delegate, got.Delegate) ||
			!bytes.Equal(vrf, got.VRF) {
			return mismatch("genesis key " + key + " was re-delegated")
		}
	}
	return nil
}
