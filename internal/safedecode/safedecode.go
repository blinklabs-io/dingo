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

// Package safedecode contains CBOR decoder panics on externally-supplied
// bytes, so a malformed or adversarial payload fails the single decode that
// received it rather than the process that attempted it.
//
// gouroboros is not a backstop: its cbor.Value decoder recovers exactly one
// panic class (an unhashable Go map key) and re-panics every other one, so a
// decode reached from a protocol worker or an API handler goroutine has no
// containment above it unless a caller supplies some.
package safedecode

import (
	"errors"
	"fmt"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	fxcbor "github.com/fxamacker/cbor/v2"
)

// ErrDecodePanic wraps every panic recovered by this package. A caller that
// already branches on a decode error needs no new branch: a recovered panic
// arrives on the path it already has, and errors.Is distinguishes it from an
// ordinary malformed-input error when that distinction matters.
var ErrDecodePanic = errors.New("cbor decode panicked")

// Guard runs decode and returns its result, converting a panic into an error
// wrapping ErrDecodePanic. On the panic path the returned value is the zero
// value: decode's return values are assigned only on its normal return, so a
// panicking decode never publishes a partially-built value to the caller.
//
// Containment is sound here only because decoding is a pure function of its
// input bytes -- it builds a fresh value, takes no lock and mutates no state
// the caller shares. Do not reach for Guard around work that mutates shared
// state: recovering there converts a crash into silent corruption, which is
// worse.
//
// completed records whether decode returned normally rather than inferring
// completion from recover's value.
func Guard[T any](decode func() (T, error)) (value T, err error) {
	completed := false
	defer func() {
		if completed {
			return
		}
		r := recover()
		if asErr, ok := r.(error); ok {
			err = fmt.Errorf("%w: %w", ErrDecodePanic, asErr)
			return
		}
		err = fmt.Errorf("%w: %v", ErrDecodePanic, r)
	}()
	value, err = decode()
	completed = true
	return value, err
}

// TransactionType determines the era for one transaction body while
// containing decoder panics from era-specific CBOR constructors.
//
// Detection tries the Dijkstra decoder, which builds a big.Rat from every
// rational before it checks that component's width. A transaction detection
// would treat as a Dijkstra candidate is therefore refused first when it
// carries a rational wider than a Word64. Other eras bound the reduced
// rational instead and keep their wider range.
func TransactionType(txCbor []byte) (uint, error) {
	return Guard(func() (uint, error) {
		if err := RejectOversizedRationals(txCbor, Word64Bytes); err != nil &&
			looksLikeDijkstra(txCbor) {
			return 0, err
		}
		return ledger.DetermineTransactionType(txCbor)
	})
}

// looksLikeDijkstra mirrors the test the ledger's era detection applies before
// it attempts a Dijkstra decode: a body key only Dijkstra uses, or required
// signers given as credentials. It reads the body map as raw values, so it
// builds no rational.
func looksLikeDijkstra(txCbor []byte) bool {
	var components []cbor.RawMessage
	if _, err := cbor.Decode(txCbor, &components); err != nil ||
		len(components) == 0 {
		return false
	}
	var body map[uint]cbor.RawMessage
	if _, err := cbor.Decode(components[0], &body); err != nil {
		return false
	}
	for _, key := range []uint{23, 25, 26} {
		if _, ok := body[key]; ok {
			return true
		}
	}
	rawGuards, ok := body[14]
	if !ok {
		return false
	}
	var guards gdijkstra.DijkstraGuards
	if _, err := cbor.Decode(rawGuards, &guards); err != nil {
		return false
	}
	return len(guards.Credentials) > 0
}

// ErrTrailingData reports CBOR bytes after the single transaction a caller
// supplied.
var ErrTrailingData = errors.New("trailing data after transaction")

// Transaction decodes one transaction body from CBOR, containing decoder
// panics as Guard describes. The decoder reads one item and ignores whatever
// follows it, so input that is not exactly that one item is rejected: the
// bytes a caller hashes, validates and relays must be the bytes that decoded.
//
// The boundary comes from a structural scan of the input, not from the
// decoded value: some era constructors keep the caller's whole slice as the
// transaction's CBOR, so the stored length cannot reveal trailing bytes. The
// scan is cheaper than the typed decode and refuses padded input before it.
func Transaction(txType uint, txCbor []byte) (ledger.Transaction, error) {
	return Guard(func() (ledger.Transaction, error) {
		var item cbor.RawMessage
		consumed, err := cbor.Decode(txCbor, &item)
		if err != nil {
			return nil, err
		}
		if consumed != len(txCbor) {
			return nil, ErrTrailingData
		}
		// Only the Dijkstra wire format carries the raw width rule; earlier
		// eras bound the reduced rational and accept wider components.
		if txType == ledger.TxTypeDijkstra {
			if err := RejectOversizedRationals(txCbor, Word64Bytes); err != nil {
				return nil, err
			}
		}
		return ledger.NewTransactionFromCbor(txType, txCbor)
	})
}

// DijkstraBlockTransaction decodes one Dijkstra block_transaction,
// [body, witnesses, auxiliary_data / null, is_valid], as carried by an
// endorser block. Unlike the standalone transaction form, the validity flag
// is mandatory, last, and may be false: the returned transaction reports it
// through IsValid so a failed-script transaction applies its collateral only.
//
// gouroboros exposes block_transaction decoding only through the block body,
// so the transaction is decoded as the sole entry of a body with no
// certificate. The input must be exactly one item; the returned
// transaction's CBOR is that input.
func DijkstraBlockTransaction(txCbor []byte) (lcommon.Transaction, error) {
	return Guard(func() (lcommon.Transaction, error) {
		if err := cbor.ValidateExact(txCbor); err != nil {
			if _, ok := errors.AsType[*fxcbor.ExtraneousDataError](err); ok {
				return nil, ErrTrailingData
			}
			return nil, err
		}
		if err := RejectOversizedRationals(txCbor, Word64Bytes); err != nil {
			return nil, err
		}
		body := make([]byte, 0, len(txCbor)+4)
		body = append(body, 0x83, 0x81)
		body = append(body, txCbor...)
		body = append(body, 0xf6, 0xf6)
		var decoded gdijkstra.DijkstraBlockBody
		if err := decoded.UnmarshalCBOR(body); err != nil {
			return nil, err
		}
		if len(decoded.Transactions) != 1 {
			return nil, errors.New(
				"block transaction decode yielded no transaction",
			)
		}
		return &decoded.Transactions[0], nil
	})
}
