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

package ouroboros

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// ConwayLedgerPredFailure constructors outside UTXOW
// (eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Ledger.hs).
const (
	conwayLedgerTreasuryValueMismatch  = 5
	conwayLedgerTxRefScriptsSizeTooBig = 6
)

// cardano-ledger-binary switches lists, sets and maps to indefinite length
// above this many elements.
const ledgerLengthThreshold = 23

// conwayLedgerRuleFailure encodes a Conway ledger rule failure as the
// ConwayLedgerPredFailure cardano-node reports for it. Each encoding follows
// the EncCBOR instance of the constructor in cardano-ledger
// eras/conway/impl/src/Cardano/Ledger/Conway/Rules/{Ledger,Utxow,Utxo}.hs.
// A failure whose gouroboros error lacks a field the node reports is not
// matched here, so it keeps the mempool-failure text rather than invented
// data; ledger/eras attaches the missing fields where it can derive them.
func conwayLedgerRuleFailure(cause error) (any, bool, error) {
	if _, ok := errors.AsType[*eras.AllInputsSpentError](cause); ok {
		return []any{conwayLedgerMempoolFailure, eras.AllInputsSpentMessage},
			true, nil
	}
	if e, ok := errors.AsType[*eras.UnelectedCommitteeVotesError](cause); ok {
		return []any{conwayLedgerMempoolFailure, e.Error()}, true, nil
	}
	if e, ok := errors.AsType[*eras.MissingVKeyWitnessesError](cause); ok {
		return conwayUtxowMissingVKeyWitnesses(e.KeyHashes), true, nil
	}
	if e, ok := errors.AsType[*eras.CollectErrorsError](cause); ok {
		if failure, ok := conwayCollectErrorsList(e.Errs); ok {
			return failure, true, nil
		}
	}
	if e, ok := errors.AsType[*eras.NativeScriptsFailedError](cause); ok {
		return conwayUtxowFailure(
			gledger.ConwayUtxowScriptWitnessNotValidating,
			ledgerSet(sortedHashes(e.ScriptHashes)),
		), true, nil
	}
	if e, ok := errors.AsType[*eras.InvalidWitnessesError](cause); ok {
		vkeys := make([]any, 0, len(e.VKeys))
		for _, vkey := range e.VKeys {
			vkeys = append(vkeys, vkey)
		}
		return conwayUtxowFailure(
			gledger.ConwayUtxowInvalidWitnesses,
			ledgerList(vkeys),
		), true, nil
	}
	if e, ok := errors.AsType[*eras.NoCostModelError](cause); ok {
		if failure, ok := conwayCollectErrorsList([]error{e}); ok {
			return failure, true, nil
		}
	}
	if e, ok := errors.AsType[*eras.TranslationError](cause); ok {
		if failure, ok := conwayCollectErrorsList([]error{e}); ok {
			return failure, true, nil
		}
	}
	if e, ok := errors.AsType[*eras.SupplementalDatumsError](cause); ok {
		if rejected, ok := errorValue[lcommon.NotAllowedSupplementalDatumsError](e.Err); ok {
			// The rejected datum hashes, then the accepted ones.
			supplemental := conwayUtxowFailure(
				gledger.ConwayUtxowNotAllowedSupplementalDatums,
				ledgerSet(datumHashItems(rejected.DatumHashes)),
				ledgerSet(datumHashItems(e.Acceptable)),
			)
			// One UTXOW pass reports both datum failures, supplemental
			// datums first, and ledger/eras attaches both to one error.
			if u, ok := errors.AsType[*eras.UnspendableNoDatumHashError](cause); ok {
				return ledgerFailures{
					supplemental,
					conwayUtxowFailure(
						gledger.ConwayUtxowUnspendableUTxONoDatumHash,
						ledgerSet(sortedTxIns(u.Inputs)),
					),
				}, true, nil
			}
			return supplemental, true, nil
		}
	}
	if e, ok := errors.AsType[*eras.UnspendableNoDatumHashError](cause); ok {
		return conwayUtxowFailure(
			gledger.ConwayUtxowUnspendableUTxONoDatumHash,
			ledgerSet(sortedTxIns(e.Inputs)),
		), true, nil
	}
	if e, ok := errors.AsType[*eras.MissingRedeemerError](cause); ok &&
		len(e.Purposes) > 0 {
		// [(PlutusPurpose AsItem, ScriptHash)]: the purpose is its tag
		// and item.
		missing := make([]any, 0, len(e.Purposes))
		for _, purpose := range e.Purposes {
			missing = append(missing, []any{
				[]any{uint(purpose.Tag), purpose.Item},
				purpose.ScriptHash.Bytes(),
			})
		}
		return conwayUtxowFailure(
			gledger.ConwayUtxowMissingRedeemers,
			ledgerList(missing),
		), true, nil
	}
	if e, ok := errors.AsType[*eras.ScriptsNotPaidError](cause); ok {
		// ScriptsNotPaidUTxO (UTxO era): the collateral outputs by input.
		pairs := make([][2]any, 0, len(e.Utxos))
		for _, utxo := range e.Utxos {
			out, err := ledgerTxOut(utxo.Output)
			if err != nil {
				return nil, true, err
			}
			pairs = append(pairs, [2]any{
				[]any{utxo.Id.Id().Bytes(), utxo.Id.Index()},
				out,
			})
		}
		utxo, err := ledgerMap(pairs)
		if err != nil {
			return nil, true, err
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoScriptsNotPaidUTxO,
			utxo,
		}), true, nil
	}
	if e, ok := errors.AsType[*eras.CollateralValueError](cause); ok {
		value, err := ledgerValue(e.Value, "collateral value")
		if err != nil {
			return nil, true, err
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoCollateralContainsNonADA,
			value,
		}), true, nil
	}
	if e, ok := errors.AsType[*eras.ValueNotConservedError](cause); ok {
		consumed, err := ledgerValue(e.Consumed, "consumed value")
		if err != nil {
			return nil, true, err
		}
		produced, err := ledgerValue(e.Produced, "produced value")
		if err != nil {
			return nil, true, err
		}
		// Mismatch RelEQ (Value era) with ToGroup: consumed, then produced.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoValueNotConservedUTxO,
			consumed,
			produced,
		}), true, nil
	}
	if e, ok := errors.AsType[*eras.OutputTooSmallError](cause); ok {
		// Conway's UTXO rule reports undersized outputs with the Babbage
		// constructor, which pairs each output with its minimum.
		entries := make([]any, 0, len(e.Outputs))
		for _, entry := range e.Outputs {
			out, err := ledgerTxOut(entry.Output)
			if err != nil {
				return nil, true, err
			}
			entries = append(entries, []any{out, entry.MinCoin})
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoBabbageOutputTooSmallUTxO,
			ledgerList(entries),
		}), true, nil
	}
	if e, ok := errors.AsType[*eras.OutputTooBigError](cause); ok {
		entries := make([]any, 0, len(e.Outputs))
		for _, entry := range e.Outputs {
			out, err := ledgerTxOut(entry.Output)
			if err != nil {
				return nil, true, err
			}
			entries = append(entries, []any{entry.Size, e.MaxValueSize, out})
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoOutputTooBigUTxO,
			ledgerList(entries),
		}), true, nil
	}
	if e, ok := errors.AsType[*eras.OutsideValidityIntervalError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoOutsideValidityIntervalUTxO,
			[]any{
				strictMaybe(e.InvalidBefore),
				strictMaybe(e.InvalidHereafter),
			},
			e.Slot,
		}), true, nil
	}
	if e, ok := errorValue[shelley.BadInputsUtxoError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoBadInputsUTxO,
			ledgerSet(sortedTxIns(e.Inputs)),
		}), true, nil
	}
	if e, ok := errorValue[shelley.MaxTxSizeUtxoError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoMaxTxSizeUTxO,
			e.TxSize,
			e.MaxTxSize,
		}), true, nil
	}
	if e, ok := errorValue[shelley.WrongNetworkError](cause); ok {
		addrs, err := sortedAddressBytes(e.Addrs, compareLedgerAddr)
		if err != nil {
			return nil, true, err
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoWrongNetwork,
			e.NetId,
			ledgerSet(addrs),
		}), true, nil
	}
	if e, ok := errorValue[shelley.WrongNetworkWithdrawalError](cause); ok {
		addrs, err := sortedAddressBytes(e.Addrs, compareRewardAccount)
		if err != nil {
			return nil, true, err
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoWrongNetworkWithdrawal,
			e.NetId,
			ledgerSet(addrs),
		}), true, nil
	}
	if e, ok := errorValue[shelley.OutputBootAddrAttrsTooBigError](cause); ok {
		outs := make([]any, 0, len(e.Outputs))
		for _, output := range e.Outputs {
			out, err := ledgerTxOut(output)
			if err != nil {
				return nil, true, err
			}
			outs = append(outs, out)
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoOutputBootAddrAttrsTooBig,
			ledgerList(outs),
		}), true, nil
	}
	if e, ok := errorValue[alonzo.InsufficientCollateralError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoInsufficientCollateral,
			e.Provided,
			e.Required,
		}), true, nil
	}
	if e, ok := errorValue[alonzo.ExUnitsTooBigUtxoError](cause); ok {
		// The swapped Mismatch puts the limit before the total.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoExUnitsTooBigUTxO,
			ledgerExUnits(e.MaxTxExUnits),
			ledgerExUnits(e.TotalExUnits),
		}), true, nil
	}
	if e, ok := errorValue[lcommon.WrongTransactionNetworkIdError](cause); ok {
		// The swapped Mismatch puts the ledger's network before the body's.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoWrongNetworkInTxBody,
			e.LedgerNetworkId,
			e.TxNetworkId,
		}), true, nil
	}
	if slot, ok := outsideForecastSlot(cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoOutsideForecast,
			slot,
		}), true, nil
	}
	if e, ok := errorValue[babbage.TooManyCollateralInputsError](cause); ok {
		return conwayTooManyCollateralInputs(e.Max, e.Provided), true, nil
	}
	if e, ok := errorValue[alonzo.TooManyCollateralInputsError](cause); ok {
		return conwayTooManyCollateralInputs(e.Max, e.Provided), true, nil
	}
	if e, ok := errorValue[babbage.IncorrectTotalCollateralFieldError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoIncorrectTotalCollateral,
			e.Provided,
			e.TotalCollateral,
		}), true, nil
	}
	if e, ok := errorValue[babbage.NonDisjointRefInputsError](cause); ok {
		// NonEmpty TxIn, a list rather than a set, built from the ordered
		// intersection of inputs and reference inputs.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoBabbageNonDisjointRefInputs,
			ledgerList(sortedTxIns(e.Inputs)),
		}), true, nil
	}
	if e, ok := errorValue[lcommon.MalformedScriptWitnessesError](cause); ok {
		return []any{
			gledger.ConwayLedgerUtxowFailure,
			[]any{
				gledger.ConwayUtxowMalformedScriptWitnesses,
				ledgerSet(sortedHashes(e.ScriptHashes)),
			},
		}, true, nil
	}
	if e, ok := errorValue[lcommon.MalformedReferenceScriptsError](cause); ok {
		return []any{
			gledger.ConwayLedgerUtxowFailure,
			[]any{
				gledger.ConwayUtxowMalformedReferenceScripts,
				ledgerSet(sortedHashes(e.ScriptHashes)),
			},
		}, true, nil
	}
	if e, ok := errorValue[lcommon.MissingTransactionMetadataError](cause); ok {
		return conwayUtxowFailure(
			gledger.ConwayUtxowMissingTxMetadata,
			e.Hash.Bytes(),
		), true, nil
	}
	if e, ok := errorValue[lcommon.MissingTransactionAuxiliaryDataHashError](cause); ok {
		return conwayUtxowFailure(
			gledger.ConwayUtxowMissingTxBodyMetadataHash,
			e.Hash.Bytes(),
		), true, nil
	}
	if e, ok := errorValue[lcommon.ConflictingMetadataHashError](cause); ok {
		// Mismatch with ToGroup: the body's hash, then the auxiliary data's.
		return conwayUtxowFailure(
			gledger.ConwayUtxowConflictingMetadataHash,
			e.Supplied.Bytes(),
			e.Expected.Bytes(),
		), true, nil
	}
	if e, ok := errorValue[lcommon.CurrentTreasuryValueMismatchError](cause); ok {
		supplied, err := ledgerCoin(e.Supplied, "supplied treasury value")
		if err != nil {
			return nil, true, err
		}
		// The swapped Mismatch puts the ledger's treasury before the body's.
		return []any{
			conwayLedgerTreasuryValueMismatch,
			e.Expected,
			supplied,
		}, true, nil
	}
	if e, ok := errorValue[lcommon.RefScriptSizePerTxTooLargeError](cause); ok {
		return []any{
			conwayLedgerTxRefScriptsSizeTooBig,
			e.TxSize,
			e.MaxSize,
		}, true, nil
	}
	return conwayCertsGovFailure(cause)
}

func conwayUtxowFailure(constructor int, fields ...any) []any {
	return []any{
		gledger.ConwayLedgerUtxowFailure,
		append([]any{constructor}, fields...),
	}
}

func conwayUtxowMissingVKeyWitnesses(keyHashes []lcommon.Blake2b224) []any {
	return []any{
		gledger.ConwayLedgerUtxowFailure,
		[]any{
			gledger.ConwayUtxowMissingVKeyWitnesses,
			ledgerSet(sortedHashes(keyHashes)),
		},
	}
}

// mergeMissingVKeyWitnesses folds every missing-witness cause into the first:
// the ledger computes one set of needed witnesses and reports a single
// MissingVKeyWitnessesUTXOW, while Dingo's witness rules each report their
// own failure.
func mergeMissingVKeyWitnesses(causes []error) []error {
	first := -1
	var keyHashes []lcommon.Blake2b224
	merged := make([]error, 0, len(causes))
	for _, cause := range causes {
		missing, ok := errors.AsType[*eras.MissingVKeyWitnessesError](cause)
		if !ok {
			merged = append(merged, cause)
			continue
		}
		for _, keyHash := range missing.KeyHashes {
			if !slices.Contains(keyHashes, keyHash) {
				keyHashes = append(keyHashes, keyHash)
			}
		}
		if first < 0 {
			first = len(merged)
			merged = append(merged, cause)
		}
	}
	if first >= 0 {
		merged[first] = &eras.MissingVKeyWitnessesError{
			KeyHashes: keyHashes,
			Err:       merged[first],
		}
	}
	return merged
}

func outsideForecastSlot(cause error) (uint64, bool) {
	forecast, ok := errors.AsType[*lcommon.OutsideForecastError](cause)
	if !ok || forecast == nil {
		return 0, false
	}
	return forecast.Slot, true
}

func conwayTooManyCollateralInputs(limit, provided uint) []any {
	// The swapped Mismatch puts the limit before the count.
	return conwayUtxoFailure([]any{
		gledger.ConwayUtxoTooManyCollateralInputs,
		limit,
		provided,
	})
}

func ledgerValue(value eras.TxValue, field string) (any, error) {
	coin, err := ledgerCoin(value.Coin, field)
	if err != nil {
		return nil, err
	}
	// MaryValue encodes as a bare coin when it holds no multi-assets.
	if value.Assets == nil || value.Assets.PolicyCount() == 0 {
		return coin, nil
	}
	return []any{coin, value.Assets}, nil
}

func ledgerExUnits(units lcommon.ExUnits) []any {
	return []any{units.Memory, units.Steps}
}

func strictMaybe[T any](value *T) []any {
	if value == nil {
		return []any{}
	}
	return []any{*value}
}

// ledgerTxOut returns the output as submitted. The node re-encodes the output
// it decoded, which matches the submitted bytes for canonically encoded
// outputs.
func ledgerTxOut(output lcommon.TransactionOutput) (cbor.RawMessage, error) {
	if output == nil {
		return nil, errors.New("local-tx-submission: nil transaction output")
	}
	if raw := output.Cbor(); len(raw) > 0 {
		return cbor.RawMessage(raw), nil
	}
	raw, err := cbor.Encode(output)
	if err != nil {
		return nil, fmt.Errorf(
			"local-tx-submission: encode transaction output: %w",
			err,
		)
	}
	return cbor.RawMessage(raw), nil
}

// sortedTxIns orders inputs as TxIn's Ord instance does: by transaction ID
// bytes, then by index.
func sortedTxIns(inputs []lcommon.TransactionInput) []any {
	sorted := slices.Clone(inputs)
	slices.SortFunc(sorted, func(a, b lcommon.TransactionInput) int {
		aId, bId := a.Id(), b.Id()
		if c := bytes.Compare(aId[:], bId[:]); c != 0 {
			return c
		}
		return cmp.Compare(a.Index(), b.Index())
	})
	ret := make([]any, 0, len(sorted))
	for _, input := range sorted {
		id := input.Id()
		ret = append(ret, []any{id.Bytes(), input.Index()})
	}
	return ret
}

func sortedHashes(hashes []lcommon.Blake2b224) []any {
	sorted := slices.Clone(hashes)
	slices.SortFunc(sorted, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	ret := make([]any, 0, len(sorted))
	for _, hash := range sorted {
		ret = append(ret, hash.Bytes())
	}
	return ret
}

// sortedAddressBytes encodes an address set in the order of the given Ord
// comparison, dropping entries it reports equal as Data.Set does.
func sortedAddressBytes(
	addrs []lcommon.Address,
	compare func(a, b lcommon.Address) int,
) ([]any, error) {
	sorted := slices.Clone(addrs)
	slices.SortStableFunc(sorted, compare)
	sorted = slices.CompactFunc(sorted, func(a, b lcommon.Address) bool {
		return compare(a, b) == 0
	})
	ret := make([]any, 0, len(sorted))
	for _, addr := range sorted {
		addrBytes, err := addr.Bytes()
		if err != nil {
			return nil, fmt.Errorf(
				"local-tx-submission: encode address: %w",
				err,
			)
		}
		ret = append(ret, addrBytes)
	}
	return ret, nil
}

// compareLedgerAddr follows the derived Ord on cardano-ledger's Addr
// (libs/cardano-ledger-core/src/Cardano/Ledger/Address.hs): every Shelley
// Addr precedes every AddrBootstrap; a Shelley address compares by Network
// (Testnet before Mainnet), payment Credential, then StakeReference. This is
// not serialized-byte order: the header byte puts the address kind before the
// network, and a script credential sets a higher header bit than a key one.
func compareLedgerAddr(a, b lcommon.Address) int {
	aBoot := a.Type() == lcommon.AddressTypeByron
	bBoot := b.Type() == lcommon.AddressTypeByron
	switch {
	case aBoot && bBoot:
		return compareBootstrapAddr(a, b)
	case aBoot:
		return 1
	case bBoot:
		return -1
	}
	if c := cmp.Compare(a.NetworkId(), b.NetworkId()); c != 0 {
		return c
	}
	if c := compareLedgerCredential(a.PayloadPayload(), b.PayloadPayload()); c != 0 {
		return c
	}
	return compareStakeReference(a.StakingPayload(), b.StakingPayload())
}

// compareRewardAccount follows the derived Ord on AccountAddress: Network,
// then the staking Credential.
func compareRewardAccount(a, b lcommon.Address) int {
	if c := cmp.Compare(a.NetworkId(), b.NetworkId()); c != 0 {
		return c
	}
	return compareLedgerCredential(a.StakingPayload(), b.StakingPayload())
}

// compareLedgerCredential follows Credential's derived Ord
// (Cardano/Ledger/Credential.hs): ScriptHashObj before KeyHashObj, then the
// hash bytes.
func compareLedgerCredential(a, b lcommon.AddressPayload) int {
	aRank, aHash := ledgerCredentialKey(a)
	bRank, bHash := ledgerCredentialKey(b)
	if c := cmp.Compare(aRank, bRank); c != 0 {
		return c
	}
	return bytes.Compare(aHash, bHash)
}

func ledgerCredentialKey(payload lcommon.AddressPayload) (int, []byte) {
	switch p := payload.(type) {
	case lcommon.AddressPayloadScriptHash:
		return 0, p.Hash.Bytes()
	case lcommon.AddressPayloadKeyHash:
		return 1, p.Hash.Bytes()
	default:
		return 2, nil
	}
}

// compareStakeReference follows StakeReference's derived Ord: StakeRefBase,
// then StakeRefPtr (by slot, transaction index, certificate index), then
// StakeRefNull.
func compareStakeReference(a, b lcommon.AddressPayload) int {
	aPtr, aIsPtr := a.(lcommon.AddressPayloadPointer)
	bPtr, bIsPtr := b.(lcommon.AddressPayloadPointer)
	if aIsPtr && bIsPtr {
		if c := cmp.Compare(aPtr.Slot, bPtr.Slot); c != 0 {
			return c
		}
		if c := cmp.Compare(aPtr.TxIndex, bPtr.TxIndex); c != 0 {
			return c
		}
		return cmp.Compare(aPtr.CertIndex, bPtr.CertIndex)
	}
	if c := cmp.Compare(stakeReferenceRank(a), stakeReferenceRank(b)); c != 0 {
		return c
	}
	return compareLedgerCredential(a, b)
}

func stakeReferenceRank(payload lcommon.AddressPayload) int {
	switch payload.(type) {
	case lcommon.AddressPayloadKeyHash, lcommon.AddressPayloadScriptHash:
		return 0
	case lcommon.AddressPayloadPointer:
		return 1
	default:
		return 2
	}
}

// compareBootstrapAddr follows the derived Ord on the Byron Address
// (eras/byron/ledger/impl/src/Cardano/Chain/Common/Address.hs): root, then
// attributes (derivation path with Nothing first, network magic with
// NetworkMainOrStage first, then the unparsed fields as an ordered map), then
// address type. The root is not checked against the attributes when an
// address is decoded, so two addresses can share a root.
func compareBootstrapAddr(a, b lcommon.Address) int {
	if c := bytes.Compare(
		a.PaymentKeyHash().Bytes(),
		b.PaymentKeyHash().Bytes(),
	); c != 0 {
		return c
	}
	aAttr, bAttr := a.ByronAttr(), b.ByronAttr()
	if c := compareOptional(
		aAttr.Payload != nil,
		bAttr.Payload != nil,
		func() int {
			return bytes.Compare(
				byronDerivationPath(aAttr.Payload),
				byronDerivationPath(bAttr.Payload),
			)
		},
	); c != 0 {
		return c
	}
	if c := compareOptional(
		aAttr.Network != nil,
		bAttr.Network != nil,
		func() int { return cmp.Compare(*aAttr.Network, *bAttr.Network) },
	); c != 0 {
		return c
	}
	if c := compareUnparsedAttrs(aAttr.Unparsed, bAttr.Unparsed); c != 0 {
		return c
	}
	return cmp.Compare(a.ByronType(), b.ByronType())
}

// compareOptional orders an absent value before a present one, as Maybe's
// Ord does, and calls both only when both values are present.
func compareOptional(aSet, bSet bool, both func() int) int {
	switch {
	case aSet && bSet:
		return both()
	case aSet:
		return 1
	case bSet:
		return -1
	default:
		return 0
	}
}

// byronDerivationPath returns the HDAddressPayload bytes held in the attribute
// value's CBOR byte string.
func byronDerivationPath(value []byte) []byte {
	var payload []byte
	if _, err := cbor.Decode(value, &payload); err != nil {
		return value
	}
	return payload
}

// compareUnparsedAttrs follows Map's Ord, which compares the ascending
// key-value lists lexicographically.
func compareUnparsedAttrs(a, b map[uint8][]byte) int {
	aKeys := slices.Sorted(maps.Keys(a))
	bKeys := slices.Sorted(maps.Keys(b))
	for i := range min(len(aKeys), len(bKeys)) {
		if c := cmp.Compare(aKeys[i], bKeys[i]); c != 0 {
			return c
		}
		if c := bytes.Compare(a[aKeys[i]], b[bKeys[i]]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(aKeys), len(bKeys))
}

func ledgerList(items []any) any {
	if len(items) > ledgerLengthThreshold {
		return cbor.IndefLengthList(items)
	}
	return items
}

func ledgerSet(items []any) any {
	set := cbor.NewSetType(items, true)
	return &set
}

// datumHashItems returns datum hashes, already in ascending byte order, as
// set items.
func datumHashItems(hashes []lcommon.Blake2b256) []any {
	items := make([]any, 0, len(hashes))
	for _, hash := range hashes {
		items = append(items, hash.Bytes())
	}
	return items
}

// Tags from Alonzo/Plutus/Context.hs (CollectError), Conway/TxInfo.hs
// (ConwayContextError), Babbage/TxInfo.hs (BabbageContextError) and
// Cardano/Ledger/Plutus/TxInfo.hs (TxOutSource).
const (
	conwayUtxosCollectErrors              = 1
	collectErrorNoRedeemer                = 0
	collectErrorNoCostModel               = 2
	collectErrorBadTranslation            = 3
	conwayContextBabbageContextError      = 8
	conwayContextTreasuryDonation         = 14
	babbageContextInlineDatumsUnsupported = 4
	txOutSourceInput                      = 0
	txOutSourceOutput                     = 1
)

// conwayCollectErrorsList encodes the UTXOS CollectErrors the node reports,
// one entry per *eras.NoRedeemerError, *eras.NoCostModelError or
// *eras.TranslationError in order. A translation failure is a single
// BadTranslation, since scriptsWithContextFromLedgerTxInfoWithResult
// (Alonzo/Plutus/Evaluate.hs) builds no further script context once one has
// failed.
func conwayCollectErrorsList(errs []error) (any, bool) {
	entries := make([]any, 0, len(errs))
	for _, err := range errs {
		if e, ok := errors.AsType[*eras.NoRedeemerError](err); ok {
			entries = append(entries, []any{
				collectErrorNoRedeemer,
				[]any{uint(e.Tag), e.Item},
			})
			continue
		}
		if e, ok := errors.AsType[*eras.NoCostModelError](err); ok {
			// The Language, counted from 0 for PlutusV1.
			entries = append(entries, []any{collectErrorNoCostModel, e.Language})
			continue
		}
		e, ok := errors.AsType[*eras.TranslationError](err)
		if !ok {
			return nil, false
		}
		entry, ok := conwayBadTranslation(e)
		if !ok {
			return nil, false
		}
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		return nil, false
	}
	return conwayUtxosFailure([]any{
		conwayUtxosCollectErrors,
		ledgerList(entries),
	}), true
}

// conwayBadTranslation encodes a script-context failure as a CollectError
// BadTranslation.
func conwayBadTranslation(e *eras.TranslationError) (any, bool) {
	var contextError []any
	if donation, ok := errorValue[conway.TreasuryDonationWithPlutusV1V2Error](e.Err); ok {
		contextError = []any{conwayContextTreasuryDonation, donation.Donation}
	} else {
		var source []any
		switch {
		case e.InlineDatumInput != nil:
			source = []any{
				txOutSourceInput,
				[]any{e.InlineDatumInput.Id().Bytes(), e.InlineDatumInput.Index()},
			}
		case e.InlineDatumOutput != nil:
			source = []any{txOutSourceOutput, *e.InlineDatumOutput}
		default:
			return nil, false
		}
		contextError = []any{
			conwayContextBabbageContextError,
			[]any{babbageContextInlineDatumsUnsupported, source},
		}
	}
	if e.Redeemers <= 0 {
		return nil, false
	}
	return []any{collectErrorBadTranslation, contextError}, true
}
