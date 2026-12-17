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

package eras

import (
	"bytes"
	"errors"
	"math"
	"math/big"
	"slices"

	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// preConwayRuleFailureDetail attaches the data cardano-node reports for a
// Shelley through Babbage rule failure whose gouroboros error does not carry
// it, with the details Conway shares (the consumed and produced values, the
// validity interval, the key hashes and scripts a witness rule names). It
// returns err unchanged when the failure needs nothing more or the data
// cannot be derived.
func preConwayRuleFailureDetail(
	err error,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	if err == nil || tx == nil || preConwayNilParams(pp) {
		return err
	}
	// A rule that finds several independent failures joins them; each
	// gets its own detail.
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		details := make([]error, 0, len(children))
		for _, child := range children {
			details = append(
				details,
				preConwayRuleFailureDetail(child, tx, slot, ls, pp),
			)
		}
		return errors.Join(details...)
	}
	if detail, ok := preConwayPlutusFailureDetail(err, tx, ls, pp); ok {
		return detail
	}
	if _, ok := errors.AsType[lcommon.MIRInsufficientGenesisSigsError](err); ok {
		return mirGenesisSigsDetail(err, tx, slot, ls)
	}
	if isUpdateProposalFailure(err) {
		return updateProposalDetail(err, tx, slot, ls, pp)
	}
	if e, ok := errors.AsType[shelley.ValueNotConservedUtxoError](err); ok {
		detail := valueNotConservedDetail(err, e, tx, ls)
		if _, built := errors.AsType[*ValueNotConservedError](detail); built {
			return detail
		}
		return multiAssetValueNotConservedDetail(err, tx, slot, ls, pp)
	}
	if e, ok := errors.AsType[shelley.OutputTooSmallUtxoError](err); ok {
		return preConwayOutputTooSmallDetail(err, e, pp)
	}
	if e, ok := errors.AsType[mary.OutputTooBigUtxoError](err); ok {
		return preConwayOutputTooBigDetail(err, e, pp)
	}
	if isNativeScriptFailure(err) {
		return nativeScriptsFailedDetail(err, tx, slot, ls)
	}
	if isInvalidSignatureFailure(err) {
		return invalidWitnessesDetail(err, tx)
	}
	if _, ok := errors.AsType[allegra.OutsideValidityIntervalUtxoError](err); ok {
		return validityIntervalDetail(err, tx, slot)
	}
	if _, ok := errors.AsType[allegra.OutsideValidityIntervalUpperBoundUtxoError](err); ok {
		return validityIntervalDetail(err, tx, slot)
	}
	if isMissingVKeyWitnessFailure(err) {
		detail := missingVKeyWitnessesDetail(err, tx, ls)
		if _, updates := tx.ProtocolParameterUpdates(); len(updates) == 0 {
			return detail
		}
		// An update proposal also needs its genesis delegates' witnesses
		// (Shelley/UTxO.hs, witsVKeyNeededGenDelegs). When the ledger state
		// cannot resolve them, the witnesses derived so far are reported.
		missing, ok := errors.AsType[*MissingVKeyWitnessesError](detail)
		if !ok {
			return detail
		}
		unsigned, found := unsignedUpdateDelegates(tx, slot, ls)
		if !found {
			return missing
		}
		missing.KeyHashes = sortedHashSet(append(missing.KeyHashes, unsigned...))
		return missing
	}
	if _, ok := errors.AsType[alonzo.CollateralContainsNonAdaError](err); ok {
		return collateralNonAdaDetail(err, tx, ls)
	}
	if isWithdrawalFailure(err) {
		// Major version zero: no DRep delegation applies before Conway.
		return withdrawalsDetail(err, tx, ls, 0)
	}
	return err
}

func isNativeScriptFailure(err error) bool {
	if _, ok := errors.AsType[shelley.NativeScriptFailedError](err); ok {
		return true
	}
	_, ok := errors.AsType[allegra.NativeScriptFailedError](err)
	return ok
}

// preConwayOutputTooSmallDetail pairs each undersized output with its
// minimum for Babbage, whose BabbageOutputTooSmallUTxO reports it
// (Babbage/Rules/Utxo.hs). The earlier eras report the outputs alone.
func preConwayOutputTooSmallDetail(
	err error,
	e shelley.OutputTooSmallUtxoError,
	pp lcommon.ProtocolParameters,
) error {
	babbagePP, ok := pp.(*babbage.BabbageProtocolParameters)
	if !ok || babbagePP == nil || len(e.Outputs) == 0 {
		return err
	}
	outputs := make([]OutputMinCoin, 0, len(e.Outputs))
	for _, output := range e.Outputs {
		if output == nil {
			return err
		}
		minCoin, minErr := babbage.MinCoinTxOut(output, babbagePP)
		if minErr != nil {
			return err
		}
		outputs = append(
			outputs,
			OutputMinCoin{Output: output, MinCoin: minCoin},
		)
	}
	return &OutputTooSmallError{Outputs: outputs, Err: err}
}

// preConwayOutputTooBigDetail sizes each offending output's value for
// Alonzo and Babbage, which report (size, limit, output) in the reverse of
// transaction order (Alonzo/Rules/Utxo.hs, validateOutputTooBigUTxO).
func preConwayOutputTooBigDetail(
	err error,
	e mary.OutputTooBigUtxoError,
	pp lcommon.ProtocolParameters,
) error {
	var maxValueSize uint
	switch p := pp.(type) {
	case *alonzo.AlonzoProtocolParameters:
		maxValueSize = p.MaxValueSize
	case *babbage.BabbageProtocolParameters:
		maxValueSize = p.MaxValueSize
	default:
		return err
	}
	if len(e.Outputs) == 0 {
		return err
	}
	outputs := make([]OutputValueSize, 0, len(e.Outputs))
	for _, output := range slices.Backward(e.Outputs) {
		var size int
		var sizeErr error
		switch o := output.(type) {
		case *alonzo.AlonzoTransactionOutput:
			size, sizeErr = o.OutputAmount.LedgerSerializedSize()
		case *babbage.BabbageTransactionOutput:
			size, sizeErr = o.OutputAmount.LedgerSerializedSize()
		default:
			return err
		}
		if sizeErr != nil || size < 0 {
			return err
		}
		outputs = append(
			outputs,
			OutputValueSize{Output: output, Size: uint64(size)},
		)
	}
	return &OutputTooBigError{
		Outputs:      outputs,
		MaxValueSize: uint64(maxValueSize),
		Err:          err,
	}
}

// MIRInsufficientGenesisSigsError is the UTXOW
// MIRInsufficientGenesisSigsUTXOW failure: Signatures holds, in ascending
// byte order, the witness key hashes that are genesis delegates, fewer than
// the quorum (Shelley/Rules/Utxow.hs, validateMIRInsufficientGenesisSigs).
// Err is the rule's own failure.
type MIRInsufficientGenesisSigsError struct {
	Signatures []lcommon.Blake2b224
	Err        error
}

func (e *MIRInsufficientGenesisSigsError) Error() string { return e.Err.Error() }
func (e *MIRInsufficientGenesisSigsError) Unwrap() error { return e.Err }

// mirGenesisSigsDetail intersects the genesis delegate key hashes with the
// key hashes of the transaction's vkey and bootstrap witnesses.
func mirGenesisSigsDetail(
	err error,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
) error {
	genesis, ok := stateCapability[lcommon.GenesisDelegationState](ls)
	if !ok {
		return err
	}
	delegates, delegatesErr := genesis.GenesisDelegateKeyHashes(slot)
	if delegatesErr != nil {
		return err
	}
	signed := witnessKeyHashSet(tx)
	var signatures []lcommon.Blake2b224
	for _, delegate := range delegates {
		if _, ok := signed[delegate]; ok &&
			!slices.Contains(signatures, delegate) {
			signatures = append(signatures, delegate)
		}
	}
	slices.SortFunc(signatures, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	return &MIRInsufficientGenesisSigsError{Signatures: signatures, Err: err}
}

// NonGenesisUpdateError is the PPUP NonGenesisUpdatePPUP failure: Proposed
// holds the genesis keys an update proposal names and Genesis the genesis
// keys of the delegation map, each in ascending byte order
// (Shelley/Rules/Ppup.hs). Err is the rule's own failure.
type NonGenesisUpdateError struct {
	Proposed []lcommon.Blake2b224
	Genesis  []lcommon.Blake2b224
	Err      error
}

func (e *NonGenesisUpdateError) Error() string { return e.Err.Error() }
func (e *NonGenesisUpdateError) Unwrap() error { return e.Err }

func isUpdateProposalFailure(err error) bool {
	if _, ok := errors.AsType[lcommon.ProtocolParameterUpdateDelegateError](err); ok {
		return true
	}
	if _, ok := errors.AsType[lcommon.ProtocolParameterUpdateWitnessError](err); ok {
		return true
	}
	if _, ok := errors.AsType[lcommon.ProtocolParameterUpdateEpochError](err); ok {
		return true
	}
	_, ok := errors.AsType[lcommon.ProtocolParameterUpdateVersionError](err)
	return ok
}

// updateProposalDetail derives every failure of an update proposal, where
// gouroboros reports only the first. The PPUP rule reports a proposer
// outside the genesis delegation map, the first proposed protocol version,
// in genesis key order, that cannot follow the current one, and a wrong
// target epoch (Shelley/Rules/Ppup.hs, ppupTransitionNonEmpty); UTXOW
// reports the genesis delegate witnesses the proposal lacks
// (Shelley/UTxO.hs, witsVKeyNeededGenDelegs). A transaction whose is-valid
// flag is clear applies no update, so only its witnesses are checked. It
// returns err unchanged when the ledger state cannot supply the data.
func updateProposalDetail(
	err error,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	targetEpoch, updates := tx.ProtocolParameterUpdates()
	if updates == nil {
		return err
	}
	unsigned, ok := unsignedUpdateDelegates(tx, slot, ls)
	if !ok {
		return err
	}
	var details []error
	if tx.IsValid() {
		registry, ok := stateCapability[lcommon.GenesisDelegationRegistryState](ls)
		if !ok {
			return err
		}
		delegations, delegationsErr := registry.CurrentGenesisDelegations(slot)
		if delegationsErr != nil {
			return err
		}
		window, ok := stateCapability[lcommon.ClassicProtocolParameterUpdateWindowState](ls)
		if !ok {
			return err
		}
		currentEpoch, slotOfNoReturn, windowErr := window.ProtocolParameterUpdateWindow(slot)
		if windowErr != nil {
			return err
		}
		versionProvider, ok := pp.(lcommon.ProtocolParametersProtocolVersionProvider)
		if !ok {
			return err
		}
		current := versionProvider.ProtocolParametersProtocolVersion()
		genesis := make([]lcommon.Blake2b224, 0, len(delegations))
		for _, delegation := range delegations {
			genesis = append(genesis, delegation.GenesisKeyHash)
		}
		genesis = sortedHashSet(genesis)
		proposed := make([]lcommon.Blake2b224, 0, len(updates))
		for key := range updates {
			proposed = append(proposed, key)
		}
		proposed = sortedHashSet(proposed)
		for _, key := range proposed {
			if !slices.Contains(genesis, key) {
				details = append(details, &NonGenesisUpdateError{
					Proposed: proposed,
					Genesis:  genesis,
					Err:      err,
				})
				break
			}
		}
		for _, key := range proposed {
			provider, ok := updates[key].(lcommon.ProtocolParameterVersionUpdateProvider)
			if !ok {
				continue
			}
			version := provider.ProtocolParameterVersionUpdate()
			if version == nil || protocolVersionCanFollow(current, *version) {
				continue
			}
			details = append(details, lcommon.ProtocolParameterUpdateVersionError{
				CurrentMajor:  current.Major,
				CurrentMinor:  current.Minor,
				ProposedMajor: version.Major,
				ProposedMinor: version.Minor,
			})
			break
		}
		expected, forNextEpoch := currentEpoch, slot >= slotOfNoReturn
		if forNextEpoch {
			expected++
		}
		if targetEpoch != expected {
			details = append(details, lcommon.ProtocolParameterUpdateEpochError{
				Current:      currentEpoch,
				Expected:     expected,
				Proposed:     targetEpoch,
				ForNextEpoch: forNextEpoch,
			})
		}
	}
	if len(unsigned) > 0 {
		details = append(details, &MissingVKeyWitnessesError{
			KeyHashes: unsigned,
			Err:       err,
		})
	}
	if len(details) == 0 {
		return err
	}
	return errors.Join(details...)
}

// protocolVersionCanFollow is pvCanFollow (Shelley/PParams.hs): the next
// major version with minor zero, or the next minor version.
func protocolVersionCanFollow(
	current, proposed lcommon.ProtocolParametersProtocolVersion,
) bool {
	if current.Major < math.MaxUint && proposed.Major == current.Major+1 &&
		proposed.Minor == 0 {
		return true
	}
	// The minor version is 32 bits wide, so its successor wraps.
	return proposed.Major == current.Major && current.Minor <= math.MaxUint32 &&
		proposed.Minor == uint(uint32(current.Minor)+1) // #nosec G115 -- range checked
}

// unsignedUpdateDelegates returns, in ascending byte order, the delegate key
// hashes of the update proposal's genesis keys that are in the delegation
// map and have no witness. It returns false when the ledger state cannot
// resolve a delegate.
func unsignedUpdateDelegates(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
) ([]lcommon.Blake2b224, bool) {
	_, updates := tx.ProtocolParameterUpdates()
	if len(updates) == 0 {
		return nil, true
	}
	genesis, ok := stateCapability[lcommon.GenesisDelegationState](ls)
	if !ok {
		return nil, false
	}
	signed := witnessKeyHashSet(tx)
	var unsigned []lcommon.Blake2b224
	for key := range updates {
		delegate, found, err := genesis.GenesisDelegateForGenesisKey(key, slot)
		if err != nil {
			return nil, false
		}
		if _, ok := signed[delegate]; found && !ok {
			unsigned = append(unsigned, delegate)
		}
	}
	return sortedHashSet(unsigned), true
}

// witnessKeyHashSet returns the key hashes of the transaction's vkey and
// bootstrap witnesses.
func witnessKeyHashSet(tx lcommon.Transaction) map[lcommon.Blake2b224]struct{} {
	signed := map[lcommon.Blake2b224]struct{}{}
	witnesses := tx.Witnesses()
	if witnesses == nil {
		return signed
	}
	for _, vkey := range witnesses.Vkey() {
		signed[lcommon.Blake2b224Hash(vkey.Vkey)] = struct{}{}
	}
	for _, bootstrap := range witnesses.Bootstrap() {
		if hash, err := bootstrap.KeyHash(); err == nil {
			signed[hash] = struct{}{}
		}
	}
	return signed
}

// sortedHashSet returns hashes in ascending byte order without duplicates.
func sortedHashSet(hashes []lcommon.Blake2b224) []lcommon.Blake2b224 {
	sorted := slices.Clone(hashes)
	slices.SortFunc(sorted, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	return slices.Compact(sorted)
}

// preConwayNilParams reports a typed-nil protocol-parameter pointer, which
// satisfies a type assertion but cannot be read.
func preConwayNilParams(pp lcommon.ProtocolParameters) bool {
	switch p := pp.(type) {
	case nil:
		return true
	case *shelley.ShelleyProtocolParameters: // Allegra's type is an alias
		return p == nil
	case *mary.MaryProtocolParameters:
		return p == nil
	case *alonzo.AlonzoProtocolParameters:
		return p == nil
	case *babbage.BabbageProtocolParameters:
		return p == nil
	}
	return false
}

// multiAssetValueNotConservedDetail reconstructs both values of a Mary,
// Alonzo or Babbage value-conservation failure whose tokens do not balance.
// gouroboros then reports one token's quantities, or the lovelace alone
// when that is unbalanced too, so the lovelace is recomputed with the
// rule's own terms: inputs, withdrawals and stake deposit refunds consumed;
// outputs, the fee and new stake and pool deposits produced
// (Shelley/Rules/Utxo.hs, validateValueNotConservedUTxO). It returns err
// unchanged when the ledger state cannot supply a deposit.
func multiAssetValueNotConservedDetail(
	err error,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	var keyDeposit, poolDeposit uint64
	switch p := pp.(type) {
	case *mary.MaryProtocolParameters:
		keyDeposit, poolDeposit = uint64(p.KeyDeposit), uint64(p.PoolDeposit)
	case *alonzo.AlonzoProtocolParameters:
		keyDeposit, poolDeposit = uint64(p.KeyDeposit), uint64(p.PoolDeposit)
	case *babbage.BabbageProtocolParameters:
		keyDeposit, poolDeposit = uint64(p.KeyDeposit), uint64(p.PoolDeposit)
	default:
		return err
	}
	if ls == nil {
		return err
	}
	consumedCoin := new(big.Int)
	for _, input := range tx.Inputs() {
		utxo, lookupErr := ls.UtxoById(input)
		if lookupErr != nil || utxo.Output == nil {
			continue
		}
		if amount := utxo.Output.Amount(); amount != nil {
			consumedCoin.Add(consumedCoin, amount)
		}
	}
	for _, amount := range tx.Withdrawals() {
		if amount != nil {
			consumedCoin.Add(consumedCoin, amount)
		}
	}
	producedCoin := new(big.Int)
	for _, output := range tx.Outputs() {
		if output == nil {
			continue
		}
		if amount := output.Amount(); amount != nil {
			producedCoin.Add(producedCoin, amount)
		}
	}
	if fee := tx.Fee(); fee != nil {
		producedCoin.Add(producedCoin, fee)
	}
	// A credential registered earlier in the transaction refunds the
	// deposit it paid; one registered before it refunds its recorded one.
	type credentialKey struct {
		credType uint
		hash     lcommon.CredentialHash
	}
	keyOf := func(c lcommon.Credential) credentialKey {
		return credentialKey{c.CredType, c.Credential}
	}
	registered := map[credentialKey]bool{}
	deposits := map[credentialKey]uint64{}
	pools := map[lcommon.PoolKeyHash]struct{}{}
	for _, cert := range tx.Certificates() {
		switch c := cert.(type) {
		case *lcommon.StakeRegistrationCertificate:
			registered[keyOf(c.StakeCredential)] = true
			deposits[keyOf(c.StakeCredential)] = keyDeposit
			producedCoin.Add(producedCoin, new(big.Int).SetUint64(keyDeposit))
		case *lcommon.StakeDeregistrationCertificate:
			key := keyOf(c.StakeCredential)
			isRegistered, seen := registered[key]
			if !seen {
				isRegistered = ls.IsStakeCredentialRegistered(c.StakeCredential)
				if isRegistered {
					deposit, depositErr := lcommon.StakeCredentialDepositOrDefault(
						ls, c.StakeCredential, keyDeposit,
					)
					if depositErr != nil {
						return err
					}
					deposits[key] = deposit
				}
			}
			if isRegistered {
				consumedCoin.Add(
					consumedCoin,
					new(big.Int).SetUint64(deposits[key]),
				)
				registered[key] = false
			}
		case *lcommon.PoolRegistrationCertificate:
			operator := lcommon.PoolKeyHash(c.Operator)
			if _, seen := pools[operator]; seen {
				continue
			}
			pools[operator] = struct{}{}
			due, dueErr := lcommon.PoolRegistrationDepositDue(ls, slot, operator)
			if dueErr != nil {
				return err
			}
			if due {
				producedCoin.Add(producedCoin, new(big.Int).SetUint64(poolDeposit))
			}
		}
	}
	consumed, produced := transactionAssetTotals(tx, ls)
	return &ValueNotConservedError{
		Consumed: TxValue{Coin: consumedCoin, Assets: consumed.multiAsset()},
		Produced: TxValue{Coin: producedCoin, Assets: produced.multiAsset()},
		Err:      err,
	}
}
