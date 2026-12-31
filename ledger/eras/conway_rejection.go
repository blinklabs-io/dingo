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
	"math/big"
	"slices"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// TxValue is a ledger value: a lovelace amount and the multi-assets held
// beside it. Assets is nil when the value holds lovelace only.
type TxValue struct {
	Coin   *big.Int
	Assets *lcommon.MultiAsset[lcommon.MultiAssetTypeOutput]
}

// ValueNotConservedError is a value-conservation failure carrying the
// complete consumed and produced values, which cardano-node reports to
// local transaction submission clients. Err is the rule's own failure.
type ValueNotConservedError struct {
	Consumed TxValue
	Produced TxValue
	Err      error
}

func (e *ValueNotConservedError) Error() string { return e.Err.Error() }
func (e *ValueNotConservedError) Unwrap() error { return e.Err }

// OutputMinCoin pairs a transaction output with the minimum lovelace the
// protocol parameters require it to hold.
type OutputMinCoin struct {
	Output  lcommon.TransactionOutput
	MinCoin uint64
}

// OutputTooSmallError is a minimum-output failure carrying each
// offending output with its required minimum, in transaction order with the
// collateral return last. Err is the rule's own failure.
type OutputTooSmallError struct {
	Outputs []OutputMinCoin
	Err     error
}

func (e *OutputTooSmallError) Error() string { return e.Err.Error() }
func (e *OutputTooSmallError) Unwrap() error { return e.Err }

// OutsideValidityIntervalError is a validity-interval failure carrying
// the transaction's whole interval and the slot it was checked at. A nil
// bound is absent from the transaction body. Err is the rule's own failure.
type OutsideValidityIntervalError struct {
	InvalidBefore    *uint64
	InvalidHereafter *uint64
	Slot             uint64
	Err              error
}

func (e *OutsideValidityIntervalError) Error() string { return e.Err.Error() }
func (e *OutsideValidityIntervalError) Unwrap() error { return e.Err }

// MissingVKeyWitnessesError is a witness failure carrying every key
// hash the transaction needs a witness for and does not have, in ascending
// byte order. Err is the rule's own failure.
type MissingVKeyWitnessesError struct {
	KeyHashes []lcommon.Blake2b224
	Err       error
}

func (e *MissingVKeyWitnessesError) Error() string { return e.Err.Error() }
func (e *MissingVKeyWitnessesError) Unwrap() error { return e.Err }

// ScriptIntegrityHashMismatchError is a script integrity hash failure
// carrying the major protocol version it was checked under, the hash the
// transaction body supplies and the hash the ledger expects, and the script
// integrity preimage whose hash is the expected value. A nil Supplied or
// Expected is a hash that is absent on that side. Preimage is nil when no
// hash is expected, or when it cannot be rebuilt to hash to Expected. Err is
// the rule's own failure.
type ScriptIntegrityHashMismatchError struct {
	ProtocolMajor uint
	Supplied      *lcommon.Blake2b256
	Expected      *lcommon.Blake2b256
	Preimage      []byte
	Err           error
}

func (e *ScriptIntegrityHashMismatchError) Error() string { return e.Err.Error() }
func (e *ScriptIntegrityHashMismatchError) Unwrap() error { return e.Err }

// ProtocolVersionError records the protocol major version a Conway rule
// failure was judged under, for failures whose ledger encoding depends on it.
// Err is the rule's own failure.
type ProtocolVersionError struct {
	Major uint
	Err   error
}

func (e *ProtocolVersionError) Error() string { return e.Err.Error() }
func (e *ProtocolVersionError) Unwrap() error { return e.Err }

// Withdrawal is a reward account and the lovelace a transaction withdraws
// from it.
type Withdrawal struct {
	Account lcommon.Address
	Amount  uint64
}

// IncompleteWithdrawal is a withdrawal from a registered reward account that
// does not withdraw the account's whole balance.
type IncompleteWithdrawal struct {
	Account lcommon.Address
	Amount  uint64
	Balance uint64
}

// WithdrawalsError is a withdrawal failure carrying every withdrawal
// the ledger rejects: Missing ones name an account that is not registered on
// the ledger's network, Incomplete ones do not drain their account, and
// NotDelegated holds, in no particular order, the key-hash accounts whose
// credential has no DRep delegation, which the ledger rejects from protocol
// version 10 to 11. ProtocolMajor is the version the rule judged them under,
// which decides the rule that reports them. Err is the rule's own failure.
type WithdrawalsError struct {
	ProtocolMajor uint
	Missing       []Withdrawal
	Incomplete    []IncompleteWithdrawal
	NotDelegated  []lcommon.Address
	Err           error
}

func (e *WithdrawalsError) Error() string { return e.Err.Error() }
func (e *WithdrawalsError) Unwrap() error { return e.Err }

// conwayRuleFailureDetail attaches the data cardano-node reports for a rule
// failure whose gouroboros error does not carry it. It returns err unchanged
// when the failure needs nothing more or the data cannot be derived, and nil
// when the ledger raises no failure for it.
func conwayRuleFailureDetail(
	err error,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp *conway.ConwayProtocolParameters,
) error {
	if err == nil || tx == nil {
		return err
	}
	if e, ok := errors.AsType[shelley.ValueNotConservedUtxoError](err); ok {
		detail := valueNotConservedDetail(err, e, tx, ls)
		if _, built := errors.AsType[*ValueNotConservedError](detail); built {
			return detail
		}
		// The rule reports one token's quantities, so the values it
		// compares are rebuilt from the ledger's own terms.
		return multiAssetValueNotConservedDetail(err, tx, slot, ls, pp)
	}
	if e, ok := errors.AsType[shelley.OutputTooSmallUtxoError](err); ok {
		return outputTooSmallDetail(err, e, pp)
	}
	if e, ok := errors.AsType[mary.OutputTooBigUtxoError](err); ok {
		return outputTooBigDetail(err, e, pp)
	}
	if _, ok := errors.AsType[allegra.NativeScriptFailedError](err); ok {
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
		return missingVKeyWitnessesDetail(err, tx, ls)
	}
	if pp != nil && isScriptIntegrityFailure(err) {
		return scriptIntegrityDetail(
			err, tx, ls, pp.ProtocolVersion.Major, pp.CostModels,
		)
	}
	if pp != nil && isWithdrawalFailure(err) {
		return withdrawalsDetail(err, tx, ls, pp.ProtocolVersion.Major)
	}
	if pp != nil && isCertificateDepositFailure(err) {
		return &ProtocolVersionError{Major: pp.ProtocolVersion.Major, Err: err}
	}
	if _, ok := errors.AsType[lcommon.MissingCostModelError](err); ok && pp != nil {
		return noCostModelDetail(
			err, tx, ls, pp.ProtocolVersion.Major, pp.CostModels,
		)
	}
	if pp != nil && isTranslationFailure(err) {
		return translationDetail(err, tx, ls, pp)
	}
	// gouroboros joins the datum failures of one UTXOW pass into a single
	// error, so the supplemental-datum check must not return before the
	// unspendable-input check has seen the same error.
	_, supplemental := errors.AsType[lcommon.NotAllowedSupplementalDatumsError](err)
	if supplemental {
		err = supplementalDatumsDetail(err, tx, ls)
	}
	if _, ok := errors.AsType[lcommon.MissingDatumForSpendingScriptError](err); ok {
		return unspendableNoDatumHashDetail(err, tx, ls)
	}
	if supplemental {
		return err
	}
	if e, ok := errors.AsType[lcommon.MissingRedeemerForScriptError](err); ok {
		return missingRedeemerDetail(err, e, tx, ls)
	}
	if _, ok := errors.AsType[alonzo.CollateralContainsNonAdaError](err); ok {
		return collateralNonAdaDetail(err, tx, ls)
	}
	if isScriptsNotPaidFailure(err) {
		return scriptsNotPaidDetail(err, tx, ls)
	}
	if _, ok := errors.AsType[conway.WrongNetworkProposalAddressError](err); ok {
		return proposalNetworkDetail(err, tx, ls)
	}
	return err
}

// isScriptIntegrityFailure reports a gouroboros failure that the ledger
// reports as a script integrity hash mismatch: two hashes that differ, or a
// hash present on only one side.
func isScriptIntegrityFailure(err error) bool {
	if _, ok := errors.AsType[lcommon.ScriptDataHashMismatchError](err); ok {
		return true
	}
	if _, ok := errors.AsType[lcommon.MissingScriptDataHashError](err); ok {
		return true
	}
	_, ok := errors.AsType[lcommon.ExtraneousScriptDataHashError](err)
	return ok
}

// scriptIntegrityDetail pairs the hash the body supplies with the one
// checkScriptIntegrityHash (Alonzo Rules/Utxow.hs) expects. gouroboros
// decides whether a hash is needed from the redeemers and witness datums
// alone, so for a missing or unneeded hash the expected side is rebuilt here
// with the languages in use counted too, from the protocol major version and
// cost models the transaction is judged under. It returns err unchanged when
// that cannot be done, and nil when the ledger would find no mismatch.
func scriptIntegrityDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	protocolMajor uint,
	costModels map[uint][]int64,
) error {
	detail := &ScriptIntegrityHashMismatchError{
		ProtocolMajor: protocolMajor,
		Supplied:      tx.ScriptDataHash(),
		Err:           err,
	}
	preimage, ok := scriptIntegrityPreimage(tx, ls, costModels)
	if e, isMismatch := errors.AsType[lcommon.ScriptDataHashMismatchError](err); isMismatch {
		detail.Supplied = &e.Declared
		detail.Expected = &e.Computed
		if ok && preimage != nil &&
			lcommon.Blake2b256Hash(preimage) == e.Computed {
			detail.Preimage = preimage
		}
		return detail
	}
	if !ok {
		return err
	}
	if preimage != nil {
		expected := lcommon.Blake2b256Hash(preimage)
		detail.Expected = &expected
		detail.Preimage = preimage
	}
	switch {
	case detail.Supplied == nil && detail.Expected == nil:
		return nil
	case detail.Supplied != nil && detail.Expected != nil &&
		*detail.Supplied == *detail.Expected:
		return nil
	}
	return detail
}

// scriptIntegrityPreimage rebuilds the bytes the script integrity hash is
// taken over, as mkScriptIntegrity (Alonzo Tx.hs) does: the redeemers, the
// witness datums when there are any, and the language views, each as the
// hash rule encodes them. It returns nil when there are no redeemers, no
// witness datums and no languages in use, where the ledger expects no hash,
// and false when the bytes cannot be rebuilt.
func scriptIntegrityPreimage(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	costModels map[uint][]int64,
) ([]byte, bool) {
	var (
		redeemers     []byte
		redeemerCount int
		datums        []byte
		datumCount    int
		// The encoding of no redeemers: Conway's map form, or the array
		// earlier eras use.
		noRedeemers = []byte{0x80}
	)
	switch t := tx.(type) {
	case *conway.ConwayTransaction:
		redeemers = t.WitnessSet.WsRedeemers.Cbor()
		redeemerCount = t.WitnessSet.WsRedeemers.Len()
		datums = t.WitnessSet.WsPlutusData.Cbor()
		datumCount = len(t.WitnessSet.WsPlutusData.Items())
		noRedeemers = []byte{0xa0}
	case *babbage.BabbageTransaction:
		redeemers = t.WitnessSet.WsRedeemers.Cbor()
		redeemerCount = len(t.WitnessSet.WsRedeemers.Redeemers)
		datums = t.WitnessSet.WsPlutusData.Cbor()
		datumCount = len(t.WitnessSet.WsPlutusData.Items)
	case *alonzo.AlonzoTransaction:
		redeemers = t.WitnessSet.WsRedeemers.Cbor()
		redeemerCount = len(t.WitnessSet.WsRedeemers.Redeemers)
		datums = t.WitnessSet.WsPlutusData.Cbor()
		datumCount = len(t.WitnessSet.WsPlutusData.Items)
	default:
		return nil, false
	}
	if len(redeemers) == 0 {
		if redeemerCount != 0 {
			return nil, false
		}
		redeemers = noRedeemers
	}
	if datumCount == 0 {
		datums = nil
	} else if len(datums) == 0 {
		return nil, false
	}
	view, err := script.NewTxScriptView(tx, ls)
	if err != nil {
		return nil, false
	}
	languages := view.UsedPlutusVersions()
	if redeemerCount == 0 && datums == nil && len(languages) == 0 {
		return nil, true
	}
	langViews, err := lcommon.EncodeLangViews(languages, costModels)
	if err != nil {
		return nil, false
	}
	return slices.Concat(redeemers, datums, langViews), true
}

func isWithdrawalFailure(err error) bool {
	if _, ok := errors.AsType[shelley.WithdrawalFromUnregisteredRewardAccountError](err); ok {
		return true
	}
	if _, ok := errors.AsType[conway.WithdrawalNotDelegatedToDRepError](err); ok {
		return true
	}
	_, ok := errors.AsType[shelley.IncorrectWithdrawalAmountError](err)
	return ok
}

// errOtherNetworkWithdrawals stands for the withdrawal rule's failure when
// only the network rule rejects a withdrawal.
var errOtherNetworkWithdrawals = errors.New(
	"conway withdrawal validation: withdrawal from an account on another network",
)

// otherNetworkWithdrawalsFailure reports the missing accounts the ledger
// finds when the network rule rejects a withdrawal but the withdrawal rule,
// which matches accounts by credential, raises nothing it can classify:
// withdrawalsThatDoNotDrainAccounts (Cardano/Ledger/State/Account.hs) still
// counts the account on another network as missing. Like the withdrawal
// rule, it judges only a transaction whose scripts are expected to pass.
func otherNetworkWithdrawalsFailure(
	failures []rankedRuleFailure,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp *conway.ConwayProtocolParameters,
) (rankedRuleFailure, bool) {
	if pp == nil || !tx.IsValid() {
		return rankedRuleFailure{}, false
	}
	wrongNetwork := false
	for _, failure := range failures {
		if isWithdrawalFailure(failure.err) {
			return rankedRuleFailure{}, false
		}
		if _, ok := errors.AsType[shelley.WrongNetworkWithdrawalError](failure.err); ok {
			wrongNetwork = true
		}
	}
	if !wrongNetwork {
		return rankedRuleFailure{}, false
	}
	detail, ok := errors.AsType[*WithdrawalsError](withdrawalsDetail(
		errOtherNetworkWithdrawals, tx, ls, pp.ProtocolVersion.Major,
	))
	if !ok {
		return rankedRuleFailure{}, false
	}
	return rankedRuleFailure{
		rank: conwayRuleIdRank(lcommon.UtxoValidationRuleWithdrawals),
		err:  detail,
	}, true
}

// withdrawalsDetail collects every withdrawal the ledger rejects, where the
// rule stops at the first. As withdrawalsThatDoNotDrainAccounts
// (Cardano/Ledger/State/Account.hs) does, an account address on another
// network is missing even when its credential is registered.
func withdrawalsDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	protocolMajor uint,
) error {
	if ls == nil {
		return err
	}
	detail := &WithdrawalsError{ProtocolMajor: protocolMajor, Err: err}
	for addr, amount := range tx.Withdrawals() {
		if addr == nil || amount == nil || !amount.IsUint64() {
			return err
		}
		withdrawal := Withdrawal{Account: *addr, Amount: amount.Uint64()}
		if addr.NetworkId() != ls.NetworkId() {
			detail.Missing = append(detail.Missing, withdrawal)
			continue
		}
		cred, credErr := addr.RewardAccountCredential()
		if credErr != nil {
			return err
		}
		balance, balanceErr := ls.RewardAccountBalance(cred)
		if balanceErr != nil {
			return err
		}
		switch {
		case balance == nil:
			detail.Missing = append(detail.Missing, withdrawal)
		case *balance != withdrawal.Amount:
			detail.Incomplete = append(detail.Incomplete, IncompleteWithdrawal{
				Account: withdrawal.Account,
				Amount:  withdrawal.Amount,
				Balance: *balance,
			})
		}
	}
	detail.NotDelegated = undelegatedWithdrawals(tx, ls, protocolMajor)
	if len(detail.Missing) == 0 && len(detail.Incomplete) == 0 &&
		len(detail.NotDelegated) == 0 {
		return err
	}
	return detail
}

// undelegatedWithdrawals returns the key-hash withdrawal accounts whose
// credential has no DRep delegation, which validateWithdrawalsDelegated
// (Conway/Rules/Ledger.hs) rejects whether or not the withdrawal itself is
// valid; the gouroboros rule checks them only once the withdrawals pass. An
// unregistered credential has no delegation. The check matches the account
// by credential alone, so it ignores the address's network. It returns none
// when the ledger state cannot answer the delegation query.
func undelegatedWithdrawals(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	protocolMajor uint,
) []lcommon.Address {
	if protocolMajor < lcommon.ProtocolVersionPlomin ||
		protocolMajor >= lcommon.ProtocolVersionDijkstra {
		return nil
	}
	var (
		state lcommon.DRepDelegationState
		ret   []lcommon.Address
	)
	for addr := range tx.Withdrawals() {
		cred, ok := addr.StakeCredential()
		if !ok || cred.CredType != lcommon.CredentialTypeAddrKeyHash {
			continue
		}
		if state == nil {
			if state, ok = lcommon.DRepDelegationStateFor(ls); !ok {
				return nil
			}
		}
		delegation, err := state.DRepDelegation(cred)
		if err != nil {
			return nil
		}
		if delegation == nil {
			ret = append(ret, *addr)
		}
	}
	return ret
}

// isCertificateDepositFailure reports a wrong certificate deposit or refund.
// From protocol version 11 the DELEG rule reports the supplied and expected
// amounts; before it, the supplied amount alone.
func isCertificateDepositFailure(err error) bool {
	if _, ok := errors.AsType[conway.CertificateDepositIncorrectError](err); ok {
		return true
	}
	_, ok := errors.AsType[conway.CertificateRefundIncorrectError](err)
	return ok
}

// valueNotConservedDetail rebuilds the consumed and produced values as the
// ledger defines them: consumed holds the spent inputs plus minted tokens,
// produced holds the outputs plus burned tokens. The rule checks lovelace
// before tokens, so when every token balances its error carries the lovelace
// sides; otherwise it may carry one token's quantities, and the lovelace
// sides are unknown.
func valueNotConservedDetail(
	err error,
	e shelley.ValueNotConservedUtxoError,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	if e.Consumed == nil || e.Produced == nil || ls == nil {
		return err
	}
	consumed, produced := transactionAssetTotals(tx, ls)
	if !consumed.equal(produced) {
		return err
	}
	return &ValueNotConservedError{
		Consumed: TxValue{
			Coin:   new(big.Int).Set(e.Consumed),
			Assets: consumed.multiAsset(),
		},
		Produced: TxValue{
			Coin:   new(big.Int).Set(e.Produced),
			Assets: produced.multiAsset(),
		},
		Err: err,
	}
}

// transactionAssetTotals returns the multi-assets a transaction consumes,
// from its inputs and the positive mint, and produces, in its outputs and
// the burn (Mary/UTxO.hs, getConsumedMaryValue and getProducedMaryValue).
// An input the ledger state cannot resolve adds nothing.
func transactionAssetTotals(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) (assetTotals, assetTotals) {
	consumed := newAssetTotals()
	produced := newAssetTotals()
	for _, input := range tx.Inputs() {
		utxo, lookupErr := ls.UtxoById(input)
		if lookupErr != nil || utxo.Output == nil {
			continue
		}
		consumed.add(utxo.Output.Assets())
	}
	for _, output := range tx.Outputs() {
		if output != nil {
			produced.add(output.Assets())
		}
	}
	if mint := tx.AssetMint(); mint != nil {
		mint.RangeUnordered(func(
			policy lcommon.Blake2b224,
			name []byte,
			amount lcommon.MultiAssetTypeMint,
		) bool {
			if amount == nil {
				return true
			}
			if amount.Sign() > 0 {
				consumed.addOne(policy, name, amount)
			} else {
				produced.addOne(policy, name, new(big.Int).Neg(amount))
			}
			return true
		})
	}
	return consumed, produced
}

type assetTotals map[lcommon.Blake2b224]map[string]*big.Int

func newAssetTotals() assetTotals {
	return assetTotals{}
}

func (a assetTotals) add(
	assets *lcommon.MultiAsset[lcommon.MultiAssetTypeOutput],
) {
	if assets == nil {
		return
	}
	assets.RangeUnordered(func(
		policy lcommon.Blake2b224,
		name []byte,
		amount lcommon.MultiAssetTypeOutput,
	) bool {
		if amount != nil {
			a.addOne(policy, name, amount)
		}
		return true
	})
}

func (a assetTotals) addOne(
	policy lcommon.Blake2b224,
	name []byte,
	amount *big.Int,
) {
	if amount.Sign() == 0 {
		return
	}
	names, ok := a[policy]
	if !ok {
		names = map[string]*big.Int{}
		a[policy] = names
	}
	total, ok := names[string(name)]
	if !ok {
		total = new(big.Int)
		names[string(name)] = total
	}
	total.Add(total, amount)
}

func (a assetTotals) equal(other assetTotals) bool {
	contains := func(left, right assetTotals) bool {
		for policy, names := range left {
			for name, amount := range names {
				otherAmount, ok := right[policy][name]
				if !ok || amount.Cmp(otherAmount) != 0 {
					return false
				}
			}
		}
		return true
	}
	return contains(a, other) && contains(other, a)
}

func (a assetTotals) multiAsset() *lcommon.MultiAsset[lcommon.MultiAssetTypeOutput] {
	if len(a) == 0 {
		return nil
	}
	data := make(
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput,
		len(a),
	)
	for policy, names := range a {
		inner := make(
			map[cbor.ByteString]lcommon.MultiAssetTypeOutput,
			len(names),
		)
		for name, amount := range names {
			inner[cbor.NewByteString([]byte(name))] = amount
		}
		data[policy] = inner
	}
	assets := lcommon.NewMultiAsset(data)
	return &assets
}

func outputTooSmallDetail(
	err error,
	e shelley.OutputTooSmallUtxoError,
	pp *conway.ConwayProtocolParameters,
) error {
	if pp == nil || len(e.Outputs) == 0 {
		return err
	}
	outputs := make([]OutputMinCoin, 0, len(e.Outputs))
	for _, output := range e.Outputs {
		if output == nil {
			return err
		}
		minCoin, minErr := conway.MinCoinTxOut(output, pp)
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

func validityIntervalDetail(
	err error,
	tx lcommon.Transaction,
	slot uint64,
) error {
	detail := &OutsideValidityIntervalError{Slot: slot, Err: err}
	if lower, ok := lcommon.TransactionValidityIntervalLowerBound(tx); ok {
		detail.InvalidBefore = &lower
	}
	if upper, ok := lcommon.TransactionValidityIntervalUpperBound(tx); ok {
		detail.InvalidHereafter = &upper
	}
	return detail
}

// missingVKeyWitnessMessages are the gouroboros validation messages for a
// key-locked input or collateral input without a matching witness; these
// failures have no dedicated error type.
var missingVKeyWitnessMessages = []string{
	"missing vkey witness for input",
	"missing bootstrap witness for Byron input",
	"missing vkey witness for collateral input",
	"missing bootstrap witness for Byron collateral input",
}

func isMissingVKeyWitnessFailure(err error) bool {
	if _, ok := errors.AsType[lcommon.MissingVKeyWitnessesError](err); ok {
		return true
	}
	if _, ok := errors.AsType[lcommon.MissingRequiredVKeyWitnessForSignerError](err); ok {
		return true
	}
	validationErr, ok := errors.AsType[*lcommon.ValidationError](err)
	return ok && validationErr != nil &&
		slices.Contains(missingVKeyWitnessMessages, validationErr.Message)
}

// missingVKeyWitnessesDetail computes the ledger's set of missing witnesses:
// every key hash getConwayWitsVKeyNeeded requires (spent and collateral
// inputs, withdrawals, certificate authors, pool owners, required signers
// and voters) less the key hashes the vkey and bootstrap witnesses provide.
func missingVKeyWitnessesDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	needed := map[lcommon.Blake2b224]struct{}{}
	need := func(hash lcommon.Blake2b224) { needed[hash] = struct{}{} }
	needCredential := func(credential lcommon.Credential) {
		if credential.CredType == lcommon.CredentialTypeAddrKeyHash {
			need(credential.Credential)
		}
	}
	if ls != nil {
		inputs := append(slices.Clone(tx.Inputs()), tx.Collateral()...)
		for _, input := range inputs {
			utxo, lookupErr := ls.UtxoById(input)
			if lookupErr != nil || utxo.Output == nil {
				continue
			}
			addr := utxo.Output.Address()
			if payload, ok := addr.PayloadPayload().(lcommon.AddressPayloadKeyHash); ok {
				need(payload.Hash)
			}
		}
	}
	for addr := range tx.Withdrawals() {
		if addr == nil {
			continue
		}
		credential, credErr := addr.RewardAccountCredential()
		if credErr != nil {
			return err
		}
		needCredential(credential)
	}
	for _, cert := range tx.Certificates() {
		if !certificateWitnesses(cert, need, needCredential) {
			return err
		}
	}
	for _, signer := range tx.RequiredSigners() {
		need(signer)
	}
	for voter := range tx.VotingProcedures() {
		if voter == nil {
			continue
		}
		switch voter.Type {
		case lcommon.VoterTypeConstitutionalCommitteeHotKeyHash,
			lcommon.VoterTypeDRepKeyHash,
			lcommon.VoterTypeStakingPoolKeyHash:
			need(lcommon.NewBlake2b224(voter.Hash[:]))
		}
	}
	if witnesses := tx.Witnesses(); witnesses != nil {
		for _, vkey := range witnesses.Vkey() {
			delete(needed, lcommon.Blake2b224Hash(vkey.Vkey))
		}
		for _, bootstrap := range witnesses.Bootstrap() {
			if hash, hashErr := bootstrap.KeyHash(); hashErr == nil {
				delete(needed, hash)
			}
		}
	}
	if len(needed) == 0 {
		return err
	}
	keyHashes := make([]lcommon.Blake2b224, 0, len(needed))
	for hash := range needed {
		keyHashes = append(keyHashes, hash)
	}
	slices.SortFunc(keyHashes, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	return &MissingVKeyWitnessesError{KeyHashes: keyHashes, Err: err}
}

// certificateWitnesses adds the key hashes a certificate needs witnesses
// for, following getVKeyWitnessConwayTxCert and the pool-owner rule of
// getShelleyWitsVKeyNeededNoGov. A deposit-free stake registration needs no
// witness. It reports false for a certificate it cannot classify.
func certificateWitnesses(
	cert lcommon.Certificate,
	need func(lcommon.Blake2b224),
	needCredential func(lcommon.Credential),
) bool {
	switch c := cert.(type) {
	case *lcommon.StakeRegistrationCertificate:
		return c != nil
	case *lcommon.RegistrationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.StakeDeregistrationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.DeregistrationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.StakeDelegationCertificate:
		if c == nil || c.StakeCredential == nil {
			return false
		}
		needCredential(*c.StakeCredential)
	case *lcommon.VoteDelegationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.StakeVoteDelegationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.StakeRegistrationDelegationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.VoteRegistrationDelegationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.StakeVoteRegistrationDelegationCertificate:
		if c == nil {
			return false
		}
		needCredential(c.StakeCredential)
	case *lcommon.AuthCommitteeHotCertificate:
		if c == nil {
			return false
		}
		needCredential(c.ColdCredential)
	case *lcommon.ResignCommitteeColdCertificate:
		if c == nil {
			return false
		}
		needCredential(c.ColdCredential)
	case *lcommon.RegistrationDrepCertificate:
		if c == nil {
			return false
		}
		needCredential(c.DrepCredential)
	case *lcommon.DeregistrationDrepCertificate:
		if c == nil {
			return false
		}
		needCredential(c.DrepCredential)
	case *lcommon.UpdateDrepCertificate:
		if c == nil {
			return false
		}
		needCredential(c.DrepCredential)
	case *lcommon.PoolRegistrationCertificate:
		if c == nil {
			return false
		}
		need(lcommon.Blake2b224(c.Operator))
		for _, owner := range c.PoolOwners {
			need(lcommon.Blake2b224(owner))
		}
	case *lcommon.PoolRetirementCertificate:
		if c == nil {
			return false
		}
		need(lcommon.Blake2b224(c.PoolKeyHash))
	case *lcommon.GenesisKeyDelegationCertificate:
		// Shelley through Babbage: the genesis key signs its delegation;
		// a MIR certificate needs no key witness (Shelley/TxCert.hs,
		// getVKeyWitnessShelleyTxCert).
		if c == nil || len(c.GenesisHash) != lcommon.Blake2b224Size {
			return false
		}
		need(lcommon.NewBlake2b224(c.GenesisHash))
	case *lcommon.MoveInstantaneousRewardsCertificate:
		return c != nil
	default:
		return false
	}
	return true
}
