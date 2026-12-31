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
	"crypto/ed25519"
	"errors"
	"slices"

	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
)

// OutputValueSize pairs a transaction output with the serialized size of
// its value.
type OutputValueSize struct {
	Output lcommon.TransactionOutput
	Size   uint64
}

// OutputTooBigError is a maximum-value-size failure carrying each
// offending output with its value's serialized size, and the size limit. The
// outputs are in the order cardano-node reports them: the reverse of
// transaction order, so a collateral return comes first. Err is the rule's
// own failure.
type OutputTooBigError struct {
	Outputs      []OutputValueSize
	MaxValueSize uint64
	Err          error
}

func (e *OutputTooBigError) Error() string { return e.Err.Error() }
func (e *OutputTooBigError) Unwrap() error { return e.Err }

// NativeScriptsFailedError is a native-script failure carrying the
// hash of every needed native script that does not validate, in ascending
// byte order. Err is the rule's own failure, which names only the first.
type NativeScriptsFailedError struct {
	ScriptHashes []lcommon.ScriptHash
	Err          error
}

func (e *NativeScriptsFailedError) Error() string { return e.Err.Error() }
func (e *NativeScriptsFailedError) Unwrap() error { return e.Err }

// InvalidWitnessesError is a witness failure carrying the public key
// of every vkey witness, then of every bootstrap witness, whose signature
// does not verify, each group ordered by key hash. Err is the rule's own
// failure, which stops at the first.
type InvalidWitnessesError struct {
	VKeys [][]byte
	Err   error
}

func (e *InvalidWitnessesError) Error() string { return e.Err.Error() }
func (e *InvalidWitnessesError) Unwrap() error { return e.Err }

// outputTooBigDetail sizes each offending output's value as
// validateOutputTooBigUTxO (Alonzo/Rules/Utxo.hs) does. That rule folds the
// outputs onto the front of a list, so it reports them last first.
func outputTooBigDetail(
	err error,
	e mary.OutputTooBigUtxoError,
	pp *conway.ConwayProtocolParameters,
) error {
	if pp == nil || len(e.Outputs) == 0 {
		return err
	}
	outputs := make([]OutputValueSize, 0, len(e.Outputs))
	for _, output := range slices.Backward(e.Outputs) {
		babbageOutput, ok := output.(*babbage.BabbageTransactionOutput)
		if !ok || babbageOutput == nil {
			return err
		}
		size, sizeErr := babbageOutput.OutputAmount.LedgerSerializedSize()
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
		MaxValueSize: uint64(pp.MaxValueSize),
		Err:          err,
	}
}

// nativeScriptsFailedDetail evaluates every native script the rule does and
// collects each that fails, as validateFailedBabbageScripts
// (Babbage/Rules/Utxow.hs) reports them.
func nativeScriptsFailedDetail(
	err error,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
) error {
	if ls == nil {
		return err
	}
	view, viewErr := script.NewTxScriptViewSkippingUnresolved(tx, ls)
	if viewErr != nil {
		return err
	}
	env := script.NewNativeScriptEnv(tx, slot)
	var hashes []lcommon.ScriptHash
	for _, nativeScript := range script.NativeScriptsToEvaluate(tx, view) {
		if !nativeScript.EvaluateWithBounds(
			env.Slot,
			env.ValidityStart,
			env.ValidityEnd,
			env.ValidityStartPresent,
			env.ValidityEndPresent,
			env.KeyHashes,
		) {
			hashes = append(hashes, nativeScript.Hash())
		}
	}
	if len(hashes) == 0 {
		return err
	}
	slices.SortFunc(hashes, func(a, b lcommon.ScriptHash) int {
		return bytes.Compare(a[:], b[:])
	})
	return &NativeScriptsFailedError{ScriptHashes: hashes, Err: err}
}

// invalidSignatureMessages are the gouroboros validation messages for a
// vkey or bootstrap witness whose signature does not verify; these failures
// have no dedicated error type.
var invalidSignatureMessages = []string{
	"invalid vkey signature",
	"invalid bootstrap signature",
}

func isInvalidSignatureFailure(err error) bool {
	validationErr, ok := errors.AsType[*lcommon.ValidationError](err)
	return ok && validationErr != nil &&
		slices.Contains(invalidSignatureMessages, validationErr.Message)
}

// skippedMissingWitnesses returns the missing input witness failure that the
// signature rule did not report. gouroboros checks that every key-locked
// input has a witness in the same rule as the signatures, after them, so a
// bad signature hides a missing witness. The ledger checks the two
// separately (validateVerifiedWits and validateNeededWitnesses) and reports
// both. It returns nil unless failures holds an invalid signature and no
// missing witness.
func skippedMissingWitnesses(
	failures []error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	if tx == nil || ls == nil ||
		!slices.ContainsFunc(failures, isInvalidSignatureFailure) ||
		slices.ContainsFunc(failures, isMissingVKeyWitnessFailure) {
		return nil
	}
	return lcommon.ValidateInputVKeyWitnesses(tx, ls)
}

// withSkippedMissingWitnesses adds the missing input witness failure the
// signature rule did not report to a pre-Conway rejection, and lists every
// missing witness failure after the invalid signature. Before Conway,
// cardano-node lists InvalidWitnessesUTXOW ahead of MissingVKeyWitnessesUTXOW,
// the order the UTXOW rule runs validateVerifiedWits and
// validateNeededWitnesses, whichever witness is missing; Conway reports them
// the other way round. gouroboros checks required signers in a rule that runs
// before the signature rule, so their failure would otherwise come first.
func withSkippedMissingWitnesses(
	errs []error,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) []error {
	at := slices.IndexFunc(errs, isInvalidSignatureFailure)
	if at < 0 {
		return errs
	}
	ret := make([]error, 0, len(errs)+1)
	var missing []error
	for i, err := range errs {
		if i < at && isMissingVKeyWitnessFailure(err) {
			missing = append(missing, err)
			continue
		}
		ret = append(ret, err)
		if i != at {
			continue
		}
		ret = append(ret, missing...)
		if skipped := skippedMissingWitnesses(errs, tx, ls); skipped != nil {
			ret = append(
				ret, preConwayRuleFailureDetail(skipped, tx, slot, ls, pp),
			)
		}
	}
	return ret
}

type witnessKey struct {
	hash lcommon.Blake2b224
	vkey []byte
}

// invalidWitnessesDetail verifies every witness signature, as
// validateVerifiedWits (Shelley/Rules/Utxow.hs) does: the failing vkey
// witnesses in the witness set's order, which compares key hashes, then the
// failing bootstrap witnesses in theirs. A witness whose key or signature has
// the wrong size cannot be decoded by the node, so it keeps the rule's text.
func invalidWitnessesDetail(err error, tx lcommon.Transaction) error {
	witnesses := tx.Witnesses()
	if witnesses == nil {
		return err
	}
	hash := tx.Hash()
	if wire, ok := tx.(interface{ WireId() lcommon.Blake2b256 }); ok {
		hash = wire.WireId()
	}
	fails := func(vkey, signature []byte) (bool, bool) {
		if len(vkey) != ed25519.PublicKeySize ||
			len(signature) != ed25519.SignatureSize {
			return false, false
		}
		return lcommon.VerifyVKeySignature(vkey, signature, hash[:]) != nil, true
	}
	var vkeys, bootstraps []witnessKey
	for _, witness := range witnesses.Vkey() {
		failed, ok := fails(witness.Vkey, witness.Signature)
		if !ok {
			return err
		}
		if failed {
			vkeys = append(vkeys, witnessKey{
				hash: lcommon.Blake2b224Hash(witness.Vkey),
				vkey: witness.Vkey,
			})
		}
	}
	for _, witness := range witnesses.Bootstrap() {
		failed, ok := fails(witness.PublicKey, witness.Signature)
		if !ok {
			return err
		}
		if !failed {
			continue
		}
		keyHash, hashErr := witness.KeyHash()
		if hashErr != nil {
			return err
		}
		bootstraps = append(
			bootstraps,
			witnessKey{hash: keyHash, vkey: witness.PublicKey},
		)
	}
	if len(vkeys) == 0 && len(bootstraps) == 0 {
		return err
	}
	byHash := func(a, b witnessKey) int { return bytes.Compare(a.hash[:], b.hash[:]) }
	slices.SortStableFunc(vkeys, byHash)
	slices.SortStableFunc(bootstraps, byHash)
	ret := make([][]byte, 0, len(vkeys)+len(bootstraps))
	for _, key := range slices.Concat(vkeys, bootstraps) {
		ret = append(ret, key.vkey)
	}
	return &InvalidWitnessesError{VKeys: ret, Err: err}
}
