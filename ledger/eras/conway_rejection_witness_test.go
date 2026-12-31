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
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// validateOutputTooBigUTxO (Alonzo/Rules/Utxo.hs) folds the offending
// outputs onto the front of a list, so the node reports the last one first,
// each with its value's serialized size and the limit.
func TestConwayRuleFailureDetail_OutputTooBig(t *testing.T) {
	t.Parallel()
	owner := rejectionTestHash28(0x44)
	// Serialized values: 1_000_000 is 5 bytes, 5_000_000_000 is 9 bytes.
	first := rejectionTestOutput(t, owner, 1_000_000, nil)
	second := rejectionTestOutput(t, owner, 5_000_000_000, nil)
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{},
		2: uint64(200_000),
	})
	pp := &conway.ConwayProtocolParameters{MaxValueSize: 4}
	cause := mary.OutputTooBigUtxoError{
		Outputs: []lcommon.TransactionOutput{first, second},
	}

	detail := conwayRuleFailureDetail(cause, tx, 0, newMockLedgerState(), pp)

	var tooBig *OutputTooBigError
	require.ErrorAs(t, detail, &tooBig)
	var rule mary.OutputTooBigUtxoError
	require.ErrorAs(t, detail, &rule)
	assert.Equal(t, uint64(4), tooBig.MaxValueSize)
	assert.Equal(t, []OutputValueSize{
		{Output: second, Size: 9},
		{Output: first, Size: 5},
	}, tooBig.Outputs)
}

// validateFailedBabbageScripts (Babbage/Rules/Utxow.hs) reports the hash of
// every needed native script that does not validate; the rule stops at the
// first.
func TestConwayRuleFailureDetail_NativeScriptsFailed(t *testing.T) {
	t.Parallel()
	failingA := []any{0, rejectionTestHash28(0x01).Bytes()}
	failingB := []any{0, rejectionTestHash28(0x02).Bytes()}
	passing := []any{1, []any{}}
	scripts := []any{failingA, failingB, passing}
	hashes := make([]lcommon.ScriptHash, 0, len(scripts))
	for _, nativeScript := range scripts {
		raw, err := cbor.Encode(nativeScript)
		require.NoError(t, err)
		var decoded lcommon.NativeScript
		require.NoError(t, decoded.UnmarshalCBOR(raw))
		hashes = append(hashes, decoded.Hash())
	}
	mint := map[cbor.ByteString]map[cbor.ByteString]int64{}
	for _, hash := range hashes {
		mint[cbor.NewByteString(hash.Bytes())] = map[cbor.ByteString]int64{
			cbor.NewByteString([]byte("tok")): 1,
		}
	}
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(rejectionTestInput(0x01)),
			1: []any{},
			2: uint64(200_000),
			9: mint,
		},
		map[uint]any{
			0: []any{[]any{
				bytes.Repeat([]byte{0x55}, 32),
				bytes.Repeat([]byte{0x99}, 64),
			}},
			1: scripts,
		},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	ls := newMockLedgerState()
	ls.addUtxo(
		rejectionTestInput(0x01),
		rejectionTestOutput(t, rejectionTestHash28(0x44), 10_000_000, nil),
	)
	cause := allegra.NativeScriptFailedError{ScriptHash: hashes[1]}

	detail := conwayRuleFailureDetail(
		cause, tx, 0, ls, &conway.ConwayProtocolParameters{},
	)

	var failed *NativeScriptsFailedError
	require.ErrorAs(t, detail, &failed)
	require.ErrorIs(t, detail, cause)
	expected := []lcommon.ScriptHash{hashes[0], hashes[1]}
	slices.SortFunc(expected, func(a, b lcommon.ScriptHash) int {
		return bytes.Compare(a[:], b[:])
	})
	assert.Equal(t, expected, failed.ScriptHashes)
}

// witnessTestKey returns a deterministic ed25519 key pair.
func witnessTestKey(seed byte) (ed25519.PublicKey, ed25519.PrivateKey) {
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	return key.Public().(ed25519.PublicKey), key
}

// witnessTestTx decodes a Conway transaction whose vkey witnesses are signed
// by sign, which receives the transaction body hash and the witness index.
func witnessTestTx(
	t *testing.T,
	body map[uint]any,
	auxData any,
	vkeys []ed25519.PublicKey,
	sign func(hash []byte, index int) []byte,
) *conway.ConwayTransaction {
	t.Helper()
	encode := func(signatures [][]byte) *conway.ConwayTransaction {
		witnesses := make([]any, 0, len(vkeys))
		for i, vkey := range vkeys {
			witnesses = append(witnesses, []any{[]byte(vkey), signatures[i]})
		}
		raw, err := cbor.Encode([]any{
			body, map[uint]any{0: witnesses}, true, auxData,
		})
		require.NoError(t, err)
		tx, err := conway.NewConwayTransactionFromCbor(raw)
		require.NoError(t, err)
		return tx
	}
	placeholder := make([][]byte, len(vkeys))
	for i := range placeholder {
		placeholder[i] = bytes.Repeat([]byte{0x99}, ed25519.SignatureSize)
	}
	hash := encode(placeholder).Hash()
	signatures := make([][]byte, len(vkeys))
	for i := range signatures {
		signatures[i] = sign(hash.Bytes(), i)
	}
	return encode(signatures)
}

// validateVerifiedWits (Shelley/Rules/Utxow.hs) reports every vkey whose
// signature fails, in the witness set's order (by key hash); the rule stops
// at the first.
func TestConwayRuleFailureDetail_InvalidWitnesses(t *testing.T) {
	t.Parallel()
	vkeys := make([]ed25519.PublicKey, 0, 3)
	keys := make([]ed25519.PrivateKey, 0, 3)
	for _, seed := range []byte{0x01, 0x02, 0x03} {
		vkey, key := witnessTestKey(seed)
		vkeys = append(vkeys, vkey)
		keys = append(keys, key)
	}
	// The witness at index 1 signs correctly; the others sign other bytes.
	tx := witnessTestTx(t, map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{},
		2: uint64(200_000),
	}, nil, vkeys, func(hash []byte, index int) []byte {
		if index == 1 {
			return ed25519.Sign(keys[index], hash)
		}
		return ed25519.Sign(keys[index], []byte("not the body"))
	})
	cause := lcommon.NewValidationError(
		lcommon.ValidationErrorTypeTransaction,
		"invalid vkey signature",
		nil,
		errors.New("signature verification failed"),
	)

	detail := conwayRuleFailureDetail(
		cause, tx, 0, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)

	var invalid *InvalidWitnessesError
	require.ErrorAs(t, detail, &invalid)
	require.ErrorIs(t, detail, cause)
	expected := [][]byte{vkeys[0], vkeys[2]}
	slices.SortFunc(expected, func(a, b []byte) int {
		hashA := lcommon.Blake2b224Hash(a)
		hashB := lcommon.Blake2b224Hash(b)
		return bytes.Compare(hashA[:], hashB[:])
	})
	assert.Equal(t, expected, invalid.VKeys)
}

// cardano-node lists InvalidWitnessesUTXOW after the metadata failures:
// a transaction with a bad signature and a conflicting metadata hash is
// rejected with ConflictingMetadataHash first.
func TestValidateTxConwayReportsInvalidWitnessesAfterMetadata(t *testing.T) {
	t.Parallel()
	vkey, key := witnessTestKey(0x01)
	tx := witnessTestTx(t, map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{},
		2: uint64(200_000),
		7: bytes.Repeat([]byte{0x11}, 32),
	}, map[uint]any{1: "metadata"}, []ed25519.PublicKey{vkey},
		func([]byte, int) []byte {
			return ed25519.Sign(key, []byte("not the body"))
		},
	)

	err := ValidateTxConway(
		tx, 0, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)

	joined, ok := err.(interface{ Unwrap() []error })
	require.True(t, ok, "validation error is not joined: %v", err)
	metadataAt, signatureAt := -1, -1
	for i, failure := range joined.Unwrap() {
		if _, ok := errors.AsType[lcommon.ConflictingMetadataHashError](failure); ok {
			metadataAt = i
		}
		if _, ok := errors.AsType[*InvalidWitnessesError](failure); ok {
			signatureAt = i
		}
	}
	require.GreaterOrEqual(t, metadataAt, 0, "no metadata failure in %v", err)
	require.GreaterOrEqual(t, signatureAt, 0, "no signature failure in %v", err)
	assert.Less(t, metadataAt, signatureAt)
}

// validateVerifiedWits lists the failing vkey witnesses before the failing
// bootstrap witnesses, each group in its own set order, so a bootstrap key
// whose hash sorts first still follows every vkey.
func TestConwayRuleFailureDetail_InvalidWitnessesVKeysBeforeBootstrap(
	t *testing.T,
) {
	t.Parallel()
	vkey, key := witnessTestKey(0x01)
	vkeyHash := lcommon.Blake2b224Hash(vkey)
	chainCode := bytes.Repeat([]byte{0x33}, 32)
	attributes := []byte{0xa0}
	var bootstrap ed25519.PublicKey
	var bootstrapKey ed25519.PrivateKey
	for seed := byte(0x10); seed < 0xff; seed++ {
		candidate, candidateKey := witnessTestKey(seed)
		hash, err := lcommon.BootstrapWitness{
			PublicKey:  candidate,
			ChainCode:  chainCode,
			Attributes: attributes,
		}.KeyHash()
		require.NoError(t, err)
		if bytes.Compare(hash[:], vkeyHash[:]) < 0 {
			bootstrap, bootstrapKey = candidate, candidateKey
			break
		}
	}
	require.NotNil(t, bootstrap, "no bootstrap key hash sorts first")
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(rejectionTestInput(0x01)),
			1: []any{},
			2: uint64(200_000),
		},
		map[uint]any{
			0: []any{[]any{
				[]byte(vkey),
				ed25519.Sign(key, []byte("not the body")),
			}},
			2: []any{[]any{
				[]byte(bootstrap),
				ed25519.Sign(bootstrapKey, []byte("not the body")),
				chainCode,
				attributes,
			}},
		},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	cause := lcommon.NewValidationError(
		lcommon.ValidationErrorTypeTransaction,
		"invalid vkey signature",
		nil,
		errors.New("signature verification failed"),
	)

	detail := conwayRuleFailureDetail(
		cause, tx, 0, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)

	var invalid *InvalidWitnessesError
	require.ErrorAs(t, detail, &invalid)
	assert.Equal(
		t, [][]byte{[]byte(vkey), []byte(bootstrap)}, invalid.VKeys,
	)
}

// ruleFailureIndex returns the position in a joined validation error of the
// first failure matching match, or -1.
func ruleFailureIndex(t *testing.T, err error, match func(error) bool) int {
	t.Helper()
	joined, ok := err.(interface{ Unwrap() []error })
	require.True(t, ok, "validation error is not joined: %v", err)
	for i, failure := range joined.Unwrap() {
		if match(failure) {
			return i
		}
	}
	return -1
}

// A transaction whose only witness is a bootstrap witness with a bad
// signature is rejected with InvalidWitnessesUTXOW naming that key, after
// the metadata failure, as for a vkey witness.
func TestValidateTxConwayReportsInvalidBootstrapWitness(t *testing.T) {
	t.Parallel()
	bootstrap, bootstrapKey := witnessTestKey(0x21)
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(rejectionTestInput(0x01)),
			1: []any{},
			2: uint64(200_000),
			7: bytes.Repeat([]byte{0x11}, 32),
		},
		map[uint]any{
			2: []any{[]any{
				[]byte(bootstrap),
				ed25519.Sign(bootstrapKey, []byte("not the body")),
				bytes.Repeat([]byte{0x33}, 32),
				[]byte{0xa0},
			}},
		},
		true,
		map[uint]any{1: "metadata"},
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)

	err = ValidateTxConway(
		tx, 0, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)

	signatureAt := ruleFailureIndex(t, err, func(failure error) bool {
		_, ok := errors.AsType[*InvalidWitnessesError](failure)
		return ok
	})
	require.GreaterOrEqual(t, signatureAt, 0, "no signature failure in %v", err)
	invalid, _ := errors.AsType[*InvalidWitnessesError](err)
	require.NotNil(t, invalid)
	assert.Equal(t, [][]byte{[]byte(bootstrap)}, invalid.VKeys)
	metadataAt := ruleFailureIndex(t, err, func(failure error) bool {
		_, ok := errors.AsType[lcommon.ConflictingMetadataHashError](failure)
		return ok
	})
	require.GreaterOrEqual(t, metadataAt, 0, "no metadata failure in %v", err)
	assert.Less(t, metadataAt, signatureAt)
}

// cardano-node reports UTXOW's own failures in reverse check order, and
// validateNeededWitnesses runs before validateMetadata, so a missing
// required signer is listed after ConflictingMetadataHash.
func TestValidateTxConwayReportsMissingVKeyWitnessesAfterMetadata(
	t *testing.T,
) {
	t.Parallel()
	vkey, key := witnessTestKey(0x01)
	tx := witnessTestTx(t, map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{},
		2: uint64(200_000),
		7: bytes.Repeat([]byte{0x11}, 32),
		14: cbor.NewSetType(
			[]lcommon.Blake2b224{rejectionTestHash28(0x05)},
			true,
		),
	}, map[uint]any{1: "metadata"}, []ed25519.PublicKey{vkey},
		func(hash []byte, _ int) []byte { return ed25519.Sign(key, hash) },
	)

	err := ValidateTxConway(
		tx, 0, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)

	metadataAt := ruleFailureIndex(t, err, func(failure error) bool {
		_, ok := errors.AsType[lcommon.ConflictingMetadataHashError](failure)
		return ok
	})
	missingAt := ruleFailureIndex(t, err, func(failure error) bool {
		_, ok := errors.AsType[*MissingVKeyWitnessesError](failure)
		return ok
	})
	require.GreaterOrEqual(t, metadataAt, 0, "no metadata failure in %v", err)
	require.GreaterOrEqual(t, missingAt, 0, "no missing-witness failure in %v", err)
	assert.Less(t, metadataAt, missingAt)
}

// missingAndInvalidWitnessTx spends an input locked by owner's key and
// carries only a witness from another key whose signature does not verify.
// Babbage decodes the inputs only from an untagged set.
func missingAndInvalidWitnessTx(
	t *testing.T,
	taggedSets bool,
) (*conway.ConwayTransaction, *mockLedgerState, lcommon.Blake2b224) {
	t.Helper()
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
	vkey, key := witnessTestKey(0x01)
	tx := witnessTestTx(t, map[uint]any{
		0: cbor.NewSetType([]any{spent}, taggedSets),
		1: []any{},
		2: uint64(200_000),
	}, nil, []ed25519.PublicKey{vkey}, func([]byte, int) []byte {
		return ed25519.Sign(key, []byte("not the body"))
	})
	return tx, ls, owner
}

// cardano-node reports a witness that is missing and a signature that does
// not verify, missing first, though gouroboros stops at the signature.
// requireWitnessFailureOrder checks that err reports both the missing input
// witness for owner and the invalid signature, the missing one first when
// missingFirst is set.
func requireWitnessFailureOrder(
	t *testing.T,
	err error,
	owner lcommon.Blake2b224,
	missingFirst bool,
) {
	t.Helper()
	missingAt := ruleFailureIndex(t, err, func(failure error) bool {
		_, ok := errors.AsType[*MissingVKeyWitnessesError](failure)
		return ok
	})
	invalidAt := ruleFailureIndex(t, err, func(failure error) bool {
		_, ok := errors.AsType[*InvalidWitnessesError](failure)
		return ok
	})
	require.GreaterOrEqual(t, missingAt, 0, "no missing-witness failure in %v", err)
	require.GreaterOrEqual(t, invalidAt, 0, "no signature failure in %v", err)
	if missingFirst {
		assert.Less(t, missingAt, invalidAt)
	} else {
		assert.Less(t, invalidAt, missingAt)
	}
	missing, ok := errors.AsType[*MissingVKeyWitnessesError](err)
	require.True(t, ok)
	assert.Equal(t, []lcommon.Blake2b224{owner}, missing.KeyHashes)
}

func TestValidateTxConwayReportsMissingWitnessesBeforeInvalidSignatures(
	t *testing.T,
) {
	t.Parallel()
	tx, ls, owner := missingAndInvalidWitnessTx(t, true)

	err := ValidateTxConway(tx, 0, ls, &conway.ConwayProtocolParameters{})

	requireWitnessFailureOrder(t, err, owner, true)
}

func TestValidateTxBabbageReportsInvalidSignaturesBeforeMissingWitnesses(
	t *testing.T,
) {
	t.Parallel()
	conwayTx, ls, owner := missingAndInvalidWitnessTx(t, false)
	tx, err := babbage.NewBabbageTransactionFromCbor(conwayTx.Cbor())
	require.NoError(t, err)

	err = ValidateTxBabbage(tx, 0, ls, &babbage.BabbageProtocolParameters{})

	requireWitnessFailureOrder(t, err, owner, false)
}

// A required signer's missing witness comes from a rule that runs before the
// signature rule, with or without a key-locked input that also lacks one.
func TestValidateTxBabbageReportsInvalidSignaturesBeforeMissingSigners(
	t *testing.T,
) {
	t.Parallel()
	signer := rejectionTestHash28(0x55)
	owner := rejectionTestHash28(0x44)
	for _, tc := range []struct {
		name     string
		owned    bool
		expected []lcommon.Blake2b224
	}{
		{name: "signer only", expected: []lcommon.Blake2b224{signer}},
		{
			name:     "signer and input",
			owned:    true,
			expected: []lcommon.Blake2b224{owner, signer},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spent := rejectionTestInput(0x01)
			ls := newMockLedgerState()
			if tc.owned {
				ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
			}
			vkey, key := witnessTestKey(0x01)
			conwayTx := witnessTestTx(t, map[uint]any{
				0:  cbor.NewSetType([]any{spent}, false),
				1:  []any{},
				2:  uint64(200_000),
				14: cbor.NewSetType([]lcommon.Blake2b224{signer}, false),
			}, nil, []ed25519.PublicKey{vkey}, func([]byte, int) []byte {
				return ed25519.Sign(key, []byte("not the body"))
			})
			tx, err := babbage.NewBabbageTransactionFromCbor(conwayTx.Cbor())
			require.NoError(t, err)

			err = ValidateTxBabbage(
				tx, 0, ls, &babbage.BabbageProtocolParameters{},
			)

			missingAt := ruleFailureIndex(t, err, func(failure error) bool {
				_, ok := errors.AsType[*MissingVKeyWitnessesError](failure)
				return ok
			})
			invalidAt := ruleFailureIndex(t, err, func(failure error) bool {
				_, ok := errors.AsType[*InvalidWitnessesError](failure)
				return ok
			})
			require.GreaterOrEqual(t, missingAt, 0, "no missing-witness failure in %v", err)
			require.GreaterOrEqual(t, invalidAt, 0, "no signature failure in %v", err)
			assert.Less(t, invalidAt, missingAt)
			missing, ok := errors.AsType[*MissingVKeyWitnessesError](err)
			require.True(t, ok)
			assert.Equal(t, tc.expected, missing.KeyHashes)
		})
	}
}
