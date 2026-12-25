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

package ogmios

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// Evaluation failure codes and messages, from Ogmios v7.0.0
// (server/src/Ogmios/Data/Json/Ledger/ScriptFailure.hs).
const (
	codeUnsupportedEra                = 3001
	codeOverlappingAdditionalUtxo     = 3002
	codeNodeTipTooOld                 = 3003
	codeCannotCreateEvaluationContext = 3004
	codeScriptExecutionFailure        = 3010
	codeMissingScript                 = 3011
	codeValidationFailure             = 3012
	codeUnsuitableOutputReference     = 3013
)

const (
	messageOverlappingAdditionalUtxo = "Some user-provided additional UTxO " +
		"entries overlap with those that exist in the ledger."
	messageNodeTipTooOld = "The node is still synchronizing and the ledger " +
		"isn't yet in an era where scripts are enabled (i.e. Alonzo and " +
		"beyond)."
	messageCannotCreateEvaluationContext = "Unable to create the " +
		"evaluation context from the given transaction."
	messageScriptExecutionFailure = "Some scripts of the transactions " +
		"terminated with error(s)."
	messageMissingScript = "An associated script witness is missing. " +
		"Indeed, any script used in a transaction (when spending, minting, " +
		"withdrawing or publishing certificates) must be provided in full " +
		"with the transaction. Scripts must therefore be added either to " +
		"the witness set or provided as a reference inputs should you use " +
		"Plutus V2+ and a format from Babbage and beyond."
	messageValidationFailure = "Some of the scripts failed to evaluate to " +
		"a positive outcome. The field 'data.validationError' informs about " +
		"the nature of the error, and 'data.traces' lists all the execution " +
		"traces collected during the script execution."
	messageUnsuitableOutputReference = "A redeemer points to an input " +
		"that isn't locked by a Plutus script. Double-check your redeemer " +
		"pointers and note that, inputs are ordered lexicographically by " +
		"the ledger (using their transaction id and output index). This " +
		"order may differ from the one you originally defined in your " +
		"transaction and may be the cause of misalignment of your redeemer " +
		"pointers. The field 'data.unsuitableOutputReference' indicates " +
		"which input was wrongly targeted by a redeemer."
	messageUnsupportedEra = "Couldn't evaluate the transaction in the " +
		"current network era, probably because the transaction is in a " +
		"more recent era. There are two plausible explanations: either you " +
		"are trying to evaluate a Dijkstra transaction but the network is " +
		"still in Conway; or you're evaluating a transaction in an old " +
		"format while the network is still in Conway. The latter needs " +
		"more explanations: in Dijkstra, transaction decoders have greatly " +
		"changed and are now able to also parse very old eras. Hence if " +
		"you're submitting a Shelley, Allegra or Mary era, there's a chance " +
		"it is successfully parsed as a Dijkstra transaction. If you must " +
		"evaluate this transaction *now*, make sure its format is " +
		"compatible with Conway."
)

// redeemerPurposes names each redeemer tag as Ogmios's RedeemerPointer does.
var redeemerPurposes = map[lcommon.RedeemerTag]string{
	lcommon.RedeemerTagSpend:     "spend",
	lcommon.RedeemerTagMint:      "mint",
	lcommon.RedeemerTagCert:      "publish",
	lcommon.RedeemerTagReward:    "withdraw",
	lcommon.RedeemerTagVoting:    "vote",
	lcommon.RedeemerTagProposing: "propose",
	lcommon.RedeemerTagGuarding:  "guard",
}

func redeemerPointer(key lcommon.RedeemerKey) map[string]any {
	return map[string]any{
		"purpose": redeemerPurposes[key.Tag],
		"index":   key.Index,
	}
}

func compareRedeemerKeys(a, b lcommon.RedeemerKey) int {
	return cmp.Or(cmp.Compare(a.Tag, b.Tag), cmp.Compare(a.Index, b.Index))
}

// evaluationResult lists each redeemer's budget in the order Ogmios folds
// its result map: by purpose, then index.
func evaluationResult(
	units map[lcommon.RedeemerKey]lcommon.ExUnits,
) ([]map[string]any, *rpcError) {
	keys := make([]lcommon.RedeemerKey, 0, len(units))
	for key := range units {
		if _, ok := redeemerPurposes[key.Tag]; !ok {
			return nil, internalError(
				fmt.Errorf("unsupported redeemer tag %d", key.Tag),
			)
		}
		keys = append(keys, key)
	}
	slices.SortFunc(keys, compareRedeemerKeys)
	ret := make([]map[string]any, 0, len(keys))
	for _, key := range keys {
		ret = append(ret, map[string]any{
			"validator": redeemerPointer(key),
			"budget":    executionUnits(units[key]),
		})
	}
	return ret, nil
}

// scriptExecutionFailure encodes the redeemers that failed evaluation as
// Ogmios's ScriptExecutionFailure, one entry per failed redeemer.
func scriptExecutionFailure(e *eras.RedeemerEvaluationError) *rpcError {
	failures := slices.Clone(e.Failures)
	slices.SortStableFunc(failures, func(a, b eras.RedeemerFailure) int {
		return compareRedeemerKeys(a.Key, b.Key)
	})
	items := make([]any, 0, len(failures))
	for _, f := range failures {
		items = append(items, map[string]any{
			"validator": redeemerPointer(f.Key),
			"error":     redeemerFailure(f),
		})
	}
	return &rpcError{
		Code:    codeScriptExecutionFailure,
		Message: messageScriptExecutionFailure,
		Data:    items,
	}
}

func redeemerFailure(f eras.RedeemerFailure) *rpcError {
	if errors.Is(f.Err, eras.ErrRedeemerScriptMissing) {
		return &rpcError{
			Code:    codeMissingScript,
			Message: messageMissingScript,
			Data: map[string]any{
				"missingScripts": []any{redeemerPointer(f.Key)},
			},
		}
	}
	if e, ok := errors.AsType[eras.RedeemerInputNotScriptLockedError](
		f.Err,
	); ok {
		return &rpcError{
			Code:    codeUnsuitableOutputReference,
			Message: messageUnsuitableOutputReference,
			Data: map[string]any{
				"unsuitableOutputReference": encodeOutputReference(e.Input),
			},
		}
	}
	if _, ok := errors.AsType[script.UnmatchedRedeemerError](f.Err); ok {
		return &rpcError{
			Code:    3110,
			Message: submitFailureMessages[3110],
			Data: map[string]any{
				"extraneousRedeemers": []any{redeemerPointer(f.Key)},
			},
		}
	}
	if _, ok := errors.AsType[lcommon.ScriptContextConstructionError](
		f.Err,
	); ok {
		return cannotCreateEvaluationContext(f.Err.Error())
	}
	// Dingo's evaluator keeps no execution traces, so the list is empty
	// rather than absent: the schema requires the field.
	return &rpcError{
		Code:    codeValidationFailure,
		Message: messageValidationFailure,
		Data: map[string]any{
			"validationError": f.Err.Error(),
			"traces":          []string{},
		},
	}
}

// unsupportedEra reports a transaction from an era later than the ledger's.
func unsupportedEra(era string) *rpcError {
	return &rpcError{
		Code:    codeUnsupportedEra,
		Message: messageUnsupportedEra,
		Data:    map[string]any{"unsupportedEra": strings.ToLower(era)},
	}
}

func cannotCreateEvaluationContext(reason string) *rpcError {
	return &rpcError{
		Code:    codeCannotCreateEvaluationContext,
		Message: messageCannotCreateEvaluationContext,
		Data:    map[string]any{"reason": reason},
	}
}

func overlappingAdditionalUtxo(inputs []lcommon.TransactionInput) *rpcError {
	return &rpcError{
		Code:    codeOverlappingAdditionalUtxo,
		Message: messageOverlappingAdditionalUtxo,
		Data: map[string]any{
			"overlappingOutputReferences": encodeOutputReferences(
				sortedInputs(inputs),
			),
		},
	}
}

func nodeTipTooOld(currentEra string) *rpcError {
	// Ogmios names Alonzo as the minimum although it evaluates only from
	// Conway on; the pair is reproduced as Ogmios sends it.
	return &rpcError{
		Code:    codeNodeTipTooOld,
		Message: messageNodeTipTooOld,
		Data: map[string]any{
			"currentNodeEra":     currentEra,
			"minimumRequiredEra": "alonzo",
		},
	}
}

// sameOutput reports whether two outputs are the same ledger value. Ogmios
// accepts an additional UTxO entry the ledger also holds when the two are
// equal, and refuses the request only when they differ.
func sameOutput(a, b lcommon.TransactionOutput) bool {
	addrA, errA := a.Address().Bytes()
	addrB, errB := b.Address().Bytes()
	if errA != nil || errB != nil || !bytes.Equal(addrA, addrB) {
		return false
	}
	if a.Amount().Cmp(b.Amount()) != 0 ||
		!sameAssets(a.Assets(), b.Assets()) {
		return false
	}
	if !sameOptional(
		a.DatumHash(),
		b.DatumHash(),
		func(x, y *lcommon.Blake2b256) bool {
			return *x == *y
		},
	) {
		return false
	}
	if !sameOptional(a.Datum(), b.Datum(), func(x, y *lcommon.Datum) bool {
		rawX, errX := x.MarshalCBOR()
		rawY, errY := y.MarshalCBOR()
		return errX == nil && errY == nil && bytes.Equal(rawX, rawY)
	}) {
		return false
	}
	scriptA, scriptB := a.ScriptRef(), b.ScriptRef()
	if scriptA == nil || scriptB == nil {
		return scriptA == nil && scriptB == nil
	}
	return scriptA.Hash() == scriptB.Hash()
}

func sameOptional[T any](a, b *T, equal func(*T, *T) bool) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return equal(a, b)
}

func sameAssets(
	a, b *lcommon.MultiAsset[lcommon.MultiAssetTypeOutput],
) bool {
	count := func(m *lcommon.MultiAsset[lcommon.MultiAssetTypeOutput]) int {
		if m == nil {
			return 0
		}
		n := 0
		for _, policy := range m.Policies() {
			n += len(m.Assets(policy))
		}
		return n
	}
	if count(a) != count(b) {
		return false
	}
	if a == nil || b == nil {
		return true
	}
	for _, policy := range a.Policies() {
		for _, name := range a.Assets(policy) {
			other := b.Asset(policy, name)
			if other == nil || a.Asset(policy, name).Cmp(other) != 0 {
				return false
			}
		}
	}
	return true
}

// additionalUtxoEntry is one entry of the Utxo schema.
type additionalUtxoEntry struct {
	Transaction *struct {
		ID string `json:"id"`
	} `json:"transaction"`
	Index     json.RawMessage            `json:"index"`
	Address   string                     `json:"address"`
	Value     map[string]json.RawMessage `json:"value"`
	DatumHash *string                    `json:"datumHash"`
	Datum     *string                    `json:"datum"`
	Script    *additionalUtxoScript      `json:"script"`
}

type additionalUtxoScript struct {
	Language string          `json:"language"`
	JSON     json.RawMessage `json:"json"`
	CBOR     *string         `json:"cbor"`
}

var plutusScriptRefTypes = map[string]uint{
	"plutus:v1": lcommon.ScriptRefTypePlutusV1,
	"plutus:v2": lcommon.ScriptRefTypePlutusV2,
	"plutus:v3": lcommon.ScriptRefTypePlutusV3,
	"plutus:v4": lcommon.ScriptRefTypePlutusV4,
}

// parseAdditionalUtxo decodes the evaluateTransaction additionalUtxo
// parameter.
func parseAdditionalUtxo(raw json.RawMessage) ([]lcommon.Utxo, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return []lcommon.Utxo{}, nil
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, errors.New(
			"parsing [] failed, expected Array, but encountered " +
				jsonKind(raw),
		)
	}
	ret := make([]lcommon.Utxo, 0, len(entries))
	// Ogmios builds a map from the entries, so a repeated reference keeps
	// its last entry. Keeping only that one makes the overlap check and the
	// evaluation see the same output.
	position := make(map[string]int, len(entries))
	for i, entry := range entries {
		utxo, err := parseAdditionalUtxoEntry(entry)
		if err != nil {
			return nil, fmt.Errorf("additionalUtxo[%d]: %w", i, err)
		}
		key := utxo.Id.String()
		if at, seen := position[key]; seen {
			ret[at] = utxo
			continue
		}
		position[key] = len(ret)
		ret = append(ret, utxo)
	}
	return ret, nil
}

func parseAdditionalUtxoEntry(raw json.RawMessage) (lcommon.Utxo, error) {
	var entry additionalUtxoEntry
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entry); err != nil {
		return lcommon.Utxo{}, err
	}
	if entry.Transaction == nil {
		return lcommon.Utxo{}, errors.New("missing 'transaction.id'")
	}
	txID, err := hex.DecodeString(entry.Transaction.ID)
	if err != nil || len(txID) != lcommon.Blake2b256Size {
		return lcommon.Utxo{}, errors.New(
			"'transaction.id' must be 32 bytes of base16",
		)
	}
	if entry.Index == nil {
		return lcommon.Utxo{}, errors.New("missing 'index'")
	}
	index, err := jsonUint64(entry.Index)
	if err != nil || index > uint64(^uint32(0)) {
		return lcommon.Utxo{}, errors.New("'index' must be a 32-bit integer")
	}
	output, err := entry.output()
	if err != nil {
		return lcommon.Utxo{}, err
	}
	input := shelley.ShelleyTransactionInput{
		TxId:        lcommon.NewBlake2b256(txID),
		OutputIndex: uint32(index),
	}
	return lcommon.Utxo{Id: input, Output: output}, nil
}

func (e additionalUtxoEntry) output() (lcommon.TransactionOutput, error) {
	addr, err := lcommon.NewAddress(e.Address)
	if err != nil {
		return nil, fmt.Errorf("'address': %w", err)
	}
	addrBytes, err := addr.Bytes()
	if err != nil {
		return nil, fmt.Errorf("'address': %w", err)
	}
	value, err := parseValue(e.Value)
	if err != nil {
		return nil, err
	}
	fields := map[uint]any{0: addrBytes, 1: value}
	if e.DatumHash != nil && e.Datum != nil {
		return nil, errors.New("'datumHash' and 'datum' are exclusive")
	}
	if e.DatumHash != nil {
		hash, err := hex.DecodeString(*e.DatumHash)
		if err != nil || len(hash) != lcommon.Blake2b256Size {
			return nil, errors.New("'datumHash' must be 32 bytes of base16")
		}
		fields[2] = []any{babbage.DatumOptionTypeHash, hash}
	}
	if e.Datum != nil {
		datum, err := hex.DecodeString(*e.Datum)
		if err != nil || len(datum) == 0 {
			return nil, errors.New("'datum' must be base16 CBOR")
		}
		fields[2] = []any{
			babbage.DatumOptionTypeData,
			cbor.WrappedCbor(datum),
		}
	}
	if e.Script != nil {
		scriptRef, err := e.Script.scriptRef()
		if err != nil {
			return nil, fmt.Errorf("'script': %w", err)
		}
		fields[3] = cbor.WrappedCbor(scriptRef)
	}
	outputCbor, err := cbor.Encode(fields)
	if err != nil {
		return nil, err
	}
	return babbage.NewBabbageTransactionOutputFromCbor(outputCbor)
}

// parseValue decodes the Value schema: lovelace under "ada.lovelace" and each
// other key a policy id mapping hex asset names to quantities.
func parseValue(
	value map[string]json.RawMessage,
) (mary.MaryTransactionOutputValue, error) {
	var ret mary.MaryTransactionOutputValue
	var ada struct {
		Lovelace json.RawMessage `json:"lovelace"`
	}
	rawAda, ok := value["ada"]
	if !ok || json.Unmarshal(rawAda, &ada) != nil || ada.Lovelace == nil {
		return ret, errors.New("'value.ada.lovelace' is required")
	}
	coins, err := jsonUint64(ada.Lovelace)
	if err != nil {
		return ret, fmt.Errorf("'value.ada.lovelace': %w", err)
	}
	ret.Amount = coins
	assets := make(
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput,
	)
	for policyHex, rawTokens := range value {
		if policyHex == "ada" {
			continue
		}
		policy, err := hex.DecodeString(policyHex)
		if err != nil || len(policy) != lcommon.Blake2b224Size {
			return ret, fmt.Errorf("'value': bad policy id %q", policyHex)
		}
		var tokens map[string]json.RawMessage
		if err := json.Unmarshal(rawTokens, &tokens); err != nil {
			return ret, fmt.Errorf("'value.%s': %w", policyHex, err)
		}
		policyID := lcommon.NewBlake2b224(policy)
		for nameHex, quantity := range tokens {
			name, err := hex.DecodeString(nameHex)
			if err != nil || len(name) > 32 {
				return ret, fmt.Errorf(
					"'value.%s': bad asset name %q", policyHex, nameHex,
				)
			}
			amount, err := parseJSONInteger(quantity)
			if err != nil || amount.Sign() < 0 {
				return ret, fmt.Errorf(
					"'value.%s.%s': bad quantity", policyHex, nameHex,
				)
			}
			if assets[policyID] == nil {
				assets[policyID] = make(
					map[cbor.ByteString]lcommon.MultiAssetTypeOutput,
				)
			}
			assets[policyID][cbor.NewByteString(name)] = amount
		}
	}
	if len(assets) > 0 {
		multiAsset := lcommon.NewMultiAsset(assets)
		ret.Assets = &multiAsset
	}
	return ret, nil
}

func (s additionalUtxoScript) scriptRef() ([]byte, error) {
	if s.Language == "native" {
		var native any
		if s.CBOR != nil {
			raw, err := hex.DecodeString(*s.CBOR)
			if err != nil || len(raw) == 0 {
				return nil, errors.New("'cbor' must be base16")
			}
			native = cbor.RawMessage(raw)
		} else {
			if s.JSON == nil {
				return nil, errors.New("native script needs 'json' or 'cbor'")
			}
			parsed, err := parseNativeScript(s.JSON, 0)
			if err != nil {
				return nil, err
			}
			native = parsed
		}
		return cbor.Encode([]any{lcommon.ScriptRefTypeNativeScript, native})
	}
	refType, ok := plutusScriptRefTypes[s.Language]
	if !ok {
		return nil, fmt.Errorf("unsupported language %q", s.Language)
	}
	if s.CBOR == nil {
		return nil, errors.New("plutus script needs 'cbor'")
	}
	body, err := hex.DecodeString(*s.CBOR)
	if err != nil || len(body) == 0 {
		return nil, errors.New("'cbor' must be base16")
	}
	return cbor.Encode([]any{refType, body})
}

// parseNativeScript decodes Script<Native> into its CBOR array form. Ogmios's
// "after" is a lower time bound (invalid_before) and "before" an upper one
// (invalid_hereafter).
func parseNativeScript(raw json.RawMessage, depth int) ([]any, error) {
	if depth > maxNativeScriptDepth {
		return nil, errors.New("native script nested too deeply")
	}
	var clause struct {
		Clause  string          `json:"clause"`
		From    json.RawMessage `json:"from"`
		AtLeast json.RawMessage `json:"atLeast"`
		Slot    json.RawMessage `json:"slot"`
	}
	if err := json.Unmarshal(raw, &clause); err != nil {
		return nil, errors.New("native script clause must be an object")
	}
	children := func() ([]any, error) {
		var items []json.RawMessage
		if err := json.Unmarshal(clause.From, &items); err != nil {
			return nil, fmt.Errorf(
				"clause %q needs a list in 'from'", clause.Clause,
			)
		}
		ret := make([]any, 0, len(items))
		for _, item := range items {
			child, err := parseNativeScript(item, depth+1)
			if err != nil {
				return nil, err
			}
			ret = append(ret, child)
		}
		return ret, nil
	}
	switch clause.Clause {
	case "signature":
		var keyHashHex string
		if err := json.Unmarshal(clause.From, &keyHashHex); err != nil {
			return nil, errors.New("signature needs a key hash in 'from'")
		}
		keyHash, err := hex.DecodeString(keyHashHex)
		if err != nil || len(keyHash) != lcommon.Blake2b224Size {
			return nil, errors.New("signature key hash must be 28 bytes")
		}
		return []any{0, keyHash}, nil
	case "all", "any":
		scripts, err := children()
		if err != nil {
			return nil, err
		}
		if clause.Clause == "all" {
			return []any{1, scripts}, nil
		}
		return []any{2, scripts}, nil
	case "some":
		required, err := jsonUint64(clause.AtLeast)
		if err != nil {
			return nil, errors.New("some needs an integer 'atLeast'")
		}
		scripts, err := children()
		if err != nil {
			return nil, err
		}
		return []any{3, required, scripts}, nil
	case "after", "before":
		slot, err := jsonUint64(clause.Slot)
		if err != nil {
			return nil, fmt.Errorf("%s needs an integer 'slot'", clause.Clause)
		}
		if clause.Clause == "after" {
			return []any{4, slot}, nil
		}
		return []any{5, slot}, nil
	}
	return nil, fmt.Errorf(
		"unknown native script clause %q",
		strings.TrimSpace(clause.Clause),
	)
}
