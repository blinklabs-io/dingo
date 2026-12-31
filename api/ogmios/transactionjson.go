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
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// Transaction body map keys whose presence the decoded gouroboros bodies do
// not retain: an absent field and a zero value decode alike.
const (
	bodyKeyTTL                  = 3
	bodyKeyValidityStart        = 8
	bodyKeyNetwork              = 15
	bodyKeyTotalCollateral      = 17
	bodyKeyCurrentTreasuryValue = 21
)

// encodeTransaction renders tx as the Transaction schema exactly as Ogmios
// v7.0.0 does with its default options: metadata without a detailed schema
// and no optional CBOR. It returns an error rather than an approximation for
// anything it cannot reproduce.
func encodeTransaction(tx gledger.Transaction) (map[string]any, error) {
	if tx == nil {
		return nil, errors.New("nil transaction")
	}
	era := tx.Type()
	switch era {
	case byron.EraIdByron:
		return encodeByronTransaction(tx)
	case shelley.EraIdShelley, allegra.EraIdAllegra, mary.EraIdMary,
		alonzo.EraIdAlonzo, babbage.EraIdBabbage, conway.EraIdConway:
		return encodeShelleyFamilyTransaction(tx, uint(era))
	case dijkstra.EraIdDijkstra:
		return encodeDijkstraTransaction(tx)
	}
	return nil, fmt.Errorf("unsupported transaction era %d", era)
}

// txEnvelope holds a transaction's top-level CBOR items: the body as a map of
// raw fields, the witness set, and the auxiliary data (nil when absent).
type txEnvelope struct {
	body    map[uint]cbor.RawMessage
	auxData cbor.RawMessage
}

func decodeEnvelope(tx gledger.Transaction, era uint) (txEnvelope, error) {
	raw := tx.Cbor()
	if len(raw) == 0 {
		return txEnvelope{}, errors.New("transaction has no CBOR encoding")
	}
	var items []cbor.RawMessage
	if _, err := cbor.Decode(raw, &items); err != nil {
		return txEnvelope{}, fmt.Errorf("decode transaction envelope: %w", err)
	}
	auxIndex := 2
	if era >= alonzo.EraIdAlonzo {
		auxIndex = 3
	}
	if len(items) != auxIndex+1 {
		return txEnvelope{}, fmt.Errorf(
			"transaction envelope has %d items",
			len(items),
		)
	}
	var env txEnvelope
	if _, err := cbor.Decode(items[0], &env.body); err != nil {
		return txEnvelope{}, fmt.Errorf("decode transaction body: %w", err)
	}
	if aux := items[auxIndex]; !bytes.Equal(aux, []byte{0xf6}) {
		env.auxData = aux
	}
	return env, nil
}

// bodyUint reads an unsigned body field, reporting whether it is present.
func (e txEnvelope) bodyUint(key uint) (uint64, bool, error) {
	raw, ok := e.body[key]
	if !ok {
		return 0, false, nil
	}
	var value uint64
	if _, err := cbor.Decode(raw, &value); err != nil {
		return 0, false, fmt.Errorf("decode body field %d: %w", key, err)
	}
	return value, true, nil
}

func encodeShelleyFamilyTransaction(
	tx gledger.Transaction,
	era uint,
) (map[string]any, error) {
	env, err := decodeEnvelope(tx, era)
	if err != nil {
		return nil, err
	}
	ret := map[string]any{
		"id":     tx.Hash().String(),
		"spends": "inputs",
		"inputs": encodeOutputReferences(sortedInputs(tx.Inputs())),
		"fee":    lovelace(tx.Fee()),
	}
	if era >= alonzo.EraIdAlonzo && !tx.IsValid() {
		ret["spends"] = "collaterals"
	}

	outputs, err := encodeTxOutputs(tx.Outputs())
	if err != nil {
		return nil, err
	}
	if len(outputs) > 0 || era == shelley.EraIdShelley ||
		era == alonzo.EraIdAlonzo {
		ret["outputs"] = outputs
	}

	if err := encodeValidityIntervalField(ret, tx, env, era); err != nil {
		return nil, err
	}

	withdrawals, err := encodeWithdrawals(tx.Withdrawals())
	if err != nil {
		return nil, err
	}
	if len(withdrawals) > 0 {
		ret["withdrawals"] = withdrawals
	}

	if era >= mary.EraIdMary {
		if mint := encodeMint(tx.AssetMint()); len(mint) > 0 {
			ret["mint"] = mint
		}
	}

	if era >= alonzo.EraIdAlonzo {
		if err := encodeAlonzoBodyFields(ret, tx, env, era); err != nil {
			return nil, err
		}
	}

	if era >= conway.EraIdConway {
		if err := encodeConwayBodyFields(ret, tx, env); err != nil {
			return nil, err
		}
	} else if err := encodePreConwayBodyFields(ret, tx, era); err != nil {
		return nil, err
	}

	auxScripts, err := encodeAuxiliaryData(ret, tx, env, era)
	if err != nil {
		return nil, err
	}
	if err := encodeWitnessSet(ret, tx, era, auxScripts); err != nil {
		return nil, err
	}
	return ret, nil
}

// encodeValidityIntervalField follows each era's rule: Shelley always has a
// time-to-live, Alonzo always writes the object (possibly empty), and the
// other eras omit it when neither bound is set.
func encodeValidityIntervalField(
	ret map[string]any,
	tx gledger.Transaction,
	env txEnvelope,
	era uint,
) error {
	ttl, hasTTL, err := env.bodyUint(bodyKeyTTL)
	if err != nil {
		return err
	}
	if era == shelley.EraIdShelley {
		if !hasTTL {
			return errors.New("shelley transaction has no time-to-live")
		}
		ret["validityInterval"] = map[string]any{"invalidAfter": ttl}
		return nil
	}
	return setValidityInterval(
		ret,
		env,
		tx.TTL(),
		tx.ValidityIntervalStart(),
		era == alonzo.EraIdAlonzo,
	)
}

// setValidityInterval writes the validity interval from the raw body keys,
// which keep an explicit zero bound apart from an absent one. The decoded
// values only cross-check them. The object is omitted when neither bound is
// set unless always is true.
func setValidityInterval(
	ret map[string]any,
	env txEnvelope,
	decodedTTL uint64,
	decodedStart uint64,
	always bool,
) error {
	ttl, hasTTL, err := env.bodyUint(bodyKeyTTL)
	if err != nil {
		return err
	}
	start, hasStart, err := env.bodyUint(bodyKeyValidityStart)
	if err != nil {
		return err
	}
	if hasTTL && ttl != decodedTTL ||
		hasStart && start != decodedStart {
		return errors.New("validity interval disagrees with decoded body")
	}
	interval := map[string]any{}
	if hasStart {
		interval["invalidBefore"] = start
	}
	if hasTTL {
		interval["invalidAfter"] = ttl
	}
	if len(interval) > 0 || always {
		ret["validityInterval"] = interval
	}
	return nil
}

func encodeAlonzoBodyFields(
	ret map[string]any,
	tx gledger.Transaction,
	env txEnvelope,
	era uint,
) error {
	if collaterals := sortedInputs(tx.Collateral()); len(collaterals) > 0 {
		ret["collaterals"] = encodeOutputReferences(collaterals)
	}
	if signers := sortedHashes(tx.RequiredSigners()); len(signers) > 0 {
		ret["requiredExtraSignatories"] = signers
	}
	if err := setNetwork(ret, env); err != nil {
		return err
	}
	if hash := tx.ScriptDataHash(); hash != nil {
		ret["scriptIntegrityHash"] = hash.String()
	}
	if era < babbage.EraIdBabbage {
		return nil
	}
	if refs := sortedInputs(tx.ReferenceInputs()); len(refs) > 0 {
		ret["references"] = encodeOutputReferences(refs)
	}
	if output := tx.CollateralReturn(); output != nil {
		encoded, err := encodeTxOutput(output)
		if err != nil {
			return err
		}
		ret["collateralReturn"] = encoded
	}
	total, hasTotal, err := env.bodyUint(bodyKeyTotalCollateral)
	if err != nil {
		return err
	}
	if hasTotal {
		ret["totalCollateral"] = lovelaceUint(total)
	}
	return nil
}

func setNetwork(ret map[string]any, env txEnvelope) error {
	network, hasNetwork, err := env.bodyUint(bodyKeyNetwork)
	if err != nil {
		return err
	}
	if !hasNetwork {
		return nil
	}
	switch network {
	case 0:
		ret["network"] = "testnet"
	case 1:
		ret["network"] = "mainnet"
	default:
		return fmt.Errorf("unknown network id %d", network)
	}
	return nil
}

// setTreasury writes the treasury object from the raw current-treasury-value
// key, which keeps an explicit zero apart from an absent value, and the
// donation.
func setTreasury(
	ret map[string]any,
	env txEnvelope,
	donation *big.Int,
) error {
	treasury := map[string]any{}
	value, hasValue, err := env.bodyUint(bodyKeyCurrentTreasuryValue)
	if err != nil {
		return err
	}
	if hasValue {
		treasury["value"] = lovelaceUint(value)
	}
	if donation != nil && donation.Sign() != 0 {
		treasury["donation"] = lovelace(donation)
	}
	if len(treasury) > 0 {
		ret["treasury"] = treasury
	}
	return nil
}

func encodeConwayBodyFields(
	ret map[string]any,
	tx gledger.Transaction,
	env txEnvelope,
) error {
	var certs []any
	for _, cert := range tx.Certificates() {
		encoded, err := encodeConwayCertificate(cert)
		if err != nil {
			return err
		}
		certs = append(certs, encoded...)
	}
	if len(certs) > 0 {
		ret["certificates"] = certs
	}
	var proposals []any
	for _, proposal := range tx.ProposalProcedures() {
		encoded, err := encodeProposalProcedure(proposal)
		if err != nil {
			return err
		}
		proposals = append(proposals, encoded)
	}
	if len(proposals) > 0 {
		ret["proposals"] = proposals
	}
	votes, err := encodeVotingProcedures(tx.VotingProcedures())
	if err != nil {
		return err
	}
	if len(votes) > 0 {
		ret["votes"] = votes
	}
	return setTreasury(ret, env, tx.Donation())
}

// encodePreConwayBodyFields writes certificates and the Shelley update
// system's proposals and votes. MIR certificates are not certificates in
// Ogmios: they follow the protocol-parameter proposals as treasury actions.
func encodePreConwayBodyFields(
	ret map[string]any,
	tx gledger.Transaction,
	era uint,
) error {
	var certs, mirs []any
	for _, cert := range tx.Certificates() {
		if mir, ok := asMIR(cert); ok {
			encoded, err := encodeMIR(mir)
			if err != nil {
				return err
			}
			mirs = append(mirs, map[string]any{"action": encoded})
			continue
		}
		encoded, err := encodeShelleyCertificate(cert)
		if err != nil {
			return err
		}
		certs = append(certs, encoded)
	}
	if len(certs) > 0 {
		ret["certificates"] = certs
	}
	_, updates := tx.ProtocolParameterUpdates()
	genesisKeys := make([]lcommon.Blake2b224, 0, len(updates))
	for key := range updates {
		genesisKeys = append(genesisKeys, key)
	}
	slices.SortFunc(genesisKeys, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	var proposals, votes []any
	for _, key := range genesisKeys {
		actions, err := encodeLegacyPParamsUpdate(updates[key], era)
		if err != nil {
			return err
		}
		for _, action := range actions {
			proposals = append(proposals, map[string]any{"action": action})
		}
		votes = append(votes, map[string]any{
			"issuer": map[string]any{
				"role": "genesisDelegate",
				"id":   key.String(),
			},
			"vote": "yes",
		})
	}
	proposals = append(proposals, mirs...)
	if len(proposals) > 0 {
		ret["proposals"] = proposals
	}
	if len(votes) > 0 {
		ret["votes"] = votes
	}
	return nil
}

// encodeAuxiliaryData writes the metadata field and returns the scripts the
// auxiliary data carries, keyed by hash. Before Conway, Ogmios reads the hash
// from the body and drops the auxiliary data (scripts included) unless the
// body declares one; from Conway on it hashes the auxiliary data itself.
func encodeAuxiliaryData(
	ret map[string]any,
	tx gledger.Transaction,
	env txEnvelope,
	era uint,
) (map[lcommon.ScriptHash]lcommon.Script, error) {
	if env.auxData == nil {
		return nil, nil
	}
	var hash lcommon.Blake2b256
	if era >= conway.EraIdConway {
		hash = lcommon.Blake2b256Hash(env.auxData)
	} else {
		declared := tx.AuxDataHash()
		if declared == nil {
			return nil, nil
		}
		hash = *declared
	}
	return writeAuxiliaryData(ret, hash, tx.AuxiliaryData(), era)
}

func writeAuxiliaryData(
	ret map[string]any,
	hash lcommon.Blake2b256,
	aux lcommon.AuxiliaryData,
	era uint,
) (map[lcommon.ScriptHash]lcommon.Script, error) {
	if aux == nil {
		return nil, errors.New("auxiliary data present but not decoded")
	}
	md, err := aux.Metadata()
	if err != nil {
		return nil, fmt.Errorf("decode metadata: %w", err)
	}
	labels, err := encodeMetadataLabels(md)
	if err != nil {
		return nil, err
	}
	ret["metadata"] = map[string]any{"hash": hash.String(), "labels": labels}

	scripts := map[lcommon.ScriptHash]lcommon.Script{}
	natives, err := aux.NativeScripts()
	if err != nil {
		return nil, fmt.Errorf("decode auxiliary scripts: %w", err)
	}
	for _, script := range natives {
		scripts[script.Hash()] = script
	}
	v1, err := aux.PlutusV1Scripts()
	if err != nil {
		return nil, fmt.Errorf("decode auxiliary scripts: %w", err)
	}
	for _, script := range v1 {
		scripts[script.Hash()] = script
	}
	v2, err := aux.PlutusV2Scripts()
	if err != nil {
		return nil, fmt.Errorf("decode auxiliary scripts: %w", err)
	}
	for _, script := range v2 {
		scripts[script.Hash()] = script
	}
	v3, err := aux.PlutusV3Scripts()
	if err != nil {
		return nil, fmt.Errorf("decode auxiliary scripts: %w", err)
	}
	for _, script := range v3 {
		scripts[script.Hash()] = script
	}
	v4, err := aux.PlutusV4Scripts()
	if err != nil {
		return nil, fmt.Errorf("decode auxiliary scripts: %w", err)
	}
	for _, script := range v4 {
		scripts[script.Hash()] = script
	}
	if era >= allegra.EraIdAllegra && len(scripts) > 0 {
		ret["requiredExtraScripts"] = sortedHashes(
			slices.Collect(func(yield func(lcommon.Blake2b224) bool) {
				for hash := range scripts {
					if !yield(hash) {
						return
					}
				}
			}),
		)
	}
	return scripts, nil
}

// encodeWitnessSet writes signatories, scripts, datums and redeemers.
// Ogmios lists every verification-key witness before every bootstrap one,
// each in its ledger Set order.
func encodeWitnessSet(
	ret map[string]any,
	tx gledger.Transaction,
	era uint,
	auxScripts map[lcommon.ScriptHash]lcommon.Script,
) error {
	return writeWitnessSet(ret, tx.Witnesses(), era, auxScripts)
}

func writeWitnessSet(
	ret map[string]any,
	wits lcommon.TransactionWitnessSet,
	era uint,
	auxScripts map[lcommon.ScriptHash]lcommon.Script,
) error {
	if wits == nil {
		return errors.New("transaction has no witness set")
	}
	signatories := []any{}
	for _, w := range sortedVkeyWitnesses(wits.Vkey()) {
		signatories = append(signatories, map[string]any{
			"key":       hex.EncodeToString(w.Vkey),
			"signature": hex.EncodeToString(w.Signature),
		})
	}
	bootstrap, err := sortedBootstrapWitnesses(wits.Bootstrap())
	if err != nil {
		return err
	}
	for _, w := range bootstrap {
		entry := map[string]any{
			"key":       hex.EncodeToString(w.PublicKey),
			"signature": hex.EncodeToString(w.Signature),
		}
		if len(w.ChainCode) > 0 {
			entry["chainCode"] = hex.EncodeToString(w.ChainCode)
		}
		if len(w.Attributes) > 0 {
			entry["addressAttributes"] = hex.EncodeToString(w.Attributes)
		}
		signatories = append(signatories, entry)
	}
	ret["signatories"] = signatories

	// Witness scripts win over auxiliary ones of the same hash, as in the
	// left-biased Map union Ogmios takes; both are the same script anyway.
	scripts := map[string]any{}
	add := func(script lcommon.Script) error {
		key := script.Hash().String()
		if _, ok := scripts[key]; ok {
			return nil
		}
		encoded, err := encodeTxScript(script)
		if err != nil {
			return err
		}
		scripts[key] = encoded
		return nil
	}
	var witnessScripts []lcommon.Script
	for _, s := range wits.NativeScripts() {
		witnessScripts = append(witnessScripts, s)
	}
	for _, s := range wits.PlutusV1Scripts() {
		witnessScripts = append(witnessScripts, s)
	}
	for _, s := range wits.PlutusV2Scripts() {
		witnessScripts = append(witnessScripts, s)
	}
	for _, s := range wits.PlutusV3Scripts() {
		witnessScripts = append(witnessScripts, s)
	}
	if v4, ok := wits.(interface {
		PlutusV4Scripts() []lcommon.PlutusV4Script
	}); ok {
		for _, s := range v4.PlutusV4Scripts() {
			witnessScripts = append(witnessScripts, s)
		}
	}
	for _, s := range witnessScripts {
		if err := add(s); err != nil {
			return err
		}
	}
	for _, s := range auxScripts {
		if err := add(s); err != nil {
			return err
		}
	}
	if len(scripts) > 0 {
		ret["scripts"] = scripts
	}
	if era < alonzo.EraIdAlonzo {
		return nil
	}

	datums := map[string]any{}
	for _, datum := range wits.PlutusData() {
		raw := datum.Cbor()
		if len(raw) == 0 {
			return errors.New("witness datum has no CBOR encoding")
		}
		datums[lcommon.Blake2b256Hash(raw).String()] = hex.EncodeToString(raw)
	}
	if len(datums) > 0 {
		ret["datums"] = datums
	}

	if redeemers := wits.Redeemers(); redeemers != nil {
		type entry struct {
			key   lcommon.RedeemerKey
			value lcommon.RedeemerValue
		}
		var entries []entry
		for key, value := range redeemers.Iter() {
			entries = append(entries, entry{key, value})
		}
		slices.SortStableFunc(entries, func(a, b entry) int {
			return compareRedeemerKeys(a.key, b.key)
		})
		var encoded []any
		for i, e := range entries {
			if i > 0 && compareRedeemerKeys(entries[i-1].key, e.key) == 0 {
				return fmt.Errorf("duplicate redeemer %v", e.key)
			}
			if maxTag := conwayMaxRedeemerTag(era); e.key.Tag > maxTag {
				return fmt.Errorf("unsupported redeemer tag %d", e.key.Tag)
			}
			raw := e.value.Data.Cbor()
			if len(raw) == 0 {
				return errors.New("redeemer data has no CBOR encoding")
			}
			if e.value.ExUnits.Memory < 0 || e.value.ExUnits.Steps < 0 {
				return errors.New("negative redeemer execution units")
			}
			encoded = append(encoded, map[string]any{
				"validator":      redeemerPointer(e.key),
				"redeemer":       hex.EncodeToString(raw),
				"executionUnits": executionUnits(e.value.ExUnits),
			})
		}
		if len(encoded) > 0 {
			ret["redeemers"] = encoded
		}
	}
	return nil
}

func conwayMaxRedeemerTag(era uint) lcommon.RedeemerTag {
	if era >= dijkstra.EraIdDijkstra {
		return lcommon.RedeemerTagGuarding
	}
	if era >= conway.EraIdConway {
		return lcommon.RedeemerTagProposing
	}
	return lcommon.RedeemerTagReward
}

// sortedVkeyWitnesses orders witnesses as the ledger's Set (WitVKey) does:
// by the hash of the key, then by the hash of the signature. Exact
// duplicates collapse.
func sortedVkeyWitnesses(wits []lcommon.VkeyWitness) []lcommon.VkeyWitness {
	type keyed struct {
		keyHash lcommon.Blake2b224
		sigHash lcommon.Blake2b256
		wit     lcommon.VkeyWitness
	}
	items := make([]keyed, 0, len(wits))
	for _, w := range wits {
		items = append(items, keyed{
			keyHash: lcommon.Blake2b224Hash(w.Vkey),
			sigHash: lcommon.Blake2b256Hash(w.Signature),
			wit:     w,
		})
	}
	compare := func(a, b keyed) int {
		return cmp.Or(
			bytes.Compare(a.keyHash[:], b.keyHash[:]),
			bytes.Compare(a.sigHash[:], b.sigHash[:]),
		)
	}
	slices.SortFunc(items, compare)
	items = slices.CompactFunc(items, func(a, b keyed) bool {
		return compare(a, b) == 0
	})
	ret := make([]lcommon.VkeyWitness, 0, len(items))
	for _, item := range items {
		ret = append(ret, item.wit)
	}
	return ret
}

// sortedBootstrapWitnesses orders witnesses by their address root, the only
// field the ledger's Ord BootstrapWitness compares. Two witnesses for one
// root that differ elsewhere are a Set collision whose survivor cannot be
// told from here, so they are refused.
func sortedBootstrapWitnesses(
	wits []lcommon.BootstrapWitness,
) ([]lcommon.BootstrapWitness, error) {
	type keyed struct {
		root lcommon.Blake2b224
		wit  lcommon.BootstrapWitness
	}
	items := make([]keyed, 0, len(wits))
	for _, w := range wits {
		root, err := w.KeyHash()
		if err != nil {
			return nil, fmt.Errorf("bootstrap witness address root: %w", err)
		}
		items = append(items, keyed{root, w})
	}
	slices.SortStableFunc(items, func(a, b keyed) int {
		return bytes.Compare(a.root[:], b.root[:])
	})
	ret := make([]lcommon.BootstrapWitness, 0, len(items))
	for i, item := range items {
		if i > 0 && items[i-1].root == item.root {
			if !bytes.Equal(items[i-1].wit.Signature, item.wit.Signature) {
				return nil, errors.New(
					"conflicting bootstrap witnesses for one address root",
				)
			}
			continue
		}
		ret = append(ret, item.wit)
	}
	return ret, nil
}

func sortedHashes(hashes []lcommon.Blake2b224) []any {
	sorted := slices.Clone(hashes)
	slices.SortFunc(sorted, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	sorted = slices.Compact(sorted)
	ret := make([]any, 0, len(sorted))
	for _, hash := range sorted {
		ret = append(ret, hash.String())
	}
	return ret
}

// encodeTxScript renders a script as Ogmios does inside a transaction: by
// default it omits a native script's CBOR, which encodeScript always sets.
func encodeTxScript(script lcommon.Script) (map[string]any, error) {
	encoded, err := encodeScript(script)
	if err != nil {
		return nil, err
	}
	if encoded["language"] == "native" {
		delete(encoded, "cbor")
	}
	return encoded, nil
}

func encodeTxOutput(output lcommon.TransactionOutput) (map[string]any, error) {
	encoded, err := encodeTransactionOutput(output)
	if err != nil {
		return nil, err
	}
	if script, ok := encoded["script"].(map[string]any); ok &&
		script["language"] == "native" {
		delete(script, "cbor")
	}
	return encoded, nil
}

func encodeTxOutputs(outputs []lcommon.TransactionOutput) ([]any, error) {
	ret := make([]any, 0, len(outputs))
	for _, output := range outputs {
		encoded, err := encodeTxOutput(output)
		if err != nil {
			return nil, err
		}
		ret = append(ret, encoded)
	}
	return ret, nil
}

func encodeWithdrawals(
	withdrawals map[*lcommon.Address]*big.Int,
) (map[string]any, error) {
	ret := make(map[string]any, len(withdrawals))
	for addr, amount := range withdrawals {
		if addr == nil {
			return nil, errors.New("nil withdrawal account")
		}
		key := addr.String()
		if _, ok := ret[key]; ok {
			return nil, fmt.Errorf("duplicate withdrawal account %s", key)
		}
		ret[key] = lovelace(amount)
	}
	return ret, nil
}

func encodeMint(
	mint *lcommon.MultiAsset[lcommon.MultiAssetTypeMint],
) map[string]any {
	ret := map[string]any{}
	if mint == nil {
		return ret
	}
	for _, policy := range mint.Policies() {
		tokens := map[string]any{}
		for _, name := range mint.Assets(policy) {
			tokens[hex.EncodeToString(name)] = jsonInteger{
				mint.Asset(policy, name),
			}
		}
		if len(tokens) > 0 {
			ret[policy.String()] = tokens
		}
	}
	return ret
}

// encodeMetadataLabels renders metadata as Ogmios's MetadataNoSchema: each
// label's value as plain JSON when it has a JSON form, otherwise as the hex
// of its canonical CBOR.
func encodeMetadataLabels(
	md lcommon.TransactionMetadatum,
) (map[string]any, error) {
	ret := map[string]any{}
	if md == nil {
		return ret, nil
	}
	labels, ok := md.(lcommon.MetaMap)
	if !ok {
		if p, isPtr := md.(*lcommon.MetaMap); isPtr && p != nil {
			labels = *p
		} else {
			return nil, fmt.Errorf("metadata is a %s, not a map", md.TypeName())
		}
	}
	for _, pair := range labels.Pairs {
		label, ok := pair.Key.(lcommon.MetaInt)
		if !ok || label.Value == nil || label.Value.Sign() < 0 ||
			!label.Value.IsUint64() {
			return nil, errors.New(
				"metadata label is not a 64-bit unsigned integer",
			)
		}
		key := label.Value.String()
		if _, dup := ret[key]; dup {
			return nil, fmt.Errorf("duplicate metadata label %s", key)
		}
		value, representable, err := metadatumJSON(pair.Value, 0)
		if err != nil {
			return nil, err
		}
		if representable {
			ret[key] = map[string]any{"json": value}
			continue
		}
		raw, err := appendMetadatumCbor(nil, pair.Value, 0)
		if err != nil {
			return nil, err
		}
		ret[key] = map[string]any{"cbor": hex.EncodeToString(raw)}
	}
	return ret, nil
}

// metadatumJSON converts a metadatum to plain JSON, reporting false when it
// holds bytes or a map key that is neither an integer nor a string. A map
// whose keys render alike would need duplicate JSON keys, which an object
// here cannot carry, so it is refused.
func metadatumJSON(
	md lcommon.TransactionMetadatum,
	depth int,
) (any, bool, error) {
	if depth > maxNativeScriptDepth*16 {
		return nil, false, errors.New("metadata nested too deeply")
	}
	switch m := md.(type) {
	case lcommon.MetaInt:
		if m.Value == nil {
			return nil, false, errors.New("metadata integer has no value")
		}
		return jsonInteger{m.Value}, true, nil
	case lcommon.MetaText:
		return m.Value, true, nil
	case lcommon.MetaBytes:
		return nil, false, nil
	case lcommon.MetaList:
		ret := make([]any, 0, len(m.Items))
		for _, item := range m.Items {
			value, ok, err := metadatumJSON(item, depth+1)
			if err != nil || !ok {
				return nil, ok, err
			}
			ret = append(ret, value)
		}
		return ret, true, nil
	case lcommon.MetaMap:
		ret := make(map[string]any, len(m.Pairs))
		for _, pair := range m.Pairs {
			var key string
			switch k := pair.Key.(type) {
			case lcommon.MetaInt:
				if k.Value == nil {
					return nil, false, errors.New("metadata integer has no value")
				}
				key = k.Value.String()
			case lcommon.MetaText:
				key = k.Value
			default:
				return nil, false, nil
			}
			value, ok, err := metadatumJSON(pair.Value, depth+1)
			if err != nil || !ok {
				return nil, ok, err
			}
			if _, dup := ret[key]; dup {
				return nil, false, fmt.Errorf(
					"metadata map repeats JSON key %q",
					key,
				)
			}
			ret[key] = value
		}
		return ret, true, nil
	}
	return nil, false, fmt.Errorf("unsupported metadatum %T", md)
}

// appendMetadatumCbor writes the encoding the ledger's EncCBOR Metadatum
// produces: definite lengths and smallest heads, whatever the transaction
// itself used.
func appendMetadatumCbor(
	buf []byte,
	md lcommon.TransactionMetadatum,
	depth int,
) ([]byte, error) {
	if depth > maxNativeScriptDepth*16 {
		return nil, errors.New("metadata nested too deeply")
	}
	switch m := md.(type) {
	case lcommon.MetaInt:
		if m.Value == nil {
			return nil, errors.New("metadata integer has no value")
		}
		return appendCborInteger(buf, m.Value)
	case lcommon.MetaBytes:
		buf = appendCborHead(buf, 2, uint64(len(m.Value)))
		return append(buf, m.Value...), nil
	case lcommon.MetaText:
		buf = appendCborHead(buf, 3, uint64(len(m.Value)))
		return append(buf, m.Value...), nil
	case lcommon.MetaList:
		buf = appendCborHead(buf, 4, uint64(len(m.Items)))
		for _, item := range m.Items {
			var err error
			if buf, err = appendMetadatumCbor(buf, item, depth+1); err != nil {
				return nil, err
			}
		}
		return buf, nil
	case lcommon.MetaMap:
		buf = appendCborHead(buf, 5, uint64(len(m.Pairs)))
		for _, pair := range m.Pairs {
			var err error
			if buf, err = appendMetadatumCbor(buf, pair.Key, depth+1); err != nil {
				return nil, err
			}
			if buf, err = appendMetadatumCbor(buf, pair.Value, depth+1); err != nil {
				return nil, err
			}
		}
		return buf, nil
	}
	return nil, fmt.Errorf("unsupported metadatum %T", md)
}

func appendCborHead(buf []byte, major byte, arg uint64) []byte {
	m := major << 5
	be := binary.BigEndian.AppendUint64(nil, arg)
	switch {
	case arg < 24:
		return append(buf, m|be[7])
	case arg <= math.MaxUint8:
		return append(append(buf, m|24), be[7:]...)
	case arg <= math.MaxUint16:
		return append(append(buf, m|25), be[6:]...)
	case arg <= math.MaxUint32:
		return append(append(buf, m|26), be[4:]...)
	}
	return append(append(buf, m|27), be...)
}

// appendCborInteger encodes as cborg's encodeInteger for the range a ledger
// metadatum holds: a major type 0 or 1 head, magnitude at most 64 bits.
func appendCborInteger(buf []byte, n *big.Int) ([]byte, error) {
	if n.Sign() >= 0 {
		if !n.IsUint64() {
			return nil, errors.New("metadata integer exceeds 64 bits")
		}
		return appendCborHead(buf, 0, n.Uint64()), nil
	}
	magnitude := new(big.Int).Neg(n)
	magnitude.Sub(magnitude, big.NewInt(1))
	if !magnitude.IsUint64() {
		return nil, errors.New("metadata integer exceeds 64 bits")
	}
	return appendCborHead(buf, 1, magnitude.Uint64()), nil
}

func asMIR(
	cert lcommon.Certificate,
) (*lcommon.MoveInstantaneousRewardsCertificate, bool) {
	switch c := cert.(type) {
	case *lcommon.MoveInstantaneousRewardsCertificate:
		return c, c != nil
	case lcommon.MoveInstantaneousRewardsCertificate:
		return &c, true
	}
	return nil, false
}

func encodeMIR(
	mir *lcommon.MoveInstantaneousRewardsCertificate,
) (map[string]any, error) {
	pots := [2]string{"reserves", "treasury"}
	source := mir.Reward.Source
	if source > 1 {
		return nil, fmt.Errorf("invalid MIR source pot %d", source)
	}
	if mir.Reward.Rewards == nil {
		return map[string]any{
			"type":   "treasuryTransfer",
			"source": pots[source],
			"target": pots[1-source],
			"value":  lovelaceUint(mir.Reward.OtherPot),
		}, nil
	}
	withdrawals := make(map[string]any, len(mir.Reward.Rewards))
	for cred, delta := range mir.Reward.Rewards {
		if cred == nil || delta == nil {
			return nil, errors.New("incomplete MIR reward entry")
		}
		key := cred.Credential.String()
		if _, dup := withdrawals[key]; dup {
			return nil, fmt.Errorf("MIR rewards repeat credential hash %s", key)
		}
		withdrawals[key] = lovelace(delta)
	}
	return map[string]any{
		"type":        "treasuryWithdrawals",
		"withdrawals": withdrawals,
		"guardrails":  nil,
	}, nil
}

func certificateOf[T any](cert lcommon.Certificate) (*T, bool) {
	switch c := any(cert).(type) {
	case *T:
		return c, c != nil
	case T:
		return &c, true
	}
	return nil, false
}

// encodeShelleyCertificate renders a certificate of Shelley through Babbage.
func encodeShelleyCertificate(
	cert lcommon.Certificate,
) (map[string]any, error) {
	if c, ok := certificateOf[lcommon.StakeRegistrationCertificate](cert); ok {
		return credentialCertificate(
			"stakeCredentialRegistration", c.StakeCredential, nil,
		), nil
	}
	if c, ok := certificateOf[lcommon.StakeDeregistrationCertificate](cert); ok {
		return credentialCertificate(
			"stakeCredentialDeregistration", c.StakeCredential, nil,
		), nil
	}
	if c, ok := certificateOf[lcommon.StakeDelegationCertificate](cert); ok {
		if c.StakeCredential == nil {
			return nil, errors.New("stake delegation has no credential")
		}
		ret := credentialCertificate("stakeDelegation", *c.StakeCredential, nil)
		ret["stakePool"] = map[string]any{"id": poolID(c.PoolKeyHash)}
		return ret, nil
	}
	if c, ok := certificateOf[lcommon.GenesisKeyDelegationCertificate](cert); ok {
		return map[string]any{
			"type": "genesisDelegation",
			"delegate": map[string]any{
				"id": hex.EncodeToString(
					c.GenesisDelegateHash,
				),
				"vrfVerificationKeyHash": c.VrfKeyHash.String(),
			},
			"issuer": map[string]any{"id": hex.EncodeToString(c.GenesisHash)},
		}, nil
	}
	if ret, ok, err := encodePoolCertificate(cert); ok {
		return ret, err
	}
	return nil, fmt.Errorf("unsupported certificate %T before Conway", cert)
}

func credentialCertificate(
	kind string,
	cred lcommon.Credential,
	deposit *uint64,
) map[string]any {
	ret := encodeCredentialField("credential", cred)
	ret["type"] = kind
	if deposit != nil {
		ret["deposit"] = lovelaceUint(*deposit)
	}
	return ret
}

func encodePoolCertificate(
	cert lcommon.Certificate,
) (map[string]any, bool, error) {
	if c, ok := certificateOf[lcommon.PoolRetirementCertificate](cert); ok {
		return map[string]any{
			"type": "stakePoolRetirement",
			"stakePool": map[string]any{
				"id":              poolID(c.PoolKeyHash),
				"retirementEpoch": c.Epoch,
			},
		}, true, nil
	}
	c, ok := certificateOf[lcommon.PoolRegistrationCertificate](cert)
	if !ok {
		return nil, false, nil
	}
	pool, err := encodePoolParams(c)
	if err != nil {
		return nil, true, err
	}
	return map[string]any{
		"type":      "stakePoolRegistration",
		"stakePool": pool,
	}, true, nil
}

func encodePoolParams(
	c *lcommon.PoolRegistrationCertificate,
) (map[string]any, error) {
	margin, err := ratString(c.Margin.Rat)
	if err != nil {
		return nil, fmt.Errorf("pool margin: %w", err)
	}
	account, err := poolRewardAccount(c)
	if err != nil {
		return nil, err
	}
	relays := make([]any, 0, len(c.Relays))
	for _, relay := range c.Relays {
		encoded, err := encodeRelay(relay)
		if err != nil {
			return nil, err
		}
		relays = append(relays, encoded)
	}
	owners := make([]lcommon.Blake2b224, 0, len(c.PoolOwners))
	for _, owner := range c.PoolOwners {
		owners = append(owners, lcommon.Blake2b224(owner))
	}
	ret := map[string]any{
		"id":                     poolID(c.Operator),
		"vrfVerificationKeyHash": c.VrfKeyHash.String(),
		"pledge":                 lovelaceUint(c.Pledge),
		"cost":                   lovelaceUint(c.Cost),
		"margin":                 margin,
		"rewardAccount":          account,
		"owners":                 sortedHashes(owners),
		"relays":                 relays,
	}
	if c.PoolMetadata != nil {
		ret["metadata"] = map[string]any{
			"url":  c.PoolMetadata.Url,
			"hash": hex.EncodeToString(c.PoolMetadata.Hash),
		}
	}
	if c.LeiosKey != nil {
		ret["blsKey"] = map[string]any{
			"verificationKey":   hex.EncodeToString(c.LeiosKey.PublicKey),
			"proofOfPossession": hex.EncodeToString(c.LeiosKey.PossessionProof),
		}
	}
	return ret, nil
}

// poolRewardAccount rebuilds the reward account the certificate carried on
// the wire; gouroboros keeps its hash, credential kind and network apart.
func poolRewardAccount(c *lcommon.PoolRegistrationCertificate) (string, error) {
	network, known := c.RewardAccountNetworkId()
	if !known {
		return "", errors.New("pool reward account network is unknown")
	}
	cred := c.RewardAccountCredential()
	addrType := uint8(lcommon.AddressTypeNoneKey)
	if cred.CredType == lcommon.CredentialTypeScriptHash {
		addrType = lcommon.AddressTypeNoneScript
	}
	if network > math.MaxUint8 {
		return "", fmt.Errorf("invalid reward account network %d", network)
	}
	addr, err := lcommon.NewAddressFromParts(
		addrType,
		uint8(network),
		nil,
		cred.Credential.Bytes(),
	)
	if err != nil {
		return "", fmt.Errorf("pool reward account: %w", err)
	}
	return addr.String(), nil
}

func encodeRelay(relay lcommon.PoolRelay) (map[string]any, error) {
	ret := map[string]any{}
	switch relay.Type {
	case lcommon.PoolRelayTypeSingleHostAddress:
		ret["type"] = "ipAddress"
		if relay.Ipv4 != nil {
			ip := relay.Ipv4.To4()
			if ip == nil {
				return nil, errors.New("relay IPv4 address is malformed")
			}
			ret["ipv4"] = ip.String()
		}
		if relay.Ipv6 != nil {
			ip, err := ipv6String(*relay.Ipv6)
			if err != nil {
				return nil, err
			}
			ret["ipv6"] = ip
		}
	case lcommon.PoolRelayTypeSingleHostName,
		lcommon.PoolRelayTypeMultiHostName:
		if relay.Hostname == nil {
			return nil, errors.New("relay has no hostname")
		}
		ret["type"] = "hostname"
		ret["hostname"] = *relay.Hostname
		if relay.Type == lcommon.PoolRelayTypeMultiHostName {
			return ret, nil
		}
	default:
		return nil, fmt.Errorf("unknown relay type %d", relay.Type)
	}
	if relay.Port != nil {
		if *relay.Port > math.MaxUint16 {
			return nil, fmt.Errorf("relay port %d out of range", *relay.Port)
		}
		ret["port"] = *relay.Port
	}
	return ret, nil
}

// ipv6String formats an address as Data.IP's Show IPv6 does. Go prints an
// IPv4-mapped address in dotted form alone, Data.IP keeps the ::ffff:
// prefix.
func ipv6String(ip net.IP) (string, error) {
	if len(ip) != net.IPv6len {
		return "", errors.New("relay IPv6 address is malformed")
	}
	if v4 := ip.To4(); v4 != nil {
		return "::ffff:" + v4.String(), nil
	}
	return ip.String(), nil
}

// ratString renders a ratio as Ogmios's encodeRational, "numerator/
// denominator" in lowest terms, which the ledger's Ratio keeps.
func ratString(r *big.Rat) (string, error) {
	if r == nil {
		return "", errors.New("missing ratio")
	}
	return r.Num().String() + "/" + r.Denom().String(), nil
}

func optionalRat(r *cbor.Rat) (string, error) {
	if r == nil {
		return "", errors.New("missing ratio")
	}
	return ratString(r.Rat)
}

// encodeConwayCertificate renders one Conway certificate as the one or more
// certificates Ogmios lists for it: a combined registration and delegation
// becomes a registration followed by a delegation.
func encodeConwayCertificate(cert lcommon.Certificate) ([]any, error) {
	one := func(m map[string]any) ([]any, error) { return []any{m}, nil }
	registration := func(cred lcommon.Credential, deposit uint64) map[string]any {
		return credentialCertificate(
			"stakeCredentialRegistration",
			cred,
			&deposit,
		)
	}
	delegation := func(
		cred lcommon.Credential,
		pool *lcommon.PoolKeyHash,
		drep *lcommon.Drep,
	) (map[string]any, error) {
		ret := credentialCertificate("stakeDelegation", cred, nil)
		if pool != nil {
			ret["stakePool"] = map[string]any{"id": poolID(*pool)}
		}
		if drep != nil {
			encoded, err := encodeDRep(*drep)
			if err != nil {
				return nil, err
			}
			ret["delegateRepresentative"] = encoded
		}
		return ret, nil
	}
	if c, ok := certificateOf[lcommon.StakeRegistrationCertificate](cert); ok {
		return one(credentialCertificate(
			"stakeCredentialRegistration", c.StakeCredential, nil,
		))
	}
	if c, ok := certificateOf[lcommon.StakeDeregistrationCertificate](cert); ok {
		return one(credentialCertificate(
			"stakeCredentialDeregistration", c.StakeCredential, nil,
		))
	}
	if c, ok := certificateOf[lcommon.RegistrationCertificate](cert); ok {
		return one(registration(c.StakeCredential, c.Amount))
	}
	if c, ok := certificateOf[lcommon.DeregistrationCertificate](cert); ok {
		amount := c.Amount
		return one(credentialCertificate(
			"stakeCredentialDeregistration", c.StakeCredential, &amount,
		))
	}
	if c, ok := certificateOf[lcommon.StakeDelegationCertificate](cert); ok {
		if c.StakeCredential == nil {
			return nil, errors.New("stake delegation has no credential")
		}
		d, err := delegation(*c.StakeCredential, &c.PoolKeyHash, nil)
		if err != nil {
			return nil, err
		}
		return one(d)
	}
	if c, ok := certificateOf[lcommon.VoteDelegationCertificate](cert); ok {
		d, err := delegation(c.StakeCredential, nil, &c.Drep)
		if err != nil {
			return nil, err
		}
		return one(d)
	}
	if c, ok := certificateOf[lcommon.StakeVoteDelegationCertificate](cert); ok {
		d, err := delegation(c.StakeCredential, &c.PoolKeyHash, &c.Drep)
		if err != nil {
			return nil, err
		}
		return one(d)
	}
	if c, ok := certificateOf[lcommon.StakeRegistrationDelegationCertificate](cert); ok {
		d, err := delegation(c.StakeCredential, &c.PoolKeyHash, nil)
		if err != nil {
			return nil, err
		}
		return []any{registration(c.StakeCredential, c.Amount), d}, nil
	}
	if c, ok := certificateOf[lcommon.VoteRegistrationDelegationCertificate](cert); ok {
		d, err := delegation(c.StakeCredential, nil, &c.Drep)
		if err != nil {
			return nil, err
		}
		return []any{registration(c.StakeCredential, c.Amount), d}, nil
	}
	if c, ok := certificateOf[lcommon.StakeVoteRegistrationDelegationCertificate](cert); ok {
		d, err := delegation(c.StakeCredential, &c.PoolKeyHash, &c.Drep)
		if err != nil {
			return nil, err
		}
		return []any{registration(c.StakeCredential, c.Amount), d}, nil
	}
	if c, ok := certificateOf[lcommon.AuthCommitteeHotCertificate](cert); ok {
		delegate := encodeCredentialField("id", c.HotCredential)
		delegate["status"] = "authorized"
		return one(map[string]any{
			"type":     "constitutionalCommitteeDelegation",
			"member":   encodeCommitteeMember(c.ColdCredential),
			"delegate": delegate,
		})
	}
	if c, ok := certificateOf[lcommon.ResignCommitteeColdCertificate](cert); ok {
		ret := map[string]any{
			"type":   "constitutionalCommitteeRetirement",
			"member": encodeCommitteeMember(c.ColdCredential),
		}
		if c.Anchor != nil {
			ret["metadata"] = encodeAnchor(*c.Anchor)
		}
		return one(ret)
	}
	if c, ok := certificateOf[lcommon.RegistrationDrepCertificate](cert); ok {
		ret := map[string]any{
			"type":                   "delegateRepresentativeRegistration",
			"delegateRepresentative": encodeRegisteredDRep(c.DrepCredential),
			"deposit":                lovelaceUint(c.Amount),
		}
		if c.Anchor != nil {
			ret["metadata"] = encodeAnchor(*c.Anchor)
		}
		return one(ret)
	}
	if c, ok := certificateOf[lcommon.DeregistrationDrepCertificate](cert); ok {
		return one(map[string]any{
			"type":                   "delegateRepresentativeRetirement",
			"delegateRepresentative": encodeRegisteredDRep(c.DrepCredential),
			"deposit":                lovelaceUint(c.Amount),
		})
	}
	if c, ok := certificateOf[lcommon.UpdateDrepCertificate](cert); ok {
		var metadata any
		if c.Anchor != nil {
			metadata = encodeAnchor(*c.Anchor)
		}
		return one(map[string]any{
			"type":                   "delegateRepresentativeUpdate",
			"delegateRepresentative": encodeRegisteredDRep(c.DrepCredential),
			"metadata":               metadata,
		})
	}
	if ret, ok, err := encodePoolCertificate(cert); ok {
		if err != nil {
			return nil, err
		}
		return one(ret)
	}
	return nil, fmt.Errorf("unsupported certificate %T in Conway", cert)
}

func encodeDRep(drep lcommon.Drep) (map[string]any, error) {
	switch drep.Type {
	case lcommon.DrepTypeAddrKeyHash, lcommon.DrepTypeScriptHash:
		if len(drep.Credential) != lcommon.Blake2b224Size {
			return nil, errors.New("delegate representative hash is malformed")
		}
		credType := uint(lcommon.CredentialTypeAddrKeyHash)
		if drep.Type == lcommon.DrepTypeScriptHash {
			credType = lcommon.CredentialTypeScriptHash
		}
		return encodeRegisteredDRep(lcommon.Credential{
			CredType:   credType,
			Credential: lcommon.NewBlake2b224(drep.Credential),
		}), nil
	case lcommon.DrepTypeAbstain:
		return map[string]any{"type": "abstain"}, nil
	case lcommon.DrepTypeNoConfidence:
		return map[string]any{"type": "noConfidence"}, nil
	}
	return nil, fmt.Errorf("unknown delegate representative type %d", drep.Type)
}

func encodeAnchor(anchor lcommon.GovAnchor) map[string]any {
	return map[string]any{
		"url":  anchor.Url,
		"hash": hex.EncodeToString(anchor.DataHash[:]),
	}
}

func encodeProposalProcedure(
	proposal lcommon.ProposalProcedure,
) (map[string]any, error) {
	if proposal == nil {
		return nil, errors.New("nil proposal procedure")
	}
	action, err := encodeGovAction(proposal.GovAction())
	if err != nil {
		return nil, err
	}
	account := proposal.RewardAccount()
	return map[string]any{
		"deposit":       lovelaceUint(proposal.Deposit()),
		"returnAccount": account.String(),
		"metadata":      encodeAnchor(proposal.Anchor()),
		"action":        action,
	}, nil
}

func guardrails(hash []byte) (any, error) {
	if hash == nil {
		return nil, nil
	}
	if len(hash) != lcommon.Blake2b224Size {
		return nil, errors.New("guardrails script hash is malformed")
	}
	return map[string]any{"hash": hex.EncodeToString(hash)}, nil
}

func withAncestor(ret map[string]any, id *lcommon.GovActionId) map[string]any {
	if id != nil {
		ret["ancestor"] = encodeGovActionID(*id)
	}
	return ret
}

func encodeGovAction(action lcommon.GovAction) (map[string]any, error) {
	switch a := action.(type) {
	case *dijkstra.DijkstraParameterChangeGovAction:
		params, err := encodeDijkstraPParamsUpdate(&a.ParamUpdate)
		if err != nil {
			return nil, err
		}
		rails, err := guardrails(a.PolicyHash)
		if err != nil {
			return nil, err
		}
		return withAncestor(map[string]any{
			"type":       "protocolParametersUpdate",
			"parameters": params,
			"guardrails": rails,
		}, a.ActionId), nil
	case *conway.ConwayParameterChangeGovAction:
		params, err := encodeConwayPParamsUpdate(&a.ParamUpdate)
		if err != nil {
			return nil, err
		}
		rails, err := guardrails(a.PolicyHash)
		if err != nil {
			return nil, err
		}
		return withAncestor(map[string]any{
			"type":       "protocolParametersUpdate",
			"parameters": params,
			"guardrails": rails,
		}, a.ActionId), nil
	case *lcommon.HardForkInitiationGovAction:
		return withAncestor(map[string]any{
			"type": "hardForkInitiation",
			"version": map[string]any{
				"major": a.ProtocolVersion.Major,
				"minor": a.ProtocolVersion.Minor,
			},
		}, a.ActionId), nil
	case *lcommon.TreasuryWithdrawalGovAction:
		withdrawals := make(map[string]any, len(a.Withdrawals))
		for addr, amount := range a.Withdrawals {
			if addr == nil {
				return nil, errors.New("nil treasury withdrawal account")
			}
			key := addr.String()
			if _, dup := withdrawals[key]; dup {
				return nil, fmt.Errorf("duplicate withdrawal account %s", key)
			}
			withdrawals[key] = lovelaceUint(amount)
		}
		rails, err := guardrails(a.PolicyHash)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":        "treasuryWithdrawals",
			"withdrawals": withdrawals,
			"guardrails":  rails,
		}, nil
	case *lcommon.UpdateCommitteeGovAction:
		return encodeUpdateCommittee(a)
	case *lcommon.NewConstitutionGovAction:
		rails, err := guardrails(a.Constitution.ScriptHash)
		if err != nil {
			return nil, err
		}
		return withAncestor(map[string]any{
			"type":       "constitution",
			"metadata":   encodeAnchor(a.Constitution.Anchor),
			"guardrails": rails,
		}, a.ActionId), nil
	case *lcommon.NoConfidenceGovAction:
		return withAncestor(map[string]any{
			"type": "noConfidence",
		}, a.ActionId), nil
	case *lcommon.InfoGovAction:
		return map[string]any{"type": "information"}, nil
	}
	return nil, fmt.Errorf("unsupported governance action %T", action)
}

// compareCredentials follows the ledger's derived Ord Credential, whose
// script-hash constructor comes before the key-hash one.
func compareCredentials(a, b lcommon.Credential) int {
	rank := func(c lcommon.Credential) int {
		if c.CredType == lcommon.CredentialTypeScriptHash {
			return 0
		}
		return 1
	}
	return cmp.Or(
		cmp.Compare(rank(a), rank(b)),
		bytes.Compare(a.Credential[:], b.Credential[:]),
	)
}

func encodeUpdateCommittee(
	a *lcommon.UpdateCommitteeGovAction,
) (map[string]any, error) {
	removed := slices.Clone(a.Credentials)
	slices.SortFunc(removed, compareCredentials)
	removed = slices.CompactFunc(removed, func(x, y lcommon.Credential) bool {
		return compareCredentials(x, y) == 0
	})
	removedJSON := make([]any, 0, len(removed))
	for _, cred := range removed {
		removedJSON = append(removedJSON, encodeCommitteeMember(cred))
	}
	type member struct {
		cred  lcommon.Credential
		epoch uint64
	}
	added := make([]member, 0, len(a.CredEpochs))
	for cred, epoch := range a.CredEpochs {
		if cred == nil {
			return nil, errors.New("nil committee member")
		}
		added = append(added, member{*cred, epoch})
	}
	slices.SortFunc(added, func(x, y member) int {
		return compareCredentials(x.cred, y.cred)
	})
	addedJSON := make([]any, 0, len(added))
	for i, m := range added {
		if i > 0 && compareCredentials(added[i-1].cred, m.cred) == 0 {
			return nil, errors.New("duplicate committee member")
		}
		entry := encodeCommitteeMember(m.cred)
		entry["mandate"] = map[string]any{"epoch": m.epoch}
		addedJSON = append(addedJSON, entry)
	}
	quorum, err := ratString(a.Quorum.Rat)
	if err != nil {
		return nil, fmt.Errorf("committee quorum: %w", err)
	}
	return withAncestor(map[string]any{
		"type": "constitutionalCommittee",
		"members": map[string]any{
			"added":   addedJSON,
			"removed": removedJSON,
		},
		"quorum": quorum,
	}, a.ActionId), nil
}

// compareVoters follows the ledger's derived Ord Voter: committee members,
// then delegate representatives, then stake pools, each credential kind
// ordered script before key.
func compareVoters(a, b lcommon.Voter) int {
	rank := func(v lcommon.Voter) (int, int) {
		switch v.Type {
		case lcommon.VoterTypeConstitutionalCommitteeHotScriptHash:
			return 0, 0
		case lcommon.VoterTypeConstitutionalCommitteeHotKeyHash:
			return 0, 1
		case lcommon.VoterTypeDRepScriptHash:
			return 1, 0
		case lcommon.VoterTypeDRepKeyHash:
			return 1, 1
		}
		return 2, 0
	}
	ra, ka := rank(a)
	rb, kb := rank(b)
	return cmp.Or(
		cmp.Compare(ra, rb),
		cmp.Compare(ka, kb),
		bytes.Compare(a.Hash[:], b.Hash[:]),
	)
}

func compareGovActionIDs(a, b lcommon.GovActionId) int {
	return cmp.Or(
		bytes.Compare(a.TransactionId[:], b.TransactionId[:]),
		cmp.Compare(a.GovActionIdx, b.GovActionIdx),
	)
}

func encodeVotingProcedures(
	procedures lcommon.VotingProcedures,
) ([]any, error) {
	type vote struct {
		voter     lcommon.Voter
		id        lcommon.GovActionId
		procedure lcommon.VotingProcedure
	}
	var votes []vote
	for voter, byAction := range procedures {
		if voter == nil {
			return nil, errors.New("nil voter")
		}
		for id, procedure := range byAction {
			if id == nil {
				return nil, errors.New("nil governance action id")
			}
			votes = append(votes, vote{*voter, *id, procedure})
		}
	}
	slices.SortFunc(votes, func(a, b vote) int {
		return cmp.Or(
			compareVoters(a.voter, b.voter),
			compareGovActionIDs(a.id, b.id),
		)
	})
	ret := make([]any, 0, len(votes))
	for i, v := range votes {
		if i > 0 && compareVoters(votes[i-1].voter, v.voter) == 0 &&
			compareGovActionIDs(votes[i-1].id, v.id) == 0 {
			return nil, errors.New("duplicate vote")
		}
		issuer, ok := encodeVoter(v.voter)
		if !ok {
			return nil, fmt.Errorf("unknown voter type %d", v.voter.Type)
		}
		var choice string
		switch v.procedure.Vote {
		case lcommon.GovVoteNo:
			choice = "no"
		case lcommon.GovVoteYes:
			choice = "yes"
		case lcommon.GovVoteAbstain:
			choice = "abstain"
		default:
			return nil, fmt.Errorf("unknown vote %d", v.procedure.Vote)
		}
		entry := map[string]any{
			"proposal": encodeGovActionID(v.id),
			"issuer":   issuer,
			"vote":     choice,
		}
		if v.procedure.Anchor != nil {
			entry["metadata"] = encodeAnchor(*v.procedure.Anchor)
		}
		ret = append(ret, entry)
	}
	return ret, nil
}

// legacyPParams gathers the optional fields of a Shelley-to-Babbage
// protocol-parameter update.
type legacyPParams struct {
	minFeeA, minFeeB, maxBlockBodySize, maxTxSize, maxBlockHeaderSize *uint
	keyDeposit, poolDeposit, maxEpoch, nOpt, minUtxoValue             *uint
	a0, rho, tau, d                                                   *cbor.Rat
	extraEntropy                                                      *lcommon.Nonce
	version                                                           *lcommon.ProtocolParametersProtocolVersion
	minPoolCost, adaPerUtxo                                           *uint64
	costModels                                                        map[uint][]int64
	prices                                                            *lcommon.ExUnitPrice
	maxTxExUnits, maxBlockExUnits                                     *lcommon.ExUnits
	maxValueSize, collateralPercentage, maxCollateralInputs           *uint
}

func legacyPParamsOf(
	update lcommon.ProtocolParameterUpdate,
) (legacyPParams, error) {
	switch u := update.(type) {
	case shelley.ShelleyProtocolParameterUpdate:
		return legacyPParams{
			minFeeA: u.MinFeeA, minFeeB: u.MinFeeB,
			maxBlockBodySize: u.MaxBlockBodySize, maxTxSize: u.MaxTxSize,
			maxBlockHeaderSize: u.MaxBlockHeaderSize,
			keyDeposit:         u.KeyDeposit, poolDeposit: u.PoolDeposit,
			maxEpoch: u.MaxEpoch, nOpt: u.NOpt, a0: u.A0, rho: u.Rho,
			tau: u.Tau, d: u.Decentralization, extraEntropy: u.ExtraEntropy,
			version: u.ProtocolVersion, minUtxoValue: u.MinUtxoValue,
			minPoolCost: u.MinPoolCost,
		}, nil
	case *shelley.ShelleyProtocolParameterUpdate:
		if u == nil {
			return legacyPParams{}, fmt.Errorf(
				"nil %T protocol parameter update", u,
			)
		}
		return legacyPParamsOf(*u)
	case mary.MaryProtocolParameterUpdate:
		return legacyPParams{
			minFeeA: u.MinFeeA, minFeeB: u.MinFeeB,
			maxBlockBodySize: u.MaxBlockBodySize, maxTxSize: u.MaxTxSize,
			maxBlockHeaderSize: u.MaxBlockHeaderSize,
			keyDeposit:         u.KeyDeposit, poolDeposit: u.PoolDeposit,
			maxEpoch: u.MaxEpoch, nOpt: u.NOpt, a0: u.A0, rho: u.Rho,
			tau: u.Tau, d: u.Decentralization, extraEntropy: u.ExtraEntropy,
			version: u.ProtocolVersion, minUtxoValue: u.MinUtxoValue,
			minPoolCost: u.MinPoolCost,
		}, nil
	case *mary.MaryProtocolParameterUpdate:
		if u == nil {
			return legacyPParams{}, fmt.Errorf(
				"nil %T protocol parameter update", u,
			)
		}
		return legacyPParamsOf(*u)
	case alonzo.AlonzoProtocolParameterUpdate:
		if u.MinUtxoValue != nil {
			return legacyPParams{}, errors.New(
				"alonzo update sets the retired minimum UTxO value",
			)
		}
		return legacyPParams{
			minFeeA: u.MinFeeA, minFeeB: u.MinFeeB,
			maxBlockBodySize: u.MaxBlockBodySize, maxTxSize: u.MaxTxSize,
			maxBlockHeaderSize: u.MaxBlockHeaderSize,
			keyDeposit:         u.KeyDeposit, poolDeposit: u.PoolDeposit,
			maxEpoch: u.MaxEpoch, nOpt: u.NOpt, a0: u.A0, rho: u.Rho,
			tau: u.Tau, d: u.Decentralization, extraEntropy: u.ExtraEntropy,
			version: u.ProtocolVersion, minPoolCost: u.MinPoolCost,
			adaPerUtxo: u.AdaPerUtxoByte, costModels: u.CostModels,
			prices: u.ExecutionCosts, maxTxExUnits: u.MaxTxExUnits,
			maxBlockExUnits: u.MaxBlockExUnits, maxValueSize: u.MaxValueSize,
			collateralPercentage: u.CollateralPercentage,
			maxCollateralInputs:  u.MaxCollateralInputs,
		}, nil
	case *alonzo.AlonzoProtocolParameterUpdate:
		if u == nil {
			return legacyPParams{}, fmt.Errorf(
				"nil %T protocol parameter update", u,
			)
		}
		return legacyPParamsOf(*u)
	case babbage.BabbageProtocolParameterUpdate:
		return legacyPParams{
			minFeeA: u.MinFeeA, minFeeB: u.MinFeeB,
			maxBlockBodySize: u.MaxBlockBodySize, maxTxSize: u.MaxTxSize,
			maxBlockHeaderSize: u.MaxBlockHeaderSize,
			keyDeposit:         u.KeyDeposit, poolDeposit: u.PoolDeposit,
			maxEpoch: u.MaxEpoch, nOpt: u.NOpt, a0: u.A0, rho: u.Rho,
			tau: u.Tau, version: u.ProtocolVersion, minPoolCost: u.MinPoolCost,
			adaPerUtxo: u.AdaPerUtxoByte, costModels: u.CostModels,
			prices: u.ExecutionCosts, maxTxExUnits: u.MaxTxExUnits,
			maxBlockExUnits: u.MaxBlockExUnits, maxValueSize: u.MaxValueSize,
			collateralPercentage: u.CollateralPercentage,
			maxCollateralInputs:  u.MaxCollateralInputs,
		}, nil
	case *babbage.BabbageProtocolParameterUpdate:
		if u == nil {
			return legacyPParams{}, fmt.Errorf(
				"nil %T protocol parameter update", u,
			)
		}
		return legacyPParamsOf(*u)
	}
	return legacyPParams{}, fmt.Errorf(
		"unsupported protocol parameter update %T",
		update,
	)
}

// encodeLegacyPParamsUpdate renders an update-system proposal as Ogmios's
// encodePParamsUpdate: a version change becomes its own hardForkInitiation
// action, ahead of a protocolParametersUpdate holding any other field.
func encodeLegacyPParamsUpdate(
	update lcommon.ProtocolParameterUpdate,
	era uint,
) ([]any, error) {
	u, err := legacyPParamsOf(update)
	if err != nil {
		return nil, err
	}
	params := map[string]any{}
	var errs []error
	setUint := func(key string, v *uint, wrap func(uint64) any) {
		if v != nil {
			params[key] = wrap(uint64(*v))
		}
	}
	setRat := func(key string, v *cbor.Rat) {
		if v != nil {
			s, err := optionalRat(v)
			errs = append(errs, err)
			params[key] = s
		}
	}
	plain := func(n uint64) any { return n }
	coin := func(n uint64) any { return lovelaceUint(n) }
	size := func(n uint64) any { return map[string]any{"bytes": n} }

	setUint("minFeeCoefficient", u.minFeeA, plain)
	setUint("minFeeConstant", u.minFeeB, coin)
	setUint("maxBlockBodySize", u.maxBlockBodySize, size)
	setUint("maxBlockHeaderSize", u.maxBlockHeaderSize, size)
	setUint("maxTransactionSize", u.maxTxSize, size)
	setUint("stakeCredentialDeposit", u.keyDeposit, coin)
	setUint("stakePoolDeposit", u.poolDeposit, coin)
	setUint("stakePoolRetirementEpochBound", u.maxEpoch, plain)
	setUint("desiredNumberOfStakePools", u.nOpt, plain)
	setRat("stakePoolPledgeInfluence", u.a0)
	setRat("monetaryExpansion", u.rho)
	setRat("treasuryExpansion", u.tau)
	if era < babbage.EraIdBabbage {
		setRat("federatedBlockProductionRatio", u.d)
		if u.extraEntropy != nil {
			nonce, err := encodeNonce(*u.extraEntropy)
			errs = append(errs, err)
			params["extraEntropy"] = nonce
		}
	} else if u.d != nil || u.extraEntropy != nil {
		errs = append(errs, errors.New("babbage update sets a retired field"))
	}
	if u.minPoolCost != nil {
		params["minStakePoolCost"] = lovelaceUint(*u.minPoolCost)
	}
	if era < alonzo.EraIdAlonzo {
		setUint("minUtxoDepositConstant", u.minUtxoValue, coin)
	} else {
		if u.adaPerUtxo != nil {
			coefficient := *u.adaPerUtxo
			// Alonzo prices UTxO entries per 8-byte word; Ogmios reports
			// the per-byte figure.
			if era == alonzo.EraIdAlonzo {
				coefficient /= 8
			}
			params["minUtxoDepositCoefficient"] = coefficient
		}
		if u.costModels != nil {
			models, err := encodeCostModels(u.costModels, era)
			errs = append(errs, err)
			params["plutusCostModels"] = models
		}
		if u.prices != nil {
			prices, err := encodePrices(*u.prices)
			errs = append(errs, err)
			params["scriptExecutionPrices"] = prices
		}
		if u.maxTxExUnits != nil {
			params["maxExecutionUnitsPerTransaction"] = executionUnits(*u.maxTxExUnits)
		}
		if u.maxBlockExUnits != nil {
			params["maxExecutionUnitsPerBlock"] = executionUnits(*u.maxBlockExUnits)
		}
		setUint("maxValueSize", u.maxValueSize, size)
		setUint("collateralPercentage", u.collateralPercentage, plain)
		setUint("maxCollateralInputs", u.maxCollateralInputs, plain)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	var actions []any
	if u.version != nil {
		actions = append(actions, map[string]any{
			"type": "hardForkInitiation",
			"version": map[string]any{
				"major": u.version.Major,
				"minor": u.version.Minor,
			},
		})
		if len(params) == 0 {
			return actions, nil
		}
	}
	proposal := map[string]any{
		"type":       "protocolParametersUpdate",
		"parameters": params,
	}
	// Only the Shelley-era encoder writes a null guardrails field.
	if era < alonzo.EraIdAlonzo {
		proposal["guardrails"] = nil
	}
	return append(actions, proposal), nil
}

func encodeNonce(nonce lcommon.Nonce) (string, error) {
	switch nonce.Type {
	case lcommon.NonceTypeNeutral:
		return "neutral", nil
	case lcommon.NonceTypeNonce:
		return hex.EncodeToString(nonce.Value[:]), nil
	}
	return "", fmt.Errorf("unknown nonce type %d", nonce.Type)
}

// encodeCostModels keys cost models by language. A language the era does
// not know would land in the ledger's unknown-language set, which Ogmios
// does not print, so it is refused rather than guessed at.
func encodeCostModels(
	models map[uint][]int64,
	era uint,
) (map[string]any, error) {
	known := uint(1)
	switch {
	case era >= dijkstra.EraIdDijkstra:
		known = 4
	case era >= conway.EraIdConway:
		known = 3
	case era >= babbage.EraIdBabbage:
		known = 2
	}
	ret := make(map[string]any, len(models))
	for version, params := range models {
		language, ok := plutusLanguage(version)
		if !ok || version >= known {
			return nil, fmt.Errorf(
				"cost model for unknown language %d",
				version,
			)
		}
		values := make([]any, 0, len(params))
		for _, p := range params {
			values = append(values, p)
		}
		ret[language] = values
	}
	return ret, nil
}

func encodePrices(prices lcommon.ExUnitPrice) (map[string]any, error) {
	memory, err := optionalRat(prices.MemPrice)
	if err != nil {
		return nil, err
	}
	cpu, err := optionalRat(prices.StepPrice)
	if err != nil {
		return nil, err
	}
	return map[string]any{"memory": memory, "cpu": cpu}, nil
}

func encodeConwayPParamsUpdate(
	u *conway.ConwayProtocolParameterUpdate,
) (map[string]any, error) {
	if u.ProtocolVersion != nil {
		return nil, errors.New(
			"conway parameter change sets the protocol version",
		)
	}
	params := map[string]any{}
	var errs []error
	plain := func(key string, v *uint) {
		if v != nil {
			params[key] = *v
		}
	}
	coinUint := func(key string, v *uint) {
		if v != nil {
			params[key] = lovelaceUint(uint64(*v))
		}
	}
	coin64 := func(key string, v *uint64) {
		if v != nil {
			params[key] = lovelaceUint(*v)
		}
	}
	size := func(key string, v *uint) {
		if v != nil {
			params[key] = map[string]any{"bytes": *v}
		}
	}
	rat := func(key string, v *cbor.Rat) {
		if v != nil {
			s, err := optionalRat(v)
			errs = append(errs, err)
			params[key] = s
		}
	}
	epochs := func(key string, v *uint64) {
		if v != nil {
			params[key] = *v
		}
	}
	plain("minFeeCoefficient", u.MinFeeA)
	coinUint("minFeeConstant", u.MinFeeB)
	if u.MinFeeRefScriptCostPerByte != nil {
		if u.MinFeeRefScriptCostPerByte.Rat == nil {
			errs = append(errs, errors.New("missing reference script fee"))
		} else {
			params["minFeeReferenceScripts"] = map[string]any{
				"base":       haskellDouble{u.MinFeeRefScriptCostPerByte.Rat},
				"range":      25600,
				"multiplier": haskellDouble{big.NewRat(12, 10)},
			}
		}
	}
	size("maxBlockBodySize", u.MaxBlockBodySize)
	size("maxBlockHeaderSize", u.MaxBlockHeaderSize)
	size("maxTransactionSize", u.MaxTxSize)
	coinUint("stakeCredentialDeposit", u.KeyDeposit)
	coinUint("stakePoolDeposit", u.PoolDeposit)
	plain("stakePoolRetirementEpochBound", u.MaxEpoch)
	plain("desiredNumberOfStakePools", u.NOpt)
	rat("stakePoolPledgeInfluence", u.A0)
	rat("monetaryExpansion", u.Rho)
	rat("treasuryExpansion", u.Tau)
	coin64("minStakePoolCost", u.MinPoolCost)
	if u.AdaPerUtxoByte != nil {
		params["minUtxoDepositCoefficient"] = *u.AdaPerUtxoByte
	}
	if u.CostModels != nil {
		models, err := encodeCostModels(u.CostModels, conway.EraIdConway)
		errs = append(errs, err)
		params["plutusCostModels"] = models
	}
	if u.ExecutionCosts != nil {
		prices, err := encodePrices(*u.ExecutionCosts)
		errs = append(errs, err)
		params["scriptExecutionPrices"] = prices
	}
	if u.MaxTxExUnits != nil {
		params["maxExecutionUnitsPerTransaction"] = executionUnits(
			*u.MaxTxExUnits,
		)
	}
	if u.MaxBlockExUnits != nil {
		params["maxExecutionUnitsPerBlock"] = executionUnits(*u.MaxBlockExUnits)
	}
	size("maxValueSize", u.MaxValueSize)
	plain("collateralPercentage", u.CollateralPercentage)
	plain("maxCollateralInputs", u.MaxCollateralInputs)
	if t := u.PoolVotingThresholds; t != nil {
		var r [5]string
		for i, v := range []cbor.Rat{
			t.MotionNoConfidence, t.CommitteeNormal, t.CommitteeNoConfidence,
			t.HardForkInitiation, t.PpSecurityGroup,
		} {
			s, err := ratString(v.Rat)
			errs = append(errs, err)
			r[i] = s
		}
		params["stakePoolVotingThresholds"] = map[string]any{
			"noConfidence": r[0],
			"constitutionalCommittee": map[string]any{
				"default":             r[1],
				"stateOfNoConfidence": r[2],
			},
			"hardForkInitiation": r[3],
			"protocolParametersUpdate": map[string]any{
				"security": r[4],
			},
		}
	}
	if t := u.DRepVotingThresholds; t != nil {
		var r [10]string
		for i, v := range []cbor.Rat{
			t.MotionNoConfidence, t.CommitteeNormal, t.CommitteeNoConfidence,
			t.UpdateToConstitution, t.HardForkInitiation, t.PpNetworkGroup,
			t.PpEconomicGroup, t.PpTechnicalGroup, t.PpGovGroup,
			t.TreasuryWithdrawal,
		} {
			s, err := ratString(v.Rat)
			errs = append(errs, err)
			r[i] = s
		}
		params["delegateRepresentativeVotingThresholds"] = map[string]any{
			"noConfidence": r[0],
			"constitutionalCommittee": map[string]any{
				"default":             r[1],
				"stateOfNoConfidence": r[2],
			},
			"constitution":       r[3],
			"hardForkInitiation": r[4],
			"protocolParametersUpdate": map[string]any{
				"network":    r[5],
				"economic":   r[6],
				"technical":  r[7],
				"governance": r[8],
			},
			"treasuryWithdrawals": r[9],
		}
	}
	plain("constitutionalCommitteeMinSize", u.MinCommitteeSize)
	epochs("constitutionalCommitteeMaxTermLength", u.CommitteeTermLimit)
	epochs("governanceActionLifetime", u.GovActionValidityPeriod)
	coin64("governanceActionDeposit", u.GovActionDeposit)
	coin64("delegateRepresentativeDeposit", u.DRepDeposit)
	epochs("delegateRepresentativeMaxIdleTime", u.DRepInactivityPeriod)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return params, nil
}

// haskellDouble is a JSON number formatted as aeson formats a Double, which
// follows Haskell's show: shortest round-trip digits, always a fractional
// part, and exponent notation outside [0.1, 10^7).
type haskellDouble struct{ value *big.Rat }

func (d haskellDouble) MarshalJSON() ([]byte, error) {
	f, _ := d.value.Float64()
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return []byte("null"), nil
	}
	if f == 0 {
		return []byte("0.0"), nil
	}
	sign := ""
	if f < 0 {
		sign = "-"
		f = -f
	}
	// digits d1d2...dn and exponent e such that f = 0.d1d2...dn * 10^e.
	mantissa := strconv.FormatFloat(f, 'e', -1, 64)
	parts := strings.SplitN(mantissa, "e", 2)
	digits := strings.Replace(parts[0], ".", "", 1)
	exp10, err := strconv.Atoi(parts[1])
	if err != nil {
		return nil, err
	}
	e := exp10 + 1
	var out string
	if f >= 0.1 && f < 1e7 {
		switch {
		case e <= 0:
			out = "0." + strings.Repeat("0", -e) + digits
		case e >= len(digits):
			out = digits + strings.Repeat("0", e-len(digits)) + ".0"
		default:
			out = digits[:e] + "." + digits[e:]
		}
	} else {
		frac := digits[1:]
		if frac == "" {
			frac = "0"
		}
		out = digits[:1] + "." + frac + "e" + strconv.Itoa(e-1)
	}
	return []byte(sign + out), nil
}

// encodeByronTransaction renders a Byron transaction as Ogmios's
// encodeATxAux. Byron inputs and witnesses are lists, so they keep the
// transaction's order.
func encodeByronTransaction(tx gledger.Transaction) (map[string]any, error) {
	raw := tx.Cbor()
	if len(raw) == 0 {
		return nil, errors.New("transaction has no CBOR encoding")
	}
	var items []cbor.RawMessage
	if _, err := cbor.Decode(raw, &items); err != nil || len(items) != 2 {
		return nil, errors.New("malformed byron transaction envelope")
	}
	var witnesses []cbor.RawMessage
	if _, err := cbor.Decode(items[1], &witnesses); err != nil {
		return nil, fmt.Errorf("decode byron witnesses: %w", err)
	}
	signatories := make([]any, 0, len(witnesses))
	for i, w := range witnesses {
		encoded, err := encodeByronWitness(w)
		if err != nil {
			return nil, fmt.Errorf("byron witness %d: %w", i, err)
		}
		signatories = append(signatories, encoded)
	}
	inputs := tx.Inputs()
	refs := make([]any, 0, len(inputs))
	for _, input := range inputs {
		refs = append(refs, encodeOutputReference(input))
	}
	outputs, err := encodeTxOutputs(tx.Outputs())
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"id":          tx.Hash().String(),
		"spends":      "inputs",
		"inputs":      refs,
		"outputs":     outputs,
		"signatories": signatories,
	}, nil
}

// encodeByronWitness renders a TxInWitness: an extended verification key is
// split into its key and chain code, a redeem key is printed whole.
func encodeByronWitness(raw cbor.RawMessage) (map[string]any, error) {
	var outer []cbor.RawMessage
	if _, err := cbor.Decode(raw, &outer); err != nil || len(outer) != 2 {
		return nil, errors.New("malformed witness")
	}
	var kind uint64
	if _, err := cbor.Decode(outer[0], &kind); err != nil {
		return nil, errors.New("malformed witness kind")
	}
	var wrapped cbor.WrappedCbor
	if _, err := cbor.Decode(outer[1], &wrapped); err != nil {
		return nil, errors.New("malformed witness payload")
	}
	var fields [][]byte
	if _, err := cbor.Decode(wrapped.Bytes(), &fields); err != nil ||
		len(fields) != 2 {
		return nil, errors.New("malformed witness fields")
	}
	key, signature := fields[0], fields[1]
	switch kind {
	case 0:
		if len(key) != 64 {
			return nil, errors.New("malformed extended verification key")
		}
		return map[string]any{
			"key":       hex.EncodeToString(key[:32]),
			"chainCode": hex.EncodeToString(key[32:]),
			"signature": hex.EncodeToString(signature),
		}, nil
	case 2:
		return map[string]any{
			"key":       hex.EncodeToString(key),
			"signature": hex.EncodeToString(signature),
		}, nil
	}
	return nil, fmt.Errorf("unsupported witness kind %d", kind)
}

// dijkstraBody is the part of a top-level or sub-transaction body that
// Ogmios encodes alike.
type dijkstraBody interface {
	Inputs() []lcommon.TransactionInput
	ReferenceInputs() []lcommon.TransactionInput
	Outputs() []lcommon.TransactionOutput
	Certificates() []lcommon.Certificate
	Withdrawals() map[*lcommon.Address]*big.Int
	AssetMint() *lcommon.MultiAsset[lcommon.MultiAssetTypeMint]
	RequiredSigners() []lcommon.Blake2b224
	GuardingCredentials() []lcommon.Credential
	ScriptDataHash() *lcommon.Blake2b256
	ProposalProcedures() []lcommon.ProposalProcedure
	VotingProcedures() lcommon.VotingProcedures
	Donation() *big.Int
	TTL() uint64
	ValidityIntervalStart() uint64
}

// decodeDijkstraEnvelope splits a Dijkstra transaction into its body map and
// auxiliary data. A top-level transaction is [body, witnesses, auxiliary
// data], optionally with the is_valid flag before the auxiliary data (as
// submitted) or after it (as in a block); a sub-transaction never has one.
func decodeDijkstraEnvelope(raw []byte, topLevel bool) (txEnvelope, error) {
	if len(raw) == 0 {
		return txEnvelope{}, errors.New("transaction has no CBOR encoding")
	}
	var items []cbor.RawMessage
	if _, err := cbor.Decode(raw, &items); err != nil {
		return txEnvelope{}, fmt.Errorf("decode transaction envelope: %w", err)
	}
	if len(items) != 3 && (!topLevel || len(items) != 4) {
		return txEnvelope{}, fmt.Errorf(
			"transaction envelope has %d items",
			len(items),
		)
	}
	aux := items[2]
	if len(items) == 4 {
		switch {
		case isCborBool(items[3]):
		case isCborBool(items[2]):
			aux = items[3]
		default:
			return txEnvelope{}, errors.New("transaction has no is_valid flag")
		}
	}
	var env txEnvelope
	if _, err := cbor.Decode(items[0], &env.body); err != nil {
		return txEnvelope{}, fmt.Errorf("decode transaction body: %w", err)
	}
	if !bytes.Equal(aux, []byte{0xf6}) {
		env.auxData = aux
	}
	return env, nil
}

func isCborBool(raw cbor.RawMessage) bool {
	return len(raw) == 1 && (raw[0] == 0xf4 || raw[0] == 0xf5)
}

func encodeDijkstraTransaction(
	tx gledger.Transaction,
) (map[string]any, error) {
	var dtx *dijkstra.DijkstraTransaction
	switch t := tx.(type) {
	case *dijkstra.DijkstraTransaction:
		dtx = t
	case dijkstra.DijkstraTransaction:
		dtx = &t
	}
	if dtx == nil {
		return nil, fmt.Errorf("unsupported Dijkstra transaction %T", tx)
	}
	env, err := decodeDijkstraEnvelope(dtx.Cbor(), true)
	if err != nil {
		return nil, err
	}
	body := &dtx.Body
	// Ogmios encodes neither field of a top-level body.
	if len(body.TxRequiredTopLevelGuards) > 0 {
		return nil, errors.New(
			"top-level transaction body has required top-level guards",
		)
	}
	if len(body.TxStartingBalanceIntervals) > 0 {
		return nil, errors.New(
			"top-level transaction body has starting balance intervals",
		)
	}
	ret := map[string]any{
		"id":     dtx.Hash().String(),
		"spends": "inputs",
	}
	if !dtx.IsValid() {
		ret["spends"] = "collaterals"
	}
	if err := encodeDijkstraSharedBody(
		ret,
		env,
		body,
		body.TxDirectDeposits,
		body.TxBalanceIntervals,
	); err != nil {
		return nil, err
	}
	if collaterals := sortedInputs(body.Collateral()); len(collaterals) > 0 {
		ret["collaterals"] = encodeOutputReferences(collaterals)
	}
	if output := body.CollateralReturn(); output != nil {
		encoded, err := encodeTxOutput(output)
		if err != nil {
			return nil, err
		}
		ret["collateralReturn"] = encoded
	}
	total, hasTotal, err := env.bodyUint(bodyKeyTotalCollateral)
	if err != nil {
		return nil, err
	}
	if hasTotal {
		ret["totalCollateral"] = lovelaceUint(total)
	}
	ret["fee"] = lovelace(body.Fee())
	subs := body.TxSubTransactions.Items()
	encodedSubs := make([]any, 0, len(subs))
	for i := range subs {
		encoded, err := encodeDijkstraSubTransaction(&subs[i])
		if err != nil {
			return nil, fmt.Errorf("sub-transaction %d: %w", i, err)
		}
		encodedSubs = append(encodedSubs, encoded)
	}
	if len(encodedSubs) > 0 {
		ret["subTransactions"] = encodedSubs
	}
	auxScripts, err := encodeDijkstraAuxiliaryData(
		ret,
		env,
		dtx.AuxiliaryData(),
	)
	if err != nil {
		return nil, err
	}
	if err := writeWitnessSet(
		ret,
		dtx.Witnesses(),
		dijkstra.EraIdDijkstra,
		auxScripts,
	); err != nil {
		return nil, err
	}
	return ret, nil
}

// encodeDijkstraSubTransaction has no spends, fee or collateral fields, and
// carries the required top-level guards a top-level body cannot.
func encodeDijkstraSubTransaction(
	sub *dijkstra.DijkstraSubTransaction,
) (map[string]any, error) {
	raw, err := sub.MarshalCBOR()
	if err != nil {
		return nil, fmt.Errorf("encode sub-transaction: %w", err)
	}
	env, err := decodeDijkstraEnvelope(raw, false)
	if err != nil {
		return nil, err
	}
	body := &sub.Body
	ret := map[string]any{"id": body.Id().String()}
	if err := encodeDijkstraSharedBody(
		ret,
		env,
		body,
		body.TxDirectDeposits,
		body.TxAccountBalanceIntervals,
	); err != nil {
		return nil, err
	}
	guards, err := encodeRequiredTopLevelGuards(body.TxRequiredTopLevelGuards)
	if err != nil {
		return nil, err
	}
	if len(guards) > 0 {
		ret["topLevelGuards"] = guards
	}
	var aux lcommon.AuxiliaryData
	if env.auxData != nil {
		aux, err = lcommon.DecodeAuxiliaryDataForEra(
			env.auxData,
			lcommon.AuxiliaryDataEraDijkstra,
		)
		if err != nil {
			return nil, fmt.Errorf("decode auxiliary data: %w", err)
		}
	}
	auxScripts, err := encodeDijkstraAuxiliaryData(ret, env, aux)
	if err != nil {
		return nil, err
	}
	if err := writeWitnessSet(
		ret,
		sub.WitnessSet,
		dijkstra.EraIdDijkstra,
		auxScripts,
	); err != nil {
		return nil, err
	}
	return ret, nil
}

func encodeDijkstraAuxiliaryData(
	ret map[string]any,
	env txEnvelope,
	aux lcommon.AuxiliaryData,
) (map[lcommon.ScriptHash]lcommon.Script, error) {
	if env.auxData == nil {
		return nil, nil
	}
	return writeAuxiliaryData(
		ret,
		lcommon.Blake2b256Hash(env.auxData),
		aux,
		dijkstra.EraIdDijkstra,
	)
}

// encodeDijkstraSharedBody writes the body fields Ogmios encodes for both
// transaction levels. Guards replace required signers: the key-hash guards
// are the extra signatories and the script-hash ones are listed apart.
func encodeDijkstraSharedBody(
	ret map[string]any,
	env txEnvelope,
	body dijkstraBody,
	deposits dijkstra.DijkstraDirectDeposits,
	intervals dijkstra.DijkstraAccountBalanceIntervals,
) error {
	ret["inputs"] = encodeOutputReferences(sortedInputs(body.Inputs()))
	if refs := sortedInputs(body.ReferenceInputs()); len(refs) > 0 {
		ret["references"] = encodeOutputReferences(refs)
	}
	if outputs := body.Outputs(); len(outputs) > 0 {
		encoded, err := encodeTxOutputs(outputs)
		if err != nil {
			return err
		}
		ret["outputs"] = encoded
	}
	var certs []any
	for _, cert := range body.Certificates() {
		encoded, err := encodeConwayCertificate(cert)
		if err != nil {
			return err
		}
		certs = append(certs, encoded...)
	}
	if len(certs) > 0 {
		ret["certificates"] = certs
	}
	withdrawals, err := encodeWithdrawals(body.Withdrawals())
	if err != nil {
		return err
	}
	if len(withdrawals) > 0 {
		ret["withdrawals"] = withdrawals
	}
	credits, err := encodeDirectDeposits(deposits)
	if err != nil {
		return err
	}
	if len(credits) > 0 {
		ret["credits"] = credits
	}
	if mint := encodeMint(body.AssetMint()); len(mint) > 0 {
		ret["mint"] = mint
	}
	if signers := sortedHashes(body.RequiredSigners()); len(signers) > 0 {
		ret["requiredExtraSignatories"] = signers
	}
	var guardScripts []lcommon.Blake2b224
	for _, guard := range body.GuardingCredentials() {
		if guard.CredType == lcommon.CredentialTypeScriptHash {
			guardScripts = append(guardScripts, guard.Credential)
		}
	}
	if scripts := sortedHashes(guardScripts); len(scripts) > 0 {
		ret["guards"] = scripts
	}
	if err := setNetwork(ret, env); err != nil {
		return err
	}
	if hash := body.ScriptDataHash(); hash != nil {
		ret["scriptIntegrityHash"] = hash.String()
	}
	if err := setValidityInterval(
		ret,
		env,
		body.TTL(),
		body.ValidityIntervalStart(),
		false,
	); err != nil {
		return err
	}
	var proposals []any
	for _, proposal := range body.ProposalProcedures() {
		encoded, err := encodeProposalProcedure(proposal)
		if err != nil {
			return err
		}
		proposals = append(proposals, encoded)
	}
	if len(proposals) > 0 {
		ret["proposals"] = proposals
	}
	votes, err := encodeVotingProcedures(body.VotingProcedures())
	if err != nil {
		return err
	}
	if len(votes) > 0 {
		ret["votes"] = votes
	}
	if err := setTreasury(ret, env, body.Donation()); err != nil {
		return err
	}
	encodedIntervals, err := encodeAccountBalanceIntervals(intervals)
	if err != nil {
		return err
	}
	if len(encodedIntervals) > 0 {
		ret["accountBalanceIntervals"] = encodedIntervals
	}
	return nil
}

func encodeDirectDeposits(
	deposits dijkstra.DijkstraDirectDeposits,
) (map[string]any, error) {
	ret := make(map[string]any, len(deposits))
	for key, amount := range deposits {
		account, err := lcommon.NewAddressFromBytes(key.Bytes())
		if err != nil {
			return nil, fmt.Errorf("direct deposit account: %w", err)
		}
		ret[account.String()] = lovelaceUint(amount)
	}
	return ret, nil
}

// encodeAccountBalanceIntervals lists the intervals in the ledger's Map
// order, by credential with script hashes first. Ogmios drops the network of
// each account, so the order of accounts on different networks is not
// reproducible and they are refused, as is the exact-balance form that the
// Ogmios interval type has no constructor for.
func encodeAccountBalanceIntervals(
	intervals dijkstra.DijkstraAccountBalanceIntervals,
) ([]any, error) {
	type entry struct {
		credential lcommon.Credential
		interval   *dijkstra.DijkstraAccountBalanceInterval
	}
	entries := make([]entry, 0, len(intervals))
	var network uint
	for key, interval := range intervals {
		account, err := lcommon.NewAddressFromBytes(key.Bytes())
		if err != nil {
			return nil, fmt.Errorf("account balance interval account: %w", err)
		}
		credential, err := account.RewardAccountCredential()
		if err != nil {
			return nil, fmt.Errorf("account balance interval account: %w", err)
		}
		if len(entries) > 0 && account.NetworkId() != network {
			return nil, errors.New(
				"account balance intervals span several networks",
			)
		}
		network = account.NetworkId()
		if interval == nil || interval.Exact != nil ||
			interval.LowerBound == nil && interval.UpperBound == nil {
			return nil, errors.New(
				"account balance interval is not a lower or upper bound",
			)
		}
		entries = append(entries, entry{credential, interval})
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return compareCredentials(a.credential, b.credential)
	})
	ret := make([]any, 0, len(entries))
	for _, e := range entries {
		encoded := encodeCredentialField("credential", e.credential)
		if e.interval.LowerBound != nil {
			encoded["atLeast"] = lovelaceUint(*e.interval.LowerBound)
		}
		if e.interval.UpperBound != nil {
			encoded["atMost"] = lovelaceUint(*e.interval.UpperBound)
		}
		ret = append(ret, encoded)
	}
	return ret, nil
}

func encodeRequiredTopLevelGuards(
	required dijkstra.DijkstraRequiredTopLevelGuards,
) ([]any, error) {
	type entry struct {
		credential lcommon.Credential
		datum      *lcommon.Datum
	}
	entries := make([]entry, 0, len(required))
	for credential, datum := range required {
		if credential == nil {
			return nil, errors.New("nil required top-level guard")
		}
		entries = append(entries, entry{*credential, datum})
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return compareCredentials(a.credential, b.credential)
	})
	ret := make([]any, 0, len(entries))
	for _, e := range entries {
		encoded := encodeCredentialField("credential", e.credential)
		if e.datum != nil {
			raw := e.datum.Cbor()
			if len(raw) == 0 {
				return nil, errors.New(
					"required top-level guard datum has no CBOR encoding",
				)
			}
			encoded["datum"] = hex.EncodeToString(raw)
		}
		ret = append(ret, encoded)
	}
	return ret, nil
}

// encodeDijkstraPParamsUpdate renders a Dijkstra parameter update. Ogmios
// knows only the parameters it lists, so an update that sets any other one is
// refused. The reference-script fee is three independent optional keys here,
// not the Conway constants.
func encodeDijkstraPParamsUpdate(
	u *dijkstra.DijkstraProtocolParameterUpdate,
) (map[string]any, error) {
	if u.ProtocolVersion != nil {
		return nil, errors.New(
			"dijkstra parameter change sets the protocol version",
		)
	}
	if u.MaxPledgeLeverage != nil || u.MaxPledgeLeverageSet ||
		u.MinPoolMargin != nil ||
		u.LeiosAnnouncementPeriodLength != nil ||
		u.LeiosVotePeriodLength != nil ||
		u.LeiosDiffusionPeriodLength != nil ||
		u.LeiosCommitteeSize != nil ||
		u.LeiosQuorumStakeThreshold != nil ||
		u.MaxEndorserBlockReferencesSize != nil ||
		u.MaxEndorserBlockTxsSize != nil ||
		u.MaxEndorserBlockExUnits != nil ||
		u.MaxRefScriptSizePerEndorserBlock != nil ||
		u.PerasMinCandidateBlockAge != nil ||
		u.PerasHealingFactor != nil ||
		u.PerasCertBoost != nil ||
		u.PerasTargetCommitteeSize != nil ||
		u.PerasBootstrapRound != nil || u.PerasBootstrapRoundSet ||
		u.PerasQuorumThresholdSafetyMargin != nil ||
		u.RefInputsCostPerMultiAssetByte != nil ||
		u.RefInputsCostPerDatumByte != nil {
		return nil, errors.New(
			"dijkstra parameter change sets a parameter Ogmios cannot encode",
		)
	}
	shared := &conway.ConwayProtocolParameterUpdate{
		MinFeeA:                 u.MinFeeA,
		MinFeeB:                 u.MinFeeB,
		MaxBlockBodySize:        u.MaxBlockBodySize,
		MaxTxSize:               u.MaxTxSize,
		MaxBlockHeaderSize:      u.MaxBlockHeaderSize,
		KeyDeposit:              u.KeyDeposit,
		PoolDeposit:             u.PoolDeposit,
		MaxEpoch:                u.MaxEpoch,
		NOpt:                    u.NOpt,
		A0:                      u.A0,
		Rho:                     u.Rho,
		Tau:                     u.Tau,
		MinPoolCost:             u.MinPoolCost,
		AdaPerUtxoByte:          u.AdaPerUtxoByte,
		ExecutionCosts:          u.ExecutionCosts,
		MaxTxExUnits:            u.MaxTxExUnits,
		MaxBlockExUnits:         u.MaxBlockExUnits,
		MaxValueSize:            u.MaxValueSize,
		CollateralPercentage:    u.CollateralPercentage,
		MaxCollateralInputs:     u.MaxCollateralInputs,
		PoolVotingThresholds:    u.PoolVotingThresholds,
		DRepVotingThresholds:    u.DRepVotingThresholds,
		MinCommitteeSize:        u.MinCommitteeSize,
		CommitteeTermLimit:      u.CommitteeTermLimit,
		GovActionValidityPeriod: u.GovActionValidityPeriod,
		GovActionDeposit:        u.GovActionDeposit,
		DRepDeposit:             u.DRepDeposit,
		DRepInactivityPeriod:    u.DRepInactivityPeriod,
	}
	params, err := encodeConwayPParamsUpdate(shared)
	if err != nil {
		return nil, err
	}
	if u.CostModels != nil {
		models, err := encodeCostModels(u.CostModels, dijkstra.EraIdDijkstra)
		if err != nil {
			return nil, err
		}
		params["plutusCostModels"] = models
	}
	fee := map[string]any{}
	if r := u.MinFeeRefScriptCostPerByte; r != nil {
		if r.Rat == nil {
			return nil, errors.New("missing reference script fee")
		}
		fee["base"] = haskellDouble{r.Rat}
	}
	if u.RefScriptCostStride != nil {
		if *u.RefScriptCostStride == 0 {
			return nil, errors.New("reference script cost stride is zero")
		}
		fee["range"] = *u.RefScriptCostStride
	}
	if r := u.RefScriptCostMultiplier; r != nil {
		if r.Rat == nil || r.Sign() <= 0 {
			return nil, errors.New(
				"reference script cost multiplier is not positive",
			)
		}
		fee["multiplier"] = haskellDouble{r.Rat}
	}
	if len(fee) > 0 {
		params["minFeeReferenceScripts"] = fee
	}
	if u.MaxRefScriptSizePerBlock != nil {
		params["maxReferenceScriptsSizePerBlock"] = map[string]any{
			"bytes": *u.MaxRefScriptSizePerBlock,
		}
	}
	if u.MaxRefScriptSizePerTx != nil {
		params["maxReferenceScriptsSizePerTransaction"] = map[string]any{
			"bytes": *u.MaxRefScriptSizePerTx,
		}
	}
	return params, nil
}
