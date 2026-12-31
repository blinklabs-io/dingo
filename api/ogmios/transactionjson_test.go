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
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ledgerGoldenTx decodes a cardano-ledger golden transaction that gouroboros
// ships in its module.
func ledgerGoldenTx(t *testing.T, era string, eraID uint) gledger.Transaction {
	t.Helper()
	out, err := exec.CommandContext(
		t.Context(),
		"go", "list", "-m", "-f", "{{.Dir}}",
		"github.com/blinklabs-io/gouroboros",
	).Output()
	require.NoError(t, err)
	raw, err := os.ReadFile(filepath.Join(
		strings.TrimSpace(string(out)),
		"ledger", "testdata", "cardano-ledger", era+"-tx.cbor",
	))
	require.NoError(t, err)
	tx, err := gledger.NewTransactionFromCbor(eraID, raw)
	require.NoError(t, err)
	return tx
}

// consensusGenTx decodes an ouroboros-consensus GenTx golden, [era, tx].
func consensusGenTx(t *testing.T, name string, eraID uint) gledger.Transaction {
	t.Helper()
	raw, err := fs.ReadFile(
		fixtures.EmbeddedFixtures(),
		"upstream/ouroboros-consensus/ouroboros-consensus-cardano/golden/"+
			"cardano/CardanoNodeToNodeVersion2/"+name,
	)
	require.NoError(t, err)
	var outer []cbor.RawMessage
	_, err = cbor.Decode(raw, &outer)
	require.NoError(t, err)
	require.Len(t, outer, 2)
	txRaw := []byte(outer[1])
	if eraID == byron.EraIdByron {
		// A Byron GenTx is itself tagged: [0, ATxAux] for a transaction.
		var inner []cbor.RawMessage
		_, err = cbor.Decode(outer[1], &inner)
		require.NoError(t, err)
		require.Len(t, inner, 2)
		txRaw = inner[1]
	} else {
		var wrapped cbor.WrappedCbor
		_, err = cbor.Decode(outer[1], &wrapped)
		require.NoError(t, err)
		txRaw = wrapped.Bytes()
	}
	tx, err := gledger.NewTransactionFromCbor(eraID, txRaw)
	require.NoError(t, err)
	return tx
}

// immutableTx finds a transaction in the preview chain sample.
func immutableTx(t *testing.T, chunk uint64, id string) gledger.Transaction {
	t.Helper()
	imm, err := immutable.New("../../database/immutable/testdata")
	require.NoError(t, err)
	blocks, err := imm.BlocksInChunk(chunk)
	require.NoError(t, err)
	for {
		blk, err := blocks.Next()
		require.NoError(t, err)
		require.NotNil(t, blk, "transaction %s not in chunk %d", id, chunk)
		if blk.IsEbb {
			continue
		}
		decoded, err := gledger.NewBlockFromCbor(blk.Type, blk.Cbor)
		require.NoError(t, err)
		for _, tx := range decoded.Transactions() {
			if tx.Hash().String() == id {
				return tx
			}
		}
	}
}

func encodedJSON(t *testing.T, tx gledger.Transaction) map[string]any {
	t.Helper()
	encoded, err := encodeTransaction(tx)
	require.NoError(t, err)
	raw, err := json.Marshal(encoded)
	require.NoError(t, err)
	var ret map[string]any
	require.NoError(t, json.Unmarshal(raw, &ret))
	return ret
}

func assertJSON(t *testing.T, expected string, actual any) {
	t.Helper()
	raw, err := json.Marshal(actual)
	require.NoError(t, err)
	assert.JSONEq(t, expected, string(raw))
}

func TestEncodeTransactionMatchesOgmiosPerEra(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		tx       func(*testing.T) gledger.Transaction
		expected string
	}{
		{
			name: "byron",
			tx: func(t *testing.T) gledger.Transaction {
				return consensusGenTx(t, "GenTx_Byron", byron.EraIdByron)
			},
			expected: expectedByronGenTx,
		},
		{
			name: "shelley",
			tx: func(t *testing.T) gledger.Transaction {
				return ledgerGoldenTx(t, "shelley", shelley.EraIdShelley)
			},
			expected: expectedShelleyGolden,
		},
		{
			name: "allegra",
			tx: func(t *testing.T) gledger.Transaction {
				return ledgerGoldenTx(t, "allegra", allegra.EraIdAllegra)
			},
			expected: expectedAllegraGolden,
		},
		{
			name: "mary",
			tx: func(t *testing.T) gledger.Transaction {
				return ledgerGoldenTx(t, "mary", mary.EraIdMary)
			},
			expected: expectedMaryGolden,
		},
		{
			name: "alonzo bootstrap witness",
			tx: func(t *testing.T) gledger.Transaction {
				return immutableTx(
					t,
					0,
					"a8fa4293645facb2a0332f4dfc442dff3fc9ca021c95ee908df5d9605e3825be",
				)
			},
			expected: expectedAlonzoBootstrap,
		},
		{
			name: "alonzo update proposals",
			tx: func(t *testing.T) gledger.Transaction {
				return immutableTx(
					t,
					20,
					"214bdcf674d45db7ecece7e6c7aa020a3741c0fdcf13791af2a1cafbfaf97365",
				)
			},
			expected: expectedAlonzoUpdate,
		},
		{
			name: "babbage mint and metadata",
			tx: func(t *testing.T) gledger.Transaction {
				return immutableTx(
					t,
					167,
					"e5602443710892625b8526d2499b29d25b8f5d830eb5bb374323fdb74e17a674",
				)
			},
			expected: expectedBabbageMint,
		},
		{
			name: "babbage failed scripts",
			tx: func(t *testing.T) gledger.Transaction {
				return immutableTx(
					t,
					296,
					"0818d879d341dd2eb13c3d60a5f4a0ace12b570d83ce01291a8d5b367ae05528",
				)
			},
			expected: expectedBabbageInvalid,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assertJSON(t, tc.expected, encodedJSON(t, tc.tx(t)))
		})
	}
}

func TestEncodeTransactionMatchesOgmiosForConway(t *testing.T) {
	t.Parallel()
	tx := ledgerGoldenTx(t, "conway", conway.EraIdConway)
	actual := encodedJSON(t, tx)
	var update *conway.ConwayProtocolParameterUpdate
	for _, p := range tx.ProposalProcedures() {
		if a, ok := p.GovAction().(*conway.ConwayParameterChangeGovAction); ok {
			update = &a.ParamUpdate
		}
	}
	require.NotNil(t, update)
	for _, p := range actual["proposals"].([]any) {
		action := p.(map[string]any)["action"].(map[string]any)
		params, ok := action["parameters"].(map[string]any)
		if !ok {
			continue
		}
		models := params["plutusCostModels"].(map[string]any)
		lengths := map[string]any{}
		for version, values := range update.CostModels {
			language, _ := plutusLanguage(version)
			expected := make([]any, 0, len(values))
			for _, v := range values {
				expected = append(expected, float64(v))
			}
			assert.Equal(t, expected, models[language], language)
			lengths[language] = len(values)
		}
		params["plutusCostModels"] = lengths
	}
	assertJSON(t, expectedConwayGolden, actual)
}

func TestEncodeTransactionDijkstraGenTx(t *testing.T) {
	t.Parallel()
	tx := consensusGenTx(t, "GenTx_Dijkstra", dijkstra.EraIdDijkstra)
	assertJSON(t, `{
	  "id": "3da9a3b38dce0e87ca4a88f3328caac7a970cf9ac40424cde2b675768d11f11b",
	  "spends": "inputs",
	  "inputs": [],
	  "fee": {"ada": {"lovelace": 0}},
	  "signatories": []
	}`, encodedJSON(t, tx))
}

func TestEncodeMetadataLabels(t *testing.T) {
	t.Parallel()
	metadatum := func(hexCbor string) lcommon.TransactionMetadatum {
		raw, err := hex.DecodeString(hexCbor)
		require.NoError(t, err)
		md, err := lcommon.DecodeMetadatumRaw(raw)
		require.NoError(t, err)
		return md
	}
	labels := func(pairs ...lcommon.MetaPair) lcommon.MetaMap {
		return lcommon.MetaMap{Pairs: pairs}
	}
	label := func(n int64, value lcommon.TransactionMetadatum) lcommon.MetaPair {
		return lcommon.MetaPair{
			Key:   lcommon.MetaInt{Value: big.NewInt(n)},
			Value: value,
		}
	}
	// 2^64-1, beyond int64.
	huge := "1bffffffffffffffff"
	encoded, err := encodeMetadataLabels(labels(
		// An indefinite list holding bytes has no JSON form; Ogmios prints
		// its canonical, definite-length CBOR.
		label(1, metadatum("9f4101ff")),
		label(2, metadatum(huge)),
		// -2^64 is the most negative integer a metadatum holds.
		label(3, metadatum("83"+huge+"3bffffffffffffffff"+"4100")),
		label(4, metadatum("a2206178616b01")),
		label(5, metadatum("a1810102")),
	))
	require.NoError(t, err)
	assertJSON(t, `{
		"1": {"cbor": "814101"},
		"2": {"json": 18446744073709551615},
		"3": {"cbor": "831bffffffffffffffff3bffffffffffffffff4100"},
		"4": {"json": {"-1": "x", "k": 1}},
		"5": {"cbor": "a1810102"}
	}`, encoded)

	_, err = encodeMetadataLabels(
		labels(label(1, metadatum("a201616161616162"))),
	)
	require.NoError(t, err)
	_, err = encodeMetadataLabels(
		labels(label(1, metadatum("a201616161316162"))),
	)
	require.ErrorContains(t, err, "repeats JSON key")
}

func TestHaskellDoubleFormatting(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		value    *big.Rat
		expected string
	}{
		{big.NewRat(15, 1), "15.0"},
		{big.NewRat(12, 10), "1.2"},
		{big.NewRat(1, 10), "0.1"},
		{big.NewRat(1, 100), "1.0e-2"},
		{big.NewRat(44, 1000), "4.4e-2"},
		{big.NewRat(9999999, 1), "9999999.0"},
		{big.NewRat(10000000, 1), "1.0e7"},
		{big.NewRat(123456789, 1), "1.23456789e8"},
		{big.NewRat(0, 1), "0.0"},
	} {
		raw, err := haskellDouble{tc.value}.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, tc.expected, string(raw), tc.value.String())
	}
}

func TestEncodeLegacyPParamsUpdate(t *testing.T) {
	t.Parallel()
	version := &lcommon.ProtocolParametersProtocolVersion{Major: 7, Minor: 0}
	d := &cbor.Rat{Rat: big.NewRat(2, 4)}

	versionOnly, err := encodeLegacyPParamsUpdate(
		shelley.ShelleyProtocolParameterUpdate{ProtocolVersion: version},
		shelley.EraIdShelley,
	)
	require.NoError(t, err)
	assertJSON(t, `[
		{"type": "hardForkInitiation", "version": {"major": 7, "minor": 0}}
	]`, versionOnly)

	split, err := encodeLegacyPParamsUpdate(
		shelley.ShelleyProtocolParameterUpdate{
			ProtocolVersion:  version,
			Decentralization: d,
		},
		shelley.EraIdShelley,
	)
	require.NoError(t, err)
	assertJSON(t, `[
		{"type": "hardForkInitiation", "version": {"major": 7, "minor": 0}},
		{
			"type": "protocolParametersUpdate",
			"parameters": {"federatedBlockProductionRatio": "1/2"},
			"guardrails": null
		}
	]`, split)

	perWord := uint64(34482)
	alonzoUpdate, err := encodeLegacyPParamsUpdate(
		alonzo.AlonzoProtocolParameterUpdate{
			AdaPerUtxoByte: &perWord,
			CostModels:     map[uint][]int64{0: {1, -2}},
		},
		alonzo.EraIdAlonzo,
	)
	require.NoError(t, err)
	assertJSON(t, `[{
		"type": "protocolParametersUpdate",
		"parameters": {
			"minUtxoDepositCoefficient": 4310,
			"plutusCostModels": {"plutus:v1": [1, -2]}
		}
	}]`, alonzoUpdate)

	_, err = encodeLegacyPParamsUpdate(
		alonzo.AlonzoProtocolParameterUpdate{
			CostModels: map[uint][]int64{1: {1}},
		},
		alonzo.EraIdAlonzo,
	)
	require.ErrorContains(t, err, "unknown language 1")
}

func TestEncodeVotingProceduresOrdersLikeTheLedger(t *testing.T) {
	t.Parallel()
	hash := func(b byte) [28]byte {
		var h [28]byte
		h[0] = b
		return h
	}
	action := func(b byte, ix uint32) *lcommon.GovActionId {
		id := &lcommon.GovActionId{GovActionIdx: ix}
		id.TransactionId[0] = b
		return id
	}
	yes := lcommon.VotingProcedure{Vote: lcommon.GovVoteYes}
	procedures := lcommon.VotingProcedures{
		{Type: lcommon.VoterTypeStakingPoolKeyHash, Hash: hash(1)}: {
			action(1, 0): yes,
		},
		{Type: lcommon.VoterTypeDRepKeyHash, Hash: hash(1)}: {
			action(1, 0): yes,
		},
		{Type: lcommon.VoterTypeDRepScriptHash, Hash: hash(9)}: {
			action(1, 0): yes,
		},
		{Type: lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, Hash: hash(1)}: {
			action(2, 0): yes,
			action(1, 1): yes,
		},
	}
	votes, err := encodeVotingProcedures(procedures)
	require.NoError(t, err)
	var order []string
	for _, v := range votes {
		vote := v.(map[string]any)
		issuer := vote["issuer"].(map[string]any)
		proposal := vote["proposal"].(map[string]any)
		id := proposal["transaction"].(map[string]any)["id"].(string)
		entry := fmt.Sprintf("%s %v", issuer["role"], issuer["from"])
		if issuer["role"] != "stakePoolOperator" {
			entry += " " + issuer["id"].(string)[:2]
		}
		order = append(order, fmt.Sprintf(
			"%s -> %s#%v", entry, id[:2], proposal["index"],
		))
	}
	// Committee before DRep before pool; script credentials before key
	// ones; then by action id.
	assert.Equal(t, []string{
		"constitutionalCommittee verificationKey 01 -> 01#1",
		"constitutionalCommittee verificationKey 01 -> 02#0",
		"delegateRepresentative script 09 -> 01#0",
		"delegateRepresentative verificationKey 01 -> 01#0",
		"stakePoolOperator <nil> -> 01#0",
	}, order)
}

func TestEncodeUpdateCommitteeOrdersScriptsFirst(t *testing.T) {
	t.Parallel()
	key := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.NewBlake2b224(make([]byte, 28)),
	}
	scriptHash := make([]byte, 28)
	scriptHash[0] = 0xff
	script := lcommon.Credential{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: lcommon.NewBlake2b224(scriptHash),
	}
	encoded, err := encodeUpdateCommittee(&lcommon.UpdateCommitteeGovAction{
		Credentials: []lcommon.Credential{key, script, key},
		CredEpochs:  map[*lcommon.Credential]uint64{&key: 5, &script: 6},
		Quorum:      cbor.Rat{Rat: big.NewRat(2, 3)},
	})
	require.NoError(t, err)
	assertJSON(t, `{
		"type": "constitutionalCommittee",
		"members": {
			"added": [
				{"id": "ff`+strings.Repeat("00", 27)+`", "from": "script", "mandate": {"epoch": 6}},
				{"id": "`+strings.Repeat("00", 28)+`", "from": "verificationKey", "mandate": {"epoch": 5}}
			],
			"removed": [
				{"id": "ff`+strings.Repeat("00", 27)+`", "from": "script"},
				{"id": "`+strings.Repeat("00", 28)+`", "from": "verificationKey"}
			]
		},
		"quorum": "2/3"
	}`, encoded)
}

func TestSortedVkeyWitnessesFollowLedgerOrder(t *testing.T) {
	t.Parallel()
	key := func(b byte) []byte { return append([]byte{b}, make([]byte, 31)...) }
	sig := func(b byte) []byte { return append([]byte{b}, make([]byte, 63)...) }
	// Ordered by Blake2b-224 of the key, not by the key bytes: key(2)
	// hashes below key(1).
	first, second := key(1), key(2)
	if h1, h2 := lcommon.Blake2b224Hash(first), lcommon.Blake2b224Hash(second); string(
		h1[:],
	) > string(
		h2[:],
	) {
		first, second = second, first
	}
	sigLow, sigHigh := sig(1), sig(2)
	if h1, h2 := lcommon.Blake2b256Hash(sigLow), lcommon.Blake2b256Hash(sigHigh); string(
		h1[:],
	) > string(
		h2[:],
	) {
		sigLow, sigHigh = sigHigh, sigLow
	}
	sorted := sortedVkeyWitnesses([]lcommon.VkeyWitness{
		{Vkey: second, Signature: sig(3)},
		{Vkey: first, Signature: sigHigh},
		{Vkey: first, Signature: sigLow},
		{Vkey: second, Signature: sig(3)},
	})
	assert.Equal(t, []lcommon.VkeyWitness{
		{Vkey: first, Signature: sigLow},
		{Vkey: first, Signature: sigHigh},
		{Vkey: second, Signature: sig(3)},
	}, sorted)
	if string(first) == string(key(1)) {
		t.Fatal("fixture keys hash in byte order; ordering is not exercised")
	}
}

func TestSortedBootstrapWitnessesRefusesConflicts(t *testing.T) {
	t.Parallel()
	witness := lcommon.BootstrapWitness{
		PublicKey:  make([]byte, 32),
		Signature:  make([]byte, 64),
		ChainCode:  make([]byte, 32),
		Attributes: []byte{0xa0},
	}
	deduped, err := sortedBootstrapWitnesses(
		[]lcommon.BootstrapWitness{witness, witness},
	)
	require.NoError(t, err)
	assert.Len(t, deduped, 1)
	other := witness
	other.Signature = append([]byte{1}, make([]byte, 63)...)
	_, err = sortedBootstrapWitnesses(
		[]lcommon.BootstrapWitness{witness, other},
	)
	require.ErrorContains(t, err, "conflicting bootstrap witnesses")
}

func TestEncodeRelayKeepsMappedIPv6Prefix(t *testing.T) {
	t.Parallel()
	ip := net.ParseIP("::ffff:10.0.0.1")
	encoded, err := encodeRelay(lcommon.PoolRelay{
		Type: lcommon.PoolRelayTypeSingleHostAddress,
		Ipv6: &ip,
	})
	require.NoError(t, err)
	assertJSON(t, `{"type": "ipAddress", "ipv6": "::ffff:10.0.0.1"}`, encoded)
}

// Expected Ogmios JSON. plutusCostModels in the Conway expectation is
// reduced to each model's length; the values are checked separately.
const (
	expectedByronGenTx = `{
 "id": "376293e16cf87c377dce58ea6efd256276f86454fc13d390f673db789dcd7104",
 "spends": "inputs",
 "inputs": [
  {
   "index": 47,
   "transaction": {
    "id": "4ba839c420b3d2bd439530f891cae9a5d4c4d812044630dac72e8e0962feeecc"
   }
  }
 ],
 "outputs": [
  {
   "address": "Ae2tdPwUPEZDoUnyXuAgqzhkjNXNJeiZ5nqwprg9sArZmRNjySfJ5uz4FjB",
   "value": {"ada": {"lovelace": 47}}
  }
 ],
 "signatories": [
  {
   "key": "4b6d7977346c4453453553346653483665744e6f756958657a4379456a4b6333",
   "chainCode": "7447346a61306b466a4f38717a616932365a4d5055454a66457931356f78356b",
   "signature": "688aad857bc7ff30fc6862da1be281f420c65271b76ab19782ff40e2955af88819c38e5c79138f28073abae152c882258b4420a0c1c9fdd26c98812697fc3e00"
  }
 ]
}`
	expectedShelleyGolden = `{
 "certificates": [
  {
   "stakePool": {
    "cost": {
     "ada": {
      "lovelace": 5
     }
    },
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "margin": "1/10",
    "metadata": {
     "hash": "7b7d",
     "url": "consensus.pool"
    },
    "owners": [
     "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06"
    ],
    "pledge": {
     "ada": {
      "lovelace": 1
     }
    },
    "relays": [
     {
      "ipv4": "127.0.0.1",
      "ipv6": "2001:db8::1",
      "port": 3000,
      "type": "ipAddress"
     },
     {
      "hostname": "relay.example.com",
      "port": 3001,
      "type": "hostname"
     },
     {
      "hostname": "relay.example.com",
      "type": "hostname"
     }
    ],
    "rewardAccount": "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89",
    "vrfVerificationKeyHash": "c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c"
   },
   "type": "stakePoolRegistration"
  },
  {
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "retirementEpoch": 2
   },
   "type": "stakePoolRetirement"
  },
  {
   "delegate": {
    "id": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7",
    "vrfVerificationKeyHash": "c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c"
   },
   "issuer": {
    "id": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
   },
   "type": "genesisDelegation"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "type": "stakeCredentialRegistration"
  },
  {
   "credential": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
   "from": "script",
   "type": "stakeCredentialDeregistration"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5"
   },
   "type": "stakeDelegation"
  }
 ],
 "fee": {
  "ada": {
   "lovelace": 3
  }
 },
 "id": "ddb39c8106d6490047eb40d3120d7f7989937cf974a5e1105d6b3fd37dd83d13",
 "inputs": [
  {
   "index": 0,
   "transaction": {
    "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
   }
  }
 ],
 "metadata": {
  "hash": "32e93baec5fceec344438f8a01e295503a3e0669cefe44ed9af8d8f3e5de1347",
  "labels": {
   "1": {
    "json": "string"
   },
   "2": {
    "cbor": "456279746573"
   },
   "3": {
    "json": 1
   },
   "4": {
    "json": [
     1,
     2
    ]
   },
   "5": {
    "cbor": "a1034162"
   }
  }
 },
 "outputs": [
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1gr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg2qqqqjdyqae",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1vr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg8d6n35",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "SNwyHcHsLKkgHureJMSaw356TrbR6nPPGU275kb9L7Hs5gLHD3gG6cpDfwRaXJuVU7EHjEg6fuqWtwsUtft2WMRufredYDY5C",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  }
 ],
 "proposals": [
  {
   "action": {
    "guardrails": null,
    "parameters": {
     "maxBlockHeaderSize": {
      "bytes": 4000
     }
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "guardrails": null,
    "type": "treasuryWithdrawals",
    "withdrawals": {
     "008b47844d92812fc30d1f0ac9b6fbf38778ccba9db8312ad9079079": {
      "ada": {
       "lovelace": 1
      }
     }
    }
   }
  },
  {
   "action": {
    "guardrails": null,
    "type": "treasuryWithdrawals",
    "withdrawals": {
     "8a95c8ed588306ea88860b54eb0c65e77dfab999789cc5e6ca008799": {
      "ada": {
       "lovelace": 1
      }
     }
    }
   }
  },
  {
   "action": {
    "source": "reserves",
    "target": "treasury",
    "type": "treasuryTransfer",
    "value": {
     "ada": {
      "lovelace": 1
     }
    }
   }
  }
 ],
 "scripts": {
  "83b9c461b3d246728731b55485e7af99be9a2de2b7904ca07ac89f25": {
   "json": {
    "atLeast": 2,
    "clause": "some",
    "from": [
     {
      "clause": "signature",
      "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
     },
     {
      "clause": "all",
      "from": [
       {
        "clause": "signature",
        "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
       },
       {
        "clause": "signature",
        "from": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a"
       }
      ]
     },
     {
      "clause": "any",
      "from": [
       {
        "clause": "signature",
        "from": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
       },
       {
        "clause": "signature",
        "from": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7"
       }
      ]
     }
    ]
   },
   "language": "native"
  }
 },
 "signatories": [
  {
   "key": "8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c",
   "signature": "0923bb1e58c61a07ec6fa0b1ad53205a47c4390ae1dbdac221b3c1690bcfb60e722203a558b648b04c1025677e61b0d1f824d4541bf9497bcd19438f54d58802"
  },
  {
   "key": "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29",
   "signature": "451c008b191a37c9286d3331f8e64bf374c2f10379b7c99d1d798df75bcee3c7ecf7d26edcdce37abf1b6be6ac4b841b295adc2aa3d05b9fdbdec63277279101"
  },
  {
   "addressAttributes": "a20157566120636f6d70726573736564206c656e6e612e706e67024100",
   "chainCode": "a388079e79ea1a8a2d38cd90da27cd506c2f1f964d43afe7b7079318924cac4d",
   "key": "4f483e905800b6b5fb9bea5b9ae5576d6cbd5afe4a1ae7850d1477914ea36822",
   "signature": "00a9f0c2d10bf9fce8b588e23cefcb0f732b40d2c1a62c1a006e8b7066529305505f65d473fa3e1ebdda00c9192cd921224ada82c4f9a1c9737dfedf40d60f0e"
  }
 ],
 "spends": "inputs",
 "validityInterval": {
  "invalidAfter": 10
 },
 "votes": [
  {
   "issuer": {
    "id": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  }
 ],
 "withdrawals": {
  "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89": {
   "ada": {
    "lovelace": 100
   }
  }
 }
}`

	expectedAllegraGolden = `{
 "certificates": [
  {
   "stakePool": {
    "cost": {
     "ada": {
      "lovelace": 5
     }
    },
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "margin": "1/10",
    "metadata": {
     "hash": "7b7d",
     "url": "consensus.pool"
    },
    "owners": [
     "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06"
    ],
    "pledge": {
     "ada": {
      "lovelace": 1
     }
    },
    "relays": [
     {
      "ipv4": "127.0.0.1",
      "ipv6": "2001:db8::1",
      "port": 3000,
      "type": "ipAddress"
     },
     {
      "hostname": "relay.example.com",
      "port": 3001,
      "type": "hostname"
     },
     {
      "hostname": "relay.example.com",
      "type": "hostname"
     }
    ],
    "rewardAccount": "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89",
    "vrfVerificationKeyHash": "c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c"
   },
   "type": "stakePoolRegistration"
  },
  {
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "retirementEpoch": 2
   },
   "type": "stakePoolRetirement"
  },
  {
   "delegate": {
    "id": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7",
    "vrfVerificationKeyHash": "c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c"
   },
   "issuer": {
    "id": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
   },
   "type": "genesisDelegation"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "type": "stakeCredentialRegistration"
  },
  {
   "credential": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
   "from": "script",
   "type": "stakeCredentialDeregistration"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5"
   },
   "type": "stakeDelegation"
  }
 ],
 "fee": {
  "ada": {
   "lovelace": 3
  }
 },
 "id": "09a6d1fe2edd021b96ea4430049218e2b71db78038ab3fb01c1e5ae0079be51d",
 "inputs": [
  {
   "index": 0,
   "transaction": {
    "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
   }
  }
 ],
 "metadata": {
  "hash": "32e93baec5fceec344438f8a01e295503a3e0669cefe44ed9af8d8f3e5de1347",
  "labels": {
   "1": {
    "json": "string"
   },
   "2": {
    "cbor": "456279746573"
   },
   "3": {
    "json": 1
   },
   "4": {
    "json": [
     1,
     2
    ]
   },
   "5": {
    "cbor": "a1034162"
   }
  }
 },
 "outputs": [
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1gr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg2qqqqjdyqae",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1vr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg8d6n35",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "SNwyHcHsLKkgHureJMSaw356TrbR6nPPGU275kb9L7Hs5gLHD3gG6cpDfwRaXJuVU7EHjEg6fuqWtwsUtft2WMRufredYDY5C",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  }
 ],
 "proposals": [
  {
   "action": {
    "guardrails": null,
    "parameters": {
     "maxBlockHeaderSize": {
      "bytes": 4000
     }
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "guardrails": null,
    "type": "treasuryWithdrawals",
    "withdrawals": {
     "008b47844d92812fc30d1f0ac9b6fbf38778ccba9db8312ad9079079": {
      "ada": {
       "lovelace": 1
      }
     }
    }
   }
  },
  {
   "action": {
    "guardrails": null,
    "type": "treasuryWithdrawals",
    "withdrawals": {
     "8a95c8ed588306ea88860b54eb0c65e77dfab999789cc5e6ca008799": {
      "ada": {
       "lovelace": 1
      }
     }
    }
   }
  },
  {
   "action": {
    "source": "reserves",
    "target": "treasury",
    "type": "treasuryTransfer",
    "value": {
     "ada": {
      "lovelace": 1
     }
    }
   }
  }
 ],
 "requiredExtraScripts": [
  "3d3842be77b5044c96de18f23f75c8f9473e49b6f706252e7044af7c"
 ],
 "scripts": {
  "3d3842be77b5044c96de18f23f75c8f9473e49b6f706252e7044af7c": {
   "json": {
    "atLeast": 2,
    "clause": "some",
    "from": [
     {
      "clause": "all",
      "from": [
       {
        "clause": "after",
        "slot": 0
       },
       {
        "clause": "before",
        "slot": 9
       }
      ]
     },
     {
      "clause": "any",
      "from": [
       {
        "clause": "signature",
        "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
       },
       {
        "clause": "signature",
        "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
       }
      ]
     },
     {
      "clause": "signature",
      "from": "c7b31a062855f437a05caf5060582ea40e840ebe4b431ffdf84780db"
     }
    ]
   },
   "language": "native"
  },
  "83b9c461b3d246728731b55485e7af99be9a2de2b7904ca07ac89f25": {
   "json": {
    "atLeast": 2,
    "clause": "some",
    "from": [
     {
      "clause": "signature",
      "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
     },
     {
      "clause": "all",
      "from": [
       {
        "clause": "signature",
        "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
       },
       {
        "clause": "signature",
        "from": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a"
       }
      ]
     },
     {
      "clause": "any",
      "from": [
       {
        "clause": "signature",
        "from": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
       },
       {
        "clause": "signature",
        "from": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7"
       }
      ]
     }
    ]
   },
   "language": "native"
  }
 },
 "signatories": [
  {
   "key": "8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c",
   "signature": "daab33db17d49fe03c28d0c955043adcccd1dad8fd11e6145cdd2329a438a1de46dffcc24283cb9c7c6b914d465ea08050ca3f80c3e5501e7c5d909fec89bc03"
  },
  {
   "key": "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29",
   "signature": "3525199dfa9de791c34c03fc739644256011461388f0534a98de9ec99b7ac4d2de099fd89b5b830ef1eca4510f2146240f3e3edaf941a13992641e53d27db802"
  },
  {
   "addressAttributes": "a20157566120636f6d70726573736564206c656e6e612e706e67024100",
   "chainCode": "a388079e79ea1a8a2d38cd90da27cd506c2f1f964d43afe7b7079318924cac4d",
   "key": "4f483e905800b6b5fb9bea5b9ae5576d6cbd5afe4a1ae7850d1477914ea36822",
   "signature": "91882c1444f0b1ae4dada3d2d8a9230a016cd6ceba7dd5df7dfdb55f75abddcd44ae8574a072b833883fb81fe64d420a7e81fb9a34225b121d9439a85c775a0d"
  }
 ],
 "spends": "inputs",
 "validityInterval": {
  "invalidAfter": 4,
  "invalidBefore": 2
 },
 "votes": [
  {
   "issuer": {
    "id": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  }
 ],
 "withdrawals": {
  "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89": {
   "ada": {
    "lovelace": 100
   }
  }
 }
}`

	expectedMaryGolden = `{
 "certificates": [
  {
   "stakePool": {
    "cost": {
     "ada": {
      "lovelace": 5
     }
    },
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "margin": "1/10",
    "metadata": {
     "hash": "7b7d",
     "url": "consensus.pool"
    },
    "owners": [
     "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06"
    ],
    "pledge": {
     "ada": {
      "lovelace": 1
     }
    },
    "relays": [
     {
      "ipv4": "127.0.0.1",
      "ipv6": "2001:db8::1",
      "port": 3000,
      "type": "ipAddress"
     },
     {
      "hostname": "relay.example.com",
      "port": 3001,
      "type": "hostname"
     },
     {
      "hostname": "relay.example.com",
      "type": "hostname"
     }
    ],
    "rewardAccount": "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89",
    "vrfVerificationKeyHash": "c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c"
   },
   "type": "stakePoolRegistration"
  },
  {
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "retirementEpoch": 2
   },
   "type": "stakePoolRetirement"
  },
  {
   "delegate": {
    "id": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7",
    "vrfVerificationKeyHash": "c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c"
   },
   "issuer": {
    "id": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
   },
   "type": "genesisDelegation"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "type": "stakeCredentialRegistration"
  },
  {
   "credential": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
   "from": "script",
   "type": "stakeCredentialDeregistration"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5"
   },
   "type": "stakeDelegation"
  }
 ],
 "fee": {
  "ada": {
   "lovelace": 3
  }
 },
 "id": "8995b2f570315da2b46f11cd34fd8ae2bc474feda215ab896fe4c14cf36f445b",
 "inputs": [
  {
   "index": 0,
   "transaction": {
    "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
   }
  }
 ],
 "metadata": {
  "hash": "32e93baec5fceec344438f8a01e295503a3e0669cefe44ed9af8d8f3e5de1347",
  "labels": {
   "1": {
    "json": "string"
   },
   "2": {
    "cbor": "456279746573"
   },
   "3": {
    "json": 1
   },
   "4": {
    "json": [
     1,
     2
    ]
   },
   "5": {
    "cbor": "a1034162"
   }
  }
 },
 "mint": {
  "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541": {
   "636f75747473436f696e": 1000
  }
 },
 "outputs": [
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1gr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg2qqqqjdyqae",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1vr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg8d6n35",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "SNwyHcHsLKkgHureJMSaw356TrbR6nPPGU275kb9L7Hs5gLHD3gG6cpDfwRaXJuVU7EHjEg6fuqWtwsUtft2WMRufredYDY5C",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "value": {
    "ada": {
     "lovelace": 100
    },
    "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541": {
     "636f75747473436f696e": 1000
    }
   }
  }
 ],
 "proposals": [
  {
   "action": {
    "guardrails": null,
    "parameters": {
     "maxBlockHeaderSize": {
      "bytes": 4000
     }
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "guardrails": null,
    "type": "treasuryWithdrawals",
    "withdrawals": {
     "008b47844d92812fc30d1f0ac9b6fbf38778ccba9db8312ad9079079": {
      "ada": {
       "lovelace": 1
      }
     }
    }
   }
  },
  {
   "action": {
    "guardrails": null,
    "type": "treasuryWithdrawals",
    "withdrawals": {
     "8a95c8ed588306ea88860b54eb0c65e77dfab999789cc5e6ca008799": {
      "ada": {
       "lovelace": 1
      }
     }
    }
   }
  },
  {
   "action": {
    "source": "reserves",
    "target": "treasury",
    "type": "treasuryTransfer",
    "value": {
     "ada": {
      "lovelace": 1
     }
    }
   }
  }
 ],
 "requiredExtraScripts": [
  "3d3842be77b5044c96de18f23f75c8f9473e49b6f706252e7044af7c"
 ],
 "scripts": {
  "3d3842be77b5044c96de18f23f75c8f9473e49b6f706252e7044af7c": {
   "json": {
    "atLeast": 2,
    "clause": "some",
    "from": [
     {
      "clause": "all",
      "from": [
       {
        "clause": "after",
        "slot": 0
       },
       {
        "clause": "before",
        "slot": 9
       }
      ]
     },
     {
      "clause": "any",
      "from": [
       {
        "clause": "signature",
        "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
       },
       {
        "clause": "signature",
        "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
       }
      ]
     },
     {
      "clause": "signature",
      "from": "c7b31a062855f437a05caf5060582ea40e840ebe4b431ffdf84780db"
     }
    ]
   },
   "language": "native"
  },
  "83b9c461b3d246728731b55485e7af99be9a2de2b7904ca07ac89f25": {
   "json": {
    "atLeast": 2,
    "clause": "some",
    "from": [
     {
      "clause": "signature",
      "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
     },
     {
      "clause": "all",
      "from": [
       {
        "clause": "signature",
        "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
       },
       {
        "clause": "signature",
        "from": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a"
       }
      ]
     },
     {
      "clause": "any",
      "from": [
       {
        "clause": "signature",
        "from": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
       },
       {
        "clause": "signature",
        "from": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7"
       }
      ]
     }
    ]
   },
   "language": "native"
  }
 },
 "signatories": [
  {
   "key": "8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c",
   "signature": "daab33db17d49fe03c28d0c955043adcccd1dad8fd11e6145cdd2329a438a1de46dffcc24283cb9c7c6b914d465ea08050ca3f80c3e5501e7c5d909fec89bc03"
  },
  {
   "key": "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29",
   "signature": "3525199dfa9de791c34c03fc739644256011461388f0534a98de9ec99b7ac4d2de099fd89b5b830ef1eca4510f2146240f3e3edaf941a13992641e53d27db802"
  },
  {
   "addressAttributes": "a20157566120636f6d70726573736564206c656e6e612e706e67024100",
   "chainCode": "a388079e79ea1a8a2d38cd90da27cd506c2f1f964d43afe7b7079318924cac4d",
   "key": "4f483e905800b6b5fb9bea5b9ae5576d6cbd5afe4a1ae7850d1477914ea36822",
   "signature": "91882c1444f0b1ae4dada3d2d8a9230a016cd6ceba7dd5df7dfdb55f75abddcd44ae8574a072b833883fb81fe64d420a7e81fb9a34225b121d9439a85c775a0d"
  }
 ],
 "spends": "inputs",
 "validityInterval": {
  "invalidAfter": 4,
  "invalidBefore": 2
 },
 "votes": [
  {
   "issuer": {
    "id": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  }
 ],
 "withdrawals": {
  "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89": {
   "ada": {
    "lovelace": 100
   }
  }
 }
}`

	expectedAlonzoBootstrap = `{
 "fee": {
  "ada": {
   "lovelace": 200000
  }
 },
 "id": "a8fa4293645facb2a0332f4dfc442dff3fc9ca021c95ee908df5d9605e3825be",
 "inputs": [
  {
   "index": 0,
   "transaction": {
    "id": "4843cf2e582b2f9ce37600e5ab4cc678991f988f8780fed05407f9537f7712bd"
   }
  }
 ],
 "outputs": [
  {
   "address": "addr_test1vp8cprhse9pnnv7f4l3n6pj0afq2hjm6f7r2205dz0583egagfjah",
   "value": {
    "ada": {
     "lovelace": 29999999999800000
    }
   }
  }
 ],
 "signatories": [
  {
   "addressAttributes": "a1024102",
   "chainCode": "27aaab4b53635ae1a1060bd65f8c176ff3efbad1b0553ebd5622000c08e67858",
   "key": "faaa72b55e6dcc6c525be6546762057ac60338dcaa1a8d02022772843a3cc150",
   "signature": "313d20e5d3b2a65a7b85974b49ae3fde570011b5b379e00499ceb62d5e5ee13248c736e981b4cab3da153d2befdbf036aa1650eec3bb502f2737f70eba476c0a"
  }
 ],
 "spends": "inputs",
 "validityInterval": {}
}`

	expectedAlonzoUpdate = `{
 "fee": {
  "ada": {
   "lovelace": 206597
  }
 },
 "id": "214bdcf674d45db7ecece7e6c7aa020a3741c0fdcf13791af2a1cafbfaf97365",
 "inputs": [
  {
   "index": 3,
   "transaction": {
    "id": "e3ca57e8f323265742a8f4e79ff9af884c9ff8719bd4f7788adaea4c33ba07b6"
   }
  }
 ],
 "outputs": [
  {
   "address": "addr_test1vp8cprhse9pnnv7f4l3n6pj0afq2hjm6f7r2205dz0583egagfjah",
   "value": {
    "ada": {
     "lovelace": 29699998493355610
    }
   }
  }
 ],
 "proposals": [
  {
   "action": {
    "parameters": {
     "federatedBlockProductionRatio": "0/1"
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "parameters": {
     "federatedBlockProductionRatio": "0/1"
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "parameters": {
     "federatedBlockProductionRatio": "0/1"
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "parameters": {
     "federatedBlockProductionRatio": "0/1"
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "parameters": {
     "federatedBlockProductionRatio": "0/1"
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "parameters": {
     "federatedBlockProductionRatio": "0/1"
    },
    "type": "protocolParametersUpdate"
   }
  },
  {
   "action": {
    "parameters": {
     "federatedBlockProductionRatio": "0/1"
    },
    "type": "protocolParametersUpdate"
   }
  }
 ],
 "signatories": [
  {
   "key": "76fc870e45e0f0b16d6f42ba4a2b65f0e1921193ef7c255060b0d1e80bbab7af",
   "signature": "48d0df1d2c72004eafe9ed12ddc17d4e5d40c80089b42cc1bf08c73f9e360a9845735d0bd88002f2db9d196486508499f6de1bea2377d05ec29ee8d8edebd208"
  },
  {
   "key": "adb240669de458252fa7c7672d1eaab20a4653ea8a005a30e0d1d829688a0a47",
   "signature": "8e2631f516f76615b2aaa167477e524d0faa2b763982c90f93dc706288cebec8fa2399630a588d121fdba349d426816b325744dfceab6f805b90b64006dd110d"
  },
  {
   "key": "efc4a56325e95a2c08b3747d26bfefcbf57be323a47a5853ee51b28fb4caafba",
   "signature": "ecda4846ca5e854f4ab118ca9e1739ffb89dc3b24764e3a59fc56e4ff82016927c2f6072afda3f559971e16108ce3787e9b8bd2e1954b50ee89707869172d70f"
  },
  {
   "key": "ae29c552228a08f3c563450b10a9f548f4602d598e4b78dd4d70edaf12ba548d",
   "signature": "811c3b2acb54a3b8c98bb6e9e88b4c1c5209676f4283bdb9c4145afde35c9398e36beb18658eda8c97cf2953eddce0b855568855e4c32e5440ba893d63a20e03"
  },
  {
   "key": "15a2c7d9be47fd74b7d584679bdf0de9f3f812dc7a9be19b9e25405ccc0ea7c2",
   "signature": "e01f1d4ceedb7ee977b4250c49a1a7fc89ba7f6415dc1c18678cca1a0b083fcc1ae8ff5b128919be16521657d8f2546fd7a34b80b063d10ab48fda817749cf02"
  },
  {
   "key": "2449d25504cf1ab893c75fa500c90a84236c3010cd3c6c3e36212f34f878ba2e",
   "signature": "4a6e03a02bf16a6510da4cc18ff1ea53f38b207289b798e40703024f7f7f5333e9c61f769d3eaf7b2359a39e64fc884251f057e9303a22ac681b917e56e4e40d"
  },
  {
   "key": "8703bb3492fb2df024e5efd01bad4529c74e4682bad2dbe9ac4df4eb732e8781",
   "signature": "3d4756b636f5fa75447fa3d948d47d3d5716aa33bf1a6a5856daba045e8d48249fd4a56e910618882c50146b7ad1c027137766104e7687a0fdf946d60049ac0e"
  },
  {
   "key": "9c008718805a7329ab2b09f4ee25bf6b964a2423d9d9c290a9e5f0de2bd1ed63",
   "signature": "b7ebe19062a2a174ab68146675a8868ce2bc82bb92cd74fca7545a36e85dea71f53f6619258d0fe63218b96c2ee534182aff7d45f892b5fe029ecf7a494e170a"
  }
 ],
 "spends": "inputs",
 "validityInterval": {},
 "votes": [
  {
   "issuer": {
    "id": "12b0f443d02861948a0fce9541916b014e8402984c7b83ad70a834ce",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  },
  {
   "issuer": {
    "id": "3df542796a64e399b60c74acfbdb5afa1e114532fa36b46d6368ef3a",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  },
  {
   "issuer": {
    "id": "93fd5083ff20e7ab5570948831730073143bea5a5d5539852ed45889",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  },
  {
   "issuer": {
    "id": "a86cab3ea72eabb2e8aafbbf4abbd2ba5bdfd04eea26a39b126a78e4",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  },
  {
   "issuer": {
    "id": "b799804a28885bd49c0e1b99d8b3b26de0fac17a5cf651ecf0c872f0",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  },
  {
   "issuer": {
    "id": "d125812d6ab973a2c152a0525b7fd32d36ff13555a427966a9cac9b1",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  },
  {
   "issuer": {
    "id": "ef27651990a26449a40767d5e06cdef1670a3f3ff4b951d385b51787",
    "role": "genesisDelegate"
   },
   "vote": "yes"
  }
 ]
}`

	expectedBabbageMint = `{
 "fee": {
  "ada": {
   "lovelace": 191945
  }
 },
 "id": "e5602443710892625b8526d2499b29d25b8f5d830eb5bb374323fdb74e17a674",
 "inputs": [
  {
   "index": 0,
   "transaction": {
    "id": "2ca3fb74bc6797ac73fe8ea92343c6adc7d52f98e19984b5f6096649c324f831"
   }
  }
 ],
 "metadata": {
  "hash": "d8b67516b427c350445ff30b63ed0b1f3a88d24f0c4c9b43cb5e2493675a8b41",
  "labels": {
   "721": {
    "json": {
     "6c969320597b755454ff3653ad09725d590c570827a129aeb4385526": {
      "TestBudzPreview_35": {
       "Collection": "TestBudzPreview 2022",
       "Copyright": "Vendi 2022",
       "image": "ipfs://QmRhTTbUrPYEw3mJGGhQqQST9k86v1DPBiTTWJGKDJsVFw",
       "name": "TESTBUDZPREVIEW No 35"
      }
     }
    }
   }
  }
 },
 "mint": {
  "6c969320597b755454ff3653ad09725d590c570827a129aeb4385526": {
   "546573744275647a507265766965775f3335": 1
  }
 },
 "outputs": [
  {
   "address": "addr_test1qrwanxlqh9k668ap485rqtxxrlhaj8vs56atpu6ykgw9yu0l0dw5r75vk42mv3ykq8vyjeaanvpytg79xqzymqy5acmqt58ltc",
   "value": {
    "6c969320597b755454ff3653ad09725d590c570827a129aeb4385526": {
     "546573744275647a507265766965775f3335": 1
    },
    "ada": {
     "lovelace": 1224040
    }
   }
  },
  {
   "address": "addr_test1qzk4cdm4gxvqku6ef63xa97e73lr44w4wxf8xfktmm2ljnye855lqlxzagqjet9tyhdr7ewl7exp92rcrg2hhf6ma2fqsda33k",
   "value": {
    "ada": {
     "lovelace": 8584015
    }
   }
  }
 ],
 "scripts": {
  "6c969320597b755454ff3653ad09725d590c570827a129aeb4385526": {
   "json": {
    "clause": "signature",
    "from": "c84e8193d0e8895fb31991c842c1a7196590622a5097e18a5a311358"
   },
   "language": "native"
  }
 },
 "signatories": [
  {
   "key": "48dfa45a92b1135201d5d61ec9b97b71b5e97403ca3579710d1f2f142dc61f61",
   "signature": "e7001391b9dd16a9a47b18505626a2fca6c076a3e03b296af6ec4773760949aba5986acd787a810b6d2e9699c3c64d803abf6d02c91f8959182bbf048862580c"
  },
  {
   "key": "4cda46a384088218250625ec2dca7dc1db4169a2db5664e3ece0a4be803b55a1",
   "signature": "65f82242bf503393a012d2aad1e8a8fa71bbfb2b19a5fabeb6d3d1cc570c1f4f9ba2321309a177fc76e280e54318ec5a1dee3c79f89d501561edebf17fbd3507"
  }
 ],
 "spends": "inputs",
 "validityInterval": {
  "invalidAfter": 729739,
  "invalidBefore": 0
 }
}`

	expectedBabbageInvalid = `{
 "collateralReturn": {
  "address": "addr_test1qqfeuxdgnhuu94sndxee5qzr5r3q5madtmmyycmfj7qqdkldhy5cymjfamsl4g8ljg8slzjyrusvdwaz5zysvcw6aemq0kprxv",
  "value": {
   "ada": {
    "lovelace": 7000000
   }
  }
 },
 "collaterals": [
  {
   "index": 0,
   "transaction": {
    "id": "68ffd87548096ca9858fce9585fe9a284937a1e01198d298ea3c153ed82dee6b"
   }
  }
 ],
 "datums": {
  "15461aa490b224fe541f3568e5d7704e0d88460cde9f418f700e2b6864d8d3c9": "19077a"
 },
 "fee": {
  "ada": {
   "lovelace": 2000000
  }
 },
 "id": "0818d879d341dd2eb13c3d60a5f4a0ace12b570d83ce01291a8d5b367ae05528",
 "inputs": [
  {
   "index": 1,
   "transaction": {
    "id": "0c07395aed88bdddc6de0518d1462dd0ec7e52e1e3a53599f7cdb24dc80237f8"
   }
  }
 ],
 "outputs": [
  {
   "address": "addr_test1qqfeuxdgnhuu94sndxee5qzr5r3q5madtmmyycmfj7qqdkldhy5cymjfamsl4g8ljg8slzjyrusvdwaz5zysvcw6aemq0kprxv",
   "value": {
    "ada": {
     "lovelace": 48000000
    }
   }
  }
 ],
 "redeemers": [
  {
   "executionUnits": {
    "cpu": 10,
    "memory": 10
   },
   "redeemer": "187b",
   "validator": {
    "index": 0,
    "purpose": "spend"
   }
  }
 ],
 "scriptIntegrityHash": "192d0c0c2c2320e843e080b5f91a9ca35155bc50f3ef3bfdbc72c1711b86367e",
 "scripts": {
  "51936f3c98a04b6609aa9b5c832ba1182cf43a58e534fcc05db09d69": {
   "cbor": "46010000222601",
   "language": "plutus:v2"
  }
 },
 "signatories": [
  {
   "key": "e08ae686e97154ec101fa1a8e24db8318f9831cf7440a8758572e19ddb16db09",
   "signature": "1d8ce746703f2dcc7c1ec8dfc9ad1c844cbc74c1e0fb883266926124b7879f207e305cddd17d5eae86cda5230f2f7d727ac4577e170acaa366c960bdb52e540a"
  }
 ],
 "spends": "collaterals",
 "totalCollateral": {
  "ada": {
   "lovelace": 3000000
  }
 }
}`

	expectedConwayGolden = `{
 "certificates": [
  {
   "stakePool": {
    "cost": {
     "ada": {
      "lovelace": 5
     }
    },
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "margin": "1/10",
    "metadata": {
     "hash": "7b7d",
     "url": "consensus.pool"
    },
    "owners": [
     "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06"
    ],
    "pledge": {
     "ada": {
      "lovelace": 1
     }
    },
    "relays": [
     {
      "ipv4": "127.0.0.1",
      "ipv6": "2001:db8::1",
      "port": 3000,
      "type": "ipAddress"
     },
     {
      "hostname": "relay.example.com",
      "port": 3001,
      "type": "hostname"
     },
     {
      "hostname": "relay.example.com",
      "type": "hostname"
     }
    ],
    "rewardAccount": "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89",
    "vrfVerificationKeyHash": "c5e21ab1c9f6022d81c3b25e3436cb7f1df77f9652ae3e1310c28e621dd87b4c"
   },
   "type": "stakePoolRegistration"
  },
  {
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5",
    "retirementEpoch": 2
   },
   "type": "stakePoolRetirement"
  },
  {
   "credential": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a",
   "deposit": {
    "ada": {
     "lovelace": 2000000
    }
   },
   "from": "verificationKey",
   "type": "stakeCredentialRegistration"
  },
  {
   "credential": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a",
   "deposit": {
    "ada": {
     "lovelace": 2000000
    }
   },
   "from": "verificationKey",
   "type": "stakeCredentialDeregistration"
  },
  {
   "credential": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5",
   "from": "verificationKey",
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5"
   },
   "type": "stakeDelegation"
  },
  {
   "credential": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7",
   "delegateRepresentative": {
    "from": "verificationKey",
    "id": "58e1b65718531b42494610c506cef10ff031fa817a8ff75c0ab180e7",
    "type": "registered"
   },
   "from": "verificationKey",
   "type": "stakeDelegation"
  },
  {
   "credential": "eccbfb5c619673f0648a42cc2f822c81cbc34aee41274638e89a7af5",
   "delegateRepresentative": {
    "from": "verificationKey",
    "id": "23f44e7e83a1cd7624805a7d6d16c5fca5317aaa1da99fc05e8cdf26",
    "type": "registered"
   },
   "from": "verificationKey",
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5"
   },
   "type": "stakeDelegation"
  },
  {
   "credential": "1a7d5e232ad01edfcd4d8d651b616364c11cdc041bb5b92a4a01575e",
   "delegateRepresentative": {
    "from": "script",
    "id": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
    "type": "registered"
   },
   "from": "verificationKey",
   "type": "stakeDelegation"
  },
  {
   "credential": "0fb2c57096165367d49491db222d5fc66d38f59be2c1cb467f002ac2",
   "delegateRepresentative": {
    "type": "abstain"
   },
   "from": "verificationKey",
   "type": "stakeDelegation"
  },
  {
   "credential": "4406a6672efe0e5fd6d9fbcc8dc37829d72617257609a1eba5acf191",
   "delegateRepresentative": {
    "type": "noConfidence"
   },
   "from": "verificationKey",
   "type": "stakeDelegation"
  },
  {
   "credential": "4b279a388de46bb4d33c4df64da357640be900b04625a43651b7b059",
   "deposit": {
    "ada": {
     "lovelace": 2000000
    }
   },
   "from": "verificationKey",
   "type": "stakeCredentialRegistration"
  },
  {
   "credential": "4b279a388de46bb4d33c4df64da357640be900b04625a43651b7b059",
   "from": "verificationKey",
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5"
   },
   "type": "stakeDelegation"
  },
  {
   "delegateRepresentative": {
    "from": "verificationKey",
    "id": "4c21301b7d9035bb9c6934061a30bf21a8988eede2182e64b6dc0ff7",
    "type": "registered"
   },
   "deposit": {
    "ada": {
     "lovelace": 500000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "type": "delegateRepresentativeRegistration"
  },
  {
   "delegateRepresentative": {
    "from": "verificationKey",
    "id": "4c21301b7d9035bb9c6934061a30bf21a8988eede2182e64b6dc0ff7",
    "type": "registered"
   },
   "deposit": {
    "ada": {
     "lovelace": 500001
    }
   },
   "type": "delegateRepresentativeRetirement"
  },
  {
   "delegateRepresentative": {
    "from": "verificationKey",
    "id": "4c21301b7d9035bb9c6934061a30bf21a8988eede2182e64b6dc0ff7",
    "type": "registered"
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "type": "delegateRepresentativeUpdate"
  },
  {
   "delegate": {
    "from": "verificationKey",
    "id": "92bf8969a49623af689a49861adf7639b25fd663c95733f147f44e71",
    "status": "authorized"
   },
   "member": {
    "from": "verificationKey",
    "id": "6d8143487c22dc58eceb5b53f9876e008f052212542d25a0ae8b859b"
   },
   "type": "constitutionalCommitteeDelegation"
  },
  {
   "member": {
    "from": "verificationKey",
    "id": "6d8143487c22dc58eceb5b53f9876e008f052212542d25a0ae8b859b"
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "type": "constitutionalCommitteeRetirement"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "type": "stakeCredentialRegistration"
  },
  {
   "credential": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541",
   "from": "script",
   "type": "stakeCredentialDeregistration"
  },
  {
   "credential": "0d6a577e9441ad8ed9663931906e4d43ece8f82c712b1d0235affb06",
   "from": "verificationKey",
   "stakePool": {
    "id": "pool1p449wl55gxkcaktx8yceqmjdg0kw37pvwy436q344lasv85l0w5"
   },
   "type": "stakeDelegation"
  }
 ],
 "collateralReturn": {
  "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
  "value": {
   "ada": {
    "lovelace": 8675309
   }
  }
 },
 "collaterals": [
  {
   "index": 0,
   "transaction": {
    "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
   }
  }
 ],
 "datums": {
  "7518d3a5019ba0fdb49cfce3ebf8ca13ba5e9ca154151010f6a3277d42d91ec6": "d8799f9f00ffa1014131ff"
 },
 "fee": {
  "ada": {
   "lovelace": 3
  }
 },
 "id": "38cc794b8eb75c242a0fb06531ac938e7c1d660c9352dc0aece214187acd43c2",
 "inputs": [
  {
   "index": 0,
   "transaction": {
    "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
   }
  }
 ],
 "metadata": {
  "hash": "b8af636aae59c9aa4644eccdc9193757da7a4ec356d068995d30c3ccfdf1a36d",
  "labels": {
   "1": {
    "json": "string"
   },
   "2": {
    "cbor": "456279746573"
   },
   "3": {
    "json": 1
   },
   "4": {
    "json": [
     1,
     2
    ]
   },
   "5": {
    "cbor": "a1034162"
   }
  }
 },
 "mint": {
  "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541": {
   "636f75747473436f696e": 1000
  }
 },
 "network": "mainnet",
 "outputs": [
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1gr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg2qqqqjdyqae",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1vr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsg8d6n35",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "SNwyHcHsLKkgHureJMSaw356TrbR6nPPGU275kb9L7Hs5gLHD3gG6cpDfwRaXJuVU7EHjEg6fuqWtwsUtft2WMRufredYDY5C",
   "value": {
    "ada": {
     "lovelace": 100000
    }
   }
  },
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "value": {
    "ada": {
     "lovelace": 100
    },
    "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541": {
     "636f75747473436f696e": 1000
    }
   }
  },
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "datumHash": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25",
   "value": {
    "ada": {
     "lovelace": 100
    },
    "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5": {
     "636f75747473436f696e": 1000
    }
   }
  },
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "datum": "d8799f9f00ffa1014131ff",
   "script": {
    "cbor": "4701000022220011",
    "language": "plutus:v1"
   },
   "value": {
    "ada": {
     "lovelace": 100
    },
    "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541": {
     "636f75747473436f696e": 1000
    }
   }
  },
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "datum": "d8799f9f00ffa1014131ff",
   "script": {
    "cbor": "4701000022220011",
    "language": "plutus:v2"
   },
   "value": {
    "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a": {
     "636f75747473436f696e": 1000
    },
    "ada": {
     "lovelace": 100
    }
   }
  },
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "script": {
    "json": {
     "atLeast": 2,
     "clause": "some",
     "from": [
      {
       "clause": "signature",
       "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
      },
      {
       "clause": "all",
       "from": [
        {
         "clause": "signature",
         "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
        },
        {
         "clause": "signature",
         "from": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a"
        }
       ]
      },
      {
       "clause": "any",
       "from": [
        {
         "clause": "signature",
         "from": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
        },
        {
         "clause": "signature",
         "from": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7"
        }
       ]
      }
     ]
    },
    "language": "native"
   },
   "value": {
    "ada": {
     "lovelace": 100
    },
    "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5": {
     "636f75747473436f696e": 1000
    }
   }
  },
  {
   "address": "addr_test1qr9exkzjnh6898pjg632qv7tnqs6h073dhjg3qq9jp9tcsgddftha9zp4k8dje3exxgxun2ran50str39vwsydd0lvrqvdlwme",
   "datum": "d8799f9f00ffa1014131ff",
   "script": {
    "cbor": "4701000022220011",
    "language": "plutus:v3"
   },
   "value": {
    "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a": {
     "636f75747473436f696e": 1000
    },
    "ada": {
     "lovelace": 100
    }
   }
  }
 ],
 "proposals": [
  {
   "action": {
    "type": "information"
   },
   "deposit": {
    "ada": {
     "lovelace": 1000000000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "returnAccount": "stake_test1uqxefct5wvh0n2h88uu44dz9q7l6nq7k2q3uzx54ruxr9eqqjclmh"
  },
  {
   "action": {
    "ancestor": {
     "index": 0,
     "transaction": {
      "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
     }
    },
    "guardrails": {
     "hash": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
    },
    "parameters": {
     "collateralPercentage": 150,
     "constitutionalCommitteeMaxTermLength": 73,
     "constitutionalCommitteeMinSize": 7,
     "delegateRepresentativeDeposit": {
      "ada": {
       "lovelace": 500000000
      }
     },
     "delegateRepresentativeMaxIdleTime": 20,
     "delegateRepresentativeVotingThresholds": {
      "constitution": "3/4",
      "constitutionalCommittee": {
       "default": "67/100",
       "stateOfNoConfidence": "3/5"
      },
      "hardForkInitiation": "3/5",
      "noConfidence": "67/100",
      "protocolParametersUpdate": {
       "economic": "67/100",
       "governance": "3/4",
       "network": "67/100",
       "technical": "67/100"
      },
      "treasuryWithdrawals": "67/100"
     },
     "desiredNumberOfStakePools": 500,
     "governanceActionDeposit": {
      "ada": {
       "lovelace": 100000000000
      }
     },
     "governanceActionLifetime": 6,
     "maxBlockBodySize": {
      "bytes": 65536
     },
     "maxBlockHeaderSize": {
      "bytes": 1100
     },
     "maxCollateralInputs": 3,
     "maxExecutionUnitsPerBlock": {
      "cpu": 20000000000,
      "memory": 62000000
     },
     "maxExecutionUnitsPerTransaction": {
      "cpu": 10000000000,
      "memory": 14000000
     },
     "maxTransactionSize": {
      "bytes": 16384
     },
     "maxValueSize": {
      "bytes": 5000
     },
     "minFeeCoefficient": 44,
     "minFeeConstant": {
      "ada": {
       "lovelace": 155381
      }
     },
     "minFeeReferenceScripts": {
      "base": 15.0,
      "multiplier": 1.2,
      "range": 25600
     },
     "minStakePoolCost": {
      "ada": {
       "lovelace": 340000000
      }
     },
     "minUtxoDepositCoefficient": 4310,
     "monetaryExpansion": "3/1000",
     "plutusCostModels": {
      "plutus:v1": 216,
      "plutus:v2": 225,
      "plutus:v3": 251
     },
     "scriptExecutionPrices": {
      "cpu": "721/10000000",
      "memory": "577/10000"
     },
     "stakeCredentialDeposit": {
      "ada": {
       "lovelace": 2000000
      }
     },
     "stakePoolDeposit": {
      "ada": {
       "lovelace": 500000000
      }
     },
     "stakePoolPledgeInfluence": "3/10",
     "stakePoolRetirementEpochBound": 18,
     "stakePoolVotingThresholds": {
      "constitutionalCommittee": {
       "default": "51/100",
       "stateOfNoConfidence": "51/100"
      },
      "hardForkInitiation": "51/100",
      "noConfidence": "51/100",
      "protocolParametersUpdate": {
       "security": "51/100"
      }
     },
     "treasuryExpansion": "1/5"
    },
    "type": "protocolParametersUpdate"
   },
   "deposit": {
    "ada": {
     "lovelace": 1000000000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "returnAccount": "stake_test1uqxefct5wvh0n2h88uu44dz9q7l6nq7k2q3uzx54ruxr9eqqjclmh"
  },
  {
   "action": {
    "ancestor": {
     "index": 0,
     "transaction": {
      "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
     }
    },
    "type": "hardForkInitiation",
    "version": {
     "major": 10,
     "minor": 0
    }
   },
   "deposit": {
    "ada": {
     "lovelace": 1000000000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "returnAccount": "stake_test1uqxefct5wvh0n2h88uu44dz9q7l6nq7k2q3uzx54ruxr9eqqjclmh"
  },
  {
   "action": {
    "guardrails": {
     "hash": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a"
    },
    "type": "treasuryWithdrawals",
    "withdrawals": {
     "stake_test1uqxefct5wvh0n2h88uu44dz9q7l6nq7k2q3uzx54ruxr9eqqjclmh": {
      "ada": {
       "lovelace": 1000000000
      }
     }
    }
   },
   "deposit": {
    "ada": {
     "lovelace": 1000000000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "returnAccount": "stake_test1uqxefct5wvh0n2h88uu44dz9q7l6nq7k2q3uzx54ruxr9eqqjclmh"
  },
  {
   "action": {
    "ancestor": {
     "index": 0,
     "transaction": {
      "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
     }
    },
    "type": "noConfidence"
   },
   "deposit": {
    "ada": {
     "lovelace": 1000000000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "returnAccount": "stake_test1uqxefct5wvh0n2h88uu44dz9q7l6nq7k2q3uzx54ruxr9eqqjclmh"
  },
  {
   "action": {
    "ancestor": {
     "index": 0,
     "transaction": {
      "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
     }
    },
    "members": {
     "added": [
      {
       "from": "verificationKey",
       "id": "1cd2b7f71d400aaabd4f85803ae5ff6f77c1a978586fda00e174216c",
       "mandate": {
        "epoch": 10
       }
      }
     ],
     "removed": []
    },
    "quorum": "3/5",
    "type": "constitutionalCommittee"
   },
   "deposit": {
    "ada": {
     "lovelace": 500000000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "returnAccount": "stake_test1urs2w9p3nqfv8amnhgzwchtt8l7dt2kc2qrgqkcy0vyz2sgcp89zz"
  },
  {
   "action": {
    "ancestor": {
     "index": 0,
     "transaction": {
      "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
     }
    },
    "guardrails": {
     "hash": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
    },
    "metadata": {
     "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
     "url": "https://example.com"
    },
    "type": "constitution"
   },
   "deposit": {
    "ada": {
     "lovelace": 1000000000
    }
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "returnAccount": "stake_test1uqxefct5wvh0n2h88uu44dz9q7l6nq7k2q3uzx54ruxr9eqqjclmh"
  }
 ],
 "redeemers": [
  {
   "executionUnits": {
    "cpu": 5000,
    "memory": 5000
   },
   "redeemer": "d87a9f9f01ffa1024132ff",
   "validator": {
    "index": 0,
    "purpose": "spend"
   }
  },
  {
   "executionUnits": {
    "cpu": 5000,
    "memory": 5000
   },
   "redeemer": "d87a9f9f01ffa1024132ff",
   "validator": {
    "index": 1,
    "purpose": "mint"
   }
  },
  {
   "executionUnits": {
    "cpu": 5000,
    "memory": 5000
   },
   "redeemer": "d87a9f9f01ffa1024132ff",
   "validator": {
    "index": 2,
    "purpose": "publish"
   }
  },
  {
   "executionUnits": {
    "cpu": 5000,
    "memory": 5000
   },
   "redeemer": "d87a9f9f01ffa1024132ff",
   "validator": {
    "index": 3,
    "purpose": "withdraw"
   }
  },
  {
   "executionUnits": {
    "cpu": 5001,
    "memory": 5000
   },
   "redeemer": "d87a9f9f01ffa1024132ff",
   "validator": {
    "index": 0,
    "purpose": "vote"
   }
  },
  {
   "executionUnits": {
    "cpu": 6001,
    "memory": 6000
   },
   "redeemer": "d87a9f9f01ffa1024132ff",
   "validator": {
    "index": 0,
    "purpose": "propose"
   }
  }
 ],
 "references": [
  {
   "index": 0,
   "transaction": {
    "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
   }
  }
 ],
 "requiredExtraScripts": [
  "3d3842be77b5044c96de18f23f75c8f9473e49b6f706252e7044af7c",
  "f3fbfa47030ad28189ae30b6218704ebe707f3035e5526e5a391df4d",
  "f6210ccd14db6200883b2d2f678388160de1fee4a16554478c03c2bf",
  "f630ed7a34084de8bd767d21f345c42e35b5a25165e5aba335c33766"
 ],
 "requiredExtraSignatories": [
  "f81ce66e0f52da5ca48193386e7511fde5b030a307b4c3681736c6f0"
 ],
 "scriptIntegrityHash": "9e1199a988ba72ffd6e9c269cadb3b53b5f360ff99f112d9b2ee30c4d74ad88b",
 "scripts": {
  "3d3842be77b5044c96de18f23f75c8f9473e49b6f706252e7044af7c": {
   "json": {
    "atLeast": 2,
    "clause": "some",
    "from": [
     {
      "clause": "all",
      "from": [
       {
        "clause": "after",
        "slot": 0
       },
       {
        "clause": "before",
        "slot": 9
       }
      ]
     },
     {
      "clause": "any",
      "from": [
       {
        "clause": "signature",
        "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
       },
       {
        "clause": "signature",
        "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
       }
      ]
     },
     {
      "clause": "signature",
      "from": "c7b31a062855f437a05caf5060582ea40e840ebe4b431ffdf84780db"
     }
    ]
   },
   "language": "native"
  },
  "58503a1d89a21fc9fc53d6a7cccef47341175a8f47636f57ccbdca2d": {
   "cbor": "4701000022220011",
   "language": "plutus:v1"
  },
  "83b9c461b3d246728731b55485e7af99be9a2de2b7904ca07ac89f25": {
   "json": {
    "atLeast": 2,
    "clause": "some",
    "from": [
     {
      "clause": "signature",
      "from": "0d94e174732ef9aae73f395ab44507bfa983d65023c11a951f0c32e4"
     },
     {
      "clause": "all",
      "from": [
       {
        "clause": "signature",
        "from": "e0a714319812c3f773ba04ec5d6b3ffcd5aad85006805b047b082541"
       },
       {
        "clause": "signature",
        "from": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a"
       }
      ]
     },
     {
      "clause": "any",
      "from": [
       {
        "clause": "signature",
        "from": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5"
       },
       {
        "clause": "signature",
        "from": "65fc709a5e019b8aba76f6977c1c8770e4b36fa76f434efc588747b7"
       }
      ]
     }
    ]
   },
   "language": "native"
  },
  "f3fbfa47030ad28189ae30b6218704ebe707f3035e5526e5a391df4d": {
   "cbor": "4701000022220011",
   "language": "plutus:v2"
  },
  "f6210ccd14db6200883b2d2f678388160de1fee4a16554478c03c2bf": {
   "cbor": "450100002261",
   "language": "plutus:v1"
  },
  "f630ed7a34084de8bd767d21f345c42e35b5a25165e5aba335c33766": {
   "cbor": "4701000022220011",
   "language": "plutus:v3"
  }
 },
 "signatories": [
  {
   "key": "8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c",
   "signature": "04f05f06bc98437ee4b2b3d1997e466e767b75fa855ad0e7e2f1117b67ffd3cbeb473ec28d781d9f053a9f305a005eb21c56af82361598f10885f325cc719e00"
  },
  {
   "key": "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29",
   "signature": "22b44d991f5224cfb387932c38bceeb0952c390b931422aff3fbc7876547463cb7723a69fe26d24c83763e9bc4be5b6252073b8a375c1e2fd5b405e8aa61e60c"
  },
  {
   "addressAttributes": "a20157566120636f6d70726573736564206c656e6e612e706e67024100",
   "chainCode": "a388079e79ea1a8a2d38cd90da27cd506c2f1f964d43afe7b7079318924cac4d",
   "key": "4f483e905800b6b5fb9bea5b9ae5576d6cbd5afe4a1ae7850d1477914ea36822",
   "signature": "6aa4119994ecc637634d3c4fdaba3a69b0d5f8d7de2fff612a90f4e81266498aabf7af907b29f4e0d77c9be7a77de8d21044128c8f09387e593fd7e4f0581305"
  }
 ],
 "spends": "inputs",
 "totalCollateral": {
  "ada": {
   "lovelace": 8675309
  }
 },
 "treasury": {
  "donation": {
   "ada": {
    "lovelace": 1000000
   }
  },
  "value": {
   "ada": {
    "lovelace": 867530900000
   }
  }
 },
 "validityInterval": {
  "invalidAfter": 4,
  "invalidBefore": 2
 },
 "votes": [
  {
   "issuer": {
    "from": "verificationKey",
    "id": "b16b56f5ec064be6ac3cab6035efae86b366cc3dc4a0d571603d70e5",
    "role": "constitutionalCommittee"
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "proposal": {
    "index": 0,
    "transaction": {
     "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
    }
   },
   "vote": "abstain"
  },
  {
   "issuer": {
    "from": "verificationKey",
    "id": "a646474b8f5431261506b6c273d307c7569a4eb6c96b42dd4a29520a",
    "role": "delegateRepresentative"
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "proposal": {
    "index": 0,
    "transaction": {
     "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
    }
   },
   "vote": "no"
  },
  {
   "issuer": {
    "id": "pool1uzn3gvvcztplwua6qnk966elln264kzsq6q9kprmpqj5zytzn03",
    "role": "stakePoolOperator"
   },
   "metadata": {
    "hash": "03170a2e7597b7b7e3d84c05391d139a62b157e78786d8c082f29dcf4c111314",
    "url": "https://example.com"
   },
   "proposal": {
    "index": 0,
    "transaction": {
     "id": "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
    }
   },
   "vote": "yes"
  }
 ],
 "withdrawals": {
  "stake_test1uqxk54m7j3q6mrkevcunryrwf4p7e68c93cjk8gzxkhlkpsfpjx89": {
   "ada": {
    "lovelace": 100
   }
  }
 }
}`
)

func hashBytes(n int, fill byte) []byte {
	return bytes.Repeat([]byte{fill}, n)
}

// credCbor is a stake or payment credential, [kind, hash]: 0 for a key hash,
// 1 for a script hash.
func credCbor(kind byte, fill byte) []byte {
	return append([]byte{0x82, kind, 0x58, 0x1c}, hashBytes(28, fill)...)
}

func cborMapOf(pairs ...[]byte) cbor.RawMessage {
	if len(pairs)%2 != 0 || len(pairs) >= 48 {
		panic("cborMapOf takes up to 23 key/value pairs")
	}
	out := []byte{0xa0 + byte(len(pairs)/2)}
	for _, p := range pairs {
		out = append(out, p...)
	}
	return out
}

func mustCbor(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := cbor.Encode(v)
	require.NoError(t, err)
	return raw
}

func accountBytes(header byte, fill byte) []byte {
	return append([]byte{header}, hashBytes(28, fill)...)
}

func addressString(t *testing.T, raw []byte) string {
	t.Helper()
	addr, err := lcommon.NewAddressFromBytes(raw)
	require.NoError(t, err)
	return addr.String()
}

// dijkstraTransaction decodes [body, witnesses, is_valid, auxiliary data]
// the way a node receives a Dijkstra transaction, and returns the body's
// bytes, whose hash is the transaction id.
func dijkstraTransaction(
	t *testing.T,
	body map[uint]any,
	wits map[uint]any,
	aux any,
) (*dijkstra.DijkstraTransaction, []byte) {
	t.Helper()
	bodyRaw := mustCbor(t, body)
	raw := mustCbor(t, []any{
		cbor.RawMessage(bodyRaw),
		wits,
		true,
		aux,
	})
	tx, err := dijkstra.NewDijkstraTransactionFromCbor(raw)
	require.NoError(t, err)
	return tx, bodyRaw
}

func expectJSON(t *testing.T, template string, vars map[string]string, actual any) {
	t.Helper()
	pairs := make([]string, 0, len(vars)*2)
	for k, v := range vars {
		pairs = append(pairs, "{{"+k+"}}", v)
	}
	assertJSON(t, strings.NewReplacer(pairs...).Replace(template), actual)
}

func hex28(fill byte) string { return hex.EncodeToString(hashBytes(28, fill)) }
func hex32(fill byte) string { return hex.EncodeToString(hashBytes(32, fill)) }

func TestEncodeTransactionDijkstraTopLevel(t *testing.T) {
	t.Parallel()
	enterprise := append([]byte{0x60}, hashBytes(28, 0x31)...)
	policy := hashBytes(28, 0x35)
	guardScript := mustCbor(t, []any{6, cbor.RawMessage(credCbor(0, 0x77))})
	witnessScript := append([]byte{0x82, 0x06}, credCbor(1, 0x78)...)
	auxScript := append([]byte{0x82, 0x06}, credCbor(1, 0x42)...)
	v4Script := []byte{0x01, 0x02, 0x03}
	aux := mustCbor(t, cbor.Tag{
		Number: 259,
		Content: map[uint]any{
			0: map[uint]any{674: "hi"},
			1: []any{cbor.RawMessage(auxScript)},
		},
	})
	scriptRef := mustCbor(t, cbor.Tag{
		Number:  24,
		Content: mustCbor(t, []any{0, cbor.RawMessage(guardScript)}),
	})
	body := map[uint]any{
		0: []any{
			[]any{hashBytes(32, 0x11), 1},
			[]any{hashBytes(32, 0x11), 0},
			[]any{hashBytes(32, 0x0f), 2},
		},
		1: []any{
			map[uint]any{
				0: enterprise,
				1: []any{5000000, map[cbor.ByteString]map[cbor.ByteString]int{
					cbor.NewByteString(policy): {cbor.NewByteString([]byte("ab")): 3},
				}},
			},
			map[uint]any{
				0: enterprise,
				1: 1000000,
				3: cbor.RawMessage(scriptRef),
			},
		},
		2: 170000,
		3: 1000,
		4: []any{
			[]any{7, cbor.RawMessage(credCbor(0, 0x51)), 2000000},
			[]any{8, cbor.RawMessage(credCbor(1, 0x52)), 2000000},
			[]any{11, cbor.RawMessage(credCbor(0, 0x53)), hashBytes(28, 0x61), 2000000},
			[]any{2, cbor.RawMessage(credCbor(0, 0x54)), hashBytes(28, 0x61)},
		},
		5: map[cbor.ByteString]uint64{
			cbor.NewByteString(accountBytes(0xe0, 0x55)): 12,
		},
		7: lcommon.Blake2b256Hash(aux).Bytes(),
		8: 500,
		9: map[cbor.ByteString]map[cbor.ByteString]int{
			cbor.NewByteString(policy): {cbor.NewByteString([]byte("ab")): 3},
		},
		11: hashBytes(32, 0x71),
		13: []any{[]any{hashBytes(32, 0x81), 0}},
		14: []any{
			cbor.RawMessage(credCbor(0, 0x43)),
			cbor.RawMessage(credCbor(1, 0x42)),
			cbor.RawMessage(credCbor(0, 0x41)),
			cbor.RawMessage(credCbor(1, 0x40)),
		},
		15: 0,
		16: map[uint]any{0: enterprise, 1: 1000000},
		17: 300000,
		18: []any{[]any{hashBytes(32, 0x91), 3}},
		20: []any{[]any{
			100,
			accountBytes(0xe0, 0x56),
			[]any{6},
			[]any{"https://example.com/anchor", hashBytes(32, 0x72)},
		}},
		21: 1000000,
		22: 5,
		25: map[cbor.ByteString]uint64{
			cbor.NewByteString(accountBytes(0xe0, 0x57)): 9,
			cbor.NewByteString(accountBytes(0xf0, 0x58)): 10,
		},
		26: map[cbor.ByteString]any{
			cbor.NewByteString(accountBytes(0xe0, 0x5b)): []any{1, 9},
			cbor.NewByteString(accountBytes(0xe0, 0x5a)): []any{nil, 8},
			cbor.NewByteString(accountBytes(0xf0, 0x59)): []any{5, nil},
		},
	}
	wits := map[uint]any{
		0: []any{[]any{hashBytes(32, 0xa1), hashBytes(64, 0xb1)}},
		1: []any{cbor.RawMessage(witnessScript)},
		4: []any{0},
		8: []any{v4Script},
	}
	// The redeemer keys are arrays, which a Go map cannot hold, so the map is
	// spelled out in CBOR: {[6, 0]: [0, [10, 20]], [0, 1]: [1, [1, 2]]}.
	wits[5] = cbor.RawMessage([]byte{
		0xa2,
		0x82, 0x06, 0x00, 0x82, 0x00, 0x82, 0x0a, 0x14,
		0x82, 0x00, 0x01, 0x82, 0x01, 0x82, 0x01, 0x02,
	})
	tx, bodyRaw := dijkstraTransaction(t, body, wits, cbor.RawMessage(aux))
	v4Hash := tx.Witnesses().(dijkstra.DijkstraTransactionWitnessSet).
		PlutusV4Scripts()[0].Hash().String()
	vars := map[string]string{
		"ID":             lcommon.Blake2b256Hash(bodyRaw).String(),
		"ADDRESS":        addressString(t, enterprise),
		"POLICY":         hex.EncodeToString(policy),
		"POOL":           lcommon.PoolId(lcommon.NewBlake2b224(hashBytes(28, 0x61))).String(),
		"WITHDRAWAL":     addressString(t, accountBytes(0xe0, 0x55)),
		"RETURN":         addressString(t, accountBytes(0xe0, 0x56)),
		"CREDIT_KEY":     addressString(t, accountBytes(0xe0, 0x57)),
		"CREDIT_SCRIPT":  addressString(t, accountBytes(0xf0, 0x58)),
		"AUX_HASH":       lcommon.Blake2b256Hash(aux).String(),
		"AUX_SCRIPT":     lcommon.Blake2b224Hash(append([]byte{0}, auxScript...)).String(),
		"WITNESS_SCRIPT": lcommon.Blake2b224Hash(append([]byte{0}, witnessScript...)).String(),
		"DATUM":          lcommon.Blake2b256Hash([]byte{0}).String(),
		"V4":             v4Hash,
	}
	for fill := byte(0x40); fill <= 0x78; fill++ {
		vars[fmt.Sprintf("H%02x", fill)] = hex28(fill)
	}
	expectJSON(t, `{
	  "id": "{{ID}}",
	  "spends": "inputs",
	  "inputs": [
	    {"transaction": {"id": "`+hex32(0x0f)+`"}, "index": 2},
	    {"transaction": {"id": "`+hex32(0x11)+`"}, "index": 0},
	    {"transaction": {"id": "`+hex32(0x11)+`"}, "index": 1}
	  ],
	  "references": [{"transaction": {"id": "`+hex32(0x91)+`"}, "index": 3}],
	  "outputs": [
	    {
	      "address": "{{ADDRESS}}",
	      "value": {"ada": {"lovelace": 5000000}, "{{POLICY}}": {"6162": 3}}
	    },
	    {
	      "address": "{{ADDRESS}}",
	      "value": {"ada": {"lovelace": 1000000}},
	      "script": {
	        "language": "native",
	        "json": {"clause": "guard", "from": "`+hex28(0x77)+`"}
	      }
	    }
	  ],
	  "certificates": [
	    {"type": "stakeCredentialRegistration", "from": "verificationKey", "credential": "{{H51}}", "deposit": {"ada": {"lovelace": 2000000}}},
	    {"type": "stakeCredentialDeregistration", "from": "script", "credential": "{{H52}}", "deposit": {"ada": {"lovelace": 2000000}}},
	    {"type": "stakeCredentialRegistration", "from": "verificationKey", "credential": "{{H53}}", "deposit": {"ada": {"lovelace": 2000000}}},
	    {"type": "stakeDelegation", "from": "verificationKey", "credential": "{{H53}}", "stakePool": {"id": "{{POOL}}"}},
	    {"type": "stakeDelegation", "from": "verificationKey", "credential": "{{H54}}", "stakePool": {"id": "{{POOL}}"}}
	  ],
	  "withdrawals": {"{{WITHDRAWAL}}": {"ada": {"lovelace": 12}}},
	  "credits": {
	    "{{CREDIT_KEY}}": {"ada": {"lovelace": 9}},
	    "{{CREDIT_SCRIPT}}": {"ada": {"lovelace": 10}}
	  },
	  "mint": {"{{POLICY}}": {"6162": 3}},
	  "requiredExtraSignatories": ["{{H41}}", "{{H43}}"],
	  "requiredExtraScripts": ["{{AUX_SCRIPT}}"],
	  "guards": ["{{H40}}", "{{H42}}"],
	  "network": "testnet",
	  "scriptIntegrityHash": "`+hex32(0x71)+`",
	  "validityInterval": {"invalidBefore": 500, "invalidAfter": 1000},
	  "proposals": [
	    {
	      "deposit": {"ada": {"lovelace": 100}},
	      "returnAccount": "{{RETURN}}",
	      "metadata": {"url": "https://example.com/anchor", "hash": "`+hex32(0x72)+`"},
	      "action": {"type": "information"}
	    }
	  ],
	  "treasury": {
	    "value": {"ada": {"lovelace": 1000000}},
	    "donation": {"ada": {"lovelace": 5}}
	  },
	  "accountBalanceIntervals": [
	    {"from": "script", "credential": "{{H59}}", "atLeast": {"ada": {"lovelace": 5}}},
	    {"from": "verificationKey", "credential": "{{H5a}}", "atMost": {"ada": {"lovelace": 8}}},
	    {"from": "verificationKey", "credential": "{{H5b}}", "atLeast": {"ada": {"lovelace": 1}}, "atMost": {"ada": {"lovelace": 9}}}
	  ],
	  "collaterals": [{"transaction": {"id": "`+hex32(0x81)+`"}, "index": 0}],
	  "collateralReturn": {"address": "{{ADDRESS}}", "value": {"ada": {"lovelace": 1000000}}},
	  "totalCollateral": {"ada": {"lovelace": 300000}},
	  "fee": {"ada": {"lovelace": 170000}},
	  "metadata": {
	    "hash": "{{AUX_HASH}}",
	    "labels": {"674": {"json": "hi"}}
	  },
	  "signatories": [
	    {"key": "`+hex32(0xa1)+`", "signature": "`+hex.EncodeToString(hashBytes(64, 0xb1))+`"}
	  ],
	  "scripts": {
	    "{{WITNESS_SCRIPT}}": {"language": "native", "json": {"clause": "guard", "from": "{{H78}}"}},
	    "{{AUX_SCRIPT}}": {"language": "native", "json": {"clause": "guard", "from": "{{H42}}"}},
	    "{{V4}}": {"language": "plutus:v4", "cbor": "010203"}
	  },
	  "datums": {"{{DATUM}}": "00"},
	  "redeemers": [
	    {"validator": {"purpose": "spend", "index": 1}, "redeemer": "01", "executionUnits": {"memory": 1, "cpu": 2}},
	    {"validator": {"purpose": "guard", "index": 0}, "redeemer": "00", "executionUnits": {"memory": 10, "cpu": 20}}
	  ]
	}`, vars, encodedJSON(t, tx))
}

func TestEncodeTransactionDijkstraSubTransactions(t *testing.T) {
	t.Parallel()
	enterprise := append([]byte{0x60}, hashBytes(28, 0x31)...)
	aux := mustCbor(t, cbor.Tag{
		Number:  259,
		Content: map[uint]any{0: map[uint]any{1: "x"}},
	})
	subBody := map[uint]any{
		0: []any{[]any{hashBytes(32, 0x21), 0}},
		1: []any{map[uint]any{0: enterprise, 1: 5000000}},
		3: 2000,
		4: []any{[]any{7, cbor.RawMessage(credCbor(0, 0x51)), 2000000}},
		5: map[cbor.ByteString]uint64{
			cbor.NewByteString(accountBytes(0xe1, 0x65)): 3,
		},
		7:  lcommon.Blake2b256Hash(aux).Bytes(),
		8:  100,
		14: []any{cbor.RawMessage(credCbor(0, 0x41)), cbor.RawMessage(credCbor(1, 0x42))},
		15: 1,
		18: []any{[]any{hashBytes(32, 0x91), 3}},
		21: 500,
		22: 4,
		24: cborMapOf(credCbor(1, 0x42), []byte{0xf6}, credCbor(0, 0x41), []byte{0x01}),
		25: map[cbor.ByteString]uint64{
			cbor.NewByteString(accountBytes(0xe1, 0x66)): 7,
		},
		26: map[cbor.ByteString]any{
			cbor.NewByteString(accountBytes(0xe1, 0x67)): []any{100, nil},
		},
	}
	subBodyRaw := mustCbor(t, subBody)
	otherBody := map[uint]any{
		0: []any{[]any{hashBytes(32, 0x22), 1}},
		1: []any{map[uint]any{0: enterprise, 1: 1}},
	}
	otherBodyRaw := mustCbor(t, otherBody)
	first := []any{
		cbor.RawMessage(subBodyRaw),
		map[uint]any{
			0: []any{[]any{hashBytes(32, 0xa1), hashBytes(64, 0xb1)}},
			5: cbor.RawMessage([]byte{0xa1, 0x82, 0x06, 0x00, 0x82, 0x01, 0x82, 0x0a, 0x14}),
		},
		cbor.RawMessage(aux),
	}
	second := []any{cbor.RawMessage(otherBodyRaw), map[uint]any{}, nil}
	topBody := map[uint]any{
		0:  []any{[]any{hashBytes(32, 0x11), 0}},
		1:  []any{map[uint]any{0: enterprise, 1: 1}},
		2:  170000,
		23: []any{second, first},
	}
	topBodyRaw := mustCbor(t, topBody)
	raw := mustCbor(t, []any{cbor.RawMessage(topBodyRaw), map[uint]any{}, nil})
	tx, err := dijkstra.NewDijkstraTransactionFromCbor(raw)
	require.NoError(t, err)
	vars := map[string]string{
		"TOP":      lcommon.Blake2b256Hash(topBodyRaw).String(),
		"FIRST":    lcommon.Blake2b256Hash(subBodyRaw).String(),
		"SECOND":   lcommon.Blake2b256Hash(otherBodyRaw).String(),
		"ADDRESS":  addressString(t, enterprise),
		"WITHDRAW": addressString(t, accountBytes(0xe1, 0x65)),
		"CREDIT":   addressString(t, accountBytes(0xe1, 0x66)),
		"AUX_HASH": lcommon.Blake2b256Hash(aux).String(),
		"H41":      hex28(0x41),
		"H42":      hex28(0x42),
		"H51":      hex28(0x51),
		"H67":      hex28(0x67),
	}
	// Sub-transactions keep the order the transaction lists them in, and have
	// no spends, fee, collateral or sub-transaction fields of their own.
	expectJSON(t, `{
	  "id": "{{TOP}}",
	  "spends": "inputs",
	  "inputs": [{"transaction": {"id": "`+hex32(0x11)+`"}, "index": 0}],
	  "outputs": [{"address": "{{ADDRESS}}", "value": {"ada": {"lovelace": 1}}}],
	  "fee": {"ada": {"lovelace": 170000}},
	  "signatories": [],
	  "subTransactions": [
	    {
	      "id": "{{SECOND}}",
	      "inputs": [{"transaction": {"id": "`+hex32(0x22)+`"}, "index": 1}],
	      "outputs": [{"address": "{{ADDRESS}}", "value": {"ada": {"lovelace": 1}}}],
	      "signatories": []
	    },
	    {
	      "id": "{{FIRST}}",
	      "inputs": [{"transaction": {"id": "`+hex32(0x21)+`"}, "index": 0}],
	      "references": [{"transaction": {"id": "`+hex32(0x91)+`"}, "index": 3}],
	      "outputs": [{"address": "{{ADDRESS}}", "value": {"ada": {"lovelace": 5000000}}}],
	      "certificates": [
	        {"type": "stakeCredentialRegistration", "from": "verificationKey", "credential": "{{H51}}", "deposit": {"ada": {"lovelace": 2000000}}}
	      ],
	      "withdrawals": {"{{WITHDRAW}}": {"ada": {"lovelace": 3}}},
	      "credits": {"{{CREDIT}}": {"ada": {"lovelace": 7}}},
	      "requiredExtraSignatories": ["{{H41}}"],
	      "guards": ["{{H42}}"],
	      "network": "mainnet",
	      "validityInterval": {"invalidBefore": 100, "invalidAfter": 2000},
	      "treasury": {"value": {"ada": {"lovelace": 500}}, "donation": {"ada": {"lovelace": 4}}},
	      "accountBalanceIntervals": [
	        {"from": "verificationKey", "credential": "{{H67}}", "atLeast": {"ada": {"lovelace": 100}}}
	      ],
	      "topLevelGuards": [
	        {"from": "script", "credential": "{{H42}}"},
	        {"from": "verificationKey", "credential": "{{H41}}", "datum": "01"}
	      ],
	      "metadata": {"hash": "{{AUX_HASH}}", "labels": {"1": {"json": "x"}}},
	      "signatories": [
	        {"key": "`+hex32(0xa1)+`", "signature": "`+hex.EncodeToString(hashBytes(64, 0xb1))+`"}
	      ],
	      "redeemers": [
	        {"validator": {"purpose": "guard", "index": 0}, "redeemer": "01", "executionUnits": {"memory": 10, "cpu": 20}}
	      ]
	    }
	  ]
	}`, vars, encodedJSON(t, tx))
}

// A block carries [body, witnesses, auxiliary data, is_valid], and an
// invalid transaction spends its collateral.
func TestEncodeTransactionDijkstraInvalidBlockTransaction(t *testing.T) {
	t.Parallel()
	bodyRaw := mustCbor(t, map[uint]any{
		0:  []any{[]any{hashBytes(32, 0x11), 0}},
		1:  []any{map[uint]any{0: append([]byte{0x60}, hashBytes(28, 0x31)...), 1: 1}},
		2:  1,
		13: []any{[]any{hashBytes(32, 0x81), 0}},
	})
	txRaw := mustCbor(t, []any{cbor.RawMessage(bodyRaw), map[uint]any{}, nil, false})
	var blockBody dijkstra.DijkstraBlockBody
	_, err := cbor.Decode(
		mustCbor(t, []any{[]any{cbor.RawMessage(txRaw)}, nil, nil}),
		&blockBody,
	)
	require.NoError(t, err)
	require.Len(t, blockBody.Transactions, 1)
	assertJSON(t, `{
	  "id": "`+lcommon.Blake2b256Hash(bodyRaw).String()+`",
	  "spends": "collaterals",
	  "inputs": [{"transaction": {"id": "`+hex32(0x11)+`"}, "index": 0}],
	  "outputs": [{"address": "`+addressString(t, append([]byte{0x60}, hashBytes(28, 0x31)...))+`", "value": {"ada": {"lovelace": 1}}}],
	  "collaterals": [{"transaction": {"id": "`+hex32(0x81)+`"}, "index": 0}],
	  "fee": {"ada": {"lovelace": 1}},
	  "signatories": []
	}`, encodedJSON(t, &blockBody.Transactions[0]))
}

func TestEncodeTransactionDijkstraParameterUpdate(t *testing.T) {
	t.Parallel()
	account := accountBytes(0xe0, 0x56)
	anchor := []any{"https://example.com/anchor", hashBytes(32, 0x72)}
	rational := func(num, den int) cbor.Tag {
		return cbor.Tag{Number: 30, Content: []any{num, den}}
	}
	body := map[uint]any{
		0: []any{[]any{hashBytes(32, 0x11), 0}},
		1: []any{map[uint]any{0: append([]byte{0x60}, hashBytes(28, 0x31)...), 1: 1}},
		2: 1,
		20: []any{
			[]any{100, account, []any{0, nil, map[uint]any{
				0:  44,
				18: map[uint][]int64{3: {4, 5}},
				33: rational(15, 2),
				34: 1000,
				35: 2000,
				36: 25600,
				37: rational(3, 2),
			}, nil}, anchor},
			[]any{100, account, []any{0, nil, map[uint]any{36: 25600}, hashBytes(28, 0x73)}, anchor},
		},
	}
	tx, bodyRaw := dijkstraTransaction(t, body, map[uint]any{}, nil)
	metadata := `{"url": "https://example.com/anchor", "hash": "` + hex32(0x72) + `"}`
	expectJSON(t, `{
	  "id": "{{ID}}",
	  "spends": "inputs",
	  "inputs": [{"transaction": {"id": "`+hex32(0x11)+`"}, "index": 0}],
	  "outputs": [{"address": "`+addressString(t, append([]byte{0x60}, hashBytes(28, 0x31)...))+`", "value": {"ada": {"lovelace": 1}}}],
	  "fee": {"ada": {"lovelace": 1}},
	  "signatories": [],
	  "proposals": [
	    {
	      "deposit": {"ada": {"lovelace": 100}},
	      "returnAccount": "{{RETURN}}",
	      "metadata": `+metadata+`,
	      "action": {
	        "type": "protocolParametersUpdate",
	        "guardrails": null,
	        "parameters": {
	          "minFeeCoefficient": 44,
	          "minFeeReferenceScripts": {"base": 7.5, "range": 25600, "multiplier": 1.5},
	          "maxReferenceScriptsSizePerBlock": {"bytes": 1000},
	          "maxReferenceScriptsSizePerTransaction": {"bytes": 2000},
	          "plutusCostModels": {"plutus:v4": [4, 5]}
	        }
	      }
	    },
	    {
	      "deposit": {"ada": {"lovelace": 100}},
	      "returnAccount": "{{RETURN}}",
	      "metadata": `+metadata+`,
	      "action": {
	        "type": "protocolParametersUpdate",
	        "guardrails": {"hash": "`+hex28(0x73)+`"},
	        "parameters": {"minFeeReferenceScripts": {"range": 25600}}
	      }
	    }
	  ]
	}`, map[string]string{
		"ID":     lcommon.Blake2b256Hash(bodyRaw).String(),
		"RETURN": addressString(t, account),
	}, encodedJSON(t, tx))
}

func TestEncodeTransactionDijkstraPoolRegistrationLeiosKey(t *testing.T) {
	t.Parallel()
	body := map[uint]any{
		0: []any{[]any{hashBytes(32, 0x11), 0}},
		1: []any{map[uint]any{0: append([]byte{0x60}, hashBytes(28, 0x31)...), 1: 1}},
		2: 1,
		4: []any{[]any{
			3,
			hashBytes(28, 0x61),
			hashBytes(32, 0x62),
			[]any{hashBytes(192, 0x63), hashBytes(96, 0x64)},
			uint64(3000000000000),
			170000000,
			cbor.Tag{Number: 30, Content: []any{0, 1}},
			accountBytes(0xe0, 0x65),
			[]any{},
			[]any{},
			nil,
		}},
	}
	tx, _ := dijkstraTransaction(t, body, map[uint]any{}, nil)
	certs := encodedJSON(t, tx)["certificates"].([]any)
	require.Len(t, certs, 1)
	cert := certs[0].(map[string]any)
	assert.Equal(t, "stakePoolRegistration", cert["type"])
	assertJSON(t, `{
	  "verificationKey": "`+hex.EncodeToString(hashBytes(192, 0x63))+`",
	  "proofOfPossession": "`+hex.EncodeToString(hashBytes(96, 0x64))+`"
	}`, cert["stakePool"].(map[string]any)["blsKey"])
}

func TestEncodeTransactionDijkstraRefusesWhatOgmiosCannotRender(t *testing.T) {
	t.Parallel()
	account := func(header, fill byte) cbor.ByteString {
		return cbor.NewByteString(accountBytes(header, fill))
	}
	proposal := func(update map[uint]any) []any {
		return []any{[]any{
			100,
			accountBytes(0xe0, 0x56),
			[]any{0, nil, update, nil},
			[]any{"https://example.com/anchor", hashBytes(32, 0x72)},
		}}
	}
	tests := []struct {
		name  string
		field uint
		value any
		err   string
	}{
		{
			name:  "required top-level guards on a top-level body",
			field: 24,
			value: cborMapOf(credCbor(1, 0x42), []byte{0xf6}),
			err:   "required top-level guards",
		},
		{
			name:  "starting balance intervals",
			field: 27,
			value: map[cbor.ByteString]any{account(0xe0, 0x52): []any{1, nil}},
			err:   "starting balance intervals",
		},
		{
			name:  "exact account balance",
			field: 26,
			value: map[cbor.ByteString]any{account(0xe0, 0x52): 5},
			err:   "not a lower or upper bound",
		},
		{
			name:  "intervals on several networks",
			field: 26,
			value: map[cbor.ByteString]any{
				account(0xe0, 0x52): []any{1, nil},
				account(0xe1, 0x53): []any{1, nil},
			},
			err: "several networks",
		},
		{
			name:  "unknown parameter",
			field: 20,
			value: proposal(map[uint]any{55: 1}),
			err:   "cannot encode",
		},
		{
			name:  "leios parameter",
			field: 20,
			value: proposal(map[uint]any{40: 1}),
			err:   "cannot encode",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := map[uint]any{
				0:        []any{[]any{hashBytes(32, 0x11), 0}},
				1:        []any{map[uint]any{0: append([]byte{0x60}, hashBytes(28, 0x31)...), 1: 1}},
				2:        1,
				tc.field: tc.value,
			}
			tx, _ := dijkstraTransaction(t, body, map[uint]any{}, nil)
			_, err := encodeTransaction(tx)
			require.ErrorContains(t, err, tc.err)
		})
	}
}
