//go:build linux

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

package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/ledger/leios"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/stretchr/testify/require"
)

func testConfig(out string, pq, leios bool) config {
	repo := filepath.Join("..", "..", "..", "..")
	return config{
		out:               out,
		templates:         filepath.Join(repo, "config", "cardano", "devnet"),
		pools:             2,
		networkMagic:      42,
		startDelaySeconds: 30,
		epochLength:       200,
		slotsPerKESPeriod: 100,
		basePort:          4100,
		activeSlotsCoeff:  0.3,
		securityParam:     10,
		pq:                pq,
		leios:             leios,
		leiosCredentials: filepath.Join(
			repo, "internal", "test", "devnet", "testdata", "leios-credentials.json",
		),
		leiosDijkstraGenesis: filepath.Join(
			repo, "config", "cardano", "musashi", "dijkstra-genesis.json",
		),
	}
}

func shelleyParams(t *testing.T, out string) (map[string]any, map[string]any) {
	t.Helper()
	shelley, err := readJSON(filepath.Join(out, "config", "shelley-genesis.json"))
	require.NoError(t, err)
	params, ok := shelley["protocolParams"].(map[string]any)
	require.True(t, ok)
	return shelley, params
}

func TestGenerateProducesAPostQuantumNetworkNodesCanLoad(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	require.NoError(t, generate(testConfig(out, true, false)))

	nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(out, "config", "config.json"),
	)
	require.NoError(t, err)
	pq := nodeCfg.PQConfig()
	require.True(t, pq.Active(), "genesis switches the gate on")

	keys := filepath.Join(out, "keys", "pool1")
	creds := forging.NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		pq,
		filepath.Join(keys, "vrf.skey"),
		filepath.Join(keys, "kes.skey"),
		filepath.Join(keys, "opcert.cert"),
	))
	require.NoError(t, creds.ValidateOpCert())

	info, err := os.Stat(filepath.Join(keys, "kes.skey"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestGenerateClassicalNetworkHasNoPQGateAndClassicalLimits(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	cfg := testConfig(out, false, false)
	require.NoError(t, generate(cfg))

	template, err := readJSON(filepath.Join(cfg.templates, "shelley-genesis.json"))
	require.NoError(t, err)
	templateParams, ok := template["protocolParams"].(map[string]any)
	require.True(t, ok)
	shelley, params := shelleyParams(t, out)
	require.NotContains(t, shelley, "pqCrypto")
	for _, name := range []string{
		"maxBlockHeaderSize", "maxTxSize", "maxBlockBodySize",
	} {
		require.Equal(t, templateParams[name], params[name], name)
	}

	nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(out, "config", "config.json"),
	)
	require.NoError(t, err)
	require.False(t, nodeCfg.PQConfig().Active())

	keys := filepath.Join(out, "keys", "pool1")
	creds := forging.NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadFromFiles(
		filepath.Join(keys, "vrf.skey"),
		filepath.Join(keys, "kes.skey"),
		filepath.Join(keys, "opcert.cert"),
	))
	require.NoError(t, creds.ValidateOpCert())
	require.Len(t, creds.GetVRFVKey(), 32, "classical VRF key")
	require.Len(t, creds.GetKESVKey(), 32)
	require.Len(t, creds.GetOpCert().Signature, 64, "Ed25519 cold signature")
}

func TestGenerateNetworksDifferOnlyInTheEnabledFeatures(t *testing.T) {
	t.Parallel()
	pqOut, classicalOut, leiosOut := t.TempDir(), t.TempDir(), t.TempDir()
	require.NoError(t, generate(testConfig(pqOut, true, false)))
	require.NoError(t, generate(testConfig(classicalOut, false, false)))
	require.NoError(t, generate(testConfig(leiosOut, false, true)))

	pqShelley, _ := shelleyParams(t, pqOut)
	classicalShelley, _ := shelleyParams(t, classicalOut)
	require.Equal(t, pqShelley["slotLength"], classicalShelley["slotLength"])
	require.Equal(t, pqShelley["epochLength"], classicalShelley["epochLength"])
	require.Equal(t, pqShelley["activeSlotsCoeff"], classicalShelley["activeSlotsCoeff"])
	pqPools := pqShelley["staking"].(map[string]any)["pools"].(map[string]any)
	classicalPools := classicalShelley["staking"].(map[string]any)["pools"].(map[string]any)
	require.Len(t, classicalPools, len(pqPools))
	for id := range pqPools {
		require.NotContains(t, classicalPools, id, "classical pool IDs are new keys")
	}

	// Leios changes the Dijkstra genesis and the node configuration, and
	// registers one BLS key per pool; the Shelley timing stays identical.
	leiosShelley, _ := shelleyParams(t, leiosOut)
	require.Equal(t, classicalShelley["slotLength"], leiosShelley["slotLength"])
	require.NotContains(t, leiosShelley, "pqCrypto")
	for _, pool := range leiosShelley["staking"].(map[string]any)["pools"].(map[string]any) {
		leiosKey, ok := pool.(map[string]any)["leiosKey"].(map[string]any)
		require.True(t, ok, "every pool carries a Leios key")
		require.NotEmpty(t, leiosKey["publicKey"])
		require.NotEmpty(t, leiosKey["possessionProof"])
	}
	for _, pool := range classicalPools {
		require.NotContains(t, pool, "leiosKey")
	}
	for _, pool := range []string{"pool1", "pool2"} {
		require.FileExists(t, filepath.Join(leiosOut, "keys", pool, "leios-vote.skey"))
		require.NoFileExists(t, filepath.Join(classicalOut, "keys", pool, "leios-vote.skey"))
	}

	leiosDijkstra, err := readJSON(filepath.Join(leiosOut, "config", "dijkstra-genesis.json"))
	require.NoError(t, err)
	require.Contains(t, leiosDijkstra, "leiosCommitteeSize")
	classicalDijkstra, err := readJSON(filepath.Join(classicalOut, "config", "dijkstra-genesis.json"))
	require.NoError(t, err)
	require.NotContains(t, classicalDijkstra, "leiosCommitteeSize")

	leiosNode, err := readJSON(filepath.Join(leiosOut, "config", "config.json"))
	require.NoError(t, err)
	require.Contains(t, leiosNode, "LeiosMinOfferLead")
	classicalNode, err := readJSON(filepath.Join(classicalOut, "config", "config.json"))
	require.NoError(t, err)
	require.NotContains(t, classicalNode, "LeiosMinOfferLead")
}

func TestGenerateLeiosNeedsAKeyPerPool(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir(), true, true)
	cfg.pools = 4
	err := generate(cfg)
	require.ErrorContains(t, err, "Leios keys for 4 pools")
}

func TestGenerateWritesTheActiveSlotCoefficient(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	cfg := testConfig(out, false, false)
	cfg.activeSlotsCoeff = 0.05
	cfg.securityParam = 3
	cfg.epochLength = 300
	require.NoError(t, generate(cfg))
	shelley, err := readJSON(filepath.Join(out, "config", "shelley-genesis.json"))
	require.NoError(t, err)
	require.InDelta(t, 0.05, shelley["activeSlotsCoeff"], 1e-9)

	cfg = testConfig(t.TempDir(), false, false)
	cfg.activeSlotsCoeff = 0
	require.Error(t, generate(cfg))
}

func TestGenerateWritesTheEndorserBlockSizeLimits(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	cfg := testConfig(out, false, true)
	cfg.activeSlotsCoeff = 0.05
	cfg.securityParam = 3
	cfg.epochLength = 300
	cfg.ebTxsSize = 2_500_000
	cfg.ebReferencesSize = 524_288
	require.NoError(t, generate(cfg))
	dijkstra, err := readJSON(filepath.Join(out, "config", "dijkstra-genesis.json"))
	require.NoError(t, err)
	require.InDelta(t, 2_500_000, dijkstra["maxEndorserBlockTxsSize"], 0)
	require.InDelta(t, 524_288, dijkstra["maxEndorserBlockReferencesSize"], 0)

	// Zero keeps the template's limits.
	out = t.TempDir()
	cfg = testConfig(out, false, true)
	cfg.activeSlotsCoeff = 0.05
	cfg.securityParam = 3
	cfg.epochLength = 300
	require.NoError(t, generate(cfg))
	template, err := readJSON(cfg.leiosDijkstraGenesis)
	require.NoError(t, err)
	dijkstra, err = readJSON(filepath.Join(out, "config", "dijkstra-genesis.json"))
	require.NoError(t, err)
	require.Equal(t, template["maxEndorserBlockTxsSize"], dijkstra["maxEndorserBlockTxsSize"])
	require.Equal(t, template["maxEndorserBlockReferencesSize"], dijkstra["maxEndorserBlockReferencesSize"])
}

func TestGenerateWritesTheBlockBodySizeInEitherMode(t *testing.T) {
	t.Parallel()
	for _, pq := range []bool{false, true} {
		out := t.TempDir()
		cfg := testConfig(out, pq, false)
		cfg.maxBlockBodySize = 208_000
		require.NoError(t, generate(cfg))
		_, params := shelleyParams(t, out)
		require.InDelta(t, 208_000, params["maxBlockBodySize"], 0, "pq=%v", pq)
	}
}

func TestGenerateRejectsAnEpochInsideTheStabilisationWindow(t *testing.T) {
	t.Parallel()
	// 4k/f = 4*10/0.05 = 800 slots, longer than the 200-slot epoch.
	cfg := testConfig(t.TempDir(), false, true)
	cfg.activeSlotsCoeff = 0.05
	require.ErrorContains(t, generate(cfg), "randomness stabilisation window")

	cfg = testConfig(t.TempDir(), false, true)
	cfg.activeSlotsCoeff = 0.05
	cfg.securityParam = 3
	cfg.epochLength = 300
	require.NoError(t, generate(cfg))
}

// offerRefusalProbability is the chance that a node refuses to offer the
// endorser block its newest ranking block announces. The node offers it only
// when its slot is at least lead slots above the immutable tip, which is the
// ranking block k blocks earlier. The k gaps between them are approximately
// independent exponentials with rate f per slot, so their sum is Erlang(k, f)
// and the refusal probability is the Erlang CDF at lead.
func offerRefusalProbability(k int, f float64, lead float64) float64 {
	lambda := lead * f
	term, sum := 1.0, 1.0
	for i := 1; i < k; i++ {
		term *= lambda / float64(i)
		sum += term
	}
	return 1 - math.Exp(-lambda)*sum
}

func TestGenerateLeiosOfferLeadRarelyWithholdsAnEndorserBlock(t *testing.T) {
	t.Parallel()
	// The run script's Leios network (k=3, f=0.05) and the generator's
	// defaults (k=10, f=0.3). A withheld endorser block is never fetched,
	// validated or voted on, so it can never be certified.
	for _, tc := range []struct {
		k int
		f float64
	}{{3, 0.05}, {10, 0.3}} {
		out := t.TempDir()
		cfg := testConfig(out, true, true)
		cfg.securityParam = tc.k
		cfg.activeSlotsCoeff = tc.f
		cfg.epochLength = 300
		require.NoError(t, generate(cfg))
		node, err := readJSON(filepath.Join(out, "config", "config.json"))
		require.NoError(t, err)
		lead, ok := node["LeiosMinOfferLead"].(float64)
		require.True(t, ok, "k=%d f=%v: LeiosMinOfferLead is set", tc.k, tc.f)
		require.LessOrEqual(
			t,
			offerRefusalProbability(tc.k, tc.f, lead),
			0.01,
			"k=%d f=%v lead=%v", tc.k, tc.f, lead,
		)
	}
}

func TestGenerateWritesRotationCredentialsUnderTheSamePool(t *testing.T) {
	t.Parallel()
	for _, pq := range []bool{true, false} {
		out := t.TempDir()
		cfg := testConfig(out, pq, false)
		cfg.rotateKESPeriod = 40
		require.NoError(t, generate(cfg))

		nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(
			filepath.Join(out, "config", "config.json"),
		)
		require.NoError(t, err)
		keys := filepath.Join(out, "keys", "pool1")
		load := func(kes, opcert string) *forging.PoolCredentials {
			creds := forging.NewPoolCredentials()
			t.Cleanup(creds.Close)
			if pq {
				require.NoError(t, creds.LoadPQFromFiles(
					nodeCfg.PQConfig(), filepath.Join(keys, "vrf.skey"), kes, opcert,
				))
			} else {
				require.NoError(t, creds.LoadFromFiles(
					filepath.Join(keys, "vrf.skey"), kes, opcert,
				))
			}
			require.NoError(t, creds.ValidateOpCert(), "pq=%v", pq)
			return creds
		}
		first := load(filepath.Join(keys, "kes.skey"), filepath.Join(keys, "opcert.cert"))
		second := load(
			filepath.Join(keys, "rotate", "kes.skey"),
			filepath.Join(keys, "rotate", "opcert.cert"),
		)
		require.Equal(t, first.GetPoolID(), second.GetPoolID(), "pq=%v", pq)
		require.NotEqual(t, first.GetKESVKey(), second.GetKESVKey(), "pq=%v", pq)
		require.EqualValues(t, 1, second.GetOpCert().IssueNumber, "pq=%v", pq)
		require.EqualValues(t, 40, second.GetOpCert().KESPeriod, "pq=%v", pq)
	}
}

func TestGenerateFNDSALeiosVotesRegistersDerivedVoteKeys(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	cfg := testConfig(out, true, true)
	cfg.leiosVotes = leiosVotesFNDSA512
	// BLS test credentials cover three pools; derived keys do not.
	cfg.pools = 5
	require.NoError(t, generate(cfg))

	shelley, _ := shelleyParams(t, out)
	pqCrypto, ok := shelley["pqCrypto"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, leiosVotesFNDSA512, pqCrypto["leiosVotes"])
	pools := shelley["staking"].(map[string]any)["pools"].(map[string]any)
	require.Len(t, pools, 5)
	registeredKeys := map[string]bool{}
	for poolID, pool := range pools {
		registered, ok := pool.(map[string]any)["leiosKey"].(map[string]any)
		require.True(t, ok, "pool %s has no leiosKey", poolID)
		pub, err := base64.StdEncoding.DecodeString(
			registered["publicKey"].(string),
		)
		require.NoError(t, err)
		proof, err := base64.StdEncoding.DecodeString(
			registered["possessionProof"].(string),
		)
		require.NoError(t, err)
		require.True(t, pqcrypto.IsSignaturePublicKeyObject(pub))
		require.True(t, pqcrypto.IsSignatureObject(proof))
		registeredKeys[string(pub)] = true
	}
	require.Len(t, registeredKeys, 5, "vote keys are distinct")

	// Each pool's key file is the secret of one registration.
	for i := 1; i <= 5; i++ {
		keys, err := leios.LoadVoteSigningKeysFile(filepath.Join(
			out, "keys", fmt.Sprintf("pool%d", i), "leios-vote.skey",
		))
		require.NoError(t, err)
		require.Len(t, keys, 1)
		require.True(t, keys[0].IsPQ())
		require.True(t, registeredKeys[string(keys[0].PublicKeyBytes())])
	}
}

func TestGenerateWithoutLeiosVotesKeepsBLS(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	require.NoError(t, generate(testConfig(out, true, true)))
	shelley, _ := shelleyParams(t, out)
	pqCrypto := shelley["pqCrypto"].(map[string]any)
	require.NotContains(t, pqCrypto, "leiosVotes")
}

func TestGenerateRejectsAnUnsupportedLeiosVotesSetting(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir(), true, true)
	cfg.leiosVotes = "ml-dsa-44"
	require.ErrorContains(t, generate(cfg), "-leios-votes")
	cfg = testConfig(t.TempDir(), true, false)
	cfg.leiosVotes = leiosVotesFNDSA512
	require.ErrorContains(t, generate(cfg), "-leios")
	cfg = testConfig(t.TempDir(), false, true)
	cfg.leiosVotes = leiosVotesFNDSA512
	require.ErrorContains(t, generate(cfg), "-pq")
}

func TestGenerateDefaultKESSchemeLeavesTheGenesisUnchanged(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	require.NoError(t, generate(testConfig(out, true, false)))
	shelley, _ := shelleyParams(t, out)
	gate, ok := shelley["pqCrypto"].(map[string]any)
	require.True(t, ok)
	require.NotContains(t, gate, "kes")
}

func TestGenerateHashedCompactKESWritesGenesisAndKeysNodesCanLoad(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	cfg := testConfig(out, true, false)
	cfg.kesScheme = kesHashedCompact
	cfg.rotateKESPeriod = 40
	require.NoError(t, generate(cfg))

	shelley, _ := shelleyParams(t, out)
	gate, ok := shelley["pqCrypto"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, kesHashedCompact, gate["kes"])

	nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(out, "config", "config.json"),
	)
	require.NoError(t, err)
	pq := nodeCfg.PQConfig()
	require.Equal(t, pqcrypto.AlgHashedCompactSum6KESFNDSA512, pq.KESAlgorithm())

	keys := filepath.Join(out, "keys", "pool1")
	for _, dir := range []string{keys, filepath.Join(keys, "rotate")} {
		creds := forging.NewPoolCredentials()
		t.Cleanup(creds.Close)
		require.NoError(t, creds.LoadPQFromFiles(
			pq,
			filepath.Join(keys, "vrf.skey"),
			filepath.Join(dir, "kes.skey"),
			filepath.Join(dir, "opcert.cert"),
		), dir)
		require.NoError(t, creds.ValidateOpCert(), dir)
	}
}

func TestGenerateMLDSA44KESWritesGenesisAndKeysNodesCanLoad(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		alg    pqcrypto.AlgID
		scheme kes.SumScheme
	}{
		"sum6-ml-dsa-44": {pqcrypto.AlgSum6KESMLDSA44, kes.Sum6MLDSA44},
		"hashed-compact-sum6-ml-dsa-44": {
			pqcrypto.AlgHashedCompactSum6KESMLDSA44, kes.HashedCompactSum6MLDSA44,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out := t.TempDir()
			cfg := testConfig(out, true, false)
			cfg.kesScheme = name
			cfg.rotateKESPeriod = 40
			require.NoError(t, generate(cfg))

			shelley, _ := shelleyParams(t, out)
			gate, ok := shelley["pqCrypto"].(map[string]any)
			require.True(t, ok)
			require.Equal(t, name, gate["kes"])

			nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(
				filepath.Join(out, "config", "config.json"),
			)
			require.NoError(t, err)
			pq := nodeCfg.PQConfig()
			require.Equal(t, tc.alg, pq.KESAlgorithm())

			keys := filepath.Join(out, "keys", "pool1")
			for _, dir := range []string{keys, filepath.Join(keys, "rotate")} {
				creds := forging.NewPoolCredentials()
				t.Cleanup(creds.Close)
				require.NoError(t, creds.LoadPQFromFiles(
					pq,
					filepath.Join(keys, "vrf.skey"),
					filepath.Join(dir, "kes.skey"),
					filepath.Join(dir, "opcert.cert"),
				), dir)
				require.NoError(t, creds.ValidateOpCert(), dir)
			}
			raw, err := os.ReadFile(filepath.Join(keys, "kes.skey"))
			require.NoError(t, err)
			var kf bursa.KeyFile
			require.NoError(t, json.Unmarshal(raw, &kf))
			_, data, err := bursa.ParsePQKESSigningKeyFile(kf)
			require.NoError(t, err)
			require.Len(t, data, tc.scheme.SecretKeySize())
		})
	}
}

func TestGenerateRejectsAnUnusableKESScheme(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir(), true, false)
	cfg.kesScheme = "sum7"
	require.ErrorContains(t, generate(cfg), "-kes")

	cfg = testConfig(t.TempDir(), false, false)
	cfg.kesScheme = kesHashedCompact
	require.ErrorContains(t, generate(cfg), "-kes")
}

func TestGenerateOpCertReuseIsAnOptInGenesisFlag(t *testing.T) {
	t.Parallel()
	off := t.TempDir()
	require.NoError(t, generate(testConfig(off, true, false)))
	shelley, _ := shelleyParams(t, off)
	require.NotContains(t, shelley["pqCrypto"], "opcertReuse")
	offCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(off, "config", "config.json"),
	)
	require.NoError(t, err)
	require.False(t, offCfg.PQConfig().OpCertReuseActive())

	on := t.TempDir()
	cfg := testConfig(on, true, false)
	cfg.opcertReuse = true
	require.NoError(t, generate(cfg))
	shelley, _ = shelleyParams(t, on)
	require.Equal(t, true, shelley["pqCrypto"].(map[string]any)["opcertReuse"])
	onCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(on, "config", "config.json"),
	)
	require.NoError(t, err)
	require.True(t, onCfg.PQConfig().OpCertReuseActive())
}

func TestGenerateRejectsOpCertReuseWithoutPQ(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir(), false, false)
	cfg.opcertReuse = true
	require.ErrorContains(t, generate(cfg), "-opcert-reuse")
}

func TestGeneratePlutusBuiltinsIsAnOptInGenesisFlag(t *testing.T) {
	t.Parallel()
	off := t.TempDir()
	require.NoError(t, generate(testConfig(off, true, false)))
	shelley, _ := shelleyParams(t, off)
	require.NotContains(t, shelley["pqCrypto"], "plutusBuiltins")
	offCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(off, "config", "config.json"),
	)
	require.NoError(t, err)
	require.False(t, offCfg.PQConfig().PlutusBuiltinsActive())

	on := t.TempDir()
	cfg := testConfig(on, true, false)
	cfg.plutusBuiltins = true
	require.NoError(t, generate(cfg))
	shelley, _ = shelleyParams(t, on)
	require.Equal(t, true, shelley["pqCrypto"].(map[string]any)["plutusBuiltins"])
	onCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join(on, "config", "config.json"),
	)
	require.NoError(t, err)
	require.True(t, onCfg.PQConfig().PlutusBuiltinsActive())
}

func TestGenerateRejectsPlutusBuiltinsWithoutPQ(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir(), false, false)
	cfg.plutusBuiltins = true
	require.ErrorContains(t, generate(cfg), "-plutus-builtins")
}

func tachysTestConfig(out string, pq bool, mode string) config {
	cfg := testConfig(out, pq, false)
	cfg.activeSlotsCoeff = 1
	cfg.tachys = mode
	return cfg
}

// A Tachys network gives every slot a leader, so f is 1, and its Shelley
// through Babbage eras and Dijkstra all begin at epoch 0 for the node to
// accept the shape, with or without the post-quantum gate.
func TestGenerateTachysNetworkHasTheShapeNodesAccept(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{tachysVRF, tachysVRFFree} {
		for _, pq := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s pq=%v", mode, pq), func(t *testing.T) {
				t.Parallel()
				out := t.TempDir()
				require.NoError(t, generate(tachysTestConfig(out, pq, mode)))
				nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(
					filepath.Join(out, "config", "config.json"),
				)
				require.NoError(t, err)
				require.Equal(t, pq, nodeCfg.PQConfig().Active())
				require.Equal(
					t, 0, nodeCfg.ShelleyGenesis().ActiveSlotsCoeff.Cmp(
						big.NewRat(1, 1),
					),
				)
				for _, era := range []string{
					"shelley", "allegra", "mary", "alonzo", "babbage",
					"dijkstra",
				} {
					epoch, ok := nodeCfg.HardForkEpoch(era)
					require.True(t, ok, era)
					require.Zero(t, epoch, era)
				}
			})
		}
	}
}

func TestGenerateTachysRequiresEveryoneToLeadEverySlot(t *testing.T) {
	t.Parallel()
	cfg := tachysTestConfig(t.TempDir(), true, tachysVRFFree)
	cfg.activeSlotsCoeff = 0.3
	require.ErrorContains(t, generate(cfg), "-active-slots-coeff 1")
}

func TestGenerateRejectsAnUnknownTachysMode(t *testing.T) {
	t.Parallel()
	cfg := tachysTestConfig(t.TempDir(), true, "praos")
	require.ErrorContains(t, generate(cfg), "-tachys")
}

// With f = 1 the stabilisation window is 4k slots, so a Tachys network keeps
// the default k = 10 inside its 200-slot epoch and rejects a k that does not.
func TestGenerateTachysEpochMustExceedTheStabilisationWindow(t *testing.T) {
	t.Parallel()
	cfg := tachysTestConfig(t.TempDir(), true, tachysVRFFree)
	require.NoError(t, generate(cfg))

	cfg = tachysTestConfig(t.TempDir(), true, tachysVRFFree)
	cfg.securityParam = 50
	require.ErrorContains(t, generate(cfg), "randomness stabilisation window")
}

func TestGeneratePointsTopologiesAtTheGivenHosts(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	cfg := testConfig(out, false, false)
	cfg.hosts = map[string]string{"relay": "10.0.0.9", "pool1": "10.0.0.1", "pool2": "10.0.0.2"}
	require.NoError(t, generate(cfg))
	peers := func(node string) []accessPoint {
		var topo topology
		raw, err := os.ReadFile(filepath.Join(out, "topology", node+".json"))
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &topo))
		require.Len(t, topo.LocalRoots, 1)
		return topo.LocalRoots[0].AccessPoints
	}
	require.Equal(t, []accessPoint{{"10.0.0.2", 4102}}, peers("pool1"))
	require.Equal(t, []accessPoint{{"10.0.0.1", 4101}}, peers("pool2"))
	require.Equal(t, []accessPoint{{"10.0.0.1", 4101}, {"10.0.0.2", 4102}}, peers("relay"))
}

func TestGenerateTopologiesDefaultToLoopback(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	require.NoError(t, generate(testConfig(out, false, false)))
	raw, err := os.ReadFile(filepath.Join(out, "topology", "relay.json"))
	require.NoError(t, err)
	var topo topology
	require.NoError(t, json.Unmarshal(raw, &topo))
	require.Equal(t, []accessPoint{{"127.0.0.1", 4101}, {"127.0.0.1", 4102}}, topo.LocalRoots[0].AccessPoints)
}
