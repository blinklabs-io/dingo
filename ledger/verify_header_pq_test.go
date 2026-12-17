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

package ledger

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/consensus"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/stretchr/testify/require"
)

const pqTestSlotsPerKesPeriod = 129600

func pqTestNonceHex() string {
	return hex.EncodeToString(testutil.PQEpochNonce)
}

func TestVerifyHeaderCryptoPQGateOnAcceptsPQHeader(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 10)
	require.NoError(t, verifyHeaderCryptoParameters(
		block, pqTestNonceHex(), pqTestSlotsPerKesPeriod, 62, k.Config, nil, false,
	))
}

func TestVerifyHeaderCryptoPQGateOffRejectsPQHeader(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 10)
	err := verifyHeaderCryptoParameters(
		block, pqTestNonceHex(), pqTestSlotsPerKesPeriod, 62, nil, nil, false,
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, pqcrypto.ErrNotEnabled), "got: %v", err)
}

func TestVerifyHeaderCryptoPQGateOnRejectsEd25519Header(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	tb := createTestBlock(t, [32]byte{21}, 13, tamperNone)
	err := verifyHeaderCryptoParameters(
		tb.block,
		hex.EncodeToString(tb.epochNonce),
		tb.slotsPerKesPeriod,
		62,
		k.Config,
		nil,
		false,
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, pqcrypto.ErrLegacyRejected), "got: %v", err)
}

// The cold key the opcert is checked against must be the issuer object, not
// the digest IssuerVkey holds in its place.
func TestVerifyOpCertHeaderCryptoPQUsesIssuerObject(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 10)
	require.NoError(t, verifyOpCertHeaderCrypto(
		block.Header(), block.SlotNumber(), pqTestSlotsPerKesPeriod, 62,
		k.Config,
	))
}

func TestBlockOpCertCounterPQPoolIDHashesIssuerObject(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 10)
	pool, issueNumber, ok, err := BlockOpCertCounter(block)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(0), issueNumber)
	require.Equal(
		t,
		lcommon.PoolKeyHash(lcommon.Blake2b224Hash(k.Issuer)),
		pool,
	)
}

func TestLedgerStatePQConfigFollowsGenesis(t *testing.T) {
	t.Parallel()
	require.Nil(t, (&LedgerState{}).PQConfig())

	raw, err := os.ReadFile(filepath.Join(
		"..", "config", "cardano", "testdata", "shelley-genesis.json",
	))
	require.NoError(t, err)
	var genesis map[string]any
	require.NoError(t, json.Unmarshal(raw, &genesis))
	genesis["pqCrypto"] = map[string]any{
		"enabled":       true,
		"vrfParamsSeed": hex.EncodeToString(make([]byte, 32)),
	}
	raw, err = json.Marshal(genesis)
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "shelley-genesis.json"), raw, 0o600,
	))
	cfgPath := filepath.Join(dir, "config.json")
	require.NoError(t, os.WriteFile(
		cfgPath, []byte(`{"ShelleyGenesisFile": "shelley-genesis.json"}`), 0o600,
	))
	nodeCfg, err := cardano.NewCardanoNodeConfigFromFile(cfgPath)
	require.NoError(t, err)

	ls := &LedgerState{config: LedgerStateConfig{CardanoNodeConfig: nodeCfg}}
	require.True(t, ls.PQConfig().Active())
	require.True(t, lcommon.PQConfigOf(&LedgerView{ls: ls}).Active())
}

func TestCheckLeaderVRFOutputUsesLaVRuleWhenGateIsOn(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	eligibility, err := consensus.NewLeaderEligibility(
		1, 1, big.NewRat(1, 1), consensus.ConsensusModeCPraos,
	)
	require.NoError(t, err)
	lavOutput := make([]byte, pqcrypto.VRFOutputSize)

	eligible, err := checkLeaderVRFOutput(eligibility, lavOutput, k.Config)
	require.NoError(t, err)
	require.True(t, eligible)

	_, err = checkLeaderVRFOutput(eligibility, lavOutput, nil)
	require.ErrorContains(t, err, "expected 64 bytes")

	_, err = checkLeaderVRFOutput(eligibility, make([]byte, 64), k.Config)
	require.ErrorContains(t, err, "LaV VRF output")
}

// A header with no VRF certificate is valid only where the selected consensus
// provider says headers carry none, and a header that carries one is not valid
// there. The KES and opcert checks run in both.
func TestVerifyHeaderCryptoVRFFreeAcceptsOnlyEmptyCertificate(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	free := testutil.PQBlockVRFFree(t, k, 10)
	full := testutil.PQBlock(t, k, 10)
	verify := func(block ledger.Block, vrfFree bool) error {
		return verifyHeaderCryptoParameters(
			block, pqTestNonceHex(), pqTestSlotsPerKesPeriod, 62,
			k.Config, nil, vrfFree,
		)
	}

	require.NoError(t, verify(free, true))
	require.Error(t, verify(free, false))
	require.Error(t, verify(full, true))
	require.NoError(t, verify(full, false))
}

// A LedgerState reads the mode from its consensus provider.
func TestLedgerStateVRFFreeFollowsConsensusProvider(t *testing.T) {
	t.Parallel()
	require.False(t, (*LedgerState)(nil).vrfFree())
	require.False(t, (&LedgerState{}).vrfFree())
	for provider, want := range map[nodeconsensus.Provider]bool{
		nodeconsensus.NewPraosProvider():         false,
		nodeconsensus.NewTachysProvider():        false,
		nodeconsensus.NewTachysVRFFreeProvider(): true,
	} {
		ls := &LedgerState{}
		ls.config.Consensus = provider
		require.Equal(t, want, ls.vrfFree(), provider.Name())
	}
}

// With no VRF key in the header there is nothing to bind to the pool's
// registered VRF key, so the registration check does not run. Where a VRF
// certificate is required, a header without a key is rejected by it.
func TestRegisteredVrfKeyCheckSkippedOnlyWhenVRFFree(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlockVRFFree(t, k, 10)

	free := &LedgerState{}
	free.config.Consensus = nodeconsensus.NewTachysVRFFreeProvider()
	require.NoError(t, free.verifyRegisteredVrfKeyFromSnapshot(
		t.Context(), block, nil, electingSnapshot{},
	))

	required := &LedgerState{}
	required.config.Consensus = nodeconsensus.NewTachysProvider()
	require.ErrorContains(t, required.verifyRegisteredVrfKeyFromSnapshot(
		t.Context(), block, nil, electingSnapshot{},
	), "VRF key unavailable")
}
