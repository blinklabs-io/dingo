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

package forging

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/dingo/internal/issuer"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type pqKeyPaths struct {
	scheme           kes.SumScheme
	vrf, kes, opCert string
	vrfVkey          []byte
	issuer           []byte
}

// writePQKeyFiles writes a pool's Bursa-format post-quantum key files and
// operational certificate into a new directory.
func writePQKeyFiles(
	t *testing.T,
	cfg *pqcrypto.Config,
	kesPeriod uint64,
) pqKeyPaths {
	t.Helper()
	dir := t.TempDir()
	keys := testutil.NewPQKeys(t)
	write := func(name string, kf bursa.KeyFile, perm os.FileMode) string {
		data, err := json.Marshal(kf)
		require.NoError(t, err)
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, perm))
		return path
	}
	out := pqKeyPaths{
		scheme:  cfg.KESScheme(),
		vrfVkey: keys.VRFKey,
		issuer:  keys.Issuer,
	}
	vrfKF, err := bursa.PQVRFSigningKeyFile(keys.VRFSeed[:])
	require.NoError(t, err)
	out.vrf = write("vrf.skey", vrfKF, 0o600)
	out.kes = filepath.Join(dir, "kes.skey")
	out.opCert = filepath.Join(dir, "opcert.cert")
	rotatePQKESKey(t, out, 0x11, 0, kesPeriod)
	return out
}

// rotatePQKESKey replaces the KES key file and operational certificate of
// paths in place with a key generated from seedByte and a certificate with
// issueNumber, the way an operator rotates a pool's hot key. It returns the
// new key's verification key.
func rotatePQKESKey(
	t *testing.T,
	paths pqKeyPaths,
	seedByte byte,
	issueNumber, kesPeriod uint64,
) []byte {
	t.Helper()
	keys := testutil.NewPQKeys(t)
	sk, vk, err := paths.scheme.KeyGen(bytes.Repeat([]byte{seedByte}, 32))
	require.NoError(t, err)
	kesKF, err := bursa.PQKESSigningKeyFile(sk)
	require.NoError(t, err)
	data, err := json.Marshal(kesKF)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(paths.kes, data, 0o600))

	opCert, coldVkey, err := ledger.CreateOpCertPQ(
		vk, issueNumber, kesPeriod, pqcrypto.AlgFNDSA512, keys.ColdSeed,
	)
	require.NoError(t, err)
	payload, err := cbor.Encode([]any{
		[]any{
			opCert.KesVkey, opCert.IssueNumber, opCert.KesPeriod,
			opCert.ColdSignature,
		},
		coldVkey,
	})
	require.NoError(t, err)
	data, err = json.Marshal(bursa.KeyFile{
		Type:    pqOpCertFileType,
		CborHex: hex.EncodeToString(payload),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(paths.opCert, data, 0o644))
	return vk
}

// loadValidatedPQCredentials loads and validates a post-quantum pool's
// credentials from paths for KES period 0.
func loadValidatedPQCredentials(
	t *testing.T,
	cfg *pqcrypto.Config,
	paths pqKeyPaths,
) *PoolCredentials {
	t.Helper()
	creds := NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		cfg, paths.vrf, paths.kes, paths.opCert,
	))
	require.NoError(t, creds.ValidateOpCert())
	require.NoError(t, creds.ValidateKESPeriod(
		synthGenesis(100, 62, time.Second, time.Unix(0, 0)), 0,
	))
	return creds
}

func readPQKESKeyFile(
	t *testing.T,
	scheme kes.SumScheme,
	path string,
) (period uint64, vkey []byte) {
	t.Helper()
	sk, err := loadPQKESKey(path, scheme)
	require.NoError(t, err)
	defer sk.Zeroize()
	return sk.Period, bytes.Clone(sk.PublicKey())
}

func TestLoadPQFromFilesSignsAndValidates(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	creds := NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		cfg, paths.vrf, paths.kes, paths.opCert,
	))
	require.NoError(t, creds.ValidateOpCert())
	require.Equal(
		t,
		lcommon.PoolId(lcommon.Blake2b224Hash(paths.issuer)),
		creds.GetPoolID(),
		"the pool ID hashes the cold key object",
	)
	require.Equal(t, paths.vrfVkey, creds.GetVRFVKey())

	generation := creds.acquireCredentialGeneration()
	defer generation.release()
	proof, output, err := generation.vrfProve(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	require.Len(t, output, pqcrypto.VRFOutputSize)
	ok, err := cfg.VRFParams().Verify(
		paths.vrfVkey, bytes.Repeat([]byte{7}, 32), output, proof,
	)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestPQKESSignerEvolvesAndPersists(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	sk, err := loadPQKESKey(paths.kes, paths.scheme)
	require.NoError(t, err)
	vkey := sk.PublicKey()
	signer := newPQKESSigner(sk, 0, paths.kes)
	t.Cleanup(func() { _ = signer.Close() })

	msg := []byte("header body")
	sig, err := signer.Sign(3, msg)
	require.NoError(t, err)
	ok, err := pqcrypto.KESVerifyObject(vkey, 3, msg, sig)
	require.NoError(t, err)
	require.True(t, ok, "signature verifies at the evolved period")

	// The evolved key reaches disk off the signing path, and a restart
	// resumes from it instead of from period 0.
	testutil.WaitForCondition(t, func() bool {
		resumed, err := loadPQKESKey(paths.kes, paths.scheme)
		return err == nil && resumed.Period == 3
	}, 30*time.Second, "evolved KES key is persisted at period 3")

	_, err = signer.Sign(2, msg)
	require.Error(t, err, "a spent period cannot be signed again")

	sig, err = signer.Sign(4, msg)
	require.NoError(t, err)
	ok, err = pqcrypto.KESVerifyObject(vkey, 4, msg, sig)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestBuildBlockForgesPQBlockTheGatedValidatorAccepts(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	creds := NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		cfg, paths.vrf, paths.kes, paths.opCert,
	))
	require.NoError(t, creds.ValidateKESPeriod(
		synthGenesis(100, 62, time.Second, time.Unix(0, 0)), 0,
	))

	nonce := bytes.Repeat([]byte{0x44}, 32)
	pparams := &dijkstra.DijkstraProtocolParameters{
		MaxTxSize:        65536,
		MaxBlockBodySize: 262144,
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: 12,
		},
		MaxBlockExUnits: lcommon.ExUnits{
			Memory: 62000000,
			Steps:  20000000000,
		},
	}
	builder, err := NewDefaultBlockBuilder(BlockBuilderConfig{
		Mempool:         &mockMempool{transactions: []MempoolTransaction{}},
		PParamsProvider: &mockPParamsProvider{pparams: pparams},
		ChainTip: &mockChainTip{
			tip: ochainsync.Tip{
				Point:       ocommon.Point{Slot: 10, Hash: make([]byte, 32)},
				BlockNumber: 5,
			},
		},
		EpochNonce:  &mockEpochNonceProvider{epoch: 0, nonce: nonce},
		Credentials: creds,
	})
	require.NoError(t, err)

	block, _, err := builder.BuildBlock(context.Background(), 11, 0)
	require.NoError(t, err)
	require.Equal(t, paths.issuer, issuer.VkeyBytes(block))

	verify := func(pq *pqcrypto.Config) error {
		_, _, _, _, err := ledger.VerifyBlock(
			block,
			hex.EncodeToString(nonce),
			100,
			lcommon.VerifyConfig{
				MaxKesEvolutions:          62,
				SkipBodyHashValidation:    true,
				SkipTransactionValidation: true,
				SkipStakePoolValidation:   true,
				SkipBlockLimitsValidation: true,
				PQ:                        pq,
			},
		)
		return err
	}
	require.NoError(t, verify(cfg), "the gated validator accepts the block")
	require.ErrorIs(
		t, verify(nil), pqcrypto.ErrNotEnabled,
		"a classical network rejects it",
	)
}

func TestPQKESSignerRefusesToSignWhenEvolvedKeyIsNotPersisted(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	sk, err := loadPQKESKey(paths.kes, paths.scheme)
	require.NoError(t, err)
	signer := newPQKESSigner(sk, 0, paths.kes)
	t.Cleanup(func() { _ = signer.Close() })

	dir := filepath.Dir(paths.kes)
	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	msg := []byte("header body")
	_, err = signer.Sign(2, msg)
	require.Error(t, err, "an unpersisted evolved key must not sign")
	_, err = signer.Sign(2, msg)
	require.Error(t, err, "a retry must not sign with the unpersisted key")

	require.NoError(t, os.Chmod(dir, 0o700))
	sig, err := signer.Sign(2, msg)
	require.NoError(t, err, "signing resumes once the key can be persisted")
	require.NotEmpty(t, sig)
	resumed, err := loadPQKESKey(paths.kes, paths.scheme)
	require.NoError(t, err)
	require.Equal(t, uint64(2), resumed.Period,
		"the key is on disk by the time the signature exists")
}

// KES forward security only holds on disk if an evolved key replaces the
// earlier one: a copy of the period-0 key left anywhere would let whoever
// reads it sign every period again.
func TestPQKESSignerReplacesTheKeyFileWithTheEvolvedKey(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	sk, err := loadPQKESKey(paths.kes, paths.scheme)
	require.NoError(t, err)
	signer := newPQKESSigner(sk, 0, paths.kes)
	t.Cleanup(func() { _ = signer.Close() })

	_, err = signer.Sign(2, []byte("header body"))
	require.NoError(t, err)

	kf, err := readKeyEnvelope(paths.kes, true)
	require.NoError(t, err)
	period, data, err := bursa.ParsePQKESSigningKeyFile(kf)
	require.NoError(t, err)
	wipeCredentialBytes(data)
	require.Equal(t, uint64(2), period, "the key file holds the evolved key")
	_, err = os.Stat(paths.kes + pqKESStateSuffix)
	require.ErrorIs(t, err, os.ErrNotExist, "no older copy is left beside the key file")
	entries, err := os.ReadDir(filepath.Dir(paths.kes))
	require.NoError(t, err)
	for _, e := range entries {
		require.NotContains(t, e.Name(), ".kes-evolved-", "no temporary key file is left behind")
	}
}

// A sidecar written by an earlier build is adopted, then removed by the next
// persist so it cannot outlive the key it copied.
func TestPQKESSignerRemovesALegacyEvolvedCopy(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	sk, err := loadPQKESKey(paths.kes, paths.scheme)
	require.NoError(t, err)
	evolved, err := kes.Sum6FNDSA512.Update(sk)
	require.NoError(t, err)
	kf, err := bursa.PQKESSigningKeyFile(evolved)
	require.NoError(t, err)
	raw, err := json.Marshal(kf)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(paths.kes+pqKESStateSuffix, raw, 0o600))

	resumed, err := loadPQKESKey(paths.kes, paths.scheme)
	require.NoError(t, err)
	require.Equal(t, uint64(1), resumed.Period, "the newer sidecar is adopted")
	signer := newPQKESSigner(resumed, 0, paths.kes)
	t.Cleanup(func() { _ = signer.Close() })
	_, err = signer.Sign(2, []byte("header body"))
	require.NoError(t, err)
	_, err = os.Stat(paths.kes + pqKESStateSuffix)
	require.ErrorIs(t, err, os.ErrNotExist, "the sidecar is removed once the key file is current")
}

type stubVRFSource struct {
	proof, output []byte
	ok            bool
}

func (s stubVRFSource) PrecomputedVRF(
	uint64, []byte,
) ([]byte, []byte, bool) {
	return s.proof, s.output, s.ok
}

func newPQTestBuilder(
	t *testing.T,
	creds *PoolCredentials,
	nonce []byte,
) *DefaultBlockBuilder {
	t.Helper()
	pparams := &dijkstra.DijkstraProtocolParameters{
		MaxTxSize:        65536,
		MaxBlockBodySize: 262144,
		ProtocolVersion:  lcommon.ProtocolParametersProtocolVersion{Major: 12},
		MaxBlockExUnits:  lcommon.ExUnits{Memory: 62000000, Steps: 20000000000},
	}
	builder, err := NewDefaultBlockBuilder(BlockBuilderConfig{
		Mempool:         &mockMempool{transactions: []MempoolTransaction{}},
		PParamsProvider: &mockPParamsProvider{pparams: pparams},
		ChainTip: &mockChainTip{
			tip: ochainsync.Tip{
				Point:       ocommon.Point{Slot: 10, Hash: make([]byte, 32)},
				BlockNumber: 5,
			},
		},
		EpochNonce:  &mockEpochNonceProvider{epoch: 0, nonce: nonce},
		Credentials: creds,
	})
	require.NoError(t, err)
	return builder
}

func TestBuildBlockUsesPrecomputedPQVRFProof(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	creds := NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		cfg, paths.vrf, paths.kes, paths.opCert,
	))
	require.NoError(t, creds.ValidateKESPeriod(
		synthGenesis(100, 62, time.Second, time.Unix(0, 0)), 0,
	))
	nonce := bytes.Repeat([]byte{0x44}, 32)
	builder := newPQTestBuilder(t, creds, nonce)

	alpha, err := eras.VRFInputPraos(11, nonce)
	require.NoError(t, err)
	generation := creds.acquireCredentialGeneration()
	cachedProof, cachedOutput, err := generation.vrfProve(alpha)
	generation.release()
	require.NoError(t, err)
	vrfProof := func() []byte {
		block, _, err := builder.BuildBlock(context.Background(), 11, 0)
		require.NoError(t, err)
		return block.Header().(*dijkstra.DijkstraBlockHeader).Body.VrfResult.Proof
	}

	// LaV proofs are randomised, so a proof equal to the cached one can only
	// have come from the cache.
	creds.SetPrecomputedVRFSource(stubVRFSource{
		proof: cachedProof, output: cachedOutput, ok: true,
	})
	require.Equal(t, cachedProof, vrfProof(), "the cached proof is used")

	creds.SetPrecomputedVRFSource(stubVRFSource{ok: false})
	fresh := vrfProof()
	require.NotEqual(t, cachedProof, fresh, "a missing proof is proved in-slot")

	// A cached proof that does not verify is not trusted.
	bad := bytes.Clone(cachedProof)
	bad[len(bad)/2] ^= 0xFF
	creds.SetPrecomputedVRFSource(stubVRFSource{
		proof: bad, output: cachedOutput, ok: true,
	})
	got := vrfProof()
	require.NotEqual(t, bad, got, "an invalid cached proof is replaced")
	valid, err := cfg.VRFParams().Verify(paths.vrfVkey, alpha, cachedOutput, got)
	require.NoError(t, err)
	require.True(t, valid)
}

func TestPQKESSignerRefusesToPersistOverAReplacedKeyFile(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	sk, err := loadPQKESKey(paths.kes, paths.scheme)
	require.NoError(t, err)
	signer := newPQKESSigner(sk, 0, paths.kes)
	t.Cleanup(func() { _ = signer.Close() })

	newVkey := rotatePQKESKey(t, paths, 0x55, 1, 0)

	_, err = signer.Sign(2, []byte("header body"))
	require.Error(t, err, "a key whose file was replaced must not persist")
	period, vkey := readPQKESKeyFile(t, paths.scheme, paths.kes)
	require.Equal(t, newVkey, vkey, "the replacement key file is untouched")
	require.Zero(t, period)
}

func TestReplaceWithRotatesPQKESKey(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	live := loadValidatedPQCredentials(t, cfg, paths)
	oldVkey := live.GetKESVKey()

	newVkey := rotatePQKESKey(t, paths, 0x55, 1, 0)
	next := loadValidatedPQCredentials(t, cfg, paths)
	require.NoError(t, live.ReplaceWith(next))

	require.Equal(t, newVkey, live.GetKESVKey())
	require.NotEqual(t, oldVkey, live.GetKESVKey())
	require.Equal(t, uint64(1), live.GetOpCert().IssueNumber)

	generation := live.acquireCredentialGeneration()
	defer generation.release()
	msg := []byte("header body")
	sig, err := generation.kesSign(3, msg)
	require.NoError(t, err)
	ok, err := pqcrypto.KESVerifyObject(newVkey, 3, msg, sig)
	require.NoError(t, err)
	require.True(t, ok, "signs with the new key evolved to the period")
	ok, err = pqcrypto.KESVerifyObject(oldVkey, 3, msg, sig)
	require.NoError(t, err)
	require.False(t, ok, "does not sign with the retired key")
}

// An attempt that selected its credentials before a rotation still holds the
// outgoing signer. The key file now belongs to the new key, so that signer
// must not write its evolved key over it.
func TestRetiredPQKESSignerDoesNotOverwriteTheNewKeyFile(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	live := loadValidatedPQCredentials(t, cfg, paths)
	inFlight := live.acquireCredentialGeneration()
	defer inFlight.release()

	newVkey := rotatePQKESKey(t, paths, 0x55, 1, 0)
	next := loadValidatedPQCredentials(t, cfg, paths)
	require.NoError(t, live.ReplaceWith(next))

	msg := []byte("header body")
	_, err := inFlight.kesSign(0, msg)
	require.NoError(t, err, "the slot it was selected for is still signed")
	_, err = inFlight.kesSign(2, msg)
	require.Error(t, err, "the retired signer cannot evolve past its file")
	period, vkey := readPQKESKeyFile(t, paths.scheme, paths.kes)
	require.Equal(t, newVkey, vkey, "the new key file is untouched")
	require.Zero(t, period)
}

// A VRF-free builder forges a header whose VRF key, output and proof are
// empty, which the VRF-free validator accepts and a validator that requires
// the certificate does not.
func TestBuildBlockVRFFreeForgesHeaderWithoutVRFBytes(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	creds := NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		cfg, paths.vrf, paths.kes, paths.opCert,
	))
	require.NoError(t, creds.ValidateKESPeriod(
		synthGenesis(100, 62, time.Second, time.Unix(0, 0)), 0,
	))

	nonce := bytes.Repeat([]byte{0x44}, 32)
	pparams := &dijkstra.DijkstraProtocolParameters{
		MaxTxSize:        65536,
		MaxBlockBodySize: 262144,
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: 12,
		},
		MaxBlockExUnits: lcommon.ExUnits{
			Memory: 62000000,
			Steps:  20000000000,
		},
	}
	builder, err := NewDefaultBlockBuilder(BlockBuilderConfig{
		Mempool:         &mockMempool{transactions: []MempoolTransaction{}},
		PParamsProvider: &mockPParamsProvider{pparams: pparams},
		ChainTip: &mockChainTip{
			tip: ochainsync.Tip{
				Point:       ocommon.Point{Slot: 10, Hash: make([]byte, 32)},
				BlockNumber: 5,
			},
		},
		EpochNonce:  &mockEpochNonceProvider{epoch: 0, nonce: nonce},
		Credentials: creds,
		VRFFree:     true,
	})
	require.NoError(t, err)

	block, _, err := builder.BuildBlock(context.Background(), 11, 0)
	require.NoError(t, err)
	header, ok := block.Header().(*dijkstra.DijkstraBlockHeader)
	require.True(t, ok)
	require.Empty(t, header.Body.VrfKey)
	require.Empty(t, header.Body.VrfResult.Output)
	require.Empty(t, header.Body.VrfResult.Proof)

	verify := func(vrfFree bool) error {
		_, _, _, _, err := ledger.VerifyBlock(
			block,
			hex.EncodeToString(nonce),
			100,
			lcommon.VerifyConfig{
				MaxKesEvolutions:          62,
				SkipBodyHashValidation:    true,
				SkipTransactionValidation: true,
				SkipStakePoolValidation:   true,
				SkipBlockLimitsValidation: true,
				PQ:                        cfg,
				VRFFree:                   vrfFree,
			},
		)
		return err
	}
	require.NoError(t, verify(true))
	require.Error(t, verify(false))
}

// The per-slot KES update retires each period as it ends, whether or not the
// pool leads a slot, as it does for a classical key: the key file never keeps
// a period that has passed.
func TestPQKESKeyEvolvesOnThePeriodChange(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	creds := loadValidatedPQCredentials(t, cfg, paths)

	_, _, _, err := creds.updateKESForSlot(2)
	require.NoError(t, err)

	period, _ := readPQKESKeyFile(t, paths.scheme, paths.kes)
	require.Equal(t, uint64(2), period,
		"the key file holds the current period's key without a signature")
}

// Once the period change has evolved and persisted the key, signing in that
// period needs neither, so it succeeds even where the key file can no longer
// be written.
func TestPQKESSignInTheCurrentPeriodDoesNotPersist(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	creds := loadValidatedPQCredentials(t, cfg, paths)

	_, _, _, err := creds.updateKESForSlot(2)
	require.NoError(t, err)
	dir := filepath.Dir(paths.kes)
	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	generation := creds.acquireCredentialGeneration()
	defer generation.release()
	msg := []byte("header body")
	sig, err := generation.kesSign(2, msg)
	require.NoError(t, err)
	ok, err := pqcrypto.KESVerifyObject(creds.GetKESVKey(), 2, msg, sig)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestLoadedPQCredentialsAreUsable(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	creds := NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.NoError(t, creds.LoadPQFromFiles(
		cfg, paths.vrf, paths.kes, paths.opCert,
	))
	require.NoError(t, creds.ValidateOpCert())
	genesis := synthGenesis(100, 62, time.Second, time.Unix(0, 0))
	require.NoError(t, creds.ValidateKESPeriod(genesis, 0))
	require.NoError(t, creds.usableAtKESPeriod(creds.opCertStartKES),
		"a producer with loaded PQ keys must report itself ready")
}
