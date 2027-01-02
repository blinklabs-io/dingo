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
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	ledgersnapshot "github.com/blinklabs-io/dingo/ledger/snapshot"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/consensus"
	"github.com/blinklabs-io/gouroboros/kes"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/vrf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	utxorpc_cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

// verifyBlockHeader is a test helper that wraps verifyBlockHeaderHex,
// accepting raw epoch nonce bytes for convenience.
func verifyBlockHeader(
	block gledger.Block,
	epochNonce []byte,
	slotsPerKesPeriod uint64,
) error {
	return verifyBlockHeaderHex(
		block,
		hex.EncodeToString(epochNonce),
		slotsPerKesPeriod,
		62,
	)
}

// Not t.Parallel: testing.AllocsPerRun is a process-wide measurement that
// concurrent tests perturb.
func TestEpochNonceHexCachesMatchingRawNonce(t *testing.T) {
	ls := &LedgerState{
		epochNonceHexCache: make(map[uint64]epochNonceHexCacheEntry),
	}
	nonce := []byte{0x00, 0x11, 0x22, 0x33}

	first := ls.epochNonceHex(42, nonce)
	require.Equal(t, "00112233", first)

	// A cached nonce must return without allocating another hexadecimal string.
	var cached string
	allocs := testing.AllocsPerRun(100, func() {
		cached = ls.epochNonceHex(42, nonce)
	})
	require.Equal(t, first, cached)
	require.Zero(t, allocs)

	// The cache retains an independent nonce copy, so a reused caller buffer
	// invalidates the old entry instead of returning stale text for this epoch.
	nonce[0] = 0xff
	second := ls.epochNonceHex(42, nonce)
	require.Equal(t, "ff112233", second)
	require.NotEqual(t, first, second)
}

// tamperOption controls which part of a test block to corrupt.
type tamperOption int

const (
	tamperNone      tamperOption = iota
	tamperKESSig                 // Flip bits in the KES signature
	tamperVRFProof               // Flip bits in the VRF proof
	tamperOpCertSig              // Flip bits in the OpCert cold-key signature
)

// testBlockResult holds a constructed test block and the parameters needed
// to verify it.
type testBlockResult struct {
	block             *realBabbageBlock
	epochNonce        []byte
	slotsPerKesPeriod uint64
}

type tpraosNonceTamper int

const (
	tpraosNonceValid tpraosNonceTamper = iota
	tpraosNonceMismatchedKey
	tpraosNonceAlteredProof
)

type tpraosTestBlockResult struct {
	block             *realTPraosBlock
	epochNonce        []byte
	slotsPerKesPeriod uint64
}

// createTestBlock generates real VRF, KES, and cold keys, builds a valid
// Babbage block header at an eligible slot, and optionally tampers with
// one component. The seed parameter must be exactly 32 bytes and should
// differ between tests to avoid key collisions.
func createTestBlock(
	t testing.TB,
	seed [32]byte,
	nonceSeed byte,
	tamper tamperOption,
) *testBlockResult {
	t.Helper()
	epochNonce := make([]byte, 32)
	for i := range epochNonce {
		epochNonce[i] = nonceSeed + byte(i) //nolint:gosec
	}
	return createTestBlockWithNonceAtSlots(
		t,
		seed,
		epochNonce,
		1,
		200,
		make([]byte, 32),
		tamper,
	)
}

func createTestBlockWithNonceAtSlots(
	t testing.TB,
	seed [32]byte,
	epochNonce []byte,
	firstSlot uint64,
	lastSlot uint64,
	prevHash []byte,
	tamper tamperOption,
) *testBlockResult {
	return createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		firstSlot,
		lastSlot,
		prevHash,
		nil,
		tamper,
	)
}

func createTestBlockWithNonceAtSlotsAndBlockNumber(
	t testing.TB,
	seed [32]byte,
	epochNonce []byte,
	firstSlot uint64,
	lastSlot uint64,
	prevHash []byte,
	blockNumber *uint64,
	tamper tamperOption,
	opCertSequenceNumbers ...uint64,
) *testBlockResult {
	t.Helper()

	opCertSeqNum := uint64(0)
	if len(opCertSequenceNumbers) > 0 {
		opCertSeqNum = opCertSequenceNumbers[0]
	}

	// Generate VRF key pair
	vrfPk, vrfSk, err := vrf.KeyGen(seed[:])
	require.NoError(t, err, "VRF key generation should succeed")

	// Generate KES key pair at production depth (use rotated seed)
	kesSeed := seed
	kesSeed[0] ^= 0xAA
	kesSk, kesPk, err := kes.KeyGen(kes.CardanoKesDepth, kesSeed[:])
	require.NoError(t, err, "KES key generation should succeed")

	// Generate cold key for OpCert signing (use rotated seed)
	coldSeed := seed
	coldSeed[0] ^= 0xBB
	coldPrivKey := ed25519.NewKeyFromSeed(coldSeed[:])
	coldPubKey := coldPrivKey.Public().(ed25519.PublicKey)

	slotsPerKesPeriod := uint64(129600)
	// Create OpCert: the cold key signs the cardano-ledger OCertSignable
	// representation — KES vkey (32) || issue number (8 BE) || KES period
	// (8 BE), the raw concatenation real cardano-cli opcerts use, NOT a CBOR
	// array. See ledger/forging/keys.go ValidateOpCert and
	// verifyOpCertColdSignature.
	const opCertKesPeriod = 0
	var opCertBody [48]byte
	copy(opCertBody[:32], kesPk)
	binary.BigEndian.PutUint64(opCertBody[32:40], uint64(opCertSeqNum))
	binary.BigEndian.PutUint64(opCertBody[40:48], uint64(opCertKesPeriod))
	opCertSig := ed25519.Sign(coldPrivKey, opCertBody[:])

	if tamper == tamperOpCertSig {
		opCertSig[0] ^= 0xFF
		opCertSig[1] ^= 0xFF
	}

	// Try multiple slots to find one where VRF proves leadership
	activeSlotCoeff := big.NewRat(99, 100) // 99% active slots
	eligibility, err := consensus.NewLeaderEligibility(
		1000000000, 1000000000, activeSlotCoeff, consensus.ConsensusModeCPraos,
	)
	require.NoError(t, err)

	var result *realBabbageBlock
	for slot := firstSlot; slot <= lastSlot; slot++ {
		vrfInput, vrfInputErr := vrf.MkInputVrf(
			int64(slot),
			epochNonce,
		) //nolint:gosec
		if vrfInputErr != nil {
			continue
		}
		vrfProof, vrfOutput, proveErr := vrf.Prove(vrfSk, vrfInput)
		if proveErr != nil {
			continue
		}

		eligible, checkErr := eligibility.CheckVRFOutput(vrfOutput)
		require.NoError(t, checkErr)
		if !eligible {
			continue
		}

		if tamper == tamperVRFProof {
			vrfProof[0] ^= 0xFF
		}

		bodyHash := make([]byte, 32)
		candidateBlockNumber := slot
		if blockNumber != nil {
			candidateBlockNumber = *blockNumber
		}
		headerBody := babbage.BabbageBlockHeaderBody{
			BlockNumber: candidateBlockNumber,
			Slot:        slot,
			PrevHash: func() lcommon.Blake2b256 {
				var h lcommon.Blake2b256
				copy(h[:], prevHash)
				return h
			}(),
			IssuerVkey: func() lcommon.IssuerVkey {
				var k lcommon.IssuerVkey
				copy(k[:], coldPubKey)
				return k
			}(),
			VrfKey: vrfPk,
			VrfResult: lcommon.VrfResult{
				Output: vrfOutput,
				Proof:  vrfProof,
			},
			BlockBodySize: 1024,
			BlockBodyHash: func() lcommon.Blake2b256 {
				var h lcommon.Blake2b256
				copy(h[:], bodyHash)
				return h
			}(),
			OpCert: babbage.BabbageOpCert{
				HotVkey:        kesPk,
				SequenceNumber: 0,
				KesPeriod:      opCertKesPeriod,
				Signature:      opCertSig,
			},
			ProtoVersion: babbage.BabbageProtoVersion{
				Major: 7,
				Minor: 0,
			},
		}

		setOpCertSequenceNumber(
			&headerBody.OpCert.SequenceNumber,
			opCertSeqNum,
		)
		headerBodyCbor, encErr := cbor.Encode(headerBody)
		if encErr != nil {
			continue
		}
		// Store the CBOR on the header body so that
		// VerifyBlock's extractOriginalBodyCbor can retrieve it
		// for KES signature verification.
		headerBody.SetCbor(headerBodyCbor)

		kesSig, signErr := kes.Sign(kesSk, 0, headerBodyCbor)
		if signErr != nil {
			continue
		}

		if tamper == tamperKESSig {
			kesSig[0] ^= 0xFF
			kesSig[1] ^= 0xFF
		}

		header := &babbage.BabbageBlockHeader{
			Body:      headerBody,
			Signature: kesSig,
		}
		headerCbor, encErr := cbor.Encode(header)
		if encErr != nil {
			continue
		}
		header.SetCbor(headerCbor)

		result = &realBabbageBlock{
			header: header,
			era:    babbage.EraBabbage,
			slot:   slot,
		}
		break
	}

	require.NotNil(t, result, "should find an eligible slot for the test block")

	return &testBlockResult{
		block:             result,
		epochNonce:        epochNonce,
		slotsPerKesPeriod: slotsPerKesPeriod,
	}
}

// createTestTPraosBlock constructs a Shelley-through-Alonzo header with
// independently valid leader and nonce VRF certificates. The nonce
// certificate can be signed by another key or altered before the header body
// receives its valid KES signature, isolating nonce-VRF verification from the
// existing leader-VRF and KES checks.
func createTestTPraosBlock(
	t testing.TB,
	era lcommon.Era,
	blockType int,
	seed [32]byte,
	nonceSeed byte,
	tamper tpraosNonceTamper,
) *tpraosTestBlockResult {
	t.Helper()

	vrfPk, vrfSk, err := vrf.KeyGen(seed[:])
	require.NoError(t, err)

	nonceVrfSk := vrfSk
	if tamper == tpraosNonceMismatchedKey {
		otherSeed := seed
		otherSeed[0] ^= 0xCC
		_, nonceVrfSk, err = vrf.KeyGen(otherSeed[:])
		require.NoError(t, err)
	}

	kesSeed := seed
	kesSeed[0] ^= 0xAA
	kesSk, kesPk, err := kes.KeyGen(kes.CardanoKesDepth, kesSeed[:])
	require.NoError(t, err)

	coldSeed := seed
	coldSeed[0] ^= 0xBB
	coldPrivKey := ed25519.NewKeyFromSeed(coldSeed[:])
	coldPubKey := coldPrivKey.Public().(ed25519.PublicKey)

	const slotsPerKesPeriod = uint64(129600)
	const slot = uint64(1)
	epochNonce := make([]byte, 32)
	for i := range epochNonce {
		epochNonce[i] = nonceSeed + byte(i) //nolint:gosec
	}

	nonceInput, err := vrf.MkSeedTPraos(
		int64(slot),
		epochNonce,
		vrf.SeedEta(),
	)
	require.NoError(t, err)
	nonceProof, nonceOutput, err := vrf.Prove(nonceVrfSk, nonceInput)
	require.NoError(t, err)
	if tamper == tpraosNonceAlteredProof {
		nonceProof[0] ^= 0xFF
	}

	leaderInput, err := vrf.MkSeedTPraos(
		int64(slot),
		epochNonce,
		vrf.SeedL(),
	)
	require.NoError(t, err)
	leaderProof, leaderOutput, err := vrf.Prove(vrfSk, leaderInput)
	require.NoError(t, err)

	const opCertSeqNum = 0
	const opCertKesPeriod = 0
	var opCertBody [48]byte
	copy(opCertBody[:32], kesPk)
	binary.BigEndian.PutUint64(opCertBody[32:40], uint64(opCertSeqNum))
	binary.BigEndian.PutUint64(opCertBody[40:48], uint64(opCertKesPeriod))
	opCertSig := ed25519.Sign(coldPrivKey, opCertBody[:])

	headerBody := shelley.ShelleyBlockHeaderBody{
		BlockNumber: 1,
		Slot:        slot,
		IssuerVkey: func() lcommon.IssuerVkey {
			var key lcommon.IssuerVkey
			copy(key[:], coldPubKey)
			return key
		}(),
		VrfKey: vrfPk,
		NonceVrf: lcommon.VrfResult{
			Output: nonceOutput,
			Proof:  nonceProof,
		},
		LeaderVrf: lcommon.VrfResult{
			Output: leaderOutput,
			Proof:  leaderProof,
		},
		BlockBodySize:        1024,
		OpCertHotVkey:        kesPk,
		OpCertSequenceNumber: opCertSeqNum,
		OpCertKesPeriod:      opCertKesPeriod,
		OpCertSignature:      opCertSig,
		ProtoMajorVersion:    uint64(era.Id + 1), //nolint:gosec
	}
	headerBodyCbor, err := cbor.Encode(headerBody)
	require.NoError(t, err)
	headerBody.SetCbor(headerBodyCbor)
	kesSig, err := kes.Sign(kesSk, 0, headerBodyCbor)
	require.NoError(t, err)

	shelleyHeader := shelley.ShelleyBlockHeader{
		Body:      headerBody,
		Signature: kesSig,
	}
	var header gledger.BlockHeader
	switch era.Id {
	case shelley.EraIdShelley:
		header = &shelleyHeader
	case allegra.EraIdAllegra:
		header = &allegra.AllegraBlockHeader{
			ShelleyBlockHeader: shelleyHeader,
		}
	case mary.EraIdMary:
		header = &mary.MaryBlockHeader{
			ShelleyBlockHeader: shelleyHeader,
		}
	case alonzo.EraIdAlonzo:
		header = &alonzo.AlonzoBlockHeader{
			ShelleyBlockHeader: shelleyHeader,
		}
	default:
		t.Fatalf("unsupported TPraos test era %d", era.Id)
	}

	return &tpraosTestBlockResult{
		block: &realTPraosBlock{
			header:    header,
			era:       era,
			blockType: blockType,
		},
		epochNonce:        epochNonce,
		slotsPerKesPeriod: slotsPerKesPeriod,
	}
}

// mockByronBlock implements ledger.Block for Byron-era testing.
// Byron blocks use PBFT consensus and should be skipped by header
// verification.
type mockByronBlock struct {
	byron.ByronMainBlock
}

func (m *mockByronBlock) Era() lcommon.Era {
	return byron.EraByron
}

func (m *mockByronBlock) SlotNumber() uint64 {
	return 100
}

// TestVerifyBlockHeader_ByronBlockSkipped verifies that Byron-era blocks
// are gracefully skipped during header verification since Byron uses PBFT
// consensus instead of Praos (no VRF/KES fields).
func TestVerifyBlockHeader_ByronBlockSkipped(t *testing.T) {
	t.Parallel()

	block := &mockByronBlock{}
	err := verifyBlockHeader(block, nil, 129600)
	assert.NoError(t, err, "Byron blocks should be skipped")
}

// TestVerifyBlockHeader_MissingEpochNonce verifies that post-Byron blocks
// fail verification when no epoch nonce is available.
func TestVerifyBlockHeader_MissingEpochNonce(t *testing.T) {
	t.Parallel()

	block := &mockBabbageBlock{slot: 1000}
	err := verifyBlockHeader(block, nil, 129600)
	assert.Error(t, err, "should fail with missing epoch nonce")
	assert.Contains(t, err.Error(), "epoch nonce not available")
}

// TestVerifyBlockHeader_ValidBlock tests that a block with valid
// cryptographic proofs passes header verification.
func TestVerifyBlockHeader_ValidBlock(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{1}, 0, tamperNone)
	err := verifyBlockHeader(tb.block, tb.epochNonce, tb.slotsPerKesPeriod)
	assert.NoError(t, err, "valid block should pass verification")
}

func TestVerifyBlockHeaderTPraosNonceVRF(t *testing.T) {
	t.Parallel()

	eras := []struct {
		name      string
		era       lcommon.Era
		blockType int
	}{
		{
			name:      "Shelley",
			era:       shelley.EraShelley,
			blockType: shelley.BlockTypeShelley,
		},
		{
			name:      "Allegra",
			era:       allegra.EraAllegra,
			blockType: allegra.BlockTypeAllegra,
		},
		{name: "Mary", era: mary.EraMary, blockType: mary.BlockTypeMary},
		{
			name:      "Alonzo",
			era:       alonzo.EraAlonzo,
			blockType: alonzo.BlockTypeAlonzo,
		},
	}
	tests := []struct {
		name    string
		tamper  tpraosNonceTamper
		wantErr bool
	}{
		{name: "valid", tamper: tpraosNonceValid},
		{
			name:    "mismatched_key",
			tamper:  tpraosNonceMismatchedKey,
			wantErr: true,
		},
		{
			name:    "altered_proof",
			tamper:  tpraosNonceAlteredProof,
			wantErr: true,
		},
	}
	for eraIdx, era := range eras {
		for testIdx, test := range tests {
			t.Run(era.name+"/"+test.name, func(t *testing.T) {
				var seed [32]byte
				seed[0] = byte(20 + eraIdx*len(tests) + testIdx)
				tb := createTestTPraosBlock(
					t,
					era.era,
					era.blockType,
					seed,
					byte(40+eraIdx),
					test.tamper,
				)
				err := verifyBlockHeader(
					tb.block,
					tb.epochNonce,
					tb.slotsPerKesPeriod,
				)
				if test.wantErr {
					require.ErrorContains(t, err, "nonce VRF")
					return
				}
				require.NoError(t, err)
			})
		}
	}
}

// TestVerifyBlockHeader_UsesBodyCBORVRFFields verifies that header crypto
// verification is driven by the original header-body CBOR, not by stale typed
// VRF fields on the decoded header object.
func TestVerifyBlockHeader_UsesBodyCBORVRFFields(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{5}, 11, tamperNone)
	header := tb.block.header
	require.NotEmpty(t, header.Body.Cbor())

	originalKey := cloneBytes(header.Body.VrfKey)
	originalOutput := cloneBytes(header.Body.VrfResult.Output)
	originalProof := cloneBytes(header.Body.VrfResult.Proof)
	staleKey := bytes.Repeat([]byte{0x33}, len(originalKey))
	staleOutput := bytes.Repeat([]byte{0x44}, len(originalOutput))
	staleProof := bytes.Repeat([]byte{0x55}, len(originalProof))
	require.False(t, bytes.Equal(originalKey, staleKey))
	require.False(t, bytes.Equal(originalOutput, staleOutput))
	require.False(t, bytes.Equal(originalProof, staleProof))

	header.Body.VrfKey = staleKey
	header.Body.VrfResult.Output = staleOutput
	header.Body.VrfResult.Proof = staleProof

	normalized, err := normalizeHeaderVrfFieldsFromBodyCbor(header)
	require.NoError(t, err)
	normalizedHeader, ok := normalized.(*babbage.BabbageBlockHeader)
	require.True(t, ok)
	assert.Equal(t, originalKey, normalizedHeader.Body.VrfKey)
	assert.Equal(t, originalOutput, normalizedHeader.Body.VrfResult.Output)
	assert.Equal(t, originalProof, normalizedHeader.Body.VrfResult.Proof)

	err = verifyBlockHeader(tb.block, tb.epochNonce, tb.slotsPerKesPeriod)
	assert.NoError(
		t,
		err,
		"valid header should pass even when decoded VRF fields are stale",
	)
	assert.Equal(t, staleKey, header.Body.VrfKey)
	assert.Equal(t, staleOutput, header.Body.VrfResult.Output)
	assert.Equal(t, staleProof, header.Body.VrfResult.Proof)
}

// TestVerifyBlockHeader_TamperedKESSignature tests that a block with a
// tampered KES signature is rejected.
func TestVerifyBlockHeader_TamperedKESSignature(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{2}, 42, tamperKESSig)
	err := verifyBlockHeader(tb.block, tb.epochNonce, tb.slotsPerKesPeriod)
	assert.Error(
		t,
		err,
		"block with tampered KES signature should fail verification",
	)
}

// TestVerifyBlockHeader_TamperedVRFProof tests that a block with a
// tampered VRF proof is rejected.
func TestVerifyBlockHeader_TamperedVRFProof(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{3}, 99, tamperVRFProof)
	err := verifyBlockHeader(tb.block, tb.epochNonce, tb.slotsPerKesPeriod)
	assert.Error(
		t,
		err,
		"block with tampered VRF proof should fail verification",
	)
}

// TestVerifyBlockHeader_TamperedOpCertSignature verifies that the generic
// VerifyBlock crypto path rejects an OpCert whose hot KES key was not
// authorized by the claimed pool cold key. Dingo's sibling OpCert validation
// remains defense in depth and additionally enforces KES-period expiry.
func TestVerifyBlockHeader_TamperedOpCertSignature(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{4}, 77, tamperOpCertSig)
	err := verifyBlockHeader(tb.block, tb.epochNonce, tb.slotsPerKesPeriod)
	assert.ErrorContains(
		t,
		err,
		"operational certificate cold signature invalid",
	)
}

// mockBabbageBlock is a minimal mock implementing ledger.Block for
// non-Byron blocks that should trigger the verification path.
type mockBabbageBlock struct {
	slot uint64
}

type mockBoundaryAlonzoBlock struct {
	gledger.Block
	slot uint64
}

func (m *mockBoundaryAlonzoBlock) Era() lcommon.Era {
	return alonzo.EraAlonzo
}

func (m *mockBoundaryAlonzoBlock) SlotNumber() uint64 {
	return m.slot
}

func (m *mockBabbageBlock) Era() lcommon.Era {
	return babbage.EraBabbage
}

func (m *mockBabbageBlock) SlotNumber() uint64 {
	return m.slot
}

func (m *mockBabbageBlock) Hash() lcommon.Blake2b256 {
	return lcommon.Blake2b256{}
}

func (m *mockBabbageBlock) PrevHash() lcommon.Blake2b256 {
	return lcommon.Blake2b256{}
}

func (m *mockBabbageBlock) BlockNumber() uint64 {
	return 1
}

func (m *mockBabbageBlock) IssuerVkey() lcommon.IssuerVkey {
	return lcommon.IssuerVkey{}
}

func (m *mockBabbageBlock) BlockBodySize() uint64 {
	return 0
}

func (m *mockBabbageBlock) Cbor() []byte {
	return nil
}

func (m *mockBabbageBlock) BlockBodyHash() lcommon.Blake2b256 {
	return lcommon.Blake2b256{}
}

func (m *mockBabbageBlock) Header() lcommon.BlockHeader {
	return nil
}

func (m *mockBabbageBlock) Type() int {
	return int(babbage.BlockTypeBabbage)
}

func (m *mockBabbageBlock) Transactions() []lcommon.Transaction {
	return nil
}

func (m *mockBabbageBlock) Utxorpc() (*utxorpc_cardano.Block, error) {
	return nil, nil
}

// realBabbageBlock wraps a real BabbageBlockHeader for verification tests.
type realBabbageBlock struct {
	header *babbage.BabbageBlockHeader
	era    lcommon.Era
	slot   uint64
}

type realTPraosBlock struct {
	header    gledger.BlockHeader
	era       lcommon.Era
	blockType int
}

func (b *realTPraosBlock) Era() lcommon.Era { return b.era }

func (b *realTPraosBlock) SlotNumber() uint64 { return b.header.SlotNumber() }

func (b *realTPraosBlock) Hash() lcommon.Blake2b256 { return b.header.Hash() }

func (b *realTPraosBlock) PrevHash() lcommon.Blake2b256 {
	return b.header.PrevHash()
}

func (b *realTPraosBlock) BlockNumber() uint64 {
	return b.header.BlockNumber()
}

func (b *realTPraosBlock) IssuerVkey() lcommon.IssuerVkey {
	return b.header.IssuerVkey()
}

func (b *realTPraosBlock) BlockBodySize() uint64 {
	return b.header.BlockBodySize()
}

func (b *realTPraosBlock) Cbor() []byte { return nil }

func (b *realTPraosBlock) BlockBodyHash() lcommon.Blake2b256 {
	return b.header.BlockBodyHash()
}

func (b *realTPraosBlock) Header() lcommon.BlockHeader { return b.header }

func (b *realTPraosBlock) Type() int { return b.blockType }

func (b *realTPraosBlock) Transactions() []lcommon.Transaction { return nil }

func (b *realTPraosBlock) Utxorpc() (*utxorpc_cardano.Block, error) {
	return nil, nil
}

func (b *realBabbageBlock) Era() lcommon.Era {
	return b.era
}

func (b *realBabbageBlock) SlotNumber() uint64 {
	return b.slot
}

func (b *realBabbageBlock) Hash() lcommon.Blake2b256 {
	return b.header.Hash()
}

func (b *realBabbageBlock) PrevHash() lcommon.Blake2b256 {
	return b.header.Body.PrevHash
}

func (b *realBabbageBlock) BlockNumber() uint64 {
	return b.header.Body.BlockNumber
}

func (b *realBabbageBlock) IssuerVkey() lcommon.IssuerVkey {
	return b.header.Body.IssuerVkey
}

func (b *realBabbageBlock) BlockBodySize() uint64 {
	return b.header.Body.BlockBodySize
}

func (b *realBabbageBlock) Cbor() []byte {
	return nil
}

func (b *realBabbageBlock) BlockBodyHash() lcommon.Blake2b256 {
	return b.header.Body.BlockBodyHash
}

func (b *realBabbageBlock) Header() lcommon.BlockHeader {
	return b.header
}

func (b *realBabbageBlock) Type() int {
	return int(babbage.BlockTypeBabbage)
}

func (b *realBabbageBlock) Transactions() []lcommon.Transaction {
	return nil
}

func (b *realBabbageBlock) Utxorpc() (*utxorpc_cardano.Block, error) {
	return nil, nil
}

// --- epochForSlot tests ---

// TestEpochForSlot_EmptyCache verifies that epochForSlot returns an error
// when the epoch cache is empty.
func TestEpochForSlot_EmptyCache(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: nil,
	}
	ls.publishSnapshotsLocked()
	_, err := ls.epochForSlot(100)
	assert.Error(t, err, "should fail with empty epoch cache")
	assert.Contains(t, err.Error(), "epoch cache is empty")
}

// TestEpochForSlot_SlotInFirstEpoch verifies that epochForSlot returns
// the correct epoch when the slot falls within the first epoch.
func TestEpochForSlot_SlotInFirstEpoch(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 432000,
				Nonce:         []byte{0x01, 0x02},
			},
		},
	}
	ls.publishSnapshotsLocked()
	ep, err := ls.epochForSlot(1000)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), ep.EpochId)
	assert.Equal(t, []byte{0x01, 0x02}, ep.Nonce)
}

// TestEpochForSlot_SlotInSecondEpoch verifies that epochForSlot returns
// the correct epoch when the slot falls in the second epoch, ensuring
// epoch-aware lookup works across epoch boundaries.
func TestEpochForSlot_SlotInSecondEpoch(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 432000,
				Nonce:         []byte{0x01},
			},
			{
				EpochId:       1,
				StartSlot:     432000,
				LengthInSlots: 432000,
				Nonce:         []byte{0x02},
			},
		},
	}
	ls.publishSnapshotsLocked()
	// Slot at the very start of epoch 1
	ep, err := ls.epochForSlot(432000)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), ep.EpochId)
	assert.Equal(t, []byte{0x02}, ep.Nonce)

	// Slot in the middle of epoch 1
	ep, err = ls.epochForSlot(500000)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), ep.EpochId)
}

// TestEpochForSlot_SlotBeyondKnownEpochs verifies that epochForSlot
// returns an error when the slot is beyond all known epochs. This is
// critical for the security fix: blocks from unknown future epochs
// must be rejected rather than silently skipped.
func TestEpochForSlot_SlotBeyondKnownEpochs(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 432000,
				Nonce:         []byte{0x01},
			},
		},
	}
	ls.publishSnapshotsLocked()
	_, err := ls.epochForSlot(432001)
	assert.Error(t, err, "should fail for slot beyond known epochs")
	assert.Contains(t, err.Error(), "not covered by any known epoch")
}

// TestEpochForSlot_SlotAtEpochBoundary verifies correct behavior at
// the exact boundary between two epochs. Slot N (last slot of epoch 0)
// should belong to epoch 0, and slot N+1 (first slot of epoch 1)
// should belong to epoch 1.
func TestEpochForSlot_SlotAtEpochBoundary(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 1000,
				Nonce:         []byte{0xAA},
			},
			{
				EpochId:       1,
				StartSlot:     1000,
				LengthInSlots: 1000,
				Nonce:         []byte{0xBB},
			},
		},
	}
	ls.publishSnapshotsLocked()
	// Last slot of epoch 0
	ep, err := ls.epochForSlot(999)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), ep.EpochId)
	assert.Equal(t, []byte{0xAA}, ep.Nonce)

	// First slot of epoch 1
	ep, err = ls.epochForSlot(1000)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), ep.EpochId)
	assert.Equal(t, []byte{0xBB}, ep.Nonce)
}

// TestEpochForSlot_SkipsZeroLengthEpochs verifies that epochs with
// LengthInSlots == 0 are skipped during lookup.
func TestEpochForSlot_SkipsZeroLengthEpochs(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 0, // zero-length, should be skipped
				Nonce:         []byte{0x01},
			},
			{
				EpochId:       1,
				StartSlot:     0,
				LengthInSlots: 1000,
				Nonce:         []byte{0x02},
			},
		},
	}
	ls.publishSnapshotsLocked()
	ep, err := ls.epochForSlot(500)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), ep.EpochId)
}

// --- verifyBlockHeaderCrypto tests ---

const testMaxKESEvolutions = 62

// newTestShelleyGenesisCfg creates a CardanoNodeConfig with Shelley genesis
// loaded for use in verifyBlockHeaderCrypto tests.
func newTestShelleyGenesisCfg(t testing.TB) *cardano.CardanoNodeConfig {
	t.Helper()
	return newTestShelleyGenesisCfgWithSecurityParam(t, 432)
}

// newTestShelleyGenesisCfgWithSecurityParam matches newTestShelleyGenesisCfg
// with the Byron and Shelley security parameter set to k.
func newTestShelleyGenesisCfgWithSecurityParam(
	t testing.TB,
	k int,
) *cardano.CardanoNodeConfig {
	t.Helper()
	shelleyGenesisJSON := completeTestShelleyGenesisJSON(t, map[string]any{
		"activeSlotsCoeff":  0.05,
		"securityParam":     k,
		"slotLength":        1,
		"epochLength":       432000,
		"slotsPerKESPeriod": 129600,
		"maxKESEvolutions":  testMaxKESEvolutions,
		"systemStart":       "2022-10-25T00:00:00Z",
	}, nil)
	cfg := &cardano.CardanoNodeConfig{}
	byronGenesisJSON := fmt.Sprintf(`{
		"blockVersionData": { "slotDuration": "20000" },
		"protocolConsts": { "k": %d }
	}`, k)
	err := loadByronGenesisForTest(t, cfg,
		strings.NewReader(byronGenesisJSON),
	)
	require.NoError(t, err)
	err = completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(
		strings.NewReader(shelleyGenesisJSON),
	)
	require.NoError(t, err)
	return cfg
}

// TestVerifyBlockHeaderCrypto_ByronValidated verifies that the
// LedgerState-level method applies the Byron PBFT path before skipping the
// Praos-only epoch and nonce lookups.
func TestVerifyBlockHeaderCrypto_ByronValidated(t *testing.T) {
	t.Parallel()

	stored := loadRealByronMainBlock(t)
	block, err := stored.Decode()
	require.NoError(t, err)
	ls := &LedgerState{
		config: LedgerStateConfig{
			CardanoNodeConfig: newByronPBFTTestNodeConfig(t, block, 10),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	ls.slotClock = NewSlotClock(
		newMockSlotTimeProvider(time.Unix(0, 0), time.Second, 100),
		DefaultSlotClockConfig(),
	)
	err = ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		block,
		true,
		false,
	)
	assert.NoError(t, err, "valid Byron PBFT headers should pass")
}

func TestVerifyBlockHeaderOnlyCryptoRejectsTamperedByronSignature(
	t *testing.T,
) {
	t.Parallel()

	stored := loadRealByronMainBlock(t)
	block, err := stored.Decode()
	require.NoError(t, err)
	header, ok := block.Header().(*byron.ByronMainBlockHeader)
	require.True(t, ok)
	require.Len(t, header.ConsensusData.BlockSig, 2)
	proxySignature, ok := header.ConsensusData.BlockSig[1].([]any)
	require.True(t, ok)
	require.Len(t, proxySignature, 2)
	signature, ok := proxySignature[1].([]byte)
	require.True(t, ok)
	require.NotEmpty(t, signature)
	signature[0] ^= 0xff

	ls := &LedgerState{
		config: LedgerStateConfig{
			CardanoNodeConfig: newByronPBFTTestNodeConfig(t, block, 10),
		},
	}
	ls.slotClock = NewSlotClock(
		newMockSlotTimeProvider(time.Unix(0, 0), time.Second, 100),
		DefaultSlotClockConfig(),
	)
	err = checkStatelessHeader(t.Context(), ls, header)
	require.ErrorContains(t, err, "byron PBFT header verification failed")
	require.ErrorContains(t, err, "signature")
}

// TestVerifyBlockHeaderCrypto_RejectsBlockOutsideKnownEpochs verifies that
// a block whose slot is beyond all known epochs is REJECTED rather than
// silently skipped. This is the core of the LDG-08 security fix.
func TestVerifyBlockHeaderCrypto_RejectsBlockOutsideKnownEpochs(
	t *testing.T,
) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				SlotLength:    1_000,
				LengthInSlots: 1000,
				Nonce:         []byte{0x01, 0x02, 0x03},
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(t),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	ls.publishSnapshotsLocked()
	// Block at slot 2000, which is beyond epoch 0 (ends at slot 1000)
	block := &mockBabbageBlock{slot: 2000}
	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		block,
		true,
		false,
	)
	assert.Error(
		t,
		err,
		"block outside known epochs must be rejected, not skipped",
	)
	assert.Contains(t, err.Error(), "past era horizon")
}

func TestHeaderVerificationEpochRejectsPastForecastBeforeCacheAdvance(
	t *testing.T,
) {
	t.Parallel()

	const horizonSlot = uint64(532_000)
	ls := &LedgerState{
		currentEra: eras.ConwayEraDesc,
		currentTip: ochainsync.Tip{
			Point: ocommon.NewPoint(200_000, []byte("tip")),
		},
		epochCache: []models.Epoch{
			{
				EpochId:       500,
				StartSlot:     100_000,
				SlotLength:    1_000,
				LengthInSlots: 432_000,
				EraId:         eras.ConwayEraDesc.Id,
				Nonce:         []byte{0x01},
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestEraHistoryCfg(t),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	ls.publishSnapshotsLocked()

	epoch, err := ls.headerVerificationEpoch(
		context.Background(),
		horizonSlot-1,
		true,
	)
	require.NoError(t, err)
	assert.Equal(t, uint64(500), epoch.EpochId)

	_, err = ls.headerVerificationEpoch(context.Background(), horizonSlot, true)
	require.Error(t, err)
	assert.ErrorIs(t, err, hardfork.ErrPastHorizon)
	pastHorizon := createTestBlockWithNonceAtSlots(
		t,
		[32]byte{92},
		bytes.Repeat([]byte{0x01}, lcommon.Blake2b256Size),
		horizonSlot,
		horizonSlot+100,
		make([]byte, lcommon.Blake2b256Size),
		tamperNone,
	)
	err = ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		pastHorizon.block.Header(),
	)
	require.ErrorIs(t, err, ErrHeaderBeyondForecastHorizon)
	assert.Len(t, ls.loadConsensusSnapshot().epochCache, 1,
		"past-horizon rejection must happen before forecast cache mutation")
}

func TestValidateBlockHeaderCryptoDoesNotAdvanceEpochCache(t *testing.T) {
	t.Parallel()

	const futureSlot = uint64(1001)
	ls := &LedgerState{
		currentEra: eras.ConwayEraDesc,
		currentTip: ochainsync.Tip{Point: ocommon.NewPoint(500, []byte("tip"))},
		epochCache: []models.Epoch{{
			EpochId:       500,
			StartSlot:     0,
			SlotLength:    1_000,
			LengthInSlots: 1_000,
			EraId:         eras.ConwayEraDesc.Id,
			Nonce:         []byte{0x01},
		}},
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestEraHistoryCfg(t),
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	ls.publishSnapshotsLocked()

	err := ls.ValidateBlockHeaderCrypto(&mockBabbageBlock{slot: futureSlot})
	require.Error(t, err)
	assert.Len(t, ls.loadConsensusSnapshot().epochCache, 1,
		"header-only validation must not advance the shared epoch cache")
}

// Cached epoch resolution bypasses forecasting, but must not bypass the
// nonce-availability contract shared by crypto and state verification callers.
func TestHeaderVerificationEpoch_CachedNonceWithoutForecastConfig(
	t *testing.T,
) {
	t.Parallel()

	for _, allowAdvance := range []bool{false, true} {
		for _, tc := range []struct {
			name  string
			nonce []byte
		}{
			{name: "missing nonce"},
			{name: "available nonce", nonce: bytes.Repeat([]byte{1}, 32)},
		} {
			t.Run(
				tc.name+fmt.Sprint("/advance=", allowAdvance),
				func(t *testing.T) {
					t.Parallel()

					ls := &LedgerState{
						epochCache: []models.Epoch{{
							EpochId: 5, StartSlot: 500, LengthInSlots: 100,
							EraId: eras.BabbageEraDesc.Id, Nonce: tc.nonce,
						}},
					}
					ls.publishSnapshotsLocked()
					epoch, err := ls.headerVerificationEpoch(
						context.Background(),
						550,
						allowAdvance,
					)
					if len(tc.nonce) == 0 {
						require.ErrorIs(
							t,
							err,
							errEpochNonceUnavailable,
							"cached lookup must retain the nonce-availability contract",
						)
						return
					}
					require.NoError(
						t,
						err,
						"known epochs do not need forecast configuration",
					)
					assert.Equal(t, uint64(5), epoch.EpochId)
					assert.Equal(t, tc.nonce, epoch.Nonce)
				},
			)
		}
	}
}

// TestVerifyBlockHeaderCrypto_RejectsBlockWithNoNonce verifies that a block
// in an epoch that has no nonce (e.g., epoch rollover not yet processed)
// is rejected.
func TestVerifyBlockHeaderCrypto_RejectsBlockWithNoNonce(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 1000,
				Nonce:         nil, // no nonce
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(t),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	ls.publishSnapshotsLocked()
	block := &mockBabbageBlock{slot: 500}
	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		block,
		true,
		false,
	)
	require.ErrorIs(t, err, errEpochNonceUnavailable,
		"missing nonce must be classified before downstream crypto checks")
}

// TestVerifyBlockHeaderCrypto_EpochBoundaryUsesCorrectNonce verifies that
// when blocks span an epoch boundary, each block is verified against
// the nonce of its own epoch, not the "current" epoch. This is the
// epoch-aware lookup that prevents the LDG-08 bypass.
//
// The test also exercises the full pipeline including leader-eligibility:
// epoch 0 blocks query the genesis snapshot (epoch 0, "mark"), so the
// database is seeded with the pool's stake before calling verifyBlockHeaderCrypto.
func TestVerifyBlockHeaderCrypto_EpochBoundaryUsesCorrectNonce(
	t *testing.T,
) {
	t.Parallel()

	// createTestBlock uses f=0.99 to find eligible slots; use the same
	// coefficient in the Shelley genesis so the eligibility check matches.
	tb := createTestBlock(t, [32]byte{10}, 0, tamperNone)

	epoch0Nonce := tb.epochNonce // nonceSeed=0 → epoch0Nonce
	epoch1Nonce := make([]byte, 32)
	for i := range epoch1Nonce {
		epoch1Nonce[i] = byte(i + 1) //nolint:gosec
	}

	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: "",
	})
	require.NoError(t, err)
	// The set is open before the fixture seeds it, so the seeds are
	// LedgerDB state rather than rows of an earlier release's store.
	OpenLiveSetForTest(t, db)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	// Seed genesis snapshot (epoch 0, "mark") for the pool so leader
	// eligibility succeeds for blocks in epoch 0.
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 0, poolKeyHash[:], 1_000_000_000)

	// Register the pool with the block's actual VRF key hash so the
	// registered-VRF-key binding check accepts the block. Without this the
	// block is rejected before the nonce-selection logic under test runs.
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	seedPoolRegistration(
		t,
		db,
		poolKeyHash[:],
		lcommon.Blake2b256Hash(vrfKey).Bytes(),
	)

	ls := &LedgerState{
		db: db,
		currentEpoch: models.Epoch{
			EpochId:       1,
			StartSlot:     1000,
			LengthInSlots: 1000,
			Nonce:         epoch1Nonce,
		},
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 1000,
				Nonce:         epoch0Nonce,
			},
			{
				EpochId:       1,
				StartSlot:     1000,
				LengthInSlots: 1000,
				Nonce:         epoch1Nonce,
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: newHighFreqShelleyGenesisCfg(t),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	// The test block's slot is in [1, 200]. Ensure epoch 0 covers it.
	require.Less(
		t,
		tb.block.slot,
		uint64(1000),
		"test block slot must be in epoch 0",
	)

	// Verify: the epoch-aware lookup should find epoch 0 for this block
	// and use epoch0Nonce (which matches the block's VRF proof).
	err = ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	assert.NoError(
		t,
		err,
		"block in epoch 0 should verify with epoch 0 nonce "+
			"even when currentEpoch is epoch 1",
	)
}

func TestVerifyBlockHeaderOnlyCryptoSkipsStatefulPoolChecks(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{43}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)

	err := checkStatelessHeader(t.Context(), ls, tb.block.Header())
	require.NoError(t, err)

	err = ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, models.ErrPoolNotFound)
}

func TestVerifyBlockHeaderCryptoBeforeApplyDefersMissingPoolState(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{44}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.currentTip.Point.Slot = tb.block.SlotNumber() - 1
	ls.publishSnapshotsLocked()

	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(), tb.block, true, true,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, errHeaderVerificationDeferred)
	assert.True(t, IsHeaderVerificationDeferred(err))

	err = ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, models.ErrPoolNotFound)
}

func TestVerifyBlockHeaderCryptoBeforeApplyRejectsPoolAbsentFromPopulatedSnapshot(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{47}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.currentTip.Point.Slot = tb.block.SlotNumber() - 1
	ls.publishSnapshotsLocked()
	// The electing mark snapshot exists and holds another pool only.
	otherPool := bytes.Repeat([]byte{0xAB}, 28)
	seedPoolStakeSnapshot(t, db, 4, otherPool, 1_000_000_000)
	// The block's pool is registered, so only the snapshot check can reject.
	seedBlockPoolRegistration(t, db, tb.block)

	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(), tb.block, true, true,
	)
	require.Error(t, err)
	assert.NotErrorIs(t, err, errHeaderVerificationDeferred)
	assert.False(t, IsHeaderVerificationDeferred(err))
	assert.NotErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
	assert.ErrorContains(
		t,
		err,
		"has no stake in epoch 4 snapshot (pool is absent from the epoch distribution)",
	)
}

func TestVerifyBlockHeaderStateImportedActivePoolAbsenceAheadOfApply(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		populated bool
	}{
		{name: "populated distribution rejects", populated: true},
		{name: "empty distribution defers", populated: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tb := createTestBlock(t, [32]byte{48}, 0, tamperNone)
			ls, db := newImportedActiveLedger(t, tb)
			ls.currentTip.Point.Slot = tb.block.SlotNumber() - 1
			ls.publishSnapshotsLocked()
			if tc.populated {
				seedPoolStakeSnapshotOfType(
					t,
					db,
					5,
					models.PoolStakeSnapshotTypeActive,
					bytes.Repeat([]byte{0xAB}, 28),
					1_000_000_000,
					1_000_000_000,
				)
			}

			err := ls.verifyBlockHeaderStateWithCache(
				t.Context(), tb.block, 5, ls.epochCacheSnapshot(), true,
			)
			require.Error(t, err)
			assert.ErrorIs(t, err, models.ErrPoolNotFound)
			assert.Equal(
				t,
				!tc.populated,
				IsHeaderVerificationDeferred(err),
			)
		})
	}
}

func TestVerifyBlockHeaderCryptoBeforeApplyDefersEmptyMarkSnapshot(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{45}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.currentTip.Point.Slot = tb.block.SlotNumber() - 1
	ls.publishSnapshotsLocked()
	seedBlockPoolRegistration(t, db, tb.block)

	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(), tb.block, true, true,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, errHeaderVerificationDeferred)
	assert.Contains(t, err.Error(), "leader stake snapshot state")

	err = ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	require.Error(t, err)
	assert.NotErrorIs(t, err, errHeaderVerificationDeferred)
	assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
}

func TestVerifyDeferredBlockHeaderStateRunsStrictlyAtApply(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{46}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())

	ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	err := ls.verifyDeferredBlockHeaderState(
		context.Background(),
		nil,
		point,
		tb.block,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, models.ErrPoolNotFound)
	assert.False(t, ls.consumeDeferredHeaderValidation(point))

	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)

	ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	err = ls.verifyDeferredBlockHeaderState(
		context.Background(),
		nil,
		point,
		tb.block,
	)
	require.NoError(t, err)
	assert.False(t, ls.consumeDeferredHeaderValidation(point))
}

func TestVerifyDeferredBlockHeaderStateSurvivesRestartMarker(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{48}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)

	require.NoError(t, ls.persistDeferredHeaderValidation(point))

	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return ls.verifyDeferredBlockHeaderState(
			context.Background(),
			txn,
			point,
			tb.block,
		)
	}))

	require.False(t, deferredMarkerPersisted(t, ls, point))
}

// TestVerifyDeferredBlockHeaderStateRollbackKeepsMarker requires the blob
// marker to outlive an apply transaction that rolls back: the block is still
// unapplied, so the retry must find the marker and run the stateful check.
func TestVerifyDeferredBlockHeaderStateRollbackKeepsMarker(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{49}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)

	require.NoError(t, ls.persistDeferredHeaderValidation(point))

	txn := db.Transaction(context.Background(), true)
	require.NoError(
		t,
		ls.verifyDeferredBlockHeaderState(
			context.Background(),
			txn,
			point,
			tb.block,
		),
	)
	require.NoError(t, txn.Rollback())

	require.True(t, deferredMarkerPersisted(t, ls, point))
	required, _, err := ls.deferredHeaderValidationRequired(point)
	require.NoError(t, err)
	require.True(t, required, "rolled-back apply must leave the check pending")
}

// TestVerifyDeferredBlockHeaderStateRunsFullCryptoAtApply pins that a block
// carrying a deferred marker, in memory or persisted, gets its VRF, KES and
// operational-certificate signatures checked at apply, not only the stateful
// pool checks. Pool and stake state are seeded so the stateful half passes; a
// rejection can only come from the signature checks.
func TestVerifyDeferredBlockHeaderStateRunsFullCryptoAtApply(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		tamper    tamperOption
		persisted bool
	}{
		{"vrf in memory", tamperVRFProof, false},
		{"kes in memory", tamperKESSig, false},
		{"opcert in memory", tamperOpCertSig, false},
		{"vrf persisted", tamperVRFProof, true},
		{"kes persisted", tamperKESSig, true},
		{"opcert persisted", tamperOpCertSig, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tb := createTestBlock(t, [32]byte{61}, 0, tc.tamper)
			ls, db := newEligibilityTestLedger(t, tb.epochNonce)
			point := ocommon.NewPoint(
				tb.block.SlotNumber(),
				tb.block.Hash().Bytes(),
			)
			poolKeyHash := tb.block.IssuerVkey().Hash()
			seedBlockPoolRegistration(t, db, tb.block)
			seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
			if tc.persisted {
				require.NoError(
					t,
					ls.persistDeferredHeaderValidation(point),
				)
			} else {
				ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
			}

			err := ls.verifyDeferredBlockHeaderState(
				context.Background(),
				nil,
				point,
				tb.block,
			)
			require.Error(t, err)
			var hve *headerValidationError
			assert.ErrorAs(t, err, &hve)
		})
	}
}

func testConnectionId(localPort, remotePort int) ouroboros.ConnectionId {
	return ouroboros.ConnectionId{
		LocalAddr: &net.TCPAddr{
			IP: net.ParseIP("127.0.0.1"), Port: localPort,
		},
		RemoteAddr: &net.TCPAddr{
			IP: net.ParseIP("10.0.0.1"), Port: remotePort,
		},
	}
}

// TestVerifyDeferredBlockHeaderStateAttributesSourcePeer pins that a deferred
// header failing at apply names the connection that supplied the block, and
// that a marker without a recorded source names none.
func TestVerifyDeferredBlockHeaderStateAttributesSourcePeer(t *testing.T) {
	t.Parallel()

	source := testConnectionId(6001, 3001)
	for _, tc := range []struct {
		name string
		mark func(*LedgerState, ocommon.Point)
		want ouroboros.ConnectionId
	}{
		{"recorded source", func(ls *LedgerState, p ocommon.Point) {
			ls.markDeferredHeaderValidationFrom(p, source)
		}, source},
		{"no source", func(ls *LedgerState, p ocommon.Point) {
			ls.markDeferredHeaderValidationFrom(p, ouroboros.ConnectionId{})
		}, ouroboros.ConnectionId{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tb := createTestBlock(t, [32]byte{69}, 0, tamperNone)
			// No pool state is seeded, so the stateful check rejects the block.
			ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
			point := ocommon.NewPoint(
				tb.block.SlotNumber(),
				tb.block.Hash().Bytes(),
			)
			tc.mark(ls, point)

			err := ls.verifyDeferredBlockHeaderState(
				context.Background(),
				nil,
				point,
				tb.block,
			)
			var hve *headerValidationError
			require.ErrorAs(t, err, &hve)
			assert.Equal(t, tc.want, hve.Source)
		})
	}
}

// TestVerifyDeferredBlockHeaderStateFailsClosedWithoutEpoch pins that a marked
// block whose epoch data is still unavailable is rejected, never treated as
// verified.
func TestVerifyDeferredBlockHeaderStateFailsClosedWithoutEpoch(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{62}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
	ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})

	ls.epochCache = nil
	ls.publishSnapshotsLocked()

	err := ls.verifyDeferredBlockHeaderState(
		context.Background(),
		nil,
		point,
		tb.block,
	)
	require.Error(t, err)
	var hve *headerValidationError
	assert.ErrorAs(t, err, &hve)
}

// TestVerifyDeferredBlockHeaderState_GenesisOverlayRevalidatedAtApply is the
// apply-path regression for the d=1 / genesis-overlay defer. A header at a d=1
// overlay slot is deferred at header-verification time because the in-memory
// protocol parameters (and the active genesis delegation) can still describe
// the previous epoch while blockfetch verifies ahead of apply. The classifier
// verdict alone is not the safety property; what makes the defer safe is that
// the STATEFUL genesis- delegate check re-runs at apply with
// allowStateDefer=false. This drives a deferred genesis-overlay header through
// verifyDeferredBlockHeaderState (the apply path, state.go) and proves:
//
//   - a header from the WRONG issuer at a d=1 overlay slot is REJECTED at apply
//     (headerValidationError), so it cannot be adopted with the check skipped;
//   - a header from the correct genesis delegate is re-validated and accepted,
//     and its markers cleared; and
//   - the marker is the sole gate: with required==false (no marker) the apply
//     path returns nil WITHOUT running the check. That is exactly the silent-
//     adoption a lost pin would cause, which is why marker retention (Items 1 &
//     2 / eviction horizon) must be durable. It is NOT a validity verdict.
//
// Under d=1 with activeSlotsCoeff 0.99 every slot classifies as an ACTIVE
// overlay slot (position%1==0, single genesis key), so the genesis-delegate
// path -- not the Praos leader-eligibility path -- is authoritative here.
func TestVerifyDeferredBlockHeaderState_GenesisOverlayRevalidatedAtApply(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{90}, 0, tamperNone)
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)

	// REJECT: the deferred header's issuer is NOT the assigned genesis delegate.
	t.Run("wrong issuer rejected at apply", func(t *testing.T) {
		ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
		wrongDelegate := make([]byte, lcommon.Blake2b224Size)
		wrongDelegate[0] = 0xAB
		ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
			t,
			hex.EncodeToString(wrongDelegate),
			hex.EncodeToString(vrfHash.Bytes()),
		)
		ls.currentPParams = &shelley.ShelleyProtocolParameters{
			Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
		}
		ls.publishSnapshotsLocked()

		// No marker -> required == false -> the check is SKIPPED and nil is
		// returned. This is the lost-pin silent-adoption path, asserted here so
		// the gate is explicit; it is not a statement that the block is valid.
		require.NoError(
			t,
			ls.verifyDeferredBlockHeaderState(
				context.Background(),
				nil,
				point,
				tb.block,
			),
			"no marker: required==false, stateful check skipped (lost-pin bypass)",
		)

		// With the marker present the stateful genesis-delegate check runs at
		// apply and rejects the wrong issuer; the block cannot be adopted.
		require.NoError(t, ls.persistDeferredHeaderValidation(point))
		ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
		err := ls.verifyDeferredBlockHeaderState(
			context.Background(),
			nil,
			point,
			tb.block,
		)
		require.Error(t, err)
		var hve *headerValidationError
		require.ErrorAs(t, err, &hve)
		assert.Contains(
			t,
			err.Error(),
			"genesis overlay slot assigned to delegate",
		)
		// The persisted marker is NOT cleared on rejection: the header stays
		// outstanding (its rejection is terminal via the typed rewind), never
		// silently resolved.
		assert.True(
			t,
			deferredMarkerPersisted(t, ls, point),
			"rejected header's marker must not be cleared",
		)
	})

	// ACCEPT: the correct genesis delegate re-validates at apply and clears.
	t.Run("correct delegate revalidated and cleared", func(t *testing.T) {
		ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
		ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
			t,
			hex.EncodeToString(delegateHash.Bytes()),
			hex.EncodeToString(vrfHash.Bytes()),
		)
		ls.currentPParams = &shelley.ShelleyProtocolParameters{
			Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
		}
		ls.publishSnapshotsLocked()
		require.NoError(t, ls.persistDeferredHeaderValidation(point))
		ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})

		require.NoError(
			t,
			ls.verifyDeferredBlockHeaderState(
				context.Background(),
				nil,
				point,
				tb.block,
			),
			"correct genesis delegate must re-validate at apply",
		)
		// Resolved: in-memory entry consumed and the persisted marker cleared.
		assert.False(t, ls.consumeDeferredHeaderValidation(point))
		assert.False(
			t,
			deferredMarkerPersisted(t, ls, point),
			"resolved header's persisted marker must be cleared",
		)
	})
}

// TestVerifyBlockHeaderCrypto_RejectsEmptyEpochCache verifies that
// verification rejects blocks when the epoch cache is completely empty.
func TestVerifyBlockHeaderCrypto_RejectsEmptyEpochCache(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{
		epochCache: nil,
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(t),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	ls.publishSnapshotsLocked()
	block := &mockBabbageBlock{slot: 100}
	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		block,
		true,
		false,
	)
	assert.Error(t, err, "should reject with empty epoch cache")
	assert.Contains(t, err.Error(), "epoch cache is empty")
}

// TestVerifyBlockHeaderCrypto_WrongNonceFails verifies that a block
// verified against the wrong epoch's nonce fails cryptographic checks.
// This demonstrates the attack scenario: an attacker sends a block
// crafted for epoch 0's nonce, but it arrives during epoch 1. With the
// fix, the epoch-aware lookup correctly identifies the block's epoch
// and rejects the mismatched nonce.
func TestVerifyBlockHeaderCrypto_WrongNonceFails(t *testing.T) {
	t.Parallel()

	// Create a valid block with nonceSeed=0 (epoch 0 nonce)
	tb := createTestBlock(t, [32]byte{20}, 0, tamperNone)

	// Set up ledger state where only epoch 1 exists (epoch 0 is gone)
	// and epoch 1 has a DIFFERENT nonce
	wrongNonce := make([]byte, 32)
	for i := range wrongNonce {
		wrongNonce[i] = 0xFF
	}

	ls := &LedgerState{
		epochCache: []models.Epoch{
			{
				EpochId:       0,
				StartSlot:     0,
				LengthInSlots: 1000,
				// Different nonce than what the block was built with
				Nonce: wrongNonce,
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestShelleyGenesisCfg(t),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	ls.publishSnapshotsLocked()

	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	assert.Error(
		t,
		err,
		"block verified against wrong epoch nonce should fail",
	)
}

// --- verifyBlockLeaderEligibility tests ---

// newHighFreqShelleyGenesisCfg returns a CardanoNodeConfig with
// activeSlotsCoeff=0.99, matching the coefficient used in createTestBlock
// so that VRF outputs found eligible there are also eligible here.
func newHighFreqShelleyGenesisCfg(t testing.TB) *cardano.CardanoNodeConfig {
	t.Helper()
	shelleyGenesisJSON := completeTestShelleyGenesisJSON(t, map[string]any{
		"activeSlotsCoeff":  0.99,
		"securityParam":     432,
		"slotLength":        1,
		"epochLength":       432000,
		"slotsPerKESPeriod": 129600,
		"maxKESEvolutions":  testMaxKESEvolutions,
		"systemStart":       "2022-10-25T00:00:00Z",
	}, nil)
	cfg := &cardano.CardanoNodeConfig{}
	byronGenesisJSON := `{"blockVersionData":{"slotDuration":"20000"},"protocolConsts":{"k":432}}`
	err := loadByronGenesisForTest(t, cfg, strings.NewReader(byronGenesisJSON))
	require.NoError(t, err)
	err = completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(
		strings.NewReader(shelleyGenesisJSON),
	)
	require.NoError(t, err)
	return cfg
}

func newGenesisDelegateShelleyGenesisCfg(
	t testing.TB,
	delegateHashHex string,
	vrfHashHex string,
) *cardano.CardanoNodeConfig {
	t.Helper()
	return newGenesisDelegateShelleyGenesisCfgWithActiveSlots(
		t,
		delegateHashHex,
		vrfHashHex,
		"0.99",
	)
}

func newGenesisDelegateShelleyGenesisCfgWithActiveSlots(
	t testing.TB,
	delegateHashHex string,
	vrfHashHex string,
	activeSlotsCoeff string,
) *cardano.CardanoNodeConfig {
	t.Helper()
	shelleyGenesisJSON := completeTestShelleyGenesisJSON(t, map[string]any{
		"activeSlotsCoeff":  json.RawMessage(activeSlotsCoeff),
		"securityParam":     432,
		"slotLength":        1,
		"epochLength":       432000,
		"slotsPerKESPeriod": 129600,
		"maxKESEvolutions":  testMaxKESEvolutions,
		"systemStart":       "2022-10-25T00:00:00Z",
		"genDelegs": map[string]any{
			strings.Repeat("11", 28): map[string]string{
				"delegate": delegateHashHex,
				"vrf":      vrfHashHex,
			},
		},
	}, map[string]any{"decentralisationParam": 1})
	cfg := &cardano.CardanoNodeConfig{}
	byronGenesisJSON := `{"blockVersionData":{"slotDuration":"20000"},"protocolConsts":{"k":432}}`
	err := loadByronGenesisForTest(t, cfg, strings.NewReader(byronGenesisJSON))
	require.NoError(t, err)
	err = completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(
		strings.NewReader(shelleyGenesisJSON),
	)
	require.NoError(t, err)
	return cfg
}

func seedGenesisDelegation(
	t testing.TB,
	db *database.Database,
	row models.GenesisDelegation,
) {
	t.Helper()
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	_, err = raw.Exec(`
INSERT INTO genesis_delegation (
    genesis_hash, genesis_delegate_hash, vrf_key_hash,
    added_slot, block_index, cert_index, certificate_id
) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		row.GenesisHash,
		row.GenesisDelegateHash,
		row.VrfKeyHash,
		row.AddedSlot,
		row.BlockIndex,
		row.CertIndex,
		row.CertificateID,
	)
	require.NoError(t, err)
}

// newEligibilityTestLedger builds a LedgerState backed by in-memory SQLite,
// with an epoch cache that places any slot in [0, 1_000_000) at epoch 5
// (so snapshotEpoch = 3). The Shelley genesis uses activeSlotsCoeff=0.99
// to match createTestBlock's VRF eligibility threshold.
//
// currentEra matches the cache's EraId. Leaving it at the zero value made it
// Byron, which has no Praos leader election at all, so era-keyed code read
// under this fixture (calculateStabilityWindow, for one) took the Byron branch
// while the cache and the genesis it was configured from said Shelley.
func newEligibilityTestLedger(
	t *testing.T,
	epochNonce []byte,
) (*LedgerState, *database.Database) {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	return newEligibilityTestLedgerOnDB(t, epochNonce, db), db
}

// newEligibilityTestLedgerOnDB is newEligibilityTestLedger over a caller-built
// database, closing it when the test ends.
func newEligibilityTestLedgerOnDB(
	t *testing.T,
	epochNonce []byte,
	db *database.Database,
) *LedgerState {
	t.Helper()
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	ls := &LedgerState{
		db: db,
		epochCache: []models.Epoch{
			{
				EpochId:       5,
				StartSlot:     0,
				SlotLength:    1000,
				LengthInSlots: 1_000_000,
				EraId:         eras.ShelleyEraDesc.Id,
				Nonce:         epochNonce,
			},
		},
		currentEra: eras.ShelleyEraDesc,
		config: LedgerStateConfig{
			CardanoNodeConfig: newHighFreqShelleyGenesisCfg(t),
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	return ls
}

// sizeLimitLedger returns a ledger whose current protocol parameters carry the
// given block size limits, with pool state seeded so every other header check
// passes.
func sizeLimitLedger(
	t *testing.T,
	tb *testBlockResult,
	maxBodySize uint,
	maxHeaderSize uint,
) *LedgerState {
	t.Helper()
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
	ls.currentPParams = &babbage.BabbageProtocolParameters{
		MaxBlockBodySize:   maxBodySize,
		MaxBlockHeaderSize: maxHeaderSize,
	}
	ls.publishSnapshotsLocked()
	return ls
}

func TestVerifyBlockHeaderStateEnforcesBlockSizeLimits(t *testing.T) {
	t.Parallel()

	const headerSize = 600
	for _, tc := range []struct {
		name          string
		maxBodySize   uint
		maxHeaderSize uint
		wantErr       string
	}{
		{"both at limit", 1024, headerSize, ""},
		{"body over limit", 1023, headerSize, "maxBlockBodySize"},
		{"header over limit", 1024, headerSize - 1, "maxBlockHeaderSize"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tb := createTestBlock(t, [32]byte{63}, 0, tamperNone)
			tb.block.header.SetCbor(make([]byte, headerSize))
			ls := sizeLimitLedger(t, tb, tc.maxBodySize, tc.maxHeaderSize)

			err := ls.verifyBlockHeaderStateWithCache(
				t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
			)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestVerifyBlockHeaderStateDefersSizeLimitAcrossEpoch pins that a limit read
// from the applied ledger is not used to reject a header from a later epoch,
// whose protocol parameters may differ once the boundary is applied.
func TestVerifyBlockHeaderStateDefersSizeLimitAcrossEpoch(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{64}, 0, tamperNone)
	ls := sizeLimitLedger(t, tb, 1023, 1000)
	ls.epochCache = append([]models.Epoch{{
		EpochId:       4,
		StartSlot:     0,
		SlotLength:    1000,
		LengthInSlots: 1,
		EraId:         eras.ShelleyEraDesc.Id,
		Nonce:         tb.epochNonce,
	}}, ls.epochCache...)
	ls.epochCache[1].StartSlot = 1
	ls.epochCache[1].LengthInSlots = 999_999
	ls.currentTip.Point.Slot = 0
	ls.publishSnapshotsLocked()

	err := ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), true,
	)
	require.Error(t, err)
	assert.True(t, IsHeaderVerificationDeferred(err))

	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "maxBlockBodySize")
}

// stakeSnapshotCountingStore counts GetPoolStakeSnapshot reads.
type stakeSnapshotCountingStore struct {
	ledgerdb.LedgerDB
	reads atomic.Int64
}

func (s *stakeSnapshotCountingStore) GetPoolStakeSnapshot(
	epoch uint64,
	snapshotType string,
	poolKeyHash []byte,
	txn ledgerdb.Txn,
) (*models.PoolStakeSnapshot, error) {
	s.reads.Add(1)
	return s.LedgerDB.GetPoolStakeSnapshot(
		epoch, snapshotType, poolKeyHash, txn,
	)
}

type deferredFloorWriteGateStore struct {
	ledgerdb.LedgerDB
	firstFloorWrite  chan string
	secondFloorWrite chan string
	releaseFirst     <-chan struct{}
	mu               sync.Mutex
	floorWrites      int
}

func (s *deferredFloorWriteGateStore) SetDeferredHeaderFloor(
	slot uint64,
) error {
	value := strconv.FormatUint(slot, 10)
	s.mu.Lock()
	write := s.floorWrites
	s.floorWrites++
	s.mu.Unlock()
	switch write {
	case 0:
		s.firstFloorWrite <- value
		<-s.releaseFirst
	case 1:
		s.secondFloorWrite <- value
	}
	return s.LedgerDB.SetDeferredHeaderFloor(slot)
}

type malformedVrfKeyHashStore struct {
	ledgerdb.LedgerDB
	malformedCurrentPool  bool
	malformedRegistration bool
}

func (s *malformedVrfKeyHashStore) GetPoolVrfState(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	txn ledgerdb.Txn,
) (*models.Pool, error) {
	pool, err := s.LedgerDB.GetPoolVrfState(ctx, pkh, txn)
	if err != nil || pool == nil || !s.malformedCurrentPool {
		return pool, err
	}
	pool.Registration[0].VrfKeyHash = []byte{0x01}
	return pool, nil
}

func (s *malformedVrfKeyHashStore) GetPoolRegistrationsEffectiveForEpoch(
	poolKeyHashes []lcommon.PoolKeyHash,
	epochStartSlot uint64,
	endedEpoch uint64,
	snapshotSlot uint64,
	txn ledgerdb.Txn,
) ([]models.PoolRegistration, error) {
	regs, err := s.LedgerDB.GetPoolRegistrationsEffectiveForEpoch(
		poolKeyHashes, epochStartSlot, endedEpoch, snapshotSlot, txn,
	)
	if err != nil || len(regs) == 0 || !s.malformedRegistration {
		return regs, err
	}
	regs[0].VrfKeyHash = []byte{0x01}
	return regs, nil
}

// TestVerifyBlockHeaderStateReadsElectingSnapshotOnce pins that one header's
// state verification resolves the producing pool's electing stake snapshot a
// single time, although both the VRF-key cutoff and the leader-eligibility
// stake are derived from it.
func TestVerifyBlockHeaderStateReadsElectingSnapshotOnce(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{68}, 0, tamperNone)
	counter := &stakeSnapshotCountingStore{}
	db, err := dbtest.NewDatabase(
		t, &database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	ls := newEligibilityTestLedgerOnDB(t, tb.epochNonce, db)
	counter.LedgerDB = ls.ledgerDB()
	ls.ldb = counter
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)

	require.NoError(t, ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	))
	assert.Equal(t, int64(1), counter.reads.Load())
}

// failingStateStore fails one ledger-state read with a storage error.
type failingStateStore struct {
	ledgerdb.LedgerDB
	fail string
}

var errInjectedStorage = errors.New("injected storage failure")

func (s *failingStateStore) GetPoolStakeSnapshot(
	epoch uint64,
	snapshotType string,
	poolKeyHash []byte,
	txn ledgerdb.Txn,
) (*models.PoolStakeSnapshot, error) {
	if s.fail == "GetPoolStakeSnapshot" {
		return nil, errInjectedStorage
	}
	return s.LedgerDB.GetPoolStakeSnapshot(
		epoch, snapshotType, poolKeyHash, txn,
	)
}

func (s *failingStateStore) GetTotalActiveStake(
	epoch uint64,
	snapshotType string,
	txn ledgerdb.Txn,
) (uint64, error) {
	if s.fail == "GetTotalActiveStake" {
		return 0, errInjectedStorage
	}
	return s.LedgerDB.GetTotalActiveStake(epoch, snapshotType, txn)
}

func (s *failingStateStore) GetPoolVrfState(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	txn ledgerdb.Txn,
) (*models.Pool, error) {
	if s.fail == "GetPoolVrfState" {
		return nil, errInjectedStorage
	}
	return s.LedgerDB.GetPoolVrfState(ctx, pkh, txn)
}

// TestHeaderStateStorageFailureDoesNotBlamePeer pins that a storage read
// failing during header state verification is classified as local state, so
// apply-time recovery does not penalize the peer that supplied the block.
func TestHeaderStateStorageFailureDoesNotBlamePeer(t *testing.T) {
	t.Parallel()

	for _, method := range []string{
		"GetPoolStakeSnapshot",
		"GetTotalActiveStake",
		"GetPoolVrfState",
	} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			tb := createTestBlock(t, [32]byte{69}, 0, tamperNone)
			store := &failingStateStore{}
			db, err := dbtest.NewDatabase(
				t, &database.Config{DataDir: t.TempDir()},
			)
			require.NoError(t, err)
			ls := newEligibilityTestLedgerOnDB(t, tb.epochNonce, db)
			store.LedgerDB = ls.ledgerDB()
			ls.ldb = store
			poolKeyHash := tb.block.IssuerVkey().Hash()
			seedBlockPoolRegistration(t, db, tb.block)
			seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
			require.NoError(t, ls.verifyBlockHeaderStateWithCache(
				t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
			))

			store.fail = method
			err = ls.verifyBlockHeaderStateWithCache(
				t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
			)
			require.ErrorIs(t, err, errInjectedStorage)
			assert.False(t, headerFailureBlamesPeer(err))
		})
	}
}

func TestMalformedVrfKeyMetadataDoesNotBlamePeer(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name             string
		registrationSlot uint64
	}{
		{name: "snapshot cutoff", registrationSlot: 900},
		{name: "snapshot capture", registrationSlot: 1_200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store := &malformedVrfKeyHashStore{malformedRegistration: true}
			db, err := dbtest.NewDatabase(
				t, &database.Config{DataDir: t.TempDir()},
			)
			require.NoError(t, err)
			tb := createTestBlock(t, [32]byte{69}, 0, tamperNone)
			ls := newEligibilityTestLedgerOnDB(t, tb.epochNonce, db)
			store.LedgerDB = ls.ledgerDB()
			ls.ldb = store
			epochCache := []models.Epoch{{
				EpochId:       5,
				StartSlot:     1_000,
				LengthInSlots: 1_000,
				SlotLength:    1,
				EraId:         eras.ShelleyEraDesc.Id,
			}}
			ls.epochCache = epochCache
			ls.publishSnapshotsLocked()
			poolKeyHash := lcommon.PoolKeyHash(tb.block.IssuerVkey().Hash())
			seedPoolRegistrationAtSlot(
				t, db, poolKeyHash[:], bytes.Repeat([]byte{0x22}, 32),
				tc.registrationSlot,
			)
			snapshot := electingSnapshot{
				epoch:      5,
				kind:       models.PoolStakeSnapshotTypeMark,
				epochCache: epochCache,
				row: &models.PoolStakeSnapshot{
					CapturedSlot: 1_500,
				},
			}

			_, _, err = ls.electingVrfKeyHashFromSnapshotWithContext(
				context.Background(),
				poolKeyHash,
				epochCache,
				snapshot,
			)
			require.ErrorIs(t, err, errHeaderStateLookupFailed)
			require.NotErrorIs(t, err, errVrfKeyRegistrationHistoryUnavailable)
			assert.False(t, headerFailureBlamesPeer(err))
		})
	}
}

func TestMalformedCurrentPoolVrfKeyDoesNotBlamePeer(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		snapshot bool
	}{
		{name: "no snapshot"},
		{name: "Mithril bootstrap snapshot", snapshot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := &malformedVrfKeyHashStore{malformedCurrentPool: true}
			db, err := dbtest.NewDatabase(
				t, &database.Config{DataDir: t.TempDir()},
			)
			require.NoError(t, err)
			tb := createTestBlock(t, [32]byte{71}, 0, tamperNone)
			ls := newEligibilityTestLedgerOnDB(t, tb.epochNonce, db)
			store.LedgerDB = ls.ledgerDB()
			ls.ldb = store
			poolKeyHash := lcommon.PoolKeyHash(tb.block.IssuerVkey().Hash())
			seedBlockPoolRegistration(t, db, tb.block)

			var snap electingSnapshot
			var epochCache []models.Epoch
			if tc.snapshot {
				epochCache = []models.Epoch{{
					EpochId:       5,
					StartSlot:     1_000,
					LengthInSlots: 1_000,
					EraId:         eras.ShelleyEraDesc.Id,
				}}
				snap.row = &models.PoolStakeSnapshot{CapturedSlot: 1_500}
				ls.mithrilLedgerSlot = 1_500
			}

			_, _, err = ls.electingVrfKeyHashFromSnapshotWithContext(
				context.Background(), poolKeyHash, epochCache, snap,
			)
			require.ErrorIs(t, err, errHeaderStateLookupFailed)
			assert.False(t, headerFailureBlamesPeer(err))
		})
	}
}

func TestMalformedGenesisDelegationDoesNotBlamePeer(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{70}, 0, tamperNone)
	delegateHash := tb.block.IssuerVkey().Hash()
	genesisConfig := newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(delegateHash.Bytes()),
		strings.Repeat("22", lcommon.Blake2b256Size),
	)
	genesisConfig.ShelleyGenesis().GenDelegs[strings.Repeat("11", lcommon.Blake2b224Size)]["vrf"] = "malformed"

	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.config.CardanoNodeConfig = genesisConfig
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	ls.publishSnapshotsLocked()

	handled, err := ls.verifyGenesisDelegateHeaderWithEpochCache(
		t.Context(),
		tb.block, false, ls.epochCacheSnapshot(),
	)
	require.True(t, handled)
	require.ErrorIs(t, err, errHeaderLocalConfiguration)
	assert.False(t, headerFailureBlamesPeer(err))
}

func TestVerifyBlockHeaderState_GenesisDelegateSkipsPoolChecks(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{49}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(delegateHash.Bytes()),
		hex.EncodeToString(vrfHash.Bytes()),
	)
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	ls.publishSnapshotsLocked()

	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.NoError(t, err)
}

func TestValidateChainSelectionHeaderCryptoSameEpochBeforeTip(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{52}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	epoch := models.Epoch{
		EpochId:       5,
		StartSlot:     0,
		SlotLength:    1_000,
		LengthInSlots: 1_000_000,
		EraId:         eras.ShelleyEraDesc.Id,
		Nonce:         tb.epochNonce,
	}
	ls.currentEpoch = epoch
	ls.currentEra = eras.ShelleyEraDesc
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(delegateHash.Bytes()),
		hex.EncodeToString(vrfHash.Bytes()),
	)
	ls.publishSnapshotsLocked()
	require.Less(
		t,
		ls.loadTipSnapshot().currentTip.Point.Slot,
		tb.block.SlotNumber(),
	)

	require.NoError(t, ls.ValidateChainSelectionHeaderCrypto(tb.block.Header()))
}

func TestGenesisOverlayStateDefersAcrossEpochs(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{53}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	firstEpoch := models.Epoch{
		EpochId:       5,
		StartSlot:     0,
		SlotLength:    1_000,
		LengthInSlots: 1_000_000,
		EraId:         eras.ShelleyEraDesc.Id,
		Nonce:         tb.epochNonce,
	}
	ls.epochCache = append(ls.epochCache, models.Epoch{
		EpochId:       6,
		StartSlot:     1_000_000,
		SlotLength:    1_000,
		LengthInSlots: 1_000_000,
		EraId:         eras.ShelleyEraDesc.Id,
		Nonce:         tb.epochNonce,
	})
	ls.currentEpoch = firstEpoch
	ls.currentEra = eras.ShelleyEraDesc
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(tb.block.IssuerVkey().Hash().Bytes()),
		strings.Repeat("22", lcommon.Blake2b256Size),
	)
	ls.publishSnapshotsLocked()

	handled, err := ls.verifyGenesisDelegateHeaderWithEpochCache(
		t.Context(),
		&mockBabbageBlock{slot: uint64(firstEpoch.LengthInSlots) + 1},
		true,
		ls.epochCacheSnapshot(),
	)
	require.True(t, handled)
	require.Error(t, err)
	require.True(t, IsHeaderVerificationDeferred(err))
}

func TestVerifyBlockHeaderState_GenesisDelegateVRFMismatchFails(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{50}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	delegateHash := tb.block.IssuerVkey().Hash()
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(delegateHash.Bytes()),
		strings.Repeat("00", lcommon.Blake2b256Size),
	)
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	ls.publishSnapshotsLocked()

	err := ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "genesis delegate")
	assert.Contains(t, err.Error(), "VRF key does not match")
}

func TestVerifyBlockHeaderState_GenesisDelegateInactiveAtDZero(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{51}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(delegateHash.Bytes()),
		hex.EncodeToString(vrfHash.Bytes()),
	)
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(0, 1)},
	}
	ls.publishSnapshotsLocked()

	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, models.ErrPoolNotFound)
}

func TestGenesisOverlayUsesEffectiveEpochPParamsAtBoundary(t *testing.T) {
	t.Parallel()

	genesisCfg := newGenesisDelegateShelleyGenesisCfgWithActiveSlots(
		t,
		strings.Repeat("00", lcommon.Blake2b224Size),
		strings.Repeat("00", lcommon.Blake2b256Size),
		"0.05",
	)
	initialPParams := &alonzo.AlonzoProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	ls := &LedgerState{
		db: db,
		currentEpoch: models.Epoch{
			EpochId:       1,
			StartSlot:     86_400,
			LengthInSlots: 86_400,
			SlotLength:    1,
			EraId:         eras.AlonzoEraDesc.Id,
		},
		currentEra:     eras.AlonzoEraDesc,
		currentPParams: initialPParams,
		epochCache: []models.Epoch{
			{
				EpochId:       1,
				StartSlot:     86_400,
				LengthInSlots: 86_400,
				SlotLength:    1,
				EraId:         eras.AlonzoEraDesc.Id,
			},
			{
				EpochId:       2,
				StartSlot:     172_800,
				LengthInSlots: 86_400,
				SlotLength:    1,
				EraId:         eras.AlonzoEraDesc.Id,
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: genesisCfg,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	// The epoch-2 update is already part of historical metadata even though
	// the in-memory current epoch is still epoch 1. This is the state observed
	// while a boundary block is being checked.
	nextPParams := &alonzo.AlonzoProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(0, 1)},
	}
	nextPParamsCbor, err := cbor.Encode(nextPParams)
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		nextPParamsCbor,
		172_800,
		2,
		eras.AlonzoEraDesc.Id,
		nil,
	))

	// The preceding epoch has an active overlay slot, while canonical epoch-2
	// slots use decentralisationParam=0 and must fall through to the normal
	// pool path. A current-epoch-only lookup regresses here by reading epoch-1's
	// d=1 and returning genesisOverlayNonActive for the epoch-2 block.
	precedingBlock := &mockBoundaryAlonzoBlock{
		Block: &mockBabbageBlock{slot: 172_780},
		slot:  172_780,
	}
	_, status, err := ls.genesisOverlayDelegationForBlockWithEpochCache(
		t.Context(),
		precedingBlock,
		genesisCfg.ShelleyGenesis(),
		ls.epochCacheSnapshot(),
	)
	require.NoError(t, err)
	require.Equal(t, genesisOverlayActive, status)

	block := &mockBoundaryAlonzoBlock{
		Block: &mockBabbageBlock{slot: 172_836},
		slot:  172_836,
	}
	_, status, err = ls.genesisOverlayDelegationForBlockWithEpochCache(
		t.Context(),
		block,
		genesisCfg.ShelleyGenesis(),
		ls.epochCacheSnapshot(),
	)
	require.NoError(t, err)
	assert.Equal(t, genesisOverlayNone, status)
}

func TestGenesisOverlayBoundaryBlockUsesBodyEraPParams(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{52}, 0, tamperNone)
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	previousPParams := &alonzo.AlonzoProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	previousPParamsCbor, err := cbor.Encode(previousPParams)
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		previousPParamsCbor,
		0,
		0,
		eras.AlonzoEraDesc.Id,
		nil,
	))

	ls := &LedgerState{
		db: db,
		currentEpoch: models.Epoch{
			EpochId:       1,
			StartSlot:     86_400,
			LengthInSlots: 86_400,
			SlotLength:    1,
			EraId:         eras.BabbageEraDesc.Id,
		},
		currentEra: eras.BabbageEraDesc,
		currentPParams: &babbage.BabbageProtocolParameters{
			ProtocolMajor: eras.BabbageEraDesc.MinMajorVersion,
		},
		epochCache: []models.Epoch{
			{
				EpochId:       1,
				StartSlot:     86_400,
				LengthInSlots: 86_400,
				SlotLength:    1,
				EraId:         eras.BabbageEraDesc.Id,
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: newGenesisDelegateShelleyGenesisCfg(
				t,
				hex.EncodeToString(delegateHash.Bytes()),
				hex.EncodeToString(vrfHash.Bytes()),
			),
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	block := &mockBoundaryAlonzoBlock{
		Block: tb.block,
		slot:  86_400,
	}
	pparams := ls.genesisOverlayProtocolParamsForBlock(t.Context(), block)
	require.NotNil(t, pparams)
	assert.Equal(t, big.NewRat(1, 1), epochengine.DecentralizationParam(pparams))
	handled, err := ls.verifyGenesisDelegateHeaderWithEpochCache(
		t.Context(),
		block, false, ls.epochCacheSnapshot(),
	)
	require.NoError(t, err)
	assert.True(t, handled)
}

func TestGenesisOverlayBoundaryBlockUsesBoundaryEpochPredecessorPParams(
	t *testing.T,
) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	for _, tc := range []struct {
		epoch uint64
		d     *big.Rat
	}{
		{epoch: 0, d: big.NewRat(1, 2)},
		{epoch: 1, d: big.NewRat(1, 1)},
	} {
		encoded, encodeErr := cbor.Encode(&alonzo.AlonzoProtocolParameters{
			Decentralization: &cbor.Rat{Rat: tc.d},
		})
		require.NoError(t, encodeErr)
		require.NoError(t, seedDB(t, db).SetPParams(
			encoded,
			86_400*tc.epoch,
			tc.epoch,
			eras.AlonzoEraDesc.Id,
			nil,
		))
	}

	ls := &LedgerState{
		db: db,
		currentEpoch: models.Epoch{
			EpochId:       1,
			StartSlot:     86_400,
			LengthInSlots: 86_400,
			SlotLength:    1,
			EraId:         eras.BabbageEraDesc.Id,
		},
		currentEra: eras.BabbageEraDesc,
		currentPParams: &babbage.BabbageProtocolParameters{
			ProtocolMajor: eras.BabbageEraDesc.MinMajorVersion,
		},
		epochCache: []models.Epoch{{
			EpochId:       1,
			StartSlot:     86_400,
			LengthInSlots: 86_400,
			SlotLength:    1,
			EraId:         eras.BabbageEraDesc.Id,
		}},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	block := &mockBoundaryAlonzoBlock{
		Block: &mockBabbageBlock{slot: 86_400},
		slot:  86_400,
	}
	pparams := ls.genesisOverlayProtocolParamsForBlock(t.Context(), block)
	require.NotNil(t, pparams)
	require.Equal(t, big.NewRat(1, 1), epochengine.DecentralizationParam(pparams))
}

func TestVerifyBlockHeaderState_GenesisDelegateInactiveOverlaySlotFails(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{52}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfgWithActiveSlots(
		t,
		hex.EncodeToString(delegateHash.Bytes()),
		hex.EncodeToString(vrfHash.Bytes()),
		"0.001",
	)
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	ls.publishSnapshotsLocked()

	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "reserved for the genesis overlay schedule")
	assert.Contains(t, err.Error(), "not active")

	// Header verification can run ahead of ledger apply. In that path the
	// current epoch's protocol parameters may still be in memory, so defer a
	// state-dependent overlay rejection until the epoch rollover is committed.
	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), true,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, errHeaderVerificationDeferred)
}

func TestVerifyBlockHeaderState_GenesisDelegateNonOverlaySlotUsesPoolThreshold(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{54}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(delegateHash.Bytes()),
		hex.EncodeToString(vrfHash.Bytes()),
	)
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1000)},
	}
	ls.publishSnapshotsLocked()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, delegateHash.Bytes(), 1)
	dummyPool := make([]byte, lcommon.Blake2b224Size)
	dummyPool[0] = 0xFF
	seedPoolStakeSnapshot(t, db, 4, dummyPool, 1_000_000_000_000_000_000)

	_, status, err := ls.genesisOverlayDelegationForBlockWithEpochCache(
		t.Context(),
		tb.block,
		ls.config.CardanoNodeConfig.ShelleyGenesis(),
		ls.epochCacheSnapshot(),
	)
	require.NoError(t, err)
	require.Equal(t, genesisOverlayNone, status)

	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.Error(
		t,
		err,
		"a non-overlay slot must apply the Praos leader threshold",
	)

	// A stale decentralized parameter set can classify this future slot as
	// genesisOverlayNone. Header verification must defer before that
	// classification can bypass the apply-time state recheck.
	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), true,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, errHeaderVerificationDeferred)
}

// TestVerifyBlockHeaderState_UnavailableSnapshotRecoverableVsGenuine pins the
// consensus-sensitive scoping of the deferral. A
// leader-stake snapshot reported unavailable is only recoverable while the
// apply cursor is still BEHIND the header's slot (the mark snapshot has not
// been produced yet) -> defer. Once the cursor has caught up, a still-empty
// distribution is a genuine, permanent gap for that epoch and MUST stay a hard
// rejection -- deferring it forever would adopt a block whose leader
// eligibility is never checked, or loop. A producer absent from a POPULATED
// snapshot is authoritative ineligibility (VRFKeyUnknown) and hard-rejects
// regardless of the cursor.
func TestVerifyBlockHeaderState_UnavailableSnapshotRecoverableVsGenuine(
	t *testing.T,
) {
	t.Parallel()

	dummyPool := func() []byte {
		p := make([]byte, lcommon.Blake2b224Size)
		p[0] = 0xEE
		return p
	}

	t.Run(
		"unavailable snapshot with tip BEHIND defers (recoverable)",
		func(t *testing.T) {
			tb := createTestBlock(t, [32]byte{60}, 0, tamperNone)
			ls, db := newEligibilityTestLedger(t, tb.epochNonce)
			// Tip behind the block slot: the mark snapshot for this slot may
			// not be computed yet, so the empty distribution is recoverable.
			ls.currentTip = ochainsync.Tip{
				Point: ocommon.Point{Slot: tb.block.SlotNumber() - 1},
			}
			ls.publishSnapshotsLocked()
			require.True(
				t,
				ls.ledgerTipBehindSlot(tb.block.SlotNumber()),
				"tip must be behind so the recoverable branch can defer",
			)
			seedBlockPoolRegistration(t, db, tb.block)

			err := ls.verifyBlockHeaderStateWithCache(
				t.Context(), tb.block, 5, ls.epochCacheSnapshot(), true,
			)
			require.Error(t, err)
			assert.True(
				t,
				IsHeaderVerificationDeferred(err),
				"tip-behind unavailable snapshot must defer: %v",
				err,
			)
			assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
		},
	)

	t.Run(
		"genuinely empty snapshot with tip AHEAD hard-rejects",
		func(t *testing.T) {
			tb := createTestBlock(t, [32]byte{60}, 0, tamperNone)
			ls, db := newEligibilityTestLedger(t, tb.epochNonce)
			// Tip advanced PAST the slot: an epoch whose distribution is still
			// empty here is a genuine, permanent gap -- the original hard
			// rejection must be preserved (finding 4), NOT deferred forever.
			ls.currentTip = ochainsync.Tip{
				Point: ocommon.Point{Slot: tb.block.SlotNumber() + 1_000},
			}
			ls.publishSnapshotsLocked()
			require.False(
				t,
				ls.ledgerTipBehindSlot(tb.block.SlotNumber()),
				"tip must be ahead so the genuine-gap rejection applies",
			)
			seedBlockPoolRegistration(t, db, tb.block)
			// No rows for the required mark epoch: empty/unavailable.

			err := ls.verifyBlockHeaderStateWithCache(
				t.Context(), tb.block, 5, ls.epochCacheSnapshot(), true,
			)
			require.Error(t, err)
			assert.False(
				t,
				IsHeaderVerificationDeferred(err),
				"tip-ahead genuinely-empty snapshot must hard-reject, not defer: %v",
				err,
			)
			assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
		},
	)

	t.Run(
		"populated snapshot absent pool hard-rejects",
		func(t *testing.T) {
			tb := createTestBlock(t, [32]byte{61}, 0, tamperNone)
			ls, db := newEligibilityTestLedger(t, tb.epochNonce)
			ls.currentTip = ochainsync.Tip{
				Point: ocommon.Point{Slot: tb.block.SlotNumber() + 1_000},
			}
			ls.publishSnapshotsLocked()

			seedBlockPoolRegistration(t, db, tb.block)
			// Populate the epoch-4 mark distribution with a DIFFERENT pool so
			// the snapshot is present (total > 0) and the producer is
			// genuinely absent from it -- authoritative ineligibility.
			seedPoolStakeSnapshot(t, db, 4, dummyPool(), 1_000_000_000)

			err := ls.verifyBlockHeaderStateWithCache(
				t.Context(), tb.block, 5, ls.epochCacheSnapshot(), true,
			)
			require.Error(t, err)
			assert.False(
				t,
				IsHeaderVerificationDeferred(err),
				"populated absent-pool header must hard-reject: %v",
				err,
			)
			assert.NotErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
			assert.Contains(t, err.Error(), "has no stake in epoch")
		},
	)
}

// TestOldestRequiredSnapshotEpoch covers the retention-floor provider the
// snapshot manager consults to keep a deferred header's required snapshot from
// being pruned. The floor is the minimum over all outstanding
// deferred headers of StakeSnapshotEpoch(epochOf(slot)); with none deferred it
// reports no pin.
func TestOldestRequiredSnapshotEpoch(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{62}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	// Build an epoch cache mapping distinct slot ranges to epochs 11, 14, 22
	// so the required mark epochs are 10, 13, 21 (StakeSnapshotEpoch = E-1).
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     1_100,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       12,
			StartSlot:     1_200,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       13,
			StartSlot:     1_300,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       14,
			StartSlot:     1_400,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       22,
			StartSlot:     2_200,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
	}
	ls.publishSnapshotsLocked()

	// No deferred headers => no pin.
	if _, ok := ls.OldestRequiredSnapshotEpoch(); ok {
		t.Fatalf("expected no retention pin when nothing is deferred")
	}

	// Defer three headers in epochs 22, 14, 11. The oldest required snapshot
	// epoch is StakeSnapshotEpoch(11) == 10.
	ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: 2_250, Hash: []byte{0x22}}, ouroboros.ConnectionId{})
	ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: 1_450, Hash: []byte{0x14}}, ouroboros.ConnectionId{})
	ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}, ouroboros.ConnectionId{})

	floor, ok := ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok, "a deferred header must produce a retention pin")
	assert.Equal(t, uint64(10), floor)

	// Resolving the epoch-11 header releases the pin up to the next-oldest
	// required snapshot epoch, StakeSnapshotEpoch(14) == 13.
	ls.takeDeferredHeaderValidation(
		ocommon.Point{Slot: 1_150, Hash: []byte{0x11}},
	)
	floor, ok = ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok)
	assert.Equal(t, uint64(13), floor)

	// A deferred slot outside the published epoch cache cannot be mapped to a
	// snapshot epoch yet. While ANY deferred slot is unmappable the provider
	// must signal retain-all (floor 0, ok true) so cleanup prunes nothing --
	// otherwise the snapshot this header will need once the cache advances
	// could be pruned now, looping the header on defer.
	ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: 9_999_999, Hash: []byte{0xFF}}, ouroboros.ConnectionId{})
	floor, ok = ls.OldestRequiredSnapshotEpoch()
	require.True(
		t,
		ok,
		"an unmappable deferred slot must still pin (retain-all)",
	)
	assert.Equal(
		t,
		uint64(0),
		floor,
		"unmappable deferred slot must force retain-all (floor 0)",
	)

	// Once the unmappable slot is dropped, the floor returns to the real
	// minimum over the remaining mappable headers.
	ls.takeDeferredHeaderValidation(
		ocommon.Point{Slot: 9_999_999, Hash: []byte{0xFF}},
	)
	floor, ok = ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok)
	assert.Equal(t, uint64(13), floor)
}

// A genesis key delegation certificate takes effect only once its slot plus the
// stability window has been reached, so a block from the new delegate inside
// the window is rejected and the replaced delegate stays authoritative.
func TestVerifyBlockHeaderState_GenesisDelegateWaitsForStabilityWindow(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{55}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	delegateHash := tb.block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	vrfHash := lcommon.Blake2b256Hash(vrfKey)
	initialDelegate := bytes.Repeat([]byte{0xaa}, lcommon.Blake2b224Size)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(initialDelegate),
		strings.Repeat("bb", lcommon.Blake2b256Size),
	)
	ls.currentPParams = &shelley.ShelleyProtocolParameters{
		Decentralization: &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	ls.publishSnapshotsLocked()
	const certSlot = uint64(0)
	require.Less(t, tb.block.SlotNumber(), uint64(1_000),
		"the test block must fall inside the stability window")
	fxGenesisDelegation(t, db, models.GenesisDelegation{
		GenesisHash:         bytes.Repeat([]byte{0x11}, lcommon.Blake2b224Size),
		GenesisDelegateHash: delegateHash.Bytes(),
		VrfKeyHash:          vrfHash.Bytes(),
		AddedSlot:           certSlot,
		BlockIndex:          0,
		CertIndex:           0,
	})
	window, err := eras.StabilityWindowForEra(
		ls.config.CardanoNodeConfig,
		eras.ShelleyEraDesc.Id,
	)
	require.NoError(t, err)
	genesisKeyHash := lcommon.Blake2b224{}
	copy(genesisKeyHash[:], bytes.Repeat([]byte{0x11}, lcommon.Blake2b224Size))
	view := &LedgerView{ls: ls}

	for _, tc := range []struct {
		name string
		slot uint64
		want []byte
	}{
		{"certificate slot", certSlot, initialDelegate},
		{"last slot of the window", certSlot + window - 1, initialDelegate},
		{
			"first slot after the window",
			certSlot + window,
			delegateHash.Bytes(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delegates, err := view.GenesisDelegateKeyHashes(tc.slot)
			require.NoError(t, err)
			require.Len(t, delegates, 1)
			require.Equal(t, tc.want, delegates[0].Bytes())
			active, found, err := view.GenesisDelegateForGenesisKey(
				genesisKeyHash,
				tc.slot,
			)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, tc.want, active.Bytes())
		})
	}

	err = ls.verifyBlockHeaderStateWithCache(
		t.Context(), tb.block, 5, ls.epochCacheSnapshot(), false,
	)
	require.ErrorContains(t, err, "genesis overlay slot assigned to delegate")
}

func TestProtocolParameterUpdateWindowUsesShelleyStabilityWindow(t *testing.T) {
	t.Parallel()
	ls := &LedgerState{}
	genesisConfig := newGenesisDelegateShelleyGenesisCfg(
		t,
		strings.Repeat("aa", lcommon.Blake2b224Size),
		strings.Repeat("bb", lcommon.Blake2b256Size),
	)
	shelleyGenesis := genesisConfig.ShelleyGenesis()
	shelleyGenesis.SecurityParam = 1
	shelleyGenesis.ActiveSlotsCoeff = cbor.Rat{Rat: big.NewRat(1, 5)}
	ls.config.CardanoNodeConfig = genesisConfig
	ls.consensus.Store(&consensusSnapshot{
		epochCache: []models.Epoch{{
			EpochId:       4,
			StartSlot:     500,
			LengthInSlots: 100,
		}},
	})

	for _, tc := range []struct {
		name     string
		slot     uint64
		noReturn uint64
	}{
		{name: "before boundary", slot: 569, noReturn: 570},
		{name: "at boundary", slot: 570, noReturn: 570},
	} {
		t.Run(tc.name, func(t *testing.T) {
			epoch, noReturn, err := (&LedgerView{ls: ls}).ProtocolParameterUpdateWindow(
				tc.slot,
			)
			require.NoError(t, err)
			require.Equal(t, uint64(4), epoch)
			require.Equal(t, tc.noReturn, noReturn)
		})
	}
}

// seedPoolStakeSnapshot inserts a pool stake snapshot using the store interface.
func seedPoolStakeSnapshot(
	t *testing.T,
	db *database.Database,
	epoch uint64,
	poolKeyHash []byte,
	totalStake uint64,
) {
	t.Helper()
	seedPoolStakeSnapshotOfType(
		t,
		db,
		epoch,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash,
		totalStake,
		0,
	)
}

func seedPoolStakeSnapshotOfType(
	t *testing.T,
	db *database.Database,
	epoch uint64,
	snapshotType string,
	poolKeyHash []byte,
	totalStake uint64,
	stakeDenominator uint64,
) {
	t.Helper()
	seedPoolStakeSnapshotOfTypeAtSlot(
		t,
		db,
		epoch,
		snapshotType,
		poolKeyHash,
		totalStake,
		stakeDenominator,
		0,
	)
}

func seedPoolStakeSnapshotOfTypeAtSlot(
	t *testing.T,
	db *database.Database,
	epoch uint64,
	snapshotType string,
	poolKeyHash []byte,
	totalStake uint64,
	stakeDenominator uint64,
	capturedSlot uint64,
) {
	t.Helper()
	err := fxSeedSnapshot(t, db, &models.PoolStakeSnapshot{
		Epoch:            epoch,
		SnapshotType:     snapshotType,
		PoolKeyHash:      poolKeyHash,
		TotalStake:       types.Uint64(totalStake),
		StakeDenominator: types.Uint64(stakeDenominator),
		CapturedSlot:     capturedSlot,
	})
	require.NoError(t, err)
}

func seedPoolStakeSnapshotWithVrfKeyAtSlot(
	t *testing.T,
	db *database.Database,
	epoch uint64,
	snapshotType string,
	poolKeyHash []byte,
	vrfKeyHash []byte,
	totalStake uint64,
	stakeDenominator uint64,
	capturedSlot uint64,
) {
	t.Helper()
	err := fxSeedSnapshot(t, db, &models.PoolStakeSnapshot{
		Epoch:            epoch,
		SnapshotType:     snapshotType,
		PoolKeyHash:      poolKeyHash,
		VrfKeyHash:       vrfKeyHash,
		TotalStake:       types.Uint64(totalStake),
		StakeDenominator: types.Uint64(stakeDenominator),
		CapturedSlot:     capturedSlot,
	})
	require.NoError(t, err)
}

func seedEligibilityEpochs(
	t *testing.T,
	db *database.Database,
	epochs []models.Epoch,
) {
	t.Helper()
	for _, epoch := range epochs {
		require.NoError(t, seedDB(t, db).SetEpoch(
			epoch.StartSlot,
			epoch.EpochId,
			epoch.Nonce,
			epoch.EvolvingNonce,
			epoch.CandidateNonce,
			epoch.LastEpochBlockNonce,
			epoch.EraId,
			epoch.SlotLength,
			epoch.LengthInSlots,
			nil,
		))
	}
}

func seedLiveDelegatedPoolStake(
	t *testing.T,
	db *database.Database,
	poolKeyHash []byte,
	totalStake uint64,
	slot uint64,
	discriminator byte,
) {
	t.Helper()
	margin := &types.Rat{Rat: big.NewRat(1, 100)}
	err := fxImportPool(t, db, t.Context(), nil, &models.Pool{
		PoolKeyHash:   poolKeyHash,
		VrfKeyHash:    make([]byte, 32),
		Pledge:        types.Uint64(1_000_000),
		Cost:          types.Uint64(340_000_000),
		Margin:        margin,
		RewardAccount: make([]byte, 28),
	}, &models.PoolRegistration{
		PoolKeyHash:   poolKeyHash,
		VrfKeyHash:    make([]byte, 32),
		AddedSlot:     slot,
		Pledge:        types.Uint64(1_000_000),
		Cost:          types.Uint64(340_000_000),
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		RewardAccount: make([]byte, 28),
	})
	require.NoError(t, err)

	stakingKey := make([]byte, 28)
	copy(stakingKey, poolKeyHash)
	stakingKey[27] ^= discriminator
	txId := make([]byte, 32)
	copy(txId, poolKeyHash)
	txId[28] = discriminator
	txId[31] = discriminator + 1
	require.NoError(t, seedCreateAccount(
		t, db, t.Context(), nil, &models.Account{
			StakingKey: stakingKey,
			Pool:       poolKeyHash,
			AddedSlot:  slot,
			Active:     true,
		},
	))
	seedTestStakedOutput(
		t, seedLedgerOf(t, db), txId, uint32(discriminator), stakingKey,
		totalStake,
	)
}

func captureLiveMarkSnapshot(
	t *testing.T,
	db *database.Database,
	newEpoch uint64,
	boundarySlot uint64,
	snapshotSlot uint64,
	poolKeyHash []byte,
) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eventBus := newTestEventBus(t, logger)
	t.Cleanup(eventBus.Close)

	// The mark is captured by the epoch boundary itself, in the boundary's
	// transaction: computed at the SNAP point and written at its end.
	mgr := ledgersnapshot.NewManager(seedDB(t, db), eventBus, logger)
	epochEvent := event.EpochTransitionEvent{
		PreviousEpoch: newEpoch - 1,
		NewEpoch:      newEpoch,
		BoundarySlot:  boundarySlot,
		SnapshotSlot:  snapshotSlot,
	}
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, mgr.ComputeEpochBoundarySnapshot(
		context.Background(), txn, epochEvent,
	))
	require.NoError(t, mgr.CaptureEpochBoundarySnapshot(
		context.Background(), txn, epochEvent,
	))
	require.NoError(t, txn.Commit())

	snapshot, err := seedDB(t, db).GetPoolStakeSnapshot(
		newEpoch,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, snapshot, "live mark snapshot should be captured")
	require.Equal(t, snapshotSlot, snapshot.CapturedSlot)
}

// seedPoolRegistration registers a pool so that seedDB(t, db).GetPool(poolKeyHash)
// returns a *models.Pool whose VrfKeyHash equals vrfKeyHash. It mirrors
// seedPoolStakeSnapshot by persisting through the metadata store interface:
// ImportPool upserts the Pool row (whose denormalized VrfKeyHash is what
// verifyRegisteredVrfKey compares against) and creates a linked
// PoolRegistration record, which GetPool requires before it treats the pool
// as active. vrfKeyHash must be the 32-byte Blake2b256 of the block header's
// VRF key bytes for verifyRegisteredVrfKey to accept the block.
func seedPoolRegistration(
	t *testing.T,
	db *database.Database,
	poolKeyHash []byte,
	vrfKeyHash []byte,
) {
	t.Helper()
	err := fxImportPool(t, db, t.Context(), nil, &models.Pool{
		PoolKeyHash: poolKeyHash,
		VrfKeyHash:  vrfKeyHash,
	}, &models.PoolRegistration{
		PoolKeyHash: poolKeyHash,
		VrfKeyHash:  vrfKeyHash,
		AddedSlot:   1,
	})
	require.NoError(t, err)
}

func seedBlockPoolRegistration(
	t *testing.T,
	db *database.Database,
	block gledger.Block,
) {
	t.Helper()
	poolKeyHash := block.IssuerVkey().Hash()
	vrfKey, ok, err := headerVrfKeyFromBodyCbor(block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	seedPoolRegistration(
		t,
		db,
		poolKeyHash[:],
		lcommon.Blake2b256Hash(vrfKey).Bytes(),
	)
}

// TestVerifyBlockLeaderEligibility_ByronSkipped verifies that Byron blocks
// bypass eligibility checking entirely (Byron uses PBFT, not Praos).
func TestVerifyBlockLeaderEligibility_ByronSkipped(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{} // no db needed
	block := &mockByronBlock{}
	err := ls.verifyBlockLeaderEligibility(block, 5)
	assert.NoError(t, err, "Byron blocks must be skipped")
}

// TestVerifyBlockLeaderEligibility_EarlyEpochUsesGenesisSnapshot verifies that
// epochs 0 and 1 query the genesis snapshot (epoch 0, "mark") rather than
// skipping eligibility checks. A pool absent from that snapshot is rejected.
func TestVerifyBlockLeaderEligibility_EarlyEpochUsesGenesisSnapshot(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{35}, 0, tamperNone)
	// Use epoch 5 nonce for the genesis epoch cache entry; the actual nonce
	// is not used by verifyBlockLeaderEligibility itself.
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	// Override epoch cache to place the block in epoch 1 (snapshotEpoch = 0).
	ls.epochCache = []models.Epoch{
		{
			EpochId:       1,
			StartSlot:     0,
			LengthInSlots: 1_000_000,
			Nonce:         tb.epochNonce,
		},
	}
	ls.publishSnapshotsLocked()

	// No genesis snapshot seeded — pool has no stake at epoch 0.
	err := ls.verifyBlockLeaderEligibility(tb.block, 1)
	require.Error(t, err, "epoch 1 without genesis snapshot must be rejected")
	assert.Contains(t, err.Error(), "has no stake in epoch")

	// Now seed the genesis snapshot at epoch 0.
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 0, poolKeyHash[:], 1_000_000_000)

	err = ls.verifyBlockLeaderEligibility(tb.block, 1)
	assert.NoError(t, err, "epoch 1 with valid genesis snapshot should pass")
}

// TestVerifyBlockLeaderEligibility_EligiblePoolPasses verifies that a block
// from a pool with sufficient stake and an eligible VRF output passes the check.
func TestVerifyBlockLeaderEligibility_EligiblePoolPasses(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{30}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	poolKeyHash := tb.block.IssuerVkey().Hash()
	// Pool owns 100% of stake — matches createTestBlock's threshold assumption.
	const totalStake = uint64(1_000_000_000)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], totalStake)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	assert.NoError(t, err, "eligible pool with full stake should pass")
}

// TestVerifyBlockLeaderEligibility_AfterEmptyEpochGapUsesFrozenDistribution
// pins the leader distribution across a skipped boundary. cardano-ledger
// rewrites nesPd only when NEWEPOCH runs for the successor of its epoch label,
// so once an entire epoch is empty the label stays put and every later block is
// elected by the distribution that was in force before the gap: the mark
// snapshot of StakeSnapshotEpoch(label), not of the block's own epoch.
func TestVerifyBlockLeaderEligibility_AfterEmptyEpochGapUsesFrozenDistribution(
	t *testing.T,
) {
	t.Parallel()

	const (
		label    = uint64(5)
		jumpedTo = uint64(9)
	)
	tb := createTestBlock(t, [32]byte{31}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	row := func(id uint64) models.Epoch {
		return models.Epoch{
			EpochId:       id,
			StartSlot:     id * 1_000_000,
			SlotLength:    1000,
			LengthInSlots: 1_000_000,
			EraId:         eras.ShelleyEraDesc.Id,
			Nonce:         tb.epochNonce,
		}
	}
	// Epochs 6-8 are empty: the first block after the gap is in epoch 9, and
	// the row for epoch 10 follows it. Neither is the successor of label 5.
	ls.epochCache = []models.Epoch{row(label), row(jumpedTo), row(jumpedTo + 1)}
	ls.publishSnapshotsLocked()

	poolKeyHash := tb.block.IssuerVkey().Hash()
	other := bytes.Repeat([]byte{0x77}, 28)
	// The distribution nesPd holds: captured at the boundary into the label.
	seedPoolStakeSnapshot(t, db, label-1, poolKeyHash[:], 1_000_000_000)
	// A decoy under the block's own epoch, which a per-epoch lookup would read
	// and which never existed in cardano-ledger.
	seedPoolStakeSnapshot(t, db, jumpedTo-1, other, 1_000_000_000)

	for _, epoch := range []uint64{jumpedTo, jumpedTo + 1} {
		require.NoError(t,
			ls.verifyBlockLeaderEligibility(tb.block, epoch),
			"epoch %d is elected by the distribution frozen at the label",
			epoch,
		)
	}
}

// TestVerifyBlockLeaderEligibility_Issue2876RewardInclusiveStake is a golden
// regression for Preview block 5ac88b23fb3060edbc1e478976b75033b82b64941d6b9830559f938b31e915a8
// at slot 117744396. The block is a deliberately narrow CPraos winner: the
// reward-stale distribution reported by dingo v0.65.1 rejects it, while the
// reward-inclusive active distribution accepts it. This pins the fact that a
// seemingly small stake discrepancy cannot be tolerated in consensus.
func TestVerifyBlockLeaderEligibility_Issue2876RewardInclusiveStake(
	t *testing.T,
) {
	t.Parallel()

	const (
		epoch               = uint64(1362)
		snapshotEpoch       = uint64(1361)
		slot                = uint64(117744396)
		stalePoolStake      = uint64(21_256_151_898_192)
		staleTotalStake     = uint64(3_267_403_053_048_802)
		referencePoolStake  = uint64(21_281_013_692_685)
		referenceTotalStake = uint64(3_268_194_725_993_512)
	)

	issuerVkey, err := hex.DecodeString(
		"959dc65b2759195a259bce816606dfc6b4772c0544a2668595cb2629be0e48f7",
	)
	require.NoError(t, err)
	vrfOutput, err := hex.DecodeString(
		"ee98d65a916622d87cc9661dd9440884cf7fbca9bf6e183b99dfcf2bd915b7b" +
			"e66ad2e184fdfa0bf7e4c5e5c47733b83b98fbe1e336e00c7ceca3a7832f04b64",
	)
	require.NoError(t, err)

	var issuer lcommon.IssuerVkey
	copy(issuer[:], issuerVkey)
	headerBody := babbage.BabbageBlockHeaderBody{
		Slot:       slot,
		IssuerVkey: issuer,
		VrfResult: lcommon.VrfResult{
			Output: vrfOutput,
		},
	}
	headerBodyCbor, err := cbor.Encode(headerBody)
	require.NoError(t, err)
	headerBody.SetCbor(headerBodyCbor)
	block := &realBabbageBlock{
		header: &babbage.BabbageBlockHeader{Body: headerBody},
		era:    babbage.EraBabbage,
		slot:   slot,
	}

	for _, test := range []struct {
		name       string
		poolStake  uint64
		totalStake uint64
		wantErr    bool
	}{
		{
			name:       "v0.65.1 reward-stale snapshot rejects",
			poolStake:  stalePoolStake,
			totalStake: staleTotalStake,
			wantErr:    true,
		},
		{
			name:       "reward-inclusive snapshot accepts",
			poolStake:  referencePoolStake,
			totalStake: referenceTotalStake,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ls, db := newEligibilityTestLedger(t, nil)
			ls.config.CardanoNodeConfig = newTestShelleyGenesisCfg(t)
			ls.epochCache = []models.Epoch{{
				EpochId:       epoch,
				StartSlot:     slot - 1,
				LengthInSlots: 2,
				EraId:         eras.ConwayEraDesc.Id,
			}}
			ls.publishSnapshotsLocked()

			poolKeyHash := block.IssuerVkey().Hash()
			seedPoolStakeSnapshot(
				t, db, snapshotEpoch, poolKeyHash[:], test.poolStake,
			)
			dummyPool := bytes.Repeat([]byte{0xff}, lcommon.Blake2b224Size)
			seedPoolStakeSnapshot(
				t,
				db,
				snapshotEpoch,
				dummyPool,
				test.totalStake-test.poolStake,
			)

			err := ls.verifyBlockLeaderEligibility(block, epoch)
			if test.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestVerifyBlockLeaderEligibility_MithrilEpochRequiresActiveDistribution(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{37}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	if tb.block.slot <= 1 {
		// This test exercises stake-source selection, not VRF proof input.
		// Slot 0 disables the Mithril boundary sentinel, so move the mock
		// block's reported slot past it.
		tb.block.slot = 2
	}
	ls.currentEpoch = models.Epoch{
		EpochId:       5,
		StartSlot:     0,
		LengthInSlots: 1_000_000,
		Nonce:         tb.epochNonce,
	}
	ls.mithrilLedgerSlot = tb.block.slot - 1
	ls.publishSnapshotsLocked()

	poolKeyHash := tb.block.IssuerVkey().Hash()
	// Seed the normal rotated mark snapshot with full stake. In the imported
	// Mithril epoch this must not substitute for NewEpochState.pool-distr.
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing from active pool distribution")

	seedPoolStakeSnapshotOfType(
		t,
		db,
		5,
		models.PoolStakeSnapshotTypeActive,
		poolKeyHash[:],
		1,
		1,
	)
	err = ls.verifyBlockLeaderEligibility(tb.block, 5)
	assert.NoError(t, err)
}

func TestVerifyBlockLeaderEligibility_ActiveDistributionVRFAboveThresholdFails(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{40}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	if tb.block.slot <= 1 {
		tb.block.slot = 2
	}
	ls.currentEpoch = models.Epoch{
		EpochId:       5,
		StartSlot:     0,
		LengthInSlots: 1_000_000,
		Nonce:         tb.epochNonce,
	}
	ls.mithrilLedgerSlot = tb.block.slot - 1
	ls.publishSnapshotsLocked()

	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshotOfType(
		t,
		db,
		5,
		models.PoolStakeSnapshotTypeActive,
		poolKeyHash[:],
		1,
		1_000_000_000_000_000_000,
	)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
}

// TestVerifyBlockLeaderEligibility_PoolNotInSnapshotFails verifies that a block
// from a pool absent from the epoch-2 mark snapshot is rejected.
func TestVerifyBlockLeaderEligibility_PoolNotInSnapshotFails(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{31}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	// No snapshot seeded — pool is unknown.

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "has no stake in epoch")
}

// TestVerifyBlockLeaderEligibility_ZeroStakeFails verifies that a block
// from a pool with a zero-stake snapshot entry is rejected.
func TestVerifyBlockLeaderEligibility_ZeroStakeFails(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{32}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 0)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "has no stake in epoch")
}

// TestVerifyBlockLeaderEligibility_VRFAboveThresholdFails verifies that the
// inbound predicate rejects this legitimately signed output when the producer
// has only a tiny share of the active stake.
func TestVerifyBlockLeaderEligibility_VRFAboveThresholdFails(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{33}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	poolKeyHash := tb.block.IssuerVkey().Hash()
	// Actual pool: tiny stake (1 lovelace).
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1)
	// Dummy pool makes the total far exceed the producer's share.
	dummyHash := make([]byte, 28)
	dummyHash[0] = 0xFF
	seedPoolStakeSnapshot(t, db, 4, dummyHash, 1_000_000_000_000_000_000)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
}

func TestVerifyBlockHeaderCrypto_SkipLeaderStakeThresholdCheckWarnsAndAccepts(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{41}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	var logBuf bytes.Buffer
	ls.config.Logger = slog.New(slog.NewTextHandler(
		&logBuf,
		&slog.HandlerOptions{Level: slog.LevelWarn},
	))
	ls.config.SkipLeaderStakeThresholdCheck = true

	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1)
	dummyHash := make([]byte, 28)
	dummyHash[0] = 0xFF
	seedPoolStakeSnapshot(t, db, 4, dummyHash, 1_000_000_000_000_000_000)
	seedBlockPoolRegistration(t, db, tb.block)

	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	require.NoError(t, err)
	logs := logBuf.String()
	assert.Contains(t, logs, "explicit override")
}

func TestVerifyBlockHeaderCrypto_EmptyMarkSnapshotDiagnostic(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{42}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	seedBlockPoolRegistration(t, db, tb.block)

	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "epoch mark snapshot is empty")
	assert.Contains(t, err.Error(), "has no stake in epoch")
}

func TestVerifyBlockLeaderEligibility_MithrilImportedHistoricalMarkChecks(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{38}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	var logBuf bytes.Buffer
	ls.config.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	ls.epochCache = []models.Epoch{
		{EpochId: 3, StartSlot: 300, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 4, StartSlot: 400, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 5, StartSlot: 500, LengthInSlots: 100, Nonce: tb.epochNonce},
	}
	importedCaptureSlot := ls.epochCache[1].StartSlot + 50
	ls.mithrilLedgerSlot = importedCaptureSlot
	tb.block.slot = ls.epochCache[2].StartSlot + 50

	// Leader election in epoch 5 uses mark[StakeSnapshotEpoch(5)] = mark[4].
	// Older Dingo imports stamped the certified NewEpochState SnapShots.Mark
	// row with the mid-epoch Mithril anchor. That provenance is still
	// authoritative even though the stored capture slot is after epoch 4's
	// start, so existing databases must run the threshold check.
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshotOfTypeAtSlot(
		t,
		db,
		4,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash[:],
		1,
		0,
		importedCaptureSlot,
	)
	dummyHash := make([]byte, 28)
	dummyHash[0] = 0xFF
	seedPoolStakeSnapshotOfTypeAtSlot(
		t,
		db,
		4,
		models.PoolStakeSnapshotTypeMark,
		dummyHash,
		1_000_000_000_000_000_000,
		0,
		importedCaptureSlot,
	)
	snapshot, err := seedDB(t, db).GetPoolStakeSnapshot(
		4,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash[:],
		nil,
	)
	require.NoError(t, err)
	require.False(t, ls.shouldSkipPostMithrilMarkEligibilityWithCache(
		snapshot, 4, ls.epochCacheSnapshot(),
	))
	ls.publishSnapshotsLocked()

	err = ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
	assert.NotContains(t, logBuf.String(), "skipping leader eligibility check")
}

// TestVerifyBlockLeaderEligibility_ReconstructedHistoricalMarkRejectsStandardProfile
// verifies that a standard profile does not silently trust a block whose
// eligibility could not be evaluated. The startup fallback derives historical
// rows from current live state and stamps them with the current epoch start;
// unlike a certified imported row, this capture is neither the target
// boundary nor the Mithril anchor, so a hard threshold *comparison* against it
// is unsafe. That makes eligibility unevaluable, not automatically satisfied:
// only an explicit override (SkipLeaderStakeThresholdCheck)
// may trust the block anyway (see the Prototype sibling below); a standard
// profile must reject, deferring while the ledger apply cursor is still
// catching up.
func TestVerifyBlockLeaderEligibility_ReconstructedHistoricalMarkRejectsStandardProfile(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{40}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	var logBuf bytes.Buffer
	ls.config.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	ls.epochCache = []models.Epoch{
		{EpochId: 3, StartSlot: 300, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 4, StartSlot: 400, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 5, StartSlot: 500, LengthInSlots: 100, Nonce: tb.epochNonce},
	}
	ls.mithrilLedgerSlot = ls.epochCache[1].StartSlot + 50
	tb.block.slot = ls.epochCache[2].StartSlot + 50
	// Publish before asserting: the skip decision reads the published epoch
	// cache generation, not the mutable field.
	ls.publishSnapshotsLocked()

	reconstructedCaptureSlot := ls.epochCache[1].StartSlot
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshotOfTypeAtSlot(
		t,
		db,
		4,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash[:],
		1,
		0,
		reconstructedCaptureSlot,
	)
	dummyHash := make([]byte, 28)
	dummyHash[0] = 0xFF
	seedPoolStakeSnapshotOfTypeAtSlot(
		t,
		db,
		4,
		models.PoolStakeSnapshotTypeMark,
		dummyHash,
		1_000_000_000_000_000_000,
		0,
		reconstructedCaptureSlot,
	)
	snapshot, err := seedDB(t, db).GetPoolStakeSnapshot(
		4,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash[:],
		nil,
	)
	require.NoError(t, err)
	require.True(t, ls.shouldSkipPostMithrilMarkEligibilityWithCache(
		snapshot, 4, ls.epochCacheSnapshot(),
	))

	err = ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(
		t,
		err,
		"an unevaluable reconstructed mark row must not be accepted on a standard profile",
	)
	assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
	assert.NotContains(t, logBuf.String(), "skipping leader eligibility check")
}

// TestVerifyBlockLeaderEligibility_ReconstructedHistoricalMarkPrototypeAccepts
// pins the one configuration that may still bypass an unevaluable
// reconstructed mark row: an explicit SkipLeaderStakeThresholdCheck override,
// mirroring the other eligibility guards'
// Rejects/PrototypeAccepts pairs in this file.
func TestVerifyBlockLeaderEligibility_ReconstructedHistoricalMarkPrototypeAccepts(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{41}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.config.SkipLeaderStakeThresholdCheck = true
	var logBuf bytes.Buffer
	ls.config.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))
	ls.epochCache = []models.Epoch{
		{EpochId: 3, StartSlot: 300, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 4, StartSlot: 400, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 5, StartSlot: 500, LengthInSlots: 100, Nonce: tb.epochNonce},
	}
	ls.mithrilLedgerSlot = ls.epochCache[1].StartSlot + 50
	tb.block.slot = ls.epochCache[2].StartSlot + 50
	ls.publishSnapshotsLocked()

	reconstructedCaptureSlot := ls.epochCache[1].StartSlot
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshotOfTypeAtSlot(
		t,
		db,
		4,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash[:],
		1,
		0,
		reconstructedCaptureSlot,
	)
	dummyHash := make([]byte, 28)
	dummyHash[0] = 0xFF
	seedPoolStakeSnapshotOfTypeAtSlot(
		t,
		db,
		4,
		models.PoolStakeSnapshotTypeMark,
		dummyHash,
		1_000_000_000_000_000_000,
		0,
		reconstructedCaptureSlot,
	)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	assert.NoError(t, err, "explicit override keeps its documented bypass")
	assert.Contains(t, logBuf.String(), "skipping leader eligibility check")
}

// TestVerifyBlockHeaderState_ReconstructedMarkDefersThenRejects pins the
// defer/reject boundary for the unevaluable reconstructed mark row on the path
// header verification actually takes (verifyBlockHeaderStateWithCache, reached from
// blockfetch through verifyBlockHeaderStateWithEpochAdvance). Rejecting the
// header outright while the ledger apply cursor is still behind its slot would
// stall a node catching up after a Mithril restore, so the rejection must
// carry errLeaderStakeSnapshotUnavailable and defer there, hardening into a
// rejection only once the cursor has passed the slot or the apply-time
// recheck runs with deferral disabled. Mirrors the zero-total-active-stake
// sibling in TestVerifyBlockHeaderState_UnavailableSnapshotRecoverableVsGenuine.
func TestVerifyBlockHeaderState_ReconstructedMarkDefersThenRejects(
	t *testing.T,
) {
	t.Parallel()

	newReconstructedMarkLedger := func(
		t *testing.T,
		tipSlot uint64,
	) (*LedgerState, *realBabbageBlock) {
		t.Helper()
		tb := createTestBlock(t, [32]byte{43}, 0, tamperNone)
		ls, db := newEligibilityTestLedger(t, tb.epochNonce)
		ls.epochCache = []models.Epoch{
			{
				EpochId:       3,
				StartSlot:     300,
				LengthInSlots: 100,
				Nonce:         tb.epochNonce,
			},
			{
				EpochId:       4,
				StartSlot:     400,
				LengthInSlots: 100,
				Nonce:         tb.epochNonce,
			},
			{
				EpochId:       5,
				StartSlot:     500,
				LengthInSlots: 100,
				Nonce:         tb.epochNonce,
			},
		}
		ls.mithrilLedgerSlot = ls.epochCache[1].StartSlot + 50
		tb.block.slot = ls.epochCache[2].StartSlot + 50
		ls.currentTip = ochainsync.Tip{
			Point: ocommon.Point{Slot: tipSlot},
		}
		ls.publishSnapshotsLocked()

		seedBlockPoolRegistration(t, db, tb.block)
		reconstructedCaptureSlot := ls.epochCache[1].StartSlot
		poolKeyHash := tb.block.IssuerVkey().Hash()
		seedPoolStakeSnapshotOfTypeAtSlot(
			t,
			db,
			4,
			models.PoolStakeSnapshotTypeMark,
			poolKeyHash[:],
			1,
			0,
			reconstructedCaptureSlot,
		)
		dummyHash := make([]byte, lcommon.Blake2b224Size)
		dummyHash[0] = 0xFF
		seedPoolStakeSnapshotOfTypeAtSlot(
			t,
			db,
			4,
			models.PoolStakeSnapshotTypeMark,
			dummyHash,
			1_000_000_000_000_000_000,
			0,
			reconstructedCaptureSlot,
		)
		return ls, tb.block
	}

	t.Run("tip behind the slot defers", func(t *testing.T) {
		t.Parallel()
		ls, block := newReconstructedMarkLedger(t, 549)
		require.True(t, ls.ledgerTipBehindSlot(block.SlotNumber()))

		err := ls.verifyBlockHeaderStateWithCache(
			t.Context(), block, 5, ls.epochCacheSnapshot(), true,
		)
		require.Error(t, err)
		assert.True(
			t,
			IsHeaderVerificationDeferred(err),
			"a catching-up node must defer, not reject: %v",
			err,
		)
		assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
		assert.Contains(
			t,
			err.Error(),
			"reconstructed after the target boundary",
		)

		// The apply-time recheck runs with deferral disabled: the same state
		// is a hard rejection there, so the deferred header is not silently
		// adopted later.
		err = ls.verifyBlockHeaderStateWithCache(
			t.Context(), block, 5, ls.epochCacheSnapshot(), false,
		)
		require.Error(t, err)
		assert.False(t, IsHeaderVerificationDeferred(err))
		assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
	})

	t.Run("tip caught up rejects", func(t *testing.T) {
		t.Parallel()
		ls, block := newReconstructedMarkLedger(t, 1550)
		require.False(t, ls.ledgerTipBehindSlot(block.SlotNumber()))

		err := ls.verifyBlockHeaderStateWithCache(
			t.Context(), block, 5, ls.epochCacheSnapshot(), true,
		)
		require.Error(t, err)
		assert.False(
			t,
			IsHeaderVerificationDeferred(err),
			"a caught-up cursor must not defer forever: %v",
			err,
		)
		assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
	})
}

func TestVerifyBlockLeaderEligibility_LiveComputedHistoricalMarkStillChecks(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{39}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.epochCache = []models.Epoch{
		{EpochId: 3, StartSlot: 300, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 4, StartSlot: 400, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 5, StartSlot: 500, LengthInSlots: 100, Nonce: tb.epochNonce},
	}
	ls.mithrilLedgerSlot = ls.epochCache[1].StartSlot + 50
	tb.block.slot = ls.epochCache[2].StartSlot + 50
	// Publish before asserting: without it the negative assertion below would
	// hold because epoch 4 is absent from the stale cache rather than because
	// the capture precedes epoch 4's start.
	ls.publishSnapshotsLocked()
	seedEligibilityEpochs(t, db, append([]models.Epoch{
		{EpochId: 2, StartSlot: 200, LengthInSlots: 100},
	}, ls.epochCache...))

	poolKeyHash := tb.block.IssuerVkey().Hash()
	dummyHash := make([]byte, 28)
	dummyHash[0] = 0xFF
	// Leader election in epoch 5 uses mark[StakeSnapshotEpoch(5)] = mark[4].
	// Capture it live at epoch 4's boundary-1 (end of epoch 3); that slot is
	// before epoch 4's start, so it reads as a genuinely live-computed mark
	// (not Mithril-imported) and the threshold check must still run.
	snapshotEpoch := uint64(4)
	boundarySlot := ls.epochCache[1].StartSlot
	snapshotSlot := boundarySlot - 1
	seedLiveDelegatedPoolStake(
		t, db, poolKeyHash[:], 1, snapshotSlot, 1,
	)
	seedLiveDelegatedPoolStake(
		t, db, dummyHash, 1_000_000_000_000_000_000, snapshotSlot, 2,
	)
	captureLiveMarkSnapshot(
		t, db, snapshotEpoch, boundarySlot, snapshotSlot, poolKeyHash[:],
	)
	snapshot, err := seedDB(t, db).GetPoolStakeSnapshot(
		snapshotEpoch,
		models.PoolStakeSnapshotTypeMark,
		poolKeyHash[:],
		nil,
	)
	require.NoError(t, err)
	require.False(t, ls.shouldSkipPostMithrilMarkEligibilityWithCache(
		snapshot, snapshotEpoch, ls.epochCacheSnapshot(),
	))

	err = ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
}

// newCoeffGuardLedger builds a ledger whose pool stake is already seeded, so
// verifyBlockLeaderEligibility reaches the active-slot-coefficient guard. cfg
// is the Shelley genesis under test (nil for "genesis never loaded"), and
// prototypeProfile sets the explicit SkipLeaderStakeThresholdCheck override.
func newCoeffGuardLedger(
	t *testing.T,
	tb *testBlockResult,
	cfg *cardano.CardanoNodeConfig,
	prototypeProfile bool,
) *LedgerState {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: "",
	})
	require.NoError(t, err)
	// The set is open before the fixture seeds it, so the seeds are
	// LedgerDB state rather than rows of an earlier release's store.
	OpenLiveSetForTest(t, db)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)

	ls := &LedgerState{
		db: db,
		epochCache: []models.Epoch{
			{
				EpochId:       5,
				StartSlot:     0,
				LengthInSlots: 1_000_000,
				Nonce:         tb.epochNonce,
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig:             cfg,
			SkipLeaderStakeThresholdCheck: prototypeProfile,
			Logger: slog.New(
				slog.NewTextHandler(io.Discard, nil),
			),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	return ls
}

// newZeroCoeffGenesisCfg returns a Shelley genesis with activeSlotsCoeff
// explicitly 0. big.Rat.SetString("0") gives Sign()==0, which the guard must
// catch: a zero coefficient produces a zero threshold, under which no VRF
// output is ever below the threshold.
func newZeroCoeffGenesisCfg(t testing.TB) *cardano.CardanoNodeConfig {
	t.Helper()
	zeroCoeffJSON := completeTestShelleyGenesisJSON(t, map[string]any{
		"activeSlotsCoeff":  0.05,
		"securityParam":     432,
		"slotsPerKESPeriod": 129600,
		"maxKESEvolutions":  testMaxKESEvolutions,
		"systemStart":       "2022-10-25T00:00:00Z",
	}, nil)
	cfg := &cardano.CardanoNodeConfig{}
	require.NoError(
		t,
		completeTestShelleyGenesis(cfg).LoadShelleyGenesisFromReader(strings.NewReader(zeroCoeffJSON)),
	)
	cfg.ShelleyGenesis().ActiveSlotsCoeff = cbor.Rat{Rat: big.NewRat(0, 1)}
	return cfg
}

// TestVerifyBlockLeaderEligibility_MissingActiveSlotsCoeffRejects verifies that
// an unavailable active slot coefficient (Shelley genesis not loaded) rejects
// the block on a standard profile. The coefficient is an input to the
// leadership threshold, so without it eligibility cannot be evaluated at all;
// accepting the block anyway admits an unverified producer.
func TestVerifyBlockLeaderEligibility_MissingActiveSlotsCoeffRejects(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{34}, 0, tamperNone)
	ls := newCoeffGuardLedger(t, tb, nil, false)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err, "unevaluable eligibility must not be accepted")
	assert.Contains(t, err.Error(), "active slot coefficient")
}

// TestVerifyBlockLeaderEligibility_ZeroActiveSlotsCoeffRejects covers the same
// guard for a genesis that loads but carries activeSlotsCoeff=0.
func TestVerifyBlockLeaderEligibility_ZeroActiveSlotsCoeffRejects(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{36}, 0, tamperNone)
	ls := newCoeffGuardLedger(t, tb, newZeroCoeffGenesisCfg(t), false)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err, "a zero coefficient must not be accepted")
	assert.Contains(t, err.Error(), "active slot coefficient")
}

// TestVerifyBlockLeaderEligibility_MissingActiveSlotsCoeffPrototypeAccepts
// pins the one configuration that may still bypass the check. An explicit
// SkipLeaderStakeThresholdCheck override already trusts stake-derived
// threshold failures; an unevaluable threshold is bypassed under the same
// override and nowhere else.
func TestVerifyBlockLeaderEligibility_MissingActiveSlotsCoeffPrototypeAccepts(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{34}, 0, tamperNone)
	ls := newCoeffGuardLedger(t, tb, nil, true)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	assert.NoError(t, err, "explicit override keeps its documented bypass")
}

// TestVerifyBlockLeaderEligibility_ZeroActiveSlotsCoeffPrototypeAccepts is the
// zero-coefficient half of the explicit override.
func TestVerifyBlockLeaderEligibility_ZeroActiveSlotsCoeffPrototypeAccepts(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{36}, 0, tamperNone)
	ls := newCoeffGuardLedger(t, tb, newZeroCoeffGenesisCfg(t), true)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	assert.NoError(t, err, "explicit override keeps its documented bypass")
}

// seedZeroTotalActiveStakeSummary marks the epoch's mark aggregate ready at
// zero. GetTotalActiveStake prefers a ready epoch_summary over summing the
// pool rows, so this reproduces the inconsistency the guard is about: the
// producing pool holds stake, yet the network-wide denominator reads zero.
func seedZeroTotalActiveStakeSummary(
	t *testing.T,
	db *database.Database,
	epoch uint64,
) {
	t.Helper()
	require.NoError(
		t,
		seedDB(t, db).SaveEpochSummary(epochSummary(epoch, 0), nil),
	)
}

// TestVerifyBlockLeaderEligibility_ZeroTotalActiveStakeRejects verifies that a
// zero total active stake rejects rather than accepting the block. The pool
// row carries stake, so this is a storage or computation gap in dingo's own
// aggregate, not a genuinely empty network — and the threshold's denominator
// is unusable either way.
func TestVerifyBlockLeaderEligibility_ZeroTotalActiveStakeRejects(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{37}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
	seedZeroTotalActiveStakeSummary(t, db, 4)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err, "a zero stake denominator must not be accepted")
	assert.Contains(t, err.Error(), "total active stake")
	// Classified as an unavailable snapshot so header verification running
	// ahead of the ledger apply cursor can defer instead of rejecting.
	assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
}

// TestVerifyBlockLeaderEligibility_ZeroTotalActiveStakePrototypeAccepts pins
// the explicit override for the stake half of the guard.
func TestVerifyBlockLeaderEligibility_ZeroTotalActiveStakePrototypeAccepts(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{37}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.config.SkipLeaderStakeThresholdCheck = true
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
	seedZeroTotalActiveStakeSummary(t, db, 4)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	assert.NoError(t, err, "explicit override keeps its documented bypass")
}

// TestVerifyBlockHeaderCryptoBeforeApplyDefersZeroTotalActiveStake verifies
// that the new rejection does not break blockfetch header verification during
// catch-up: while the ledger apply cursor is behind the block, a missing
// aggregate defers, and it only becomes a rejection once the cursor has
// caught up.
func TestVerifyBlockHeaderCryptoBeforeApplyDefersZeroTotalActiveStake(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{38}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	seedBlockPoolRegistration(t, db, tb.block)
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
	seedZeroTotalActiveStakeSummary(t, db, 4)

	ls.currentTip.Point.Slot = tb.block.SlotNumber() - 1
	ls.publishSnapshotsLocked()

	err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(), tb.block, true, true,
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, errHeaderVerificationDeferred)
	assert.Contains(t, err.Error(), "leader stake snapshot state")

	err = ls.verifyBlockHeaderCryptoWithEpochAdvance(
		t.Context(),
		tb.block,
		true,
		false,
	)
	require.Error(t, err)
	assert.NotErrorIs(t, err, errHeaderVerificationDeferred)
	assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
}

// newImportedActiveLedger builds a ledger positioned inside a Mithril-imported
// epoch, so leaderEligibilityStake takes the imported active-distribution
// branch rather than the rotated mark snapshot.
func newImportedActiveLedger(
	t *testing.T,
	tb *testBlockResult,
) (*LedgerState, *database.Database) {
	t.Helper()
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	if tb.block.slot <= 1 {
		// Slot 0 disables the Mithril boundary sentinel; move the mock
		// block past it. This test exercises stake-source selection, not
		// VRF proof input.
		tb.block.slot = 2
	}
	ls.currentEpoch = models.Epoch{
		EpochId:       5,
		StartSlot:     0,
		LengthInSlots: 1_000_000,
		Nonce:         tb.epochNonce,
	}
	ls.mithrilLedgerSlot = tb.block.slot - 1
	ls.publishSnapshotsLocked()
	return ls, db
}

// TestVerifyBlockLeaderEligibility_ImportedActiveZeroDenominatorIsUnavailable
// verifies that a pool row carrying stake with a zero stake denominator is
// classified as an unavailable snapshot. The denominator is the threshold's
// divisor, so its absence means eligibility cannot be evaluated — a storage
// gap in the import, not a statement that the pool is ineligible.
func TestVerifyBlockLeaderEligibility_ImportedActiveZeroDenominatorIsUnavailable(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{39}, 0, tamperNone)
	ls, db := newImportedActiveLedger(t, tb)
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshotOfType(
		t,
		db,
		5,
		models.PoolStakeSnapshotTypeActive,
		poolKeyHash[:],
		1_000_000_000,
		0,
	)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
	assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
}

// TestVerifyBlockLeaderEligibility_ImportedActiveEmptyDistributionIsUnavailable
// covers an imported epoch with no active rows at all. cardano-ledger's
// nesPd is always populated, so an empty one is dingo-side incompleteness.
func TestVerifyBlockLeaderEligibility_ImportedActiveEmptyDistributionIsUnavailable(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{40}, 0, tamperNone)
	ls, _ := newImportedActiveLedger(t, tb)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing from active pool distribution")
	assert.ErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
}

// TestVerifyBlockLeaderEligibility_ImportedActivePoolAbsentStaysHardRejection
// is the negative case that keeps the classification honest: when the imported
// distribution is populated and this pool is simply not in it, the answer is
// authoritative. That is cardano-ledger's VRFKeyUnknown and must stay a
// rejection, not become a deferrable "snapshot unavailable".
func TestVerifyBlockLeaderEligibility_ImportedActivePoolAbsentStaysHardRejection(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{41}, 0, tamperNone)
	ls, db := newImportedActiveLedger(t, tb)
	otherPool := make([]byte, 28)
	otherPool[0] = 0xAB
	seedPoolStakeSnapshotOfType(
		t,
		db,
		5,
		models.PoolStakeSnapshotTypeActive,
		otherPool,
		1_000_000_000,
		1_000_000_000,
	)

	err := ls.verifyBlockLeaderEligibility(tb.block, 5)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing from active pool distribution")
	assert.NotErrorIs(t, err, errLeaderStakeSnapshotUnavailable)
}

// seedLiveStakeCredential seeds one stake credential holding totalStake in a
// live UTxO, delegated to poolKeyHash. A nil poolKeyHash leaves the account
// registered but undelegated. Unlike seedLiveDelegatedPoolStake it registers
// no pool, so the caller controls the delegation target independently of the
// pool set.
func seedLiveStakeCredential(
	t *testing.T,
	db *database.Database,
	stakingKey []byte,
	poolKeyHash []byte,
	totalStake uint64,
	slot uint64,
	discriminator byte,
) {
	t.Helper()
	require.Len(t, stakingKey, 28)
	ls := seedLedgerOf(t, db)
	require.NoError(t, seedCreateAccount(
		t, db, t.Context(), nil, &models.Account{
			StakingKey: stakingKey,
			Pool:       poolKeyHash,
			AddedSlot:  slot,
			Active:     true,
		},
	))

	txId := make([]byte, 32)
	copy(txId, stakingKey)
	txId[28] = discriminator
	txId[31] = discriminator + 1
	seedTestStakedOutput(
		t, ls, txId, uint32(discriminator), stakingKey, totalStake,
	)
}

// eligibilityDenominatorFixture is the shared shape for the mark-snapshot
// denominator tests below. The producer holds a small stake and each other
// bucket holds a stake eleven orders of magnitude larger, so a denominator
// that admits one bucket drives the producer's sigma to ~1e-12 and its VRF
// threshold to essentially zero. The epoch layout puts the block in epoch 5,
// so leader election reads mark[praos.StakeSnapshotEpoch(5)] = mark[4],
// captured at epoch 4's boundary minus one.
type eligibilityDenominatorFixture struct {
	ls            *LedgerState
	db            *database.Database
	block         *testBlockResult
	producer      []byte
	snapshotEpoch uint64
	boundarySlot  uint64
	snapshotSlot  uint64
	producerStake uint64
}

func newEligibilityDenominatorFixture(
	t *testing.T,
	seed byte,
) *eligibilityDenominatorFixture {
	t.Helper()
	tb := createTestBlock(t, [32]byte{seed}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.epochCache = []models.Epoch{
		{EpochId: 3, StartSlot: 300, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 4, StartSlot: 400, LengthInSlots: 100, Nonce: tb.epochNonce},
		{EpochId: 5, StartSlot: 500, LengthInSlots: 100, Nonce: tb.epochNonce},
	}
	// Past the mark capture slot, so the mark reads as live-computed rather
	// than Mithril-reconstructed and the threshold is enforced, not skipped.
	ls.mithrilLedgerSlot = ls.epochCache[1].StartSlot + 50
	tb.block.slot = ls.epochCache[2].StartSlot + 50
	seedEligibilityEpochs(t, db, append([]models.Epoch{
		{EpochId: 2, StartSlot: 200, LengthInSlots: 100},
	}, ls.epochCache...))

	producer := tb.block.IssuerVkey().Hash()
	f := &eligibilityDenominatorFixture{
		ls:            ls,
		db:            db,
		block:         tb,
		producer:      producer[:],
		snapshotEpoch: 4,
		boundarySlot:  ls.epochCache[1].StartSlot,
		snapshotSlot:  ls.epochCache[1].StartSlot - 1,
		producerStake: 1_000_000,
	}
	// The whole legitimately eligible stake: the producer's own delegator.
	seedLiveDelegatedPoolStake(
		t, db, f.producer, f.producerStake, f.snapshotSlot, 1,
	)
	return f
}

// capture runs the real epoch-boundary snapshot manager over the seeded live
// state, so the mark rows and the epoch_summary.total_active_stake that
// GetTotalActiveStake prefers are computed rather than injected.
func (f *eligibilityDenominatorFixture) capture(t *testing.T) {
	t.Helper()
	captureLiveMarkSnapshot(
		t, f.db, f.snapshotEpoch, f.boundarySlot, f.snapshotSlot, f.producer,
	)
	snapshot, err := seedDB(t, f.db).GetPoolStakeSnapshot(
		f.snapshotEpoch,
		models.PoolStakeSnapshotTypeMark,
		f.producer,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	require.False(t, f.ls.shouldSkipPostMithrilMarkEligibilityWithCache(
		snapshot, f.snapshotEpoch, f.ls.epochCacheSnapshot(),
	), "the mark must be enforced for this test to mean anything")
	f.ls.publishSnapshotsLocked()
}

func (f *eligibilityDenominatorFixture) totalActiveStake(
	t *testing.T,
) uint64 {
	t.Helper()
	total, err := seedDB(t, f.db).GetTotalActiveStake(
		f.snapshotEpoch,
		models.PoolStakeSnapshotTypeMark,
		nil,
	)
	require.NoError(t, err)
	return total
}

// TestVerifyBlockLeaderEligibility_DenominatorExcludesUndelegatedStake pins
// the delegation half of the leader-threshold denominator through the real
// leadership path.
//
// cardano-ledger's ssTotalActiveStake sums ssActiveStake, which
// resolveActiveInstantStakeCredentials builds from registered credentials whose
// stake-pool delegation is Just a pool id. A registered credential with no
// delegation contributes nothing, so its stake must stay out of the
// denominator; counting it would shrink every pool's sigma and reject canonical
// blocks at a thin margin.
//
// Note this is a delegation test, not a pool-liveness test: the reference does
// not require the delegated-to pool to be registered, so a dangling delegation
// is deliberately not asserted here.
func TestVerifyBlockLeaderEligibility_DenominatorExcludesUndelegatedStake(
	t *testing.T,
) {
	t.Parallel()

	const undelegatedStake = uint64(400_000_000_000_000_000)
	f := newEligibilityDenominatorFixture(t, 60)

	seedLiveStakeCredential(
		t, f.db, eligibilityCred28(0x71), nil, undelegatedStake,
		f.snapshotSlot, 2,
	)

	f.capture(t)

	assert.Equal(t, f.producerStake, f.totalActiveStake(t),
		"a registered credential with no delegation must not be counted")

	require.NoError(t, f.ls.verifyBlockLeaderEligibility(f.block.block, 5),
		"a canonical block from the only delegated-to pool must be accepted")
}

// TestVerifyBlockLeaderEligibility_DenominatorExcludesReapedDelegation pins
// the reaped-pool delegation exclusion from the leader-eligibility
// denominator in a unit test.
//
// cardano-ledger's POOLREAP domain-restricts the delegation map by the reaped
// pools (delegations ⋫ retired, Shelley spec Fig. 41), so a reaped pool's
// delegators end up with no delegation at all and drop out of ssActiveStake.
// Dingo refunded the deposit and left the delegations in place. That stays
// invisible while the pool is absent from the query-derived active pool set,
// and surfaces the moment the same pool re-registers: the stale rows rejoin the
// distribution, the total active stake exceeds the network's, and every other
// pool's threshold comes out too small.
//
// On Preview that put 1001812732483 lovelace — one delegator Koios reports as
// delegated_pool: null — into the epoch-19 mark total, 0.285% too much, and
// rejected the canonical block at slot 1730450 by a margin of -0.000565555.
//
// The re-registration is what makes this observable, so the test performs it:
// at the snapshot slot the reaped pool is registered and active again, and the
// only question left is whether its pre-reap delegation survived.
func TestVerifyBlockLeaderEligibility_DenominatorExcludesReapedDelegation(
	t *testing.T,
) {
	t.Parallel()

	const staleStake = uint64(400_000_000_000_000_000)
	f := newEligibilityDenominatorFixture(t, 61)

	// Registered at slot 100, retiring at epoch 3 (recorded at slot 200).
	// The reward account is left unregistered so the deposit refund cannot
	// land in an account that feeds the denominator.
	reaped := eligibilityCred28(0x72)
	fxRetiringPool(
		t, f.db, reaped, eligibilityCred28(0x73), 500, 100, 3, 200,
	)
	// The delegator that POOLREAP must detach.
	seedLiveStakeCredential(
		t, f.db, eligibilityCred28(0x74), reaped, staleStake, 150, 3,
	)
	require.NoError(t, seedDB(t, f.db).SetNetworkState(1_000, 5_000, 50, nil))

	// The epoch-3 boundary: POOLREAP reaps the pool and must clear the
	// delegation with it.
	runApplyPoolRetirements(t, f.ls, f.db, 3, f.ls.epochCache[0].StartSlot)

	// The pool re-registers after the reap and is active again at the
	// snapshot slot, so nothing but a cleared delegation keeps its former
	// delegator out of the mark total.
	require.NoError(t, fxImportPool(
		t, f.db, t.Context(), nil,
		&models.Pool{PoolKeyHash: reaped},
		&models.PoolRegistration{
			PoolKeyHash:   reaped,
			RewardAccount: eligibilityCred28(0x73),
			AddedSlot:     320,
		},
	))
	active, err := seedDB(t, f.db).GetActivePoolKeyHashesAtSlot(
		f.snapshotSlot, nil,
	)
	require.NoError(t, err)
	require.Contains(
		t,
		hexPoolSet(active),
		hex.EncodeToString(reaped),
		"the re-registered pool must be active again, or this test proves nothing",
	)

	f.capture(t)

	assert.Equal(t, f.producerStake, f.totalActiveStake(t),
		"a delegation cleared by POOLREAP must not return with the pool")

	require.NoError(t, f.ls.verifyBlockLeaderEligibility(f.block.block, 5),
		"the canonical block must be accepted once the stale stake is gone")
}

// TestVerifyBlockLeaderEligibility_DenominatorIncludesEligibleStake is the
// negative half of the two tests above: the same fixture, with the stake
// delegated to a registered, non-retired pool instead. That stake belongs in
// the denominator, so the producer genuinely holds a negligible share and its
// block must still be rejected.
//
// Without this case both tests above would pass on a denominator that excluded
// everything, including stake it must count.
func TestVerifyBlockLeaderEligibility_DenominatorIncludesEligibleStake(
	t *testing.T,
) {
	t.Parallel()

	const eligibleStake = uint64(400_000_000_000_000_000)
	f := newEligibilityDenominatorFixture(t, 62)

	seedLiveDelegatedPoolStake(
		t, f.db, eligibilityCred28(0x75), eligibleStake, f.snapshotSlot, 5,
	)

	f.capture(t)

	assert.Equal(t, f.producerStake+eligibleStake, f.totalActiveStake(t),
		"stake delegated to a registered pool must be counted")

	err := f.ls.verifyBlockLeaderEligibility(f.block.block, 5)
	require.Error(t, err, "an ineligible producer must still be rejected")
}

func eligibilityCred28(b byte) []byte {
	out := make([]byte, 28)
	for i := range out {
		out[i] = b
	}
	return out
}

func hexPoolSet(hashes [][]byte) []string {
	out := make([]string, 0, len(hashes))
	for _, h := range hashes {
		out = append(out, hex.EncodeToString(h))
	}
	return out
}

// TestPrunePoolSnapshotsWithRetentionFloor_FloorReadIsAtomic covers concurrent
// deferred-header admission during retention cleanup. Eviction and floor
// selection share one lock acquisition so the floor represents a coherent
// view of the deferred set. Pruning runs after releasing the lock to avoid
// inverting the lock order. The next pass recomputes the floor for headers
// admitted during the prune.
func TestPrunePoolSnapshotsWithRetentionFloor_FloorReadIsAtomic(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{63}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	// Map slots to epochs 11 (snapshot 10) and 14 (snapshot 13).
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     1_100,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       12,
			StartSlot:     1_200,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       13,
			StartSlot:     1_300,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       14,
			StartSlot:     1_400,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
	}
	ls.publishSnapshotsLocked()

	// One header is already deferred at epoch 14 (needs snapshot 13) when the
	// guard runs.
	ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: 1_450, Hash: []byte{0x14}}, ouroboros.ConnectionId{})

	pruneStarted := make(chan struct{})
	admitted := make(chan struct{})
	// Admit an epoch-11 header (needs snapshot 10) DURING prune. Because the
	// guard has already released the lock before calling prune, this admission
	// proceeds concurrently -- it does not (and must not) deadlock against the
	// guard, and it does not retroactively lower this pass's boundary.
	go func() {
		<-pruneStarted
		ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}, ouroboros.ConnectionId{})
		close(admitted)
	}()

	var seenBefore uint64
	err := ls.PrunePoolSnapshotsWithRetentionFloor(
		25,
		0,
		func(before uint64) error {
			seenBefore = before
			close(pruneStarted)
			// Let the concurrent admission land while prune runs. On the old
			// (buggy) code the admission would block on the still-held mutex and
			// this receive would deadlock; on the fixed code it completes.
			testutil.RequireReceive(
				t,
				admitted,
				testutil.AsyncWait,
				"concurrent admission blocked while the guard was pruning (lock-order inversion, issue #3717)",
			)
			return nil
		},
	)
	require.NoError(t, err)

	// The floor this invocation pruned to reflects only the epoch-14 header
	// present when the guard took the lock (snapshot 13), NOT the epoch-11
	// header admitted during prune: the boundary is a coherent read, never a
	// mix of pre- and post-lock state.
	assert.Equal(t, uint64(13), seenBefore)

	// The concurrently-admitted header is now visible; the next cleanup pass
	// pins the lower floor (snapshot 10), so no needed snapshot is lost for good.
	floor, ok := ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok)
	assert.Equal(t, uint64(10), floor)

	var nextBefore uint64
	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(
		25,
		0,
		func(before uint64) error {
			nextBefore = before
			return nil
		},
	))
	assert.Equal(
		t,
		uint64(10),
		nextBefore,
		"next pass pins the floor of the concurrently-admitted header",
	)
}

// TestPrunePoolSnapshotsWithRetentionFloor_RealPruneNoDeadlock is the lock-order
// inversion regression guard. Unlike
// the other guard tests -- which pass a stub prune that opens no transaction and
// so cannot catch the bug -- this passes a REAL prune that opens the single
// sqlite write connection via db.Transaction(true), exactly as
// cleanupOldSnapshots' prunePoolSnapshots does. A second goroutine reproduces
// the block-apply order: hold that write connection, THEN take
// deferredHeaderValidationMu (as ledgerProcessBlock -> verifyDeferredBlockHeaderState
// -> consumeDeferredHeaderValidation does inside its write txn).
//
// The two lock orders:
//   - guard:  deferredHeaderValidationMu  THEN  write connection (prune)
//   - apply:  write connection            THEN  deferredHeaderValidationMu
//
// If the guard holds the mutex across prune (the pre-fix code), prune blocks
// acquiring the single write connection the apply goroutine holds, while the
// apply goroutine blocks acquiring the mutex the guard holds: deadlock. WITHOUT
// the fix this test times out (go test -timeout dumps the two inverted stacks);
// WITH the fix the guard releases the mutex before prune, the apply goroutine
// takes the mutex and releases the connection, and prune completes.
func TestPrunePoolSnapshotsWithRetentionFloor_RealPruneNoDeadlock(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{73}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     1_100,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       12,
			StartSlot:     1_200,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       13,
			StartSlot:     1_300,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       14,
			StartSlot:     1_400,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
	}
	ls.publishSnapshotsLocked()

	// A deferred header so the guard does a real floor computation under the
	// lock, and so consume has a marker to clear on the apply side.
	deferred := ocommon.Point{Slot: 1_450, Hash: []byte{0x14}}
	ls.markDeferredHeaderValidationFrom(deferred, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(deferred))

	connHeld := make(chan struct{})
	pruneReached := make(chan struct{})
	applyDone := make(chan struct{})

	// Apply-side order: hold the single write connection, THEN take the
	// deferred-header mutex via consumeDeferredHeaderValidation.
	go func() {
		applyTxn := ls.db.Transaction(
			context.Background(),
			true,
		) // acquires the single write conn
		close(connHeld)
		// Wait until the guard is inside prune (mutex-then-conn on the buggy
		// path) before contending for the mutex, so the inversion is forced.
		<-pruneReached
		ls.consumeDeferredHeaderValidation(deferred) // needs the mutex
		_ = applyTxn.Rollback()                      // release the write conn
		close(applyDone)
	}()

	<-connHeld // apply goroutine now holds the single write connection

	guardDone := make(chan error, 1)
	go func() {
		guardDone <- ls.PrunePoolSnapshotsWithRetentionFloor(
			25,
			0,
			func(before uint64) error {
				// REAL prune: open the single write connection like production
				// (cleanupOldSnapshots' prunePoolSnapshots).
				close(pruneReached)
				poolTxn := ls.db.Transaction(context.Background(), true) // blocks until apply releases it
				defer func() { _ = poolTxn.Rollback() }()
				return ls.ledgerDB().DeletePoolStakeSnapshotsBeforeEpoch(
					before,
					poolTxn,
				)
			},
		)
	}()

	// With the fix both goroutines complete promptly; without it they deadlock
	// on the single write connection and these receives time out.
	testutil.RequireReceive(
		t,
		applyDone,
		testutil.AsyncWait,
		"apply goroutine blocked taking the mutex while holding the write connection (lock-order inversion, issue #3717)",
	)
	err := testutil.RequireReceive(
		t,
		guardDone,
		testutil.AsyncWait,
		"retention guard blocked opening the write connection while holding the mutex (lock-order inversion, issue #3717)",
	)
	require.NoError(t, err)
}

// TestPrunePoolSnapshotsWithRetentionFloor_UnmappableRetainsAll is the
// regression guard for the unmappable-deferred-slot case.
// While a deferred header's slot cannot yet be mapped to an epoch, the guard
// must retain ALL pool snapshots (prune boundary 0) so the snapshot the header
// will need once the epoch cache advances is not pruned in the meantime and the
// header driven into a defer loop. Once the mapping is published, normal floor
// pruning resumes.
func TestPrunePoolSnapshotsWithRetentionFloor_UnmappableRetainsAll(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{64}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	// Default cache (epoch 5, slots [0, 1_000_000)) does NOT cover the deferred
	// slot, so it is initially unmappable.
	const deferredSlot = uint64(50_000_000)
	ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: deferredSlot, Hash: []byte{0xAB}}, ouroboros.ConnectionId{})

	// Seed mark snapshots for epochs 0..28.
	dummyPool := bytes.Repeat([]byte{0xEE}, lcommon.Blake2b224Size)
	for epoch := uint64(0); epoch <= 28; epoch++ {
		seedPoolStakeSnapshot(t, db, epoch, dummyPool, 1_000_000_000)
	}
	deleteBelow := func(before uint64) error {
		return seedDB(t, db).DeletePoolStakeSnapshotsBeforeEpoch(before, nil)
	}

	// Unmappable: the guard must hand prune boundary 0 (retain everything).
	var seenBefore uint64
	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(
		25,
		0,
		func(before uint64) error {
			seenBefore = before
			return deleteBelow(before)
		},
	))
	assert.Equal(
		t,
		uint64(0),
		seenBefore,
		"unmappable deferred slot must force retain-all",
	)
	for epoch := uint64(0); epoch <= 28; epoch++ {
		snaps, err := seedDB(t, db).GetPoolStakeSnapshotsByEpoch(
			epoch, models.PoolStakeSnapshotTypeMark, nil,
		)
		require.NoError(t, err)
		require.Len(
			t,
			snaps,
			1,
			"epoch %d must be retained while the deferred slot is unmappable",
			epoch,
		)
	}

	// Publish an epoch mapping so the deferred slot resolves to epoch 22
	// (snapshot 21). Normal floor pruning resumes.
	// Contiguous rows: a numeric gap would be an empty-epoch jump, whose
	// blocks are elected by the distribution frozen before it.
	ls.epochCache = []models.Epoch{{
		EpochId:       5,
		StartSlot:     0,
		LengthInSlots: 1_000_000,
		Nonce:         tb.epochNonce,
	}}
	for id := uint64(6); id < 22; id++ {
		ls.epochCache = append(ls.epochCache, models.Epoch{
			EpochId:       id,
			StartSlot:     id * 1_000_000,
			LengthInSlots: 1_000_000,
			Nonce:         tb.epochNonce,
		})
	}
	ls.epochCache = append(ls.epochCache, models.Epoch{
		EpochId:       22,
		StartSlot:     49_000_000,
		LengthInSlots: 2_000_000,
		Nonce:         tb.epochNonce,
	})
	ls.publishSnapshotsLocked()

	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(
		25,
		0,
		func(before uint64) error {
			seenBefore = before
			return deleteBelow(before)
		},
	))
	assert.Equal(
		t,
		uint64(21),
		seenBefore,
		"mappable deferred slot pins at StakeSnapshotEpoch(22)=21",
	)
	for epoch := range uint64(21) {
		snaps, err := seedDB(t, db).GetPoolStakeSnapshotsByEpoch(
			epoch, models.PoolStakeSnapshotTypeMark, nil,
		)
		require.NoError(t, err)
		require.Empty(
			t,
			snaps,
			"epoch %d below the pinned floor must be pruned",
			epoch,
		)
	}
	for epoch := uint64(21); epoch <= 28; epoch++ {
		snaps, err := seedDB(t, db).GetPoolStakeSnapshotsByEpoch(
			epoch, models.PoolStakeSnapshotTypeMark, nil,
		)
		require.NoError(t, err)
		require.Len(
			t,
			snaps,
			1,
			"epoch %d at/above the pinned floor must be retained",
			epoch,
		)
	}
}

// deferredMarkerCount returns the persisted marker count.
func deferredMarkerCount(t *testing.T, db *database.Database) int {
	t.Helper()
	keys, err := db.ListDeferredHeaderMarkers()
	require.NoError(t, err)
	return len(keys)
}

// TestBoundDeferredHeaderValidationWhileAppliedTipStalls drives deferred
// headers far past the applied tip, which never advances, and requires the
// in-memory set and the persisted markers to stay within the cap. An evicted
// block must still get full header verification at apply, including after a
// restart.
func TestBoundDeferredHeaderValidationWhileAppliedTipStalls(t *testing.T) {
	t.Parallel()

	const cap = 8
	tb := createTestBlock(t, [32]byte{65}, 0, tamperVRFProof)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.maxDeferredHeaderMarkers = cap
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
	blockPoint := ocommon.NewPoint(
		tb.block.SlotNumber(),
		tb.block.Hash().Bytes(),
	)

	for i := range uint64(4 * cap) {
		point := ocommon.NewPoint(
			tb.block.SlotNumber()+i,
			append([]byte{byte(i)}, tb.block.Hash().Bytes()...),
		)
		if i == 0 {
			point = blockPoint
		}
		ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
		require.NoError(t, ls.persistDeferredHeaderValidation(point))
		require.NoError(t, ls.boundDeferredHeaderValidation())

		ls.deferredHeaderValidationMu.Lock()
		inMemory := len(ls.deferredHeaderValidation)
		ls.deferredHeaderValidationMu.Unlock()
		require.LessOrEqual(t, inMemory, cap)
		require.LessOrEqual(t, deferredMarkerCount(t, db), cap)
	}

	// The block's marker was evicted; apply must still reject its bad VRF.
	for _, restart := range []bool{false, true} {
		if restart {
			ls.deferredHeaderValidationMu.Lock()
			ls.deferredHeaderValidation = nil
			ls.deferredHeaderValidationFloor = 0
			ls.deferredHeaderValidationMu.Unlock()
			require.NoError(t, ls.repopulateDeferredHeaderValidation())
		}
		err := ls.verifyDeferredBlockHeaderState(
			context.Background(),
			nil,
			blockPoint,
			tb.block,
		)
		require.Error(t, err, "restart=%v", restart)
		var hve *headerValidationError
		assert.ErrorAs(t, err, &hve)
	}
}

func TestConcurrentDeferredHeaderBoundsKeepPersistedFloorCurrent(
	t *testing.T,
) {
	t.Parallel()

	const markerCap = 4
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }

	store := &deferredFloorWriteGateStore{
		firstFloorWrite:  make(chan string, 1),
		secondFloorWrite: make(chan string, 1),
		releaseFirst:     releaseFirst,
	}
	db, err := dbtest.NewDatabase(
		t, &database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	ls := newEligibilityTestLedgerOnDB(
		t,
		make([]byte, 32),
		db,
	)
	store.LedgerDB = ls.ledgerDB()
	ls.ldb = store
	t.Cleanup(release)
	ls.maxDeferredHeaderMarkers = markerCap
	for _, slot := range []uint64{0, 50, 60, 70, 80} {
		point := ocommon.Point{Slot: slot, Hash: []byte{byte(slot + 1)}}
		ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
		require.NoError(t, ls.persistDeferredHeaderValidation(point))
	}

	firstDone := make(chan error, 1)
	go func() { firstDone <- ls.boundDeferredHeaderValidation() }()
	firstFloor := testutil.RequireReceive(
		t,
		store.firstFloorWrite,
		testutil.AsyncWait,
		"first bound should persist its floor",
	)
	require.Equal(t, "51", firstFloor)

	newlyDeferred := ocommon.Point{Slot: 52, Hash: []byte{0x53}}
	ls.markDeferredHeaderValidationFrom(newlyDeferred, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(newlyDeferred))

	secondStarted := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		close(secondStarted)
		secondDone <- ls.boundDeferredHeaderValidation()
	}()
	testutil.RequireReceive(
		t,
		secondStarted,
		testutil.AsyncWait,
		"second bound should start while the first floor write is blocked",
	)
	require.Never(
		t,
		func() bool {
			select {
			case <-store.secondFloorWrite:
				return true
			default:
				return false
			}
		},
		100*time.Millisecond,
		10*time.Millisecond,
		"concurrent bound must wait for the earlier durable floor write",
	)
	release()
	require.NoError(t, testutil.RequireReceive(
		t,
		firstDone,
		testutil.AsyncWait,
		"first bound should finish after its floor write is released",
	))
	require.NoError(t, testutil.RequireReceive(
		t,
		secondDone,
		testutil.AsyncWait,
		"second bound should finish after the first bound",
	))

	storedFloor, found, err := db.DeferredHeaderFloor()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(51), storedFloor)
	ls.deferredHeaderValidationMu.Lock()
	inMemoryFloor := ls.deferredHeaderValidationFloor
	ls.deferredHeaderValidationMu.Unlock()
	require.Equal(t, uint64(51), inMemoryFloor)

	restarted := &LedgerState{
		db:                       db,
		maxDeferredHeaderMarkers: markerCap,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, restarted)
	require.NoError(t, restarted.repopulateDeferredHeaderValidation())
	required, _, err := restarted.deferredHeaderValidationRequired(
		newlyDeferred,
	)
	require.NoError(t, err)
	require.True(t, required)
}

func TestRepopulateDeferredHeaderValidationEnforcesMarkerCap(t *testing.T) {
	t.Parallel()

	const markerCap = 4
	tb := createTestBlock(t, [32]byte{71}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	ls.maxDeferredHeaderMarkers = markerCap
	points := make([]ocommon.Point, 5)
	for i := range points {
		points[i] = ocommon.Point{
			Slot: uint64(i + 1),
			Hash: []byte{byte(i + 1)},
		}
		require.NoError(
			t,
			ls.persistDeferredHeaderValidation(points[i]),
		)
	}

	// Startup must return with a bounded set and a floor covering every
	// persisted marker it removed.
	require.NoError(t, ls.repopulateDeferredHeaderValidation())
	ls.deferredHeaderValidationMu.Lock()
	count := len(ls.deferredHeaderValidation)
	floor := ls.deferredHeaderValidationFloor
	ls.deferredHeaderValidationMu.Unlock()
	require.LessOrEqual(t, count, markerCap)
	require.Equal(t, 3, deferredMarkerCount(t, db))
	require.Equal(t, uint64(3), floor)
	required, _, err := ls.deferredHeaderValidationRequired(points[1])
	require.NoError(t, err)
	require.True(t, required, "evicted slot must be covered by the floor")
}

// TestDeferredHeaderFloorSkipsMithrilCoveredSlots pins that the eviction floor
// does not demand header crypto for slots a Mithril snapshot already covers.
func TestDeferredHeaderFloorSkipsMithrilCoveredSlots(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{66}, 0, tamperVRFProof)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.mithrilLedgerSlot = tb.block.SlotNumber()
	ls.deferredHeaderValidationFloor = tb.block.SlotNumber() + 100
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())

	require.NoError(
		t,
		ls.verifyDeferredBlockHeaderState(
			context.Background(),
			nil,
			point,
			tb.block,
		),
	)
}

// TestRepopulateDeferredHeaderValidation is the restart-durability regression
// guard. Deferred-header markers persisted before a
// restart must be reloaded into the in-memory set so the retention floor
// covers them on the first post-restart cleanup, instead of the set starting
// empty and the needed snapshot being pruned.
func TestRepopulateDeferredHeaderValidation(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{70}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     1_100,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       12,
			StartSlot:     1_200,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       13,
			StartSlot:     1_300,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       14,
			StartSlot:     1_400,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
	}
	ls.publishSnapshotsLocked()

	// Persist two markers as a pre-restart node would, WITHOUT touching the
	// in-memory map (simulating the post-restart empty set).
	p11 := ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}
	p14 := ocommon.Point{Slot: 1_450, Hash: []byte{0x14}}
	require.NoError(t, ls.persistDeferredHeaderValidation(p11))
	require.NoError(t, ls.persistDeferredHeaderValidation(p14))

	// Empty in-memory set: no pin yet.
	if _, ok := ls.OldestRequiredSnapshotEpoch(); ok {
		t.Fatalf("expected no pin before repopulation")
	}

	// Repopulate from persisted markers (as LedgerState.Start does).
	require.NoError(t, ls.repopulateDeferredHeaderValidation())

	floor, ok := ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok, "repopulated markers must produce a retention pin")
	assert.Equal(t, uint64(10), floor, "floor = StakeSnapshotEpoch(11)")
}

// TestRepopulateDeferredHeaderValidation_FailsClosedOnScanError is the
// regression guard for the swallowed marker-scan failure. If the
// persisted-marker scan fails at startup and the error is swallowed, the
// in-memory deferred set stays empty, the retention floor does not cover
// pre-restart deferred headers, and the first post-restart cleanup can prune a
// snapshot one of them needs -- after which stateful verification hard-rejects
// the missing snapshot instead of deferring. repopulate MUST surface the error
// so LedgerState.Start aborts rather than run unpinned.
func TestRepopulateDeferredHeaderValidation_FailsClosedOnScanError(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{71}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	// Persist a marker, then close the database so the marker scan errors.
	require.NoError(t, ls.persistDeferredHeaderValidation(
		ocommon.Point{Slot: 1_150, Hash: []byte{0x11}},
	))
	dbtest.CloseDatabase(db) //nolint:errcheck

	err := ls.repopulateDeferredHeaderValidation()
	require.Error(
		t,
		err,
		"a marker-scan failure must be surfaced (fail closed), not swallowed",
	)
}

// TestDeletePersistedDeferredMarkers_SkipsReAdmitted is the regression guard
// for the evicted-marker delete racing a re-defer.
// deletePersistedDeferredMarkers runs after eviction released the in-memory
// pin, so between eviction and the delete the same point can be re-deferred and
// re-persisted (it is still ahead of the lagging apply cursor). Deleting the
// marker for a point that is live in the in-memory set again would drop the
// durable pin, so the delete must skip any key present in the set; only a key
// that is genuinely absent (still evicted) may have its marker removed.
func TestDeletePersistedDeferredMarkers_SkipsReAdmitted(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{72}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)

	reAdmitted := ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}
	staleGone := ocommon.Point{Slot: 1_160, Hash: []byte{0x12}}
	reAdmittedKey := headerValidationPointKey(reAdmitted)
	staleKey := headerValidationPointKey(staleGone)

	// Both points have a persisted marker (as any deferred header would).
	require.NoError(t, ls.persistDeferredHeaderValidation(reAdmitted))
	require.NoError(t, ls.persistDeferredHeaderValidation(staleGone))

	// The re-admitted point is back in the in-memory set (re-deferred after the
	// eviction that produced the delete list); the stale one is not.
	ls.markDeferredHeaderValidationFrom(reAdmitted, ouroboros.ConnectionId{})

	// Cleanup runs for BOTH evicted keys.
	ls.deletePersistedDeferredMarkers([]string{reAdmittedKey, staleKey})

	remaining, err := ls.db.ListDeferredHeaderMarkers()
	require.NoError(t, err)
	// The re-admitted point's marker MUST survive (it now backs a live pin);
	// the genuinely-stale marker MUST be gone.
	assert.Contains(
		t,
		remaining,
		reAdmittedKey,
		"re-deferred point's marker must not be deleted",
	)
	assert.NotContains(
		t,
		remaining,
		staleKey,
		"genuinely stale marker must be deleted",
	)
}

// TestPrunePoolSnapshotsWithRetentionFloor_EvictsStaleBehindCursor is the
// unbounded-retention-leak guard. A deferred header
// the apply cursor has already passed is abandoned (a canonical one would have
// been consumed at apply); the retention guard must evict it so it stops
// pinning its snapshot, and delete its persisted marker.
func TestPrunePoolSnapshotsWithRetentionFloor_EvictsStaleBehindCursor(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{71}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     1_100,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
	}
	// Apply cursor is WELL AHEAD of the deferred header's slot.
	ls.currentTip = ochainsync.Tip{Point: ocommon.Point{Slot: 500_000}}
	ls.publishSnapshotsLocked()

	stale := ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}
	ls.markDeferredHeaderValidationFrom(stale, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(stale))

	// Before: the abandoned header pins epoch 10.
	floor, ok := ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok)
	assert.Equal(t, uint64(10), floor)

	var seenBefore uint64
	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(
		25, 0,
		func(before uint64) error { seenBefore = before; return nil },
	))

	// The stale header is evicted: no pin remains, so the boundary is the
	// default (not lowered to 10), and the persisted marker is deleted.
	assert.Equal(t, uint64(25), seenBefore, "evicted header must not pin")
	_, ok = ls.OldestRequiredSnapshotEpoch()
	assert.False(t, ok, "abandoned header must be evicted from the set")
	assert.False(
		t,
		deferredMarkerPersisted(t, ls, stale),
		"evicted header's persisted marker must be deleted",
	)
}

// TestPrunePoolSnapshotsWithRetentionFloor_ResolveReleasesPin proves a deferred
// header that RESOLVES releases its pool-snapshot pin so the floor rises.
func TestPrunePoolSnapshotsWithRetentionFloor_ResolveReleasesPin(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{72}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	// Both headers are AHEAD of the cursor (tip 0) so eviction does not fire.
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     1_100,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       12,
			StartSlot:     1_200,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       13,
			StartSlot:     1_300,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
		{
			EpochId:       14,
			StartSlot:     1_400,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
	}
	ls.publishSnapshotsLocked()

	p11 := ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}
	p14 := ocommon.Point{Slot: 1_450, Hash: []byte{0x14}}
	ls.markDeferredHeaderValidationFrom(p11, ouroboros.ConnectionId{})
	ls.markDeferredHeaderValidationFrom(p14, ouroboros.ConnectionId{})

	var seenBefore uint64
	record := func(before uint64) error { seenBefore = before; return nil }

	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(25, 0, record))
	assert.Equal(t, uint64(10), seenBefore, "pinned to oldest (epoch 10)")

	// Resolve the epoch-11 header, as apply-time consumption does.
	require.True(t, ls.consumeDeferredHeaderValidation(p11))

	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(25, 0, record))
	assert.Equal(
		t,
		uint64(13),
		seenBefore,
		"resolving the epoch-11 header must raise the pin to epoch 13",
	)
}

// TestPrunePoolSnapshotsWithRetentionFloor_DepthCapBoundsRetention proves the
// hard backstop: even a live (ahead-of-cursor) deferred header needing a very
// old snapshot cannot lower pruning past minBefore, so retention is bounded.
func TestPrunePoolSnapshotsWithRetentionFloor_DepthCapBoundsRetention(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{73}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	// Header maps to epoch 11 (needs snapshot 10) and is ahead of the cursor
	// (tip 0) so it is not evicted; only the cap bounds it.
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     1_100,
			LengthInSlots: 100,
			Nonce:         tb.epochNonce,
		},
	}
	ls.publishSnapshotsLocked()
	ls.markDeferredHeaderValidationFrom(ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}, ouroboros.ConnectionId{})

	floor, ok := ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok)
	assert.Equal(t, uint64(10), floor)

	var seenBefore uint64
	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(
		25, 16, // minBefore = 16: retain at most down to epoch 16
		func(before uint64) error { seenBefore = before; return nil },
	))
	assert.Equal(
		t,
		uint64(16),
		seenBefore,
		"floor 10 must be clamped up to the depth-cap minBefore 16",
	)
}

// TestPrunePoolSnapshotsWithRetentionFloor_KeepsReadoptableDeferredHeader is the
// regression guard for the evicted-point re-adoption bypass. Eviction drops the
// durable sync_state marker along with the in-memory entry, and that marker is
// the only thing that makes deferredHeaderValidationRequired return true at
// apply. A point merely BEHIND the tip is still re-adoptable -- chain selection
// can roll back and switch to its fork -- so evicting it there means the block
// later applies with required == false, verifyDeferredBlockHeaderState returns
// nil, and it is adopted with its stateful leader-eligibility check never run.
// Eviction must therefore fire only beyond the rollback horizon (tip minus the
// stability window): a header inside the horizon keeps both its entry and its
// marker, while one past it is still evicted so its snapshot pin is released.
func TestPrunePoolSnapshotsWithRetentionFloor_KeepsReadoptableDeferredHeader(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{73}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.epochCache = []models.Epoch{
		{
			EpochId:       11,
			StartSlot:     20_000,
			LengthInSlots: 1_000,
			EraId:         eras.ShelleyEraDesc.Id,
			Nonce:         tb.epochNonce,
		},
	}
	// The fixture is Shelley (k=432, f=0.99), so the stability window is
	// ceil(3k/f) = 1_310 slots; with the tip at 21_000 the rollback horizon
	// cuts off at slot 19_690, between the two points below.
	ls.currentTip = ochainsync.Tip{Point: ocommon.Point{Slot: 21_000}}
	ls.publishSnapshotsLocked()
	require.Equal(t, uint64(1_310), ls.calculateStabilityWindow())

	// Behind the tip but INSIDE the horizon: a rollback can still re-adopt it.
	readoptable := ocommon.Point{Slot: 20_500, Hash: []byte{0x11}}
	// Behind the tip and BEYOND the horizon: unreachable, safe to forget.
	unreachable := ocommon.Point{Slot: 5_000, Hash: []byte{0x12}}
	for _, p := range []ocommon.Point{readoptable, unreachable} {
		ls.markDeferredHeaderValidationFrom(p, ouroboros.ConnectionId{})
		require.NoError(t, ls.persistDeferredHeaderValidation(p))
	}

	var seenBefore uint64
	require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(
		25, 0,
		func(before uint64) error { seenBefore = before; return nil },
	))

	// The re-adoptable header still pins its snapshot epoch (epoch 11 -> 10).
	assert.Equal(
		t,
		uint64(10),
		seenBefore,
		"re-adoptable header must still pin its snapshot",
	)
	floor, ok := ls.OldestRequiredSnapshotEpoch()
	require.True(t, ok, "re-adoptable header must stay in the deferred set")
	assert.Equal(t, uint64(10), floor)

	// ...and it keeps its durable marker, so a rollback-then-re-adopt still
	// finds required == true at apply instead of skipping the check.
	assert.True(
		t,
		deferredMarkerPersisted(t, ls, readoptable),
		"re-adoptable header's marker must survive eviction",
	)

	// The unreachable header is still evicted, marker and all.
	assert.False(
		t,
		deferredMarkerPersisted(t, ls, unreachable),
		"header beyond the rollback horizon must still be evicted",
	)
}

type deferredMarkerDeleteObserver struct {
	ledgerdb.LedgerDB
	afterDelete func()
}

func (s deferredMarkerDeleteObserver) DeleteDeferredHeaderMarker(key string) error {
	if err := s.LedgerDB.DeleteDeferredHeaderMarker(key); err != nil {
		return err
	}
	s.afterDelete()
	return nil
}

func observeDeferredMarkerDelete(ls *LedgerState, afterDelete func()) {
	ls.ldb = deferredMarkerDeleteObserver{
		LedgerDB:    ls.ledgerDB(),
		afterDelete: afterDelete,
	}
}

// TestDeleteDeferredMarkerUnlessReadmitted_RestoresMarkerReadmittedDuringDelete
// closes the marker delete's TOCTOU window. The
// membership test in deletePersistedDeferredMarkers cannot be atomic with the
// delete -- holding deferredHeaderValidationMu across the DB write would invert
// the lock order against block apply and deadlock the node -- so a point
// re-deferred after that test and before the delete would lose the marker it
// had just persisted. A restart would then miss it in
// repopulateDeferredHeaderValidation, leaving deferredHeaderValidationRequired
// false and skipping the stateful check for a header still outstanding. The
// per-key delete must re-test membership afterwards and restore the marker for
// a key that came back, while still removing a genuinely stale one.
//
// The database adapter re-admits the point after the delete commits, before
// the ledger can check membership again. The point was absent when the
// caller selected it for deletion.
func TestDeleteDeferredMarkerUnlessReadmitted_RestoresMarkerReadmittedDuringDelete(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{74}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)

	readmitted := ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}
	require.NoError(t, ls.persistDeferredHeaderValidation(readmitted))

	store := ls.ledgerDB()
	observeDeferredMarkerDelete(ls, func() {
		ls.markDeferredHeaderValidationFrom(readmitted, ouroboros.ConnectionId{})
	})

	require.NoError(t, ls.deleteDeferredMarkerUnlessReadmitted(
		headerValidationPointKey(readmitted),
	))

	assert.True(
		t,
		deferredMarkerPersisted(t, ls, readmitted),
		"marker for a key re-admitted DURING the delete must be restored",
	)

	// A key that stays absent has its marker removed.
	ls.ldb = store
	stale := ocommon.Point{Slot: 1_160, Hash: []byte{0x12}}
	require.NoError(t, ls.persistDeferredHeaderValidation(stale))
	require.NoError(t, ls.deleteDeferredMarkerUnlessReadmitted(
		headerValidationPointKey(stale),
	))
	assert.False(
		t,
		deferredMarkerPersisted(t, ls, stale),
		"genuinely stale marker must be deleted",
	)
}

// TestDeleteDeferredMarkerUnlessReadmitted_RestoreFailurePropagates proves a
// failed restore of a re-admitted marker is NOT swallowed. If the delete of a
// stale marker succeeds but the
// point is re-deferred during the delete and its marker cannot be re-persisted,
// the durable retention pin is lost: a restart would miss it, the snapshot could
// be pruned, and the stateful header check skipped. The failure must therefore
// propagate out of deleteDeferredMarkerUnlessReadmitted (and, through
// deletePersistedDeferredMarkers, out of PrunePoolSnapshotsWithRetentionFloor)
// so the node fails the cleanup rather than continuing toward that lost pin. The
// in-memory entry must survive so the running process still holds the pin.
func TestDeleteDeferredMarkerUnlessReadmitted_RestoreFailurePropagates(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{75}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)

	readmitted := ocommon.Point{Slot: 1_150, Hash: []byte{0x11}}
	key := headerValidationPointKey(readmitted)
	require.NoError(t, ls.persistDeferredHeaderValidation(readmitted))

	// During the delete window: re-admit the point (so the restore path runs)
	// and close the blob store so the restore's SetDeferredHeaderMarker fails
	// deterministically. The adapter closes the store after deletion commits.
	observeDeferredMarkerDelete(ls, func() {
		ls.markDeferredHeaderValidationFrom(readmitted, ouroboros.ConnectionId{})
		require.NoError(t, ls.db.Blob().Close())
	})

	err := ls.deleteDeferredMarkerUnlessReadmitted(key)
	require.Error(t, err, "a lost durable pin must not be swallowed")
	assert.Contains(t, err.Error(), "restore re-deferred header marker")

	// The running process still holds the pin: the in-memory entry survives, so
	// the retention floor keeps covering it until a later cleanup re-persists it.
	assert.True(
		t,
		ls.consumeDeferredHeaderValidation(readmitted),
		"in-memory deferred entry must survive a restore failure",
	)

	// The same failure surfaces through the cleanup batch entry point.
	ls2, _ := newEligibilityTestLedger(t, tb.epochNonce)
	require.NoError(t, ls2.persistDeferredHeaderValidation(readmitted))
	observeDeferredMarkerDelete(ls2, func() {
		ls2.markDeferredHeaderValidationFrom(readmitted, ouroboros.ConnectionId{})
		require.NoError(t, ls2.db.Blob().Close())
	})
	batchErr := ls2.deletePersistedDeferredMarkers([]string{key})
	require.Error(
		t,
		batchErr,
		"deletePersistedDeferredMarkers must propagate the lost-pin error",
	)
}

// TestGenesisOverlayUnresolvablePParamsDefers pins the classification of an
// overlay decision the node cannot make from its own state. A nil pparams
// result means the snapshot, the persisted row and the era forecast all
// declined to answer for this slot, which is a local gap; classifying it as a
// hard rejection routes it to ConnectionRecycleRequestedEvent and drops the
// peer that served an honest header.
func TestGenesisOverlayUnresolvablePParamsDefers(t *testing.T) {
	t.Parallel()

	genesisCfg := newGenesisDelegateShelleyGenesisCfgWithActiveSlots(
		t,
		strings.Repeat("00", lcommon.Blake2b224Size),
		strings.Repeat("00", lcommon.Blake2b256Size),
		"0.05",
	)
	// No database and no current protocol parameters: every source
	// genesisOverlayProtocolParamsForBlock consults is unavailable, so it
	// returns nil for a slot the epoch cache does cover.
	ls := &LedgerState{
		currentEpoch: models.Epoch{
			EpochId:       1,
			StartSlot:     86_400,
			LengthInSlots: 86_400,
			SlotLength:    1,
			EraId:         eras.AlonzoEraDesc.Id,
		},
		currentEra: eras.AlonzoEraDesc,
		epochCache: []models.Epoch{
			{
				EpochId:       1,
				StartSlot:     86_400,
				LengthInSlots: 86_400,
				SlotLength:    1,
				EraId:         eras.AlonzoEraDesc.Id,
			},
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: genesisCfg,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	ls.publishSnapshotsLocked()

	block := &mockBoundaryAlonzoBlock{
		Block: &mockBabbageBlock{slot: 172_780},
		slot:  172_780,
	}
	require.Nil(
		t,
		ls.genesisOverlayProtocolParamsForBlock(t.Context(), block),
		"fixture must reach the unresolvable-parameters branch",
	)

	_, status, err := ls.genesisOverlayDelegationForBlockWithEpochCache(
		t.Context(),
		block,
		genesisCfg.ShelleyGenesis(),
		ls.epochCacheSnapshot(),
	)
	require.Error(t, err)
	assert.Equal(t, genesisOverlayNone, status)
	assert.ErrorIs(t, err, errHeaderVerificationDeferred)
	assert.True(
		t,
		IsHeaderVerificationDeferred(err),
		"an unresolvable overlay parameter set must not recycle the peer",
	)
}

// TestComputeEpochNonceForSlot_PostMithrilBootstrapMatchesRollover
// mirrors the basic bootstrap scenario but exercises the header
// verification path (advanceEpochCache → computeEpochNonceForSlot)
// instead of the rollover path (CalculateEpochNonce). The two paths
// must agree: header verification of any block in the new epoch
// uses the cached epoch-nonce computed by computeEpochNonceForSlot,
// while the persisted epoch row written by processEpochRollover uses
// CalculateEpochNonce. Disagreement means peer headers verifying
// against one nonce while we recompute another — the freeze pattern
// seen when cached and calculated nonces diverge.
func TestComputeEpochNonceForSlot_PostMithrilBootstrapMatchesRollover(
	t *testing.T,
) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	// The set is open before the fixture's blocks: it takes over only the
	// nonces at or below the tip a database already holds.
	OpenLiveSetForTest(t, db)
	defer dbtest.CloseDatabase(db)

	cfg := newConwayBootstrapStabilityCfg(t)

	const (
		epochStart  uint64 = 1000
		epochLength uint64 = 75
		epochEnd    uint64 = epochStart + epochLength
		snapTipSlot uint64 = 1010
		preCutSlot  uint64 = 1014
		postCutSlot uint64 = 1070
	)

	importedNonce := bytes.Repeat([]byte{0xaa}, 32)
	nonceAtPreCut := bytes.Repeat([]byte{0xbb}, 32)
	nonceAtPostCut := bytes.Repeat([]byte{0xcc}, 32)

	hashAtSnap := bytes.Repeat([]byte{0x10}, 32)
	hashAtPreCut := bytes.Repeat([]byte{0x14}, 32)
	hashAtPostCut := bytes.Repeat([]byte{0x70}, 32)
	prevHashAtSnap := bytes.Repeat([]byte{0x09}, 32)

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				if err := db.BlockCreate(models.Block{
					Slot:     snapTipSlot,
					Hash:     hashAtSnap,
					PrevHash: prevHashAtSnap,
					Cbor:     []byte{0x80},
					Number:   1,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := db.BlockCreate(models.Block{
					Slot:     preCutSlot,
					Hash:     hashAtPreCut,
					PrevHash: hashAtSnap,
					Cbor:     []byte{0x80},
					Number:   2,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := db.BlockCreate(models.Block{
					Slot:     postCutSlot,
					Hash:     hashAtPostCut,
					PrevHash: hashAtPreCut,
					Cbor:     []byte{0x80},
					Number:   3,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := seedBlockNonce(t, db,
					hashAtSnap, snapTipSlot, importedNonce, true, txn,
				); err != nil {
					return err
				}
				if err := seedBlockNonce(t, db,
					hashAtPreCut, preCutSlot, nonceAtPreCut, false, txn,
				); err != nil {
					return err
				}
				return seedBlockNonce(t, db,
					hashAtPostCut, postCutSlot, nonceAtPostCut, false, txn,
				)
			}),
	)

	prevEpoch := models.Epoch{
		EpochId:             100,
		StartSlot:           epochStart,
		LengthInSlots:       uint(epochLength),
		SlotLength:          1000,
		EraId:               eras.ConwayEraDesc.Id,
		Nonce:               bytes.Repeat([]byte{0xee}, 32),
		EvolvingNonce:       importedNonce,
		CandidateNonce:      importedNonce,
		LastEpochBlockNonce: bytes.Repeat([]byte{0xfa}, 32),
	}

	ls := &LedgerState{
		db:           db,
		currentEra:   eras.ConwayEraDesc,
		currentEpoch: prevEpoch,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	// Header verification path.
	hvNonce, hvEvolving, hvCandidate, hvLab, err :=
		ls.computeEpochNonceForSlot(context.Background(), epochEnd, prevEpoch)
	require.NoError(t, err)

	// Rollover path, run in a transaction (production behaviour).
	var rNonce, rEvolving, rCandidate, rLab []byte
	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				n, ev, c, lab, err := ls.engine().CalculateEpochNonce(
					context.Background(),
					txn,
					epochEnd,
					eras.ConwayEraDesc,
					prevEpoch,
					nil,
				)
				rNonce = n
				rEvolving = ev
				rCandidate = c
				rLab = lab
				return err
			}),
	)

	require.Equalf(
		t,
		hex.EncodeToString(rCandidate),
		hex.EncodeToString(hvCandidate),
		"header-verification candidate must match rollover candidate. "+
			"hv=%x, rollover=%x.", hvCandidate, rCandidate,
	)
	require.Equalf(
		t,
		hex.EncodeToString(rEvolving),
		hex.EncodeToString(hvEvolving),
		"header-verification evolving must match rollover evolving. "+
			"hv=%x, rollover=%x.", hvEvolving, rEvolving,
	)
	require.Equalf(
		t,
		hex.EncodeToString(rNonce),
		hex.EncodeToString(hvNonce),
		"header-verification epoch nonce must match rollover epoch "+
			"nonce. hv=%x, rollover=%x. Disagreement here is the "+
			"#2128 freeze: peer headers pass one nonce, our cache "+
			"verifies against another.", hvNonce, rNonce,
	)
	require.Equalf(
		t,
		hex.EncodeToString(rLab),
		hex.EncodeToString(hvLab),
		"header-verification labNonce must match rollover labNonce. "+
			"hv=%x, rollover=%x.", hvLab, rLab,
	)
	// And separately confirm both paths produce the expected candidate
	// (the last pre-cutoff block's stored nonce), just so a future
	// change that breaks both in lock-step doesn't pass this test.
	require.Equal(
		t,
		hex.EncodeToString(nonceAtPreCut),
		hex.EncodeToString(rCandidate),
		"both paths must freeze candidate at last pre-cutoff block",
	)
}

const (
	forecastBoundaryEpoch      = uint64(4)
	forecastByronEpochLength   = uint(21_600)
	forecastShelleyEpochLength = uint(432_000)
	forecastBoundaryStartSlot  = uint64(64_800)
	forecastWithinEraStartSlot = uint64(43_200)
)

func newEpochCacheForecastLedger(
	t *testing.T,
	epoch models.Epoch,
	transition hardfork.TransitionInfo,
	configuredBoundary bool,
) *LedgerState {
	t.Helper()
	cfg := newTestEraHistoryCfg(t)
	cfg.ShelleyGenesisHash = strings.Repeat("01", 32)
	if configuredBoundary {
		enabled := true
		boundary := forecastBoundaryEpoch
		cfg.ExperimentalHardForksEnabled = &enabled
		cfg.TestShelleyHardForkAtEpoch = &boundary
	}
	ls := &LedgerState{
		currentEpoch:   epoch,
		currentEra:     eras.ByronEraDesc,
		epochCache:     []models.Epoch{epoch},
		transitionInfo: transition,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	ls.publishSnapshotsLocked()
	return ls
}

func TestAdvanceEpochCacheRejectsHardForkBoundary(t *testing.T) {
	t.Parallel()

	require.NotEqual(t, forecastByronEpochLength, forecastShelleyEpochLength,
		"fixture must expose the previous-era length overlap")
	lastByronEpoch := models.Epoch{
		EpochId:       forecastBoundaryEpoch - 1,
		StartSlot:     forecastBoundaryStartSlot,
		LengthInSlots: forecastByronEpochLength,
		SlotLength:    20_000,
		EraId:         eras.ByronEraDesc.Id,
	}

	for _, tc := range []struct {
		name               string
		transition         hardfork.TransitionInfo
		configuredBoundary bool
	}{
		{
			name:       "confirmed transition",
			transition: hardfork.NewTransitionKnown(forecastBoundaryEpoch),
		},
		{
			name:               "configured epoch trigger",
			transition:         hardfork.NewTransitionUnknown(),
			configuredBoundary: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls := newEpochCacheForecastLedger(
				t, lastByronEpoch, tc.transition, tc.configuredBoundary,
			)

			err := ls.forecastHeaderEpoch(
				context.Background(),
				lastByronEpoch.StartSlot+uint64(lastByronEpoch.LengthInSlots),
			)
			require.ErrorContains(t, err, "hard-fork boundary")
			require.ErrorIs(t, err, errEpochCacheForecastBoundary)
			require.Len(t, ls.loadConsensusSnapshot().epochCache, 1,
				"forecast must not publish a previous-era boundary row")

			_, err = ls.epochForSlot(
				lastByronEpoch.StartSlot + uint64(lastByronEpoch.LengthInSlots),
			)
			require.Error(t, err,
				"post-fork slot must remain uncovered until full rollover")
		})
	}
}

func TestAdvanceEpochCachePreservesWithinEraForecast(t *testing.T) {
	t.Parallel()

	lastByronEpoch := models.Epoch{
		EpochId:       forecastBoundaryEpoch - 2,
		StartSlot:     forecastWithinEraStartSlot,
		LengthInSlots: forecastByronEpochLength,
		SlotLength:    20_000,
		EraId:         eras.ByronEraDesc.Id,
	}
	ls := newEpochCacheForecastLedger(
		t,
		lastByronEpoch,
		hardfork.NewTransitionKnown(forecastBoundaryEpoch),
		true,
	)

	require.NoError(t, ls.forecastHeaderEpoch(
		context.Background(),
		lastByronEpoch.StartSlot+uint64(lastByronEpoch.LengthInSlots),
	))
	require.Len(t, ls.loadConsensusSnapshot().epochCache, 1,
		"a forecast must not be published")
	cache := ls.headerEpochCache(ls.loadConsensusSnapshot())
	require.Len(t, cache, 2)
	forecast := cache[1]
	require.Equal(t, forecastBoundaryEpoch-1, forecast.EpochId)
	require.Equal(t, eras.ByronEraDesc.Id, forecast.EraId)
	require.Equal(t, forecastByronEpochLength, forecast.LengthInSlots)

	got, err := ls.headerEpochForSlot(forecast.StartSlot)
	require.NoError(t, err)
	require.Equal(t, forecast, got)
}

// epochForecastComputedHook runs once after the nonce inputs have been read
// and before the forecast attempts to publish the new cache row.
type epochForecastComputedHook struct {
	slog.Handler
	onComputed func()
	computed   atomic.Bool
}

func (h *epochForecastComputedHook) Handle(
	ctx context.Context,
	r slog.Record,
) error {
	if strings.HasPrefix(r.Message, "computed epoch nonce for cache advance") &&
		h.computed.CompareAndSwap(false, true) {
		h.onComputed()
	}
	return h.Handler.Handle(ctx, r)
}

func TestAdvanceEpochCacheDiscardsNonceAfterSameEpochRollback(t *testing.T) {
	t.Parallel()

	const epochID, epochLength = 3, 432_000
	parentHash := testHashBytes("ancestor-parent")
	ancestorHash := testHashBytes("ancestor-block")
	fixture := newChainsyncRollbackFixtureWithBlocks(
		t, newTestDB(t),
		chain.RawBlock{
			Slot: 10, Hash: ancestorHash, BlockNumber: 1,
			Type: 1, PrevHash: parentHash, Cbor: chainsyncFixtureBlockCbor,
		},
		chain.RawBlock{
			Slot: 20, Hash: testHashBytes("current-block"), BlockNumber: 2,
			Type: 1, PrevHash: ancestorHash, Cbor: chainsyncFixtureBlockCbor,
		}, nil,
	)
	ls := fixture.ls
	ls.config.CardanoNodeConfig.ShelleyGenesisHash = strings.Repeat("01", 32)
	require.NoError(t, seedDB(t, ls.db).SetEpoch(
		0, epochID, testHashBytes("source-epoch"),
		nil, nil, nil, eras.ConwayEraDesc.Id, 1_000, epochLength, nil,
	))
	epoch, err := seedDB(t, ls.db).GetEpoch(epochID, nil)
	require.NoError(t, err)
	ls.currentEpoch = *epoch
	ls.currentEra = eras.ConwayEraDesc
	ls.epochCache = []models.Epoch{*epoch}
	ls.publishSnapshotsLocked()

	staleNonce, _, _, _, err := ls.computeEpochNonceForSlot(
		t.Context(), epochLength, *epoch,
	)
	require.NoError(t, err)
	require.Equal(t, fixture.currentNonce, staleNonce)

	rollbackRan := false
	ls.config.Logger = slog.New(&epochForecastComputedHook{
		Handler: slog.NewTextHandler(
			io.Discard,
			&slog.HandlerOptions{Level: slog.LevelDebug},
		),
		onComputed: func() {
			require.NoError(t, ls.rollbackChainAndStateDeferred(
				t.Context(), fixture.ancestorTip.Point, nil,
			))
			require.Equal(t, fixture.ancestorTip, ls.Tip())
			require.Equal(
				t,
				[]models.Epoch{*epoch},
				ls.loadConsensusSnapshot().epochCache,
			)
			rollbackRan = true
		},
	})

	_, err = ls.ensureEpochForSlot(t.Context(), epochLength)
	require.True(t, rollbackRan, "rollback must land after computing the nonce")
	_, staleErr := ls.headerEpochForSlot(epochLength)
	require.Error(
		t,
		staleErr,
		"forecast must discard the abandoned chain's nonce",
	)
	require.ErrorIs(t, err, errHeaderVerificationContextChanged)

	fresh, err := ls.ensureEpochForSlot(t.Context(), epochLength)
	require.NoError(t, err)
	require.Equal(t, fixture.ancestorNonce, fresh.Nonce)
	require.NotEqual(t, staleNonce, fresh.Nonce)
}

func TestEnsureEpochForSlotJumpsEmptyEpochsOnce(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)

	const (
		epochID     uint64 = 100
		epochStart  uint64 = 1_000
		epochLength uint64 = 75
		emptyEpochs uint64 = 8
	)
	candidate := bytes.Repeat([]byte{0xbb}, lcommon.Blake2b256Size)
	evolving := bytes.Repeat([]byte{0xaa}, lcommon.Blake2b256Size)
	carriedLab := bytes.Repeat([]byte{0xfa}, lcommon.Blake2b256Size)
	previousNonce := bytes.Repeat([]byte{0xee}, lcommon.Blake2b256Size)
	source := models.Epoch{
		EpochId:             epochID,
		StartSlot:           epochStart,
		LengthInSlots:       uint(epochLength),
		SlotLength:          1_000,
		EraId:               eras.ConwayEraDesc.Id,
		Nonce:               previousNonce,
		EvolvingNonce:       evolving,
		CandidateNonce:      candidate,
		LastEpochBlockNonce: carriedLab,
	}
	ls := &LedgerState{
		db:             db,
		currentEpoch:   source,
		currentEra:     eras.ConwayEraDesc,
		epochCache:     []models.Epoch{source},
		transitionInfo: hardfork.NewTransitionUnknown(),
		config: LedgerStateConfig{
			CardanoNodeConfig: newConwayBootstrapStabilityCfg(t),
			Logger: slog.New(
				slog.NewJSONHandler(io.Discard, nil),
			),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	targetSlot := epochStart + emptyEpochs*epochLength + 1
	target, err := ls.ensureEpochForSlot(t.Context(), targetSlot)
	require.NoError(t, err)
	require.Equal(t, epochID+emptyEpochs, target.EpochId)
	require.Equal(t, epochStart+emptyEpochs*epochLength, target.StartSlot)
	require.Equal(t, evolving, target.EvolvingNonce)
	require.Equal(t, candidate, target.CandidateNonce)
	require.Equal(t, carriedLab, target.LastEpochBlockNonce)

	expectedNonce, err := epochengine.AssembleEpochNonce(candidate, carriedLab, nil)
	require.NoError(t, err)
	require.Equal(t, expectedNonce, target.Nonce)
	require.Len(t, ls.headerEpochCache(ls.loadConsensusSnapshot()), 2,
		"an empty-epoch jump ticks consensus once at the target")
}

// TestComputeEpochNonceAfterSparseJumpKeepsPublishedExtraEntropy covers the
// epoch directly after a jump target. Its predecessor row is adjacent, but the
// ledger epoch label still trails it because NEWEPOCH was skipped, so no
// pending update was enacted and the forecast must not replace the published
// extraEntropy.
func TestComputeEpochNonceAfterSparseJumpKeepsPublishedExtraEntropy(
	t *testing.T,
) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	const (
		epochLength uint64 = 75
		firstEpoch  uint64 = 100
		jumpEpoch   uint64 = 108
	)
	entropy := mustDecodeHex(t, mainnetEpoch259ExtraEntropy)
	published, _ := maryPParamsWithExtraEntropy(t, entropy)
	_, neutralCbor := maryPParamsWithExtraEntropy(t, nil)
	require.NoError(t, seedDB(t, db).SetPParams(
		neutralCbor, 1, firstEpoch, eras.MaryEraDesc.Id, nil,
	))

	candidate := bytes.Repeat([]byte{0xbb}, lcommon.Blake2b256Size)
	evolving := bytes.Repeat([]byte{0xaa}, lcommon.Blake2b256Size)
	lab := bytes.Repeat([]byte{0xfa}, lcommon.Blake2b256Size)
	nonce := bytes.Repeat([]byte{0xee}, lcommon.Blake2b256Size)
	row := func(id uint64) models.Epoch {
		return models.Epoch{
			EpochId:             id,
			StartSlot:           id * epochLength,
			LengthInSlots:       uint(epochLength),
			SlotLength:          1_000,
			EraId:               eras.MaryEraDesc.Id,
			Nonce:               nonce,
			EvolvingNonce:       evolving,
			CandidateNonce:      candidate,
			LastEpochBlockNonce: lab,
		}
	}
	cache := []models.Epoch{row(firstEpoch), row(jumpEpoch)}
	ls := &LedgerState{
		db:             db,
		currentEpoch:   cache[1],
		currentEra:     eras.MaryEraDesc,
		currentPParams: published,
		epochCache:     cache,
		transitionInfo: hardfork.NewTransitionUnknown(),
		config: LedgerStateConfig{
			CardanoNodeConfig: newConwayBootstrapStabilityCfg(t),
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	got, _, _, _, err := ls.computeEpochNonceForSlot(
		t.Context(),
		(jumpEpoch+1)*epochLength,
		cache[1],
	)
	require.NoError(t, err)
	want, err := epochengine.AssembleEpochNonce(candidate, lab, entropy)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestHeaderVerificationEpochDefersAtHardForkBoundary(t *testing.T) {
	t.Parallel()

	lastByronEpoch := models.Epoch{
		EpochId:       forecastBoundaryEpoch - 1,
		StartSlot:     forecastBoundaryStartSlot,
		LengthInSlots: forecastByronEpochLength,
		SlotLength:    20_000,
		EraId:         eras.ByronEraDesc.Id,
	}
	ls := newEpochCacheForecastLedger(
		t,
		lastByronEpoch,
		hardfork.NewTransitionKnown(forecastBoundaryEpoch),
		false,
	)

	_, err := ls.headerVerificationEpoch(context.Background(),
		lastByronEpoch.StartSlot+uint64(lastByronEpoch.LengthInSlots),
		true,
	)
	require.ErrorContains(t, err, "hard-fork boundary")
	require.ErrorIs(t, err, errHeaderVerificationDeferred,
		"boundary wait must not be classified as an honest-peer fault")
	require.Len(t, ls.loadConsensusSnapshot().epochCache, 1)
}

// TestEpochNonceUsesCarriedLastEpochBlockNonce verifies the cardano-ledger
// epoch-nonce assembly: the epoch nonce mixes the frozen candidate with
// the CARRIED last-block-of-previous-epoch nonce
// (prevEpoch.LastEpochBlockNonce == cardano praosStateLastEpochBlockNonce),
// NOT the hash of the last block of the epoch being closed. The closing epoch's
// last block hash is stored on the new epoch record for use at the NEXT
// boundary.
//
// Confirmed against preview mainnet: for the 1347->1348 boundary, koios
// eta_1348 = blake2b(frozenCandidate || epoch1347.LastEpochBlockNonce), where
// epoch1347.LastEpochBlockNonce is the last block of epoch 1346 (the carried
// value), not the last block of epoch 1347.
func TestEpochNonceUsesCarriedLastEpochBlockNonce(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	// The set is open before the fixture's blocks: it takes over only the
	// nonces at or below the tip a database already holds.
	OpenLiveSetForTest(t, db)

	cfg := newConwayBootstrapStabilityCfg(t)

	const (
		epochStart  uint64 = 1000
		epochLength uint64 = 75
		epochEnd    uint64 = epochStart + epochLength
		preCutSlot  uint64 = 1014
		postCutSlot uint64 = 1070
	)

	importedNonce := bytes.Repeat([]byte{0xaa}, 32)
	nonceAtPreCut := bytes.Repeat([]byte{0xbb}, 32) // frozen candidate
	nonceAtPostCut := bytes.Repeat([]byte{0xcc}, 32)
	carriedLab := bytes.Repeat(
		[]byte{0xfa},
		32,
	) // = last block of the PREVIOUS epoch

	hashAtPreCut := bytes.Repeat([]byte{0x14}, 32)
	hashAtPostCut := bytes.Repeat(
		[]byte{0x70},
		32,
	) // last block of the CLOSING epoch
	prevHashAtPreCut := bytes.Repeat([]byte{0x09}, 32)

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				if err := db.BlockCreate(models.Block{
					Slot: preCutSlot, Hash: hashAtPreCut, PrevHash: prevHashAtPreCut,
					Cbor: []byte{0x80}, Number: 1, Type: conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := db.BlockCreate(models.Block{
					Slot: postCutSlot, Hash: hashAtPostCut, PrevHash: hashAtPreCut,
					Cbor: []byte{0x80}, Number: 2, Type: conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				if err := seedBlockNonce(t, db,
					hashAtPreCut, preCutSlot, nonceAtPreCut, false, txn); err != nil {
					return err
				}
				return seedBlockNonce(t, db,
					hashAtPostCut, postCutSlot, nonceAtPostCut, false, txn)
			}),
	)

	prevEpoch := models.Epoch{
		EpochId:             100,
		StartSlot:           epochStart,
		LengthInSlots:       uint(epochLength),
		SlotLength:          1000,
		EraId:               eras.ConwayEraDesc.Id,
		Nonce:               bytes.Repeat([]byte{0xee}, 32),
		EvolvingNonce:       importedNonce,
		CandidateNonce:      importedNonce,
		LastEpochBlockNonce: carriedLab,
	}

	ls := &LedgerState{
		db:           db,
		currentEra:   eras.ConwayEraDesc,
		currentEpoch: prevEpoch,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	hvNonce, _, hvCandidate, hvLab, err :=
		ls.computeEpochNonceForSlot(context.Background(), epochEnd, prevEpoch)
	require.NoError(t, err)

	var rNonce, rCandidate, rLab []byte
	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				n, _, c, lab, err := ls.engine().CalculateEpochNonce(
					context.Background(),
					txn,
					epochEnd,
					eras.ConwayEraDesc,
					prevEpoch,
					nil,
				)
				rNonce, rCandidate, rLab = n, c, lab
				return err
			}),
	)

	// Correct assembly: eta = candidate ⭒ carriedLab (prevEpoch.LastEpochBlockNonce).
	wantEta, err := lcommon.CalculateEpochNonce(nonceAtPreCut, carriedLab, nil)
	require.NoError(t, err)
	// Old (buggy) assembly: eta = candidate ⭒ last block of closing epoch.
	oldEta, err := lcommon.CalculateEpochNonce(
		nonceAtPreCut,
		hashAtPostCut,
		nil,
	)
	require.NoError(t, err)

	require.Equal(
		t,
		hex.EncodeToString(nonceAtPreCut),
		hex.EncodeToString(
			rCandidate,
		),
		"candidate is the frozen pre-cutoff nonce",
	)
	require.Equal(
		t,
		hex.EncodeToString(wantEta.Bytes()),
		hex.EncodeToString(rNonce),
		"epoch nonce must mix the candidate with the CARRIED lab, not the closing epoch's last block",
	)
	require.NotEqual(
		t,
		hex.EncodeToString(oldEta.Bytes()),
		hex.EncodeToString(rNonce),
		"epoch nonce must NOT use the closing epoch's own last block (the #2734 bug)",
	)
	// The carried lab stored for the NEXT boundary is the PARENT hash of the
	// closing epoch's last block (prevHashToNonce(lastBlock.prevHash) ==
	// hashAtPreCut, the post-cutoff block's PrevHash), NOT the last block's own
	// hash — a one-block Praos lag ( eta_1349 root cause).
	require.Equal(
		t,
		hex.EncodeToString(hashAtPreCut),
		hex.EncodeToString(rLab),
		"stored lastEpochBlockNonce must be the closing epoch's last-block PrevHash, for the next boundary",
	)
	require.NotEqual(
		t,
		hex.EncodeToString(hashAtPostCut),
		hex.EncodeToString(rLab),
		"stored lastEpochBlockNonce must NOT be the closing epoch's last block's own hash",
	)

	// The eager header-verification path must agree with the rollover path.
	require.Equal(t, hex.EncodeToString(rNonce), hex.EncodeToString(hvNonce),
		"eager epoch nonce must match rollover")
	require.Equal(
		t,
		hex.EncodeToString(rCandidate),
		hex.EncodeToString(hvCandidate),
		"eager candidate must match rollover",
	)
	require.Equal(t, hex.EncodeToString(rLab), hex.EncodeToString(hvLab),
		"eager lab must match rollover")
}

// TestEpochNonceGenesisEdgeUsesNeutralLab pins the from-genesis initialization
// of the carried lastEpochBlockNonce. When the initial epoch is created
// (no prior nonce), the epoch/evolving/candidate nonces are the genesis nonce
// but the carried lab is Neutral (nil) — NOT the genesis nonce. cardano-ledger
// initializes praosStateLastEpochBlockNonce to NeutralNonce at genesis
// (Cardano.Ledger.Shelley.API.Protocol.initialChainDepState: csLabNonce =
// NeutralNonce; Cardano.Protocol.TPraos.BHeader.prevHashToNonce GenesisHash =
// NeutralNonce), so the FIRST from-genesis boundary uses the identity
// (eta_1 = candidate ⭒ NeutralNonce = candidate). Devnet confirmed cardano's
// epoch-1 epochNonce == its candidate. Seeding the lab with the genesis nonce
// instead combines and diverges at the first boundary. The Mithril bootstrap
// path is unaffected (bootstrap epoch imports a non-nil lastEpochBlockNonce and
// never takes this branch).
func TestEpochNonceGenesisEdgeUsesNeutralLab(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)

	cfg := newConwayBootstrapStabilityCfg(t)
	// ShelleyGenesisHash set by the helper is 32 bytes of 0x11.
	genesisHash := bytes.Repeat([]byte{0x11}, 32)

	// Initial epoch: no nonce/evolving/candidate yet (from-genesis creation).
	initialEpoch := models.Epoch{
		EpochId: 0,
		EraId:   eras.ConwayEraDesc.Id,
	}

	ls := &LedgerState{
		db:           db,
		currentEra:   eras.ConwayEraDesc,
		currentEpoch: initialEpoch,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	hvNonce, hvEvolving, hvCandidate, hvLab, err :=
		ls.computeEpochNonceForSlot(context.Background(), 500, initialEpoch)
	require.NoError(t, err)

	var rNonce, rEvolving, rCandidate, rLab []byte
	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				n, ev, c, lab, err := ls.engine().CalculateEpochNonce(
					context.Background(),
					txn,
					500,
					eras.ConwayEraDesc,
					initialEpoch,
					nil,
				)
				rNonce, rEvolving, rCandidate, rLab = n, ev, c, lab
				return err
			}),
	)

	// Epoch/evolving/candidate are the genesis nonce for the initial epoch.
	require.Equal(
		t,
		hex.EncodeToString(genesisHash),
		hex.EncodeToString(rNonce),
		"initial epoch nonce is the genesis nonce",
	)
	require.Equal(
		t,
		hex.EncodeToString(genesisHash),
		hex.EncodeToString(rEvolving),
		"initial evolving nonce is the genesis nonce",
	)
	require.Equal(
		t,
		hex.EncodeToString(genesisHash),
		hex.EncodeToString(rCandidate),
		"initial candidate nonce is the genesis nonce",
	)
	// The key assertion: the carried lab is Neutral (nil), NOT the genesis
	// nonce, so the first from-genesis boundary uses the identity.
	require.Empty(
		t,
		rLab,
		"initial carried lastEpochBlockNonce must be Neutral (nil), not the genesis nonce",
	)

	// The eager header-verification path must agree with the rollover path.
	require.Equal(t, hex.EncodeToString(rNonce), hex.EncodeToString(hvNonce))
	require.Equal(
		t,
		hex.EncodeToString(rEvolving),
		hex.EncodeToString(hvEvolving),
	)
	require.Equal(
		t,
		hex.EncodeToString(rCandidate),
		hex.EncodeToString(hvCandidate),
	)
	require.Empty(t, hvLab,
		"eager path initial carried lab must also be Neutral (nil)")
}

// TestComputeEpochNonceForSlotFoldsExtraEntropy covers the header-verification
// path (advanceEpochCache -> computeEpochNonceForSlot), which computes the new
// epoch's nonce speculatively, before the rollover enacts that epoch's
// protocol parameters. The extraEntropy it must fold therefore comes from the
// pending update submitted in the previous epoch, exactly as cardano-ledger's
// TICKF forecast supplies it to TICKN.
func TestComputeEpochNonceForSlotFoldsExtraEntropy(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	// The set is open before the fixture's blocks: it takes over only the
	// nonces at or below the tip a database already holds.
	OpenLiveSetForTest(t, db)

	cfg := newConwayBootstrapStabilityCfg(t)

	const (
		epochStart  uint64 = 1000
		epochLength uint64 = 75
		epochEnd    uint64 = epochStart + epochLength
		preCutSlot  uint64 = 1014
		postCutSlot uint64 = 1070
		prevEpochID uint64 = 258
	)

	entropy := mustDecodeHex(t, mainnetEpoch259ExtraEntropy)
	frozenCandidate := mustDecodeHex(t, mainnetEpoch259Candidate)
	carriedLab := mustDecodeHex(t, mainnetEpoch259Lab)

	importedNonce := mustDecodeHex(t, mainnetEpoch259Lab)
	nonceAtPostCut := mustDecodeHex(t, mainnetEpoch259Nonce)
	hashAtPreCut := mustDecodeHex(t, mainnetEpoch259Candidate)
	hashAtPostCut := mustDecodeHex(t, mainnetEpoch259Nonce)
	prevHashAtPreCut := mustDecodeHex(t, mainnetEpoch259ExtraEntropy)

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				if err := db.BlockCreate(models.Block{
					Slot: preCutSlot, Hash: hashAtPreCut, PrevHash: prevHashAtPreCut,
					Cbor: []byte{0x80}, Number: 1, Type: mary.BlockTypeMary,
				}, txn); err != nil {
					return err
				}
				if err := db.BlockCreate(models.Block{
					Slot: postCutSlot, Hash: hashAtPostCut, PrevHash: hashAtPreCut,
					Cbor: []byte{0x80}, Number: 2, Type: mary.BlockTypeMary,
				}, txn); err != nil {
					return err
				}
				if err := seedBlockNonce(t, db,
					hashAtPreCut, preCutSlot, frozenCandidate, false, txn); err != nil {
					return err
				}
				return seedBlockNonce(t, db,
					hashAtPostCut, postCutSlot, nonceAtPostCut, false, txn)
			}),
	)

	// Parameters in effect for the ending epoch: no extra entropy yet.
	_, baseCbor := maryPParamsWithExtraEntropy(t, nil)
	require.NoError(t, seedDB(t, db).SetPParams(
		baseCbor, epochStart, prevEpochID, eras.MaryEraDesc.Id, nil,
	))

	// The genesis-key update proposal submitted during the ending epoch, which
	// the rollover will enact as the new epoch's parameters.
	entropyNonce := lcommon.Nonce{Type: lcommon.NonceTypeNonce}
	copy(entropyNonce.Value[:], entropy)
	// A parameter update is a sparse map. Encoding the struct also serializes
	// unset rational fields as null, which the classic update decoder rejects.
	updateCbor, err := cbor.Encode(map[uint]any{
		13: entropyNonce,
	})
	require.NoError(t, err)
	require.NoError(t, fxSeedPParamUpdate(t, db, []byte{0x01}, updateCbor, epochStart+1, prevEpochID))

	prevEpoch := models.Epoch{
		EpochId:             prevEpochID,
		StartSlot:           epochStart,
		LengthInSlots:       uint(epochLength),
		SlotLength:          1000,
		EraId:               eras.MaryEraDesc.Id,
		Nonce:               mustDecodeHex(t, mainnetEpoch259Lab),
		EvolvingNonce:       importedNonce,
		CandidateNonce:      importedNonce,
		LastEpochBlockNonce: carriedLab,
	}

	ls := &LedgerState{
		db:           db,
		currentEra:   eras.MaryEraDesc,
		currentEpoch: prevEpoch,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	nonce, _, candidate, _, err := ls.computeEpochNonceForSlot(
		context.Background(),
		epochEnd,
		prevEpoch,
	)
	require.NoError(t, err)
	// Guard the fixture: the frozen candidate must be the mainnet value, or
	// the nonce comparison below would be testing arithmetic on other inputs.
	require.Equal(
		t,
		frozenCandidate,
		candidate,
		"candidate nonce must freeze at the pre-cutoff block nonce",
	)

	withoutEntropy, err := lcommon.CalculateEpochNonce(
		frozenCandidate, carriedLab, nil,
	)
	require.NoError(t, err)
	require.NotEqual(
		t,
		withoutEntropy.Bytes(),
		nonce,
		"epoch nonce must not be the extraEntropy-free value",
	)
	require.Equal(
		t,
		mainnetEpoch259Nonce,
		hex.EncodeToString(nonce),
		"epoch nonce must fold the pending extraEntropy update",
	)
}

// TestEpochNonce_SnapshotTipPastCutoff covers the one Mithril-bootstrap
// shape the existing suite does not: a snapshot whose tip slot lies
// PAST the candidate-freeze cutoff of its epoch. In that shape the imported
// epoch row carries CandidateNonce != EvolvingNonce — psCandidateNonce
// froze at the cutoff (before the tip) while psEvolvingNonce kept rolling
// to the tip. The existing tests always set the two equal (snapshot taken
// before the cutoff), so this exercises the distinct-values path.
//
// Expected: the bootstrap epoch's rollover must return candidate equal to
// the imported (frozen) CandidateNonce — NOT the imported EvolvingNonce,
// and NOT a value re-derived from a pre-cutoff block (there are none with
// stored nonces; pre-cutoff blocks were imported as immutable). Both the
// rollover path (CalculateEpochNonce) and the header-verification path
// (computeEpochNonceForSlot) must agree, because the first header of the
// new epoch is verified against the eagerly-cached value.
func TestEpochNonce_SnapshotTipPastCutoff(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	// The set is open before the fixture's blocks: it takes over only the
	// nonces at or below the tip a database already holds.
	OpenLiveSetForTest(t, db)
	defer dbtest.CloseDatabase(db)

	cfg := newConwayBootstrapStabilityCfg(t)

	// k=6, f=0.4 -> 4k/f = 60. Epoch [1000,1075), cutoff = 1075-60 = 1015.
	const (
		epochStart  uint64 = 1000
		epochLength uint64 = 75
		epochEnd    uint64 = epochStart + epochLength
		cutoffSlot  uint64 = 1015
		preImpSlot  uint64 = 1010 // pre-cutoff, imported immutable (no nonce row)
		snapTipSlot uint64 = 1040 // snapshot tip: PAST the cutoff
		postCutSlot uint64 = 1070 // last block of epoch (post-import)
	)

	// Imported tip-time evolving nonce (psEvolvingNonce at slot 1040).
	importedEvolving := bytes.Repeat([]byte{0xaa}, 32)
	// Imported frozen candidate (psCandidateNonce, frozen at the cutoff
	// well before the tip). Distinct from evolving on purpose.
	importedCandidate := bytes.Repeat([]byte{0xdd}, 32)
	// Per-block evolving nonce stored by post-import processing.
	nonceAtPostCut := bytes.Repeat([]byte{0xcc}, 32)

	hashPreImp := bytes.Repeat([]byte{0x10}, 32)
	hashAtSnap := bytes.Repeat([]byte{0x40}, 32)
	hashAtPostCut := bytes.Repeat([]byte{0x70}, 32)
	prevHashPreImp := bytes.Repeat([]byte{0x09}, 32)

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				// Pre-cutoff block imported as immutable: present in the blob
				// store, but with NO block_nonce row (importTip only checkpoints
				// the tip).
				if err := db.BlockCreate(models.Block{
					Slot:     preImpSlot,
					Hash:     hashPreImp,
					PrevHash: prevHashPreImp,
					Cbor:     []byte{0x80},
					Number:   1,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				// Snapshot tip block (past the cutoff).
				if err := db.BlockCreate(models.Block{
					Slot:     snapTipSlot,
					Hash:     hashAtSnap,
					PrevHash: hashPreImp,
					Cbor:     []byte{0x80},
					Number:   2,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				// Post-import block.
				if err := db.BlockCreate(models.Block{
					Slot:     postCutSlot,
					Hash:     hashAtPostCut,
					PrevHash: hashAtSnap,
					Cbor:     []byte{0x80},
					Number:   3,
					Type:     conway.BlockTypeConway,
				}, txn); err != nil {
					return err
				}
				// importTip checkpoint at the snapshot tip = imported evolving.
				if err := seedBlockNonce(t, db,
					hashAtSnap, snapTipSlot, importedEvolving, true, txn,
				); err != nil {
					return err
				}
				return seedBlockNonce(t, db,
					hashAtPostCut, postCutSlot, nonceAtPostCut, false, txn,
				)
			}),
	)

	prevEpoch := models.Epoch{
		EpochId:             100,
		StartSlot:           epochStart,
		LengthInSlots:       uint(epochLength),
		SlotLength:          1000,
		EraId:               eras.ConwayEraDesc.Id,
		Nonce:               bytes.Repeat([]byte{0xee}, 32),
		EvolvingNonce:       importedEvolving,
		CandidateNonce:      importedCandidate,
		LastEpochBlockNonce: bytes.Repeat([]byte{0xfa}, 32),
	}

	ls := &LedgerState{
		db:           db,
		currentEra:   eras.ConwayEraDesc,
		currentEpoch: prevEpoch,
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	// Header-verification (eager) path.
	hvNonce, hvEvolving, hvCandidate, hvLab, err :=
		ls.computeEpochNonceForSlot(context.Background(), epochEnd, prevEpoch)
	require.NoError(t, err)

	// Rollover (authoritative) path.
	var rNonce, rEvolving, rCandidate, rLab []byte
	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				n, ev, c, lab, err := ls.engine().CalculateEpochNonce(
					context.Background(),
					txn,
					epochEnd,
					eras.ConwayEraDesc,
					prevEpoch,
					nil,
				)
				rNonce, rEvolving, rCandidate, rLab = n, ev, c, lab
				return err
			}),
	)

	require.Equalf(
		t,
		hex.EncodeToString(importedCandidate),
		hex.EncodeToString(rCandidate),
		"with the snapshot tip past the cutoff (tip=%d, cutoff=%d), the "+
			"frozen candidate is the imported psCandidateNonce. Got %x. "+
			"If this equals importedEvolving (0xaa...) the computation "+
			"confused evolving for candidate.",
		snapTipSlot, cutoffSlot, rCandidate,
	)
	require.Equalf(
		t,
		hex.EncodeToString(nonceAtPostCut),
		hex.EncodeToString(rEvolving),
		"evolving must equal the last block's stored nonce (slot %d). Got %x.",
		postCutSlot, rEvolving,
	)
	require.NotEqual(
		t,
		hex.EncodeToString(rCandidate),
		hex.EncodeToString(rEvolving),
		"candidate (frozen pre-tip) and evolving (at tip) must differ",
	)

	// Eager path must match rollover, or the first new-epoch header is
	// verified against a nonce the rollover later disagrees with -> VRF
	// failure at turnover.
	require.Equal(t,
		hex.EncodeToString(rCandidate), hex.EncodeToString(hvCandidate),
		"eager candidate must match rollover candidate")
	require.Equal(t,
		hex.EncodeToString(rEvolving), hex.EncodeToString(hvEvolving),
		"eager evolving must match rollover evolving")
	require.Equalf(t,
		hex.EncodeToString(rNonce), hex.EncodeToString(hvNonce),
		"eager epoch nonce must match rollover epoch nonce. hv=%x rollover=%x",
		hvNonce, rNonce)
	require.Equal(t,
		hex.EncodeToString(rLab), hex.EncodeToString(hvLab),
		"eager labNonce must match rollover labNonce")
}

func TestGenesisOverlayRejectsUnavailableProtocolParams(t *testing.T) {
	t.Parallel()

	for _, available := range []bool{false, true} {
		name := "unavailable"
		if available {
			name = "available"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg := newGenesisDelegateShelleyGenesisCfg(t,
				strings.Repeat("22", 28), strings.Repeat("33", 32))
			epoch := models.Epoch{
				EpochId: 0, StartSlot: 0, LengthInSlots: 75,
				EraId: eras.BabbageEraDesc.Id,
			}
			ls := &LedgerState{
				currentEra: eras.BabbageEraDesc, currentEpoch: epoch,
				epochCache: []models.Epoch{epoch},
				config:     LedgerStateConfig{CardanoNodeConfig: cfg},
			}
			if available {
				ls.currentPParams = &babbage.BabbageProtocolParameters{}
			}
			ls.publishSnapshotsLocked()
			handled, err := ls.verifyGenesisDelegateHeaderWithEpochCache(
				t.Context(),
				&mockBabbageBlock{slot: 50}, false, ls.epochCacheSnapshot(),
			)
			if available {
				require.NoError(t, err)
				require.False(t, handled,
					"Babbage parameters correctly disable the genesis overlay")
				return
			}
			require.ErrorContains(t, err, "protocol parameters unavailable")
			require.True(
				t,
				handled,
				"unavailable parameters must not fall through as a non-overlay slot",
			)
		})
	}
}

// TestHeaderVerificationEpoch_ForecastBuildFailureDeferred pins the
// classification of a hard-fork summary that cannot be BUILT: the era shape,
// the genesis behind it, and the epoch cache are local inputs, so the failure
// says nothing about the header. ouroboros/chainsync.go routes every
// non-deferred header error to ConnectionRecycleRequestedEvent, so returning
// the build failure unwrapped recycles the honest peer that served the header
// and stalls the node at every epoch boundary.
func TestHeaderVerificationEpoch_ForecastBuildFailureDeferred(t *testing.T) {
	t.Parallel()

	ls := newShelleyOnlyForecastLedger(t)

	// Confirm the premise: the config genuinely cannot build a summary.
	_, sumErr := ls.HardForkSummary()
	require.Error(t, sumErr, "Shelley-only config must not build a shape")

	// A slot past the cached epoch forces the summary path.
	_, err := ls.headerVerificationEpoch(context.Background(), 532_000, false)
	require.Error(t, err)
	require.ErrorIs(t, err, errHeaderVerificationDeferred,
		"an unbuildable forecast must not be reported as a peer fault")
	require.True(t, IsHeaderVerificationDeferred(err))
}

// TestValidateChainSelectionHeaderCryptoAcceptsVerifiedHeader proves that a
// header whose crypto is valid and whose leader eligibility can already be
// checked against local ledger state passes with no error -- the baseline
// "fully verified" case chain selection must count toward Genesis density.
func TestValidateChainSelectionHeaderCryptoAcceptsVerifiedHeader(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{70}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	seedBlockPoolRegistration(t, db, tb.block)
	poolKeyHash := tb.block.IssuerVkey().Hash()
	// Pool owns 100% of stake, matching createTestBlock's threshold
	// assumption, at the epoch-5 block's "mark" snapshot (epoch 4).
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)
	ls.publishSnapshotsLocked()

	err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
	require.NoError(
		t,
		err,
		"a header with valid crypto and confirmed leader eligibility must verify",
	)
}

func TestPeerForkExtraEntropyDefersBeyondForecastHorizon(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{}
	snapshot := &consensusSnapshot{
		currentEpoch: models.Epoch{EpochId: 6},
	}
	_, err := ls.extraEntropyForCandidateEpoch(
		models.Epoch{
			EpochId: 8,
			EraId:   eras.ShelleyEraDesc.Id,
		},
		snapshot,
	)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	extraEntropy, err := ls.extraEntropyForCandidateEpoch(
		models.Epoch{
			EpochId: 8,
			EraId:   eras.BabbageEraDesc.Id,
		},
		snapshot,
	)
	require.NoError(t, err)
	require.Empty(t, extraEntropy)
}

func TestPeerHeaderForkPathDefersAtHistoryLimit(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	manager, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)

	ls := &LedgerState{db: db, chain: manager.PrimaryChain()}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	limit := ls.peerHeaderHistoryLimit()
	require.Positive(t, limit)

	peerHeaders := make(map[string]mockHeader, limit)
	previous := lcommon.NewBlake2b256([]byte("outside-retained-history"))
	for i := 1; i <= limit; i++ {
		var hash lcommon.Blake2b256
		binary.BigEndian.PutUint64(hash[:8], uint64(i))
		header := mockHeader{
			hash:        hash,
			prevHash:    previous,
			blockNumber: uint64(i),
			slot:        uint64(i),
		}
		peerHeaders[string(hash[:])] = header
		previous = hash
	}
	var candidateHash lcommon.Blake2b256
	binary.BigEndian.PutUint64(candidateHash[:8], uint64(limit+1))
	candidate := mockHeader{
		hash:        candidateHash,
		prevHash:    previous,
		blockNumber: uint64(limit + 1),
		slot:        uint64(limit + 1),
	}
	lookupCalls := 0
	ls.config.PeerHeaderLookupFunc = func(
		connID ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		lookupCalls++
		header, ok := peerHeaders[string(hash)]
		if !ok {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			ConnectionId: connID,
			Point: ocommon.NewPoint(
				header.slot,
				header.hash[:],
			),
			BlockHeader: header,
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, header.prevHash[:], true
	}

	_, _, found, err := ls.peerHeaderForkPath(
		ouroboros.ConnectionId{},
		candidate,
	)
	require.Equal(t, limit, lookupCalls)
	require.False(t, found)
	require.ErrorIs(t, err, errHeaderVerificationDeferred)
	require.True(t, IsHeaderVerificationDeferred(err))
	require.False(t, IsHeaderVerificationWithheld(err))
}

func TestPeerHeaderForkPathAnchorsAtSyntheticGenesis(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	genesisConfig := newHighFreqShelleyGenesisCfg(t)
	genesisConfig.ByronGenesisHash = strings.Repeat("42", 32)
	fixture.ls.config.CardanoNodeConfig = genesisConfig
	genesisHash, err := GenesisBlockHash(genesisConfig)
	require.NoError(t, err)
	first := mockHeader{
		hash:        lcommon.NewBlake2b256([]byte("genesis-child")),
		prevHash:    lcommon.NewBlake2b256(genesisHash[:]),
		blockNumber: 1,
		slot:        21,
	}
	second := mockHeader{
		hash:        lcommon.NewBlake2b256([]byte("genesis-grandchild")),
		prevHash:    first.hash,
		blockNumber: 2,
		slot:        22,
	}
	fixture.ls.config.PeerHeaderLookupFunc = func(
		connID ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, first.hash[:]) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			ConnectionId: connID,
			Point:        ocommon.NewPoint(first.slot, first.hash[:]),
			BlockHeader:  first,
			HeaderCryptoVerificationGeneration: fixture.ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, first.prevHash.Bytes(), true
	}

	ancestor, headers, found, err := fixture.ls.peerHeaderForkPath(
		fixture.connId,
		first,
	)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, ocommon.Point{}, ancestor)
	assert.Equal(t, []gledger.BlockHeader{first}, headers)

	ancestor, headers, found, err = fixture.ls.peerHeaderForkPath(
		fixture.connId,
		second,
	)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, ocommon.Point{}, ancestor)
	assert.Equal(t, []gledger.BlockHeader{first, second}, headers)
}

func TestPeerHeaderForkPathAnchorsAtNullPreviousHash(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	first := mockHeader{
		hash:        lcommon.NewBlake2b256([]byte("null-prev-hash-child")),
		prevHash:    lcommon.Blake2b256{},
		blockNumber: 1,
		slot:        21,
	}
	fixture.ls.config.PeerHeaderLookupFunc = func(
		connID ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, first.hash[:]) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			ConnectionId: connID,
			Point:        ocommon.NewPoint(first.slot, first.hash[:]),
			BlockHeader:  first,
			HeaderCryptoVerificationGeneration: fixture.ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, first.prevHash.Bytes(), true
	}

	ancestor, headers, found, err := fixture.ls.peerHeaderForkPath(
		fixture.connId,
		first,
	)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, ocommon.Point{}, ancestor)
	assert.Equal(t, []gledger.BlockHeader{first}, headers)
}

func TestValidatePeerChainSelectionHeaderCryptoUsesForkNonce(
	t *testing.T,
) {
	t.Parallel()

	cfg := newHighFreqShelleyGenesisCfg(t)
	sourceNonce := bytes.Repeat([]byte{0x21}, lcommon.Blake2b256Size)
	anchor := createTestBlockWithNonceAtSlots(
		t,
		[32]byte{80},
		sourceNonce,
		10,
		100,
		make([]byte, lcommon.Blake2b256Size),
		tamperNone,
	)
	anchorPoint := ocommon.NewPoint(
		anchor.block.SlotNumber(),
		anchor.block.Hash().Bytes(),
	)
	anchorNonce, err := eras.BabbageEraDesc.CalculateEtaVFunc(
		cfg,
		sourceNonce,
		anchor.block,
	)
	require.NoError(t, err)

	forkBlockNumber := anchor.block.BlockNumber() + 1
	forkHeader := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{81},
		sourceNonce,
		300,
		400,
		anchorPoint.Hash,
		&forkBlockNumber,
		tamperNone,
	)
	forkCandidate, err := eras.BabbageEraDesc.CalculateEtaVFunc(
		cfg,
		anchorNonce,
		forkHeader.block,
	)
	require.NoError(t, err)

	const targetEpochStart = uint64(2_000)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	// The set is open before the fixture's blocks: it takes over only the
	// nonces at or below the tip a database already holds.
	OpenLiveSetForTest(t, db)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(
		t,
		cm.PrimaryChain().AddLocalBlock(context.Background(), anchor.block),
	)
	require.NoError(t, seedBlockNonce(t, db,
		anchorPoint.Hash,
		anchorPoint.Slot,
		anchorNonce,
		false,
		nil,
	))

	localNonce := bytes.Repeat([]byte{0xa5}, lcommon.Blake2b256Size)
	localCandidate := bytes.Repeat([]byte{0xb6}, lcommon.Blake2b256Size)
	ls := &LedgerState{
		db:    db,
		chain: cm.PrimaryChain(),
		epochCache: []models.Epoch{
			{
				EpochId:             5,
				StartSlot:           0,
				SlotLength:          1_000,
				LengthInSlots:       uint(targetEpochStart),
				EraId:               eras.BabbageEraDesc.Id,
				Nonce:               sourceNonce,
				EvolvingNonce:       sourceNonce,
				CandidateNonce:      sourceNonce,
				LastEpochBlockNonce: nil,
			},
			{
				EpochId:        6,
				StartSlot:      targetEpochStart,
				SlotLength:     1_000,
				LengthInSlots:  uint(targetEpochStart),
				EraId:          eras.BabbageEraDesc.Id,
				Nonce:          localNonce,
				CandidateNonce: localCandidate,
			},
		},
		currentEra: eras.BabbageEraDesc,
		currentEpoch: models.Epoch{
			EpochId:       6,
			StartSlot:     targetEpochStart,
			LengthInSlots: uint(targetEpochStart),
			EraId:         eras.BabbageEraDesc.Id,
			Nonce:         localNonce,
		},
		currentTip: ochainsync.Tip{
			Point:       anchorPoint,
			BlockNumber: anchor.block.BlockNumber(),
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger: slog.New(
				slog.NewTextHandler(io.Discard, nil),
			),
		},
	}
	fxAttachLedgerDB(t, ls)
	peerLookup := func(peerHeader *testBlockResult) PeerHeaderLookupFunc {
		point := ocommon.NewPoint(
			peerHeader.block.SlotNumber(),
			peerHeader.block.Hash().Bytes(),
		)
		return func(
			_ ouroboros.ConnectionId,
			hash []byte,
		) (ChainsyncEvent, []byte, bool) {
			if !bytes.Equal(hash, point.Hash) {
				return ChainsyncEvent{}, nil, false
			}
			return ChainsyncEvent{
				Point: ocommon.NewPoint(
					point.Slot,
					point.Hash,
				),
				BlockHeader: peerHeader.block.Header(),
				HeaderCryptoVerificationGeneration: ls.
					CurrentHeaderCryptoVerificationGeneration(),
			}, anchorPoint.Hash, true
		}
	}
	ls.config.PeerHeaderLookupFunc = peerLookup(forkHeader)
	ls.slotsPerKESPeriod.Store(anchor.slotsPerKesPeriod)
	ls.publishSnapshotsLocked()
	require.True(t, ls.chain.HoldsPoint(context.Background(), anchorPoint))
	storedAnchorNonce, err := seedDB(t, ls.db).GetBlockNonce(anchorPoint, nil)
	require.NoError(t, err)
	require.Equal(t, anchorNonce, storedAnchorNonce)
	foldedForkNonce, err := ls.foldHeaderEtaV(
		anchorNonce,
		forkHeader.block.Header(),
	)
	require.NoError(t, err)
	require.Equal(t, forkCandidate, foldedForkNonce)
	cutoff, ready := ls.nextEpochNonceReadyCutoffSlot(ls.epochCache[0])
	require.True(t, ready)
	require.Less(t, forkHeader.block.SlotNumber(), cutoff)
	extraEntropy, err := ls.recordedExtraEntropyForEpoch(
		ls.epochCache[1].EpochId,
		ls.epochCache[1].EraId,
	)
	require.NoError(t, err)
	forkEpochNonce, err := epochengine.AssembleEpochNonce(
		forkCandidate,
		ls.epochCache[0].LastEpochBlockNonce,
		extraEntropy,
	)
	require.NoError(t, err)
	targetBlockNumber := forkHeader.block.BlockNumber() + 1
	target := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{82},
		forkEpochNonce,
		targetEpochStart,
		targetEpochStart+100,
		forkHeader.block.Hash().Bytes(),
		&targetBlockNumber,
		tamperNone,
	)
	seedBlockPoolRegistration(t, db, forkHeader.block)
	forkPool := forkHeader.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, forkPool[:], 1_000_000_000)
	seedBlockPoolRegistration(t, db, target.block)
	targetPool := target.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 5, targetPool[:], 1_000_000_000)
	require.NotEqual(t, anchor.block.Hash(), forkHeader.block.Hash())
	require.Equal(t, forkHeader.block.Hash(), target.block.Header().PrevHash())
	pathAncestor, pathHeaders, pathFound, pathErr := ls.peerHeaderForkPath(
		ouroboros.ConnectionId{},
		target.block.Header(),
	)
	require.NoError(t, pathErr)
	require.True(t, pathFound)
	require.Equal(t, anchorPoint, pathAncestor)
	require.Len(t, pathHeaders, 2)
	require.Equal(t, forkHeader.block.Hash(), pathHeaders[0].Hash())
	require.Equal(t, target.block.Hash(), pathHeaders[1].Hash())
	cachedNextNumber := target.block.BlockNumber() + 1
	cachedNext := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{93},
		forkEpochNonce,
		targetEpochStart+10,
		targetEpochStart+110,
		target.block.Hash().Bytes(),
		&cachedNextNumber,
		tamperNone,
	)
	// The extension looks up only its parent's own verdict; the rest of the
	// path comes from the cache.
	lookupCalls := 0
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		lookupCalls++
		if !bytes.Equal(hash, target.block.Hash().Bytes()) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				target.block.SlotNumber(),
				target.block.Hash().Bytes(),
			),
			BlockHeader: target.block.Header(),
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, forkHeader.block.Hash().Bytes(), true
	}
	cachedAncestor, cachedHeaders, cachedFound, cachedErr := ls.peerHeaderForkPath(
		ouroboros.ConnectionId{},
		cachedNext.block.Header(),
	)
	require.NoError(t, cachedErr)
	require.True(t, cachedFound)
	require.Equal(t, anchorPoint, cachedAncestor)
	require.Len(t, cachedHeaders, 3)
	require.Equal(
		t,
		1,
		lookupCalls,
		"a direct extension must reuse its resolved ancestry",
	)
	ls.config.PeerHeaderLookupFunc = peerLookup(forkHeader)

	peerNonce, peerEpoch, _, fork, nonceErr :=
		ls.peerChainSelectionEpochNonce(t.Context(),
			ouroboros.ConnectionId{},
			target.block.Header(),
			ls.loadConsensusSnapshot(),
		)
	require.NoError(t, nonceErr)
	require.True(t, fork)
	require.Equal(t, uint64(6), peerEpoch.EpochId)
	require.Equal(t, forkEpochNonce, peerNonce)

	localErr := ls.ValidateChainSelectionHeaderCrypto(target.block.Header())
	require.Error(t, localErr)
	require.False(t, IsHeaderVerificationDeferred(localErr))

	// The fork diverges before the candidate nonce freezes, so its next-epoch
	// headers lie more than a stability window past the intersection. Once
	// their ancestry and their own cryptography pass under the fork's nonce,
	// their ledger-view checks wait for the intersection to advance.
	requirePastForkHorizon := func(err error, msgAndArgs ...any) {
		t.Helper()
		require.ErrorIs(t, err, errHeaderVerificationDeferred, msgAndArgs...)
		require.ErrorContains(
			t, err, "past the forecast horizon", msgAndArgs...,
		)
	}
	peerErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		target.block.Header(),
	)
	requirePastForkHorizon(peerErr)
	// A fork header retained by the peer can have a verdict from before an
	// epoch-state publication. Its bytes remain useful as ancestry, but the
	// old verdict cannot authenticate the candidate in the new context.
	staleGeneration, staleContext := ls.currentHeaderVerificationContext()
	currentLookup := peerLookup(forkHeader)
	ls.config.PeerHeaderLookupFunc = func(
		connID ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		event, previous, found := currentLookup(connID, hash)
		event.HeaderCryptoVerificationGeneration = staleGeneration
		return event, previous, found
	}
	originalEpochs := cloneEpochs(ls.epochCache)
	ls.epochCache = cloneEpochs(originalEpochs)
	ls.epochCache[1].CandidateNonce = bytes.Repeat(
		[]byte{0xc7}, lcommon.Blake2b256Size,
	)
	ls.publishSnapshotsLocked()
	_, changedContext := ls.currentHeaderVerificationContext()
	require.NotEqual(t, staleContext, changedContext)
	requirePastForkHorizon(ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{}, target.block.Header(),
	), "a valid competing fork must be reverified after the context changes")

	// A second context change can leave the source nonce and folded header
	// hashes intact while invalidating the ancestor's stake state. The old
	// nonce prefix must not skip that ancestor's current-context check.
	require.NoError(t, seedDB(t, db).DeletePoolStakeSnapshotsForEpoch(
		4,
		models.PoolStakeSnapshotTypeMark,
		nil,
	))
	ls.epochCache = cloneEpochs(originalEpochs)
	ls.epochCache[1].CandidateNonce = bytes.Repeat(
		[]byte{0xc8}, lcommon.Blake2b256Size,
	)
	ls.publishSnapshotsLocked()
	staleAncestorErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{}, target.block.Header(),
	)
	require.Error(t, staleAncestorErr)
	require.ErrorContains(t, staleAncestorErr, "pool")
	ls.forkHeaderNonceCacheMutex.Lock()
	opCertLastHash := bytes.Clone(
		ls.forkHeaderPathCache[connIdKey(ouroboros.ConnectionId{})].opCertLastHash,
	)
	ls.forkHeaderNonceCacheMutex.Unlock()
	require.Empty(t, opCertLastHash,
		"opcert counters must not advance over an unverified ancestor")
	seedPoolStakeSnapshot(t, db, 4, forkPool[:], 1_000_000_000)
	requirePastForkHorizon(ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{}, target.block.Header(),
	))

	ls.epochCache = cloneEpochs(originalEpochs)
	ls.epochCache[0].Nonce = bytes.Repeat(
		[]byte{0xd8}, lcommon.Blake2b256Size,
	)
	ls.publishSnapshotsLocked()
	err = ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{}, target.block.Header(),
	)
	require.Error(t, err)
	require.False(t, IsHeaderVerificationDeferred(err),
		"a parent invalid under the new nonce must be rejected, not deferred")
	require.ErrorContains(t, err, "block header verification failed at slot 300")
	ls.epochCache = originalEpochs
	ls.publishSnapshotsLocked()
	ls.config.PeerHeaderLookupFunc = currentLookup
	requirePastForkHorizon(ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{}, target.block.Header(),
	))
	require.NoError(t, seedDB(t, db).DeletePoolStakeSnapshotsForEpoch(
		4,
		models.PoolStakeSnapshotTypeMark,
		nil,
	))
	requirePastForkHorizon(ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		target.block.Header(),
	), "a validated fork prefix should not be verified again")
	ls.removePeerHeaderHistory(connIdKey(ouroboros.ConnectionId{}))
	clearedPrefixErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		target.block.Header(),
	)
	require.Error(t, clearedPrefixErr)
	require.True(t, IsHeaderVerificationDeferred(clearedPrefixErr))
	seedPoolStakeSnapshot(t, db, 4, forkPool[:], 1_000_000_000)

	lateAnchorBlockNumber := anchor.block.BlockNumber() + 1
	lateAnchor := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{88},
		sourceNonce,
		cutoff,
		cutoff+1,
		anchorPoint.Hash,
		&lateAnchorBlockNumber,
		tamperNone,
	)
	lateAnchorEvolvingNonce, err := ls.foldHeaderEtaV(
		sourceNonce,
		lateAnchor.block.Header(),
	)
	require.NoError(t, err)
	require.NoError(t, seedBlockNonce(t, db,
		lateAnchor.block.Hash().Bytes(),
		lateAnchor.block.SlotNumber(),
		lateAnchorEvolvingNonce,
		false,
		nil,
	))
	ls.epochCache[1].EvolvingNonce = cloneNonce(lateAnchorEvolvingNonce)
	ls.publishSnapshotsLocked()
	require.NoError(
		t,
		ls.chain.AddLocalBlock(context.Background(), lateAnchor.block),
	)
	setTestLedgerTip(ls, ochainsync.Tip{
		Point: ocommon.NewPoint(
			lateAnchor.block.SlotNumber(),
			lateAnchor.block.Hash().Bytes(),
		),
		BlockNumber: lateAnchor.block.BlockNumber(),
	})
	frozenEpochNonce, err := epochengine.AssembleEpochNonce(
		localCandidate,
		ls.epochCache[0].LastEpochBlockNonce,
		extraEntropy,
	)
	require.NoError(t, err)
	lateTargetBlockNumber := lateAnchorBlockNumber + 1
	lateTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{89},
		frozenEpochNonce,
		targetEpochStart,
		targetEpochStart+100,
		lateAnchor.block.Hash().Bytes(),
		&lateTargetBlockNumber,
		tamperNone,
	)
	seedBlockPoolRegistration(t, db, lateTarget.block)
	lateTargetPool := lateTarget.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 5, lateTargetPool[:], 1_000_000_000)
	knownEpochs := ls.epochCache
	ls.epochCache = ls.epochCache[:1]
	ls.publishSnapshotsLocked()
	_, _, _, lateTargetIsFork, lateTargetNonceErr :=
		ls.peerChainSelectionEpochNonce(t.Context(),
			ouroboros.ConnectionId{},
			lateTarget.block.Header(),
			ls.loadConsensusSnapshot(),
		)
	require.NoError(t, lateTargetNonceErr)
	require.False(t, lateTargetIsFork)
	ls.epochCache = knownEpochs
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		lateTarget.block.Header(),
	), "a post-cutoff ancestor should use the frozen candidate nonce")
	withheldAncestorNumber := lateAnchorBlockNumber + 1
	withheldAncestor := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{97},
		frozenEpochNonce,
		targetEpochStart+10,
		targetEpochStart+20,
		lateAnchor.block.Hash().Bytes(),
		&withheldAncestorNumber,
		tamperNone,
	)
	withheldDescendantNumber := withheldAncestorNumber + 1
	withheldDescendant := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{98},
		frozenEpochNonce,
		targetEpochStart+30,
		targetEpochStart+40,
		withheldAncestor.block.Hash().Bytes(),
		&withheldDescendantNumber,
		tamperNone,
	)
	seedBlockPoolRegistration(t, db, withheldDescendant.block)
	withheldDescendantPool := withheldDescendant.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(
		t,
		db,
		5,
		withheldDescendantPool[:],
		1_000_000_000_000_000,
	)
	// The withheld ancestor has a snapshot row but no registration to resolve
	// its VRF key from, so its pool state is unavailable rather than absent.
	withheldAncestorPool := withheldAncestor.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(
		t,
		db,
		5,
		withheldAncestorPool[:],
		1_000_000_000_000_000,
	)
	ls.removePeerHeaderHistory(connIdKey(ouroboros.ConnectionId{}))
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, withheldAncestor.block.Hash().Bytes()) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				withheldAncestor.block.SlotNumber(),
				withheldAncestor.block.Hash().Bytes(),
			),
			BlockHeader: withheldAncestor.block.Header(),
		}, lateAnchor.block.Hash().Bytes(), true
	}
	withheldDescendantErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		withheldDescendant.block.Header(),
	)
	require.Error(t, withheldDescendantErr)
	require.True(t, IsHeaderVerificationDeferred(withheldDescendantErr))
	ls.removePeerHeaderHistory(connIdKey(ouroboros.ConnectionId{}))
	ls.config.PeerHeaderLookupFunc = peerLookup(forkHeader)

	tamperedTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{83},
		forkEpochNonce,
		targetEpochStart,
		targetEpochStart+100,
		forkHeader.block.Hash().Bytes(),
		&targetBlockNumber,
		tamperVRFProof,
	)
	tamperedErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		tamperedTarget.block.Header(),
	)
	require.Error(t, tamperedErr)
	require.False(t, IsHeaderVerificationDeferred(tamperedErr))

	inflatedBlockNumber := targetBlockNumber + 1
	inflatedTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{84},
		forkEpochNonce,
		targetEpochStart,
		targetEpochStart+100,
		forkHeader.block.Hash().Bytes(),
		&inflatedBlockNumber,
		tamperNone,
	)
	inflatedErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		inflatedTarget.block.Header(),
	)
	require.Error(t, inflatedErr)
	require.False(t, IsHeaderVerificationDeferred(inflatedErr))
	require.ErrorContains(t, inflatedErr, "block number")

	malformedForkBlockNumber := forkBlockNumber
	malformedFork := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{80},
		sourceNonce,
		anchor.block.SlotNumber(),
		anchor.block.SlotNumber(),
		anchorPoint.Hash,
		&malformedForkBlockNumber,
		tamperNone,
	)
	malformedTargetBlockNumber := malformedForkBlockNumber + 1
	malformedTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{86},
		forkEpochNonce,
		targetEpochStart,
		targetEpochStart+100,
		malformedFork.block.Hash().Bytes(),
		&malformedTargetBlockNumber,
		tamperNone,
	)
	ls.config.PeerHeaderLookupFunc = peerLookup(malformedFork)
	malformedErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		malformedTarget.block.Header(),
	)
	require.Error(t, malformedErr)
	require.False(t, IsHeaderVerificationDeferred(malformedErr))
	require.ErrorContains(t, malformedErr, "slot")

	unverifiedFork := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{81},
		sourceNonce,
		300,
		400,
		anchorPoint.Hash,
		&forkBlockNumber,
		tamperVRFProof,
	)
	unverifiedTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{82},
		forkEpochNonce,
		targetEpochStart,
		targetEpochStart+100,
		unverifiedFork.block.Hash().Bytes(),
		&targetBlockNumber,
		tamperNone,
	)
	ls.config.PeerHeaderLookupFunc = peerLookup(unverifiedFork)
	unverifiedErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		unverifiedTarget.block.Header(),
	)
	require.Error(t, unverifiedErr)
	require.False(t, IsHeaderVerificationDeferred(unverifiedErr))
	require.ErrorContains(t, unverifiedErr, "VRF")

	ls.config.PeerHeaderLookupFunc = peerLookup(forkHeader)
	require.NoError(t, seedDB(t, db).DeletePoolStakeSnapshotsForEpoch(
		5,
		models.PoolStakeSnapshotTypeMark,
		nil,
	))
	ls.currentEpoch.EpochId = 10
	ls.publishSnapshotsLocked()
	// target's own snapshot is never read: it is past its fork's horizon.
	// lateTarget is inside its horizon and elected by the pruned snapshot.
	requirePastForkHorizon(ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		target.block.Header(),
	))
	prunedErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		lateTarget.block.Header(),
	)
	require.Error(t, prunedErr)
	require.ErrorIs(t, prunedErr, errPoolSnapshotPruned)
	require.True(t, IsHeaderVerificationDeferred(prunedErr))

	ls.forkHeaderNonceCacheMutex.Lock()
	delete(ls.forkHeaderPathCache, connIdKey(ouroboros.ConnectionId{}))
	ls.forkHeaderNonceCacheMutex.Unlock()
	ls.config.PeerHeaderLookupFunc = func(
		ouroboros.ConnectionId,
		[]byte,
	) (ChainsyncEvent, []byte, bool) {
		return ChainsyncEvent{}, nil, false
	}
	missingAncestryErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		target.block.Header(),
	)
	require.Error(t, missingAncestryErr)
	require.True(t, IsHeaderVerificationWithheld(missingAncestryErr))
	require.False(t, IsHeaderVerificationDeferred(missingAncestryErr))

	invalidMissingAncestryErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		tamperedTarget.block.Header(),
	)
	require.Error(t, invalidMissingAncestryErr)
	require.True(t, IsHeaderVerificationWithheld(invalidMissingAncestryErr))

	ls.config.PeerHeaderLookupFunc = peerLookup(forkHeader)
	ls.epochCache = append(ls.epochCache, models.Epoch{
		EpochId:       7,
		StartSlot:     2 * targetEpochStart,
		SlotLength:    1_000,
		LengthInSlots: uint(targetEpochStart),
		EraId:         eras.BabbageEraDesc.Id,
		Nonce:         bytes.Repeat([]byte{0xc7}, lcommon.Blake2b256Size),
	})
	ls.epochCache = append(ls.epochCache, models.Epoch{
		EpochId:       8,
		StartSlot:     3 * targetEpochStart,
		SlotLength:    1_000,
		LengthInSlots: uint(targetEpochStart),
		EraId:         eras.BabbageEraDesc.Id,
		Nonce:         bytes.Repeat([]byte{0xc8}, lcommon.Blake2b256Size),
	})
	ls.publishSnapshotsLocked()
	twoBoundaryTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{87},
		ls.epochCache[2].Nonce,
		2*targetEpochStart,
		2*targetEpochStart+100,
		forkHeader.block.Hash().Bytes(),
		&targetBlockNumber,
		tamperNone,
	)
	twoBoundaryErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		twoBoundaryTarget.block.Header(),
	)
	require.Error(t, twoBoundaryErr)
	require.False(t, IsHeaderVerificationWithheld(twoBoundaryErr))
	require.False(t, IsHeaderVerificationDeferred(twoBoundaryErr))
	require.ErrorContains(t, twoBoundaryErr, "VRF")
	// A valid applied-tip extension can cross multiple epoch boundaries while
	// queued headers provide the candidate nonce inputs for each epoch.
	multiEpochForkMiddleNumber := lateAnchor.block.BlockNumber() + 1
	multiEpochForkMiddle := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{95},
		frozenEpochNonce,
		targetEpochStart+200,
		targetEpochStart+300,
		lateAnchor.block.Hash().Bytes(),
		&multiEpochForkMiddleNumber,
		tamperNone,
	)
	middleCandidateNonce, err := ls.foldHeaderEtaV(
		lateAnchorEvolvingNonce,
		multiEpochForkMiddle.block.Header(),
	)
	require.NoError(t, err)
	epoch7ExtraEntropy, err := ls.forecastExtraEntropyForEpoch(
		7,
		ls.epochCache[2].EraId,
	)
	require.NoError(t, err)
	multiEpochTargetNonce, err := epochengine.AssembleEpochNonce(
		middleCandidateNonce,
		lateAnchor.block.Header().PrevHash().Bytes(),
		epoch7ExtraEntropy,
	)
	require.NoError(t, err)
	multiEpochForkTargetNumber := multiEpochForkMiddleNumber + 1
	multiEpochForkTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{96},
		multiEpochTargetNonce,
		2*targetEpochStart,
		2*targetEpochStart+100,
		multiEpochForkMiddle.block.Hash().Bytes(),
		&multiEpochForkTargetNumber,
		tamperNone,
	)
	seedBlockPoolRegistration(t, db, multiEpochForkMiddle.block)
	middlePool := multiEpochForkMiddle.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 5, middlePool[:], 1_000_000_000_000_000)
	seedBlockPoolRegistration(t, db, multiEpochForkTarget.block)
	multiEpochTargetPool := multiEpochForkTarget.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(
		t,
		db,
		6,
		multiEpochTargetPool[:],
		1_000_000_000_000_000,
	)
	ls.removePeerHeaderHistory(connIdKey(ouroboros.ConnectionId{}))
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, multiEpochForkMiddle.block.Hash().Bytes()) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				multiEpochForkMiddle.block.SlotNumber(),
				multiEpochForkMiddle.block.Hash().Bytes(),
			),
			BlockHeader: multiEpochForkMiddle.block.Header(),
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, lateAnchor.block.Hash().Bytes(), true
	}
	// The middle header is already past its fork's horizon, so the nonce
	// derivation stops at its ledger-view checks.
	_, _, _, _, deriveMultiEpochErr :=
		ls.peerChainSelectionEpochNonce(t.Context(),
			ouroboros.ConnectionId{},
			multiEpochForkTarget.block.Header(),
			ls.loadConsensusSnapshot(),
		)
	requirePastForkHorizon(deriveMultiEpochErr)
	multiEpochForkErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		multiEpochForkTarget.block.Header(),
	)
	requirePastForkHorizon(multiEpochForkErr)
	require.False(t, IsHeaderVerificationWithheld(multiEpochForkErr))
	// The evolving nonce keeps folding after the candidate freezes. That
	// evolving value becomes the next epoch's starting state and contributes
	// again when a later pre-cutoff header updates the candidate.
	postCutoffNumber := multiEpochForkMiddleNumber + 1
	postCutoffHeader := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{95},
		frozenEpochNonce,
		2*targetEpochStart-10,
		2*targetEpochStart-9,
		multiEpochForkMiddle.block.Hash().Bytes(),
		&postCutoffNumber,
		tamperNone,
	)
	epoch6EvolvingNonce, err := ls.foldHeaderEtaV(
		middleCandidateNonce,
		postCutoffHeader.block.Header(),
	)
	require.NoError(t, err)
	epoch8CutoffNonce, err := epochengine.AssembleEpochNonce(
		middleCandidateNonce,
		lateAnchor.block.Header().PrevHash().Bytes(),
		epoch7ExtraEntropy,
	)
	require.NoError(t, err)
	epoch7CarryNumber := postCutoffNumber + 1
	epoch7Carry := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{96},
		epoch8CutoffNonce,
		2*targetEpochStart+100,
		2*targetEpochStart+101,
		postCutoffHeader.block.Hash().Bytes(),
		&epoch7CarryNumber,
		tamperNone,
	)
	epoch7CandidateNonce, err := ls.foldHeaderEtaV(
		epoch6EvolvingNonce,
		epoch7Carry.block.Header(),
	)
	require.NoError(t, err)
	epoch8ExtraEntropy, err := ls.forecastExtraEntropyForEpoch(
		8,
		ls.epochCache[3].EraId,
	)
	require.NoError(t, err)
	epoch8Nonce, err := epochengine.AssembleEpochNonce(
		epoch7CandidateNonce,
		multiEpochForkMiddle.block.Hash().Bytes(),
		epoch8ExtraEntropy,
	)
	require.NoError(t, err)
	epoch8TargetNumber := epoch7CarryNumber + 1
	epoch8Target := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{96},
		epoch8Nonce,
		3*targetEpochStart,
		3*targetEpochStart+100,
		epoch7Carry.block.Hash().Bytes(),
		&epoch8TargetNumber,
		tamperNone,
	)
	for _, peerHeader := range []*testBlockResult{
		postCutoffHeader,
		epoch7Carry,
		epoch8Target,
	} {
		seedBlockPoolRegistration(t, db, peerHeader.block)
		pool := peerHeader.block.IssuerVkey().Hash()
		snapshotEpoch := uint64(7)
		if peerHeader == postCutoffHeader {
			snapshotEpoch = 5
		} else if peerHeader == epoch7Carry {
			snapshotEpoch = 6
		}
		seedPoolStakeSnapshot(
			t,
			db,
			snapshotEpoch,
			pool[:],
			1_000_000_000_000_000,
		)
	}
	peerPath := []*testBlockResult{
		multiEpochForkMiddle,
		postCutoffHeader,
		epoch7Carry,
		epoch8Target,
	}
	peerHeadersByHash := make(map[string]*testBlockResult, len(peerPath))
	for _, peerHeader := range peerPath {
		peerHeadersByHash[string(peerHeader.block.Hash().Bytes())] = peerHeader
	}
	ls.removePeerHeaderHistory(connIdKey(ouroboros.ConnectionId{}))
	ls.removePeerForkNoncePrefix(connIdKey(ouroboros.ConnectionId{}))
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		peerHeader, ok := peerHeadersByHash[string(hash)]
		if !ok {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				peerHeader.block.SlotNumber(),
				peerHeader.block.Hash().Bytes(),
			),
			BlockHeader: peerHeader.block.Header(),
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, peerHeader.block.Header().PrevHash().Bytes(), true
	}
	_, _, _, _, deriveEpoch8Err :=
		ls.peerChainSelectionEpochNonce(t.Context(),
			ouroboros.ConnectionId{},
			epoch8Target.block.Header(),
			ls.loadConsensusSnapshot(),
		)
	requirePastForkHorizon(deriveEpoch8Err)
	requirePastForkHorizon(ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		epoch8Target.block.Header(),
	))
	// A multi-epoch direct extension uses the normal local-chain verifier.
	ls.removePeerForkNoncePrefix(connIdKey(ouroboros.ConnectionId{}))
	ls.config.PeerHeaderLookupFunc = peerLookup(lateAnchor)
	extensionNumber := lateAnchor.block.BlockNumber() + 1
	extension := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{88},
		ls.epochCache[2].Nonce,
		2*targetEpochStart,
		2*targetEpochStart+100,
		lateAnchor.block.Hash().Bytes(),
		&extensionNumber,
		tamperVRFProof,
	)
	extensionErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		extension.block.Header(),
	)
	require.Error(t, extensionErr)
	require.ErrorContains(t, extensionErr, "VRF")
	require.False(t, IsHeaderVerificationWithheld(extensionErr))
	require.False(t, IsHeaderVerificationDeferred(extensionErr))

	// A fetched parent can enter the primary chain while ancestry is being
	// reconstructed, before ledger application publishes it as the applied tip.
	// That chain-manager tip must not trigger local-verifier handoff.
	queuedAncestorNumber := lateAnchor.block.BlockNumber() + 1
	queuedAncestor := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{90},
		localNonce,
		targetEpochStart+10,
		targetEpochStart+11,
		lateAnchor.block.Hash().Bytes(),
		&queuedAncestorNumber,
		tamperNone,
	)
	racedTargetNumber := queuedAncestorNumber + 1
	racedTarget := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{91},
		ls.epochCache[2].Nonce,
		2*targetEpochStart,
		2*targetEpochStart+100,
		queuedAncestor.block.Hash().Bytes(),
		&racedTargetNumber,
		tamperVRFProof,
	)
	ls.removePeerHeaderHistory(connIdKey(ouroboros.ConnectionId{}))
	queuedAncestorInserted := false
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, queuedAncestor.block.Hash().Bytes()) {
			return ChainsyncEvent{}, nil, false
		}
		if !queuedAncestorInserted {
			require.NoError(
				t,
				ls.chain.AddLocalBlock(
					context.Background(),
					queuedAncestor.block,
				),
			)
			queuedAncestorInserted = true
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				queuedAncestor.block.SlotNumber(),
				queuedAncestor.block.Hash().Bytes(),
			),
			BlockHeader: queuedAncestor.block.Header(),
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, lateAnchor.block.Hash().Bytes(), true
	}
	racedErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		racedTarget.block.Header(),
	)
	require.Error(t, racedErr)
	require.ErrorContains(t, racedErr, "VRF")
	require.False(t, IsHeaderVerificationWithheld(racedErr))
	require.False(t, IsHeaderVerificationDeferred(racedErr))
	require.NoError(t, seedBlockNonce(t, db,
		queuedAncestor.block.Hash().Bytes(),
		queuedAncestor.block.SlotNumber(),
		localNonce,
		false,
		nil,
	))
	setTestLedgerTip(ls, ochainsync.Tip{
		Point: ocommon.NewPoint(
			queuedAncestor.block.SlotNumber(),
			queuedAncestor.block.Hash().Bytes(),
		),
		BlockNumber: queuedAncestor.block.BlockNumber(),
	})
	committedTipErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		racedTarget.block.Header(),
	)
	require.Error(t, committedTipErr)
	require.ErrorContains(t, committedTipErr, "VRF")
	require.False(t, IsHeaderVerificationWithheld(committedTipErr))
	require.False(t, IsHeaderVerificationDeferred(committedTipErr))
	cachedAfterTipAdvanceNumber := racedTarget.block.BlockNumber() + 1
	cachedAfterTipAdvance := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{92},
		ls.epochCache[2].Nonce,
		2*targetEpochStart+101,
		2*targetEpochStart+201,
		racedTarget.block.Hash().Bytes(),
		&cachedAfterTipAdvanceNumber,
		tamperNone,
	)
	// Only the cached tip header's own verdict is looked up, here as if it
	// had verified.
	lookupCalls = 0
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		lookupCalls++
		if !bytes.Equal(hash, racedTarget.block.Hash().Bytes()) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				racedTarget.block.SlotNumber(),
				racedTarget.block.Hash().Bytes(),
			),
			BlockHeader: racedTarget.block.Header(),
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, queuedAncestor.block.Hash().Bytes(), true
	}
	advancedAncestor, advancedPath, advancedFound, advancedErr :=
		ls.peerHeaderForkPath(
			ouroboros.ConnectionId{},
			cachedAfterTipAdvance.block.Header(),
		)
	require.NoError(t, advancedErr)
	require.True(t, advancedFound)
	require.Equal(t, queuedAncestor.block.Hash().Bytes(), advancedAncestor.Hash)
	require.Len(t, advancedPath, 2)
	require.Equal(
		t,
		1,
		lookupCalls,
		"a path resolved after the tip advanced must serve its direct extension",
	)

	pastHorizonFork := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{94},
		sourceNonce,
		1_000_000,
		1_000_100,
		anchorPoint.Hash,
		&forkBlockNumber,
		tamperNone,
	)
	pastHorizonForkErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		pastHorizonFork.block.Header(),
	)
	require.ErrorIs(t, pastHorizonForkErr, ErrHeaderBeyondForecastHorizon)

}

func TestValidatePeerChainSelectionHeaderCryptoRejectsUnverifiedSameEpochAncestor(
	t *testing.T,
) {
	t.Parallel()

	cfg := newHighFreqShelleyGenesisCfg(t)
	epochNonce := bytes.Repeat([]byte{0x21}, lcommon.Blake2b256Size)
	anchor := createTestBlockWithNonceAtSlots(
		t,
		[32]byte{80},
		epochNonce,
		2_010,
		2_011,
		make([]byte, lcommon.Blake2b256Size),
		tamperNone,
	)
	anchorPoint := ocommon.NewPoint(
		anchor.block.SlotNumber(),
		anchor.block.Hash().Bytes(),
	)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(
		t,
		cm.PrimaryChain().AddLocalBlock(context.Background(), anchor.block),
	)
	anchorNonce, err := eras.BabbageEraDesc.CalculateEtaVFunc(
		cfg,
		epochNonce,
		anchor.block,
	)
	require.NoError(t, err)
	require.NoError(t, seedBlockNonce(t, db,
		anchorPoint.Hash,
		anchorPoint.Slot,
		anchorNonce,
		false,
		nil,
	))

	epoch := models.Epoch{
		EpochId:        6,
		StartSlot:      2_000,
		SlotLength:     1_000,
		LengthInSlots:  2_000,
		EraId:          eras.BabbageEraDesc.Id,
		Nonce:          epochNonce,
		EvolvingNonce:  epochNonce,
		CandidateNonce: epochNonce,
	}
	ls := &LedgerState{
		db:           db,
		chain:        cm.PrimaryChain(),
		epochCache:   []models.Epoch{epoch},
		currentEpoch: epoch,
		currentEra:   eras.BabbageEraDesc,
		currentTip: ochainsync.Tip{
			Point:       anchorPoint,
			BlockNumber: anchor.block.BlockNumber(),
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger: slog.New(
				slog.NewTextHandler(io.Discard, nil),
			),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.slotsPerKESPeriod.Store(anchor.slotsPerKesPeriod)
	ls.publishSnapshotsLocked()

	ancestorNumber := anchor.block.BlockNumber() + 1
	unverifiedAncestor := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{81},
		epochNonce,
		2_200,
		2_201,
		anchorPoint.Hash,
		&ancestorNumber,
		tamperVRFProof,
	)
	targetNumber := ancestorNumber + 1
	target := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		[32]byte{82},
		epochNonce,
		2_300,
		2_301,
		unverifiedAncestor.block.Hash().Bytes(),
		&targetNumber,
		tamperNone,
	)
	seedBlockPoolRegistration(t, db, target.block)
	targetPool := target.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 5, targetPool[:], 1_000_000_000)
	ls.config.PeerHeaderLookupFunc = func(
		_ ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, unverifiedAncestor.block.Hash().Bytes()) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			Point: ocommon.NewPoint(
				unverifiedAncestor.block.SlotNumber(),
				unverifiedAncestor.block.Hash().Bytes(),
			),
			BlockHeader: unverifiedAncestor.block.Header(),
		}, anchorPoint.Hash, true
	}

	err = ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		target.block.Header(),
	)
	require.Error(t, err)
	require.False(t, IsHeaderVerificationDeferred(err))
	require.ErrorContains(t, err, "VRF")
}

func TestPeerChainSelectionEpochNonceUsesSeededShelleyBoundaryNonce(
	t *testing.T,
) {
	t.Parallel()

	fixture := boundaryFixtures[1]
	byronBlock := loadBoundaryBlock(t, fixture.byronFile, fixture.byronType)
	shelleyBlock := loadBoundaryBlock(
		t,
		fixture.shelleyFile,
		fixture.shelleyType,
	)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(
		t,
		cm.PrimaryChain().AddLocalBlock(context.Background(), byronBlock),
	)

	seededNonce := bytes.Repeat([]byte{0x5c}, lcommon.Blake2b256Size)
	ls := &LedgerState{
		db:    db,
		chain: cm.PrimaryChain(),
		epochCache: []models.Epoch{
			{
				EpochId:       4,
				StartSlot:     0,
				LengthInSlots: uint(fixture.shelleySlot),
				EraId:         eras.ByronEraDesc.Id,
			},
			{
				EpochId:       5,
				StartSlot:     fixture.shelleySlot,
				LengthInSlots: 432_000,
				EraId:         eras.ShelleyEraDesc.Id,
				Nonce:         seededNonce,
			},
		},
		currentEpoch: models.Epoch{EpochId: 5},
		config: LedgerStateConfig{
			PeerHeaderLookupFunc: func(
				ouroboros.ConnectionId,
				[]byte,
			) (ChainsyncEvent, []byte, bool) {
				return ChainsyncEvent{}, nil, false
			},
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	byronNonce, err := seedDB(t, db).GetBlockNonce(
		ocommon.NewPoint(byronBlock.SlotNumber(), byronBlock.Hash().Bytes()),
		nil,
	)
	require.NoError(t, err)
	require.Empty(t, byronNonce)

	nonce, epoch, _, candidate, err := ls.peerChainSelectionEpochNonce(
		t.Context(),
		ouroboros.ConnectionId{},
		shelleyBlock.Header(),
		ls.loadConsensusSnapshot(),
	)
	require.NoError(t, err)
	require.True(t, candidate)
	require.Equal(t, uint64(5), epoch.EpochId)
	require.Equal(t, seededNonce, nonce)
}

// TestValidateChainSelectionHeaderCryptoRejectsTamperedProof proves that a
// header with an internally-invalid VRF proof is a definite (non-deferred)
// failure, even while local ledger state has not caught up to the header's
// slot. An invalid header must never be counted toward Genesis density
// regardless of local sync state.
func TestValidateChainSelectionHeaderCryptoRejectsTamperedProof(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{71}, 0, tamperVRFProof)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	// Behind the block's slot, same as the deferred-eligibility fixtures
	// below -- proves a real crypto failure is not masked by state-defer
	// tolerance.
	ls.currentTip.Point.Slot = tb.block.SlotNumber() - 1
	ls.publishSnapshotsLocked()

	err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
	require.Error(t, err)
	assert.False(
		t,
		IsHeaderVerificationDeferred(err),
		"a tampered VRF proof must be a definite failure, not deferred",
	)
}

// TestValidateChainSelectionHeaderCryptoDefersAheadOfLocalState proves that a
// header this node cannot yet confirm leader eligibility for -- because local
// ledger application has not reached its slot -- is reported as deferred, not
// rejected. This is the fast-sync/Genesis-bootstrap case the fix must
// preserve: an honest peer legitimately racing ahead of local ledger apply
// must still be eligible for chain-selection density.
func TestValidateChainSelectionHeaderCryptoDefersAheadOfLocalState(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{72}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	ls.currentTip.Point.Slot = tb.block.SlotNumber() - 1
	ls.publishSnapshotsLocked()

	err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
	require.Error(t, err)
	assert.True(
		t,
		IsHeaderVerificationDeferred(err),
		"a header ahead of local ledger state must defer, not fail closed",
	)
}

// TestValidateChainSelectionHeaderCryptoDefersOnUnpublishedNonce is a
// regression test for a bot-review finding: a cached epoch entry that
// genuinely covers the header's slot but has no published nonce yet (a
// post-Byron epoch transiently, or Byron always) must defer, not hard-fail.
// ShouldVerifyChainSelectionHeaderCrypto now returns true for every
// non-Mithril slot (see TestShouldVerifyChainSelectionHeaderCryptoIgnoresMissingNonce),
// so this case is reachable in practice: without IsHeaderVerificationDeferred
// also recognizing errEpochNonceUnavailable, an honest peer whose header
// simply arrived before the local nonce was published would be treated as
// invalid and have its connection recycled.
func TestValidateChainSelectionHeaderCryptoDefersOnUnpublishedNonce(
	t *testing.T,
) {
	const targetSlot = uint64(500)
	ls := &LedgerState{
		currentEra: eras.ConwayEraDesc,
		currentTip: ochainsync.Tip{Point: ocommon.NewPoint(500, []byte("tip"))},
		epochCache: []models.Epoch{{
			EpochId:       0,
			StartSlot:     0,
			SlotLength:    1_000,
			LengthInSlots: 1_000,
			EraId:         eras.ConwayEraDesc.Id,
			Nonce:         nil,
		}},
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestEraHistoryCfg(t),
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	ls.publishSnapshotsLocked()

	err := ls.ValidateChainSelectionHeaderCrypto(
		&mockBabbageBlock{slot: targetSlot},
	)
	require.Error(t, err)
	assert.True(
		t,
		IsHeaderVerificationDeferred(err),
		"a covered epoch with no published nonce yet must defer, not "+
			"hard-fail an honest header",
	)
}

// TestShouldVerifyChainSelectionHeaderCryptoMatchesChainsyncGate proves that
// ShouldVerifyChainSelectionHeaderCrypto shares the Mithril exemption of the
// ledger's own chainsync header-queue gate: a coarse ValidateHistorical=false
// historical-sync toggle must not exempt header crypto, and only a block the
// Mithril import certified may skip it, regardless of validationEnabled. A
// peer chooses the slot its header carries, so a covered slot alone is not
// enough: the block must be on the primary chain with the trust boundary.
func TestShouldVerifyChainSelectionHeaderCryptoMatchesChainsyncGate(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{73}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	slot := tb.block.SlotNumber()
	point := ocommon.NewPoint(slot, tb.block.Hash().Bytes())

	assert.True(
		t,
		ls.ShouldVerifyChainSelectionHeaderCrypto(point),
		"verification must run once the epoch nonce is cached, "+
			"independent of validationEnabled",
	)

	ls.validationEnabled = true
	ls.publishSnapshotsLocked()
	assert.True(
		t,
		ls.ShouldVerifyChainSelectionHeaderCrypto(point),
		"verification must still run once live validation is enabled and the "+
			"epoch nonce is cached",
	)

	ls.mithrilLedgerSlot = slot
	ls.publishSnapshotsLocked()
	assert.True(
		t,
		ls.ShouldVerifyChainSelectionHeaderCrypto(point),
		"a header at a covered slot off the certified chain must be verified",
	)
	verifyNow, trusted := ls.chainsyncHeaderCryptoPolicy(point)
	assert.True(t, verifyNow)
	assert.False(t, trusted)

	require.NoError(t, db.BlockCreate(models.Block{
		ID:       1,
		Slot:     slot,
		Hash:     point.Hash,
		PrevHash: tb.block.PrevHash().Bytes(),
		Cbor:     tb.block.Cbor(),
		Number:   tb.block.BlockNumber(),
		Type:     uint(tb.block.Type()), //nolint:gosec
	}, nil))
	ls.mithrilLedgerHash = point.Hash
	assert.False(
		t,
		ls.ShouldVerifyChainSelectionHeaderCrypto(point),
		"the certified block must be exempt, matching the applied-chain gate",
	)
	verifyNow, trusted = ls.chainsyncHeaderCryptoPolicy(point)
	assert.False(t, verifyNow)
	assert.True(t, trusted)
}

// TestShouldVerifyChainSelectionHeaderCryptoIgnoresMissingNonce is a
// regression test for a bot-review finding: ShouldVerifyChainSelectionHeaderCrypto
// used to delegate to shouldEnforceBlockPipelineCrypto, which also returns
// false when the epoch nonce isn't cached yet -- a condition the chainsync
// header-queue path can safely retry later, but chain selection cannot (a
// header it skips verifying is never re-verified). That let an unverified
// peer header influence Genesis density/corroboration silently, with no
// later check. It must instead return true for any non-Mithril slot and let
// ValidateChainSelectionHeaderCrypto's own deferred-error handling decide,
// which is safe to call unconditionally.
func TestShouldVerifyChainSelectionHeaderCryptoIgnoresMissingNonce(
	t *testing.T,
) {
	const futureSlot = uint64(999_999)
	ls := &LedgerState{
		currentEra: eras.ConwayEraDesc,
		currentTip: ochainsync.Tip{Point: ocommon.NewPoint(500, []byte("tip"))},
		config: LedgerStateConfig{
			CardanoNodeConfig: newTestEraHistoryCfg(t),
			Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	ls.publishSnapshotsLocked()

	require.False(
		t,
		ls.hasCachedEpochNonceForSlot(futureSlot),
		"test setup: this slot's epoch nonce must not be cached",
	)
	assert.True(
		t,
		ls.ShouldVerifyChainSelectionHeaderCrypto(
			ocommon.NewPoint(futureSlot, nil),
		),
		"a missing epoch nonce must not exempt a non-Mithril slot from "+
			"verification -- ValidateChainSelectionHeaderCrypto must be given "+
			"the chance to return a deferred error instead",
	)

	err := ls.ValidateChainSelectionHeaderCrypto(
		&mockBabbageBlock{slot: futureSlot},
	)
	require.Error(t, err)
	assert.True(
		t,
		IsHeaderVerificationDeferred(err),
		"missing epoch data must defer, not silently pass or hard-reject",
	)
}

// prunedSnapshotFixture builds a ledger that has advanced to epoch 8 while the
// block's mark snapshot (epoch 4) has been pruned by the default 3-epoch
// pool-snapshot retention window, the way cleanupOldSnapshots leaves it.
func prunedSnapshotFixture(
	t *testing.T,
	tb *testBlockResult,
	withSummary bool,
	onChain bool,
) *LedgerState {
	t.Helper()
	return prunedSnapshotFixtureWithRegistration(
		t, tb, withSummary, onChain, true,
	)
}

// prunedSnapshotFixtureWithRegistration is prunedSnapshotFixture with the
// producer's live pool registration seeded only when registered is set.
func prunedSnapshotFixtureWithRegistration(
	t *testing.T,
	tb *testBlockResult,
	withSummary bool,
	onChain bool,
	registered bool,
) *LedgerState {
	t.Helper()
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	pool := tb.block.IssuerVkey().Hash()
	seedPoolStakeSnapshot(t, db, 4, pool[:], 1_000_000_000)
	if withSummary {
		require.NoError(t, seedDB(t, db).SaveEpochSummary(&models.EpochSummary{
			Epoch:            4,
			TotalActiveStake: types.Uint64(1_000_000_000),
			TotalPoolCount:   1,
			SnapshotReady:    true,
		}, nil))
	}
	if registered {
		seedBlockPoolRegistration(t, db, tb.block)
	}
	require.NoError(
		t,
		seedDB(t, db).DeletePoolStakeSnapshotsBeforeEpoch(5, nil),
	)

	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	hash := tb.block.Header().Hash().Bytes()
	if !onChain {
		// A different block at the same slot: the header is on a fork.
		hash = append([]byte{0xff}, hash[1:]...)
	}
	require.NoError(
		t,
		cm.PrimaryChain().AddRawBlocks(context.Background(), []chain.RawBlock{{
			Slot:        tb.block.SlotNumber(),
			Hash:        hash,
			BlockNumber: 1,
			Type:        1,
			Cbor:        []byte{0x80},
		}}),
	)
	ls.chain = cm.PrimaryChain()

	ls.currentEpoch = models.Epoch{EpochId: 8}
	ls.currentTip = ochainsync.Tip{Point: ocommon.Point{
		Slot: tb.block.SlotNumber() + 1_000,
	}}
	ls.publishSnapshotsLocked()
	return ls
}

// A header the node already applied must not be re-judged against pool
// snapshots the retention window has since pruned.
func TestValidateChainSelectionHeaderCryptoAppliedHeaderSurvivesPruning(
	t *testing.T,
) {
	t.Parallel()
	for _, withSummary := range []bool{false, true} {
		name := "no-summary"
		if withSummary {
			name = "summary"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tb := createTestBlock(t, [32]byte{30}, 0, tamperNone)
			ls := prunedSnapshotFixture(t, tb, withSummary, true)
			err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
			assert.NoError(t, err)
		})
	}
}

// A block can join the chain with its state checks deferred until the ledger
// applies it, so holding the point is not enough to skip verification while
// the ledger tip is still behind the header's slot.
func TestValidateChainSelectionHeaderCryptoChainHeldUnappliedHeaderStillVerified(
	t *testing.T,
) {
	t.Parallel()
	tb := createTestBlock(t, [32]byte{34}, 0, tamperVRFProof)
	ls := prunedSnapshotFixture(t, tb, true, true)
	ls.Lock()
	ls.currentTip = ochainsync.Tip{Point: ocommon.Point{
		Slot: tb.block.SlotNumber() - 1,
	}}
	ls.publishSnapshotsLocked()
	ls.Unlock()
	err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
	require.Error(t, err)
	assert.False(t, IsHeaderVerificationDeferred(err), "%v", err)
}

// A header on a fork is still verified, but pruned history is "cannot
// evaluate" (deferred), not proof the pool is absent.
func TestValidateChainSelectionHeaderCryptoForkHeaderPrunedSnapshotDefers(
	t *testing.T,
) {
	t.Parallel()
	for _, withSummary := range []bool{false, true} {
		name := "no-summary"
		if withSummary {
			name = "summary"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tb := createTestBlock(t, [32]byte{31}, 0, tamperNone)
			ls := prunedSnapshotFixture(t, tb, withSummary, false)
			err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
			require.Error(t, err)
			assert.True(
				t,
				IsHeaderVerificationDeferred(err),
				"pruned snapshot must defer, not reject: %v",
				err,
			)
		})
	}
}

// A fork header from a pool that has since left the live pool table cannot be
// judged once its electing snapshot is pruned: a surviving epoch summary
// reports stake, but the missing row is not proof the pool was absent.
func TestValidateChainSelectionHeaderCryptoForkHeaderPrunedSnapshotUnregisteredPoolDefers(
	t *testing.T,
) {
	t.Parallel()
	for _, withSummary := range []bool{false, true} {
		name := "no-summary"
		if withSummary {
			name = "summary"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tb := createTestBlock(t, [32]byte{34}, 0, tamperNone)
			ls := prunedSnapshotFixtureWithRegistration(
				t, tb, withSummary, false, false,
			)
			err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
			require.Error(t, err)
			assert.ErrorIs(t, err, models.ErrPoolNotFound)
			assert.ErrorIs(t, err, errPoolSnapshotPruned)
			assert.True(
				t,
				IsHeaderVerificationDeferred(err),
				"pruned snapshot must defer, not reject: %v",
				err,
			)
			assert.False(t, headerFailureBlamesPeer(err), "%v", err)
		})
	}
}

// Header crypto is still checked for a header that is not on the chain, even
// when its stake snapshot is pruned.
func TestValidateChainSelectionHeaderCryptoForkHeaderStillVerified(
	t *testing.T,
) {
	t.Parallel()
	tb := createTestBlock(t, [32]byte{32}, 0, tamperVRFProof)
	ls := prunedSnapshotFixture(t, tb, true, false)
	err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
	require.Error(t, err)
	assert.False(t, IsHeaderVerificationDeferred(err), "%v", err)
}

// A pool absent from a populated, unpruned snapshot is still a hard
// rejection.
func TestValidateChainSelectionHeaderCryptoPoolAbsentFromPopulatedSnapshotRejects(
	t *testing.T,
) {
	t.Parallel()
	tb := createTestBlock(t, [32]byte{33}, 0, tamperNone)
	ls := prunedSnapshotFixture(t, tb, true, false)
	other := make([]byte, 28)
	other[0] = 0xee
	seedPoolStakeSnapshot(t, ls.db, 4, other, 1_000_000_000)
	err := ls.ValidateChainSelectionHeaderCrypto(tb.block.Header())
	require.Error(t, err)
	assert.False(t, IsHeaderVerificationDeferred(err), "%v", err)
	assert.Contains(t, err.Error(), "has no stake in epoch 4 snapshot")
}

// TestVerifyRegisteredVrfKey_RejectsUnregisteredOrMismatchedKey verifies the
// consensus-critical binding of a block's VRF verification key to the producing
// pool's on-chain registered VRF key. The VRF proof is validated only against
// the key carried in the header, so a block whose VRF key is not the one the
// pool registered must be rejected — otherwise an attacker can grind VRF keys
// offline and win slots regardless of stake. With no pool registration present
// for the block's issuer, the block's VRF key cannot match any registered key,
// so verification must fail (it must never pass by default).
func TestVerifyRegisteredVrfKey_RejectsUnregisteredOrMismatchedKey(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{71}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	// No pool registration seeded for this block's issuer, so the header's VRF
	// key is not bound to any registered VRF key.
	err := ls.verifyRegisteredVrfKey(tb.block, blockEpochId(t, ls, tb.block))
	require.Error(
		t,
		err,
		"a block whose VRF key is not the issuer pool's registered VRF key must be rejected",
	)
	// The rejection is specifically about the VRF key / pool registration, not
	// some unrelated failure.
	msg := err.Error()
	assert.True(
		t,
		containsAny(
			msg,
			"VRF key",
			"registered VRF key",
			"registration lookup",
		),
		"rejection should cite the VRF-key registration binding, got: %s",
		msg,
	)

	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, vrfKey)
	// A pool the set holds a certificate of, but no registration: nothing
	// binds the header VRF key to it.
	poolKeyHash := tb.block.IssuerVkey().Hash()
	fxSeed(t, db, LedgerChanges{PoolEvents: []PoolEventChange{{
		Pool:  poolKeyHash.Bytes(),
		Event: PoolEvent{Slot: 1, RetiringEpoch: 9},
	}}})

	err = ls.verifyRegisteredVrfKey(tb.block, blockEpochId(t, ls, tb.block))
	require.Error(
		t,
		err,
		"a pool without a registration must not bind the header VRF key",
	)
	assert.Contains(t, err.Error(), "registered VRF key hash unavailable")
}

// TestVerifyRegisteredVrfKeyAcceptsAFirstRegistrationInsideTheCapturedEpoch
// pins the reference behaviour for a pool that has only ever registered once,
// inside the epoch the electing snapshot was captured in.
//
// cardano-ledger's POOL rule inserts a first registration into psStakePools
// immediately and defers only a re-registration through
// psFutureStakePoolParams (Shelley/Rules/Pool.hs), so such a pool is already
// in psStakePools when SNAP runs and the snapshot carries its VRF key. The
// parameter cutoff predates that registration, so resolving strictly at the
// cutoff finds nothing — and rejecting there would reject a canonical block
// from every pool for its first epochs, which is what this test previously
// asserted.
func TestVerifyRegisteredVrfKeyAcceptsAFirstRegistrationInsideTheCapturedEpoch(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{76}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	blockSlot := tb.block.SlotNumber()
	ls.epochCache = []models.Epoch{
		{EpochId: 4, StartSlot: 0, LengthInSlots: uint(blockSlot)},
		{EpochId: 5, StartSlot: blockSlot, LengthInSlots: 1_000_000},
	}
	ls.publishSnapshotsLocked()

	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	poolKeyHash := tb.block.IssuerVkey().Hash()
	require.NoError(t, fxImportPool(t, db, t.Context(), nil, &models.Pool{
		PoolKeyHash: poolKeyHash[:],
		VrfKeyHash:  lcommon.Blake2b256Hash(vrfKey).Bytes(),
	}, &models.PoolRegistration{
		PoolKeyHash: poolKeyHash[:],
		VrfKeyHash:  lcommon.Blake2b256Hash(vrfKey).Bytes(),
		AddedSlot:   blockSlot,
	}))
	require.NoError(t, fxSeedSnapshot(t, db, &models.PoolStakeSnapshot{
		Epoch:        4,
		SnapshotType: models.PoolStakeSnapshotTypeMark,
		PoolKeyHash:  poolKeyHash[:],
		TotalStake:   1,
		CapturedSlot: blockSlot,
	}))

	require.NoError(t, ls.verifyRegisteredVrfKey(tb.block, 5),
		"a pool whose only registration lands inside the captured epoch is "+
			"in psStakePools when SNAP runs, so the snapshot carries its key")
}

// TestVerifyRegisteredVrfKey_AcceptsMatchingKeyRejectsMismatch is the
// positive-and-mismatch counterpart to the unregistered-pool case: it proves
// the binding accepts a block whose header VRF key hashes to the pool's
// registered VRF key hash, and rejects one whose does not. The VRF proof is
// only ever validated against the header-carried key, so this equality is the
// sole barrier preventing an attacker from registering with one VRF key and
// producing blocks with a different, offline-ground key.
func TestVerifyRegisteredVrfKey_AcceptsMatchingKeyRejectsMismatch(
	t *testing.T,
) {
	t.Parallel()

	// --- Matching registered VRF key is accepted ---
	tbMatch := createTestBlock(t, [32]byte{72}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tbMatch.epochNonce)

	matchVrfKey, ok, err := headerVrfKeyFromBodyCbor(tbMatch.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, matchVrfKey)

	matchPoolKeyHash := tbMatch.block.IssuerVkey().Hash()
	seedPoolRegistration(
		t,
		db,
		matchPoolKeyHash[:],
		lcommon.Blake2b256Hash(matchVrfKey).Bytes(),
	)

	require.NoError(
		t,
		ls.verifyRegisteredVrfKey(
			tbMatch.block,
			blockEpochId(t, ls, tbMatch.block),
		),
		"block whose header VRF key hashes to the pool's registered "+
			"VRF key hash must be accepted",
	)

	// --- Mismatched registered VRF key is rejected ---
	tbMismatch := createTestBlock(t, [32]byte{73}, 0, tamperNone)
	mismatchVrfKey, ok, err := headerVrfKeyFromBodyCbor(
		tbMismatch.block.Header(),
	)
	require.NoError(t, err)
	require.True(t, ok)

	wrongVrfKeyHash := make([]byte, len(lcommon.Blake2b256{}))
	for i := range wrongVrfKeyHash {
		wrongVrfKeyHash[i] = 0xAB
	}
	// Guard against an accidental collision with the block's real VRF key hash.
	require.NotEqual(
		t,
		lcommon.Blake2b256Hash(mismatchVrfKey).Bytes(),
		wrongVrfKeyHash,
	)

	mismatchPoolKeyHash := tbMismatch.block.IssuerVkey().Hash()
	seedPoolRegistration(t, db, mismatchPoolKeyHash[:], wrongVrfKeyHash)

	err = ls.verifyRegisteredVrfKey(
		tbMismatch.block,
		blockEpochId(t, ls, tbMismatch.block),
	)
	require.Error(
		t,
		err,
		"block whose header VRF key does not match the registered "+
			"VRF key must be rejected",
	)
	assert.Contains(t, err.Error(), "VRF key does not match")
}

func TestVerifyRegisteredVrfKey_AcceptsRetiredPoolRegistration(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{74}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, vrfKey)

	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedPoolRegistration(
		t,
		db,
		poolKeyHash[:],
		lcommon.Blake2b256Hash(vrfKey).Bytes(),
	)

	require.NoError(t, seedDB(t, db).SetEpoch(
		0,
		0,
		nil,
		nil,
		nil,
		nil,
		0,
		1,
		1_000,
		nil,
	))
	require.NoError(t, seedDB(t, db).SetEpoch(
		2_000,
		2,
		nil,
		nil,
		nil,
		nil,
		0,
		1,
		1_000,
		nil,
	))
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.Point{
			Slot: 2_000,
			Hash: make([]byte, 32),
		},
		BlockNumber: 2,
	}, nil))

	// The pool's retirement certificate at slot 2, for epoch 2, which the
	// tip has reached.
	fxSeed(t, db, LedgerChanges{PoolEvents: []PoolEventChange{{
		Pool:  poolKeyHash.Bytes(),
		Event: PoolEvent{Slot: 2, RetiringEpoch: 2},
	}}})
	_, err = seedDB(t, db).GetPool(
		t.Context(), lcommon.PoolKeyHash(poolKeyHash), false, nil,
	)
	require.ErrorIs(t, err, models.ErrPoolNotFound,
		"the fixture's pool must have retired")

	require.NoError(
		t,
		ls.verifyRegisteredVrfKey(tb.block, blockEpochId(t, ls, tb.block)),
		"registered VRF-key binding must not depend on current-tip "+
			"active pool filtering",
	)
}

func TestVerifyRegisteredVrfKey_UsesLatestRegistrationBeforePoolRowHash(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{75}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)

	vrfKey, ok, err := headerVrfKeyFromBodyCbor(tb.block.Header())
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, vrfKey)
	registeredVrfHash := lcommon.Blake2b256Hash(vrfKey).Bytes()

	staleVrfHash := make([]byte, len(lcommon.Blake2b256{}))
	for i := range staleVrfHash {
		staleVrfHash[i] = 0xCD
	}
	require.NotEqual(t, registeredVrfHash, staleVrfHash)

	poolKeyHash := tb.block.IssuerVkey().Hash()
	err = fxImportPool(t, db, t.Context(), nil, &models.Pool{
		PoolKeyHash: poolKeyHash[:],
		VrfKeyHash:  staleVrfHash,
	}, &models.PoolRegistration{
		PoolKeyHash: poolKeyHash[:],
		VrfKeyHash:  registeredVrfHash,
		AddedSlot:   1,
	})
	require.NoError(t, err)

	require.NoError(
		t,
		ls.verifyRegisteredVrfKey(tb.block, blockEpochId(t, ls, tb.block)),
		"latest registration VRF hash should take precedence over stale "+
			"denormalized pool VRF hash",
	)
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if len(sub) > 0 && len(s) >= len(sub) {
			for i := 0; i+len(sub) <= len(s); i++ {
				if s[i:i+len(sub)] == sub {
					return true
				}
			}
		}
	}
	return false
}

// TestDeferredHeaderMarkerWithoutSourceStillHonoured covers a marker with the
// one-byte payload a database from an earlier version carries: it must force
// the apply-time check, repopulate into the in-memory set, and be removed once
// the check passes.
func TestDeferredHeaderMarkerWithoutSourceStillHonoured(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{48}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())
	poolKeyHash := tb.block.IssuerVkey().Hash()
	seedBlockPoolRegistration(t, db, tb.block)
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash[:], 1_000_000_000)

	require.NoError(t, db.SetDeferredHeaderMarker(
		headerValidationPointKey(point),
	))
	require.NoError(t, ls.repopulateDeferredHeaderValidation())
	ls.deferredHeaderValidationMu.Lock()
	_, restored := ls.deferredHeaderValidation[headerValidationPointKey(point)]
	ls.deferredHeaderValidationMu.Unlock()
	require.True(t, restored)
	require.True(t, ls.consumeDeferredHeaderValidation(point))

	required, _, err := ls.deferredHeaderValidationRequired(point)
	require.NoError(t, err)
	require.True(t, required, "the marker must gate apply")

	require.NoError(
		t,
		db.Transaction(context.Background(), true).
			Do(func(txn *database.Txn) error {
				return ls.verifyDeferredBlockHeaderState(
					context.Background(),
					txn,
					point,
					tb.block,
				)
			}),
	)
	held, err := db.HasDeferredHeaderMarker(headerValidationPointKey(point))
	require.NoError(t, err)
	require.False(t, held, "the marker must be removed after apply")
}

// TestGenesisOverlayForecastsNextEpochInEraUpdate reproduces the preview
// from-genesis stall at slot 172780. The epoch 1->2 boundary enacts a
// decentralization decrease (d=1 to d=0) voted by the genesis delegates in
// epoch 1. The first epoch-2 header is verified before the rollover persists a
// pparams row for epoch 2, so the only row for the era is epoch 0's d=1. The
// overlay decision must forecast the pending update instead of reading that
// older row, which classifies every epoch-2 slot as a non-active overlay slot.
func TestGenesisOverlayForecastsNextEpochInEraUpdate(t *testing.T) {
	t.Parallel()

	genesisCfg := newGenesisDelegateShelleyGenesisCfgWithActiveSlots(
		t,
		strings.Repeat("00", lcommon.Blake2b224Size),
		strings.Repeat("00", lcommon.Blake2b256Size),
		"0.05",
	)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	epochZero := models.Epoch{
		EpochId:       0,
		StartSlot:     0,
		LengthInSlots: 86_400,
		SlotLength:    1,
		EraId:         eras.AlonzoEraDesc.Id,
	}
	epochOne := models.Epoch{
		EpochId:       1,
		StartSlot:     86_400,
		LengthInSlots: 86_400,
		SlotLength:    1,
		EraId:         eras.AlonzoEraDesc.Id,
	}
	epochTwo := models.Epoch{
		EpochId:       2,
		StartSlot:     172_800,
		LengthInSlots: 86_400,
		SlotLength:    1,
		EraId:         eras.AlonzoEraDesc.Id,
	}
	initialPParams := &alonzo.AlonzoProtocolParameters{
		MaxBlockBodySize:   65_536,
		MaxTxSize:          16_384,
		MaxBlockHeaderSize: 1_100,
		Decentralization:   &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	initialCbor, err := cbor.Encode(initialPParams)
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		initialCbor, 0, 0, eras.AlonzoEraDesc.Id, nil,
	))
	// {12: 0/1}: the decentralization update every preview genesis delegate
	// submitted at slot 86600.
	update, err := hex.DecodeString("a10cd81e820001")
	require.NoError(t, err)
	require.NoError(t, fxSeedPParamUpdate(t, db, bytes.Repeat([]byte{0x11}, lcommon.Blake2b224Size), update, 86_600, 1))

	ls := &LedgerState{
		db:             db,
		currentEpoch:   epochOne,
		currentEra:     eras.AlonzoEraDesc,
		currentPParams: initialPParams,
		// The published cache already holds epoch 2 before its rollover,
		// as it does during a live sync.
		epochCache: []models.Epoch{epochZero, epochOne, epochTwo},
		config: LedgerStateConfig{
			CardanoNodeConfig: genesisCfg,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	block := &mockBoundaryAlonzoBlock{
		Block: &mockBabbageBlock{slot: 172_836},
		slot:  172_836,
	}
	pparams := ls.genesisOverlayProtocolParamsForBlock(t.Context(), block)
	require.NotNil(t, pparams)
	require.Equal(t, big.NewRat(0, 1), epochengine.DecentralizationParam(pparams))
	_, status, err := ls.genesisOverlayDelegationForBlockWithEpochCache(
		t.Context(),
		block,
		genesisCfg.ShelleyGenesis(),
		ls.epochCache,
	)
	require.NoError(t, err)
	assert.Equal(t, genesisOverlayNone, status)
}

// TestGenesisOverlayKeepsFrozenParametersAfterEmptyEpoch pins that a TPraos
// block in the epoch after a tip beyond an empty epoch is led under the
// parameters in force at the ledger epoch label. NEWEPOCH enacts only for the
// successor of the label, so the pending decentralization update does not apply
// to this boundary.
func TestGenesisOverlayKeepsFrozenParametersAfterEmptyEpoch(t *testing.T) {
	t.Parallel()

	genesisCfg := newGenesisDelegateShelleyGenesisCfgWithActiveSlots(
		t,
		strings.Repeat("00", lcommon.Blake2b224Size),
		strings.Repeat("00", lcommon.Blake2b256Size),
		"0.05",
	)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck

	epoch := func(id uint64) models.Epoch {
		return models.Epoch{
			EpochId:       id,
			StartSlot:     id * 86_400,
			LengthInSlots: 86_400,
			SlotLength:    1,
			EraId:         eras.AlonzoEraDesc.Id,
		}
	}
	initialPParams := &alonzo.AlonzoProtocolParameters{
		MaxBlockBodySize:   65_536,
		MaxTxSize:          16_384,
		MaxBlockHeaderSize: 1_100,
		Decentralization:   &cbor.Rat{Rat: big.NewRat(1, 1)},
	}
	initialCbor, err := cbor.Encode(initialPParams)
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		initialCbor, 0, 0, eras.AlonzoEraDesc.Id, nil,
	))
	// {12: 0/1}, submitted in epoch 2 for the boundary into epoch 3.
	update, err := hex.DecodeString("a10cd81e820001")
	require.NoError(t, err)
	require.NoError(t, fxSeedPParamUpdate(t, db, bytes.Repeat([]byte{0x11}, lcommon.Blake2b224Size), update, 2*86_400+200, 2))

	ls := &LedgerState{
		db:             db,
		currentEpoch:   epoch(2),
		currentEra:     eras.AlonzoEraDesc,
		currentPParams: initialPParams,
		// Epoch 1 was empty, so the label stayed at 0 and epoch 3 is not the
		// successor of the label.
		epochCache: []models.Epoch{epoch(0), epoch(2), epoch(3)},
		config: LedgerStateConfig{
			CardanoNodeConfig: genesisCfg,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	block := &mockBoundaryAlonzoBlock{
		Block: &mockBabbageBlock{slot: 3*86_400 + 36},
		slot:  3*86_400 + 36,
	}
	pparams := ls.genesisOverlayProtocolParamsForBlock(t.Context(), block)
	require.NotNil(t, pparams)
	require.Equal(t, big.NewRat(1, 1), epochengine.DecentralizationParam(pparams))
}

func TestValidatePeerChainSelectionHeaderCryptoUsesCandidateOpCertState(
	t *testing.T,
) {
	t.Parallel()

	cfg := newHighFreqShelleyGenesisCfg(t)
	epochNonce := bytes.Repeat([]byte{0x42}, lcommon.Blake2b256Size)
	seed := [32]byte{0x31}
	anchor := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		10,
		100,
		make([]byte, lcommon.Blake2b256Size),
		nil,
		tamperNone,
		5,
	)
	anchorPoint := ocommon.NewPoint(
		anchor.block.SlotNumber(),
		anchor.block.Hash().Bytes(),
	)
	mainOneNumber := anchor.block.BlockNumber() + 1
	mainOne := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		150,
		160,
		anchorPoint.Hash,
		&mainOneNumber,
		tamperNone,
		6,
	)
	mainTwoNumber := mainOne.block.BlockNumber() + 1
	mainTwo := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		170,
		180,
		mainOne.block.Hash().Bytes(),
		&mainTwoNumber,
		tamperNone,
		7,
	)
	forkNumber := anchor.block.BlockNumber() + 1
	forkParent := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		300,
		310,
		anchorPoint.Hash,
		&forkNumber,
		tamperNone,
		6,
	)
	forkChildNumber := forkParent.block.BlockNumber() + 1
	forkChild := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		320,
		330,
		forkParent.block.Hash().Bytes(),
		&forkChildNumber,
		tamperNone,
		5,
	)
	alternativeNumber := forkParent.block.BlockNumber() + 1
	alternativeChild := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		340,
		350,
		forkParent.block.Hash().Bytes(),
		&alternativeNumber,
		tamperNone,
		6,
	)

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	// The set is open before the fixture seeds it, so the seeds are
	// LedgerDB state rather than rows of an earlier release's store.
	OpenLiveSetForTest(t, db)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	manager, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	for _, block := range []*testBlockResult{anchor, mainOne, mainTwo} {
		require.NoError(
			t,
			manager.PrimaryChain().AddLocalBlock(context.Background(), block.block),
		)
	}
	poolKeyHash := lcommon.PoolKeyHash(anchor.block.IssuerVkey().Hash())
	seedBlockPoolRegistration(t, db, anchor.block)
	for _, block := range []*testBlockResult{anchor, mainOne, mainTwo} {
		opCert, ok := opCertFromHeader(block.block.Header())
		require.True(t, ok)
		require.NoError(
			t,
			seedDB(t, db).UpdatePoolOpCertSequence(
				context.Background(),
				poolKeyHash,
				opCert.IssueNumber,
				block.block.SlotNumber(),
				nil,
			),
		)
	}
	seedPoolStakeSnapshot(t, db, 4, poolKeyHash.Bytes(), 1_000_000_000)

	anchorNonce, err := eras.BabbageEraDesc.CalculateEtaVFunc(
		cfg,
		epochNonce,
		anchor.block,
	)
	require.NoError(t, err)
	require.NoError(t, seedBlockNonce(t, db,
		anchorPoint.Hash,
		anchorPoint.Slot,
		anchorNonce,
		false,
		nil,
	))

	ls := &LedgerState{
		db:    db,
		chain: manager.PrimaryChain(),
		epochCache: []models.Epoch{{
			EpochId:             5,
			StartSlot:           0,
			SlotLength:          1_000,
			LengthInSlots:       2_000,
			EraId:               eras.BabbageEraDesc.Id,
			Nonce:               epochNonce,
			EvolvingNonce:       epochNonce,
			CandidateNonce:      epochNonce,
			LastEpochBlockNonce: nil,
		}},
		currentEra: eras.BabbageEraDesc,
		currentEpoch: models.Epoch{
			EpochId:       5,
			StartSlot:     0,
			LengthInSlots: 2_000,
			EraId:         eras.BabbageEraDesc.Id,
			Nonce:         epochNonce,
		},
		currentTip: ochainsync.Tip{
			Point: ocommon.NewPoint(
				mainTwo.block.SlotNumber(),
				mainTwo.block.Hash().Bytes(),
			),
			BlockNumber: mainTwo.block.BlockNumber(),
		},
		config: LedgerStateConfig{
			CardanoNodeConfig: cfg,
			Logger: slog.New(
				slog.NewTextHandler(io.Discard, nil),
			),
		},
	}
	fxAttachLedgerDB(t, ls)
	ls.slotsPerKESPeriod.Store(anchor.slotsPerKesPeriod)
	parentPoint := ocommon.NewPoint(
		forkParent.block.SlotNumber(),
		forkParent.block.Hash().Bytes(),
	)
	ls.config.PeerHeaderLookupFunc = func(
		connID ouroboros.ConnectionId,
		hash []byte,
	) (ChainsyncEvent, []byte, bool) {
		if !bytes.Equal(hash, parentPoint.Hash) {
			return ChainsyncEvent{}, nil, false
		}
		return ChainsyncEvent{
			ConnectionId: connID,
			Point:        parentPoint,
			BlockHeader:  forkParent.block.Header(),
			HeaderCryptoVerificationGeneration: ls.
				CurrentHeaderCryptoVerificationGeneration(),
		}, anchorPoint.Hash, true
	}
	ls.publishSnapshotsLocked()

	require.NoError(t, ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		forkParent.block.Header(),
	), "fork counter is based at its intersection, not the later main tip")
	regressionErr := ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		forkChild.block.Header(),
	)
	require.Error(t, regressionErr)
	require.ErrorContains(t, regressionErr, "opcert")

	require.NoError(t, ls.ValidatePeerChainSelectionHeaderCrypto(
		ouroboros.ConnectionId{},
		alternativeChild.block.Header(),
	), "a rejected child must not advance the candidate counter cache")
}

func TestValidatePeerForkOpCertCountersAllowsQueuedLinearChild(
	t *testing.T,
) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	manager, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)

	epochNonce := bytes.Repeat([]byte{0x51}, lcommon.Blake2b256Size)
	seed := [32]byte{0x31}
	anchor := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		10,
		100,
		make([]byte, lcommon.Blake2b256Size),
		nil,
		tamperNone,
		0,
	)
	require.NoError(t, manager.PrimaryChain().AddLocalBlock(
		context.Background(),
		anchor.block,
	))

	parentNumber := anchor.block.BlockNumber() + 1
	parent := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		150,
		160,
		anchor.block.Hash().Bytes(),
		&parentNumber,
		tamperNone,
		1,
	)
	require.NoError(t, manager.PrimaryChain().AddVerifiedBlockHeader(
		context.Background(),
		parent.block.Header(),
	))

	childNumber := parent.block.BlockNumber() + 1
	child := createTestBlockWithNonceAtSlotsAndBlockNumber(
		t,
		seed,
		epochNonce,
		170,
		180,
		parent.block.Hash().Bytes(),
		&childNumber,
		tamperNone,
		2,
	)
	ls := &LedgerState{db: db, chain: manager.PrimaryChain()}
	ls.config.PeerHeaderLookupFunc = func(
		ouroboros.ConnectionId, []byte,
	) (ChainsyncEvent, []byte, bool) {
		return ChainsyncEvent{}, nil, false
	}
	fxAttachLedgerDB(t, ls)
	require.NoError(t, ls.validatePeerForkOpCertCounters(
		context.Background(),
		ouroboros.ConnectionId{},
		child.block.Header(),
	))
}

func TestLeaderStakeSnapshotEpochInCacheFollowsTheLedgerLabel(t *testing.T) {
	t.Parallel()

	rows := func(ids ...uint64) []models.Epoch {
		out := make([]models.Epoch, 0, len(ids))
		for _, id := range ids {
			out = append(out, models.Epoch{EpochId: id})
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		cache []models.Epoch
		epoch uint64
		want  uint64
	}{
		{name: "contiguous", cache: rows(3, 4, 5), epoch: 5, want: 4},
		{name: "successor not yet cached", cache: rows(3, 4, 5), epoch: 6, want: 5},
		{name: "jump target", cache: rows(3, 4, 5, 9), epoch: 9, want: 4},
		{name: "row after jump target", cache: rows(3, 4, 5, 9, 10), epoch: 10, want: 4},
		{name: "past a jump not yet cached", cache: rows(3, 4, 5, 9), epoch: 11, want: 4},
		{name: "before the gap", cache: rows(3, 4, 5, 9), epoch: 4, want: 3},
		{name: "no cached row", cache: nil, epoch: 7, want: 6},
	} {
		assert.Equal(t, tc.want,
			leaderStakeSnapshotEpochInCache(tc.epoch, tc.cache), tc.name)
	}
}

// TestPrunePoolSnapshotsWithRetentionFloor_KeepsDistributionFrozenByAnEmptyEpoch
// pins that cleanup after an empty epoch leaves the snapshot nesPd still
// corresponds to. The ledger epoch label stops advancing, so no later epoch
// ever captures a replacement and every block is elected by the one row
// captured before the gap, which the default window and the depth backstop
// would otherwise reach.
func TestPrunePoolSnapshotsWithRetentionFloor_KeepsDistributionFrozenByAnEmptyEpoch(
	t *testing.T,
) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{74}, 0, tamperNone)
	ls, _ := newEligibilityTestLedger(t, tb.epochNonce)
	row := func(id uint64) models.Epoch {
		return models.Epoch{
			EpochId:       id,
			StartSlot:     id * 1_000,
			LengthInSlots: 1_000,
			Nonce:         tb.epochNonce,
		}
	}
	// Label 40, then a jump to 60: epochs 41-59 are empty.
	ls.epochCache = []models.Epoch{row(40), row(60), row(61)}
	ls.publishSnapshotsLocked()

	for _, tc := range []struct {
		name         string
		defaultFloor uint64
		minFloor     uint64
	}{
		{name: "default window", defaultFloor: 58, minFloor: 37},
		{name: "depth backstop", defaultFloor: 58, minFloor: 57},
	} {
		var seenBefore uint64
		require.NoError(t, ls.PrunePoolSnapshotsWithRetentionFloor(
			tc.defaultFloor, tc.minFloor,
			func(before uint64) error { seenBefore = before; return nil },
		), tc.name)
		assert.LessOrEqual(t, seenBefore, uint64(39),
			"%s: mark[39], the frozen distribution, must be retained", tc.name)
	}
}

// consumeDeferredHeaderValidation removes point's deferred marker and reports
// whether there was one.
func (ls *LedgerState) consumeDeferredHeaderValidation(
	point ocommon.Point,
) bool {
	_, ok := ls.takeDeferredHeaderValidation(point)
	return ok
}

func checkStatelessHeader(ctx context.Context, ls *LedgerState, header gledger.BlockHeader) error {
	_, _, err := ls.verifyBlockHeaderStatelessCryptoWithCache(ctx, headerOnlyBlock{header: header}, false)
	return err
}

// GenesisDelegateKeyHashesForSlots answers each slot as the per-slot lookup
// does, whether or not a delegation takes effect within the slots' range.
func TestGenesisDelegateKeyHashesForSlotsMatchesPerSlot(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{56}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	initialDelegate := bytes.Repeat([]byte{0xaa}, lcommon.Blake2b224Size)
	ls.config.CardanoNodeConfig = newGenesisDelegateShelleyGenesisCfg(
		t,
		hex.EncodeToString(initialDelegate),
		strings.Repeat("bb", lcommon.Blake2b256Size),
	)
	const certSlot = uint64(100)
	fxGenesisDelegation(t, db, models.GenesisDelegation{
		GenesisHash:         bytes.Repeat([]byte{0x11}, lcommon.Blake2b224Size),
		GenesisDelegateHash: bytes.Repeat([]byte{0xcc}, lcommon.Blake2b224Size),
		VrfKeyHash:          bytes.Repeat([]byte{0xdd}, lcommon.Blake2b256Size),
		AddedSlot:           certSlot,
	})
	window, err := eras.StabilityWindowForEra(
		ls.config.CardanoNodeConfig,
		eras.ShelleyEraDesc.Id,
	)
	require.NoError(t, err)
	effective := certSlot + window

	for name, slots := range map[string][]uint64{
		"before the delegation takes effect": {0, effective - 1},
		"across the slot it takes effect":    {effective - 1, effective},
		"after it took effect":               {effective, effective + 5},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := ls.GenesisDelegateKeyHashesForSlots(slots)
			require.NoError(t, err)
			for _, slot := range slots {
				want, err := ls.GenesisDelegateKeyHashes(slot)
				require.NoError(t, err)
				require.Equal(t, want, got[slot], "slot %d", slot)
			}
		})
	}
}

func TestHeaderVerificationPendingForDeferredHeader(t *testing.T) {
	t.Parallel()

	ls := &LedgerState{}
	point := ocommon.NewPoint(10, []byte{1})
	require.False(t, ls.HeaderVerificationPending(point))

	ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	require.True(t, ls.HeaderVerificationPending(point))
	require.False(t, ls.HeaderVerificationPending(ocommon.NewPoint(10, []byte{2})))
}

// The in-memory marker is consumed when apply starts verifying, so a header
// whose check is running or failed is pending only through its durable marker.
func TestHeaderVerificationPendingTracksDurableMarker(t *testing.T) {
	t.Parallel()

	tb := createTestBlock(t, [32]byte{56}, 0, tamperNone)
	ls, db := newEligibilityTestLedger(t, tb.epochNonce)
	point := ocommon.NewPoint(tb.block.SlotNumber(), tb.block.Hash().Bytes())
	require.False(t, ls.HeaderVerificationPending(point))

	ls.markDeferredHeaderValidationFrom(point, ouroboros.ConnectionId{})
	require.NoError(t, ls.persistDeferredHeaderValidation(point))
	require.True(t, ls.HeaderVerificationPending(point))

	// Apply consumes the in-memory entry before verifying.
	required, _, err := ls.deferredHeaderValidationRequired(point)
	require.NoError(t, err)
	require.True(t, required)
	require.True(
		t,
		ls.HeaderVerificationPending(point),
		"header being verified, or rejected, must stay pending",
	)

	require.NoError(t, ls.clearPersistentDeferredHeaderValidation(point, nil))
	require.False(t, ls.HeaderVerificationPending(point))

	// An unreadable marker fails closed.
	require.NoError(t, db.SetDeferredHeaderMarkerWithValue(
		headerValidationPointKey(point), []byte("truejunk"),
	))
	require.True(t, ls.HeaderVerificationPending(point))
}
