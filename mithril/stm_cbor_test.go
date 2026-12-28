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

package mithril

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"
)

// The two vectors under testdata/stm are the GOLDEN_CBOR_BYTES constants of
// mithril-stm 0.14.4 (Mithril release 2650.0), in
// src/protocol/aggregate_signature/signature.rs:
// aggregate_signature_golden_concatenation (type 0) and
// aggregate_signature_golden_snark (type 1). The concatenation vector is the
// CBOR form of the aggregate signature whose serde_json form is
// stmGoldenAggregateSignatureJSON.

func loadSTMCBORVector(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "stm", name))
	require.NoError(t, err)
	raw, err := hex.DecodeString(strings.TrimSpace(string(data)))
	require.NoError(t, err)
	return raw
}

func goldenSTMAggregateSignatureCBOR(t *testing.T) []byte {
	return loadSTMCBORVector(t, "aggregate_signature_cbor_v1_concatenation.hex")
}

func TestParseSTMAggregateSignatureCBORv1MatchesLegacyJSON(t *testing.T) {
	t.Parallel()

	want, err := parseSTMAggregateSignature(
		hex.EncodeToString([]byte(stmGoldenAggregateSignatureJSON)),
	)
	require.NoError(t, err)
	got, err := parseSTMAggregateSignature(
		hex.EncodeToString(goldenSTMAggregateSignatureCBOR(t)),
	)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestVerifySTMSignatureCBORv1Golden(t *testing.T) {
	t.Parallel()

	encodedAVK := hex.EncodeToString([]byte(stmGoldenAggregateVerificationKeyJSON))
	encodedSig := hex.EncodeToString(goldenSTMAggregateSignatureCBOR(t))
	params := ProtocolParameters{K: 5, M: 10, PhiF: 0.8}
	require.NoError(t, verifySTMSignature(
		make([]byte, 16), encodedAVK, encodedSig, params,
		newCertificateChainBudget(),
	))
	wrong := make([]byte, 16)
	wrong[0] = 1
	require.Error(t, verifySTMSignature(
		wrong, encodedAVK, encodedSig, params, newCertificateChainBudget(),
	))
}

func TestParseSTMAggregateSignatureCBORv1RefusesSNARK(t *testing.T) {
	t.Parallel()

	raw := loadSTMCBORVector(t, "aggregate_signature_cbor_v1_snark.hex")
	_, err := parseSTMAggregateSignatureBytes(raw)
	require.Error(t, err)
	require.Contains(t, err.Error(), "SNARK")

	// The type alone decides: no proof bytes are parsed for it.
	for _, typ := range []uint8{1, 2} {
		env := stmCBOREnvelope(t, typ, []byte{0xff})
		_, err := parseSTMAggregateSignatureBytes(env)
		require.ErrorContains(t, err, "SNARK")
	}
}

func TestParseSTMAggregateSignatureCBORv1CorruptRefused(t *testing.T) {
	t.Parallel()

	golden := goldenSTMAggregateSignatureCBOR(t)
	const typeOffset = 17 // 0x01, map(2), text(14) "signature_type", value
	require.Equal(t, byte(0), golden[typeOffset])

	t.Run("unknown signature type", func(t *testing.T) {
		t.Parallel()
		raw := bytes.Clone(golden)
		raw[typeOffset] = 3
		_, err := parseSTMAggregateSignatureBytes(raw)
		require.ErrorContains(t, err, "unsupported aggregate signature proof type prefix 1")
	})
	for _, cut := range []int{9, 40, 200, len(golden) / 2, len(golden) - 1} {
		t.Run("truncated", func(t *testing.T) {
			t.Parallel()
			_, err := parseSTMAggregateSignatureBytes(golden[:cut])
			require.ErrorContains(t, err, "unsupported aggregate signature proof type prefix 1")
		})
	}
	t.Run("trailing bytes", func(t *testing.T) {
		t.Parallel()
		_, err := parseSTMAggregateSignatureBytes(append(bytes.Clone(golden), 0))
		require.Error(t, err)
	})
	t.Run("other prefixes keep the legacy refusal", func(t *testing.T) {
		t.Parallel()
		raw := append([]byte{2}, make([]byte, 16)...)
		_, err := parseSTMAggregateSignatureBytes(raw)
		require.ErrorContains(t, err, "unsupported aggregate signature proof type prefix 2")
	})
}

type miniSTMSig struct {
	indexes []uint64
	signer  uint64
	stake   uint64
	seed    byte
}

func miniLegacyProof(sigs []miniSTMSig, values [][]byte, indices []uint64) []byte {
	var raw []byte
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(sigs)))
	for _, s := range sigs {
		var entry []byte
		entry = binary.BigEndian.AppendUint64(entry, 104)
		entry = append(entry, bytes.Repeat([]byte{s.seed}, 96)...)
		entry = binary.BigEndian.AppendUint64(entry, s.stake)
		var sig []byte
		sig = binary.BigEndian.AppendUint64(sig, uint64(len(s.indexes)))
		for _, i := range s.indexes {
			sig = binary.BigEndian.AppendUint64(sig, i)
		}
		sig = append(sig, bytes.Repeat([]byte{0xAA}, 48)...)
		sig = binary.BigEndian.AppendUint64(sig, s.signer)
		entry = binary.BigEndian.AppendUint64(entry, uint64(len(sig)))
		entry = append(entry, sig...)
		raw = binary.BigEndian.AppendUint64(raw, uint64(len(entry)))
		raw = append(raw, entry...)
	}
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(values)))
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(indices)))
	for _, v := range values {
		raw = append(raw, v...)
	}
	for _, i := range indices {
		raw = binary.BigEndian.AppendUint64(raw, i)
	}
	return raw
}

func cborV1(t *testing.T, v any) []byte {
	t.Helper()
	out, err := cbor.Marshal(v)
	require.NoError(t, err)
	return append([]byte{1}, out...)
}

func miniCBORSig(t *testing.T, s miniSTMSig) []byte {
	t.Helper()
	// A nil slice would encode as CBOR null, which Mithril never writes.
	if s.indexes == nil {
		s.indexes = []uint64{}
	}
	sig := cborV1(t, map[string]any{
		"sigma":        bytes.Repeat([]byte{0xAA}, 48),
		"indexes":      s.indexes,
		"signer_index": s.signer,
	})
	entry := cborV1(t, map[string]any{
		"verification_key_bytes": bytes.Repeat([]byte{s.seed}, 96),
		"stake":                  s.stake,
	})
	return cborV1(t, map[string]any{
		"signature_bytes":          sig,
		"registration_entry_bytes": entry,
	})
}

func miniCBORBatch(t *testing.T, values [][]byte, indices []uint64) []byte {
	t.Helper()
	if values == nil {
		values = [][]byte{}
	}
	if indices == nil {
		indices = []uint64{}
	}
	return cborV1(t, map[string]any{
		"values":  values,
		"indices": indices,
		"hasher":  nil,
	})
}

func miniCBORProof(
	t *testing.T, sigs [][]byte, batch []byte,
) []byte {
	t.Helper()
	return cborV1(t, map[string]any{
		"signature_bytes":   sigs,
		"batch_proof_bytes": batch,
	})
}

func stmCBOREnvelope(t *testing.T, typ uint8, proof []byte) []byte {
	t.Helper()
	return cborV1(t, map[string]any{
		"signature_type": typ,
		"proof_bytes":    proof,
	})
}

func TestParseSTMAggregateSignatureCBORv1MatchesLegacyLayout(t *testing.T) {
	t.Parallel()

	sigs := []miniSTMSig{
		{indexes: []uint64{1, 4, 5}, signer: 0, stake: 7, seed: 1},
		{indexes: nil, signer: 3, stake: 9, seed: 2},
	}
	values := [][]byte{
		bytes.Repeat([]byte{0x11}, 32), bytes.Repeat([]byte{0x22}, 32),
	}
	indices := []uint64{0, 3}

	legacy, err := parseSTMAggregateSignatureBytes(
		append([]byte{0}, miniLegacyProof(sigs, values, indices)...),
	)
	require.NoError(t, err)

	cborSigs := [][]byte{miniCBORSig(t, sigs[0]), miniCBORSig(t, sigs[1])}
	proof := miniCBORProof(t, cborSigs, miniCBORBatch(t, values, indices))
	got, err := parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0, proof))
	require.NoError(t, err)
	require.Equal(t, legacy, got)

	t.Run("legacy proof layout inside the envelope", func(t *testing.T) {
		t.Parallel()
		inner := miniLegacyProof(sigs, values, indices)
		got, err := parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0, inner))
		require.NoError(t, err)
		require.Equal(t, legacy, got)
	})
	t.Run("unknown envelope fields are ignored", func(t *testing.T) {
		t.Parallel()
		raw := cborV1(t, map[string]any{
			"signature_type": 0,
			"proof_bytes":    proof,
			"extra_field":    "future",
		})
		got, err := parseSTMAggregateSignatureBytes(raw)
		require.NoError(t, err)
		require.Equal(t, legacy, got)
	})
	t.Run("missing envelope field", func(t *testing.T) {
		t.Parallel()
		_, err := parseSTMAggregateSignatureBytes(
			cborV1(t, map[string]any{"proof_bytes": proof}),
		)
		require.Error(t, err)
	})
	t.Run("wrong width fields", func(t *testing.T) {
		t.Parallel()
		short := cborV1(t, map[string]any{
			"sigma":        bytes.Repeat([]byte{0xAA}, 47),
			"indexes":      []uint64{1},
			"signer_index": 0,
		})
		entry := cborV1(t, map[string]any{
			"verification_key_bytes": bytes.Repeat([]byte{1}, 96),
			"stake":                  1,
		})
		bad := cborV1(t, map[string]any{
			"signature_bytes":          short,
			"registration_entry_bytes": entry,
		})
		_, err := parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0,
			miniCBORProof(t, [][]byte{bad}, miniCBORBatch(t, nil, nil))))
		require.Error(t, err)
	})
}

func TestParseSTMAggregateSignatureCBORv1EnforcesBudgets(t *testing.T) {
	t.Parallel()

	emptyBatch := miniCBORBatch(t, nil, nil)
	one := miniSTMSig{indexes: []uint64{1}, signer: 0, stake: 1, seed: 1}

	t.Run("signers", func(t *testing.T) {
		t.Parallel()
		sigs := make([][]byte, stmMaxSigners+1)
		for i := range sigs {
			sigs[i] = []byte{}
		}
		_, err := parseSTMAggregateSignatureBytes(
			stmCBOREnvelope(t, 0, miniCBORProof(t, sigs, emptyBatch)),
		)
		require.ErrorIs(t, err, errCertificateChainBudget)
	})
	t.Run("lottery indices of one signature", func(t *testing.T) {
		t.Parallel()
		s := one
		s.indexes = make([]uint64, stmMaxLotteryIndices+1)
		_, err := parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0,
			miniCBORProof(t, [][]byte{miniCBORSig(t, s)}, emptyBatch)))
		require.ErrorIs(t, err, errCertificateChainBudget)
	})
	t.Run("lottery indices across signatures", func(t *testing.T) {
		t.Parallel()
		a, b := one, one
		a.indexes = make([]uint64, stmMaxLotteryIndices/2+1)
		b.indexes = make([]uint64, stmMaxLotteryIndices/2+1)
		b.signer = 1
		_, err := parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0,
			miniCBORProof(t,
				[][]byte{miniCBORSig(t, a), miniCBORSig(t, b)}, emptyBatch)))
		require.ErrorIs(t, err, errCertificateChainBudget)
	})
	t.Run("batch path values", func(t *testing.T) {
		t.Parallel()
		values := make([][]byte, stmMaxBatchPathValues+1)
		for i := range values {
			values[i] = []byte{}
		}
		_, err := parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0,
			miniCBORProof(t, [][]byte{miniCBORSig(t, one)},
				miniCBORBatch(t, values, nil))))
		require.ErrorIs(t, err, errCertificateChainBudget)
	})
	t.Run("batch path indices", func(t *testing.T) {
		t.Parallel()
		_, err := parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0,
			miniCBORProof(t, [][]byte{miniCBORSig(t, one)},
				miniCBORBatch(t, nil, make([]uint64, stmMaxSigners+1)))))
		require.ErrorIs(t, err, errCertificateChainBudget)
	})
	t.Run("declared length without data", func(t *testing.T) {
		t.Parallel()
		// signature_bytes claims stmMaxSigners+1 elements and carries none.
		// The batch proof is valid, so the rejection comes from the
		// truncated envelope, not from a missing field or the count budget.
		batch, err := cbor.Marshal(emptyBatch)
		require.NoError(t, err)
		proof := append([]byte{1, 0xa2, 0x6f}, []byte("signature_bytes")...)
		proof = append(proof, 0x99, byte((stmMaxSigners+1)>>8),
			byte((stmMaxSigners+1)&0xff))
		proof = append(proof, 0x71)
		proof = append(proof, []byte("batch_proof_bytes")...)
		proof = append(proof, batch...)
		_, err = parseSTMAggregateSignatureBytes(stmCBOREnvelope(t, 0, proof))
		require.ErrorContains(t, err, "unexpected EOF")
	})
}
