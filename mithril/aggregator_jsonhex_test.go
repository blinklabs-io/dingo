// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mithril

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func byteValues(b []byte) []int {
	out := make([]int, len(b))
	for i, v := range b {
		out[i] = int(v)
	}
	return out
}

// jsonHexVerificationKey is the key and proof of possession as Mithril
// signers send them: hex of the JSON object with both as arrays of numbers.
func jsonHexVerificationKey(t *testing.T, s *testSTMSigner) string {
	t.Helper()
	raw, err := json.Marshal(map[string][]int{
		"vk":  byteValues(s.verificationKey()),
		"pop": byteValues(s.proofOfPossession()),
	})
	require.NoError(t, err)
	return hex.EncodeToString(raw)
}

// jsonHexSignature is a single signature as Mithril signers send it.
func jsonHexSignature(t *testing.T, sig STMSingleSignature) string {
	t.Helper()
	indexes := sig.Indexes
	if indexes == nil {
		indexes = []uint64{}
	}
	raw, err := json.Marshal(map[string]any{
		"sigma":        byteValues(sig.Sigma),
		"indexes":      indexes,
		"signer_index": sig.SignerIndex,
	})
	require.NoError(t, err)
	return hex.EncodeToString(raw)
}

func TestAggregatorAcceptsJSONHexKeysAndSignatures(t *testing.T) {
	t.Parallel()
	f := newAggregatorFixture(t, lotteryParams)
	signers := testSigners(4, 100)
	snap := f.newSnapshot(2)

	for _, s := range signers {
		reg := s.registration()
		f.setSigner(reg.PartyID, reg.Stake, reg.VerificationKey)
		code, body := f.post("/register-signer", registerSignerRequest{
			Epoch:           f.epoch,
			PartyID:         reg.PartyID,
			VerificationKey: jsonHexVerificationKey(t, s),
		})
		require.Equal(t, http.StatusCreated, code, body)
	}

	status, pc := f.pending()
	require.Equal(t, http.StatusOK, status)
	avk, err := parseSTMAggregateVerificationKey(pc.AggregateVerificationKey)
	require.NoError(t, err)
	var certHash string
	for _, s := range signers {
		for idx, signer := range pc.Signers {
			if signer.PartyID != s.partyID {
				continue
			}
			sig, ok := s.singleSignature(
				[]byte(pc.SignedMessage), avk, pc.ProtocolParameters,
				uint64(idx), //nolint:gosec // slice position
			)
			if !ok {
				continue
			}
			code, body := f.post("/register-signatures", registerSignatureRequest{
				PartyID:       s.partyID,
				SignedMessage: pc.SignedMessage,
				Signature:     jsonHexSignature(t, sig),
			})
			require.Equal(t, http.StatusCreated, code, body)
		}
		if certHash = f.certificateHash(snap.Hash); certHash != "" {
			break
		}
	}
	require.NotEmpty(t, certHash, "JSON-hex signatures reached quorum")
	f.verifyChain(certHash)
}

func TestAggregatorRejectsMalformedJSONHex(t *testing.T) {
	t.Parallel()
	f := newAggregatorFixture(t, lotteryParams)
	s := newTestSTMSigner(1, 100)
	reg := s.registration()
	f.setSigner(reg.PartyID, reg.Stake, reg.VerificationKey)
	other := newTestSTMSigner(2, 100)

	forged, err := json.Marshal(map[string][]int{
		"vk":  byteValues(s.verificationKey()),
		"pop": byteValues(other.proofOfPossession()),
	})
	require.NoError(t, err)
	short, err := json.Marshal(map[string][]int{
		"vk":  byteValues(s.verificationKey()[:95]),
		"pop": byteValues(s.proofOfPossession()),
	})
	require.NoError(t, err)
	cases := map[string]string{
		"forged proof":   hex.EncodeToString(forged),
		"short key":      hex.EncodeToString(short),
		"not json":       hex.EncodeToString([]byte("{not json")),
		"trailing bytes": jsonHexVerificationKey(t, s) + "00",
		"missing proof": hex.EncodeToString(
			[]byte(`{"vk":` + strings.TrimSpace(
				string(mustJSON(t, byteValues(s.verificationKey()))),
			) + `}`),
		),
	}
	for name, key := range cases {
		code, body := f.post("/register-signer", registerSignerRequest{
			Epoch: f.epoch, PartyID: reg.PartyID, VerificationKey: key,
		})
		require.Equal(t, http.StatusBadRequest, code, "%s: %s", name, body)
	}
}

func TestAggregatorRejectsMalformedJSONHexSignature(t *testing.T) {
	t.Parallel()
	f := newAggregatorFixture(t, ProtocolParameters{K: 40, M: 40, PhiF: 0.5})
	signers := testSigners(2, 100)
	f.newSnapshot(2)
	f.registerAll(signers)
	_, pc := f.pending()
	good, ok := f.signature(signers[0], pc)
	require.True(t, ok)
	raw, err := hex.DecodeString(good.Signature)
	require.NoError(t, err)
	sig, err := parseSTMSingleSignatureBytes(raw, 40)
	require.NoError(t, err)

	encode := func(v any) string { return hex.EncodeToString(mustJSON(t, v)) }
	cases := map[string]string{
		"short sigma": encode(map[string]any{
			"sigma": byteValues(sig.Sigma[:47]), "indexes": sig.Indexes,
			"signer_index": sig.SignerIndex,
		}),
		"unknown field": encode(map[string]any{
			"sigma": byteValues(sig.Sigma), "indexes": sig.Indexes,
			"signer_index": sig.SignerIndex, "extra": 1,
		}),
		"too many indexes": encode(map[string]any{
			"sigma": byteValues(sig.Sigma), "indexes": make([]uint64, 41),
			"signer_index": sig.SignerIndex,
		}),
		"trailing data": jsonHexSignature(t, *sig) + hex.EncodeToString([]byte(" 1")),
		"wrong signer": jsonHexSignature(t, STMSingleSignature{
			Sigma: sig.Sigma, Indexes: sig.Indexes, SignerIndex: sig.SignerIndex + 1,
		}),
	}
	for name, enc := range cases {
		code, body := f.post("/register-signatures", registerSignatureRequest{
			PartyID: good.PartyID, SignedMessage: good.SignedMessage, Signature: enc,
		})
		require.Equal(t, http.StatusBadRequest, code, "%s: %s", name, body)
	}
	good.Signature = jsonHexSignature(t, *sig)
	code, body := f.post("/register-signatures", good)
	require.Equal(t, http.StatusCreated, code, body)
}
