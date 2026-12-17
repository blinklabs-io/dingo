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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// rigidTestChain serves a genesis certificate and a leaf signed with a real
// STM proof, both using the given protocol message hash scheme. When
// legacySignedMessage is set the leaf's signed_message is the legacy hash of
// its parts instead of the scheme's hash.
func rigidTestChain(
	t *testing.T,
	scheme string,
	legacySignedMessage bool,
) (*Client, string) {
	t.Helper()
	params := ProtocolParameters{K: 1, M: 1, PhiF: 1.0}
	metadata := CertificateMetadata{
		Network:     "preprod",
		Version:     "0.1.0",
		Parameters:  params,
		InitiatedAt: "2026-02-10T00:00:00Z",
		SealedAt:    "2026-02-10T00:01:00Z",
	}
	sk := testSTMSigningKey(t)
	avk, _ := testCreateEncodedSTMProofWithKey(t, nil, sk)

	genesis := Certificate{
		Epoch:    0,
		Metadata: metadata,
		ProtocolMessage: ProtocolMessage{
			HashScheme: scheme,
			MessageParts: map[string]string{
				"current_epoch":                         "0",
				"next_aggregate_verification_key":       avk,
				"next_aggregate_verification_key_snark": rigidGoldenAVKCBORHex,
				"next_protocol_parameters":              params.ComputeHash(),
			},
		},
		AggregateVerificationKey: avk,
		GenesisSignature:         "genesis_sig",
	}
	finalizeTestCertificate(t, &genesis)
	genesis.PreviousHash = genesis.Hash
	finalizeTestCertificate(t, &genesis)

	leaf := Certificate{
		PreviousHash: genesis.Hash,
		Epoch:        1,
		Metadata:     metadata,
		ProtocolMessage: ProtocolMessage{
			HashScheme: scheme,
			MessageParts: map[string]string{
				"current_epoch":                         "1",
				"snapshot_digest":                       "digest",
				"next_aggregate_verification_key_snark": rigidGoldenAVKLegacyHex,
				"next_protocol_parameters":              params.ComputeHash(),
			},
		},
		AggregateVerificationKey: avk,
	}
	finalizeTestCertificate(t, &leaf)
	if legacySignedMessage {
		leaf.SignedMessage = ProtocolMessage{
			MessageParts: leaf.ProtocolMessage.MessageParts,
		}.ComputeHash()
	}
	_, leaf.MultiSignature = testCreateEncodedSTMProofWithKey(
		t, []byte(leaf.SignedMessage), sk,
	)
	hash, err := leaf.ComputeHash()
	require.NoError(t, err)
	leaf.Hash = hash

	bodies := map[string][]byte{}
	for _, c := range []Certificate{genesis, leaf} {
		body, err := json.Marshal(c)
		require.NoError(t, err)
		bodies[c.Hash] = body
	}
	server := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter, r *http.Request,
	) {
		body, ok := bodies[strings.TrimPrefix(r.URL.Path, "/certificate/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	return NewClient(server.URL, WithAllowInsecureHTTP()), leaf.Hash
}

func TestVerifyCertificateChainAcceptsRigidHashScheme(t *testing.T) {
	t.Parallel()

	client, leaf := rigidTestChain(t, "rigid", false)
	result, err := verifyCertificateChainAnchored(
		context.Background(), client, leaf, VerificationModeSTM,
		newCertificateChainBudget(), nil,
	)
	require.NoError(t, err)
	require.Len(t, result.Certificates, 2)
	require.Equal(t, "rigid", result.LeafCertificate.ProtocolMessage.HashScheme)
}

func TestVerifyCertificateChainRigidSignedMessageIsRigidHash(t *testing.T) {
	t.Parallel()

	client, leaf := rigidTestChain(t, "rigid", true)
	_, err := verifyCertificateChainAnchored(
		context.Background(), client, leaf, VerificationModeSTM,
		newCertificateChainBudget(), nil,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "signed_message mismatch")
}

func TestVerifyCertificateChainLegacySchemeStillVerifies(t *testing.T) {
	t.Parallel()

	client, leaf := rigidTestChain(t, "", false)
	_, err := verifyCertificateChainAnchored(
		context.Background(), client, leaf, VerificationModeSTM,
		newCertificateChainBudget(), nil,
	)
	require.NoError(t, err)
}

func TestCertificateJSONHashScheme(t *testing.T) {
	t.Parallel()

	cert := Certificate{
		Epoch: 1,
		Metadata: CertificateMetadata{
			Parameters:  ProtocolParameters{K: 1, M: 1, PhiF: 1.0},
			InitiatedAt: "2026-02-10T00:00:00Z",
			SealedAt:    "2026-02-10T00:01:00Z",
		},
		ProtocolMessage: ProtocolMessage{
			MessageParts: map[string]string{"current_epoch": "1"},
		},
	}
	finalizeTestCertificate(t, &cert)
	body, err := json.Marshal(cert)
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(body, &doc))
	pm, ok := doc["protocol_message"].(map[string]any)
	require.True(t, ok)

	decode := func(scheme string) (Certificate, error) {
		pm["hash_scheme"] = scheme
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		var out Certificate
		return out, json.Unmarshal(raw, &out)
	}

	out, err := decode("rigid")
	require.NoError(t, err)
	require.Equal(t, "rigid", out.ProtocolMessage.HashScheme)
	again, err := json.Marshal(out)
	require.NoError(t, err)
	require.Contains(t, string(again), `"hash_scheme":"rigid"`)

	out, err = decode("legacy")
	require.NoError(t, err)
	again, err = json.Marshal(out)
	require.NoError(t, err)
	require.NotContains(t, string(again), "hash_scheme")

	_, err = decode("bogus")
	require.Error(t, err)
}
