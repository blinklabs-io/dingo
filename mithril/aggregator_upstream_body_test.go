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
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestAggregatorAcceptsUpstreamShapedRequestBodies posts the full field set a
// Mithril signer sends, including the keys the aggregator does not use, and
// requires the aggregator to ignore them rather than refuse the request.
func TestAggregatorAcceptsUpstreamShapedRequestBodies(t *testing.T) {
	t.Parallel()
	f := newAggregatorFixture(t, lotteryParams)
	signers := testSigners(4, 100)
	f.newSnapshot(2)

	for _, s := range signers {
		reg := s.registration()
		f.setSigner(reg.PartyID, reg.Stake, reg.VerificationKey)
		code, body := f.post("/register-signer", map[string]any{
			"epoch":                                f.epoch,
			"party_id":                             reg.PartyID,
			"verification_key":                     jsonHexVerificationKey(t, s),
			"verification_key_signature":           "aabbcc",
			"operational_certificate":              "ddeeff",
			"kes_period":                           3,
			"verification_key_for_snark":           "0a0b",
			"verification_key_signature_for_snark": "0c0d",
			"proof_of_bound_possession_for_snark":  "0e0f",
		})
		require.Equal(t, http.StatusCreated, code, body)
	}

	_, pc := f.pending()
	avk, err := parseSTMAggregateVerificationKey(pc.AggregateVerificationKey)
	require.NoError(t, err)
	accepted := false
	for _, s := range signers {
		if accepted {
			break
		}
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
			code, body := f.post("/register-signatures", map[string]any{
				"entity_type": map[string]any{
					"MithrilStakeDistribution": f.epoch,
				},
				"party_id":       s.partyID,
				"signed_message": pc.SignedMessage,
				"signature":      jsonHexSignature(t, sig),
				"indexes":        sig.Indexes,
			})
			require.Equal(t, http.StatusCreated, code, body)
			accepted = true
			break
		}
	}
	require.True(t, accepted, "at least one signature won the lottery")
}
