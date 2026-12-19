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
	"encoding/hex"
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	"github.com/stretchr/testify/require"
)

func TestSnarkPoseidonMatchesReference(t *testing.T) {
	t.Parallel()
	vectors := loadSnarkVectors(t)
	require.NotEmpty(t, vectors.Poseidon)
	for _, v := range vectors.Poseidon {
		in := make([]fr.Element, len(v.Inputs))
		for i, s := range v.Inputs {
			in[i] = frFromHexLE(t, s)
		}
		got := poseidonHash(in...)
		require.Equal(t, v.Digest, hex.EncodeToString(frToLE(&got)),
			"poseidon over %d inputs", len(in))
	}
}

func TestSnarkPoseidonDigestPadsEachUpdate(t *testing.T) {
	t.Parallel()
	// Two one-byte updates are two field elements, not one two-byte element.
	split := (&poseidonDigest{}).update([]byte{1}).update([]byte{3}).sum()
	var one, three fr.Element
	one.SetUint64(1)
	three.SetUint64(3)
	want := poseidonHash(one, three)
	require.Equal(t, frToLE(&want), split)
	joined := (&poseidonDigest{}).update([]byte{1, 3}).sum()
	require.NotEqual(t, split, joined)
}
