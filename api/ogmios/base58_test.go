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
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/btcsuite/btcd/btcutil/base58"
	"github.com/stretchr/testify/require"
)

// The split decoder must give the bytes the reference decoder gives,
// including leading zero bytes and the lengths either side of a leaf and of
// each halving.
func TestDecodeBase58MatchesReference(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	inputs := []string{
		"1", "11", "z", "1z", "11zz",
		strings.Repeat("z", 10), strings.Repeat("z", 11),
		strings.Repeat("1", 25) + strings.Repeat("z", 300),
		"Ae2tdPwUPEZFRbyhz3cpfC2CumGzNkFBN2L42rcUc2yjQpEkxDbkPodpMAi",
		"DdzFFzCqrhsjZHKn8Y9Txr4B9PaEtYcYp8TGa4gQTfJfjvuNLqvB8hPG35WRgK4FjcSYhgK7b2H24jLMeqmPoS3YhJq6bjStsx4BZVnN",
	}
	for n := 1; n <= 200; n++ {
		var b strings.Builder
		for range n {
			b.WriteByte(base58Alphabet[rng.IntN(len(base58Alphabet))])
		}
		inputs = append(inputs, b.String())
	}
	for _, in := range inputs {
		got, ok := decodeBase58(in)
		require.True(t, ok, in)
		require.Equal(t, base58.Decode(in), got, in)
	}
}

func TestDecodeBase58RefusesNonAlphabet(t *testing.T) {
	t.Parallel()
	for _, in := range []string{"", "0", "O", "I", "l", "zz0", "z z", "zé", "+"} {
		_, ok := decodeBase58(in)
		require.False(t, ok, in)
	}
}
