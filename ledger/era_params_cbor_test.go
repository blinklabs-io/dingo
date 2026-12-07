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
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// The era parameters of the era history reply, as cardano-node encodes them
// on Preview: [epochSize, slotLength, StandardSafeZone [0, n, [0]], genesis
// window]. Byron takes 2k for both the safe zone and the genesis window,
// every Shelley-based era the stability window ceil(3k/f).
func TestEraParamsCBORMatchesPreviewReference(t *testing.T) {
	t.Parallel()

	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS, "preview/config.json",
	)
	require.NoError(t, err)
	shape, err := eras.BuildShapeWithDijkstra(cfg, false)
	require.NoError(t, err)
	const (
		// [4320, 20000, [0, 864, [0]], 864]
		byron = "841910e0194e2083001903608100190360"
		// [86400, 1000, [0, 25920, [0]], 25920]
		shelleyBased = "841a000151801903e883001965408100196540"
	)
	require.NotEmpty(t, shape.Eras)
	for _, era := range shape.Eras {
		enc, err := cbor.Encode(eraParamsCBOR(era.Params))
		require.NoError(t, err)
		want := shelleyBased
		if era.EraID == eras.ByronEraDesc.Id {
			want = byron
		}
		require.Equal(t, want, hex.EncodeToString(enc), "era %d", era.EraID)
	}
}

// An era with no safe zone is UnsafeIndefiniteSafeZone, which the reference
// encodes as [1].
func TestEraParamsCBOREncodesIndefiniteSafeZone(t *testing.T) {
	t.Parallel()

	enc, err := cbor.Encode(eraParamsCBOR(hardfork.EraParams{
		EpochSize:  10,
		SlotLength: 1_000_000_000,
	}))
	require.NoError(t, err)
	require.Equal(t, "840a1903e8810100", hex.EncodeToString(enc))
}
