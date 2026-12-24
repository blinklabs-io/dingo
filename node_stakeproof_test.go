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

package dingo

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/stretchr/testify/require"
)

func TestStakeProofHandler(t *testing.T) {
	t.Parallel()
	pool := stakeproof.PoolID{1}
	d, err := stakeproof.NewTree(
		stakeproof.Mark{Epoch: 42},
		[]stakeproof.Entry{{Pool: pool, Stake: 17}},
	)
	require.NoError(t, err)
	h := stakeHandler(
		func(_ context.Context, n uint64) (*stakeproof.Tree, error) {
			if n != 42 {
				return nil, ledger.ErrHistoricalStateUnavailable
			}
			return d, nil
		},
	)
	get := func(path string, code int) []byte {
		w := httptest.NewRecorder()
		h.ServeHTTP(
			w,
			httptest.NewRequest(http.MethodGet, "/v1/marks/"+path, nil),
		)
		require.Equal(t, code, w.Code)
		return w.Body.Bytes()
	}
	var dist stakeproof.Distribution
	require.NoError(t, json.Unmarshal(get("42", 200), &dist))
	require.NoError(t, dist.Verify(d.Distribution().Root))
	var p stakeproof.Proof
	require.NoError(t, json.Unmarshal(get("42/pools/"+pool.String(), 200), &p))
	require.NoError(t, p.Verify(d.Distribution().Root, pool))
	get("41", 404)
	get("42/pools/"+stakeproof.PoolID{2}.String(), 404)
	get("-1", 400)
	get("42/pools/bad", 400)
}

func TestWriteStakeLinkUnavailableLedger(t *testing.T) {
	t.Parallel()
	n := new(Node)
	_, err := n.WriteStakeContinuation(t.Context(), io.Discard)
	require.Error(t, err)
	_, _, err = n.WriteCompactStakeCheckpoint(t.Context(), io.Discard)
	require.Error(t, err)
	require.Error(
		t,
		n.WriteCompactStakeLink(
			t.Context(),
			stakeproof.CompactPoint{},
			stakeproof.Hash{8},
			io.Discard,
		),
	)
	for _, p := range []stakeproof.Point{
		{},
		{Target: 556, Slot: 154396838, Header: stakeproof.Hash{7}},
	} {
		require.Error(
			t,
			n.WriteStakeLink(t.Context(), p, stakeproof.Hash{8}, io.Discard),
		)
	}
}
