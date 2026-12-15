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

package blockfrost

import (
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestBlockSlotLeaderNamesPQIssuerPoolFromKeyObject(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 10)
	a := &NodeAdapter{}
	got, err := a.blockSlotLeader(
		models.Block{Slot: 10, Type: gledger.BlockTypeDijkstra}, block, nil,
	)
	require.NoError(t, err)
	want := lcommon.PoolId(lcommon.Blake2b224Hash(k.Issuer)).String()
	require.Equal(t, want, got)
}
