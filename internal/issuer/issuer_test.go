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

package issuer_test

import (
	"testing"

	"github.com/blinklabs-io/dingo/internal/issuer"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestPoolKeyHashOfPQHeaderHashesTheObject(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 10)
	want := lcommon.PoolKeyHash(lcommon.Blake2b224Hash(k.Issuer))

	require.Equal(t, k.Issuer, issuer.VkeyBytes(block.Header()))
	require.Equal(t, k.Issuer, issuer.VkeyBytes(block))
	require.Equal(t, want, issuer.PoolKeyHash(block.Header()))
	require.Equal(t, want, issuer.PoolKeyHash(block))

	// The stand-in IssuerVkey holds a digest of the object, so deriving the
	// pool ID from it is wrong.
	require.NotEqual(
		t,
		want,
		lcommon.PoolKeyHash(block.Header().IssuerVkey().Hash()),
	)
}

func TestPoolKeyHashOfClassicalHeaderHashesTheKey(t *testing.T) {
	t.Parallel()
	blk := testutil.BuildValidatedConwayBlockBytes(t, [32]byte{9}, 3, 100, 1)
	decoded, err := gledger.NewBlockFromCbor(
		gledger.BlockTypeConway, blk.Cbor,
	)
	require.NoError(t, err)
	vkey := decoded.Header().IssuerVkey()
	want := lcommon.PoolKeyHash(vkey.Hash())

	require.Equal(t, vkey[:], issuer.VkeyBytes(decoded.Header()))
	require.Equal(t, want, issuer.PoolKeyHash(decoded.Header()))
	require.Equal(t, want, issuer.PoolKeyHash(decoded))
}

func TestCompactHeadersIdentifyThePoolWithOrWithoutAuth(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	pool := k.PoolKeyHash()
	var identities [][]byte
	for _, introduce := range []bool{true, false} {
		block := testutil.PQReuseBlock(t, k, k.OpCert, 10, nil, introduce)
		hash, ok := issuer.Compact(block.Header())
		require.True(t, ok)
		require.Equal(t, pool.Bytes(), hash)
		_, ok = issuer.Compact(block)
		require.True(t, ok, "a block answers as its header does")

		require.Equal(t, pool, issuer.PoolKeyHash(block.Header()))
		require.Equal(t, pool, issuer.PoolKeyHash(block))
		identities = append(identities, issuer.Identity(block.Header()))
	}
	require.Equal(t, identities[0], identities[1])
	require.Equal(t, pool.Bytes(), identities[0])
}

func TestClassicHeaderIdentityIsTheKey(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 10)
	_, ok := issuer.Compact(block.Header())
	require.False(t, ok)
	require.Equal(t, k.Issuer, issuer.Identity(block.Header()))
}
