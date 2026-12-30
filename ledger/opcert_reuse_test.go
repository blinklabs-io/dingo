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
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// chainOf is an in-memory block source for the ancestry walk, counting loads.
type chainOf struct {
	mu     sync.Mutex
	blocks map[string]opCertAncestor
	loads  map[string]int
}

func newChainOf() *chainOf {
	return &chainOf{
		blocks: map[string]opCertAncestor{},
		loads:  map[string]int{},
	}
}

func (c *chainOf) add(hash string, a opCertAncestor) {
	c.blocks[hash] = a
}

func (c *chainOf) load(
	_ context.Context,
	hash []byte,
) (opCertAncestor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.loads[string(hash)]++
	a, ok := c.blocks[string(hash)]
	if !ok {
		return opCertAncestor{}, errOpCertAncestorMissing
	}
	return a, nil
}

func (c *chainOf) ancestry() *opCertAncestry {
	return &opCertAncestry{
		memo:        &opCertAncestorMemo{},
		slotsPerKES: 100,
		load:        c.load,
	}
}

var ancestryPool = lcommon.PoolKeyHash{1}

func issuedBy(
	pool lcommon.PoolKeyHash,
	prev string,
	slot, seq, period uint64,
	hot byte,
) opCertAncestor {
	return opCertAncestor{
		prev: []byte(prev), slot: slot, issued: true, pool: pool,
		hot: bytes.Repeat([]byte{hot}, 32), seq: seq, period: period,
	}
}

func askIntroduced(
	a *opCertAncestry,
	prev string,
	seq, period uint64,
	hot byte,
) (bool, error) {
	return a.introduced(
		context.Background(), []byte(prev), ancestryPool,
		bytes.Repeat([]byte{hot}, 32), seq, period,
	)
}

func TestOpCertAncestryAcceptsOnlyTheIntroducedCertificate(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	// g <- intro (seq 0) <- other pool <- reuse (seq 0) <- rotated (seq 1)
	c.add("g", opCertAncestor{slot: 1})
	c.add("intro", issuedBy(ancestryPool, "g", 10, 0, 0, 7))
	c.add("other", issuedBy(lcommon.PoolKeyHash{9}, "intro", 20, 0, 0, 8))
	c.add("reuse", issuedBy(ancestryPool, "other", 30, 0, 0, 7))
	c.add("rotated", issuedBy(ancestryPool, "reuse", 40, 1, 0, 6))
	a := c.ancestry()

	ok, err := askIntroduced(a, "other", 0, 0, 7)
	require.NoError(t, err)
	require.True(t, ok, "introduction is found past another pool's block")

	ok, err = askIntroduced(a, "reuse", 0, 0, 7)
	require.NoError(t, err)
	require.True(t, ok, "a reuse in between does not hide the introduction")

	for name, tc := range map[string]struct {
		seq, period uint64
		hot         byte
	}{
		"other sequence number": {1, 0, 7},
		"other KES period":      {0, 1, 7},
		"other hot key":         {0, 0, 9},
	} {
		ok, err = askIntroduced(a, "reuse", tc.seq, tc.period, tc.hot)
		require.NoError(t, err, name)
		require.False(t, ok, name)
	}

	// After the pool rotated, the old certificate is no longer the nearest
	// one: the pool moved on, and a counter may not go back.
	ok, err = askIntroduced(a, "rotated", 0, 0, 7)
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = askIntroduced(a, "rotated", 1, 0, 6)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestOpCertAncestryRejectsWithoutAnIntroduction(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	c.add("g", opCertAncestor{slot: 1})
	c.add("a", issuedBy(lcommon.PoolKeyHash{9}, "g", 10, 0, 0, 1))
	a := c.ancestry()

	ok, err := askIntroduced(a, "a", 0, 0, 7)
	require.NoError(t, err)
	require.False(t, ok, "no block of the pool on the chain")

	ok, err = a.introduced(
		context.Background(), nil, ancestryPool, nil, 0, 0,
	)
	require.NoError(t, err)
	require.False(t, ok, "empty chain")
}

// The ancestry is fixed by the parent hash, so a chain that rolled back past
// the introduction sees none of it, and one that kept it still does.
func TestOpCertAncestryFollowsTheChainNotTheNewestBlock(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	c.add("g", opCertAncestor{slot: 1})
	c.add("pre", opCertAncestor{prev: []byte("g"), slot: 5})
	c.add("intro", issuedBy(ancestryPool, "pre", 10, 0, 0, 7))
	c.add("reuse", issuedBy(ancestryPool, "intro", 20, 0, 0, 7))
	// A fork from before the introduction.
	c.add("forkpoint", opCertAncestor{prev: []byte("pre"), slot: 12})
	a := c.ancestry()

	ok, err := askIntroduced(a, "reuse", 0, 0, 7)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = askIntroduced(a, "forkpoint", 0, 0, 7)
	require.NoError(t, err)
	require.False(t, ok, "the introduction is not an ancestor of the fork")
}

func TestOpCertAncestryStopsBelowTheCertificateStart(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	c.add("old", issuedBy(ancestryPool, "", 150, 0, 2, 7))
	c.add("tip", opCertAncestor{prev: []byte("old"), slot: 250})
	a := c.ancestry()

	// A certificate of KES period 2 starts at slot 200; a block at slot 150
	// cannot have introduced it.
	ok, err := askIntroduced(a, "tip", 0, 2, 7)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestOpCertAncestryReportsAnUnavailableBlock(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	c.add("tip", opCertAncestor{prev: []byte("gone"), slot: 50})
	a := c.ancestry()
	_, err := askIntroduced(a, "tip", 0, 0, 7)
	require.ErrorIs(t, err, errOpCertAncestorMissing)
}

func TestOpCertAncestryMemoizesBlocks(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	c.add("intro", issuedBy(ancestryPool, "", 10, 0, 0, 7))
	c.add("tip", opCertAncestor{prev: []byte("intro"), slot: 20})
	a := c.ancestry()
	for range 3 {
		ok, err := askIntroduced(a, "tip", 0, 0, 7)
		require.NoError(t, err)
		require.True(t, ok)
	}
	require.Equal(t, 1, c.loads["tip"])
	require.Equal(t, 1, c.loads["intro"])
}

func reuseVerify(
	t *testing.T,
	block gledger.Block,
	reuse *opCertReuseLookup,
) error {
	t.Helper()
	k := testutil.NewPQKeys(t)
	return verifyHeaderCryptoParameters(
		block, pqTestNonceHex(), pqTestSlotsPerKesPeriod, 62,
		k.ReuseConfig(), reuse, false,
	)
}

func reuseLookup(c *chainOf, prev []byte) *opCertReuseLookup {
	a := c.ancestry()
	a.slotsPerKES = pqTestSlotsPerKesPeriod
	return &opCertReuseLookup{
		ctx: context.Background(), ancestry: a, prev: prev,
	}
}

func TestVerifyHeaderCryptoOpCertReuse(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	intro := testutil.PQReuseBlock(t, k, k.OpCert, 10, nil, true)
	introAnc, ok := opCertAncestorOf(intro.Header())
	require.True(t, ok)
	require.Equal(t, k.PoolKeyHash(), introAnc.pool)

	hashOf := func(b gledger.Block) []byte { return b.Header().Hash().Bytes() }
	chain := func() *chainOf {
		c := newChainOf()
		c.add(string(hashOf(intro)), introAnc)
		return c
	}

	t.Run("introduction needs no lookup", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, reuseVerify(t, intro, nil))
	})

	reuse := testutil.PQReuseBlock(t, k, k.OpCert, 11, hashOf(intro), false)

	t.Run("reuse with an introducing ancestor is accepted", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, reuseVerify(
			t, reuse, reuseLookup(chain(), hashOf(intro)),
		))
	})
	t.Run("reuse without a lookup is rejected", func(t *testing.T) {
		t.Parallel()
		err := reuseVerify(t, reuse, nil)
		require.ErrorContains(t, err, "no ancestor lookup")
	})
	t.Run("reuse with no introducing ancestor is rejected", func(t *testing.T) {
		t.Parallel()
		c := newChainOf()
		c.add(string(hashOf(intro)), opCertAncestor{slot: 10})
		err := reuseVerify(t, reuse, reuseLookup(c, hashOf(intro)))
		require.ErrorContains(t, err, "no ancestor introduced")
		require.False(t, IsHeaderVerificationDeferred(err))
	})
	t.Run("reuse of another certificate is rejected", func(t *testing.T) {
		t.Parallel()
		other := testutil.PQReuseBlock(
			t, k, k.RotatedOpCert(t, 1, 0), 11, hashOf(intro), false,
		)
		err := reuseVerify(t, other, reuseLookup(chain(), hashOf(intro)))
		require.ErrorContains(t, err, "no ancestor introduced")
	})
	t.Run("reuse after a rollback past the introduction is rejected", func(t *testing.T) {
		t.Parallel()
		c := newChainOf()
		c.add("before", opCertAncestor{slot: 5})
		err := reuseVerify(t, reuse, reuseLookup(c, []byte("before")))
		require.ErrorContains(t, err, "no ancestor introduced")
	})
	t.Run("unavailable ancestry defers instead of rejecting", func(t *testing.T) {
		t.Parallel()
		err := reuseVerify(t, reuse, reuseLookup(newChainOf(), hashOf(intro)))
		require.Error(t, err)
		require.ErrorIs(t, err, ErrHeaderAncestryUnavailable)
		require.True(t, IsHeaderVerificationDeferred(err), "got: %v", err)
	})
	t.Run("a network without reuse rejects the form", func(t *testing.T) {
		t.Parallel()
		err := verifyHeaderCryptoParameters(
			intro, pqTestNonceHex(), pqTestSlotsPerKesPeriod, 62, k.Config, nil, false,
		)
		require.ErrorContains(t, err, "reuse setting")
	})
	t.Run("a network with reuse rejects the classic form", func(t *testing.T) {
		t.Parallel()
		classic := testutil.PQBlock(t, k, 10)
		err := reuseVerify(t, classic, nil)
		require.ErrorContains(t, err, "reuse setting")
	})
}

func TestVerifyOpCertHeaderCryptoOpCertReuse(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	intro := testutil.PQReuseBlock(t, k, k.OpCert, 10, nil, true)
	reuse := testutil.PQReuseBlock(t, k, k.OpCert, 11, nil, false)
	for name, block := range map[string]gledger.Block{
		"introduction": intro, "reuse": reuse,
	} {
		require.NoError(t, verifyOpCertHeaderCrypto(
			block.Header(), block.SlotNumber(), pqTestSlotsPerKesPeriod, 62,
			k.ReuseConfig(),
		), name)
	}
	require.ErrorContains(t, verifyOpCertHeaderCrypto(
		intro.Header(), intro.SlotNumber(), pqTestSlotsPerKesPeriod, 62,
		k.Config,
	), "reuse setting")
}

func TestReuseHeaderPoolIdentityIsTheIssuerHash(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	for _, introduce := range []bool{true, false} {
		block := testutil.PQReuseBlock(t, k, k.OpCert, 10, nil, introduce)
		pool, _, ok, err := BlockOpCertCounter(block)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, k.PoolKeyHash(), pool, fmt.Sprint(introduce))
	}
}

func TestReplayPreverifyLeavesAReusedCertificateToTheOrderedCheck(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	intro := testutil.PQReuseBlock(t, k, k.OpCert, 10, nil, true)
	reuse := testutil.PQReuseBlock(t, k, k.OpCert, 11, nil, false)
	ls, _ := newEligibilityTestLedger(t, testutil.PQEpochNonce)
	ls.config.VerifyReplayHeaders = true

	// Control: the same ledger does prepare the introduction, so a nil
	// result for the reuse is the certificate's doing, not the setup's.
	results, _, err := ls.prepareReplayHeaders(
		t.Context(), []gledger.Block{intro, intro},
	)
	require.NoError(t, err)
	require.NotNil(t, results[0], "control: introduction is preverified")

	results, _, err = ls.prepareReplayHeaders(
		t.Context(), []gledger.Block{reuse, reuse},
	)
	require.NoError(t, err)
	require.Nil(t, results[0], "a worker cannot see the ancestry")
}

// A header that is both under operational certificate reuse and without a
// VRF certificate must meet both rules: the ancestor lookup decides the
// auth-less certificate, and the empty VRF is accepted only when the
// provider drops it.
func TestVerifyHeaderCryptoOpCertReuseWithoutVRF(t *testing.T) {
	t.Parallel()
	k := testutil.NewPQKeys(t)
	intro := testutil.PQReuseBlockVRFFree(t, k, k.OpCert, 10, nil, true)
	introHash := intro.Header().Hash().Bytes()
	introAnc, ok := opCertAncestorOf(intro.Header())
	require.True(t, ok)
	c := newChainOf()
	c.add(string(introHash), introAnc)
	reuse := testutil.PQReuseBlockVRFFree(t, k, k.OpCert, 11, introHash, false)

	verify := func(lookup *opCertReuseLookup, vrfFree bool) error {
		return verifyHeaderCryptoParameters(
			reuse, pqTestNonceHex(), pqTestSlotsPerKesPeriod, 62,
			k.ReuseConfig(), lookup, vrfFree,
		)
	}
	require.NoError(t, verify(reuseLookup(c, introHash), true))
	require.ErrorContains(t, verify(nil, true), "no ancestor lookup")
	require.Error(t, verify(reuseLookup(c, introHash), false))
}

// longChainWithoutIntroduction builds n blocks of another pool on top of g,
// all after the certificate's start, and returns the tip's hash.
func longChainWithoutIntroduction(c *chainOf, n int) string {
	c.add("g", opCertAncestor{slot: 1})
	prev := "g"
	for i := range n {
		h := fmt.Sprintf("b%d", i)
		c.add(h, issuedBy(lcommon.PoolKeyHash{9}, prev, uint64(10+i), 0, 0, 1))
		prev = h
	}
	return prev
}

func TestForgeOpCertAncestryGivesUpWithinItsBudgetOnAColdMemo(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	tip := longChainWithoutIntroduction(c, 10*opCertForgeLoadBudget)
	a := c.ancestry()
	a.maxLoads = opCertForgeLoadBudget
	a.maxSteps = opCertForgeStepBudget

	_, err := askIntroduced(a, tip, 0, 0, 7)
	require.ErrorIs(t, err, errOpCertLookupBudget)
	loads := 0
	for _, n := range c.loads {
		loads += n
	}
	require.LessOrEqual(t, loads, opCertForgeLoadBudget,
		"a pool with no introduction must not read the whole chain")

	// Validation keeps walking to the certificate's start.
	ok, err := askIntroduced(c.ancestry(), tip, 0, 0, 7)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestForgeOpCertAncestryStepBudgetBoundsAWarmWalk(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	tip := longChainWithoutIntroduction(c, 3*opCertForgeStepBudget)
	a := c.ancestry()
	// Warm the memo with an unbounded walk first.
	_, err := askIntroduced(a, tip, 0, 0, 7)
	require.NoError(t, err)
	a.maxLoads = opCertForgeLoadBudget
	a.maxSteps = opCertForgeStepBudget
	_, err = askIntroduced(a, tip, 0, 0, 7)
	require.ErrorIs(t, err, errOpCertLookupBudget)
}

func TestForgeOpCertAncestryFindsANearbyIntroductionOnEachFork(t *testing.T) {
	t.Parallel()
	c := newChainOf()
	c.add("g", opCertAncestor{slot: 1})
	c.add("pre", opCertAncestor{prev: []byte("g"), slot: 5})
	c.add("intro", issuedBy(ancestryPool, "pre", 10, 0, 0, 7))
	c.add("tip", opCertAncestor{prev: []byte("intro"), slot: 20})
	c.add("forkpoint", opCertAncestor{prev: []byte("pre"), slot: 12})
	a := c.ancestry()
	a.maxLoads = opCertForgeLoadBudget
	a.maxSteps = opCertForgeStepBudget

	ok, err := askIntroduced(a, "tip", 0, 0, 7)
	require.NoError(t, err)
	require.True(t, ok, "a cold memo still finds an introduction within budget")
	ok, err = askIntroduced(a, "forkpoint", 0, 0, 7)
	require.NoError(t, err)
	require.False(t, ok, "a fork from before the introduction does not see it")
}
