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

package eras

import (
	"math"
	"sync"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// SignatureResultCache remembers the outcome of verifying each
// transaction's vkey and bootstrap witness signatures, so a node that
// validates one transaction several times verifies its signatures once.
// Dingo validates a transaction when the mempool admits it, again on every
// chain update while it is pending, when it forges a block holding it, and
// when it applies a block holding it.
//
// Signature verification reads no ledger state, so its outcome is a function
// of the transaction alone. Entries are keyed by transaction ID, which every
// validation has already computed. The ID omits the witnesses, but gouroboros
// checks each result's binding to the transaction body and witness set before
// using it and verifies inline on a mismatch, so a result never stands in for
// another witness set's signatures and no entry needs invalidating. When one
// body is seen with two witness sets, the first set's entry stays cached and
// each validation of the second verifies inline.
//
// The cache holds two generations of at most generationSize entries each. A
// lookup that hits the older generation moves the entry to the newer one, and
// filling the newer one discards the older. A generation holds as many
// transactions as a mempool of small signed transactions can, so a pending
// transaction stays cached between revalidations.
type SignatureResultCache struct {
	mu sync.Mutex
	// generationSize below minSignatureResultCacheGeneration, including zero,
	// means that minimum.
	generationSize int
	// postQuantum verifies under the post-quantum witness rules, which a
	// network that enables post-quantum cryptography validates against.
	postQuantum bool
	current     map[lcommon.Blake2b256]*lcommon.PreverifiedSignatures
	previous    map[lcommon.Blake2b256]*lcommon.PreverifiedSignatures
}

const (
	// minSignatureResultCacheGeneration is the smallest generation, which
	// also covers the blocks a node applies outside its mempool.
	minSignatureResultCacheGeneration = 4096
	// smallSignedTxBytes sits below the roughly 230 bytes of mempool
	// capacity, CBOR plus the output the overlay retains, that a transaction
	// with one input, one enterprise-address output and one vkey witness
	// takes. It is not a floor: a pool of smaller transactions holds more
	// than a generation, and that excess is verified again on each pass.
	smallSignedTxBytes = 200
)

// NewSignatureResultCache returns an empty cache for a mempool of
// mempoolBytes capacity; zero or less gives the minimum size.
//
// Each generation holds mempoolBytes/200 entries, at least 4096. An entry
// costs about 150 bytes (more when it holds a verification error), and the
// two generations fill as transactions are seen, so a full cache takes about
// 1.5 bytes per byte of mempool capacity: about 40 MB for a 25 MiB mempool.
func NewSignatureResultCache(mempoolBytes int64) *SignatureResultCache {
	return NewSignatureResultCacheFor(mempoolBytes, false)
}

// NewSignatureResultCacheFor is NewSignatureResultCache for a network whose
// witnesses follow the post-quantum rules when postQuantum is set, so the
// outcomes it records are the ones validation on that network uses.
func NewSignatureResultCacheFor(
	mempoolBytes int64,
	postQuantum bool,
) *SignatureResultCache {
	return &SignatureResultCache{
		generationSize: int(
			max(0, min(mempoolBytes/smallSignedTxBytes, math.MaxInt32)),
		),
		postQuantum: postQuantum,
		current:     make(map[lcommon.Blake2b256]*lcommon.PreverifiedSignatures),
	}
}

// SignatureResultCacheProvider is implemented by LedgerState implementations
// that hold a SignatureResultCache spanning many validations (see
// ledger.LedgerView.SignatureResultCache). A LedgerState that does not
// implement it verifies every transaction's signatures.
type SignatureResultCacheProvider interface {
	SignatureResultCache() *SignatureResultCache
}

func signatureResultCacheFor(ls lcommon.LedgerState) *SignatureResultCache {
	provider, ok := stateCapability[SignatureResultCacheProvider](ls)
	if !ok {
		return nil
	}
	return provider.SignatureResultCache()
}

// Verify returns the outcome of verifying tx's vkey and bootstrap witness
// signatures, verifying them only when the cache has no outcome for tx. It
// returns nil for a Byron transaction, whose witnesses gouroboros always
// verifies inline, and a nil cache verifies without caching. It is safe to
// call concurrently.
func (c *SignatureResultCache) Verify(
	tx lcommon.Transaction,
) *lcommon.PreverifiedSignatures {
	if tx == nil {
		return nil
	}
	if _, byron := tx.(lcommon.ByronVKeyWitnessVerifier); byron {
		return nil
	}
	if c == nil {
		return lcommon.PreverifySignatures(tx)
	}
	key := tx.Hash()
	c.mu.Lock()
	result, ok := c.current[key]
	if !ok {
		if result, ok = c.previous[key]; ok {
			c.addLocked(key, result)
		}
	}
	c.mu.Unlock()
	if ok {
		return result
	}
	// Verify outside the lock: concurrent callers for one transaction may
	// both verify it, and both store the same outcome.
	if c.postQuantum {
		result = lcommon.PreverifyPQSignatures(tx)
	} else {
		result = lcommon.PreverifySignatures(tx)
	}
	c.mu.Lock()
	c.addLocked(key, result)
	c.mu.Unlock()
	return result
}

func (c *SignatureResultCache) addLocked(
	key lcommon.Blake2b256,
	result *lcommon.PreverifiedSignatures,
) {
	if c.current == nil {
		c.current = make(map[lcommon.Blake2b256]*lcommon.PreverifiedSignatures)
	}
	// Concurrent callers may both verify one transaction; the second store
	// must not rotate the generations.
	if _, ok := c.current[key]; ok {
		return
	}
	size := max(c.generationSize, minSignatureResultCacheGeneration)
	if len(c.current) >= size {
		c.previous = c.current
		c.current = make(
			map[lcommon.Blake2b256]*lcommon.PreverifiedSignatures,
			size,
		)
	}
	c.current[key] = result
}
