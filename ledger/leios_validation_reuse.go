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
	"crypto/sha256"
	"encoding/binary"
	"sync"

	"github.com/blinklabs-io/gouroboros/ledger"
)

const leiosValidationPrefixLimit = 256

type leiosValidationReuse struct {
	key    [sha256.Size]byte
	reused int
}

// The digest includes complete transaction bytes: transaction IDs omit
// witnesses, which must never inherit another payload's validation result.
func newLeiosValidationReuse(
	header ledger.BlockHeader,
	basis []byte,
	rankingTxs [][]byte,
	txs [][]byte,
) *leiosValidationReuse {
	h := sha256.New()
	var size [8]byte
	writeBytes := func(value []byte) {
		binary.BigEndian.PutUint64(size[:], uint64(len(value)))
		_, _ = h.Write(size[:])
		_, _ = h.Write(value)
	}
	writeBytes(header.Hash().Bytes())
	writeBytes(basis)
	for _, value := range []uint64{
		header.SlotNumber(), header.BlockNumber(), uint64(header.Era().Id),
		uint64(len(rankingTxs)), uint64(len(txs)),
	} {
		binary.BigEndian.PutUint64(size[:], value)
		_, _ = h.Write(size[:])
	}
	for _, raw := range rankingTxs {
		writeBytes(raw)
	}
	for _, raw := range txs {
		writeBytes(raw)
	}
	result := &leiosValidationReuse{}
	copy(result.key[:], h.Sum(nil))
	return result
}

// Only a completed prefix is reusable: the ordered payload fixes every prior
// staged effect. Each retry must still recover spent inputs and replay applyTx
// into its own rollback-only transaction. A snapshot publication invalidates
// all results, including when rollback returns to a previously seen tip hash.
// The cache retains hashes and counts, never transaction bodies or overlays.
type leiosValidationPrefixCache struct {
	mu         sync.Mutex
	generation uint64
	prefixes   map[[sha256.Size]byte]int
}

func (c *leiosValidationPrefixCache) prefix(
	generation uint64,
	key [sha256.Size]byte,
) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if generation != c.generation {
		return 0
	}
	return c.prefixes[key]
}

func (c *leiosValidationPrefixCache) record(
	generation uint64,
	key [sha256.Size]byte,
	count int,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// An obsolete in-flight attempt cannot displace the current generation.
	if generation < c.generation {
		return
	}
	if generation != c.generation {
		c.generation = generation
		c.prefixes = nil
	}
	if count <= c.prefixes[key] {
		return
	}
	if _, exists := c.prefixes[key]; !exists &&
		len(c.prefixes) >= leiosValidationPrefixLimit {
		c.prefixes = nil
	}
	if c.prefixes == nil {
		c.prefixes = make(map[[sha256.Size]byte]int)
	}
	c.prefixes[key] = count
}
