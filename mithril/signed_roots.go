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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ErrBackfillInProgress reports that a signed root is not ready yet because
// this call reached its work limit. Calling again resumes where it stopped.
var ErrBackfillInProgress = errors.New("backfill in progress")

// ErrSignedDataUnavailable reports that the node does not hold the data a
// signed root covers, such as block bodies removed by history expiry.
var ErrSignedDataUnavailable = errors.New("signed data unavailable")

// CardanoStakeDistributionRoot returns the Merkle root a Cardano stake
// distribution round certifies: one leaf per pool with stake, the bech32 pool
// ID followed by the decimal stake, ordered by the bech32 text.
func CardanoStakeDistributionRoot(
	stakes map[lcommon.PoolKeyHash]uint64,
) (string, error) {
	type pool struct {
		id    string
		stake uint64
	}
	pools := make([]pool, 0, len(stakes))
	for hash, stake := range stakes {
		if stake == 0 {
			continue
		}
		pools = append(pools, pool{lcommon.PoolId(hash).String(), stake})
	}
	slices.SortFunc(pools, func(a, b pool) int {
		return strings.Compare(a.id, b.id)
	})
	leaves := make([][]byte, len(pools))
	for i, p := range pools {
		leaves[i] = []byte(p.id + strconv.FormatUint(p.stake, 10))
	}
	root, err := computeMMRRoot(leaves)
	if err != nil {
		return "", fmt.Errorf("stake distribution merkle root: %w", err)
	}
	return hex.EncodeToString(root), nil
}

// ImmutableDigester computes the roots Cardano database rounds certify over a
// local ImmutableDB. It keeps the digests of the completed chunks of the
// directory it last read, which never change, so each is read once per
// process.
type ImmutableDigester struct {
	mu      sync.Mutex
	dir     string
	digests map[uint64][]CardanoDatabaseDigestEntry
}

// LastCompletedImmutable returns the number of the newest completed chunk in
// the ImmutableDB directory dir, and false while it holds none. The newest
// chunk is still being appended to, so its files may not all exist yet.
func LastCompletedImmutable(dir string) (uint64, bool, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return 0, false, fmt.Errorf("opening immutable directory: %w", err)
	}
	defer root.Close()
	byNum, err := immutableFileSets(root, ".")
	if err != nil {
		return 0, false, err
	}
	if len(byNum) < 2 {
		return 0, false, nil
	}
	if err := checkImmutableTrios(byNum, len(byNum)-1); err != nil {
		return 0, false, err
	}
	return uint64(len(byNum) - 2), true, nil // #nosec G115 -- at least 2
}

// CardanoDatabaseRoot returns the Merkle root of the digests of the files of
// chunks 0 to through in the ImmutableDB directory dir. It reads at most
// maxChunks chunks it has not read before, then returns ErrBackfillInProgress.
func (d *ImmutableDigester) CardanoDatabaseRoot(
	ctx context.Context,
	dir string,
	through uint64,
	maxChunks int,
) (string, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", fmt.Errorf("opening immutable directory: %w", err)
	}
	defer root.Close()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.digests == nil || d.dir != dir {
		d.dir = dir
		d.digests = map[uint64][]CardanoDatabaseDigestEntry{}
	}
	var entries []CardanoDatabaseDigestEntry
	for num := uint64(0); num <= through; num++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		trio, ok := d.digests[num]
		if !ok {
			if maxChunks <= 0 {
				return "", ErrBackfillInProgress
			}
			maxChunks--
			trio, _, _, err = digestImmutableTrio(root, num)
			if err != nil {
				return "", err
			}
			d.digests[num] = trio
		}
		entries = append(entries, trio...)
	}
	leaves, err := digestMerkleLeaves(entries, through)
	if err != nil {
		return "", fmt.Errorf("building digest merkle leaves: %w", err)
	}
	merkleRoot, err := computeMMRRoot(leaves)
	if err != nil {
		return "", fmt.Errorf("computing digest merkle root: %w", err)
	}
	return hex.EncodeToString(merkleRoot), nil
}
