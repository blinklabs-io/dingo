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

package badgerutxo

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"

	"github.com/dgraph-io/badger/v4"
)

type stakeProjection struct {
	firstMark uint64
	start     uint64
	output    func([]byte) ([]byte, error)
}

// A forward-only replay never rewinds a spend or answers address or
// transaction queries. Preserve the computed stake indexes and the open
// reward spans with their original start epochs, even across pruning.
func (p *stakeProjection) skip(k []byte) bool {
	switch k[0] {
	case JournalTag, StateJournalTag, TxIndexTag, GovernanceBoundaryTag:
		// Historical pulser views serve local state queries. The epoch
		// engine consumes the live votes, actions and enactment state.
		return true
	case MarkerPrefix:
		return bytes.HasPrefix(k, addressIndexPrefix) ||
			bytes.Equal(k, addressIndexedKey) ||
			bytes.Equal(k, addressIndexAfterKey) ||
			bytes.HasPrefix(k, txIndexBackfillOwnedPrefix) ||
			bytes.Equal(k, txIndexBackfillKey)
	case SnapshotTag:
		return len(k) >= 9 && binary.BigEndian.Uint64(k[1:]) < p.firstMark
	case NonceTag:
		return len(k) >= 9 && binary.BigEndian.Uint64(k[1:]) < p.start
	}
	return false
}

// WriteStakeProjection streams the pinned forward state for an isolated
// verifier. It omits rollback data and replaces outputs with their stake
// projections. The result cannot restore a node.
func (s *Store) WriteStakeProjection(
	ctx context.Context,
	w io.Writer,
	firstMark, start uint64,
	output func([]byte) ([]byte, error),
) error {
	if s.snap == nil || output == nil {
		return errors.New(
			"stake projection requires a pinned store and output codec",
		)
	}
	return s.view(func(txn *badger.Txn) error {
		if err := checkCheckpointable(txn); err != nil {
			return err
		}
		if _, err := w.Write([]byte{formatVersion}); err != nil {
			return err
		}
		return writeBackup(
			ctx,
			txn,
			w,
			&stakeProjection{firstMark, start, output},
		)
	})
}

// RestoreStakeProjection loads authenticated forward state into an empty
// scratch store. The sender's layout must match the local row decoders.
func (s *Store) RestoreStakeProjection(ctx context.Context, r io.Reader) error {
	if s.snap != nil || s.indexer != nil {
		return errors.New("stake projection requires a private unindexed store")
	}
	if _, ok, err := s.Tip(); err != nil {
		return err
	} else if ok {
		return errors.New("stake projection store already has a tip")
	}
	var version [1]byte
	if _, err := io.ReadFull(r, version[:]); err != nil {
		return err
	}
	if version[0] != formatVersion {
		return errors.New("unsupported stake projection layout")
	}
	// Bound the number of outstanding write batches on a small client.
	return s.restore(ctx, r, 4)
}
