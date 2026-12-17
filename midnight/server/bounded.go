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

package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/database/models"
)

// TipFunc reports the newest block the served rows cover. ok is false when
// nothing has been indexed yet.
type TipFunc func(ctx context.Context) (slot, number uint64, ok bool, err error)

// boundedDatabase hides blocks above a tip. Block bodies are shared by the
// ledger and the IndexerDB through one blob store, so block lookups would
// otherwise answer beyond what the IndexerDB's other rows cover.
type boundedDatabase struct {
	MidnightDatabase
	tip TipFunc
}

// NewBoundedDatabase returns db with every block lookup limited to the tip
// reported by tip.
func NewBoundedDatabase(db MidnightDatabase, tip TipFunc) MidnightDatabase {
	return &boundedDatabase{MidnightDatabase: db, tip: tip}
}

func (b *boundedDatabase) BlockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	return b.blockByHash(ctx, hash, b.MidnightDatabase.BlockByHash)
}

func (b *boundedDatabase) RetainedBlockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	return b.blockByHash(ctx, hash, b.MidnightDatabase.RetainedBlockByHash)
}

func (b *boundedDatabase) blockByHash(
	ctx context.Context,
	hash []byte,
	lookup func(context.Context, []byte) (models.Block, error),
) (models.Block, error) {
	slot, number, ok, err := b.tip(ctx)
	if err != nil {
		return models.Block{}, err
	}
	if !ok {
		return models.Block{}, models.ErrBlockNotFound
	}
	block, err := lookup(ctx, hash)
	if err != nil {
		return models.Block{}, err
	}
	if aboveTip(block, slot, number) {
		return models.Block{}, models.ErrBlockNotFound
	}
	return block, nil
}

// IsCanonicalBlock reports a block above the tip as not canonical. The
// embedded method reads the shared block index, which can already hold
// blocks the IndexerDB has not reached.
func (b *boundedDatabase) IsCanonicalBlock(
	ctx context.Context,
	hash []byte,
) (bool, error) {
	if _, err := b.RetainedBlockByHash(ctx, hash); err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return false, nil
		}
		return false, err
	}
	return b.MidnightDatabase.IsCanonicalBlock(ctx, hash)
}

// errCandidatesAboveTip marks a candidate snapshot taken at a block the
// IndexerDB has not reached yet.
var errCandidatesAboveTip = errors.New(
	"candidate snapshot is beyond the indexed tip",
)

// ReadEpochCandidates refuses a candidate snapshot taken at a block above the
// tip. The Midnight indexer writes the snapshot of epoch e at the first block
// of a later epoch, independently of the IndexerDB writer, which commits
// epoch e's stake distribution in the transaction that moves its tip to the
// boundary into e. A tip read before the read snapshot opens that is at or
// above the snapshot block therefore guarantees those stake rows are in the
// snapshot; below it, an empty distribution would mean "not indexed yet"
// rather than "no stake". The tip is read again after fn returns, so a
// rollback committed between the first tip read and the snapshot is refused
// as well.
func (b *boundedDatabase) ReadEpochCandidates(
	ctx context.Context,
	fn func(EpochCandidatesReader) error,
) error {
	_, number, ok, err := b.tip(ctx)
	if err != nil {
		return err
	}
	reader := &boundedCandidatesReader{tipNumber: number, indexed: ok}
	err = b.MidnightDatabase.ReadEpochCandidates(
		ctx,
		func(r EpochCandidatesReader) error {
			reader.EpochCandidatesReader = r
			return fn(reader)
		},
	)
	if err != nil || !reader.read {
		return err
	}
	_, number, ok, err = b.tip(ctx)
	if err != nil {
		return err
	}
	if !ok || reader.highest > number {
		return fmt.Errorf(
			"candidate snapshot at block %d: %w",
			reader.highest, errCandidatesAboveTip,
		)
	}
	return nil
}

// boundedCandidatesReader refuses candidate snapshots above the tip read
// before its snapshot opened, and records the highest one it returned.
type boundedCandidatesReader struct {
	EpochCandidatesReader
	tipNumber uint64
	indexed   bool
	read      bool
	highest   uint64
}

func (r *boundedCandidatesReader) GetMidnightEpochCandidatesByEpoch(
	epoch uint64,
) (*models.MidnightEpochCandidates, error) {
	snapshot, err := r.EpochCandidatesReader.GetMidnightEpochCandidatesByEpoch(
		epoch,
	)
	if err != nil || snapshot == nil {
		return snapshot, err
	}
	if !r.indexed || snapshot.BlockNumber > r.tipNumber {
		return nil, fmt.Errorf(
			"epoch %d snapshot at block %d: %w",
			epoch, snapshot.BlockNumber, errCandidatesAboveTip,
		)
	}
	r.read = true
	r.highest = max(r.highest, snapshot.BlockNumber)
	return snapshot, nil
}

// aboveTip compares the slot as well as the number: a Byron epoch boundary
// block after the tip shares the tip's number.
func aboveTip(block models.Block, slot, number uint64) bool {
	return block.Number > number || block.Slot > slot
}

func (b *boundedDatabase) BlockByNumber(
	ctx context.Context,
	n uint64,
) (models.Block, error) {
	_, number, ok, err := b.tip(ctx)
	if err != nil {
		return models.Block{}, err
	}
	if !ok || n > number {
		return models.Block{}, fmt.Errorf(
			"block number %d is beyond the indexed tip: %w",
			n, models.ErrBlockNotFound,
		)
	}
	return b.MidnightDatabase.BlockByNumber(ctx, n)
}

func (b *boundedDatabase) BlocksRecent(
	ctx context.Context,
	count int,
) ([]models.Block, error) {
	slot, number, ok, err := b.tip(ctx)
	if err != nil {
		return nil, err
	}
	if !ok || count <= 0 {
		return nil, nil
	}
	first, err := b.MidnightDatabase.BlockBeforeSlot(ctx, slot+1)
	if err != nil {
		return nil, err
	}
	if first.Number > number {
		return nil, models.ErrBlockNotFound
	}
	blocks := []models.Block{first}
	for i := 1; i < count && uint64(i) <= first.Number; i++ {
		block, err := b.MidnightDatabase.BlockByNumber(
			ctx,
			first.Number-uint64(i),
		)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

func (b *boundedDatabase) BlockBeforeSlot(
	ctx context.Context,
	slot uint64,
) (models.Block, error) {
	tipSlot, _, ok, err := b.tip(ctx)
	if err != nil {
		return models.Block{}, err
	}
	if !ok {
		return models.Block{}, models.ErrBlockNotFound
	}
	if slot > tipSlot+1 {
		slot = tipSlot + 1
	}
	return b.MidnightDatabase.BlockBeforeSlot(ctx, slot)
}
