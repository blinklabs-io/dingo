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
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/blinklabs-io/dingo/database/models"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// queuedChildUnappliedBlockLimit bounds how far the ledger may trail the
// chain tip while a queued child's opcert counter is checked. The ledger
// publishes its tip once per committed batch, so a node keeping pace trails by
// at most about one batch.
const queuedChildUnappliedBlockLimit = batchSize

func (ls *LedgerState) validatePeerForkOpCertCounters(
	ctx context.Context,
	connID ouroboros.ConnectionId,
	target gledger.BlockHeader,
) error {
	if _, hasOpCert := opCertFromHeader(target); !hasOpCert {
		return nil
	}
	ancestor, headers, found, err := ls.peerHeaderForkPathContext(
		ctx,
		connID,
		target,
	)
	if err != nil {
		return err
	}
	if !found {
		if len(headers) > 0 {
			return ls.validateQueuedChildOpCertCounter(ctx, headers)
		}
		return fmt.Errorf(
			"%w: candidate opcert ancestry is unavailable for header at slot %d",
			ErrHeaderAncestryUnavailable,
			target.SlotNumber(),
		)
	}
	if len(headers) == 0 || !bytes.Equal(
		headers[len(headers)-1].Hash().Bytes(),
		target.Hash().Bytes(),
	) {
		return fmt.Errorf(
			"%w: candidate opcert ancestry is unavailable for header at slot %d",
			ErrHeaderAncestryUnavailable,
			target.SlotNumber(),
		)
	}

	key := connIdKey(connID)
	prefix, generation, err := ls.peerForkOpCertPrefix(key, ancestor)
	if err != nil {
		return err
	}

	counters := clonePeerOpCertCounters(prefix.opCertCounters)
	startIndex := 0
	if len(prefix.opCertLastHash) > 0 {
		for index, header := range headers {
			if !bytes.Equal(
				header.Hash().Bytes(),
				prefix.opCertLastHash,
			) {
				continue
			}
			startIndex = index + 1
			break
		}
		if startIndex == 0 {
			counters = make(map[lcommon.PoolKeyHash]opCertCounterSnapshot)
		}
	}
	if startIndex == len(headers) &&
		bytes.Equal(prefix.opCertLastHash, target.Hash().Bytes()) {
		return nil
	}

	var verdict error
	for _, header := range headers[startIndex:] {
		if err := ctx.Err(); err != nil {
			return err
		}
		opCert, hasOpCert := opCertFromHeader(header)
		if hasOpCert {
			if opCert == nil {
				return fmt.Errorf(
					"%w: candidate header at slot %d has no decoded opcert",
					errHeaderVerificationDeferred,
					header.SlotNumber(),
				)
			}
			poolKeyHash := lcommon.PoolKeyHash(header.IssuerVkey().Hash())
			stored, hasCounter := counters[poolKeyHash]
			if !hasCounter {
				stored, err = ls.peerForkAncestorOpCertCounter(
					ctx,
					poolKeyHash,
					ancestor.Slot,
				)
				if err != nil {
					return fmt.Errorf(
						"%w: resolve candidate opcert counter for pool %x: %w",
						errHeaderVerificationDeferred,
						poolKeyHash.Bytes(),
						err,
					)
				}
			}
			if err := validateOpCertCounter(
				stored.sequence,
				stored.found,
				opCert.IssueNumber,
				opCertNoGapRuleApplies(header.Era().Id),
			); err != nil {
				verdict = fmt.Errorf(
					"candidate header at slot %d pool %x: %w",
					header.SlotNumber(),
					poolKeyHash.Bytes(),
					err,
				)
				break
			}
			counters[poolKeyHash] = opCertCounterSnapshot{
				sequence: opCert.IssueNumber,
				found:    true,
			}
		}
	}

	if verdict != nil {
		return ls.peerForkOpCertRejection(ctx, ancestor, generation, verdict)
	}
	return ls.commitPeerForkOpCertCounters(
		ctx,
		key,
		prefix,
		ancestor,
		target,
		generation,
		counters,
	)
}

// validateQueuedChildOpCertCounter checks the last of headers, which link it
// to a header queued on the local chain. The headers before it were delivered
// but are not queued yet, because queueing is asynchronous. The expected
// counter is the one recorded for the applied ledger tip, advanced through the
// chain blocks the ledger has not applied, through the queue and then through
// the headers up to the parent, so each step is held to the era's rule as
// along the candidate chain.
func (ls *LedgerState) validateQueuedChildOpCertCounter(
	ctx context.Context,
	headers []gledger.BlockHeader,
) error {
	target := headers[len(headers)-1]
	opCert, _ := opCertFromHeader(target)
	if opCert == nil {
		return fmt.Errorf(
			"%w: candidate header at slot %d has no decoded opcert",
			errHeaderVerificationDeferred,
			target.SlotNumber(),
		)
	}
	generation, contextGeneration := ls.currentHeaderVerificationContext()
	contextChanged := func() bool {
		_, since := ls.currentHeaderVerificationContext()
		return since != contextGeneration
	}
	// Read before the queue, the applied tip cannot lie past the chain block
	// that the queue follows.
	snapshot := ls.loadTipSnapshot()
	base, queued, err := ls.queuedHeadersThrough(
		ctx,
		headers[0].PrevHash().Bytes(),
	)
	if err != nil {
		return fmt.Errorf(
			"candidate opcert ancestry for header at slot %d: %w",
			target.SlotNumber(),
			err,
		)
	}
	applied := base
	if snapshot != nil {
		applied = snapshot.currentTip.Point
	}
	unapplied, err := ls.unappliedChainHeaders(ctx, base, applied)
	if err != nil {
		return err
	}
	poolKeyHash := lcommon.PoolKeyHash(target.IssuerVkey().Hash())
	counter, err := ls.peerForkAncestorOpCertCounter(
		ctx,
		poolKeyHash,
		applied.Slot,
	)
	if err != nil {
		return fmt.Errorf(
			"%w: resolve candidate opcert counter for pool %x: %w",
			errHeaderVerificationDeferred,
			poolKeyHash.Bytes(),
			err,
		)
	}
	ancestors := slices.Concat(unapplied, queued, headers[:len(headers)-1])
	for _, header := range ancestors {
		headerCert, hasOpCert := opCertFromHeader(header)
		if !hasOpCert ||
			lcommon.PoolKeyHash(header.IssuerVkey().Hash()) != poolKeyHash {
			continue
		}
		if headerCert == nil {
			return fmt.Errorf(
				"%w: ancestor header at slot %d has no decoded opcert",
				errHeaderVerificationDeferred,
				header.SlotNumber(),
			)
		}
		// Ancestors passed this check when they were delivered, queued or
		// applied, so a violation here is a changed context rather than a
		// verdict on the target.
		if err := validateOpCertCounter(
			counter.sequence,
			counter.found,
			headerCert.IssueNumber,
			opCertNoGapRuleApplies(header.Era().Id),
		); err != nil {
			return fmt.Errorf(
				"%w: ancestor header at slot %d pool %x: %w",
				errHeaderVerificationDeferred,
				header.SlotNumber(),
				poolKeyHash.Bytes(),
				err,
			)
		}
		counter = opCertCounterSnapshot{
			sequence: headerCert.IssueNumber,
			found:    true,
		}
	}
	verdict := validateOpCertCounter(
		counter.sequence,
		counter.found,
		opCert.IssueNumber,
		opCertNoGapRuleApplies(target.Era().Id),
	)
	if verdict != nil {
		return ls.peerForkOpCertRejection(
			ctx,
			applied,
			generation,
			fmt.Errorf(
				"candidate header at slot %d pool %x: %w",
				target.SlotNumber(),
				poolKeyHash.Bytes(),
				verdict,
			),
		)
	}
	// An acceptance read outside a stable context is rechecked by the caller.
	if contextChanged() {
		return fmt.Errorf(
			"%w: candidate opcert state changed during header verification",
			errHeaderVerificationContextChanged,
		)
	}
	return nil
}

// queuedHeadersThrough returns the chain block that the header queue follows
// and the queued headers through hash. A header that left the queue since the
// caller saw it there joined the chain, and is then the block itself.
func (ls *LedgerState) queuedHeadersThrough(
	ctx context.Context,
	hash []byte,
) (ocommon.Point, []gledger.BlockHeader, error) {
	if tip, queued, ok := ls.chain.QueuedHeadersThrough(hash); ok {
		return tip.Point, queued, nil
	}
	block, err := ls.blockByHash(ctx, hash)
	if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
		return ocommon.Point{}, nil, fmt.Errorf(
			"%w: read fetched ancestor %x: %w",
			errHeaderVerificationDeferred,
			hash,
			err,
		)
	}
	if err == nil {
		point := ocommon.NewPoint(block.Slot, block.Hash)
		if ls.chain.HoldsPoint(ctx, point) {
			return point, nil, nil
		}
		// A cancelled read reports the block absent.
		if err := ctx.Err(); err != nil {
			return ocommon.Point{}, nil, err
		}
	}
	return ocommon.Point{}, nil, fmt.Errorf(
		"%w: ancestor %x left the header queue",
		ErrHeaderAncestryUnavailable,
		hash,
	)
}

// peerForkOpCertRejection returns verdict when the counters it was judged
// against still hold: they were read at point under generation, so the
// consensus context must be unchanged and, after any publication, point must
// still be on the local chain. A rollback past point keeps the context but
// discards the counters recorded above the rollback, so the header is
// retried rather than rejected. Rejections skip the caller's snapshot
// recheck, so this is their only freshness check.
func (ls *LedgerState) peerForkOpCertRejection(
	ctx context.Context,
	point ocommon.Point,
	generation uint64,
	verdict error,
) error {
	current, contextGeneration := ls.currentHeaderVerificationContext()
	if headerVerdictInContext(generation, contextGeneration, current) &&
		(current == generation || ls.peerForkAncestorOnChain(ctx, point)) {
		return verdict
	}
	// A cancelled membership read reports the point absent.
	if err := ctx.Err(); err != nil {
		return err
	}
	return fmt.Errorf(
		"%w: candidate opcert state changed during header verification",
		errHeaderVerificationContextChanged,
	)
}

// unappliedHeaderWalk is the unapplied chain stretch last read by
// unappliedChainHeaders: the headers after applied through tip, oldest first,
// with their hashes. Blocks are addressed by hash, so the stretch between two
// hashes never changes and needs no invalidation.
type unappliedHeaderWalk struct {
	tip     []byte
	applied []byte
	hashes  [][]byte
	headers []gledger.BlockHeader
}

// suffixAfter returns the recorded headers after applied when the walk
// covers it, either as its own starting point or as one of its blocks.
func (w *unappliedHeaderWalk) suffixAfter(
	applied []byte,
) ([]gledger.BlockHeader, bool) {
	if w.tip == nil {
		return nil, false
	}
	if bytes.Equal(w.applied, applied) {
		return w.headers, true
	}
	for index, hash := range w.hashes {
		if bytes.Equal(hash, applied) {
			return w.headers[index+1:], true
		}
	}
	return nil, false
}

// unappliedChainHeaders returns, oldest first, the headers of chain blocks
// between applied, the ledger tip, and tip. Their counters are not yet in the
// ledger's recorded state. The walk must end at applied: a ledger tip that is
// not an ancestor of tip (a rollback in progress) leaves the recorded
// counters describing another chain. A ledger trailing by more than
// queuedChildUnappliedBlockLimit blocks is catching up, and the header waits
// for it rather than paying a block read and decode per unapplied block.
// Every queued child repeats this walk, so the last stretch read is kept and
// only the chain blocks added since are read.
func (ls *LedgerState) unappliedChainHeaders(
	ctx context.Context,
	tip ocommon.Point,
	applied ocommon.Point,
) ([]gledger.BlockHeader, error) {
	limit := queuedChildUnappliedBlockLimit
	ls.unappliedHeadersMutex.Lock()
	last := ls.unappliedHeaders
	ls.unappliedHeadersMutex.Unlock()
	var reversed []gledger.BlockHeader
	var reversedHashes [][]byte
	var known []gledger.BlockHeader
	for hash := tip.Hash; !bytes.Equal(hash, applied.Hash); {
		if bytes.Equal(hash, last.tip) {
			if suffix, ok := last.suffixAfter(applied.Hash); ok {
				known = suffix
				break
			}
		}
		if len(reversed) >= limit {
			return nil, fmt.Errorf(
				"%w: ledger trails the chain tip by more than %d blocks",
				errHeaderVerificationDeferred,
				limit,
			)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(hash) == 0 {
			return nil, fmt.Errorf(
				"%w: ledger tip is not on the chain",
				errHeaderVerificationDeferred,
			)
		}
		block, err := ls.chain.BlockByHash(ctx, hash)
		if err != nil {
			return nil, fmt.Errorf(
				"%w: read unapplied chain block: %w",
				errHeaderVerificationDeferred,
				err,
			)
		}
		if block.Slot <= applied.Slot {
			return nil, fmt.Errorf(
				"%w: ledger tip is not on the chain",
				errHeaderVerificationDeferred,
			)
		}
		// The body was checked when the block joined the chain, and only
		// the header is read here.
		decoded, err := block.Decode(
			lcommon.VerifyConfig{SkipBodyHashValidation: true},
		)
		if err != nil {
			return nil, fmt.Errorf(
				"%w: decode unapplied chain block: %w",
				errHeaderVerificationDeferred,
				err,
			)
		}
		reversed = append(reversed, decoded.Header())
		reversedHashes = append(reversedHashes, block.Hash)
		hash = block.PrevHash
	}
	if len(known)+len(reversed) > limit {
		return nil, fmt.Errorf(
			"%w: ledger trails the chain tip by more than %d blocks",
			errHeaderVerificationDeferred,
			limit,
		)
	}
	slices.Reverse(reversed)
	slices.Reverse(reversedHashes)
	headers := slices.Concat(known, reversed)
	knownHashes := last.hashes[len(last.hashes)-len(known):]
	ls.unappliedHeadersMutex.Lock()
	ls.unappliedHeaders = unappliedHeaderWalk{
		tip:     slices.Clone(tip.Hash),
		applied: slices.Clone(applied.Hash),
		hashes:  slices.Concat(knownHashes, reversedHashes),
		headers: headers,
	}
	ls.unappliedHeadersMutex.Unlock()
	// The recorded slice is shared with later walks, so callers get a copy
	// they may append to.
	return slices.Clone(headers), nil
}

// peerForkOpCertPrefix returns the cached candidate path that the counter
// check extends and the generation it runs under. A context that moved since
// the path was built is a transient condition, retried against the new
// context; a replaced path is not.
func (ls *LedgerState) peerForkOpCertPrefix(
	key string,
	ancestor ocommon.Point,
) (peerForkPathPrefix, uint64, error) {
	generation, contextGeneration := ls.currentHeaderVerificationContext()
	ls.forkHeaderNonceCacheMutex.Lock()
	prefix, ok := ls.forkHeaderPathCache[key]
	ls.forkHeaderNonceCacheMutex.Unlock()
	if !ok ||
		prefix.ancestor.Slot != ancestor.Slot ||
		!bytes.Equal(prefix.ancestor.Hash, ancestor.Hash) {
		return peerForkPathPrefix{}, 0, fmt.Errorf(
			"%w: candidate opcert path changed during header verification",
			errHeaderVerificationDeferred,
		)
	}
	// A tip-only publication advances generation without changing the
	// consensus context; headerVerdictInContext is the freshness check.
	if !headerVerdictInContext(
		prefix.generation,
		contextGeneration,
		generation,
	) {
		return peerForkPathPrefix{}, 0, fmt.Errorf(
			"%w: candidate opcert state changed during header verification",
			errHeaderVerificationContextChanged,
		)
	}
	return prefix, generation, nil
}

// commitPeerForkOpCertCounters records counters checked through target on
// the cached path. The counters are read at the fork ancestor, so a
// publication that only moves the applied tip leaves them valid while the
// consensus context is unchanged and the ancestor is still on the local
// chain; a validation transition, a changed context, or a lost ancestor
// discards them and the header is checked again rather than accepted. Applied
// blocks publish a tip every few milliseconds during catch-up, so requiring
// the generation to be unchanged would make a long check never commit.
func (ls *LedgerState) commitPeerForkOpCertCounters(
	ctx context.Context,
	key string,
	prefix peerForkPathPrefix,
	ancestor ocommon.Point,
	target gledger.BlockHeader,
	generation uint64,
	counters map[lcommon.PoolKeyHash]opCertCounterSnapshot,
) error {
	current, contextGeneration := ls.currentHeaderVerificationContext()
	valid := headerVerdictInContext(generation, contextGeneration, current)
	if valid && current != generation &&
		!ls.peerForkAncestorOnChain(ctx, ancestor) {
		// A cancelled membership read reports the ancestor absent.
		if err := ctx.Err(); err != nil {
			return err
		}
		valid = false
	}
	if !valid {
		return fmt.Errorf(
			"%w: candidate opcert state changed before commit",
			errHeaderVerificationContextChanged,
		)
	}
	ls.forkHeaderNonceCacheMutex.Lock()
	defer ls.forkHeaderNonceCacheMutex.Unlock()
	cached, ok := ls.forkHeaderPathCache[key]
	if !ok || cached.generation != prefix.generation ||
		cached.ancestor.Slot != ancestor.Slot ||
		!bytes.Equal(cached.ancestor.Hash, ancestor.Hash) ||
		len(cached.headers) == 0 ||
		!bytes.Equal(
			cached.headers[len(cached.headers)-1].Hash().Bytes(),
			target.Hash().Bytes(),
		) {
		return fmt.Errorf(
			"%w: candidate opcert path changed before commit",
			errHeaderVerificationDeferred,
		)
	}
	if bytes.Equal(cached.opCertLastHash, target.Hash().Bytes()) {
		return nil
	}
	if !bytes.Equal(cached.opCertLastHash, prefix.opCertLastHash) {
		return fmt.Errorf(
			"%w: candidate opcert prefix changed before commit",
			errHeaderVerificationDeferred,
		)
	}
	cached.opCertLastHash = append([]byte(nil), target.Hash().Bytes()...)
	cached.opCertCounters = counters
	ls.forkHeaderPathCache[key] = cached
	return nil
}

func (ls *LedgerState) peerForkAncestorOpCertCounter(
	ctx context.Context,
	poolKeyHash lcommon.PoolKeyHash,
	ancestorSlot uint64,
) (opCertCounterSnapshot, error) {
	txn := ls.ledgerDB().Begin(ctx, false)
	defer txn.Release()

	mithrilSlot := ls.mithrilLedgerSlotSnapshot()
	if mithrilSlot > 0 {
		if ancestorSlot < mithrilSlot {
			return opCertCounterSnapshot{}, fmt.Errorf(
				"candidate ancestor slot %d is before Mithril boundary %d",
				ancestorSlot,
				mithrilSlot,
			)
		}
	}

	sequence, found, err := ls.ledgerDB().LatestPoolOpCertSequenceAtOrBefore(
		ctx,
		poolKeyHash,
		ancestorSlot,
		txn,
	)
	if err != nil {
		return opCertCounterSnapshot{}, err
	}
	return opCertCounterSnapshot{sequence: sequence, found: found}, nil
}

func clonePeerOpCertCounters(
	counters map[lcommon.PoolKeyHash]opCertCounterSnapshot,
) map[lcommon.PoolKeyHash]opCertCounterSnapshot {
	if len(counters) == 0 {
		return make(map[lcommon.PoolKeyHash]opCertCounterSnapshot)
	}
	clone := make(map[lcommon.PoolKeyHash]opCertCounterSnapshot, len(counters))
	maps.Copy(clone, counters)
	return clone
}
