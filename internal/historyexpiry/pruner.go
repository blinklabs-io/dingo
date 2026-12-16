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

package historyexpiry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/promutil"
	"github.com/prometheus/client_golang/prometheus"
)

// LedgerWindow exposes the ledger-derived slot horizon used to decide when
// immutable block history can be expired locally.
type LedgerWindow interface {
	CurrentSlot() (uint64, error)
	StabilityWindow() uint64
}

type PrunerConfig struct {
	LedgerState LedgerWindow
	DB          *database.Database
	Logger      *slog.Logger
	Frequency   time.Duration
	// Registerer, when set, receives the pruner's metrics.
	Registerer prometheus.Registerer
	// Ceiling, when set, bounds the highest slot a round may expire, for a
	// reader such as the IndexerDB writer that has yet to read older block
	// bodies. ok false means no block may be expired yet.
	Ceiling func(ctx context.Context) (slot uint64, ok bool, err error)
	// Held, when set, reports whether the block still holds a payload in use,
	// such as a datum or script a live output names. A held block is skipped
	// and recorded, and checked again at the start of every later round, once
	// what used it is gone. The scan cursor moves past it.
	Held func(ctx context.Context, slot uint64, hash []byte) (bool, error)
	// BeforeExpire, when set, runs before each block expires, for a store
	// such as the IndexerDB whose rows name the block. An error leaves the
	// block unexpired.
	BeforeExpire func(ctx context.Context, slot uint64, hash []byte) error
	// ExpireGuard, when set, acquires coordination that must span both
	// BeforeExpire and the block deletion. The returned release is called on
	// every exit after a successful acquisition.
	ExpireGuard func(
		ctx context.Context,
		slot uint64,
		hash []byte,
	) (release func(), err error)
}

// metrics are the pruner's series. They are registered only for a pruner, so
// their presence on a node means history expiry is enabled.
type metrics struct {
	cursor  prometheus.Gauge
	expired prometheus.Counter
	held    prometheus.Gauge
}

// newMetrics registers the pruner's series on reg. A registration failure
// other than a collector already on reg is logged, and the pruner runs with
// unregistered series.
func newMetrics(reg prometheus.Registerer, logger *slog.Logger) *metrics {
	if reg == nil {
		return &metrics{
			cursor:  prometheus.NewGauge(prometheus.GaugeOpts{}),
			expired: prometheus.NewCounter(prometheus.CounterOpts{}),
			held:    prometheus.NewGauge(prometheus.GaugeOpts{}),
		}
	}
	r := promutil.NewRegistration(reg)
	m := &metrics{
		cursor: promutil.Register(r, prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "dingo_history_expiry_cursor_slot",
			Help: "Slot the history expiry scan has passed: every earlier " +
				"block has been expired or recorded as held.",
		})),
		expired: promutil.Register(
			r,
			prometheus.NewCounter(prometheus.CounterOpts{
				Name: "dingo_history_expiry_blocks_expired_total",
				Help: "Blocks whose bodies history expiry has expired since " +
					"the node started.",
			}),
		),
		held: promutil.Register(r, prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "dingo_history_expiry_held_blocks",
			Help: "Blocks history expiry is holding back because a " +
				"payload still in use names them.",
		})),
	}
	if err := r.Err(); err != nil {
		r.Rollback()
		logger.Error("history expiry: failed to register metrics", "error", err)
		return newMetrics(nil, logger)
	}
	return m
}

// maxBlocksPerRound bounds the blocks one round expires. Each expiry holds
// ExpireGuard exclusively, and a storage feature pass takes the same guard
// shared for every block it scans, so while a round runs back to back such a
// pass moves one block per expired block. Bounding the round, and pausing
// after it while a backlog remains, lets a pass that a rollback moved back by
// the security parameter rescan at full speed in the pause instead of at the
// pruner's pace until the whole backlog is gone.
const maxBlocksPerRound = 64

// backlogRoundDelay is the pause after a round that stopped at the bound with
// more due. A rewound pass needs well under a second of it; the rest of the
// time the backlog keeps draining.
const backlogRoundDelay = 10 * time.Second

type Pruner struct {
	config      PrunerConfig
	logger      *slog.Logger
	ledgerState LedgerWindow
	db          *database.Database
	metrics     *metrics

	roundLimit   int
	backlogDelay time.Duration

	wg     sync.WaitGroup
	cancel context.CancelFunc
}

var errExpiryAboveCeiling = errors.New(
	"history expiry: block is above the current ceiling",
)

func NewPruner(cfg PrunerConfig) *Pruner {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Pruner{
		config:      cfg,
		logger:      cfg.Logger,
		ledgerState: cfg.LedgerState,
		db:          cfg.DB,
		metrics:     newMetrics(cfg.Registerer, cfg.Logger),

		roundLimit:   maxBlocksPerRound,
		backlogDelay: backlogRoundDelay,
	}
}

func (p *Pruner) pruneBlock(
	ctx context.Context,
	next *database.BlobBlockResult,
) error {
	if p.config.ExpireGuard != nil {
		release, err := p.config.ExpireGuard(ctx, next.Slot, next.Hash)
		if err != nil {
			return fmt.Errorf("history expiry: %w", err)
		}
		if release != nil {
			defer release()
		}
	}
	if p.config.Ceiling != nil {
		ceiling, ok, err := p.config.Ceiling(ctx)
		if err != nil {
			return fmt.Errorf("history expiry: read current ceiling: %w", err)
		}
		if !ok || next.Slot > ceiling {
			return errExpiryAboveCeiling
		}
	}
	if p.config.BeforeExpire != nil {
		if err := p.config.BeforeExpire(ctx, next.Slot, next.Hash); err != nil {
			return fmt.Errorf("history expiry: %w", err)
		}
	}
	_, expired, err := p.db.PruneBlock(ctx, next.Slot, next.Hash)
	if err != nil {
		return fmt.Errorf("history expiry: %w", err)
	}
	// A block whose local body had already expired is not counted again.
	if expired {
		p.metrics.expired.Inc()
	}
	return nil
}

// loadCursor returns the persisted resume slot, or 0 when none is usable.
func (p *Pruner) loadCursor() uint64 {
	raw, err := p.db.GetChainState(database.HistoryExpiryCursorKey, nil)
	if err != nil {
		p.logger.Error("history expiry: failed to read cursor", "error", err)
		return 0
	}
	if raw == "" {
		return 0
	}
	cursor, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		p.logger.Error(
			"history expiry: ignoring malformed cursor",
			"value", raw,
			"error", err,
		)
		return 0
	}
	return cursor
}

func (p *Pruner) saveCursor(cursor uint64) {
	if err := p.db.SetChainState(
		database.HistoryExpiryCursorKey,
		strconv.FormatUint(cursor, 10),
		nil,
	); err != nil {
		p.logger.Error("history expiry: failed to save cursor", "error", err)
		return
	}
	p.metrics.cursor.Set(float64(cursor))
}

// refreshRetainedBound recomputes the start of retained history that
// expired-history errors name, so request paths read it without scanning.
func (p *Pruner) refreshRetainedBound(ctx context.Context) {
	if err := p.db.RefreshOldestRetainedSlot(ctx); err != nil &&
		ctx.Err() == nil {
		p.logger.Error(
			"history expiry: failed to refresh oldest retained slot",
			"error", err,
		)
	}
}

// loadHeld returns the blocks held by earlier rounds. A failure to read them
// ends the round: scanning on would move the cursor past blocks whose hold is
// then lost.
func (p *Pruner) loadHeld() ([]database.HeldBlock, bool) {
	held, err := p.db.HistoryExpiryHeld()
	if err != nil {
		p.logger.Error(
			"history expiry: failed to read held blocks",
			"error",
			err,
		)
		return nil, false
	}
	return held, true
}

// recheckHeld expires each held block whose payloads are no longer in use and
// returns the blocks that stay held. A block that is already expired, or that
// a rollback removed, needs no further expiry. Each expiry spends one unit of
// budget. When a block is due with none left, it and the blocks after it stay
// held for the next round and capped is true. It returns ok false when the
// round must end.
func (p *Pruner) recheckHeld(
	ctx context.Context,
	held []database.HeldBlock,
	budget *int,
) (kept []database.HeldBlock, ok bool, capped bool) {
	for i, block := range held {
		if ctx.Err() != nil {
			return append(kept, held[i:]...), false, false
		}
		inUse, err := p.config.Held(ctx, block.Slot, block.Hash)
		if err != nil {
			if ctx.Err() == nil {
				p.logger.Error(
					"history expiry: failed to check block payloads",
					"error", err,
				)
			}
			return append(kept, held[i:]...), false, false
		}
		if inUse {
			kept = append(kept, block)
			continue
		}
		if *budget == 0 {
			return append(kept, held[i:]...), false, true
		}
		*budget--
		err = p.pruneBlock(ctx, &database.BlobBlockResult{
			Slot: block.Slot, Hash: block.Hash,
		})
		if errors.Is(err, errExpiryAboveCeiling) {
			return append(kept, held[i:]...), false, false
		}
		if err == nil ||
			errors.Is(err, types.ErrHistoryExpired) ||
			errors.Is(err, models.ErrBlockNotFound) ||
			errors.Is(err, types.ErrBlobKeyNotFound) {
			continue
		}
		if ctx.Err() == nil {
			p.logger.Error(
				"history expiry: failed to expire block",
				"error", err,
			)
		}
		return append(kept, held[i:]...), false, false
	}
	return kept, true, false
}

// saveHeld records the held blocks and reports whether it did.
func (p *Pruner) saveHeld(held []database.HeldBlock) bool {
	if err := p.db.SetHistoryExpiryHeld(held); err != nil {
		p.logger.Error("history expiry: failed to save held blocks", "error", err)
		return false
	}
	return true
}

// prune runs one round, expiring at most roundLimit blocks. It reports whether
// the round stopped at that bound with another block due.
func (p *Pruner) prune(ctx context.Context) (more bool) {
	currentSlot, err := p.ledgerState.CurrentSlot()
	if err != nil {
		p.logger.Error(
			"history expiry: failed to get current slot",
			"error",
			err,
		)
		return false
	}

	stabilityWindow := p.ledgerState.StabilityWindow()
	if currentSlot <= stabilityWindow {
		p.logger.Debug(
			"history expiry: skipped because current slot is not high enough")
		return false
	}
	end := currentSlot - stabilityWindow - 1
	if p.config.Ceiling != nil {
		ceiling, ok, err := p.config.Ceiling(ctx)
		if err != nil {
			if ctx.Err() == nil {
				p.logger.Error(
					"history expiry: failed to read the expiry ceiling",
					"error", err,
				)
			}
			return false
		}
		if !ok {
			p.logger.Debug(
				"history expiry: skipped because no block may be expired yet")
			return false
		}
		end = min(end, ceiling)
	}
	// cursor is the slot every block before has been expired through or
	// recorded as held. It stops advancing at the first block whose expiry
	// fails so that block stays inside the next round's range. The scan
	// restarts at the cursor slot itself because only some of the blocks
	// sharing it may be expired.
	start := p.loadCursor()
	cursor := start
	// held is every block a payload in use keeps. The cursor moves past a held
	// block, so a block that stays held costs a check each round and not a
	// re-scan of the chain after it.
	var held []database.HeldBlock
	if p.config.Held != nil {
		var ok bool
		held, ok = p.loadHeld()
		if !ok {
			return false
		}
	}
	heldBefore := len(held)
	heldChanged := false
	defer func() {
		p.metrics.held.Set(float64(len(held)))
		// The held blocks are saved before the cursor passes them, so a failed
		// save leaves the cursor behind and the blocks inside the next scan.
		if (heldChanged || len(held) != heldBefore) && !p.saveHeld(held) {
			return
		}
		if cursor > start {
			p.saveCursor(cursor)
		}
	}()
	budget := p.roundLimit
	if len(held) > 0 {
		kept, ok, capped := p.recheckHeld(ctx, held, &budget)
		heldChanged = len(kept) != len(held)
		held = kept
		if !ok {
			return capped
		}
	}
	type blockKey struct {
		hash string
		slot uint64
	}
	heldKeys := make(map[blockKey]struct{}, len(held))
	for _, block := range held {
		heldKeys[blockKey{string(block.Hash), block.Slot}] = struct{}{}
	}
	iter := p.db.BlocksInRangeContext(ctx, start, end)
	defer iter.Close()

	for {
		select {
		case <-ctx.Done():
			return false
		default:
			next, err := iter.NextRaw()
			if err != nil {
				if ctx.Err() != nil {
					return false
				}
				if errors.Is(err, types.ErrHistoryExpired) {
					cursor, _ = iter.Progress()
					continue
				}
				p.logger.Error(
					"history expiry: failed to expire block",
					"error",
					err,
				)
				return false
			}
			if next == nil {
				p.logger.Debug("history expiry: completed round")
				return false
			}

			if p.config.Held != nil {
				if _, ok := heldKeys[blockKey{string(next.Hash), next.Slot}]; ok {
					// Rechecked above, and kept: the cursor passes it.
					cursor = next.Slot
					continue
				}
				inUse, err := p.config.Held(ctx, next.Slot, next.Hash)
				if err != nil {
					if ctx.Err() != nil {
						return false
					}
					p.logger.Error(
						"history expiry: failed to check block payloads",
						"error", err,
					)
					return false
				}
				if inUse {
					held = append(held, database.HeldBlock{
						Slot: next.Slot, Hash: bytes.Clone(next.Hash),
					})
					heldKeys[blockKey{string(next.Hash), next.Slot}] = struct{}{}
					cursor = next.Slot
					continue
				}
			}
			if budget == 0 {
				return true
			}
			budget--
			if err := p.pruneBlock(ctx, next); err != nil {
				if errors.Is(err, errExpiryAboveCeiling) {
					return false
				}
				if ctx.Err() != nil {
					return false
				}
				p.logger.Error(
					"history expiry: failed to expire block",
					"error",
					err,
				)
				return false
			}
			cursor = next.Slot
		}
	}
}

func (p *Pruner) run(ctx context.Context) {
	ticker := time.NewTicker(p.config.Frequency)
	defer ticker.Stop()
	p.refreshRetainedBound(ctx)
	// backlog fires the round that follows one stopped at its bound. Any
	// other round, including one an error ended, waits for the ticker.
	var backlog <-chan time.Time
	for {
		select {
		case <-ticker.C:
		case <-backlog:
		case <-ctx.Done():
			return
		}
		backlog = nil
		if delay := p.round(ctx); delay > 0 {
			backlog = time.After(delay)
		}
	}
}

// round runs one prune round. When the round stopped at its bound it returns
// the backlog pause, never longer than the frequency; otherwise it returns 0
// and the next round waits for the ticker.
func (p *Pruner) round(ctx context.Context) time.Duration {
	more := p.prune(ctx)
	p.refreshRetainedBound(ctx)
	if more {
		return min(p.backlogDelay, p.config.Frequency)
	}
	return 0
}

func (p *Pruner) Start(ctx context.Context) error {
	if p.config.Frequency <= 0 {
		return fmt.Errorf(
			"history expiry: invalid frequency %d (must be > 0)",
			p.config.Frequency,
		)
	}
	if p.ledgerState == nil {
		return errors.New("history expiry: ledger state must not be nil")
	}
	if p.db == nil {
		return errors.New("history expiry: database must not be nil")
	}

	ctx, p.cancel = context.WithCancel(ctx) //nolint:gosec

	p.metrics.cursor.Set(float64(p.loadCursor()))
	if held, ok := p.loadHeld(); ok {
		p.metrics.held.Set(float64(len(held)))
	}
	p.wg.Go(func() {
		p.run(ctx)
	})
	return nil
}

func (p *Pruner) Stop(ctx context.Context) error {
	if p.cancel != nil {
		p.cancel()
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.wg.Wait()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf(
			"history expiry: failed to stop before context cancellation: %w",
			ctx.Err(),
		)
	}
}
