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

package nodeadapter

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// defaultOgmiosLedgerStateLifetime bounds how long one acquired ledger state
// pins a database snapshot when the node does not configure a lifetime. It is
// the node-to-client default.
const defaultOgmiosLedgerStateLifetime = 5 * time.Minute

// ogmiosQueryView is the part of a ledger query view the Ogmios adapter uses.
type ogmiosQueryView interface {
	Query(ctx context.Context, query any, protocolVersion uint16) (any, error)
	Close()
}

// ogmiosLedgerBackend opens ledger query views.
type ogmiosLedgerBackend interface {
	AcquireQueryView(
		context.Context,
		ledger.QueryPoint,
	) (ogmiosQueryView, error)
	// PinAcquiredPoint keeps pruning off slot until the returned function
	// runs.
	PinAcquiredPoint(slot uint64) func()
}

// ogmiosLedgerViews opens views on the node's ledger state.
type ogmiosLedgerViews struct {
	state *ledger.LedgerState
}

func (v ogmiosLedgerViews) AcquireQueryView(
	ctx context.Context,
	at ledger.QueryPoint,
) (ogmiosQueryView, error) {
	view, err := v.state.AcquireQueryView(ctx, at)
	if err != nil {
		return nil, err
	}
	return view, nil
}

func (v ogmiosLedgerViews) PinAcquiredPoint(slot uint64) func() {
	return v.state.PinAcquiredPoint(slot)
}

// ogmiosLedgerStates adapts the ledger to the Ogmios ledger state source.
type ogmiosLedgerStates struct {
	backend ogmiosLedgerBackend
	// lifetime is how long a view stays open before it is closed and
	// reopened at the same point by the next query; zero uses the default.
	lifetime time.Duration
}

// ogmiosTipAcquireAttempts bounds how often Acquire follows a tip that a
// rollback takes before it is pinned.
const ogmiosTipAcquireAttempts = 5

func (s ogmiosLedgerStates) Acquire(
	ctx context.Context,
	point *ogmios.ChainPoint,
) (ogmios.LedgerState, error) {
	state, err := s.acquire(ctx, point)
	if point != nil {
		return state, err
	}
	// The caller named no point, so the new tip answers when a rollback takes
	// the one the state froze before it is pinned.
	for range ogmiosTipAcquireAttempts - 1 {
		if !errors.Is(err, ogmios.ErrLedgerPointNotOnChain) {
			break
		}
		state, err = s.acquire(ctx, nil)
	}
	return state, err
}

func (s ogmiosLedgerStates) acquire(
	ctx context.Context,
	point *ogmios.ChainPoint,
) (ogmios.LedgerState, error) {
	var at ledger.QueryPoint
	var releasePin func()
	if point != nil {
		if point.Origin {
			return nil, fmt.Errorf(
				"%w: the chain's origin cannot be queried",
				ogmios.ErrLedgerStateTooOld,
			)
		}
		hash, err := hex.DecodeString(point.ID)
		if err != nil {
			return nil, fmt.Errorf("decode point id: %w", err)
		}
		at = ledger.QueryPoint{Slot: point.Slot, Hash: hash}
		// Pinned before the view verifies the point, so pruning that is
		// already past it makes the verification fail rather than the view.
		releasePin = s.backend.PinAcquiredPoint(point.Slot)
	}
	view, err := s.backend.AcquireQueryView(ctx, at)
	if err != nil {
		if releasePin != nil {
			releasePin()
		}
		return nil, mapAcquireError(point != nil, err)
	}
	state := &ogmiosLedgerState{
		backend:    s.backend,
		view:       view,
		at:         at,
		releasePin: releasePin,
		lifetime:   s.lifetime,
	}
	if state.lifetime <= 0 {
		state.lifetime = defaultOgmiosLedgerStateLifetime
	}
	if point == nil {
		// A state acquired at the tip answers for the tip it froze, so a
		// reopened view answers the same. The tip is pinned like any
		// acquired point, or pruning could take it before the lifetime ends.
		tip, err := state.tipPoint(ctx)
		if err != nil {
			view.Close()
			return nil, fmt.Errorf("read the tip a state froze: %w", err)
		}
		state.at = tip
		if len(tip.Hash) > 0 {
			// The first view skipped the retention checks a specific point
			// gets, and pruning may have announced a floor past the tip
			// before the pin landed. Opening the frozen point again, pinned,
			// applies them, and that view is the one the state keeps.
			releasePin := s.backend.PinAcquiredPoint(tip.Slot)
			pinned, err := s.backend.AcquireQueryView(ctx, tip)
			if err != nil {
				releasePin()
				view.Close()
				return nil, mapAcquireError(true, err)
			}
			view.Close()
			state.view = pinned
			state.releasePin = releasePin
		}
	}
	state.mu.Lock()
	state.startTimer()
	state.mu.Unlock()
	return state, nil
}

// acquireRefusal is the Ogmios form of an acquisition the ledger refused for
// the point alone, or nil for any other failure.
func acquireRefusal(err error) error {
	switch {
	case errors.Is(err, ledger.ErrPointNotOnChain):
		return fmt.Errorf("%w: %w", ogmios.ErrLedgerPointNotOnChain, err)
	case errors.Is(err, ledger.ErrHistoricalStateUnavailable):
		return fmt.Errorf("%w: %w", ogmios.ErrLedgerStateTooOld, err)
	}
	return nil
}

// mapAcquireError turns the ledger's acquisition failures into the ones the
// Ogmios API answers with. Only a specific point can be refused.
func mapAcquireError(specific bool, err error) error {
	if specific {
		if refusal := acquireRefusal(err); refusal != nil {
			return refusal
		}
	}
	return err
}

// ogmiosLedgerState is one acquired ledger state: a database snapshot pinned
// at one chain point.
type ogmiosLedgerState struct {
	backend    ogmiosLedgerBackend
	at         ledger.QueryPoint
	releasePin func()
	lifetime   time.Duration

	mu    sync.Mutex
	view  ogmiosQueryView
	timer *time.Timer
	// generation counts the views the state has held, so a lifetime timer
	// that fires after its view was replaced does not close the new one.
	generation uint64
	closed     bool
	// lapsed is set when the lifetime closed view, so the next query opens
	// another at the same point.
	lapsed bool
	// eraSummaries is the first era history the state answered. A reopened
	// view forecasts afresh, so later answers reuse it to stay the same for
	// the whole acquisition.
	eraSummaries []ogmios.EraSummary
}

// tipPoint reads the chain point a view at the tip froze. The origin, for a
// chain with no block, is the unpinned point.
func (s *ogmiosLedgerState) tipPoint(
	ctx context.Context,
) (ledger.QueryPoint, error) {
	return viewTipPoint(ctx, s.view)
}

// viewTipPoint reads the chain point view answers for as the tip.
func viewTipPoint(
	ctx context.Context,
	view ogmiosQueryView,
) (ledger.QueryPoint, error) {
	result, err := view.Query(ctx, &olocalstatequery.ChainPointQuery{}, 0)
	if err != nil {
		return ledger.QueryPoint{}, err
	}
	tip, ok := result.(ocommon.Point)
	if !ok {
		return ledger.QueryPoint{}, fmt.Errorf(
			"chain point query answered %T", result,
		)
	}
	if len(tip.Hash) == 0 {
		return ledger.QueryPoint{}, nil
	}
	return ledger.QueryPoint{Slot: tip.Slot, Hash: tip.Hash}, nil
}

// startTimer arms the lifetime of the current view. The caller holds mu.
func (s *ogmiosLedgerState) startTimer() {
	if s.timer != nil {
		s.timer.Stop()
	}
	s.generation++
	generation := s.generation
	s.timer = time.AfterFunc(s.lifetime, func() { s.expire(generation) })
}

// expire closes the view when its lifetime ends. It keeps the pin, which
// holds the point until Close, so the view can be opened again.
func (s *ogmiosLedgerState) expire(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.lapsed || generation != s.generation {
		return
	}
	s.view.Close()
	s.lapsed = true
}

func (s *ogmiosLedgerState) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
	}
	if !s.lapsed {
		s.view.Close()
	}
	if s.releasePin != nil {
		s.releasePin()
	}
}

// query answers from the view, reopening it first when its lifetime ended.
func (s *ogmiosLedgerState) query(
	ctx context.Context,
	query any,
) (any, error) {
	for {
		view, err := s.openView(ctx)
		if err != nil {
			return nil, err
		}
		result, err := view.Query(ctx, query, 0)
		// The lifetime can end between taking the view and asking it, and a
		// concurrent query may already have replaced it. Either way the
		// acquisition is still open, so the next pass asks its current view.
		// Each pass needs another lifetime to end, so this cannot spin.
		if errors.Is(err, ledger.ErrQueryViewClosed) && s.retiredView(view) {
			continue
		}
		return result, err
	}
}

// openView returns the view to ask, opening it again at the state's point if
// its lifetime closed it.
func (s *ogmiosLedgerState) openView(
	ctx context.Context,
) (ogmiosQueryView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ledger.ErrQueryViewClosed
	}
	if s.lapsed {
		view, err := s.backend.AcquireQueryView(ctx, s.at)
		if err != nil {
			if refusal := acquireRefusal(err); refusal != nil {
				return nil, fmt.Errorf(
					"%w: %w", ogmios.ErrLedgerStateExpired, refusal,
				)
			}
			return nil, err
		}
		// A state frozen at the origin has no point to reopen at, so a view
		// that now answers for a later tip would answer for the wrong state.
		if len(s.at.Hash) == 0 {
			tip, err := viewTipPoint(ctx, view)
			if err == nil && len(tip.Hash) > 0 {
				err = fmt.Errorf(
					"%w: the chain has moved past the origin this state froze",
					ogmios.ErrLedgerStateExpired,
				)
			}
			if err != nil {
				view.Close()
				return nil, err
			}
		}
		s.view = view
		s.lapsed = false
		s.startTimer()
	}
	return s.view, nil
}

// retiredView reports whether the open state has let view go, by its lifetime
// or by replacing it, which is what a query that found it closed needs to know.
func (s *ogmiosLedgerState) retiredView(view ogmiosQueryView) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && (s.lapsed || s.view != view)
}

func (s *ogmiosLedgerState) Point(
	ctx context.Context,
) (ogmios.ChainPoint, error) {
	result, err := s.query(ctx, &olocalstatequery.ChainPointQuery{})
	if err != nil {
		return ogmios.ChainPoint{}, err
	}
	point, ok := result.(ocommon.Point)
	if !ok {
		return ogmios.ChainPoint{}, fmt.Errorf(
			"chain point query answered %T", result,
		)
	}
	return ogmiosPoint(point), nil
}

func (s *ogmiosLedgerState) BlockHeight(
	ctx context.Context,
) (uint64, bool, error) {
	result, err := s.query(ctx, &olocalstatequery.ChainBlockNoQuery{})
	if err != nil {
		return 0, false, err
	}
	return ogmiosBlockHeight(result)
}

// ogmiosBlockHeight reads a chain block number reply, the ledger's
// WithOrigin BlockNo: [0] at the origin, [1, blockNo] after it.
func ogmiosBlockHeight(result any) (uint64, bool, error) {
	reply, ok := result.([]any)
	if !ok || len(reply) == 0 {
		return 0, false, fmt.Errorf("block height query answered %T", result)
	}
	switch tag := reply[0].(type) {
	case int:
		if tag == 0 && len(reply) == 1 {
			return 0, false, nil
		}
		if tag == 1 && len(reply) == 2 {
			if height, ok := reply[1].(uint64); ok {
				return height, true, nil
			}
		}
	}
	return 0, false, fmt.Errorf("block height query answered %v", reply)
}

func (s *ogmiosLedgerState) StartTime(ctx context.Context) (time.Time, error) {
	result, err := s.query(ctx, &olocalstatequery.SystemStartQuery{})
	if err != nil {
		return time.Time{}, err
	}
	start, ok := result.(olocalstatequery.SystemStartResult)
	if !ok {
		return time.Time{}, fmt.Errorf(
			"system start query answered %T", result,
		)
	}
	return ogmiosSystemStart(start)
}

// ogmiosSystemStart reads the ledger's system start: a year, a day of that
// year counted from 1, and the picoseconds into that day.
func ogmiosSystemStart(
	start olocalstatequery.SystemStartResult,
) (time.Time, error) {
	if !start.Year.IsInt64() || !start.Picoseconds.IsInt64() ||
		start.Day < 1 {
		return time.Time{}, fmt.Errorf("system start %v is out of range", start)
	}
	picos := start.Picoseconds.Int64()
	day := time.Date(
		int(start.Year.Int64()), time.January, 1, 0, 0, 0, 0, time.UTC,
	).AddDate(0, 0, int(start.Day-1))
	return day.Add(time.Duration(picos / 1000)), nil
}

// currentEra is the era of the state's ledger.
func (s *ogmiosLedgerState) currentEra(ctx context.Context) (uint, error) {
	result, err := s.query(ctx, &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.HardForkQuery{
			Query: &olocalstatequery.HardForkCurrentEraQuery{},
		},
	})
	if err != nil {
		return 0, err
	}
	era, ok := result.(uint)
	if !ok {
		return 0, fmt.Errorf("current era query answered %T", result)
	}
	return era, nil
}

func (s *ogmiosLedgerState) Epoch(ctx context.Context) (uint64, error) {
	era, err := s.currentEra(ctx)
	if err != nil {
		return 0, err
	}
	if era == eras.ByronEraDesc.Id {
		return 0, ogmios.ErrLedgerUnavailableInEra
	}
	result, err := s.query(ctx, &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.ShelleyQuery{
			Era:   era,
			Query: &olocalstatequery.ShelleyEpochNoQuery{},
		},
	})
	if err != nil {
		return 0, err
	}
	reply, ok := result.([]any)
	if !ok || len(reply) != 1 {
		return 0, fmt.Errorf("epoch query answered %T", result)
	}
	epoch, ok := reply[0].(uint64)
	if !ok {
		return 0, fmt.Errorf("epoch query answered %T", reply[0])
	}
	return epoch, nil
}

func (s *ogmiosLedgerState) EraStart(
	ctx context.Context,
) (ogmios.EraBound, error) {
	era, err := s.currentEra(ctx)
	if err != nil {
		return ogmios.EraBound{}, err
	}
	summaries, err := s.EraSummaries(ctx)
	if err != nil {
		return ogmios.EraBound{}, err
	}
	// The history is positional: the n-th summary is era n.
	if uint(len(summaries)) <= era {
		return ogmios.EraBound{}, fmt.Errorf(
			"era history has %d eras, none for era %d", len(summaries), era,
		)
	}
	return summaries[era].Start, nil
}

func (s *ogmiosLedgerState) EraSummaries(
	ctx context.Context,
) ([]ogmios.EraSummary, error) {
	s.mu.Lock()
	cached := s.eraSummaries
	s.mu.Unlock()
	if cached != nil {
		// The cache answers only for a state that could still answer: a
		// closed one is refused, and a lapsed one reopens or expires first.
		if _, err := s.openView(ctx); err != nil {
			return nil, err
		}
		return slices.Clone(cached), nil
	}
	result, err := s.query(ctx, &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.HardForkQuery{
			Query: &olocalstatequery.HardForkEraHistoryQuery{},
		},
	})
	if err != nil {
		return nil, err
	}
	summaries, err := ogmiosEraSummaries(result)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.eraSummaries == nil {
		s.eraSummaries = summaries
	}
	cached = s.eraSummaries
	s.mu.Unlock()
	return slices.Clone(cached), nil
}

// ogmiosEraSummaries reads the era history the ledger answers a
// node-to-client query with.
func ogmiosEraSummaries(history any) ([]ogmios.EraSummary, error) {
	data, err := cbor.Encode(history)
	if err != nil {
		return nil, fmt.Errorf("encode era history: %w", err)
	}
	var eraHistory []olocalstatequery.EraHistoryResult
	if _, err := cbor.Decode(data, &eraHistory); err != nil {
		return nil, fmt.Errorf("decode era history: %w", err)
	}
	summaries := make([]ogmios.EraSummary, len(eraHistory))
	for i, era := range eraHistory {
		start, err := ogmiosEraBound(
			era.Begin.Timespan, era.Begin.SlotNo, era.Begin.EpochNo,
		)
		if err != nil {
			return nil, fmt.Errorf("era %d start: %w", i, err)
		}
		summary := ogmios.EraSummary{Start: start}
		if !era.End.Unbounded {
			end, err := ogmiosEraBound(
				era.End.Timespan, era.End.SlotNo, era.End.EpochNo,
			)
			if err != nil {
				return nil, fmt.Errorf("era %d end: %w", i, err)
			}
			summary.End = &end
		}
		if era.Params.EpochLength < 0 || era.Params.SlotLength < 0 {
			return nil, fmt.Errorf("era %d has negative parameters", i)
		}
		summary.Parameters = ogmios.EraParameters{
			EpochLength:            uint64(era.Params.EpochLength),
			SlotLengthMilliseconds: uint64(era.Params.SlotLength),
			SafeZone:               era.Params.SafeZone.SafeFromTip,
		}
		summaries[i] = summary
	}
	return summaries, nil
}

func ogmiosEraBound(
	timespan any,
	slot, epoch int,
) (ogmios.EraBound, error) {
	picoseconds, err := picosecondsOf(timespan)
	if err != nil {
		return ogmios.EraBound{}, err
	}
	if slot < 0 || epoch < 0 {
		return ogmios.EraBound{}, errors.New("bound is negative")
	}
	return ogmios.EraBound{
		Picoseconds: picoseconds,
		Slot:        uint64(slot),
		Epoch:       uint64(epoch),
	}, nil
}

func picosecondsOf(value any) (*big.Int, error) {
	switch v := value.(type) {
	case uint64:
		return new(big.Int).SetUint64(v), nil
	case int64:
		return big.NewInt(v), nil
	case int:
		return big.NewInt(int64(v)), nil
	case uint:
		return new(big.Int).SetUint64(uint64(v)), nil
	case big.Int:
		return new(big.Int).Set(&v), nil
	case *big.Int:
		return new(big.Int).Set(v), nil
	}
	return nil, fmt.Errorf("bound time is a %T", value)
}
