//go:build linux && devnet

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

package devnet

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

type pinnedLedgerContext struct {
	Epoch uint64
	Era   uint64
}

func queryPinnedLedgerContext(
	conn *ouroboros.Connection,
	point *pcommon.Point,
) (pinnedLedgerContext, error) {
	var result pinnedLedgerContext
	if point == nil {
		return result, errors.New(
			"ledger context requires an explicit acquired point",
		)
	}
	client := conn.LocalStateQuery().Client
	if err := client.Acquire(point); err != nil {
		return result, err
	}
	epoch, epochErr := client.GetEpochNo()
	var era int
	var eraErr error
	if epochErr == nil {
		era, eraErr = client.GetCurrentEra()
	}
	if err := errors.Join(epochErr, eraErr, client.Release()); err != nil {
		return result, err
	}
	if epoch < 0 || era < 0 {
		return result, errors.New("negative acquired epoch or era number")
	}
	return pinnedLedgerContext{Epoch: uint64(epoch), Era: uint64(era)}, nil
}

type pinnedClockContext struct {
	Context pinnedLedgerContext
	Clock   experiment.LedgerClockWire
}

func queryPinnedClockContext(
	conn *ouroboros.Connection,
	point *pcommon.Point,
) (pinnedClockContext, error) {
	var result pinnedClockContext
	if point == nil {
		return result, errors.New(
			"ledger clock requires an explicit acquired point",
		)
	}
	client := conn.LocalStateQuery().Client
	if err := client.Acquire(point); err != nil {
		return result, err
	}
	read := func() error {
		epoch, err := client.GetEpochNo()
		if err != nil {
			return err
		}
		era, err := client.GetCurrentEra()
		if err != nil {
			return err
		}
		if epoch < 0 || era < 0 {
			return errors.New("negative acquired clock epoch or era")
		}
		start, err := client.GetSystemStart()
		if err != nil {
			return err
		}
		history, err := client.GetEraHistory()
		if err != nil {
			return err
		}
		if start == nil || len(history) == 0 {
			return errors.New("missing acquired ledger clock replies")
		}
		result.Clock.SystemStartCBOR, err = cbor.Encode(start)
		if err != nil {
			return err
		}
		result.Clock.EraHistoryCBOR, err = cbor.Encode(history)
		if err != nil {
			return err
		}
		result.Context = pinnedLedgerContext{
			Epoch: uint64(epoch),
			Era:   uint64(era),
		}
		return nil
	}
	if err := errors.Join(read(), client.Release()); err != nil {
		return pinnedClockContext{}, err
	}
	return result, nil
}

func recordEpochBaseline(
	ctx context.Context,
	p NetworkExperiment,
	initial ObservedHeader,
	j *experiment.Journal,
) (map[string]uint64, error) {
	return recordEpochPoint(ctx, p, initial, j, "epoch.baseline")
}

func recordEpochPoint(
	ctx context.Context,
	p NetworkExperiment,
	initial ObservedHeader,
	j *experiment.Journal,
	kind string,
) (map[string]uint64, error) {
	epochs := make(map[string]uint64)
	point := pcommon.NewPoint(initial.Slot, initial.Hash)
	for _, n := range p.Nodes {
		conn, err := nodeparity.Dial(ctx, n.NtC, p.NetworkMagic)
		if err != nil {
			return nil, err
		}
		acquire := func() error {
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for {
				_, number, err := appliedLedgerTip(conn)
				if err != nil {
					return err
				}
				if number >= initial.BlockNumber {
					break
				}
				select {
				case <-ctx.Done():
					return context.Cause(ctx)
				case <-ticker.C:
				}
			}
			clockContext, err := queryPinnedClockContext(conn, &point)
			if err != nil {
				return err
			}
			epochs[n.Process.Name] = clockContext.Context.Epoch
			return j.Append(
				n.Process.Name,
				n.Process.Generation,
				kind,
				time.Now(),
				map[string]any{
					"point":      point,
					"epoch":      clockContext.Context.Epoch,
					"era":        clockContext.Context.Era,
					"slot_clock": clockContext.Clock,
				},
			)
		}
		err = errors.Join(acquire(), conn.Close(context.WithoutCancel(ctx)))
		if err != nil {
			return nil, err
		}
	}
	return epochs, nil
}

func awaitStableEpochPoint(
	ctx context.Context,
	minimum uint64,
	baseline map[string]uint64,
	next func(context.Context) (ObservedHeader, error),
	query func(context.Context, ObservedHeader) (map[string]uint64, error),
) (ObservedHeader, error) {
	if minimum > 0 && len(baseline) == 0 {
		return ObservedHeader{}, errors.New("missing epoch baseline")
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	last := ""
	for {
		if err := context.Cause(ctx); err != nil {
			return ObservedHeader{}, err
		}
		candidate, err := next(ctx)
		if err != nil {
			return ObservedHeader{}, err
		}
		if minimum == 0 {
			return candidate, nil
		}
		hash := hex.EncodeToString(candidate.Hash)
		if hash != last {
			epochs, err := query(ctx, candidate)
			if err != nil {
				return ObservedHeader{}, err
			}
			if verifyEpochTransitions(baseline, epochs, minimum) == nil {
				return candidate, nil
			}
			last = hash
		}
		select {
		case <-ctx.Done():
			return ObservedHeader{}, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

func verifyEpochTransitions(
	before, after map[string]uint64,
	minimum uint64,
) error {
	if minimum > 0 && len(before) == 0 {
		return errors.New("missing epoch baseline")
	}
	for node, start := range before {
		end, ok := after[node]
		if !ok || end < start || end-start < minimum {
			return fmt.Errorf(
				"%s did not complete the declared epoch transitions",
				node,
			)
		}
	}
	return nil
}
