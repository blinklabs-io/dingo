//go:build linux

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

package experiment

import (
	"context"
	"errors"
	"time"

	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/gouroboros/protocol/localtxmonitor"
)

// MempoolSampling declares external atomic snapshots, independently of native
// mempool mutation events. Slow reads retain their actual acquisition brackets.
type MempoolSampling struct {
	PeriodNS      int64 `json:"period_ns"`
	ReadTimeoutNS int64 `json:"read_timeout_ns"`
}

// Validate rejects an unspecified sampling schedule or read budget.
func (p MempoolSampling) Validate() error {
	if p.PeriodNS <= 0 || p.ReadTimeoutNS <= 0 || p.ReadTimeoutNS > p.PeriodNS {
		return errors.New(
			"mempool sampling requires a positive period and a read timeout within that period",
		)
	}
	return nil
}

// MempoolSample retains one acquired snapshot's actual transaction bytes and
// native counters. The client API does not expose MsgAcquired's slot; nil is
// unknown, never a fabricated slot zero. All offsets use the journal origin.
type MempoolSample struct {
	UnavailableAction string          `json:"unavailable_action,omitempty"`
	UnavailableKind   string          `json:"unavailable_kind,omitempty"`
	Identity          ProcessIdentity `json:"identity"`
	Sequence          uint64          `json:"sequence"`
	Endpoint          string          `json:"endpoint"`
	ScheduledNS       int64           `json:"scheduled_ns"`
	ReadStartNS       int64           `json:"read_start_ns"`
	AcquireStartNS    int64           `json:"acquire_start_ns"`
	AcquireEndNS      int64           `json:"acquire_end_ns"`
	ReadEndNS         int64           `json:"read_end_ns"`
	AcquiredSlot      *uint64         `json:"acquired_slot"`
	SlotUnavailable   string          `json:"slot_unavailable"`
	CapacityBytes     uint32          `json:"native_capacity_bytes"`
	SizeBytes         uint32          `json:"native_size_bytes"`
	Count             uint32          `json:"native_count"`
	Transactions      [][]byte        `json:"transactions"`
	Complete          bool            `json:"complete"`
	Error             string          `json:"error,omitempty"`
}

func readMempoolSnapshot(
	client *localtxmonitor.Client,
	origin time.Time,
	s *MempoolSample,
) (resultErr error) {
	s.AcquireStartNS = time.Since(origin).Nanoseconds()
	if err := client.Acquire(); err != nil {
		return err
	}
	s.AcquireEndNS = time.Since(origin).Nanoseconds()
	defer func() { resultErr = errors.Join(resultErr, client.Release()) }()
	var err error
	s.CapacityBytes, s.SizeBytes, s.Count, err = client.GetSizes()
	if err != nil {
		return err
	}
	for {
		tx, err := client.NextTx()
		if err != nil {
			return err
		}
		if tx == nil {
			break
		}
		s.Transactions = append(s.Transactions, tx)
		if uint64(len(s.Transactions)) > uint64(s.Count) {
			return errors.New(
				"mempool snapshot returned more transactions than GetSizes",
			)
		}
	}
	if uint64(len(s.Transactions)) != uint64(s.Count) {
		return errors.New(
			"mempool snapshot ended before its GetSizes population",
		)
	}
	return nil
}

// SampleMempool uses the daemon's owned NtC endpoint. Each sample has a fresh
// connection, acquires once, exhausts that immutable snapshot, and releases it.
// Shutdown waits for the bounded active read so a successful run has no torn
// final snapshot. A failed read invalidates the trial unless an active managed
// disruption records typed endpoint absence for later completed-action verification.
func SampleMempool(
	ctx context.Context,
	p *Process,
	endpoint string,
	magic uint32,
	plan MempoolSampling,
	j *Journal,
	started chan<- time.Time,
	disruptions ...*SamplingDisruptions,
) (resultErr error) {
	availability, optionErr := samplingDisruption(disruptions)
	if optionErr != nil {
		return optionErr
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	start := time.Now()
	if err := j.Append(p.Spec.Name, p.Spec.Generation, "mempool.sampler.start", start, map[string]any{
		"endpoint": endpoint, "plan": plan, "controller_elapsed_ns": start.Sub(j.start).Nanoseconds(),
	}); err != nil {
		return err
	}
	if started != nil {
		started <- start
	}
	var count uint64
	defer func() {
		resultErr = errors.Join(
			resultErr,
			j.Append(
				p.Spec.Name,
				p.Spec.Generation,
				"mempool.sampler.final",
				time.Time{},
				map[string]any{
					"samples": count, "complete": resultErr == nil, "error": errorText(resultErr),
				},
			),
		)
	}()
	for scheduled := start; ; scheduled = scheduled.Add(time.Duration(plan.PeriodNS)) {
		timer := time.NewTimer(max(time.Until(scheduled), 0))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		count++
		readStart := time.Now()
		s := MempoolSample{
			Identity: p.Identity, Sequence: count, Endpoint: endpoint,
			ScheduledNS: scheduled.Sub(j.start).
				Nanoseconds(),
			ReadStartNS:     readStart.Sub(j.start).Nanoseconds(),
			Transactions:    make([][]byte, 0),
			SlotUnavailable: "LocalTxMonitor client API does not expose the acquired slot",
		}
		readCtx, cancel := samplingReadContext(
			ctx,
			readStart,
			plan.ReadTimeoutNS,
		)
		err := func() error {
			if err := p.VerifyEndpoint(readCtx, endpoint); err != nil {
				return err
			}
			conn, err := nodeparity.Dial(readCtx, endpoint, magic)
			if err != nil {
				return err
			}
			err = readMempoolSnapshot(conn.LocalTxMonitor().Client, j.start, &s)
			err = errors.Join(err, conn.Close(context.WithoutCancel(readCtx)))
			return errors.Join(err, p.VerifyEndpoint(readCtx, endpoint))
		}()
		readEnd := time.Now()
		err = errors.Join(
			err,
			samplingReadBudgetError(readStart, readEnd, plan.ReadTimeoutNS),
		)
		cancel()
		s.ReadEndNS = readEnd.Sub(j.start).Nanoseconds()
		s.Complete, s.Error = err == nil, errorText(err)
		if action := availability.unavailable(p, endpoint, err); action != "" {
			s.UnavailableAction, s.UnavailableKind = action, "endpoint_absent"
		}
		if writeErr := j.Append(p.Spec.Name, p.Spec.Generation, "mempool.sample", time.Time{}, s); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		if err != nil && s.UnavailableAction == "" {
			return err
		}
	}
}
