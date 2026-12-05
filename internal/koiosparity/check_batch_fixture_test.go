// Copyright 2025 Blink Labs Software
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

package koiosparity

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
)

// CheckConfig holds parameters for a parity check run.
type CheckConfig struct {
	Network      string
	DingoDB      DingoDBConfig // which backend to read Dingo reward state from
	CachePath    string
	Workers      int
	All          bool   // re-check all cached epochs, not just unchecked/stale ones
	FromEpoch    uint64 // 0 = all unchecked/stale
	ThroughEpoch uint64 // 0 = no upper bound
	GraceHours   int    // pools/epochs missing from Dingo within this window → reference_lag, not FAIL
	// AccountsEnabled runs the per-account exact-parity comparison phase
	// (CompareAccountEpoch) alongside the existing epoch-aggregate/pool
	// phases, consulting koios_account_rewards/koios_account_coverage —
	// which only ever get populated when the corresponding fetch phase was
	// also run with accounts enabled (see FetchConfig.AccountsEnabled). False
	// by default (opt-in: per-account checking issues far more Koios requests
	// than pool-level checking); see ObserverConfig.AccountsEnabled for the
	// in-process default.
	AccountsEnabled bool
}

// CheckResult summarises a completed check run.
type CheckResult struct {
	EpochsChecked int // epochs freshly (re)checked this run
	PoolsChecked  int
	MismatchCount int // mismatches recorded for epochs freshly (re)checked this run

	// FailEpochs/ErrorEpochs are the *persisted* status for every epoch within
	// the requested scope (CheckConfig.FromEpoch/ThroughEpoch, 0 = unbounded on
	// that side) — not just epochs freshly (re)checked this run. This is
	// deliberate: when nothing needs (re)checking (e.g. a prior FAIL/ERROR's
	// reference row is still fresh), the persisted failure must still surface
	// here rather than reading as success just because no work was performed.
	// See EffectiveCheckOutcome.
	FailEpochs  []uint64
	ErrorEpochs []uint64
}

// EffectiveCheckOutcome derives FailEpochs/ErrorEpochs from persisted
// CheckEpochStatus rows, restricted to [fromEpoch, throughEpoch] (0 = no
// bound on that side). Used both internally by Check (for its requested
// scope) and by callers that need the exit-code-relevant outcome for a status
// summary they already fetched (e.g. the default 'run' command), so a stale
// CheckResult (nil, or empty because nothing needed rechecking) never masks a
// persisted FAIL/ERROR.
func EffectiveCheckOutcome(
	statuses []CheckEpochStatus,
	fromEpoch, throughEpoch uint64,
) *CheckResult {
	result := &CheckResult{}
	for _, s := range statuses {
		if fromEpoch > 0 && s.Epoch < fromEpoch {
			continue
		}
		if throughEpoch > 0 && s.Epoch > throughEpoch {
			continue
		}
		switch s.Status {
		case StatusFail:
			result.FailEpochs = append(result.FailEpochs, s.Epoch)
		case StatusError:
			result.ErrorEpochs = append(result.ErrorEpochs, s.Epoch)
		}
	}
	return result
}

// Check compares the Koios reference cache against Dingo's metadata database
// for unchecked or stale epochs. It reads reward_pool_input and epoch_summary
// directly — no Blockfrost or other HTTP endpoints are contacted.
func Check(
	ctx context.Context,
	cfg CheckConfig,
	logger *slog.Logger,
) (*CheckResult, error) {
	// Check works entirely from the cache and never constructs a
	// KoiosClient (unlike Fetch), so nothing else validates cfg.Network —
	// without this, an unsupported network (e.g. "sanchonet") would reach
	// compareEpochAccounts/StakeAddressFromCredential unrejected. See
	// validateKoiosNetwork's doc comment.
	if err := validateKoiosNetwork(cfg.Network); err != nil {
		return nil, err
	}
	if cfg.Workers <= 0 {
		cfg.Workers = runtime.NumCPU()
	}

	cache, err := OpenCache(cfg.CachePath, logger)
	if err != nil {
		return nil, fmt.Errorf("open cache: %w", err)
	}
	defer cache.Close() //nolint:errcheck
	// Pin the oracle this run's verdicts are computed against. Check has no
	// Koios client to name a source, but its writes are derived from one, so
	// a concurrent re-point must fail those writes rather than let them
	// repopulate the check evidence RecordKoiosSource just discarded under a
	// source the verdicts never saw.
	if err := cache.PinRecordedSource(cfg.Network); err != nil {
		return nil, fmt.Errorf("pin koios source: %w", err)
	}

	dingo, err := OpenDingoDB(cfg.DingoDB)
	if err != nil {
		return nil, fmt.Errorf("open dingo db: %w", err)
	}
	defer dingo.Close() //nolint:errcheck

	// Determine which epochs to check.
	var epochs []uint64
	if cfg.All {
		epochs, err = cache.GetAllFetchedEpochs(cfg.Network)
	} else {
		epochs, err = cache.GetEpochsNeedingCheck(cfg.Network, cfg.AccountsEnabled)
	}
	if err != nil {
		return nil, fmt.Errorf("get epochs to check: %w", err)
	}

	// Apply from/through bounds.
	filtered := make([]uint64, 0, len(epochs))
	for _, e := range epochs {
		if cfg.FromEpoch > 0 && e < cfg.FromEpoch {
			continue
		}
		if cfg.ThroughEpoch > 0 && e > cfg.ThroughEpoch {
			continue
		}
		filtered = append(filtered, e)
	}
	epochs = filtered

	result := &CheckResult{}

	if len(epochs) == 0 {
		logger.Info("koiosparity: nothing to (re)check", "network", cfg.Network)
	} else {
		logger.Info("koiosparity: checking epochs",
			"network", cfg.Network,
			"count", len(epochs),
			"workers", cfg.Workers,
		)

		var mu sync.Mutex
		sem := make(chan struct{}, cfg.Workers)
		var wg sync.WaitGroup
		errCh := make(chan error, 1)

	loop:
		for _, epoch := range epochs {
			select {
			case <-ctx.Done():
				break loop
			case sem <- struct{}{}:
			}

			wg.Add(1)
			go func(epoch uint64) {
				defer wg.Done()
				defer func() { <-sem }()

				res, checkErr := checkEpoch(ctx, cache, dingo, cfg.Network, epoch, cfg.GraceHours, cfg.AccountsEnabled, logger)
				if checkErr != nil {
					select {
					case errCh <- fmt.Errorf("epoch %d: %w", epoch, checkErr):
					default:
					}
					return
				}

				mu.Lock()
				result.EpochsChecked++
				result.PoolsChecked += res.KoiosPoolCount
				result.MismatchCount += len(res.Mismatches)
				mu.Unlock()
			}(epoch)
		}

		wg.Wait()

		// Check cancellation before consuming errCh so a clean shutdown returns
		// ctx.Err() rather than a mid-flight epoch error.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case err := <-errCh:
			return nil, err
		default:
		}
	}

	// FailEpochs/ErrorEpochs reflect the persisted status of every epoch in
	// scope (see EffectiveCheckOutcome), computed after the loop above so a
	// prior FAIL/ERROR whose reference row is still fresh — and therefore
	// wasn't re-checked above — still surfaces here instead of reading as
	// success just because len(epochs) was 0 or nothing new failed.
	statuses, err := cache.GetStatusSummary(cfg.Network)
	if err != nil {
		return nil, fmt.Errorf("get status summary: %w", err)
	}
	effective := EffectiveCheckOutcome(
		statuses,
		cfg.FromEpoch,
		cfg.ThroughEpoch,
	)
	result.FailEpochs = effective.FailEpochs
	result.ErrorEpochs = effective.ErrorEpochs

	logger.Info("koiosparity: check complete",
		"network", cfg.Network,
		"epochs_checked", result.EpochsChecked,
		"mismatches", result.MismatchCount,
		"fail_epochs", len(result.FailEpochs),
		"error_epochs", len(result.ErrorEpochs),
	)
	return result, nil
}
