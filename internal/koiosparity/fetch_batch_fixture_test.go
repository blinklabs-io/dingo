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
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// FetchConfig holds parameters for a Koios fetch run.
type FetchConfig struct {
	Network string
	APIKey  string
	// BaseURL overrides the public koios.rest host for the network; see
	// NewKoiosClient. Empty selects the public host. Tests point it at an
	// httptest server instead of rewriting the process-wide koiosBaseURLs
	// map, which every concurrently constructed client reads.
	BaseURL string
	// AllowInsecureHTTP permits a plain-HTTP BaseURL; see
	// NewKoiosClient. Local dev and test only, including the httptest
	// servers this package's own tests point BaseURL at.
	AllowInsecureHTTP bool
	// AllowPrivateAddresses permits a private, loopback, or special-use
	// BaseURL. Leave false unless the operator intentionally runs Koios on
	// such a network.
	AllowPrivateAddresses bool
	CachePath             string
	Concurrency           int
	FromEpoch             uint64 // 0 = resume from last cached + 1
	ThroughEpoch          uint64 // 0 = tip - 1
	// AccountsEnabled additionally fetches the per-account Koios
	// reference data (FetchAccountRewardsForEpoch) for every epoch this run
	// fetches. False by default: per-account fetching issues far more Koios
	// requests than pool-level fetching (one chunked request set per epoch
	// covering the full address universe, versus one request per pool), so
	// this is opt-in. See ObserverConfig.AccountsEnabled for the in-process
	// observer's default.
	AccountsEnabled bool
	// AccountsSource supplies Dingo's own known reward-account addresses to
	// union with Koios's full account list (see BuildAccountAddressUniverse)
	// when AccountsEnabled is true. nil is valid (a caller without Dingo
	// database access for accounts) — the address universe then falls back
	// to Koios's list
	// alone, which still checks every Koios-known account, just cannot also
	// surface a Dingo-only account Koios has never indexed.
	AccountsSource RewardParitySource
	// GraceHours is forwarded to FetchAccountRewardsForEpoch's zero-row/lag
	// gate (see its doc comment): a just-closed epoch (within this many
	// hours of EpochEndTime) whose account fetch returns zero rows
	// across the whole address universe is left with koios_account_coverage
	// incomplete rather than permanently accepted as "zero accounts earned
	// rewards", since Koios's own /account_reward_history publishing lag is
	// a far more likely explanation. 0 disables the gate (every zero-row
	// result is accepted as final immediately). Unused when AccountsEnabled
	// is false.
	GraceHours int
	// AccountChunkSize/AccountChunkMaxBytes bound each
	// /account_reward_history request by both address count and encoded
	// body size (see chunkAddressesByCountAndSize). <=0 means "use the
	// package default" (koiosAccountChunkSize/koiosAccountChunkMaxBytesDefault).
	// Unused when AccountsEnabled is false.
	AccountChunkSize     int
	AccountChunkMaxBytes int
}

// FetchResult summarises a completed fetch run.
type FetchResult struct {
	EpochsFetched int
	PoolsFetched  int
	FromEpoch     uint64
	ThroughEpoch  uint64
	// FailedEpochs lists epochs that hit a transient, isolated fetch failure
	// (see transientEpochFetchErr) and were skipped rather than aborting the
	// rest of the run. They remain uncached and are retried by a future
	// fetch run via GetUncachedEpochs.
	FailedEpochs []uint64
}

// Fetch pulls Koios data into the cache, resuming from the last cached epoch.
func Fetch(
	ctx context.Context,
	cfg FetchConfig,
	logger *slog.Logger,
) (*FetchResult, error) {
	// NewKoiosClient accepts mainnet for node-parity; Fetch also builds
	// stake addresses for the account comparison, which is testnet-only.
	if err := validateKoiosNetwork(cfg.Network); err != nil {
		return nil, err
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 5
	}

	cache, err := OpenCache(cfg.CachePath, logger)
	if err != nil {
		return nil, fmt.Errorf("open cache: %w", err)
	}
	defer cache.Close() //nolint:errcheck

	koios, err := NewKoiosClient(
		cfg.Network,
		cfg.APIKey,
		cfg.BaseURL,
		cfg.AllowInsecureHTTP,
		cfg.AllowPrivateAddresses,
	)
	if err != nil {
		return nil, err
	}
	if err := recordKoiosSource(
		ctx, cache, cfg.Network, koios, logger,
	); err != nil {
		return nil, err
	}

	// Determine epoch range.
	tipEpoch, err := koios.GetTipEpoch(ctx)
	if err != nil {
		return nil, fmt.Errorf("get tip epoch: %w", err)
	}
	if tipEpoch == 0 {
		return nil, errors.New(
			"koios tip epoch is 0: no closed epochs to fetch",
		)
	}
	// We only compare closed epochs: tip - 1.
	throughEpoch := tipEpoch - 1
	if cfg.ThroughEpoch > 0 && cfg.ThroughEpoch < throughEpoch {
		throughEpoch = cfg.ThroughEpoch
	}

	// fromEpoch = 0 means start from genesis; GetUncachedEpochs will skip
	// whatever is already cached, so no resume logic is needed here.
	fromEpoch := cfg.FromEpoch

	if fromEpoch > throughEpoch {
		if cfg.AccountsEnabled {
			if err := cache.PruneAccountCoverage(cfg.Network, throughEpoch); err != nil {
				return nil, fmt.Errorf("prune account coverage: %w", err)
			}
		}
		logger.Info("koiosparity: fetch cache is up-to-date",
			"network", cfg.Network,
			"last_epoch", throughEpoch,
		)
		return &FetchResult{
			FromEpoch:    fromEpoch,
			ThroughEpoch: throughEpoch,
		}, nil
	}

	// Collect every pool that has ever been registered on chain, including
	// retired pools. /pool_list is the authoritative source; we hoist this once
	// per Fetch run rather than once per epoch because the list grows
	// monotonically and fetching it once is far cheaper on wide backfills.
	poolIDs, err := koios.GetAllHistoricalPoolIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("get historical pool IDs: %w", err)
	}

	// Each pool's true first-active epoch, used to skip /pool_history calls
	// for epochs before a pool could possibly have any data — see
	// GetPoolFirstActiveEpochs for why this must come from /pool_updates and
	// not /pool_list's active_epoch_no. Also hoisted once per Fetch run.
	firstActiveEpochs, err := koios.GetPoolFirstActiveEpochs(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pool first-active epochs: %w", err)
	}

	// Koios's full historical account list — hoisted once per Fetch
	// run for the same reason poolIDs is, when account fetching is enabled.
	var koiosAccountAddrs []string
	if cfg.AccountsEnabled {
		koiosAccountAddrs, err = ResolveKoiosAccountUniverse(ctx, koios)
		if err != nil {
			return nil, fmt.Errorf("get all koios account addresses: %w", err)
		}
	}

	// Build list of epochs to fetch.
	// Normal mode: epochs NOT already in the cache (fills holes from prior
	// failed/interrupted runs rather than naively resuming from max+1),
	// UNIONED — when cfg.AccountsEnabled — with epochs that already have
	// fresh pool-level Koios data but are still missing the per-account
	// coverage (accountOnlyEpochs below). Without this union, an epoch fetched
	// before per-account fetching existed (or before AccountsEnabled was
	// turned on) would look "already fetched" to GetUncachedEpochs forever and
	// never get a per-account backfill — see GetEpochsMissingAccountCoverage's
	// doc comment and README.md's "Per-account exact parity" section.
	var epochs []uint64
	// accountOnlyEpochs marks epochs that only need the account-level
	// backfill below — their pool-level Koios data is already fresh, so the
	// per-epoch worker skips the redundant pool/epoch_info/totals fetchEpoch
	// call for these and fetches only account rewards.
	accountOnlyEpochs := make(map[uint64]bool)
	// paramsOnlyEpochs marks epochs whose pool-level data is already fresh but
	// which predate parameter caching. They need only the single
	// /epoch_params request, not a whole fetchEpoch.
	paramsOnlyEpochs := make(map[uint64]bool)
	epochs, err = cache.GetUncachedEpochs(cfg.Network, fromEpoch, throughEpoch)
	if err != nil {
		return nil, fmt.Errorf("get uncached epochs: %w", err)
	}
	// fullFetch is the set that runs the whole pool-level fetchEpoch, and
	// it is the only set the two backfill gates below may not overlap: an
	// epoch already being fetched in full gets its accounts and its
	// parameter row from that path. The backfill sets themselves are
	// independent of each other, because missing account coverage and a
	// missing parameter row are independent properties of a cached epoch
	// and an upgraded cache typically has both.
	fullFetch := make(map[uint64]bool, len(epochs))
	for _, e := range epochs {
		fullFetch[e] = true
	}
	selected := make(map[uint64]bool, len(epochs))
	maps.Copy(selected, fullFetch)
	selectEpoch := func(e uint64) {
		if !selected[e] {
			selected[e] = true
			epochs = append(epochs, e)
		}
	}
	if cfg.AccountsEnabled {
		missingAccounts, err := cache.GetEpochsMissingAccountCoverage(
			cfg.Network,
			fromEpoch,
			throughEpoch,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"get epochs missing account coverage: %w",
				err,
			)
		}
		for _, e := range missingAccounts {
			if !fullFetch[e] {
				accountOnlyEpochs[e] = true
				selectEpoch(e)
			}
		}
	}
	missingParams, err := cache.GetEpochsMissingParams(
		cfg.Network,
		fromEpoch,
		throughEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("get epochs missing params: %w", err)
	}
	for _, e := range missingParams {
		if !fullFetch[e] {
			paramsOnlyEpochs[e] = true
			selectEpoch(e)
		}
	}
	slices.Sort(epochs)

	if len(epochs) == 0 {
		if cfg.AccountsEnabled {
			if err := cache.PruneAccountCoverage(cfg.Network, throughEpoch); err != nil {
				return nil, fmt.Errorf("prune account coverage: %w", err)
			}
		}
		logger.Info("koiosparity: fetch cache is up-to-date",
			"network", cfg.Network,
			"last_epoch", throughEpoch,
		)
		return &FetchResult{
			FromEpoch:    fromEpoch,
			ThroughEpoch: throughEpoch,
		}, nil
	}

	logger.Info("koiosparity: fetching epochs from Koios",
		"network", cfg.Network,
		"from", fromEpoch,
		"through", throughEpoch,
		"count", len(epochs),
		"pools", len(poolIDs),
		"concurrency", cfg.Concurrency,
	)

	result := &FetchResult{FromEpoch: fromEpoch, ThroughEpoch: throughEpoch}
	var mu sync.Mutex

	// fetchCtx is cancelled the moment any epoch hits a real (non-pre-staking)
	// error, so a failure surfaces immediately instead of waiting out the rest
	// of a batch that can run for hours. The final ctx.Err() check below still
	// inspects the original, un-derived ctx so a genuine caller cancellation is
	// never confused with this internal fail-fast cancellation.
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	totalEpochs := len(epochs)
	var epochsDone atomic.Int64
	start := time.Now()

	// Periodic progress ticker so long backfills (hundreds of epochs, each
	// with up to thousands of per-pool requests) still surface liveness in
	// the logs even if no single epoch has completed since the last tick.
	progressDone := make(chan struct{})
	var progressWg sync.WaitGroup
	progressWg.Go(func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				done := epochsDone.Load()
				elapsed := time.Since(start)
				var eta time.Duration
				if done > 0 {
					eta = time.Duration(
						int64(elapsed) / done * int64(totalEpochs-int(done)),
					)
				}
				logger.Info(
					"koiosparity: fetch progress",
					"network",
					cfg.Network,
					"epochs_done",
					done,
					"epochs_total",
					totalEpochs,
					"percent",
					fmt.Sprintf("%.1f", float64(done)/float64(totalEpochs)*100),
					"elapsed",
					elapsed.Round(time.Second),
					"eta",
					eta.Round(time.Second),
				)
			case <-progressDone:
				return
			}
		}
	})

loop:
	for _, epoch := range epochs {
		select {
		case <-fetchCtx.Done():
			break loop
		case sem <- struct{}{}:
		}

		wg.Add(1)
		go func(epoch uint64) {
			defer wg.Done()
			defer func() { <-sem }()

			// handleEpochFetchErr applies the shared "transient isolates to
			// this epoch, anything else aborts the whole run" classification
			// to both the pool-level fetch below and the optional
			// account-level fetch that follows it, so a permanent/other
			// error from either phase cancels the run the same way and a
			// transient error from either phase lands this epoch in
			// FailedEpochs the same way — the two phases must not diverge in
			// how they report failure.
			handleEpochFetchErr := func(phase string, fetchErr error) {
				if transient, ok := errors.AsType[*transientEpochFetchErr](fetchErr); ok {
					// Isolated to this epoch (e.g. one flaky Koios 5xx among
					// thousands of requests this run makes) — skip it rather
					// than cancelling every other in-flight epoch. It stays
					// uncached and is retried by a future fetch run.
					mu.Lock()
					result.FailedEpochs = append(result.FailedEpochs, epoch)
					mu.Unlock()
					logger.Warn("koiosparity: epoch fetch failed transiently, skipping (will retry on next run)",
						"network", cfg.Network,
						"epoch", epoch,
						"phase", phase,
						"error", transient,
					)
					epochsDone.Add(1)
					return
				}
				select {
				case errCh <- fmt.Errorf("epoch %d (%s): %w", epoch, phase, fetchErr):
				default:
				}
				// Stop dispatching/running further epochs immediately rather
				// than grinding through the rest of a potentially hours-long
				// batch once we already know this run will fail. Epochs that
				// don't finish committing just stay uncached and are retried
				// (along with any not-yet-attempted epochs) on the next run.
				cancel()
			}

			var cnt int
			switch {
			case paramsOnlyEpochs[epoch] || accountOnlyEpochs[epoch]:
				// Pool-level Koios data for this epoch is already fresh —
				// only the parameter row and/or the per-account coverage
				// is missing — so skip the redundant
				// pool/epoch_info/totals fetchEpoch call entirely rather
				// than re-fetching thousands of already-fresh pool-history
				// rows just to reach the backfills. Re-fetching /epoch_info
				// here would also break the account-backfill guarantee.
				//
				// The two backfills are cumulative, not exclusive: an
				// upgraded cache is typically missing both, and running only
				// one of them would let Fetch return success while the next
				// check still reports the other side absent.
				if paramsOnlyEpochs[epoch] {
					logger.Debug(
						"koiosparity: epoch pool data already fresh, backfilling parameters only",
						"network", cfg.Network,
						"epoch", epoch,
					)
					if fetchErr := fetchEpochParamsOnly(
						fetchCtx, koios, cache, cfg.Network, epoch,
					); fetchErr != nil {
						handleEpochFetchErr("params", fetchErr)
						return
					}
				}
				if accountOnlyEpochs[epoch] {
					logger.Debug(
						"koiosparity: epoch pool data already fresh, backfilling accounts only",
						"network", cfg.Network,
						"epoch", epoch,
					)
				}
			default:
				var fetchErr error
				cnt, fetchErr = fetchEpoch(fetchCtx, koios, cache, cfg.Network, epoch, poolIDs, firstActiveEpochs, logger)
				if fetchErr != nil {
					handleEpochFetchErr("pools", fetchErr)
					return
				}
			}

			if cfg.AccountsEnabled {
				if _, acctErr := FetchEpochAccountsWithAddrs(
					fetchCtx, koios, cache, cfg.Network, epoch,
					cfg.AccountsSource, koiosAccountAddrs, cfg.GraceHours,
					cfg.AccountChunkSize, cfg.AccountChunkMaxBytes,
					logger,
				); acctErr != nil {
					handleEpochFetchErr("accounts", acctErr)
					return
				}
			}

			mu.Lock()
			result.EpochsFetched++
			result.PoolsFetched += cnt
			mu.Unlock()
			done := epochsDone.Add(1)
			logger.Info("koiosparity: epoch fetched",
				"network", cfg.Network,
				"epoch", epoch,
				"pools", cnt,
				"epochs_done", done,
				"epochs_total", totalEpochs,
			)
		}(epoch)
	}

	wg.Wait()
	close(progressDone)
	progressWg.Wait()
	// Check cancellation before performing cache maintenance so a clean
	// shutdown preserves Fetch's established ctx.Err() result.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.AccountsEnabled {
		// All per-epoch account workers have joined, so no account fetch can
		// recreate checkpoint rows while this rolling-window eviction runs.
		// Historical rewards/coverage remain available for exact comparisons
		// and bounded lifecycle summaries.
		if err := cache.PruneAccountCoverage(cfg.Network, throughEpoch); err != nil {
			return nil, fmt.Errorf("prune account coverage: %w", err)
		}
	}

	select {
	case err := <-errCh:
		return nil, err
	default:
	}

	if len(result.FailedEpochs) > 0 {
		slices.Sort(result.FailedEpochs)
		logger.Warn("koiosparity: fetch complete with transient failures",
			"network", cfg.Network,
			"epochs", result.EpochsFetched,
			"pools", result.PoolsFetched,
			"failed_epochs", result.FailedEpochs,
		)
		return result, nil
	}

	logger.Info("koiosparity: fetch complete",
		"network", cfg.Network,
		"epochs", result.EpochsFetched,
		"pools", result.PoolsFetched,
	)
	return result, nil
}

// fetchEpoch fetches and caches one epoch's worth of Koios data.
//
// Pool rows are written before epoch info so the resume cursor
// (koios_epoch_info presence) is never advanced for a partially-cached epoch.
// Pool history errors are propagated rather than silently skipped so incomplete
// cache rows are never treated as valid reference data.
func fetchEpoch(
	ctx context.Context,
	koios *KoiosClient,
	cache *Cache,
	network string,
	epoch uint64,
	poolIDs []string,
	firstActiveEpochs map[string]uint64,
	logger *slog.Logger,
) (int, error) {
	return fetchEpochWithPoolState(
		ctx,
		koios,
		cache,
		network,
		epoch,
		poolIDs,
		firstActiveEpochs,
		logger,
		newPoolHistoryFetchState(),
	)
}

// ResolveKoiosAccountUniverse returns the bech32 stake address of every
// account Koios has ever seen — the Koios side of the per-account address
// universe. Hoist this once per Fetch run (or once per Observer fetch cycle)
// and reuse it across every epoch via FetchAccountRewardsForEpoch's
// addressUniverse parameter, exactly the way resolvePoolUniverse's
// poolIDs/firstActiveEpochs are hoisted once and reused across epochs for pool
// history.
func ResolveKoiosAccountUniverse(
	ctx context.Context,
	koios *KoiosClient,
) ([]string, error) {
	addrs, err := koios.GetAllAccountAddresses(ctx)
	if err != nil {
		return nil, fmt.Errorf("get all koios account addresses: %w", err)
	}
	return addrs, nil
}

func FetchAccountRewardsForEpoch(
	ctx context.Context,
	koios *KoiosClient,
	cache *Cache,
	network string,
	epoch uint64,
	addressUniverse []string,
	epochEndTime time.Time,
	graceHours int,
	logger *slog.Logger,
) (fetched int, err error) {
	return fetchAccountRewardsForEpoch(
		ctx, koios, cache, network, epoch, addressUniverse,
		epochEndTime, graceHours, 0, 0, logger,
	)
}
