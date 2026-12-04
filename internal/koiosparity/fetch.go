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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// transientEpochFetchErr marks a per-epoch HTTP-level fetch failure (epoch
// info, totals, or a single pool's history request exhausting its retries)
// as isolated to that one epoch rather than systematic. Unlike a validation
// error (e.g. an unexpected null active_stake, which recurs on every
// subsequent epoch and is worth stopping the whole batch for immediately),
// a transient failure — most often a brief Koios backend blip on one request
// among many thousands — has no reason to affect any other epoch, so the
// dispatcher in Fetch skips just this epoch instead of cancelling every
// other in-flight epoch in the batch.
type transientEpochFetchErr struct {
	err error
}

func (e *transientEpochFetchErr) Error() string { return e.err.Error() }
func (e *transientEpochFetchErr) Unwrap() error { return e.err }

func transientErr(err error) error {
	return &transientEpochFetchErr{err: err}
}

// classifyFetchErr wraps a Koios client error as either permanent (returned
// as-is, which the caller then propagates as a hard Fetch error that aborts
// the whole run) or transient (wrapped in transientEpochFetchErr, isolated to
// this one epoch and retried on a future Fetch run), based on whether err
// wraps the ErrKoiosPermanent sentinel — daily-quota exhaustion, auth
// failures, and other hard 4xx the client already identifies as non-retryable.
func classifyFetchErr(err error) error {
	if errors.Is(err, ErrKoiosPermanent) {
		return err
	}
	return transientErr(err)
}

// recordKoiosSource records the resolved Koios API root after checking that
// a changed endpoint is reachable. The log identifies the reference the
// observer actually uses.
func recordKoiosSource(
	ctx context.Context,
	cache *Cache,
	network string,
	koios *KoiosClient,
	logger *slog.Logger,
) error {
	if logger == nil {
		logger = slog.Default()
	}
	resolvedBaseURL := koios.ResolvedBaseURL()
	// Confirm the new oracle answers before discarding the old one's rows.
	// Recovering from a mistyped host would otherwise cost a full historical
	// refetch — the cost that made this option worth guarding in the first
	// place. Only a run that would actually discard pays for the probe, so
	// the ordinary unchanged-source start makes no extra request.
	pending, previous, err := cache.PendingKoiosSourceChange(
		network, resolvedBaseURL,
	)
	if err != nil {
		return fmt.Errorf("check koios source: %w", err)
	}
	if pending {
		if _, err := koios.GetTipEpoch(ctx); err != nil {
			return fmt.Errorf(
				"koios source changed from %q to %q but the new host did not answer, so the cached reference data was left intact: %w",
				previous,
				resolvedBaseURL,
				err,
			)
		}
	}
	change, err := cache.RecordKoiosSource(
		network, resolvedBaseURL, time.Now().UTC(),
	)
	if err != nil {
		return fmt.Errorf("record koios source: %w", err)
	}
	if change.Changed {
		logger.Warn(
			"koiosparity: koios source changed, discarding cached reference data",
			"network",
			network,
			"previous_base_url",
			change.Previous,
			// A legacy cache recorded no source, so the previous host is the
			// public root those rows must have come from rather than one this
			// cache ever stated. Saying which keeps the log from presenting an
			// inference as a record.
			"previous_base_url_inferred",
			change.PreviousInferred,
			"base_url",
			resolvedBaseURL,
			"rows_discarded",
			change.RowsDiscarded,
		)
	}
	logger.Info("koiosparity: koios source",
		"network", network,
		"base_url", resolvedBaseURL,
	)
	return nil
}

// FetchEpochWithPools is FetchEpochWithPools with the pool universe
// (poolIDs/firstActiveEpochs) already resolved by the caller — see
// resolvePoolUniverse. Intended for a caller that fetches the same epoch
// across multiple attempts (a retry loop) or fetches several epochs in one
// batch: resolving the pool universe once, up front, and passing it to every
// call avoids repeating /pool_list and /pool_updates's full scans on every
// attempt/epoch, which matters for rate-limit budget on wide backfills or
// long retry sequences near Koios's daily quota.
func FetchEpochWithPools(
	ctx context.Context,
	koios *KoiosClient,
	cache *Cache,
	network string,
	epoch uint64,
	poolIDs []string,
	firstActiveEpochs map[string]uint64,
	logger *slog.Logger,
) (int, error) {
	return fetchEpoch(
		ctx,
		koios,
		cache,
		network,
		epoch,
		poolIDs,
		firstActiveEpochs,
		logger,
	)
}

// poolHistoryFetchState retains completed pool-history requests while a caller
// retries one epoch. A nil row records a successful request for a pool that had
// no history in the epoch, so it is not requested again either.
type poolHistoryFetchState struct {
	mu      sync.Mutex
	results map[string]*KoiosPoolEpoch
}

func newPoolHistoryFetchState() *poolHistoryFetchState {
	return &poolHistoryFetchState{
		results: make(map[string]*KoiosPoolEpoch),
	}
}

func (s *poolHistoryFetchState) pending(
	poolIDs []string,
) ([]string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pending := make([]string, 0, len(poolIDs))
	completed := 0
	for _, poolID := range poolIDs {
		if _, ok := s.results[poolID]; ok {
			completed++
			continue
		}
		pending = append(pending, poolID)
	}
	return pending, completed
}

func (s *poolHistoryFetchState) store(
	poolID string,
	row *KoiosPoolEpoch,
) {
	s.mu.Lock()
	s.results[poolID] = row
	s.mu.Unlock()
}

func (s *poolHistoryFetchState) rows(
	poolIDs []string,
) ([]KoiosPoolEpoch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := make([]KoiosPoolEpoch, 0, len(s.results))
	for _, poolID := range poolIDs {
		row, ok := s.results[poolID]
		if !ok {
			return nil, fmt.Errorf(
				"pool %s history has no completed result",
				poolID,
			)
		}
		if row != nil {
			rows = append(rows, *row)
		}
	}
	return rows, nil
}

// resolvePoolUniverse fetches the full historical pool ID list and each
// pool's true first-active epoch — the two requests every fetchEpoch call
// needs beyond the target epoch's own history. Factored out so callers that
// fetch more than one epoch (or retry the same epoch) can resolve it once
// and reuse it via FetchEpochWithPools, instead of paying for both full
// Koios scans again on every call the way FetchEpochWithPools does.
func resolvePoolUniverse(
	ctx context.Context,
	koios *KoiosClient,
) (poolIDs []string, firstActiveEpochs map[string]uint64, err error) {
	poolIDs, err = koios.GetAllHistoricalPoolIDs(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("get historical pool IDs: %w", err)
	}
	firstActiveEpochs, err = koios.GetPoolFirstActiveEpochs(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("get pool first-active epochs: %w", err)
	}
	return poolIDs, firstActiveEpochs, nil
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

func fetchEpochWithPoolState(
	ctx context.Context,
	koios *KoiosClient,
	cache *Cache,
	network string,
	epoch uint64,
	poolIDs []string,
	firstActiveEpochs map[string]uint64,
	logger *slog.Logger,
	poolState *poolHistoryFetchState,
) (int, error) {
	if poolState == nil {
		poolState = newPoolHistoryFetchState()
	}
	// 1. Fetch epoch info (not written yet).
	info, err := koios.GetEpochInfo(ctx, epoch)
	if err != nil {
		return 0, classifyFetchErr(fmt.Errorf("get epoch info: %w", err))
	}

	// Validate all rejection conditions before any DB writes so an incomplete
	// or pre-staking epoch response never partially modifies the cache.

	// The first epochs of a network predate a valid "go" stake snapshot and
	// can never have a comparable active_stake — not a heuristic, but exact
	// Shelley ledger mechanics (formal-ledger-specifications,
	// Ledger.Conway.Specification.Rewards): a stake snapshot taken as "mark"
	// at the boundary into epoch N+1 becomes "set" at the boundary into epoch
	// N+2, then "go" (the one used for reward / active-stake calculation) at
	// the boundary into epoch N+3. So the go snapshot used for epoch E's
	// active_stake was captured at the boundary into epoch E-2, which only
	// exists two epochs after the network's first Shelley-based epoch: E >= 2
	// on preview, which starts in Alonzo at epoch 0, and E >= 6 on preprod,
	// which enters Shelley at epoch 4 (see preStakingThroughEpochByNetwork).
	// Koios returns active_stake=null here permanently — commit a PreStaking
	// marker so GetUncachedEpochs stops proposing these epochs on every
	// future fetch run.
	//
	// A null active_stake on any OTHER epoch is not this condition — it means
	// Koios's backend hasn't finished processing a just-closed epoch yet (see
	// the end_time==0 check below) or something is genuinely wrong upstream.
	// Treating that as permanent pre-staking would silently and permanently
	// stop comparing a real epoch, so it is rejected as a retryable error
	// instead of being cached.
	if info.ActiveStake == nil && epoch <= preStakingThroughEpoch(network) {
		if err := cache.CommitEpochData(KoiosEpochInfo{
			Network:        network,
			Epoch:          epoch,
			PreStaking:     true,
			EpochEndTime:   unixTime(info.EndTime),
			Era:            info.Era,
			OutSum:         strOrEmpty(info.OutSum),
			TxCount:        info.TxCount,
			BlkCount:       info.BlkCount,
			EpochStartTime: unixTime(info.StartTime),
			FirstBlockTime: unixTime(info.FirstBlockTime),
			LastBlockTime:  unixTime(info.LastBlockTime),
			AvgBlkReward:   strOrEmpty(info.AvgBlkReward),
			FetchedAt:      time.Now(),
		}, nil, nil); err != nil {
			return 0, fmt.Errorf("commit pre-staking marker: %w", err)
		}
		logger.Info(
			"koiosparity: epoch predates staking, marking permanently unfetchable",
			"network",
			network,
			"epoch",
			epoch,
		)
		return 0, nil
	}
	if info.ActiveStake == nil {
		return 0, fmt.Errorf(
			"epoch %d: koios returned null active_stake unexpectedly (only epochs <= %d predate a valid stake snapshot)",
			epoch,
			preStakingThroughEpoch(network),
		)
	}
	activeStake := *info.ActiveStake

	// end_time 0 means the epoch is not yet fully closed in Koios. Reject now
	// rather than after pool rows have been written to the cache.
	if info.EndTime == 0 {
		return 0, fmt.Errorf(
			"epoch %d: koios returned end_time=0 — epoch may not be fully closed yet",
			epoch,
		)
	}
	epochEndTime := unixTime(info.EndTime)

	// fees, total_rewards, out_sum, and avg_blk_reward may also be null for
	// early epochs; store as "" so the cache constraint is satisfied. The
	// comparer skips fees/total_rewards comparison when the Koios value is "".
	var fees, totalRewards string
	if info.Fees != nil {
		fees = *info.Fees
	}
	if info.TotalRewards != nil {
		totalRewards = *info.TotalRewards
	}
	outSum := strOrEmpty(info.OutSum)
	avgBlkReward := strOrEmpty(info.AvgBlkReward)

	// 1b. Fetch /totals — a single extra request, so fetched sequentially
	// rather than added to the per-pool worker pool below. Any failure aborts
	// the epoch the same way an epoch_info failure does, rather than caching
	// epoch_info/pool rows with a permanently missing totals row.
	totalsResp, err := koios.GetTotals(ctx, epoch)
	if err != nil {
		return 0, classifyFetchErr(fmt.Errorf("get totals: %w", err))
	}

	// 1c. Fetch /epoch_params — the per-epoch protocol parameters.
	// Another single sequential request, treated exactly like
	// /totals above: any failure aborts the epoch rather than caching
	// epoch_info and pool rows with a permanently missing parameter row.
	paramsResp, err := koios.GetEpochParams(ctx, epoch)
	if err != nil {
		return 0, classifyFetchErr(fmt.Errorf("get epoch params: %w", err))
	}

	now := time.Now()

	// The parameter row is committed BEFORE CommitEpochData, not inside it.
	// CommitEpochData advances koios_epoch_info.fetched_at, which is the
	// freshness marker GetEpochsNeedingCheck compares against; writing the
	// parameters first means a process killed between the two writes leaves
	// the epoch looking unfetched and it is simply re-fetched. Committing
	// them after would advance fetched_at with no parameter row behind it.
	if err := cache.UpsertEpochParams(
		EpochParamsFromKoios(network, epoch, paramsResp, now),
	); err != nil {
		return 0, fmt.Errorf("commit epoch params: %w", err)
	}

	// 1d. Skip pools that could not possibly have any history yet this
	// epoch — cuts wasted requests substantially on early epochs, when most
	// of the network's ever-registered pools (firstActiveEpochs is hoisted
	// once for the whole historical pool set) don't exist yet.
	activePoolIDs := poolIDs
	if len(firstActiveEpochs) > 0 {
		activePoolIDs = make([]string, 0, len(poolIDs))
		for _, id := range poolIDs {
			if first, ok := firstActiveEpochs[id]; ok && epoch < first {
				continue
			}
			activePoolIDs = append(activePoolIDs, id)
		}
	}

	// 2. Fetch per-pool epoch history rows in parallel.
	// Pool rows are accumulated in memory and written atomically at the end so
	// that a force-refresh or partial failure cannot leave a mixed old+new set
	// in the cache for this epoch.
	poolSem := make(chan struct{}, 5)
	var poolWg sync.WaitGroup
	// poolErrMu guards poolErr. A mutex (rather than a buffered channel) is
	// used so a permanent error can never be lost to a same-instant transient
	// one: whichever goroutine takes the lock next always applies the "a
	// permanent error always wins" rule below instead of racing for a single
	// buffer slot.
	var poolErrMu sync.Mutex
	var poolErr error
	pendingPoolIDs, completedPools := poolState.pending(activePoolIDs)
	var poolsDone atomic.Int64
	poolsDone.Store(int64(completedPools))
	poolTotal := len(activePoolIDs)

	// poolCtx is cancelled the moment any pool request hits a permanent
	// (non-retryable) error, so a quota/auth failure stops the loop below from
	// scheduling every remaining pool as a doomed request. Deriving from ctx
	// means an outer Fetch-level cancellation (a permanent error in another
	// epoch) also stops this loop, while the ctx.Err() check after
	// poolWg.Wait() below still inspects the original ctx so a locally
	// triggered poolCancel is never confused with real caller cancellation.
	poolCtx, poolCancel := context.WithCancel(ctx)
	defer poolCancel()

	// A single epoch can require a request per pool (up to ~1200 on preview),
	// so surface progress mid-epoch rather than only after it fully commits.
	poolProgressDone := make(chan struct{})
	var poolProgressWg sync.WaitGroup
	poolProgressWg.Go(func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				logger.Info("koiosparity: epoch pool fetch progress",
					"network", network,
					"epoch", epoch,
					"pools_done", poolsDone.Load(),
					"pools_total", poolTotal,
				)
			case <-poolProgressDone:
				return
			}
		}
	})

	// Use a labeled break so that on cancellation we stop spawning new workers
	// but still drain already-started goroutines via poolWg.Wait() below.
	// An early return here would let running goroutines race poolRows after
	// the caller proceeds.
outer:
	for _, poolID := range pendingPoolIDs {
		select {
		case <-poolCtx.Done():
			break outer
		case poolSem <- struct{}{}:
		}

		poolWg.Add(1)
		go func(id string) {
			defer poolWg.Done()
			defer func() { <-poolSem }()

			item, histErr := koios.GetPoolEpochHistory(poolCtx, id, epoch)
			if histErr != nil {
				wrapped := fmt.Errorf("pool %s history: %w", id, histErr)
				isPermanent := errors.Is(histErr, ErrKoiosPermanent)
				poolErrMu.Lock()
				// A permanent error always wins so a concurrent transient
				// error can never mask the reason scheduling stopped.
				if poolErr == nil || (isPermanent && !errors.Is(poolErr, ErrKoiosPermanent)) {
					poolErr = wrapped
				}
				poolErrMu.Unlock()
				if isPermanent {
					// Stop scheduling further pools for this epoch — retrying
					// or continuing through the rest of the pool set cannot
					// succeed once auth/quota has failed.
					poolCancel()
				}
				return
			}
			if item == nil {
				poolState.store(id, nil)
				poolsDone.Add(1)
				return // Pool wasn't active this epoch.
			}

			row := PoolEpochFromKoiosHistoryItem(network, epoch, id, item, now)
			poolState.store(id, &row)
			poolsDone.Add(1)
		}(poolID)
	}

	poolWg.Wait() // always drain started goroutines before returning
	close(poolProgressDone)
	poolProgressWg.Wait()

	// If context was cancelled, report that rather than any pool error.
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}

	poolErrMu.Lock()
	err = poolErr
	poolErrMu.Unlock()
	if err != nil {
		return 0, classifyFetchErr(err)
	}
	poolRows, err := poolState.rows(activePoolIDs)
	if err != nil {
		return 0, err
	}

	// 3. Commit pool rows and epoch info atomically.
	//
	// CommitEpochData deletes the old pool set, batch-inserts the new one,
	// and upserts epoch info — all in one transaction. This ensures the
	// freshness marker (fetched_at) is never left stale relative to the
	// pool rows, which would suppress the automatic recheck.
	if err := cache.CommitEpochData(KoiosEpochInfo{
		Network:        network,
		Epoch:          epoch,
		ActiveStake:    activeStake,
		Fees:           fees,
		TotalRewards:   totalRewards,
		EpochEndTime:   epochEndTime,
		Era:            info.Era,
		OutSum:         outSum,
		TxCount:        info.TxCount,
		BlkCount:       info.BlkCount,
		EpochStartTime: unixTime(info.StartTime),
		FirstBlockTime: unixTime(info.FirstBlockTime),
		LastBlockTime:  unixTime(info.LastBlockTime),
		AvgBlkReward:   avgBlkReward,
		FetchedAt:      now,
	}, poolRows, &KoiosTotals{
		Treasury:           totalsResp.Treasury,
		Reserves:           totalsResp.Reserves,
		Fees:               totalsResp.Fees,
		Reward:             totalsResp.Reward,
		Circulation:        totalsResp.Circulation,
		Supply:             totalsResp.Supply,
		DepositsStake:      totalsResp.DepositsStake,
		DepositsDRep:       totalsResp.DepositsDRep,
		DepositsProposal:   totalsResp.DepositsProposal,
		TreasuryDonation:   totalsResp.TreasuryDonation,
		TreasuryWithdrawal: totalsResp.TreasuryWithdrawal,
		ReservesWithdrawal: totalsResp.ReservesWithdrawal,
		FetchedAt:          now,
	}); err != nil {
		if invalidateErr := cache.DeleteEpochParams(network, epoch); invalidateErr != nil {
			return 0, fmt.Errorf(
				"commit epoch: %w; invalidate params: %w",
				err,
				invalidateErr,
			)
		}
		return 0, fmt.Errorf("commit epoch: %w", err)
	}

	return len(poolRows), nil
}

// unixTime converts a Koios Unix-seconds timestamp to a UTC time.Time, leaving
// it as the zero value when Koios reports 0 (unset/unknown) rather than
// producing the 1970-01-01 epoch, which would be misleading for "unknown".
func unixTime(sec int64) time.Time {
	if sec == 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0).UTC()
}

// FetchEpochParams fetches and commits the /epoch_params row for one epoch.
// Exported for the in-process Observer, which backfills parameters
// independently of the pool-level fetch.
func FetchEpochParams(
	ctx context.Context,
	koios *KoiosClient,
	cache *Cache,
	network string,
	epoch uint64,
) error {
	return fetchEpochParamsOnly(ctx, koios, cache, network, epoch)
}

// fetchEpochParamsOnly fetches and commits just the /epoch_params row for an
// epoch whose pool-level data is already cached and fresh.
//
// It deliberately does not touch koios_epoch_info.fetched_at. That column is
// the freshness marker for pool-level data, which this did not refetch, so
// advancing it would claim a freshness this call has not established.
func fetchEpochParamsOnly(
	ctx context.Context,
	koios *KoiosClient,
	cache *Cache,
	network string,
	epoch uint64,
) error {
	paramsResp, err := koios.GetEpochParams(ctx, epoch)
	if err != nil {
		return classifyFetchErr(fmt.Errorf("get epoch params: %w", err))
	}
	if err := cache.UpsertEpochParams(
		EpochParamsFromKoios(network, epoch, paramsResp, time.Now().UTC()),
	); err != nil {
		return fmt.Errorf("commit epoch params: %w", err)
	}
	return nil
}

// PoolEpochFromKoiosHistoryItem flattens one /pool_history entry for
// poolBech32 at epoch into the cache row -- the same fetchEpoch used to build
// every koios_pool_epoch row, pulled out so a second caller can build an
// identical row from its own GetPoolEpochHistory call.
//
// item.EpochNo is deliberately not trusted for the row's own Epoch field:
// epoch (the value fetchEpoch/the caller actually requested) is used
// instead, matching this function's own prior inline form.
//
// Exported so internal/nodeparity's Koios-backed comparison
// can build the same row shape a
// koios_pool_epoch-backed cache lookup would return, directly from a live
// GetPoolEpochHistory call, without going through this package's own fetch
// path -- the same convention EpochParamsFromKoios already follows for
// koios_epoch_params.
func PoolEpochFromKoiosHistoryItem(
	network string,
	epoch uint64,
	poolBech32 string,
	item *KoiosPoolHistoryItem,
	now time.Time,
) KoiosPoolEpoch {
	if item == nil {
		return KoiosPoolEpoch{
			Network:    network,
			Epoch:      epoch,
			PoolBech32: poolBech32,
			FetchedAt:  now,
		}
	}
	var margin, activeStakePct string
	if item.Margin != nil {
		// Format without trailing zeros so "0.100" and "0.1" compare equally
		// after Rat normalisation in ComparePoolEpoch.
		margin = strconv.FormatFloat(*item.Margin, 'g', -1, 64)
	}
	if item.ActiveStakePct != nil {
		activeStakePct = strconv.FormatFloat(*item.ActiveStakePct, 'g', -1, 64)
	}
	return KoiosPoolEpoch{
		Network:        network,
		Epoch:          epoch,
		PoolBech32:     poolBech32,
		ActiveStake:    item.ActiveStake,
		BlockCnt:       item.BlockCnt,
		Delegators:     item.DelegatorCnt,
		Margin:         margin,
		FixedCost:      item.FixedCost,
		PoolFees:       item.PoolFees,
		DelegRewards:   item.DelegRewards,
		MemberRewards:  strOrEmpty(item.MemberRewards),
		ActiveStakePct: activeStakePct,
		SaturationPct:  strconv.FormatFloat(item.SaturationPct, 'g', -1, 64),
		EpochRos:       strconv.FormatFloat(item.EpochRos, 'g', -1, 64),
		FetchedAt:      now,
	}
}

// EpochParamsFromKoios flattens a /epoch_params response into the cache row.
//
// Every value is carried across as the literal text Koios published — a
// json.Number keeps its own digits, so "7.21e-05" is stored exactly as sent
// with no float round-trip — and a null becomes "", which
// CompareEpochProtocolParams reads as "this era does not define this
// parameter" rather than as zero.
//
// Exported so internal/nodeparity's Koios-backed comparison
// can build the same row shape
// CompareEpochProtocolParams expects directly from a live GetEpochParams
// call, without going through this package's own cache.
func EpochParamsFromKoios(
	network string,
	epoch uint64,
	resp *KoiosEpochParamsResp,
	now time.Time,
) KoiosEpochParams {
	if resp == nil {
		return KoiosEpochParams{Network: network, Epoch: epoch, FetchedAt: now}
	}
	return KoiosEpochParams{
		Network:              network,
		Epoch:                epoch,
		Era:                  resp.Era,
		MinFeeA:              numOrEmpty(resp.MinFeeA),
		MinFeeB:              numOrEmpty(resp.MinFeeB),
		MaxBlockBodySize:     numOrEmpty(resp.MaxBlockSize),
		MaxTxSize:            numOrEmpty(resp.MaxTxSize),
		MaxBlockHeaderSize:   numOrEmpty(resp.MaxBhSize),
		KeyDeposit:           strOrEmpty(resp.KeyDeposit),
		PoolDeposit:          strOrEmpty(resp.PoolDeposit),
		MaxEpoch:             numOrEmpty(resp.MaxEpoch),
		NOpt:                 numOrEmpty(resp.OptimalPoolCount),
		A0:                   numOrEmpty(resp.Influence),
		Rho:                  numOrEmpty(resp.MonetaryExpandRate),
		Tau:                  numOrEmpty(resp.TreasuryGrowthRate),
		ProtocolMajor:        numOrEmpty(resp.ProtocolMajor),
		ProtocolMinor:        numOrEmpty(resp.ProtocolMinor),
		MinPoolCost:          strOrEmpty(resp.MinPoolCost),
		PriceMem:             numOrEmpty(resp.PriceMem),
		PriceStep:            numOrEmpty(resp.PriceStep),
		MaxTxExMem:           numOrEmpty(resp.MaxTxExMem),
		MaxTxExSteps:         numOrEmpty(resp.MaxTxExSteps),
		MaxBlockExMem:        numOrEmpty(resp.MaxBlockExMem),
		MaxBlockExSteps:      numOrEmpty(resp.MaxBlockExSteps),
		MaxValueSize:         numOrEmpty(resp.MaxValSize),
		CollateralPercentage: numOrEmpty(resp.CollateralPercent),
		MaxCollateralInputs:  numOrEmpty(resp.MaxCollateralInputs),
		CostModels:           canonicalCostModels(resp.CostModels),
		Decentralisation:     numOrEmpty(resp.Decentralisation),
		MinUtxoValue:         strOrEmpty(resp.MinUtxoValue),
		CoinsPerUtxoSize:     strOrEmpty(resp.CoinsPerUtxoSize),
		FetchedAt:            now,
	}
}

// canonicalCostModels renders Koios's cost models as canonical JSON for the
// cache: encoding/json sorts map keys, so the same models always produce the
// same text and a cached row can be compared or diffed without re-parsing
// order-sensitivity into it. "" when Koios published none (every pre-Alonzo
// era), which CompareEpochProtocolParams reads as "this era prices no
// scripts".
//
// A marshal failure is impossible for map[string][]int64, but is turned into
// a deliberately unparseable marker rather than "" so it can never be
// mistaken for "Koios published no cost models" and quietly skip the
// comparison.
func canonicalCostModels(models map[string][]int64) string {
	if len(models) == 0 {
		return ""
	}
	encoded, err := json.Marshal(models)
	if err != nil {
		return "unparseable: " + err.Error()
	}
	return string(encoded)
}

// numOrEmpty dereferences a nullable Koios JSON number, preserving its
// literal text (json.Number) so no decimal or exponent value is ever routed
// through a float64. Returns "" when Koios published null.
func numOrEmpty(n *json.Number) string {
	if n == nil {
		return ""
	}
	return n.String()
}

// strOrEmpty dereferences a nullable Koios string field, returning "" when nil.
func strOrEmpty(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
