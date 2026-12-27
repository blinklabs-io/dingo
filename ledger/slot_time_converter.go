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
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// ErrBeforeGenesis is returned by TimeToSlot when the given time is before
// the chain's genesis start. The caller should wait until genesis.
var ErrBeforeGenesis = errors.New("time is before genesis start")

// operationalWindow is the minimum tolerance for the near-now fallbacks. Eras
// with a longer slot length widen it (see withinOperationalWindow).
const operationalWindow = 5 * time.Second

// SlotTimeConverterDeps supplies the accessors a SlotTimeConverter needs to
// convert between slots and wall-clock time. LedgerState remains the source
// of truth for era history (the consensus snapshot) and genesis config; the
// converter depends on them only through this narrow set of read-only
// callbacks, so it never reaches back into LedgerState's locking or working
// state directly.
type SlotTimeConverterDeps struct {
	// HardForkSummary returns the current hardfork.Summary describing era
	// history, or an error when it cannot be built (e.g. no epochs known
	// yet). The current era's forecast horizon is measured from
	// max(the published tip slot, horizonAnchorSlot); 0 accepts the
	// published tip.
	HardForkSummary func(horizonAnchorSlot uint64) (*hardfork.Summary, error)
	// ShelleyGenesis returns the Shelley genesis config, or nil if it has
	// not been loaded.
	ShelleyGenesis func() *shelley.ShelleyGenesis
	// EpochCache returns the current epoch cache snapshot, most-recent-last.
	EpochCache func() []models.Epoch
}

// SlotTimeConverter converts between Cardano slots and wall-clock time.
//
// Era-boundary math is delegated to a hardfork.Summary obtained from the
// injected HardForkSummary accessor; this type layers the operational
// near-now fallbacks on top (see withinOperationalWindow) so the slot clock
// can keep resolving the next slot boundary while the applied ledger is
// behind the wall clock (from-genesis sync, `dingo load`, restart after
// downtime).
//
// A SlotTimeConverter holds no lock of its own: era history and genesis are
// read fresh from the injected accessors on every call, so it is safe for
// concurrent use as long as those accessors are.
type SlotTimeConverter struct {
	deps SlotTimeConverterDeps
}

// NewSlotTimeConverter creates a SlotTimeConverter with the given
// dependencies.
func NewSlotTimeConverter(deps SlotTimeConverterDeps) *SlotTimeConverter {
	return &SlotTimeConverter{deps: deps}
}

// shelleyGenesis returns the Shelley genesis config, or nil if unavailable.
func (c *SlotTimeConverter) shelleyGenesis() *shelley.ShelleyGenesis {
	if c.deps.ShelleyGenesis == nil {
		return nil
	}
	return c.deps.ShelleyGenesis()
}

// hardForkSummary returns the current hardfork.Summary, or an error if the
// dependency is unset or fails. horizonAnchorSlot moves the forecast horizon
// forward to a known applied block; 0 keeps the published tip.
func (c *SlotTimeConverter) hardForkSummary(
	horizonAnchorSlot uint64,
) (*hardfork.Summary, error) {
	if c.deps.HardForkSummary == nil {
		return nil, errors.New("ledger: no hardfork summary source configured")
	}
	return c.deps.HardForkSummary(horizonAnchorSlot)
}

// epochCache returns the current epoch cache snapshot, or nil if the
// dependency is unset.
func (c *SlotTimeConverter) epochCache() []models.Epoch {
	if c.deps.EpochCache == nil {
		return nil
	}
	return c.deps.EpochCache()
}

// slotToTimePrelude applies the checks every slot-to-time conversion shares: a
// slot outside time.Duration's range, a missing genesis, and slot 0, which is
// SystemStart by definition and needs no summary. It reports whether it
// answered, so callers can proceed to the summary when it did not.
func (c *SlotTimeConverter) slotToTimePrelude(
	slot uint64,
) (time.Time, bool, error) {
	if slot > math.MaxInt64 {
		return time.Time{}, true,
			errors.New("slot is larger than time.Duration")
	}
	shelleyGenesis := c.shelleyGenesis()
	if shelleyGenesis == nil {
		return time.Time{}, true, errors.New("could not get genesis config")
	}
	if slot == 0 {
		return shelleyGenesis.SystemStart, true, nil
	}
	return time.Time{}, false, nil
}

// SlotToTime returns the wall-clock start time of the given slot.
//
// Slot 0 always maps to Shelley genesis SystemStart, regardless of whether
// the epoch cache is populated. Other slots are resolved via the
// hardfork.Summary built from the current epoch cache. The current era can be
// projected only through its configured safe-zone horizon.
func (c *SlotTimeConverter) SlotToTime(slot uint64) (time.Time, error) {
	if when, handled, err := c.slotToTimePrelude(slot); handled {
		return when, err
	}
	epochCache := c.epochCache()
	sum, err := c.hardForkSummary(0)
	if err != nil {
		// A summary that cannot be BUILT is a different failure from a slot
		// past the forecast horizon: the era shape or genesis it needs is
		// unavailable, and no slot at all can be converted through it. A slot
		// the epoch cache already covers is not a forecast, so answer it from
		// the cache as SlotToEpoch does, rather than stalling the slot clock
		// (ledger/slot_clock.go) in its 100ms error-retry loop over a slot
		// whose era parameters are already known.
		shelleyGenesis := c.shelleyGenesis()
		if shelleyGenesis == nil {
			return time.Time{}, err
		}
		if when, ok := cachedSlotTime(
			shelleyGenesis.SystemStart,
			epochCache,
			slot,
		); ok {
			return when, nil
		}
		// Past the cache there are no era parameters to read, so fall back to
		// the genesis slot length for near-now slots only -- the same bound,
		// and the same inverse, as TimeToSlot's nearNowSlot fallback on this
		// branch. Arbitrary slots stay unanswered.
		if when, ok := genesisSlotTime(shelleyGenesis, slot); ok &&
			isNearNow(time.Now(), when) {
			return when, nil
		}
		return time.Time{}, err
	}
	when, sumErr := sum.SlotToTime(slot)
	if sumErr != nil {
		// The operational slot clock converts the next wall-clock slot on
		// every tick. While the applied ledger is far behind the wall clock
		// (from-genesis sync, `dingo load`, restart after downtime) that slot
		// is past the forecast horizon by definition, and the bounded Summary
		// is the wrong instrument: this is wall-clock arithmetic, not a
		// consensus forecast. Without this the clock cannot resolve the next
		// slot boundary, so it logs an error and retries every 100ms for the
		// whole catch-up instead of ticking.
		//
		// Mirrors the current-era extrapolation TimeToSlot already applies for
		// the same reason, and is gated the same way: only a slot whose
		// extrapolated time is near now qualifies, so arbitrary future slots
		// and the bounded Summary used by header validation are unaffected.
		if errors.Is(sumErr, hardfork.ErrPastHorizon) {
			if extrapolated, ok := currentEraTimeAtSlot(
				sum,
				epochCache,
				slot,
			); ok &&
				withinOperationalWindow(
					time.Now(),
					extrapolated,
					currentEraSlotLength(sum, epochCache),
				) {
				return extrapolated, nil
			}
		}
		return time.Time{}, sumErr
	}
	return when, nil
}

// SlotToTimeWithHorizonFrom converts a slot with the forecast horizon measured
// from horizonAnchorSlot rather than from the published tip, and keeps the
// horizon: a slot past the anchored bound still returns hardfork.ErrPastHorizon.
//
// Transaction validation needs this. Building a Plutus script context converts
// the transaction's validity interval to POSIX time, and from Babbage on
// cardano-ledger fails the transaction when that translation is refused
// (TimeTranslationPastHorizon, eras/alonzo/impl Cardano.Ledger.Alonzo.Plutus.TxInfo),
// so the bound itself is consensus-relevant and must stay. Alonzo extends it
// linearly instead; see SlotToTimeExtendedFrom. What diverged was the
// horizon's input: the published tip advances only when a whole block batch
// commits, while the reference measures the safe zone from the applied block's
// immediate predecessor. applySafeZone snaps up to an epoch boundary, so a tip
// trailing by a single block can cost a full epoch of horizon and reject a
// canonical block.
//
// The near-now extrapolation SlotToTime applies is deliberately absent: it
// exists so the operational slot clock can tick while the ledger is behind the
// wall clock, and transaction validation must answer from era history alone.
func (c *SlotTimeConverter) SlotToTimeWithHorizonFrom(
	horizonAnchorSlot uint64,
	slot uint64,
) (time.Time, error) {
	if when, handled, err := c.slotToTimePrelude(slot); handled {
		return when, err
	}
	sum, err := c.hardForkSummary(horizonAnchorSlot)
	if err != nil {
		return time.Time{}, err
	}
	return sum.SlotToTime(slot)
}

// SlotToTimeExtendedFrom converts a slot the way the ledger rules do when they
// validate a transaction at basisSlot: through the era history anchored at
// horizonAnchorSlot, linearly extended past basisSlot.
//
// cardano-ledger wraps the HFC epoch info in unsafeLinearExtendEpochInfo
// (cardano-slotting Cardano.Slotting.EpochInfo.Extend) with the slot being
// validated as the basis for the UTXO rule's OutsideForecast check
// (Cardano.Ledger.Alonzo.Rules.Utxo.validateOutsideForecast) and, in the
// Alonzo era only, for every Plutus script context
// (Cardano.Ledger.Alonzo.Rules.Ledgers and the mempool applyTx in
// Cardano.Ledger.Alonzo, through mkStAnnTx). A slot at or before the basis is
// answered by the underlying epoch info. A later slot is the basis time plus
// one basis slot length per slot, however far past the forecast horizon it
// lies, so a validity interval's upper bound is never refused for being past
// the horizon. Only a basis the underlying epoch info cannot translate fails.
//
// Only an Alonzo view converts through this (LedgerView.extendForecastFrom).
// From Babbage on the reference's OutsideForecast check still extends, so it
// cannot fail, but the Plutus script context is built through the bounded
// epoch info: an upper bound at the horizon, which is exclusive, fails
// translation and the UTXOS rule rejects the transaction with a
// BadTranslation (TimeTranslationPastHorizon), while a bound one slot earlier
// translates. Later views stay bounded, so they reject and accept the same
// transactions, but they report the rejection as OutsideForecast, which is
// also what the Amaru ledger conformance corpus expects. The node's
// TimeTranslationPastHorizon carries the text of the HFC PastHorizonException,
// call stack included, so that report could not be reproduced.
//
// The reference computes in unbounded precision, and a Plutus POSIXTime is an
// unbounded Integer of milliseconds. The script context receives this time as
// time.Time.UnixMilli, an int64, so a result whose POSIX milliseconds do not
// fit in int64 returns hardfork.ErrDurationOverflow rather than a time the
// context would wrap around to an unrelated value. That refusal is the only
// one here the reference lacks.
func (c *SlotTimeConverter) SlotToTimeExtendedFrom(
	horizonAnchorSlot uint64,
	basisSlot uint64,
	slot uint64,
) (time.Time, error) {
	if slot <= basisSlot {
		return c.SlotToTimeWithHorizonFrom(horizonAnchorSlot, slot)
	}
	basisTime, err := c.SlotToTimeWithHorizonFrom(horizonAnchorSlot, basisSlot)
	if err != nil {
		return time.Time{}, err
	}
	sum, err := c.hardForkSummary(horizonAnchorSlot)
	if err != nil {
		return time.Time{}, err
	}
	basisEpoch, err := sum.SlotToEpoch(basisSlot)
	if err != nil {
		return time.Time{}, err
	}
	if basisEpoch.SlotLength <= 0 {
		return time.Time{}, fmt.Errorf(
			"ledger: non-positive slot length %s at basis slot %d",
			basisEpoch.SlotLength,
			basisSlot,
		)
	}
	nanos := new(big.Int).Mul(
		new(big.Int).SetUint64(slot-basisSlot),
		big.NewInt(int64(basisEpoch.SlotLength)),
	)
	nanos.Add(nanos, big.NewInt(int64(basisTime.Nanosecond())))
	sec, nsec := new(big.Int).QuoRem(
		nanos,
		big.NewInt(int64(time.Second)),
		new(big.Int),
	)
	sec.Add(sec, big.NewInt(basisTime.Unix()))
	millis := new(big.Int).Mul(sec, big.NewInt(1000))
	millis.Add(
		millis,
		new(big.Int).Quo(nsec, big.NewInt(int64(time.Millisecond))),
	)
	if !millis.IsInt64() {
		return time.Time{}, fmt.Errorf(
			"%w: POSIX milliseconds of slot %d extended from basis slot %d exceed int64",
			hardfork.ErrDurationOverflow,
			slot,
			basisSlot,
		)
	}
	return time.Unix(sec.Int64(), nsec.Int64()).In(basisTime.Location()), nil
}

// TimeToSlot returns the slot containing the given wall-clock time.
//
// Returns ErrBeforeGenesis when t is before SystemStart. Near-now calls used by
// the operational slot clock retain current-era extrapolation when the ledger
// is empty or behind the HFC forecast horizon; arbitrary time queries remain
// bounded.
func (c *SlotTimeConverter) TimeToSlot(t time.Time) (uint64, error) {
	shelleyGenesis := c.shelleyGenesis()
	if shelleyGenesis == nil {
		return 0, errors.New("could not get genesis config")
	}
	if t.Before(shelleyGenesis.SystemStart) {
		return 0, ErrBeforeGenesis
	}
	sum, err := c.hardForkSummary(0)
	if err != nil {
		now := time.Now()
		if isNearNow(now, t) {
			return nearNowSlot(shelleyGenesis, now), nil
		}
		return 0, fmt.Errorf("time not found in known epochs: %w", err)
	}
	epochCache := c.epochCache()
	slot, sumErr := sum.TimeToSlot(t)
	if sumErr != nil {
		// CurrentSlot drives operational timing while a node catches up after
		// downtime. Preserve its legacy current-era extrapolation without
		// weakening the bounded Summary used by header validation and arbitrary
		// time queries.
		// Same slot-length-aware window as SlotToTime: these two are inverses,
		// so a fixed tolerance here would reject the very boundary time
		// SlotToTime just handed out on an era with slots longer than it.
		if errors.Is(sumErr, hardfork.ErrPastHorizon) &&
			withinOperationalWindow(
				time.Now(),
				t,
				currentEraSlotLength(sum, epochCache),
			) {
			if currentSlot, ok := currentEraSlotAtTime(
				sum,
				epochCache,
				t,
			); ok {
				return currentSlot, nil
			}
		}
		return 0, fmt.Errorf("time not found in known epochs: %w", sumErr)
	}
	return slot, nil
}

// SlotToEpoch returns the epoch containing the given slot.
//
// Slots within the known epoch cache resolve to the cached epoch's parameters;
// slots past the cache are projected using the current era's parameters only
// through the configured safe-zone horizon. Returns an error for an empty
// cache or for slots outside that range.
func (c *SlotTimeConverter) SlotToEpoch(slot uint64) (models.Epoch, error) {
	cache := c.epochCache()
	for _, cachedEpoch := range slices.Backward(cache) {
		if slot >= cachedEpoch.StartSlot &&
			slot < cachedEpoch.StartSlot+uint64(cachedEpoch.LengthInSlots) {
			return epochBoundaryInfo(cachedEpoch), nil
		}
	}
	if len(cache) > 0 && slot < cache[0].StartSlot {
		return models.Epoch{}, fmt.Errorf(
			"slot is outside the known epoch range: %w",
			hardfork.ErrPastHorizon,
		)
	}
	sum, err := c.hardForkSummary(0)
	if err != nil {
		return models.Epoch{}, errors.New("no epochs in cache")
	}
	info, err := sum.SlotToEpoch(slot)
	if err != nil {
		if errors.Is(err, hardfork.ErrPastHorizon) {
			return models.Epoch{}, fmt.Errorf(
				"slot is outside the known epoch range: %w",
				err,
			)
		}
		return models.Epoch{}, err
	}
	return models.Epoch{
		EpochId:   info.Epoch,
		StartSlot: info.StartSlot,
		EraId:     info.EraID,
		// info.SlotLength is a positive, protocol-bounded duration; the
		// millisecond quotient fits in uint.
		// #nosec G115
		SlotLength:    uint(info.SlotLength / time.Millisecond),
		LengthInSlots: uint(info.LengthInSlots),
		// Nonce stays nil: unknown for projected epochs, and callers must
		// consult the DB for the persisted nonce of known epochs.
	}, nil
}

// EpochInfo returns boundary information for the given epoch.
//
// Epochs within the known epoch cache resolve to cached-era parameters; epochs
// past the cache are projected using the current era's parameters only through
// the configured safe-zone horizon. Returns an error for an empty cache or for
// epochs outside that range.
func (c *SlotTimeConverter) EpochInfo(epoch uint64) (models.Epoch, error) {
	cache := c.epochCache()
	for _, cachedEpoch := range slices.Backward(cache) {
		if cachedEpoch.EpochId == epoch {
			return epochBoundaryInfo(cachedEpoch), nil
		}
	}

	sum, err := c.hardForkSummary(0)
	if err != nil {
		return models.Epoch{}, errors.New("no epochs in cache")
	}
	info, err := sum.EpochInfo(epoch)
	if err != nil {
		if errors.Is(err, hardfork.ErrPastHorizon) {
			return models.Epoch{}, fmt.Errorf(
				"epoch is outside the known epoch range: %w",
				err,
			)
		}
		return models.Epoch{}, err
	}
	return models.Epoch{
		EpochId:   info.Epoch,
		StartSlot: info.StartSlot,
		EraId:     info.EraID,
		// info.SlotLength is a positive, protocol-bounded duration.
		// #nosec G115
		SlotLength: uint(info.SlotLength / time.Millisecond),
		// info.LengthInSlots is protocol-bounded and persisted as uint.
		// #nosec G115
		LengthInSlots: uint(info.LengthInSlots),
	}, nil
}

// shelleySlotLength returns the Shelley-era slot length as a duration, or 0 if
// the genesis is unavailable. The Shelley slot length governs every
// post-Shelley era (including Dijkstra), so it is the unit for converting the
// slot-denominated Leios pipeline windows (CIP-0164) to wall-clock waits.
func (c *SlotTimeConverter) shelleySlotLength() time.Duration {
	slotLenMs := shelleySlotLengthMs(c.shelleyGenesis())
	// slotLenMs is a small, protocol-bounded slot length in milliseconds.
	// #nosec G115
	return time.Duration(slotLenMs) * time.Millisecond
}

// EndorserBlockWaitDuration returns the wall-clock window corresponding to
// waitSlots slots at the Shelley-era slot length, or 0 when waitSlots is 0 or
// the slot length is unknown.
func (c *SlotTimeConverter) EndorserBlockWaitDuration(
	waitSlots uint64,
) time.Duration {
	if waitSlots == 0 {
		return 0
	}
	slotLen := c.shelleySlotLength()
	if slotLen <= 0 {
		return 0
	}
	// Keep the multiplication inside time.Duration's range; a configured
	// waitSlots large enough to overflow is a misconfiguration, so disable
	// the wait rather than return a wrapped (possibly negative) duration.
	if waitSlots > uint64(math.MaxInt64)/uint64(slotLen) {
		return 0
	}
	// waitSlots is now bounded above, so the conversion cannot overflow.
	// #nosec G115
	return time.Duration(waitSlots) * slotLen
}

func epochBoundaryInfo(epoch models.Epoch) models.Epoch {
	return models.Epoch{
		EpochId:       epoch.EpochId,
		StartSlot:     epoch.StartSlot,
		EraId:         epoch.EraId,
		SlotLength:    epoch.SlotLength,
		LengthInSlots: epoch.LengthInSlots,
	}
}

// isNearNow reports whether t is within the operational window of now.
func isNearNow(now, t time.Time) bool {
	return withinOperationalWindow(now, t, 0)
}

// withinOperationalWindow reports whether t is close enough to now to be an
// operational timing query rather than an arbitrary one.
//
// The tolerance is at least operationalWindow but never less than one slot
// length, because the slot clock's purpose is to resolve the *next* slot
// boundary: that time is up to one slot length in the future, so a fixed 5s
// window would reject it on any era with longer slots (Byron is 20s in real
// Cardano shapes) and drop the clock back into the error-retry loop this
// fallback exists to avoid. Times many slot lengths away are still rejected in
// both directions.
func withinOperationalWindow(
	now, t time.Time,
	slotLength time.Duration,
) bool {
	// One slot length covers the clock's next-boundary query exactly; the extra
	// operationalWindow keeps the comparison off that exact edge and absorbs
	// scheduling jitter between computing the slot and checking the window.
	tolerance := operationalWindow
	if slotLength > 0 {
		tolerance = slotLength + operationalWindow
	}
	// now.Sub(t) is negative for future times. Guard both directions so
	// arbitrary future times do not match the operational fallback.
	d := now.Sub(t)
	return d >= -tolerance && d < tolerance
}

// cachedSlotTime returns the wall-clock start time of a slot covered by the
// epoch cache, computed from the cache alone. It reports false for a slot the
// cache does not cover, and for a cache it cannot walk contiguously.
//
// The relative-time origin is the first cached entry's StartSlot, which is the
// same anchor hardForkSummaryAnchoredAt uses when it turns the cache into era
// summaries, so a slot answered here gets the time the summary would have
// returned for it. Accumulating per epoch rather than per era is equivalent
// under the constant-params-within-an-era assumption that builder already
// documents.
func cachedSlotTime(
	systemStart time.Time,
	cache []models.Epoch,
	slot uint64,
) (time.Time, bool) {
	if len(cache) == 0 || slot < cache[0].StartSlot {
		return time.Time{}, false
	}
	relTime := time.Duration(0)
	for index, epoch := range cache {
		if epoch.LengthInSlots == 0 || epoch.SlotLength == 0 {
			return time.Time{}, false
		}
		// LengthInSlots and SlotLength are protocol-bounded uints.
		// #nosec G115
		slotLength := time.Duration(epoch.SlotLength) * time.Millisecond
		length := uint64(epoch.LengthInSlots)
		if index > 0 &&
			epoch.StartSlot != cache[index-1].StartSlot+
				uint64(cache[index-1].LengthInSlots) {
			// A gap or overlap means the accumulated relative time no longer
			// corresponds to this entry's StartSlot. Refuse rather than
			// return a time derived from a different span of slots.
			return time.Time{}, false
		}
		if slot < epoch.StartSlot+length {
			return addRelativeTime(
				systemStart,
				relTime,
				slot-epoch.StartSlot,
				slotLength,
			)
		}
		next, ok := addDuration(relTime, length, slotLength)
		if !ok {
			return time.Time{}, false
		}
		relTime = next
	}
	return time.Time{}, false
}

// genesisSlotTime extrapolates a slot's start time from the Shelley genesis
// slot length alone. It is the exact inverse of nearNowSlot and carries the
// same caveat: it ignores era history, so callers must restrict it to
// operational near-now timing.
func genesisSlotTime(
	sg *shelley.ShelleyGenesis,
	slot uint64,
) (time.Time, bool) {
	slotLenMs := shelleySlotLengthMs(sg)
	if slotLenMs == 0 {
		return time.Time{}, false
	}
	// slotLenMs is a protocol-bounded slot length in milliseconds.
	// #nosec G115
	return addRelativeTime(
		sg.SystemStart,
		0,
		slot,
		time.Duration(slotLenMs)*time.Millisecond,
	)
}

// addRelativeTime returns systemStart + relTime + slots*slotLength, reporting
// false when the duration arithmetic would leave time.Duration's range.
func addRelativeTime(
	systemStart time.Time,
	relTime time.Duration,
	slots uint64,
	slotLength time.Duration,
) (time.Time, bool) {
	total, ok := addDuration(relTime, slots, slotLength)
	if !ok {
		return time.Time{}, false
	}
	return systemStart.Add(total), true
}

// addDuration returns base + slots*slotLength, reporting false on overflow.
func addDuration(
	base time.Duration,
	slots uint64,
	slotLength time.Duration,
) (time.Duration, bool) {
	if slotLength <= 0 || base < 0 {
		return 0, false
	}
	// Compare against the constant before converting: CodeQL accepts only a
	// constant bound as proof that the uint64-to-int64 conversion is safe.
	if slots > math.MaxInt64 {
		return 0, false
	}
	count := int64(slots)
	if count > math.MaxInt64/int64(slotLength) {
		return 0, false
	}
	span := time.Duration(count) * slotLength
	if span > math.MaxInt64-base {
		return 0, false
	}
	return base + span, true
}

// currentEraSummary returns the era currently represented by the latest
// persisted epoch-cache entry. HardForkSummary may append a forecast
// successor, so the last Summary era is not necessarily the current ledger
// era.
func currentEraSummary(
	sum *hardfork.Summary,
	epochCache []models.Epoch,
) (*hardfork.EraSummary, bool) {
	if sum == nil || len(sum.Eras) == 0 {
		return nil, false
	}
	if len(epochCache) > 0 {
		eraID := epochCache[len(epochCache)-1].EraId
		for index := len(sum.Eras) - 1; index >= 0; index-- {
			if sum.Eras[index].EraID == uint(eraID) {
				return &sum.Eras[index], true
			}
		}
		// HardForkSummary and EpochCache are resolved independently. An era
		// publication between those reads can pair an older summary with a
		// newer cache. The summary then cannot identify the cache's current
		// era, so selecting an era by position could extrapolate through a
		// hard-fork boundary with the wrong slot length. Preserve the bounded
		// Summary result until a coherent pair is observed on the next call.
		return nil, false
	}
	return &sum.Eras[len(sum.Eras)-1], true
}

// currentEraSlotLength returns the current era's slot length, or 0 when the
// summary has no era to read it from.
func currentEraSlotLength(
	sum *hardfork.Summary,
	epochCache []models.Epoch,
) time.Duration {
	current, ok := currentEraSummary(sum, epochCache)
	if !ok {
		return 0
	}
	return current.Params.SlotLength
}

func currentEraSlotAtTime(
	sum *hardfork.Summary,
	epochCache []models.Epoch,
	t time.Time,
) (uint64, bool) {
	current, ok := currentEraSummary(sum, epochCache)
	if !ok {
		return 0, false
	}
	relativeTime := t.Sub(sum.SystemStart)
	if relativeTime < current.Start.RelativeTime ||
		current.Params.SlotLength <= 0 {
		return 0, false
	}
	slotOffset := (relativeTime - current.Start.RelativeTime) /
		current.Params.SlotLength
	// slotOffset is non-negative and time.Duration-bounded.
	slotsIntoEra := uint64(slotOffset) // #nosec G115
	if slotsIntoEra > math.MaxUint64-current.Start.Slot {
		return 0, false
	}
	return current.Start.Slot + slotsIntoEra, true
}

// currentEraTimeAtSlot extrapolates a slot's wall-clock start time from the
// current era's parameters, ignoring the era's forecast horizon. It is the
// inverse of currentEraSlotAtTime and carries the same caveat: the result is
// only meaningful for operational near-now timing, because a slot past the
// horizon may in reality fall in a later era with a different slot length.
func currentEraTimeAtSlot(
	sum *hardfork.Summary,
	epochCache []models.Epoch,
	slot uint64,
) (time.Time, bool) {
	current, ok := currentEraSummary(sum, epochCache)
	if !ok {
		return time.Time{}, false
	}
	if slot < current.Start.Slot || current.Params.SlotLength <= 0 {
		return time.Time{}, false
	}
	slotsIntoEra := slot - current.Start.Slot
	// Keep the duration multiplication inside time.Duration's range.
	maxSlots := uint64(math.MaxInt64) / uint64(current.Params.SlotLength)
	if slotsIntoEra > maxSlots {
		return time.Time{}, false
	}
	// slotsIntoEra is bounded above, so the conversion cannot overflow.
	inEra := time.Duration(slotsIntoEra) * // #nosec G115
		current.Params.SlotLength
	if inEra > math.MaxInt64-current.Start.RelativeTime {
		return time.Time{}, false
	}
	return sum.SystemStart.Add(current.Start.RelativeTime + inEra), true
}

// shelleySlotLengthMs returns the Shelley genesis slot length in milliseconds,
// or 0 if the genesis is missing or malformed. Shelley genesis stores slot
// length as seconds per slot.
func shelleySlotLengthMs(sg *shelley.ShelleyGenesis) uint64 {
	if sg == nil || sg.SlotLength.Rat == nil ||
		sg.SlotLength.Num().Sign() <= 0 {
		return 0
	}
	return new(big.Int).Div(
		new(big.Int).Mul(big.NewInt(1000), sg.SlotLength.Num()),
		sg.SlotLength.Denom(),
	).Uint64()
}

// nearNowSlot estimates the current slot from the Shelley genesis slot
// length, used as a fallback when the epoch cache is empty and the caller
// asks about a time within 5s of now.
//
// now is the same wall-clock sample that TimeToSlot used to gate the fallback.
func nearNowSlot(sg *shelley.ShelleyGenesis, now time.Time) uint64 {
	slotLenMs := shelleySlotLengthMs(sg)
	if slotLenMs == 0 {
		return 0
	}
	// If SystemStart is in the future (clock skew or node started before the
	// configured genesis), elapsed is negative; don't wrap it through
	// uint64 — return 0 so callers see "genesis hasn't happened yet".
	elapsed := now.Sub(sg.SystemStart)
	if elapsed <= 0 {
		return 0
	}
	sinceStartMs := uint64(elapsed / time.Millisecond)
	return sinceStartMs / slotLenMs
}
