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

// Package leader provides Ouroboros Praos leader election functionality
// for block production. It determines which slots a stake pool is eligible
// to produce blocks based on the stake distribution snapshot.
package leader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"math/big"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/consensus"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/blinklabs-io/gouroboros/vrf"
)

// ScheduleFormatVersion identifies the in-memory and on-disk shape of a
// computed Schedule. Bump it whenever a code change alters how schedules
// are computed (e.g. the consensus mode threading added with the
// per-era TPraos/CPraos split, the epoch slot range becoming era-aware, or
// the active slot coefficient switching from a float64 approximation to the
// exact Shelley genesis rational, or finite E34 leader eligibility). Older
// persisted schedules then fail
// validatePersistedSchedule and are recomputed from scratch instead of being
// silently reused with stale assumptions. validatePersistedSchedule re-checks
// the epoch nonce and both sigma inputs but not the active slot coefficient,
// so the version bump is the only thing that retires a schedule computed with
// a different f.
const ScheduleFormatVersion = 7

// EpochSlotRange identifies the absolute slot range covered by an epoch.
// StartSlot is inclusive and SlotCount is the number of slots to evaluate.
type EpochSlotRange struct {
	StartSlot uint64
	SlotCount uint64
}

// Schedule represents the leader schedule for a stake pool in an epoch.
// It contains the slots where the pool is eligible to produce blocks.
type Schedule struct {
	FormatVersion     int                 // Snapshot of ScheduleFormatVersion at compute time
	ConsensusIdentity string              // Consensus algorithm and semantic version
	Epoch             uint64              // Epoch this schedule is for
	PoolId            lcommon.PoolKeyHash // Pool key hash
	PoolStake         uint64              // Pool's stake from active snapshot
	TotalStake        uint64              // Total active stake from active snapshot
	EpochNonce        []byte              // Epoch nonce for VRF
	EpochStartSlot    uint64              // First absolute slot in the epoch
	EpochSlotCount    uint64              // Number of slots in the epoch
	EraID             uint                // Ledger era governing the schedule
	// DistributionCommitment binds public-schedule algorithms to the whole
	// election distribution. It is empty for Praos schedules.
	DistributionCommitment []byte
	LeaderSlots            []uint64 // Slots where pool is leader, ascending-sorted

	// vrfProofs holds the post-quantum VRF proof of each leader slot, kept
	// only in memory: a proof takes far longer to compute than a slot lasts,
	// and the schedule computation has already produced every one. A schedule
	// restored from the store has none until the election proves them again.
	vrfProofs map[uint64]PrecomputedVRF

	mu sync.RWMutex
}

// PrecomputedVRF is a VRF proof and output computed ahead of its slot.
type PrecomputedVRF struct {
	Input  []byte
	Proof  []byte
	Output []byte
}

// PrecomputedVRF returns the proof computed while the schedule was built for
// slot, if the schedule holds one for exactly this VRF input.
func (s *Schedule) PrecomputedVRF(
	slot uint64,
	input []byte,
) (proof, output []byte, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, found := s.vrfProofs[slot]
	if !found || !bytes.Equal(p.Input, input) {
		return nil, nil, false
	}
	return bytes.Clone(p.Proof), bytes.Clone(p.Output), true
}

// vrfProofsSnapshot returns a copy of the schedule's precomputed VRF proofs.
func (s *Schedule) vrfProofsSnapshot() map[uint64]PrecomputedVRF {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.vrfProofs) == 0 {
		return nil
	}
	out := make(map[uint64]PrecomputedVRF, len(s.vrfProofs))
	maps.Copy(out, s.vrfProofs)
	return out
}

// adoptVRFProofs takes the proofs for the slots s leads. A lookup still checks
// the VRF input, so a proof computed under another nonce is never served.
func (s *Schedule) adoptVRFProofs(proofs map[uint64]PrecomputedVRF) {
	if len(proofs) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, slot := range s.LeaderSlots {
		if p, ok := proofs[slot]; ok {
			if s.vrfProofs == nil {
				s.vrfProofs = make(map[uint64]PrecomputedVRF)
			}
			s.vrfProofs[slot] = p
		}
	}
}

func (s *Schedule) addVRFProof(slot uint64, p PrecomputedVRF) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.vrfProofs == nil {
		s.vrfProofs = make(map[uint64]PrecomputedVRF)
	}
	s.vrfProofs[slot] = p
}

// LeaderSlots is maintained in ascending-sorted order so that
// IsLeaderForSlot can do an O(log n) binary search instead of an O(n)
// scan — relevant for high-stake pools with many leader slots per epoch.
// The invariant is upheld at every entry point that populates the slice:
//   - CalculateSchedule adds slots in ascending order, so AddLeaderSlot only
//     ever appends a value greater than the last.
//   - the schedule store's LoadSchedule re-sorts after rebuilding from a
//     persisted record, guarding against a tampered or legacy unsorted list.

// NewSchedule creates a new empty schedule for an epoch.
func NewSchedule(
	epoch uint64,
	poolId lcommon.PoolKeyHash,
	poolStake uint64,
	totalStake uint64,
	epochNonce []byte,
) *Schedule {
	return &Schedule{
		FormatVersion:     ScheduleFormatVersion,
		ConsensusIdentity: nodeconsensus.PraosIdentity,
		Epoch:             epoch,
		PoolId:            poolId,
		PoolStake:         poolStake,
		TotalStake:        totalStake,
		EpochNonce:        epochNonce,
		LeaderSlots:       make([]uint64, 0),
	}
}

// AddLeaderSlot adds a slot where this pool is the leader.
func (s *Schedule) AddLeaderSlot(slot uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LeaderSlots = append(s.LeaderSlots, slot)
}

// IsLeaderForSlot returns true if the pool is leader for the given slot.
// LeaderSlots is kept ascending-sorted (see the type doc), so this is an
// O(log n) binary search rather than an O(n) scan.
func (s *Schedule) IsLeaderForSlot(slot uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, found := slices.BinarySearch(s.LeaderSlots, slot)
	return found
}

// countLeaderSlotsBetween returns the number of leader slots in the inclusive
// range [from, to].
func (s *Schedule) countLeaderSlotsBetween(from, to uint64) uint64 {
	if s == nil || from > to {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	lo, _ := slices.BinarySearch(s.LeaderSlots, from)
	hi, found := slices.BinarySearch(s.LeaderSlots, to)
	if found {
		hi++
	}
	return uint64(hi - lo) // #nosec G115 -- hi >= lo, both within the slice
}

// SlotCount returns the number of slots where this pool is leader.
func (s *Schedule) SlotCount() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.LeaderSlots)
}

// LeaderSlotsSnapshot returns a copy of the leader slot list.
func (s *Schedule) LeaderSlotsSnapshot() []uint64 {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]uint64(nil), s.LeaderSlots...)
}

// StakeRatio returns the pool's stake as a fraction of total stake.
func (s *Schedule) StakeRatio() float64 {
	if s.TotalStake == 0 {
		return 0
	}
	return float64(s.PoolStake) / float64(s.TotalStake)
}

// Calculator computes leader schedules using VRF and stake distribution.
type Calculator struct {
	// ActiveSlotCoeffRat (f) is the exact active slot coefficient as written
	// in the Shelley genesis. When non-nil it is used verbatim and
	// ActiveSlotCoeff is ignored.
	//
	// Prefer this over ActiveSlotCoeff: finite E34 preparation must use the
	// exact genesis rational, not its binary64 approximation. Unsupported
	// positive rationals are rejected by the node-domain validation.
	ActiveSlotCoeffRat *big.Rat

	// ActiveSlotCoeff (f) determines block production rate.
	// For mainnet, f = 0.05 (5% of slots have blocks on average).
	// Used only when ActiveSlotCoeffRat is nil.
	ActiveSlotCoeff float64

	// PQ is the network's post-quantum setting. When it is enabled the
	// schedule proves each slot with the LaV VRF under PQ's public setup,
	// and the pool's VRF seed is the 32-byte LaV seed.
	PQ *pqcrypto.Config
}

// NewCalculator creates a calculator with the given protocol parameters.
func NewCalculator(activeSlotCoeff float64) *Calculator {
	return &Calculator{
		ActiveSlotCoeff: activeSlotCoeff,
	}
}

// ratOne is the upper bound of the valid active slot coefficient range.
var ratOne = big.NewRat(1, 1)

// activeSlotCoeffRat resolves the active slot coefficient to a *big.Rat for
// use with the gouroboros consensus package. The exact genesis rational is
// preferred; the float64 field is only a fallback for callers that have no
// rational available. Returns an error if the coefficient is not in the range
// (0, 1].
func (c *Calculator) activeSlotCoeffRat() (*big.Rat, error) {
	if c.ActiveSlotCoeffRat != nil {
		if c.ActiveSlotCoeffRat.Sign() <= 0 ||
			c.ActiveSlotCoeffRat.Cmp(ratOne) > 0 {
			return nil, fmt.Errorf(
				"active slot coefficient must be in (0, 1], got %s",
				c.ActiveSlotCoeffRat.RatString(),
			)
		}
		// Copy so a caller-owned genesis value can never be mutated by the
		// consensus package or by a later assignment through the same pointer.
		return new(big.Rat).Set(c.ActiveSlotCoeffRat), nil
	}
	if math.IsNaN(c.ActiveSlotCoeff) || math.IsInf(c.ActiveSlotCoeff, 0) {
		return nil, fmt.Errorf(
			"active slot coefficient is not finite: %v",
			c.ActiveSlotCoeff,
		)
	}
	if c.ActiveSlotCoeff <= 0 || c.ActiveSlotCoeff > 1 {
		return nil, fmt.Errorf(
			"active slot coefficient must be in (0, 1], got %v",
			c.ActiveSlotCoeff,
		)
	}
	r := new(big.Rat).SetFloat64(c.ActiveSlotCoeff)
	if r == nil {
		return nil, fmt.Errorf(
			"failed to convert active slot coefficient %v to rational",
			c.ActiveSlotCoeff,
		)
	}
	return r, nil
}

// CalculateSchedule computes which slots a pool leads in the given epoch.
// Cancelling ctx stops the post-quantum proving, which returns once the proofs
// already in flight finish.
//
// This uses the certified VRF to determine leader eligibility per slot.
//
// The leader check for each slot uses:
//   - Pool's relative stake (sigma = poolStake / totalStake)
//   - Active slot coefficient (f)
//   - Consensus mode (TPraos for Shelley/Allegra/Mary/Alonzo,
//     CPraos for Babbage/Conway)
//
// Each slot is checked with one immutable, prepared finite E34 predicate.
//
// The consensus mode is era-specific and MUST be passed correctly. TPraos
// and CPraos differ in two independent ways: the VRF input construction
// (TPraos folds the SeedL constant via vrf.MkSeedTPraos; CPraos uses
// vrf.MkInputVrf directly) and certified-natural derivation (TPraos uses
// the raw 512-bit output; CPraos uses BLAKE2b-256("L"||output), 256 bits).
// The modes select independent leader-slot sets for the same key+nonce, so
// computing the schedule with the wrong mode yields a leader list that
// disagrees with cardano-node's view of the same epoch. Forging at one
// of those wrongly-marked slots produces a header that cardano-node
// rejects with `OverlayFailure (VRFLeaderValueTooBig …)`, which closes
// the chainsync session and prevents the dingo-forged block from
// reaching the canonical chain.
func (c *Calculator) CalculateSchedule(
	ctx context.Context,
	epoch uint64,
	epochRange EpochSlotRange,
	poolId lcommon.PoolKeyHash,
	poolVrfSkey []byte,
	poolStake uint64,
	totalStake uint64,
	epochNonce []byte,
	mode consensus.ConsensusMode,
) (*Schedule, error) {
	if totalStake == 0 {
		return nil, errors.New("total stake cannot be zero")
	}
	if epochRange.SlotCount == 0 {
		return nil, errors.New("epoch slot count cannot be zero")
	}
	if epochRange.StartSlot > ^uint64(0)-epochRange.SlotCount {
		return nil, fmt.Errorf(
			"epoch slot range overflows uint64: start=%d count=%d",
			epochRange.StartSlot,
			epochRange.SlotCount,
		)
	}

	prove, err := c.newProver(poolVrfSkey, mode)
	if err != nil {
		return nil, err
	}

	schedule := NewSchedule(epoch, poolId, poolStake, totalStake, epochNonce)

	// Calculate epoch slot range
	epochStartSlot := epochRange.StartSlot
	epochEndSlot := epochStartSlot + epochRange.SlotCount

	activeSlotCoeff, err := c.activeSlotCoeffRat()
	if err != nil {
		return nil, fmt.Errorf("invalid active slot coefficient: %w", err)
	}

	// Prepare once for the epoch; no logarithm or cache lookup per slot.
	eligibility, err := consensus.NewLeaderEligibility(
		poolStake, totalStake, activeSlotCoeff, mode,
	)
	if err != nil {
		return nil, fmt.Errorf("prepare leader eligibility: %w", err)
	}
	// Zero-pool policy is separate from the primitive (which accepts f=1).
	// Validate nonce and the entire slot interval before returning empty.
	if poolStake == 0 {
		if _, err := vrfInputForMode(mode, epochStartSlot, epochNonce); err != nil {
			return nil, fmt.Errorf("check slot %d: %w", epochStartSlot, err)
		}
		if epochEndSlot-1 > math.MaxInt64 {
			return nil, fmt.Errorf(
				"slot %d exceeds maximum int64 value for VRF input",
				epochEndSlot-1,
			)
		}
		return schedule, nil
	}

	// A post-quantum proof takes hundreds of milliseconds to seconds, so the
	// slots are proved in parallel; a whole epoch done one slot at a time
	// would outlast the epoch.
	if c.PQ.Active() {
		leaders, err := proveLeaderSlots(
			ctx, prove, eligibility, mode,
			slotRange(epochStartSlot, epochEndSlot), epochNonce,
		)
		if err != nil {
			return nil, err
		}
		for _, slot := range slices.Sorted(maps.Keys(leaders)) {
			schedule.AddLeaderSlot(slot)
			schedule.addVRFProof(slot, leaders[slot])
		}
		return schedule, nil
	}

	for slot := epochStartSlot; slot < epochEndSlot; slot++ {
		vrfInput, err := vrfInputForMode(mode, slot, epochNonce)
		if err != nil {
			return nil, fmt.Errorf("check slot %d: %w", slot, err)
		}
		_, output, err := prove(vrfInput)
		if err != nil {
			return nil, fmt.Errorf("check slot %d: %w", slot, err)
		}
		eligible, err := eligibility.CheckVRFOutput(output)
		if err != nil {
			return nil, fmt.Errorf("check VRF leader eligibility: %w", err)
		}
		if eligible {
			schedule.AddLeaderSlot(slot)
		}
	}

	return schedule, nil
}

// vrfProver proves one VRF input. It must be safe for concurrent use.
type vrfProver func(input []byte) (proof, output []byte, err error)

// newProver returns the prover for the pool's VRF secret key seed: LaV on a
// post-quantum network, ECVRF otherwise.
func (c *Calculator) newProver(
	poolVrfSkey []byte,
	mode consensus.ConsensusMode,
) (vrfProver, error) {
	if !c.PQ.Active() {
		vrfSigner, err := consensus.NewSimpleVRFSigner(poolVrfSkey)
		if err != nil {
			return nil, fmt.Errorf("create VRF signer: %w", err)
		}
		return vrfSigner.Prove, nil
	}
	if mode != consensus.ConsensusModeCPraos {
		return nil, errors.New("post-quantum VRF requires CPraos")
	}
	if len(poolVrfSkey) != pqcrypto.VRFSeedSize {
		return nil, fmt.Errorf(
			"post-quantum VRF seed must be %d bytes, got %d",
			pqcrypto.VRFSeedSize,
			len(poolVrfSkey),
		)
	}
	var seed [pqcrypto.VRFSeedSize]byte
	copy(seed[:], poolVrfSkey)
	defer clear(seed[:])
	pqSigner, err := consensus.NewPQVRFSigner(c.PQ, seed)
	if err != nil {
		return nil, fmt.Errorf("create post-quantum VRF signer: %w", err)
	}
	return pqSigner.Prove, nil
}

// proveLeaderSlots proves slots and returns the post-quantum proof of each one
// the pool leads. Every other proof is dropped as soon as it has been checked.
func proveLeaderSlots(
	ctx context.Context,
	prove vrfProver,
	eligibility *consensus.LeaderEligibility,
	mode consensus.ConsensusMode,
	slots iter.Seq[uint64],
	epochNonce []byte,
) (map[uint64]PrecomputedVRF, error) {
	var mu sync.Mutex
	leaders := make(map[uint64]PrecomputedVRF)
	err := proveSlotsParallel(
		ctx, prove, mode, slots, epochNonce,
		func(slot uint64, p PrecomputedVRF) error {
			eligible, err := eligibility.CheckLaVOutput(p.Output)
			if err != nil {
				return fmt.Errorf("check VRF leader eligibility: %w", err)
			}
			if eligible {
				mu.Lock()
				defer mu.Unlock()
				leaders[slot] = p
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return leaders, nil
}

// proveSlotsParallel proves slots in order across the available CPUs and hands
// each result to keep, which is called concurrently. No new proof is started
// after ctx is cancelled or a slot fails. It returns only once every proof it
// started has finished.
func proveSlotsParallel(
	ctx context.Context,
	prove vrfProver,
	mode consensus.ConsensusMode,
	slots iter.Seq[uint64],
	epochNonce []byte,
	keep func(slot uint64, p PrecomputedVRF) error,
) error {
	var (
		wg         sync.WaitGroup
		failed     atomic.Bool
		mu         sync.Mutex
		firstErr   error
		failedSlot uint64
	)
	sem := make(chan struct{}, runtime.GOMAXPROCS(0))
	for slot := range slots {
		sem <- struct{}{}
		if ctx.Err() != nil || failed.Load() {
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			var p PrecomputedVRF
			var err error
			p.Input, err = vrfInputForMode(mode, slot, epochNonce)
			if err == nil {
				p.Proof, p.Output, err = prove(p.Input)
			}
			if err == nil {
				err = keep(slot, p)
			}
			if err != nil {
				mu.Lock()
				defer mu.Unlock()
				// Report the lowest failing slot.
				if firstErr == nil || slot < failedSlot {
					firstErr, failedSlot = err, slot
				}
				failed.Store(true)
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	if firstErr != nil {
		return fmt.Errorf("check slot %d: %w", failedSlot, firstErr)
	}
	return nil
}

// slotRange yields the slots in [start, end).
func slotRange(start, end uint64) iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		for slot := start; slot < end; slot++ {
			if !yield(slot) {
				return
			}
		}
	}
}

// vrfInputForMode constructs the era-correct VRF input bytes for slot
// leader-eligibility evaluation. TPraos eras (Shelley/Allegra/Mary/
// Alonzo) fold the SeedL constant via vrf.MkSeedTPraos; CPraos eras
// (Babbage/Conway) use vrf.MkInputVrf directly. consensus.ComputeVRFInput
// only covers the CPraos shape, so it would silently produce the wrong
// VRF output (and therefore the wrong leader determination) when used
// for a TPraos epoch.
func vrfInputForMode(
	mode consensus.ConsensusMode,
	slot uint64,
	epochNonce []byte,
) ([]byte, error) {
	if slot > math.MaxInt64 {
		return nil, fmt.Errorf(
			"slot %d exceeds maximum int64 value for VRF input",
			slot,
		)
	}
	switch mode {
	case consensus.ConsensusModeTPraos:
		return eras.VRFSeedTPraos(slot, epochNonce, vrf.SeedL())
	case consensus.ConsensusModeCPraos:
		return eras.VRFInputPraos(slot, epochNonce)
	default:
		return nil, fmt.Errorf("unknown consensus mode: %d", mode)
	}
}
