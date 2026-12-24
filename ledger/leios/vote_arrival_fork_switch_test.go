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

package leios

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCIP164TimingFixtureWithMetrics is newCIP164TimingFixture with a
// Prometheus registry, so a test can read the votes-not-emitted counter.
func newCIP164TimingFixtureWithMetrics(
	t *testing.T,
	base time.Time,
	currentSlot uint64,
) *managerFixture {
	t.Helper()
	slots := &fakeSlotProvider{
		slot:       currentSlot,
		originSlot: 600,
		originTime: base,
	}
	return newManagerFixture(
		t,
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.SlotProvider = slots
			cfg.PromRegistry = prometheus.NewRegistry()
			f.params.headerPeriod = time.Second
			f.params.votePeriod = 4 * time.Second
		},
	)
}

func lateHeaderDeclines(fixture *managerFixture) float64 {
	return promtestutil.ToFloat64(
		fixture.mgr.metrics.votesNotEmittedTotal.WithLabelValues(
			voteNotEmittedLateHeader,
		),
	)
}

// TestVoteManagerKeepsArrivalAcrossForkSwitch covers blinklabs-io/dingo#7787.
// A ranking-block header authenticated within L_hdr keeps that arrival when
// the chain discards it and later re-admits it: the Haskell node times
// AnnouncedLate from the age at first acceptance
// (Leios/AnnounceState.hs acceptedAnnouncementAge), and a fork switch does
// not restart it. The fixture's slot 600 begins at base, L_hdr is 1 s and the
// vote window opens at base+3s.
func TestVoteManagerKeepsArrivalAcrossForkSwitch(t *testing.T) {
	t.Parallel()

	// Every discard the vote manager is told about: the block-level
	// rollback, the header stream's rollback by point, and each reason a
	// header stream invalidation names a header explicitly. None of them
	// means the header failed authentication: a header that fails it is
	// never admitted, so it is never armed or discarded.
	discards := []struct {
		name    string
		discard func(*managerFixture, lcommon.Blake2b256)
	}{
		{"a rollback", func(f *managerFixture, _ lcommon.Blake2b256) {
			f.mgr.handleRollback(chain.ChainRollbackEvent{
				Point: ocommon.Point{Slot: 599},
				Seq:   2,
			})
		}},
		{"a header rollback by point", func(f *managerFixture, _ lcommon.Blake2b256) {
			f.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
				Point:  ocommon.Point{Slot: 599},
				Reason: chain.HeaderInvalidationRollback,
				Seq:    2,
			})
		}},
		{"a named header rollback", func(f *managerFixture, rbHash lcommon.Blake2b256) {
			f.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.Point{Slot: 599},
				RbHashes: []lcommon.Blake2b256{rbHash},
				Reason:   chain.HeaderInvalidationRollback,
				Seq:      2,
			})
		}},
		{"a cleared header queue", func(f *managerFixture, rbHash lcommon.Blake2b256) {
			f.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.Point{Slot: 599},
				RbHashes: []lcommon.Blake2b256{rbHash},
				Reason:   chain.HeaderInvalidationQueueCleared,
				Seq:      2,
			})
		}},
		{"a locally forged block", func(f *managerFixture, rbHash lcommon.Blake2b256) {
			f.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.Point{Slot: 700},
				RbHashes: []lcommon.Blake2b256{rbHash},
				Reason:   chain.HeaderInvalidationLocalBlock,
				Seq:      2,
			})
		}},
	}

	// The #7787 sequence: LeiosNotify arrival at +0.3 s, chain admission at
	// +1.7 s, a fork switch rolls it back at +1.8 s and re-admits it at
	// +1.9 s.
	for _, tc := range discards {
		t.Run("votes after "+tc.name+" re-admits a timely header", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := time.Now()
				fixture := newCIP164TimingFixtureWithMetrics(t, base, 603)
				enableFixtureVoting(t, fixture)
				rbHash := lcommon.NewBlake2b256([]byte("fork-switch-rb"))
				ebHash := lcommon.NewBlake2b256([]byte("fork-switch-eb"))

				time.Sleep(time.Until(base.Add(300 * time.Millisecond)))
				fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, time.Now())
				time.Sleep(time.Until(base.Add(1700 * time.Millisecond)))
				armFromChainHeader(fixture, rbHash, ebHash, 1, time.Now())
				time.Sleep(time.Until(base.Add(1800 * time.Millisecond)))
				tc.discard(fixture, rbHash)
				time.Sleep(time.Until(base.Add(1900 * time.Millisecond)))
				armFromChainHeader(fixture, rbHash, ebHash, 3, time.Now())
				fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)

				time.Sleep(time.Until(base.Add(3100 * time.Millisecond)))
				synctest.Wait()
				assert.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
					SlotNo: 600, VoterId: headerArmingSeatedVoterId,
				}}), 1, "the re-admitted header keeps its timely arrival")
				assert.Zero(t, lateHeaderDeclines(fixture))
			})
		})
	}

	// Keeping the first arrival does not excuse a header that was late the
	// first time: the re-admission is declined exactly as the first
	// admission would have been.
	for _, tc := range discards {
		t.Run("a header late at first arrival stays late after "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := time.Now()
				fixture := newCIP164TimingFixtureWithMetrics(t, base, 603)
				enableFixtureVoting(t, fixture)
				rbHash := lcommon.NewBlake2b256([]byte("late-first-rb"))
				ebHash := lcommon.NewBlake2b256([]byte("late-first-eb"))

				time.Sleep(time.Until(base.Add(1500 * time.Millisecond)))
				fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, time.Now())
				time.Sleep(time.Until(base.Add(1700 * time.Millisecond)))
				armFromChainHeader(fixture, rbHash, ebHash, 1, time.Now())
				time.Sleep(time.Until(base.Add(1800 * time.Millisecond)))
				tc.discard(fixture, rbHash)
				time.Sleep(time.Until(base.Add(1900 * time.Millisecond)))
				armFromChainHeader(fixture, rbHash, ebHash, 3, time.Now())
				fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)

				time.Sleep(time.Until(base.Add(3100 * time.Millisecond)))
				synctest.Wait()
				assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
					SlotNo: 600, VoterId: headerArmingSeatedVoterId,
				}}))
				assert.Equal(t, float64(1), lateHeaderDeclines(fixture))
			})
		})
	}

	// A kept arrival is the announcing header's, so it only times that
	// header's own endorser block.
	t.Run("a kept arrival does not time another endorser block", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("kept-other-eb-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("kept-other-eb-eb"))
			otherEb := lcommon.NewBlake2b256([]byte("kept-other-eb-other"))

			time.Sleep(time.Until(base.Add(300 * time.Millisecond)))
			armFromChainHeader(fixture, rbHash, ebHash, 1, time.Now())
			discards[0].discard(fixture, rbHash)
			time.Sleep(time.Until(base.Add(1900 * time.Millisecond)))
			armFromChainHeader(fixture, rbHash, otherEb, 3, time.Now())
			assert.Equal(
				t, voteNotEmittedLateHeader,
				announcementReadiness(t, fixture, rbHash),
			)
		})
	})

	// Only an authenticated arrival is kept. A time ObserveAnnouncement
	// supplied carries no proof of the header, so after a discard the
	// re-admission is timed from the re-admission, even when that time had
	// undercut the authenticated admission.
	for _, tc := range discards {
		t.Run("an unauthenticated arrival is not kept after "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := time.Now()
				fixture := newCIP164TimingFixture(t, base, 603)
				rbHash := lcommon.NewBlake2b256([]byte("unauth-kept-rb"))
				ebHash := lcommon.NewBlake2b256([]byte("unauth-kept-eb"))

				time.Sleep(time.Until(base.Add(300 * time.Millisecond)))
				fixture.mgr.ObserveAnnouncement(600, rbHash, ebHash)
				time.Sleep(time.Until(base.Add(1700 * time.Millisecond)))
				armFromChainHeader(fixture, rbHash, ebHash, 1, time.Now())
				time.Sleep(time.Until(base.Add(1800 * time.Millisecond)))
				tc.discard(fixture, rbHash)
				fixture.mgr.mu.Lock()
				_, kept := fixture.mgr.announcementArrivals[rbHash]
				fixture.mgr.mu.Unlock()
				assert.False(t, kept, "no stamp from an unauthenticated time")
				time.Sleep(time.Until(base.Add(1900 * time.Millisecond)))
				armFromChainHeader(fixture, rbHash, ebHash, 3, time.Now())
				assert.Equal(
					t, voteNotEmittedLateHeader,
					announcementReadiness(t, fixture, rbHash),
				)
			})
		})
	}

	// An authenticated report that lowers an announcement armed through
	// ObserveAnnouncement makes its arrival an authenticated one, which is
	// kept.
	t.Run("an authenticated report lowering an unauthenticated arming is kept", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("auth-lowered-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("auth-lowered-eb"))

			time.Sleep(time.Until(base.Add(500 * time.Millisecond)))
			fixture.mgr.ObserveAnnouncement(600, rbHash, ebHash)
			fixture.mgr.ObserveAnnouncementArrival(
				600, rbHash, ebHash, base.Add(300*time.Millisecond),
			)
			discards[0].discard(fixture, rbHash)
			time.Sleep(time.Until(base.Add(1900 * time.Millisecond)))
			armFromChainHeader(fixture, rbHash, ebHash, 3, time.Now())
			assert.Empty(t, announcementReadiness(t, fixture, rbHash))
		})
	})

	t.Run("an authenticated stamp consumed by an unauthenticated arming is kept", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("auth-consumed-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("auth-consumed-eb"))

			time.Sleep(time.Until(base.Add(300 * time.Millisecond)))
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, time.Now())
			time.Sleep(time.Until(base.Add(500 * time.Millisecond)))
			fixture.mgr.ObserveAnnouncement(600, rbHash, ebHash)
			discards[0].discard(fixture, rbHash)
			time.Sleep(time.Until(base.Add(1900 * time.Millisecond)))
			armFromChainHeader(fixture, rbHash, ebHash, 3, time.Now())
			assert.Empty(t, announcementReadiness(t, fixture, rbHash))
		})
	})

	t.Run("kept arrivals are bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("kept-bound-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("kept-bound-eb"))

			time.Sleep(time.Until(base.Add(300 * time.Millisecond)))
			armFromChainHeader(fixture, rbHash, ebHash, 1, time.Now())
			for i := range announcementArrivalMaxEntries {
				fixture.mgr.ObserveAnnouncementArrival(
					600,
					lcommon.NewBlake2b256([]byte{byte(i), byte(i >> 8)}),
					lcommon.NewBlake2b256([]byte("kept-bound-other-eb")),
					time.Now(),
				)
			}
			discards[0].discard(fixture, rbHash)
			fixture.mgr.mu.Lock()
			defer fixture.mgr.mu.Unlock()
			assert.Len(
				t, fixture.mgr.announcementArrivals, announcementArrivalMaxEntries,
			)
			_, kept := fixture.mgr.announcementArrivals[rbHash]
			assert.False(t, kept, "a full stamp store keeps no more")
		})
	})

	t.Run("kept arrivals expire with the vote TTL", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("kept-expiry-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("kept-expiry-eb"))

			time.Sleep(time.Until(base.Add(300 * time.Millisecond)))
			armFromChainHeader(fixture, rbHash, ebHash, 1, time.Now())
			discards[0].discard(fixture, rbHash)
			fixture.mgr.mu.Lock()
			_, kept := fixture.mgr.announcementArrivals[rbHash]
			fixture.mgr.mu.Unlock()
			require.True(t, kept, "the discard keeps the arrival")

			time.Sleep(voteStoreTTL + time.Second)
			fixture.mgr.ObserveAnnouncementArrival(
				600,
				lcommon.NewBlake2b256([]byte("kept-expiry-other-rb")),
				lcommon.NewBlake2b256([]byte("kept-expiry-other-eb")),
				time.Now(),
			)
			fixture.mgr.mu.Lock()
			_, kept = fixture.mgr.announcementArrivals[rbHash]
			fixture.mgr.mu.Unlock()
			assert.False(t, kept)
		})
	})
}
