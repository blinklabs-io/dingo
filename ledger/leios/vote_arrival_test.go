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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// announcementReadiness validates the armed announcement rbHash's endorser
// block and returns its CIP-164 readiness verdict. Call it before voting is
// enabled, so validating the endorser block does not itself emit a vote.
func announcementReadiness(
	t *testing.T,
	fixture *managerFixture,
	rbHash lcommon.Blake2b256,
) string {
	t.Helper()
	fixture.mgr.mu.Lock()
	record, ok := fixture.mgr.announcements[rbHash]
	fixture.mgr.mu.Unlock()
	require.True(t, ok, "announcement must be armed")
	fixture.mgr.HandleValidatedEndorserBlock(record.slot, rbHash, record.ebHash)
	fixture.mgr.mu.Lock()
	record = fixture.mgr.announcements[rbHash]
	fixture.mgr.mu.Unlock()
	_, _, reason, err := fixture.mgr.localVoteReadiness(rbHash, record)
	require.NoError(t, err)
	return reason
}

func armFromChainHeader(
	fixture *managerFixture,
	rbHash, ebHash lcommon.Blake2b256,
	seq uint64,
	arrivedAt time.Time,
) {
	fixture.mgr.handleChainHeaderAnnouncement(
		chain.ChainHeaderAnnouncementEvent{
			Slot:      600,
			RbHash:    rbHash,
			EbHash:    ebHash,
			Issuer:    lcommon.PoolKeyHash{0x01},
			Seq:       seq,
			ArrivedAt: arrivedAt,
		},
	)
}

// TestVoteManagerTimesLHdrFromLeiosNotifyArrival covers blinklabs-io/dingo#6462:
// a ranking-block header that reached this node on LeiosNotify within L_hdr,
// and was admitted by chainsync only after L_hdr, must not be declined as a
// late header. The fixture's slot 600 begins at base, L_hdr is 1 s and the
// vote period 4 s, so the vote window is base+3s to base+7s.
func TestVoteManagerTimesLHdrFromLeiosNotifyArrival(t *testing.T) {
	t.Parallel()

	t.Run("votes when LeiosNotify beat L_hdr and chainsync did not", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("notify-first-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("notify-first-eb"))

			time.Sleep(time.Until(onTime))
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 1, late)
			require.Empty(t, announcementReadiness(t, fixture, rbHash))

			enableFixtureVoting(t, fixture)
			time.Sleep(time.Until(base.Add(3 * time.Second)))
			fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)
			assert.Len(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}), 1)
		})
	})

	t.Run("an earlier arrival lowers an already armed announcement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("chain-first-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("chain-first-eb"))

			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 1, late)
			require.Equal(
				t, voteNotEmittedLateHeader,
				announcementReadiness(t, fixture, rbHash),
			)
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			assert.Empty(t, announcementReadiness(t, fixture, rbHash))
		})
	})

	t.Run("a late LeiosNotify arrival is still a late header", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("both-late-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("both-late-eb"))

			time.Sleep(time.Until(late))
			fixture.mgr.ObserveAnnouncementArrival(
				600, rbHash, ebHash, base.Add(time.Second+time.Nanosecond),
			)
			armFromChainHeader(fixture, rbHash, ebHash, 1, late)
			assert.Equal(
				t, voteNotEmittedLateHeader,
				announcementReadiness(t, fixture, rbHash),
			)
		})
	})

	t.Run("an arrival alone never arms a vote", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			enableFixtureVoting(t, fixture)
			rbHash := lcommon.NewBlake2b256([]byte("unarmed-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("unarmed-eb"))

			time.Sleep(time.Until(onTime))
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			time.Sleep(time.Until(base.Add(3 * time.Second)))
			fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)

			fixture.mgr.mu.Lock()
			_, armed := fixture.mgr.announcements[rbHash]
			latest := fixture.mgr.latestRbHash
			fixture.mgr.mu.Unlock()
			assert.False(t, armed, "an arrival stamp must not arm an announcement")
			assert.NotEqual(t, rbHash, latest, "an arrival stamp must not move the latest RB")
			assert.Empty(t, fixture.mgr.VotesByIds([]lcommon.LeiosVoteId{{
				SlotNo: 600, VoterId: headerArmingSeatedVoterId,
			}}))
		})
	})

	t.Run("an arrival for another endorser block is ignored", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("mismatch-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("mismatch-eb"))

			time.Sleep(time.Until(onTime))
			fixture.mgr.ObserveAnnouncementArrival(
				600, rbHash, lcommon.NewBlake2b256([]byte("other-eb")), onTime,
			)
			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 1, late)
			assert.Equal(
				t, voteNotEmittedLateHeader,
				announcementReadiness(t, fixture, rbHash),
			)
		})
	})

	// The stamp is consumed when the chain arms the announcement, so a
	// header invalidation drops the arrival time with the announcement, as
	// it does for one armed from chainsync alone: a re-admission is timed
	// from its own admission.
	// A discarded header was authenticated when it arrived, so its
	// re-admission keeps that arrival (blinklabs-io/dingo#7787).
	t.Run("a header invalidation keeps the consumed arrival", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("invalidated-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("invalidated-eb"))

			time.Sleep(time.Until(onTime))
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			armFromChainHeader(fixture, rbHash, ebHash, 1, onTime.Add(time.Millisecond))
			fixture.mgr.handleChainHeaderInvalidation(
				chain.ChainHeaderInvalidationEvent{
					Point:    ocommon.Point{Slot: 599},
					RbHashes: []lcommon.Blake2b256{rbHash},
					Reason:   chain.HeaderInvalidationRollback,
					Seq:      2,
				},
			)
			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 3, late)
			assert.Empty(t, announcementReadiness(t, fixture, rbHash))
		})
	})

	// A header the invalidation names before the chain armed it keeps its
	// unconsumed stamp for the same reason.
	t.Run("an invalidation keeps a named header's stamp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("named-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("named-eb"))

			time.Sleep(time.Until(onTime))
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			fixture.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.Point{Slot: 700},
				RbHashes: []lcommon.Blake2b256{rbHash},
				Reason:   chain.HeaderInvalidationLocalBlock,
				Seq:      2,
			})
			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 3, late)
			assert.Empty(t, announcementReadiness(t, fixture, rbHash))
		})
	})

	// A replacement header's arrival can be stamped before the manager
	// handles the invalidation, or the rollback, of the header it replaces.
	// Admission consumes a stamp, so one still held is for a header the chain
	// has not admitted and neither event is about it.
	invalidate := func(f *managerFixture) {
		f.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
			Point:  ocommon.Point{Slot: 599},
			Reason: chain.HeaderInvalidationRollback,
			Seq:    2,
		})
	}
	rollback := func(f *managerFixture) {
		f.mgr.handleRollback(chain.ChainRollbackEvent{
			Point: ocommon.Point{Slot: 599},
			Seq:   2,
		})
	}
	for _, tc := range []struct {
		name          string
		before, after []func(*managerFixture)
	}{
		{"an invalidation", nil, []func(*managerFixture){invalidate}},
		{"a rollback", nil, []func(*managerFixture){rollback}},
		{
			"a late rollback", []func(*managerFixture){invalidate},
			[]func(*managerFixture){rollback},
		},
	} {
		t.Run("a replacement's stamp survives "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := time.Now()
				onTime := base.Add(200 * time.Millisecond)
				late := base.Add(2500 * time.Millisecond)
				_, _ = onTime, late
				fixture := newCIP164TimingFixture(t, base, 603)
				oldRb := lcommon.NewBlake2b256([]byte("replaced-rb"))
				oldEb := lcommon.NewBlake2b256([]byte("replaced-eb"))
				newRb := lcommon.NewBlake2b256([]byte("replacement-rb"))
				newEb := lcommon.NewBlake2b256([]byte("replacement-eb"))

				time.Sleep(time.Until(onTime))
				fixture.mgr.handleChainHeaderAnnouncement(
					chain.ChainHeaderAnnouncementEvent{
						Slot: 600, RbHash: oldRb, EbHash: oldEb,
						Issuer: lcommon.PoolKeyHash{0x02}, Seq: 1,
						ArrivedAt: onTime,
					},
				)
				for _, event := range tc.before {
					event(fixture)
				}
				fixture.mgr.ObserveAnnouncementArrival(600, newRb, newEb, onTime)
				for _, event := range tc.after {
					event(fixture)
				}
				time.Sleep(time.Until(late))
				armFromChainHeader(fixture, newRb, newEb, 3, late)
				assert.Empty(t, announcementReadiness(t, fixture, newRb))
			})
		})
	}

	// localVoteReadiness runs from a copy of the announcement taken before
	// the lock is released; an earlier arrival stamped in between must be
	// the one the L_hdr check uses, and a rolled-back record must not gain it.
	t.Run("readiness reads the arrival current at decision time", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("stale-copy-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("stale-copy-eb"))

			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 1, late)
			fixture.mgr.HandleValidatedEndorserBlock(600, rbHash, ebHash)
			fixture.mgr.mu.Lock()
			stale := fixture.mgr.announcements[rbHash]
			fixture.mgr.mu.Unlock()
			_, _, reason, err := fixture.mgr.localVoteReadiness(rbHash, stale)
			require.NoError(t, err)
			require.Equal(t, voteNotEmittedLateHeader, reason)

			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			_, _, reason, err = fixture.mgr.localVoteReadiness(rbHash, stale)
			require.NoError(t, err)
			assert.Empty(t, reason, "the stale copy must not decide L_hdr")

			fixture.mgr.handleRollback(chain.ChainRollbackEvent{
				Point: ocommon.Point{Slot: 599},
			})
			_, _, reason, err = fixture.mgr.localVoteReadiness(rbHash, stale)
			require.NoError(t, err)
			assert.Equal(
				t, voteNotEmittedLateHeader, reason,
				"a rolled-back record keeps its copy's arrival and is declined",
			)
		})
	})

	t.Run("stamps expire and are bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			_, _ = onTime, late
			fixture := newCIP164TimingFixture(t, base, 603)
			time.Sleep(time.Until(onTime))
			for i := range announcementArrivalMaxEntries + 1 {
				fixture.mgr.ObserveAnnouncementArrival(
					600,
					lcommon.NewBlake2b256([]byte{byte(i), byte(i >> 8)}),
					lcommon.NewBlake2b256([]byte("bounded-eb")),
					onTime,
				)
			}
			fixture.mgr.mu.Lock()
			assert.Len(
				t, fixture.mgr.announcementArrivals, announcementArrivalMaxEntries,
			)
			fixture.mgr.mu.Unlock()

			time.Sleep(time.Until(onTime.Add(voteStoreTTL + time.Second)))
			fixture.mgr.ObserveAnnouncementArrival(
				600,
				lcommon.NewBlake2b256([]byte("after-ttl-rb")),
				lcommon.NewBlake2b256([]byte("after-ttl-eb")),
				time.Now(),
			)
			fixture.mgr.mu.Lock()
			assert.Len(t, fixture.mgr.announcementArrivals, 1)
			fixture.mgr.mu.Unlock()
		})
	})
}

// TestVoteManagerKeepsArrivalReportsFromBeforeADiscard covers an arrival
// report that reaches the vote manager only after the chain discarded the
// header it is for. The report is still an authenticated arrival of that
// header, and a re-admission is timed from the header's earliest
// authenticated arrival as in the Haskell node (blinklabs-io/dingo#7787), so
// the report stamps it, or lowers it once re-armed. A reception after the
// discard counts too.
func TestVoteManagerKeepsArrivalReportsFromBeforeADiscard(t *testing.T) {
	t.Parallel()

	named := func(reason string) func(*managerFixture, lcommon.Blake2b256) {
		return func(f *managerFixture, rbHash lcommon.Blake2b256) {
			f.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.Point{Slot: 700},
				RbHashes: []lcommon.Blake2b256{rbHash},
				Reason:   reason,
				Seq:      2,
			})
		}
	}
	pointInvalidation := func(f *managerFixture, _ lcommon.Blake2b256) {
		f.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
			Point:  ocommon.Point{Slot: 599},
			Reason: chain.HeaderInvalidationRollback,
			Seq:    2,
		})
	}
	rollback := func(f *managerFixture, _ lcommon.Blake2b256) {
		f.mgr.handleRollback(chain.ChainRollbackEvent{
			Point: ocommon.Point{Slot: 599},
			Seq:   2,
		})
	}
	for _, tc := range []struct {
		name     string
		admitted bool
		discard  func(*managerFixture, lcommon.Blake2b256)
	}{
		{"a named invalidation", false, named(chain.HeaderInvalidationLocalBlock)},
		{"a named rollback", true, named(chain.HeaderInvalidationRollback)},
		{"a named queue clear", true, named(chain.HeaderInvalidationQueueCleared)},
		{"a point invalidation", true, pointInvalidation},
		{"a rollback", true, rollback},
	} {
		t.Run("a report delayed past "+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := time.Now()
				onTime := base.Add(200 * time.Millisecond)
				late := base.Add(2500 * time.Millisecond)
				fixture := newCIP164TimingFixture(t, base, 603)
				rbHash := lcommon.NewBlake2b256([]byte("delayed-rb"))
				ebHash := lcommon.NewBlake2b256([]byte("delayed-eb"))

				time.Sleep(time.Until(onTime))
				if tc.admitted {
					armFromChainHeader(fixture, rbHash, ebHash, 1, onTime)
				}
				time.Sleep(time.Millisecond)
				tc.discard(fixture, rbHash)
				fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
				time.Sleep(time.Until(late))
				armFromChainHeader(fixture, rbHash, ebHash, 3, late)
				assert.Empty(t, announcementReadiness(t, fixture, rbHash))
			})
		})
	}

	t.Run("a delayed report lowers a re-admission", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("readmitted-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("readmitted-eb"))

			time.Sleep(time.Until(onTime))
			armFromChainHeader(fixture, rbHash, ebHash, 1, onTime)
			time.Sleep(time.Millisecond)
			rollback(fixture, rbHash)
			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 3, late)
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			assert.Empty(t, announcementReadiness(t, fixture, rbHash))
		})
	})

	t.Run("a reception after the discard still counts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := time.Now()
			discardAt := base.Add(100 * time.Millisecond)
			onTime := base.Add(200 * time.Millisecond)
			late := base.Add(2500 * time.Millisecond)
			fixture := newCIP164TimingFixture(t, base, 603)
			rbHash := lcommon.NewBlake2b256([]byte("received-again-rb"))
			ebHash := lcommon.NewBlake2b256([]byte("received-again-eb"))

			time.Sleep(time.Until(discardAt))
			armFromChainHeader(fixture, rbHash, ebHash, 1, discardAt)
			rollback(fixture, rbHash)
			time.Sleep(time.Until(onTime))
			fixture.mgr.ObserveAnnouncementArrival(600, rbHash, ebHash, onTime)
			time.Sleep(time.Until(late))
			armFromChainHeader(fixture, rbHash, ebHash, 3, late)
			assert.Empty(t, announcementReadiness(t, fixture, rbHash))
		})
	})
}
