package leios

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestLocalVotingRoundDoesNotRegressWithoutVote(t *testing.T) {
	t.Parallel()
	f := newCIP164TimingFixture(t, time.Now(), 603)
	old := lcommon.NewBlake2b256([]byte("old"))
	newer := lcommon.NewBlake2b256([]byte("new"))
	f.mgr.recordLatestRb(600, old, lcommon.PoolKeyHash{}, 1)
	f.mgr.recordLatestRb(601, newer, lcommon.PoolKeyHash{}, 2)
	f.mgr.mu.Lock()
	f.mgr.setLatestRbPointLocked(ocommon.NewPoint(600, old.Bytes()))
	reason := f.mgr.localVoteChainReasonLocked(old,
		announcementRecord{slot: 600},
		validatedAnnouncementRecord{seenAt: time.Now()},
		time.Now().Add(time.Minute))
	f.mgr.mu.Unlock()
	require.Equal(t, voteNotEmittedNotLatestRb, reason)
}

func TestVoteValidationContextLifetime(t *testing.T) {
	t.Parallel()
	for _, end := range []string{
		"newer round", "rollback", "stop", "deadline", "parent",
	} {
		t.Run(end, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCIP164TimingFixture(t, time.Now(), 600)
				hash := lcommon.NewBlake2b256([]byte("round"))
				f.mgr.recordLatestRb(600, hash, lcommon.PoolKeyHash{}, 1)
				parent, cancelParent := context.WithCancel(t.Context())
				defer cancelParent()
				ctx, cancel, err := f.mgr.VoteValidationContext(
					parent,
					600,
					hash,
				)
				require.NoError(t, err)
				defer cancel()
				require.NoError(t, ctx.Err())
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, time.Now().Add(7*time.Second), deadline)
				switch end {
				case "newer round":
					f.mgr.recordLatestRb(
						601,
						lcommon.Blake2b256Hash([]byte("next")),
						lcommon.PoolKeyHash{},
						2,
					)
				case "rollback":
					f.mgr.mu.Lock()
					f.mgr.setLatestRbPointLocked(ocommon.NewPointOrigin())
					f.mgr.mu.Unlock()
				case "stop":
					require.NoError(t, f.mgr.Stop())
				case "deadline":
					<-time.After(7 * time.Second)
				case "parent":
					cancelParent()
				}
				<-ctx.Done()
				if end == "deadline" {
					require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
					_, _, err = f.mgr.VoteValidationContext(parent, 600, hash)
					require.ErrorIs(t, err, context.DeadlineExceeded)
				} else {
					require.ErrorIs(t, ctx.Err(), context.Canceled)
				}
			})
		})
	}
}

func TestVoteValidationCancelDoesNotEndSharedRound(t *testing.T) {
	t.Parallel()
	f := newCIP164TimingFixture(t, time.Now(), 600)
	hash := lcommon.Blake2b256Hash([]byte("round"))
	f.mgr.recordLatestRb(600, hash, lcommon.PoolKeyHash{}, 1)
	first, cancelFirst, err := f.mgr.VoteValidationContext(
		t.Context(),
		600,
		hash,
	)
	require.NoError(t, err)
	second, cancelSecond, err := f.mgr.VoteValidationContext(
		t.Context(),
		600,
		hash,
	)
	require.NoError(t, err)
	defer cancelSecond()
	cancelFirst()
	require.ErrorIs(t, first.Err(), context.Canceled)
	require.NoError(t, second.Err())
}

func TestVotingRoundNotificationFollowsAdmission(t *testing.T) {
	t.Parallel()
	f := newCIP164TimingFixture(t, time.Now(), 600)
	id, changes := f.eventBus.Subscribe(event.LeiosVotingRoundChangedEventType)
	defer f.eventBus.Unsubscribe(event.LeiosVotingRoundChangedEventType, id)
	hash := lcommon.Blake2b256Hash([]byte("round"))
	f.mgr.recordLatestRb(600, hash, lcommon.PoolKeyHash{}, 1)
	change := testutil.RequireReceive(t, changes, time.Second,
		"admission notifies pending speculative validation")
	admitted, ok := change.Data.(event.LeiosVotingRoundChangedEvent)
	require.True(t, ok)
	require.EqualValues(t, 600, admitted.Slot)
	require.Equal(t, hash.Bytes(), admitted.Hash)
	ctx, cancel, err := f.mgr.VoteValidationContext(t.Context(), 600, hash)
	require.NoError(t, err)
	defer cancel()
	require.NoError(t, ctx.Err())
	f.mgr.recordLatestRb(600, hash, lcommon.PoolKeyHash{}, 1)
	require.Empty(t, changes, "repeated admission must not restart validation")
}

func TestVotingRoundAdmissionDoesNotWaitForRetrySubscriber(t *testing.T) {
	t.Parallel()
	f := newCIP164TimingFixture(t, time.Now(), 600)
	id, _ := f.eventBus.SubscribeWithBufferPolicy(
		event.LeiosVotingRoundChangedEventType, 1,
		event.SubscriberBackpressureBlock,
	)
	defer f.eventBus.Unsubscribe(event.LeiosVotingRoundChangedEventType, id)
	f.eventBus.Publish(event.LeiosVotingRoundChangedEventType,
		event.NewEvent(event.LeiosVotingRoundChangedEventType, nil))
	done := make(chan struct{})
	go func() {
		f.mgr.recordLatestRb(600, lcommon.Blake2b256Hash([]byte("round")),
			lcommon.PoolKeyHash{}, 1)
		close(done)
	}()
	testutil.RequireReceive(t, done, time.Second,
		"slow networking retry must not block admitted header processing")
}
