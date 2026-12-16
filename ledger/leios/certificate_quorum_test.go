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
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// quorumCertificateFixture is a ten-member committee (stakes 100 down to 10,
// total 550) for the certificate epoch, seated from the snapshot epoch.
type quorumCertificateFixture struct {
	committee *testCommitteeFixture
	params    *fakeParamsProvider
	mgr       *VoteManager
	msg       []byte
}

func newQuorumCertificateFixture(
	t *testing.T,
	params *fakeParamsProvider,
) *quorumCertificateFixture {
	t.Helper()
	fixture := newTestCommitteeFixture(t, 10)
	params.committeeSize = 10
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	mgr, err := NewVoteManager(VoteManagerConfig{
		EventBus:      bus,
		StakeProvider: fixture.stake,
		EpochProvider: &fakeEpochProvider{
			currentEpoch: fixture.committee.Epoch,
		},
		ParamsProvider: params,
		KeyProvider:    &fakeLeiosKeyProvider{keys: fixture.regKeys},
		SlotProvider: &fakeSlotProvider{
			slot: fixture.committee.Epoch * testSlotsPerEpoch,
		},
	})
	require.NoError(t, err)
	return &quorumCertificateFixture{
		committee: fixture,
		params:    params,
		mgr:       mgr,
		msg:       VoteMessageBytes(77, lcommon.NewBlake2b256([]byte("eb"))),
	}
}

// validate certifies the given voters and validates the certificate for the
// committee's epoch.
func (f *quorumCertificateFixture) validate(
	t *testing.T,
	voterIds ...uint64,
) error {
	t.Helper()
	votes := f.committee.signVotes(t, f.msg, voterIds...)
	cert, err := BuildEbCertificate(
		77,
		lcommon.NewBlake2b256([]byte("eb")),
		f.committee.committee,
		votes,
	)
	require.NoError(t, err)
	return f.mgr.ValidateDijkstraCertificate(
		f.committee.committee.Epoch,
		cert.Signers,
		cert.AggregatedSignature,
		f.msg,
	)
}

// Voters 0, 1, 2 and 6 hold 100+90+80+40 = 310 of 550, 56.4 percent.
var quorumJustOver55Percent = []uint64{0, 1, 2, 6}

func TestCertificateQuorumLoweredAfterSnapshotIsAccepted(t *testing.T) {
	t.Parallel()

	snapshotEpoch := CommitteeSnapshotEpoch(5)
	fixture := newQuorumCertificateFixture(t, &fakeParamsProvider{
		tau:        big.NewRat(3, 4),
		tauByEpoch: map[uint64]*big.Rat{5: big.NewRat(11, 20)},
	})
	require.NotEqual(t, uint64(5), snapshotEpoch)

	require.NoError(t, fixture.validate(t, quorumJustOver55Percent...))

	// Signers just under the lowered threshold are still refused: 300 of 550
	// is 54.5 percent.
	err := fixture.validate(t, 0, 1, 2, 7)
	require.ErrorIs(t, err, ErrQuorumNotMet)
	require.ErrorIs(t, err, ErrInvalidCertificate)
}

func TestCertificateQuorumRaisedAfterSnapshotIsRejected(t *testing.T) {
	t.Parallel()

	fixture := newQuorumCertificateFixture(t, &fakeParamsProvider{
		tau:        big.NewRat(11, 20),
		tauByEpoch: map[uint64]*big.Rat{5: big.NewRat(3, 4)},
	})

	err := fixture.validate(t, quorumJustOver55Percent...)

	require.ErrorIs(t, err, ErrQuorumNotMet)
	require.ErrorIs(t, err, ErrInvalidCertificate)
}

func TestCertificateQuorumUnavailableIsRejected(t *testing.T) {
	t.Parallel()

	unavailable := errors.New("parameters for the epoch are unavailable")
	fixture := newQuorumCertificateFixture(t, &fakeParamsProvider{
		tau:    big.NewRat(11, 20),
		tauErr: unavailable,
	})

	err := fixture.validate(t, quorumJustOver55Percent...)

	require.ErrorIs(t, err, unavailable)
	require.ErrorContains(t, err, "quorum threshold for epoch 5")
	// The failure is not a verdict on the certificate: the ledger must not
	// treat a certificate it could not judge as one the network rejected.
	require.NotErrorIs(t, err, ErrInvalidCertificate)
}

func TestCertificateQuorumKeepsMembershipFromSnapshotEpoch(t *testing.T) {
	t.Parallel()

	snapshotEpoch := CommitteeSnapshotEpoch(5)
	fixture := newQuorumCertificateFixture(t, &fakeParamsProvider{
		tau:        big.NewRat(3, 4),
		tauByEpoch: map[uint64]*big.Rat{5: big.NewRat(11, 20)},
	})

	// The stake distribution exists only for the snapshot epoch, so a lookup
	// at the certificate epoch fails rather than silently succeeding.
	fixture.mgr.stakeProvider = &snapshotOnlyStakeProvider{
		inner:         fixture.committee.stake,
		snapshotEpoch: snapshotEpoch,
	}
	require.NoError(t, fixture.validate(t, quorumJustOver55Percent...))

	committee, err := fixture.mgr.CommitteeForEpoch(5)
	require.NoError(t, err)
	require.Equal(t, snapshotEpoch, committee.SnapshotEpoch)
	fixture.params.mu.Lock()
	defer fixture.params.mu.Unlock()
	require.Equal(t, []uint64{snapshotEpoch}, fixture.params.sizeEpochs)
	require.Equal(t, []uint64{5}, fixture.params.tauEpochs)
}

func TestCertificateQuorumRejectionNamesEpochsStakeAndThreshold(t *testing.T) {
	t.Parallel()

	fixture := newQuorumCertificateFixture(t, &fakeParamsProvider{
		tau: big.NewRat(3, 4),
	})

	err := fixture.validate(t, quorumJustOver55Percent...)

	require.ErrorIs(t, err, ErrQuorumNotMet)
	require.ErrorContains(t, err, "epoch 5")
	require.ErrorContains(
		t,
		err,
		"snapshot epoch "+strconv.FormatUint(CommitteeSnapshotEpoch(5), 10),
	)
	require.ErrorContains(t, err, "signer stake 310 of total stake 550")
	require.ErrorContains(t, err, "threshold 3/4")
}

type advancingEpochProvider struct {
	fakeEpochProvider
	current atomic.Uint64
}

func (p *advancingEpochProvider) CurrentEpoch() uint64 {
	return p.current.Load()
}

func TestCertificateQuorumEnactedAtBoundaryReplacesEarlyEntry(t *testing.T) {
	t.Parallel()

	params := &fakeParamsProvider{tau: big.NewRat(11, 20)}
	fixture := newQuorumCertificateFixture(t, params)
	epoch := fixture.committee.committee.Epoch
	epochs := &advancingEpochProvider{}
	epochs.current.Store(epoch - 1)
	fixture.mgr.epochProvider = epochs

	// An early vote seats epoch 5 before it begins, under the threshold
	// carried forward from epoch 4.
	_, err := fixture.mgr.CommitteeForEpoch(epoch)
	require.NoError(t, err)

	// Epoch 5 begins and enacts a higher threshold.
	params.mu.Lock()
	params.tauByEpoch = map[uint64]*big.Rat{epoch: big.NewRat(3, 4)}
	params.mu.Unlock()
	epochs.current.Store(epoch)
	fixture.mgr.handleEpochTransition(event.EpochTransitionEvent{
		PreviousEpoch: epoch - 1,
		NewEpoch:      epoch,
	})

	err = fixture.validate(t, quorumJustOver55Percent...)
	require.ErrorIs(t, err, ErrQuorumNotMet)
	require.ErrorContains(t, err, "threshold 3/4")
}

func TestCertificateQuorumEntryBuiltInEpochSurvivesBoundary(t *testing.T) {
	t.Parallel()

	params := &fakeParamsProvider{tau: big.NewRat(11, 20)}
	fixture := newQuorumCertificateFixture(t, params)
	epoch := fixture.committee.committee.Epoch

	_, err := fixture.mgr.CommitteeForEpoch(epoch)
	require.NoError(t, err)
	fixture.mgr.handleEpochTransition(event.EpochTransitionEvent{
		PreviousEpoch: epoch - 1,
		NewEpoch:      epoch,
	})
	require.NoError(t, fixture.validate(t, quorumJustOver55Percent...))

	params.mu.Lock()
	defer params.mu.Unlock()
	require.Equal(t, []uint64{epoch}, params.tauEpochs)
}

type snapshotOnlyStakeProvider struct {
	inner         *fakeStakeProvider
	snapshotEpoch uint64
}

func (p *snapshotOnlyStakeProvider) GetStakeDistribution(
	epoch uint64,
) (map[string]uint64, uint64, error) {
	if epoch != p.snapshotEpoch {
		return nil, 0, fmt.Errorf(
			"stake distribution requested for epoch %d, want snapshot epoch %d",
			epoch,
			p.snapshotEpoch,
		)
	}
	return p.inner.GetStakeDistribution(epoch)
}

func TestCertificateQuorumOutOfRangeThresholdIsRejected(t *testing.T) {
	t.Parallel()

	for _, tau := range []*big.Rat{big.NewRat(3, 2), big.NewRat(-1, 2)} {
		fixture := newQuorumCertificateFixture(t, &fakeParamsProvider{tau: tau})

		// Every voter signs, so only the threshold can refuse the certificate.
		err := fixture.validate(t, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9)

		require.ErrorIs(t, err, ErrInvalidQuorumStakeThreshold, "tau=%v", tau)

		fixture.mgr.mu.Lock()
		_, cached := fixture.mgr.committees[fixture.committee.committee.Epoch]
		fixture.mgr.mu.Unlock()
		require.False(
			t,
			cached,
			"an unusable threshold must not seat the epoch, tau=%v",
			tau,
		)
	}
}

// parkingStakeProvider blocks the first stake read until released, so a test
// can hold a committee computation open across an epoch boundary.
type parkingStakeProvider struct {
	StakeDistributionProvider
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *parkingStakeProvider) GetStakeDistribution(
	epoch uint64,
) (map[string]uint64, uint64, error) {
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return p.StakeDistributionProvider.GetStakeDistribution(epoch)
}

func TestCertificateQuorumComputationStraddlingBoundaryIsNotMemoized(
	t *testing.T,
) {
	t.Parallel()

	params := &fakeParamsProvider{tau: big.NewRat(11, 20)}
	fixture := newQuorumCertificateFixture(t, params)
	epoch := fixture.committee.committee.Epoch
	epochs := &advancingEpochProvider{}
	epochs.current.Store(epoch - 1)
	fixture.mgr.epochProvider = epochs
	parking := &parkingStakeProvider{
		StakeDistributionProvider: fixture.mgr.stakeProvider,
		entered:                   make(chan struct{}),
		release:                   make(chan struct{}),
	}
	fixture.mgr.stakeProvider = parking
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(parking.release) }) }
	defer release()

	// The computation reads the threshold carried forward from the previous
	// epoch, then parks in the stake provider.
	done := make(chan error, 1)
	go func() {
		_, err := fixture.mgr.CommitteeForEpoch(epoch)
		done <- err
	}()
	<-parking.entered

	// The epoch begins and enacts a higher threshold while it is parked.
	params.mu.Lock()
	params.tauByEpoch = map[uint64]*big.Rat{epoch: big.NewRat(3, 4)}
	params.mu.Unlock()
	epochs.current.Store(epoch)
	fixture.mgr.handleEpochTransition(event.EpochTransitionEvent{
		PreviousEpoch: epoch - 1,
		NewEpoch:      epoch,
	})
	release()
	require.NoError(t, <-done)

	// 310 of 550 meets 11/20 but not 3/4.
	err := fixture.validate(t, quorumJustOver55Percent...)
	require.ErrorIs(t, err, ErrQuorumNotMet)
	require.ErrorContains(t, err, "threshold 3/4")
}

func TestCertificateQuorumValidationStraddlingBoundaryUsesEnactedThreshold(
	t *testing.T,
) {
	t.Parallel()

	params := &fakeParamsProvider{tau: big.NewRat(11, 20)}
	fixture := newQuorumCertificateFixture(t, params)
	epoch := fixture.committee.committee.Epoch
	epochs := &advancingEpochProvider{}
	epochs.current.Store(epoch - 1)
	fixture.mgr.epochProvider = epochs
	parking := &parkingStakeProvider{
		StakeDistributionProvider: fixture.mgr.stakeProvider,
		entered:                   make(chan struct{}),
		release:                   make(chan struct{}),
	}
	fixture.mgr.stakeProvider = parking
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(parking.release) }) }
	defer release()

	votes := fixture.committee.signVotes(
		t,
		fixture.msg,
		quorumJustOver55Percent...,
	)
	cert, err := BuildEbCertificate(
		77,
		lcommon.NewBlake2b256([]byte("eb")),
		fixture.committee.committee,
		votes,
	)
	require.NoError(t, err)

	// The validation reads the threshold carried forward from the previous
	// epoch, then parks in the stake provider.
	done := make(chan error, 1)
	go func() {
		done <- fixture.mgr.ValidateDijkstraCertificate(
			epoch,
			cert.Signers,
			cert.AggregatedSignature,
			fixture.msg,
		)
	}()
	<-parking.entered

	// The epoch begins and enacts a higher threshold while it is parked.
	params.mu.Lock()
	params.tauByEpoch = map[uint64]*big.Rat{epoch: big.NewRat(3, 4)}
	params.mu.Unlock()
	epochs.current.Store(epoch)
	fixture.mgr.handleEpochTransition(event.EpochTransitionEvent{
		PreviousEpoch: epoch - 1,
		NewEpoch:      epoch,
	})
	release()

	// 310 of 550 meets 11/20 but not 3/4.
	err = <-done
	require.ErrorIs(t, err, ErrQuorumNotMet)
	require.ErrorContains(t, err, "threshold 3/4")
}
