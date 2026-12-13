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
	"math/big"
	"strconv"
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
