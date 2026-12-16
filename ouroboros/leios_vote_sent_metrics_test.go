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

package ouroboros

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestLeiosVoteOfferCountsSentBytes(t *testing.T) {
	t.Parallel()

	o := newTestOuroborosWithLeiosDB(t)
	o.registerer = newTrackingRegisterer(prometheus.NewRegistry())
	o.initLeiosMetrics()
	vote := lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: lcommon.NewBlake2b256(bytes.Repeat([]byte{1}, 32)),
		VoterId:          3,
		VoteSignature:    bytes.Repeat([]byte{0x80}, 670),
	}
	raw, err := cbor.Encode(vote)
	require.NoError(t, err)

	o.countLeiosVoteSent(&leiosForgedEBEntry{vote: &vote})
	o.countLeiosVoteSent(&leiosForgedEBEntry{vote: &vote})
	// An offer that is not a vote adds nothing.
	o.countLeiosVoteSent(&leiosForgedEBEntry{})

	require.Equal(
		t,
		float64(2*len(raw)),
		promtest.ToFloat64(o.leiosMetrics.votesSentBytes),
	)
}
