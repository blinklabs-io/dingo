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

package consensus

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func TestTachysVRFFreeProviderIsDistinctFromTachys(t *testing.T) {
	t.Parallel()

	free := NewTachysVRFFreeProvider()
	require.Equal(t, TachysVRFFreeProviderName, free.Name())
	require.NotEqual(t, TachysProviderName, free.Name())
	// A VRF-free chain is not a CIP-0177 chain: peers and databases of the
	// other kinds must not accept it as one.
	require.NotEqual(t, TachysIdentity, free.NetworkIdentity())
	require.NotEqual(t, TachysIdentity, free.DatabaseIdentity())
	require.NotEqual(t, TachysIdentity, free.ScheduleIdentity())
	require.NotEqual(t, PraosIdentity, free.NetworkIdentity())
	require.NotEqual(
		t,
		NetworkMagic(42, TachysIdentity),
		NetworkMagic(42, free.NetworkIdentity()),
	)

	require.True(t, free.VRFFree())
	require.False(t, NewTachysProvider().VRFFree())
	require.False(t, NewPraosProvider().VRFFree())
}

func TestIsTachysCoversBothTachysProviders(t *testing.T) {
	t.Parallel()

	require.True(t, IsTachys(NewTachysProvider()))
	require.True(t, IsTachys(NewTachysVRFFreeProvider()))
	require.False(t, IsTachys(NewPraosProvider()))
	require.False(t, IsTachys(nil))
}

func TestTachysVRFFreeProviderRoutesToTachysSchedule(t *testing.T) {
	t.Parallel()

	provider := NewTachysVRFFreeProvider()
	verifier := &recordingHeaderVerifier{}
	require.NoError(t, provider.ValidateHeader(
		context.Background(), verifier, nil, true, true,
	))
	require.True(t, verifier.called)

	var gotIdentity string
	var gotKind LeaderScheduleKind
	_, err := provider.NewLeaderScheduler(
		func(identity string, kind LeaderScheduleKind) (LeaderScheduler, error) {
			gotIdentity = identity
			gotKind = kind
			return &testScheduler{}, nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, provider.ScheduleIdentity(), gotIdentity)
	require.Equal(t, LeaderScheduleTachys, gotKind)
}

func TestTachysVRFFreePluginIsRegistered(t *testing.T) {
	t.Parallel()

	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	provider, err := plugin.Resolve[Provider](
		context.Background(), host, plugin.CapabilityConsensus,
		TachysVRFFreeProviderName, nil, struct{}{},
	)
	require.NoError(t, err)
	require.True(t, provider.VRFFree())
	require.NoError(t, host.Stop(context.Background()))
}
