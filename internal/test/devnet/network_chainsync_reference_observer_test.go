//go:build linux && devnet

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

package devnet

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	mithrilidentity "github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol/chainsync"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func TestReferenceNodeTargetObserverStartsBeforeEndpointAndBindsExactSource(
	t *testing.T,
) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	directory, err := os.MkdirTemp("/tmp", "dingo-reference-observer-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(directory)) })
	socket := filepath.Join(directory, "node.socket")
	blocks, err := fixtures.GenerateConwayChainWithTransactions(
		1,
		common.Blake2b256{},
		100,
		10,
		8,
	)
	require.NoError(t, err)
	block := blocks[0]
	target := mithrilidentity.Point{
		Slot: block.SlotNumber(), Hash: hex.EncodeToString(block.Hash().Bytes()),
	}
	observer, err := startReferenceNodeTargetObserver(
		ctx,
		socket,
		target,
		experiment.NewJournal(io.Discard),
	)
	require.NoError(t, err)
	t.Cleanup(observer.Stop)

	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() {
		if closeErr := listener.Close(); closeErr != nil &&
			!errors.Is(closeErr, net.ErrClosed) {
			require.NoError(t, closeErr)
		}
	})
	serverDone := make(chan error, 1)
	go serveReferenceNodeTargetBlock(ctx, listener, block, serverDone)

	identity, err := experiment.InspectProcess(os.Getpid())
	require.NoError(t, err)
	process := &experiment.Process{
		Spec: experiment.ProcessSpec{Generation: 7}, Identity: identity,
	}
	require.NoError(t, observer.Bind(process))
	require.NoError(t, observer.Release(func(referenceNodeTargetEvidence) error {
		return nil
	}))
	evidence, err := observer.Wait(ctx)
	require.NoError(t, err)
	require.Equal(t, target, evidence.Point)
	require.Equal(t, uint64(1), evidence.Session)
	require.Positive(t, evidence.Occurrence)
	require.Equal(t, socket, evidence.Endpoint)
	require.Equal(t, process.Identity, evidence.Process)
	require.Equal(t, os.Getpid(), evidence.PeerCredentials.PID)
	require.Equal(t, process.Spec.Generation, evidence.ProcessGeneration)
	require.Equal(t, identity.BootID, evidence.Controller.BootID)
	require.Equal(t, identity.NetworkNamespace, evidence.Controller.NetworkNamespace)
	require.Equal(t, identity.TimeNamespace, evidence.Controller.TimeNamespace)
	require.NotZero(t, evidence.HostClock.WallUTC)
	require.NotZero(t, evidence.Clock.At)
	observer.Stop()
	select {
	case err = <-serverDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(context.Cause(ctx))
	}
}

func serveReferenceNodeTargetBlock(
	ctx context.Context,
	listener net.Listener,
	block common.Block,
	done chan<- error,
) {
	wire, err := listener.Accept()
	if err != nil {
		done <- err
		return
	}
	tip := chainsync.Tip{
		Point:       pcommon.NewPoint(block.SlotNumber(), block.Hash().Bytes()),
		BlockNumber: block.BlockNumber(),
	}
	sent := false
	server, err := ouroboros.NewConnection(
		ouroboros.WithConnection(wire),
		ouroboros.WithNetworkMagic(mainnetNetworkMagic),
		ouroboros.WithNodeToNode(false),
		ouroboros.WithServer(true),
		ouroboros.WithChainSyncConfig(chainsync.NewConfig(
			chainsync.WithFindIntersectFunc(
				func(_ chainsync.CallbackContext, _ []pcommon.Point) (pcommon.Point, chainsync.Tip, error) {
					return pcommon.NewPointOrigin(), tip, nil
				},
			),
			chainsync.WithRequestNextFunc(
				func(callback chainsync.CallbackContext) error {
					if sent {
						return callback.Server.AwaitReply()
					}
					sent = true
					return callback.Server.RollForward(
						uint(block.Type()),
						block.Cbor(),
						tip,
					)
				},
			),
		)),
	)
	if err != nil {
		done <- err
		return
	}
	select {
	case <-ctx.Done():
	case serverErr := <-server.ErrorChan():
		if serverErr != nil {
			done <- serverErr
			return
		}
	}
	done <- server.Close(context.WithoutCancel(ctx))
}

func TestReferenceNodeTargetObserverRejectsRelabeledPeerGeneration(t *testing.T) {
	identity, err := experiment.InspectProcess(os.Getpid())
	require.NoError(t, err)
	wrong := identity
	wrong.StartTicks++
	joined := make(chan struct{})
	close(joined)
	started := time.Now()
	observer := &selectedChainReferenceNodeObserver{
		started: started,
		cancel:  func() {},
		observers: &ChainObservers{
			cancel: func() {}, joined: joined,
		},
		matched: make(chan referenceNodeTargetEvidence, 1),
	}
	require.NoError(t, observer.Bind(&experiment.Process{
		Spec: experiment.ProcessSpec{Generation: 9}, Identity: wrong,
	}))
	_, err = observer.targetEvidence(referenceNodeTargetOccurrence{
		observation: ChainObservation{
			Session: 1, At: started.Add(time.Millisecond),
		},
		occurrence: 1,
		hostClock:  experiment.ReadHostClockPair(),
		clock: experiment.ClockQuality{
			At: time.Now().UTC(), Synchronized: true,
		},
		peer: identity,
	})
	require.ErrorContains(t, err, "invalid reference node target occurrence")
}

func TestReferenceNodeTargetObserverJoinsCallbacksBeforeNoMatch(t *testing.T) {
	identity, err := experiment.InspectProcess(os.Getpid())
	require.NoError(t, err)
	joined := make(chan struct{})
	stopStarted := make(chan struct{})
	var stopOnce sync.Once
	stop := func() { stopOnce.Do(func() { close(stopStarted) }) }
	started := time.Now()
	observer := &selectedChainReferenceNodeObserver{
		started: started,
		cancel:  stop,
		observers: &ChainObservers{
			cancel: stop, joined: joined,
		},
		matched: make(chan referenceNodeTargetEvidence, 1),
	}
	process := &experiment.Process{
		Spec: experiment.ProcessSpec{Generation: 4}, Identity: identity,
	}
	require.NoError(t, observer.Bind(process))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result := make(chan referenceNodeTargetResult, 1)
	go func() {
		evidence, waitErr := observer.Wait(ctx)
		result <- referenceNodeTargetResult{Evidence: evidence, Err: waitErr}
	}()
	<-stopStarted
	evidence, err := observer.targetEvidence(referenceNodeTargetOccurrence{
		observation: ChainObservation{
			Session: 2, At: started.Add(time.Millisecond),
		},
		occurrence: 3,
		hostClock:  experiment.ReadHostClockPair(),
		clock: experiment.ClockQuality{
			At: time.Now().UTC(), Synchronized: true,
		},
		peer: identity,
	})
	require.NoError(t, err)
	observer.matched <- evidence
	select {
	case <-result:
		t.Fatal("observer returned before callback join")
	default:
	}
	close(joined)
	observation := <-result
	require.NoError(t, observation.Err)
	require.Equal(t, identity, observation.Evidence.Process)
	require.Equal(t, uint64(2), observation.Evidence.Session)
	require.Equal(t, uint64(3), observation.Evidence.Occurrence)
}

func TestReferenceNodeResourceLeaseSerializesExactEndpoints(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	first, err := acquireReferenceNodeResourceLease(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Close()) })
	second, err := acquireReferenceNodeResourceLease(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close()) })
	require.NotEqual(t, first.ChainDBServerPort, second.ChainDBServerPort)
	require.NotEqual(t, first.TracerEKGPort, second.TracerEKGPort)
	require.NotEqual(t, first.TracerPromPort, second.TracerPromPort)
	require.NoError(t, first.Validate(
		root,
		first.ChainDBServerPort,
		first.ExplorerPort,
	))
	require.NoError(t, first.Close())
	third, err := acquireReferenceNodeResourceLease(root)
	require.NoError(t, err)
	defer func() { require.NoError(t, third.Close()) }()
	require.Equal(t, first.ChainDBServerPort, third.ChainDBServerPort)
	require.Equal(t, first.ExplorerPort, third.ExplorerPort)
	require.Equal(t, first.TracerEKGPort, third.TracerEKGPort)
	require.Equal(t, first.TracerPromPort, third.TracerPromPort)
}

func TestReferenceNodeResourceLeaseSkipsBoundEndpoint(t *testing.T) {
	t.Parallel()
	var root string
	var seed *referenceNodeResourceLease
	var listener net.Listener
	var err error
	for range 32 {
		root = t.TempDir()
		seed, err = acquireReferenceNodeResourceLease(root)
		require.NoError(t, err)
		listener, err = net.Listen(
			"tcp4",
			fmt.Sprintf("127.0.0.1:%d", seed.ChainDBServerPort),
		)
		if err == nil {
			break
		}
		require.NoError(t, seed.Close())
	}
	require.NoError(t, err)
	preferredGroup := (int(seed.ChainDBServerPort) - referenceNodePortBase) /
		referenceNodePortsPerGroup
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	require.NoError(t, seed.Close())

	canonical, err := canonicalReferenceArtifactDirectory(root)
	require.NoError(t, err)
	lease, err := acquireReferenceNodeResourceLeaseFromGroup(
		canonical,
		preferredGroup,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lease.Close()) })
	require.NotEqual(t, seed.ChainDBServerPort, lease.ChainDBServerPort)
}

func TestReferenceNodeResourceLeaseCoordinatesPublishedPairLocks(
	t *testing.T,
) {
	artifactRoot := t.TempDir()
	canonical, err := canonicalReferenceArtifactDirectory(artifactRoot)
	require.NoError(t, err)
	lockRoot := filepath.Join(
		os.TempDir(),
		fmt.Sprintf("dingo-reference-node-ports-%d", os.Getuid()),
	)
	if err = os.Mkdir(lockRoot, 0o700); err != nil {
		require.ErrorIs(t, err, os.ErrExist)
	}
	start := referenceNodeResourceGroups / 4
	server := uint16(
		referenceNodePortBase + start*referenceNodePortsPerGroup,
	)
	explorer, ekg, prometheus := server+1, server+2, server+3
	publishedPath := func(first, second uint16) string {
		return filepath.Join(
			lockRoot,
			fmt.Sprintf("%d-%d.lock", first, second),
		)
	}
	parentSecondPair, acquired, err := acquireReferenceNodeResourceLock(
		publishedPath(ekg, prometheus),
	)
	require.NoError(t, err)
	require.True(t, acquired)
	fallback, err := acquireReferenceNodeResourceLeaseFromGroup(
		canonical,
		start,
	)
	require.NoError(t, err)
	require.NotEqual(t, server, fallback.ChainDBServerPort)
	parentFirstPair, acquired, err := acquireReferenceNodeResourceLock(
		publishedPath(server, explorer),
	)
	require.NoError(t, err)
	require.True(t, acquired, "partial new-lease locks were not released")
	require.NoError(t, releaseReferenceNodeResourceLocks(parentFirstPair))
	require.NoError(t, fallback.Close())
	require.NoError(t, releaseReferenceNodeResourceLocks(parentSecondPair))

	lease, err := acquireReferenceNodeResourceLeaseFromGroup(canonical, start)
	require.NoError(t, err)
	require.Equal(t, server, lease.ChainDBServerPort)
	for _, path := range []string{
		publishedPath(server, explorer),
		publishedPath(ekg, prometheus),
	} {
		file, pairAcquired, pairErr := acquireReferenceNodeResourceLock(path)
		require.NoError(t, pairErr)
		require.False(t, pairAcquired)
		require.Nil(t, file)
	}
	require.NoError(t, lease.Close())

	for _, path := range []string{
		publishedPath(server, explorer),
		publishedPath(ekg, prometheus),
	} {
		file, pairAcquired, pairErr := acquireReferenceNodeResourceLock(path)
		require.NoError(t, pairErr)
		require.True(t, pairAcquired)
		require.NoError(t, releaseReferenceNodeResourceLocks(file))
	}
	reused, err := acquireReferenceNodeResourceLeaseFromGroup(canonical, start)
	require.NoError(t, err)
	require.Equal(t, server, reused.ChainDBServerPort)
	require.NoError(t, reused.Close())
}
