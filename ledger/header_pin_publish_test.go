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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// lockWait bounds a wait that a lock-order defect turns into a deadlock. The
// tests recover from one, so it is far shorter than testutil.AsyncWait.
const lockWait = 10 * time.Second

// pinPublisher is a production publication that runs beside header admission.
type pinPublisher struct {
	// start queues the publication. The caller holds ls.Lock when queued is
	// set, as the ledger writer does.
	start func()

	// queued reports that start needs ls.Lock.
	queued bool

	// done is closed when the publisher has returned.
	done chan struct{}

	// applied reports that the publication is visible in the snapshots.
	applied func() bool
}

// run starts the publication as its production caller does.
func (p pinPublisher) run(ls *LedgerState) {
	if p.queued {
		ls.Lock()
		defer ls.Unlock()
	}

	p.start()
}

// bumpPublisher is the protocol-version evaluation goroutine.
func bumpPublisher(t *testing.T, f *blockfetchRollbackFixture) pinPublisher {
	t.Helper()

	ls := f.ls
	update, err := cbor.Encode(map[uint64]any{
		14: lcommon.ProtocolParametersProtocolVersion{Major: 9, Minor: 0},
	})
	require.NoError(t, err)
	require.NoError(t, fxSeedPParamUpdate(
		t, ls.db, []byte{0xaa}, update, 10, 0,
	))

	ls.Lock()
	defer ls.Unlock()

	// k=1, f=0.001: the voting window exceeds the epoch, so every block of
	// the epoch counts.
	ls.config.CardanoNodeConfig = newBabbageQuorumCfg(t, 1, "0.001")
	ls.currentEra = eras.BabbageEraDesc
	ls.currentEpoch = ls.epochCache[0]
	ls.currentPParams = &babbage.BabbageProtocolParameters{
		ProtocolMajor:      8,
		MaxBlockBodySize:   65536,
		MaxTxSize:          16384,
		MaxBlockHeaderSize: 1100,
	}
	ls.transitionInfo = hardfork.NewTransitionUnknown()
	ls.publishSnapshotsLocked()

	done := make(chan struct{})

	return pinPublisher{
		start: func() {
			ls.queueProtocolVersionBumpEvaluation(context.Background())

			go func() {
				defer close(done)
				ls.protocolVersionEvalWG.Wait()
			}()
		},
		queued:  true,
		done:    done,
		applied: transitionKnown(ls),
	}
}

// stabilityPublisher is the hard-fork initiation stability goroutine, with a
// ratifiable action that crosses an era.
func stabilityPublisher(
	t *testing.T,
	f *blockfetchRollbackFixture,
) pinPublisher {
	t.Helper()

	return stabilityPublisherTo(t, f, 7)
}

// stabilityPublisherTo is stabilityPublisher for an action that moves a
// ledger at protocol major 9 to major target.
func stabilityPublisherTo(
	t *testing.T,
	f *blockfetchRollbackFixture,
	target uint,
) pinPublisher {
	t.Helper()

	const epochID = 1

	ls := f.ls
	seedRatifiableBootstrapHardForkInitiation(t, ls.db, epochID, target)

	pparams := mockledger.NewMockConwayProtocolParams()
	pparams.ProtocolVersion.Major = 9

	ls.Lock()
	defer ls.Unlock()

	// The voting window exceeds the epoch, so every tip is past the deadline.
	ls.config.CardanoNodeConfig = newBabbageQuorumCfg(t, 1, "0.001")
	ls.currentEra = eras.ConwayEraDesc
	ls.currentEpoch = newTestEpoch(epochID, 0, 1000, eras.ConwayEraDesc.Id)
	ls.ledgerEpoch = epochID
	ls.currentPParams = &pparams
	ls.transitionInfo = hardfork.NewTransitionUnknown()
	ls.publishSnapshotsLocked()

	done := make(chan struct{})

	return pinPublisher{
		start: func() {
			ls.evaluateHardForkInitiationStability(context.Background())

			go func() {
				defer close(done)

				poll := time.NewTicker(time.Millisecond)
				defer poll.Stop()

				for ls.hfiStabilityEvalInFlight.Load() {
					<-poll.C
				}
			}()
		},
		queued:  true,
		done:    done,
		applied: transitionKnown(ls),
	}
}

// forgedPublisher is the block producer's self-validation of a block in the
// next epoch, which forecasts the epoch cache.
func forgedPublisher(t *testing.T, f *blockfetchRollbackFixture) pinPublisher {
	t.Helper()

	ls := f.ls

	ls.Lock()
	defer ls.Unlock()

	ls.currentEra = eras.BabbageEraDesc
	ls.config.CardanoNodeConfig.ShelleyGenesisHash = strings.Repeat("11", 32)
	ls.currentEpoch = ls.epochCache[0]
	ls.publishSnapshotsLocked()

	block := headerOnlyBlock{header: mockHeader{
		hash:        f.forkBHash,
		prevHash:    f.forkAHash,
		blockNumber: f.currentTip.BlockNumber + 3,
		slot:        1005,
	}}
	done := make(chan struct{})

	return pinPublisher{
		start: func() {
			go func() {
				defer close(done)

				// The header carries no proofs, so validation fails after
				// the forecast; applied checks that the forecast ran.
				err := ls.ValidateForgedBlock(context.Background(), block, nil)
				t.Logf("ValidateForgedBlock returned: %v", err)
			}()
		},
		done: done,
		applied: func() bool {
			return len(ls.loadConsensusSnapshot().epochCache) == 2
		},
	}
}

func transitionKnown(ls *LedgerState) func() bool {
	return func() bool {
		return ls.loadConsensusSnapshot().transitionInfo.State ==
			hardfork.TransitionKnown
	}
}

// TestHeaderPinRealPublisher: header admission, block delivery and a
// production snapshot publication all finish, whichever publisher it is.
//
// Header admission holds the generation pin (txValidationCommitMutex, read)
// while it takes chainsyncBlockfetchMutex. The block-fetch handler holds that
// mutex while it takes the ledger read lock. A publisher that held the ledger
// lock while it waited for the pin closed the ring.
func TestHeaderPinRealPublisher(t *testing.T) {
	t.Parallel()

	runHeaderPinRing(t, "bump evaluation", bumpPublisher)
	runHeaderPinRing(t, "forged block epoch forecast", forgedPublisher)
}

// TestHeaderPinLedgerLockCycle is TestHeaderPinRealPublisher for the
// hard-fork initiation stability evaluation.
func TestHeaderPinLedgerLockCycle(t *testing.T) {
	t.Parallel()

	runHeaderPinRing(t, "stability evaluation", stabilityPublisher)
}

func runHeaderPinRing(
	t *testing.T,
	name string,
	prepare func(*testing.T, *blockfetchRollbackFixture) pinPublisher,
) {
	t.Helper()

	t.Run(name+", control", func(t *testing.T) {
		t.Parallel()
		headerPinRing(t, prepare, false)
	})
	t.Run(name+", pinned", func(t *testing.T) {
		t.Parallel()
		headerPinRing(t, prepare, true)
	})
}

// headerPinRing stages the three parties so that each has what the next one
// needs. Without a pin the publisher finishes first.
func headerPinRing(
	t *testing.T,
	prepare func(*testing.T, *blockfetchRollbackFixture) pinPublisher,
	pinned bool,
) {
	t.Helper()

	f := newBlockfetchRollbackFixture(t)
	ls := f.ls
	f.queueForkAHeaderAndStartBatch(t)
	publisher := prepare(t, f)
	require.False(t, publisher.applied())

	// Stop admission once, after the pin and before it asks for the
	// block-fetch mutex: the handler reads the active connection there.
	var once sync.Once

	atSeam := make(chan struct{})
	resume := make(chan struct{})
	ls.config.GetActiveConnectionFunc = func() *ouroboros.ConnectionId {
		once.Do(func() {
			close(atSeam)
			<-resume
		})

		return nil
	}

	// A header with a current verdict is pinned by admission.
	var generation uint64
	if pinned {
		generation = ls.CurrentHeaderCryptoVerificationGeneration()
		require.NotZero(t, generation)
	}

	header := mockHeader{
		hash:        f.forkBHash,
		prevHash:    f.forkAHash,
		blockNumber: f.currentTip.BlockNumber + 2,
		slot:        f.currentTip.Point.Slot + 20,
	}
	point := ocommon.NewPoint(header.slot, header.hash.Bytes())
	admitted := make(chan struct{})

	go func() {
		defer close(admitted)

		ls.handleEventChainsync(event.NewEvent(
			ChainsyncEventType,
			ChainsyncEvent{
				ConnectionId:                       f.connId,
				BlockHeader:                        header,
				HeaderCryptoVerificationGeneration: generation,
				Point:                              point,
				Tip: ochainsync.Tip{
					Point:       point,
					BlockNumber: header.blockNumber,
				},
			},
		))
	}()

	testutil.RequireReceive(
		t, atSeam, testutil.AsyncWait, "admission reads the active connection",
	)

	free := ls.txValidationCommitMutex.TryLock()
	if free {
		ls.txValidationCommitMutex.Unlock()
	}

	require.Equal(t, !pinned, free, "generation pin at the seam")

	publisher.run(ls)

	if pinned {
		requirePinWriterQueued(t, ls)
	} else {
		testutil.RequireReceive(
			t, publisher.done, testutil.AsyncWait,
			"publisher finishes without a pin",
		)
	}

	delivered := make(chan struct{})

	go func() {
		defer close(delivered)

		ls.handleEventBlockfetch(f.forkABlockEvent())
	}()

	// The delivery either waits with the block-fetch mutex held, or is not
	// held up at all.
	require.Eventually(t, func() bool {
		select {
		case <-delivered:
			return true
		default:
			return !tryLocker(&ls.chainsyncBlockfetchMutex)
		}
	}, testutil.AsyncWait, time.Millisecond)

	close(resume)

	if !closedWithin(lockWait, admitted, delivered, publisher.done) {
		fetchFree := tryLocker(&ls.chainsyncBlockfetchMutex)
		ledgerFree := tryLocker(ls)

		// Break the ring so that no goroutine outlives the test and the
		// fixture can close.
		if pinned && !fetchFree && !ledgerFree {
			passPinWriters(t, ls)
			<-publisher.done
			<-delivered
			<-admitted
		}

		t.Fatalf(
			"deadlock: block-fetch mutex free=%t, ledger lock free=%t",
			fetchFree, ledgerFree,
		)
	}

	require.True(t, publisher.applied(), "publisher published")
	require.Zero(t, ls.txValidationTransitions.Load())
	require.Equal(t, point.Hash, ls.chain.HeaderTip().Point.Hash)
}

// TestHeaderPinRecoveryRing: header admission, a chain recovery and an
// evaluation's publication all finish.
//
// It is the ring of TestHeaderPinRealPublisher with another holder of
// chainsyncBlockfetchMutex: a recovery keeps that mutex while its rollback
// preflight takes the ledger read lock.
func TestHeaderPinRecoveryRing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prepare func(*testing.T, *blockfetchRollbackFixture) pinPublisher
		pinned  bool
	}{
		{name: "bump evaluation, control", prepare: bumpPublisher},
		{name: "bump evaluation, pinned", prepare: bumpPublisher, pinned: true},
		{name: "stability evaluation, control", prepare: stabilityPublisher},
		{
			name:    "stability evaluation, pinned",
			prepare: stabilityPublisher,
			pinned:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			recoveryPinRing(t, tt.prepare, tt.pinned)
		})
	}
}

// recoveryPinRing stages admission with its pin, the recovery with the
// block-fetch mutex and the publisher, in that order, and then lets the first
// two go on. Without a pin the publisher finishes first.
func recoveryPinRing(
	t *testing.T,
	prepare func(*testing.T, *blockfetchRollbackFixture) pinPublisher,
	pinned bool,
) {
	t.Helper()

	f := newBlockfetchRollbackFixture(t)
	ls := f.ls
	publisher := prepare(t, f)
	require.False(t, publisher.applied())

	resume, admitted := admitToSeam(t, f, pinned)
	freeBarrier := holdChainBarrier(t, ls)
	recovered := make(chan struct{})

	go func() {
		defer close(recovered)

		if err := ls.withRollbackBoundary(func() error {
			return ls.rewindPrimaryChainAtTipForRecovery(f.ancestorTip.Point)
		}); err != nil {
			t.Errorf("recovery: %v", err)
		}
	}()

	// The chain barrier stops the recovery with the block-fetch mutex held and
	// its preflight, which reads the ledger, still to run.
	require.Eventually(t, func() bool {
		return !tryLocker(&ls.chainsyncBlockfetchMutex)
	}, testutil.AsyncWait, time.Millisecond, "recovery takes the mutex")

	publisher.run(ls)

	if pinned {
		requirePinWriterQueued(t, ls)
	} else {
		testutil.RequireReceive(
			t, publisher.done, testutil.AsyncWait,
			"publisher finishes without a pin",
		)
	}

	freeBarrier()
	close(resume)

	if !closedWithin(lockWait, admitted, recovered, publisher.done) {
		fetchFree := tryLocker(&ls.chainsyncBlockfetchMutex)
		ledgerFree := tryLocker(ls)

		// Break the ring so that no goroutine outlives the test and the
		// fixture can close.
		if pinned && !fetchFree && !ledgerFree {
			passPinWriters(t, ls)
			<-publisher.done
			<-recovered
			<-admitted
		}

		t.Fatalf(
			"deadlock: block-fetch mutex free=%t, ledger lock free=%t",
			fetchFree, ledgerFree,
		)
	}

	require.True(t, publisher.applied(), "publisher published")
	require.Zero(t, ls.txValidationTransitions.Load())
	require.Equal(t, f.ancestorTip.Point, ls.chain.Tip().Point)
}

// admitToSeam starts the admission of a header that extends the chain, and
// returns once it waits, with its pin if pinned, just before it asks for the
// block-fetch mutex. Closing resume lets it go on; admitted is closed when it
// has returned.
func admitToSeam(
	t *testing.T,
	f *blockfetchRollbackFixture,
	pinned bool,
) (resume, admitted chan struct{}) {
	t.Helper()

	ls := f.ls
	atSeam := make(chan struct{})
	resume = make(chan struct{})
	admitted = make(chan struct{})

	var once sync.Once

	ls.config.GetActiveConnectionFunc = func() *ouroboros.ConnectionId {
		once.Do(func() {
			close(atSeam)
			<-resume
		})

		return nil
	}

	var generation uint64
	if pinned {
		generation = ls.CurrentHeaderCryptoVerificationGeneration()
		require.NotZero(t, generation)
	}

	header := mockHeader{
		hash:        f.forkAHash,
		prevHash:    lcommon.NewBlake2b256(f.currentTip.Point.Hash),
		blockNumber: f.currentTip.BlockNumber + 1,
		slot:        f.currentTip.Point.Slot + 10,
	}
	point := ocommon.NewPoint(header.slot, header.hash.Bytes())

	go func() {
		defer close(admitted)

		ls.handleEventChainsync(event.NewEvent(
			ChainsyncEventType,
			ChainsyncEvent{
				ConnectionId:                       f.connId,
				BlockHeader:                        header,
				HeaderCryptoVerificationGeneration: generation,
				Point:                              point,
				Tip: ochainsync.Tip{
					Point:       point,
					BlockNumber: header.blockNumber,
				},
			},
		))
	}()

	testutil.RequireReceive(
		t, atSeam, testutil.AsyncWait, "admission reads the active connection",
	)
	require.Equal(
		t, !pinned, tryLocker(&ls.txValidationCommitMutex),
		"generation pin at the seam",
	)

	return resume, admitted
}

// holdChainBarrier holds the chain's mutation barrier, as another change to
// the chain does, until the returned function is called. The chain stays as it
// was.
func holdChainBarrier(t *testing.T, ls *LedgerState) func() {
	t.Helper()

	errReleased := errors.New("barrier released")
	held := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		_, err := ls.chain.RollbackDeferredWithPreflight(
			context.Background(), ls.chain.Tip().Point,
			func() error {
				close(held)
				<-release

				return errReleased
			},
		)
		done <- err
	}()

	testutil.RequireReceive(t, held, testutil.AsyncWait, "barrier held")

	return func() {
		close(release)
		require.ErrorIs(t, <-done, errReleased)
	}
}

// TestPublisherLockOrder checks the order every publisher outside a durable
// transition follows: begin a validation transition before the ledger lock,
// publish, release the lock, and only then finish the transition.
func TestPublisherLockOrder(t *testing.T) {
	t.Parallel()

	fromFixture := func(
		prepare func(*testing.T, *blockfetchRollbackFixture) pinPublisher,
	) func(*testing.T) (*LedgerState, <-chan struct{}) {
		return func(t *testing.T) (*LedgerState, <-chan struct{}) {
			t.Helper()

			f := newBlockfetchRollbackFixture(t)
			publisher := prepare(t, f)
			require.True(t, publisher.queued)
			f.ls.Lock()
			publisher.start()

			return f.ls, publisher.done
		}
	}

	tests := []struct {
		name string
		// start returns with the ledger lock held by the test and the
		// publisher on its way to that lock.
		start func(*testing.T) (*LedgerState, <-chan struct{})
	}{
		{name: "bump evaluation", start: fromFixture(bumpPublisher)},
		{name: "stability evaluation", start: fromFixture(stabilityPublisher)},
		{name: "epoch cache advance", start: startAdvanceUnderLock},
		{name: "ledger start", start: startLedgerUnderLock},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ls, done := tt.start(t)
			before := ls.loadConsensusSnapshot().generation

			began := conditionWithin(lockWait, func() bool {
				return ls.txValidationTransitions.Load() == 1
			})
			if !began {
				ls.Unlock()
				<-done
				t.Fatal("no transition begun before the ledger lock")
			}

			// Stop the publisher at its publication, with the ledger lock.
			ls.txValidationCommitMutex.RLock()
			ls.Unlock()
			requirePinWriterQueued(t, ls)
			require.False(t, tryLocker(ls), "publisher holds the ledger lock")

			// Let it publish, and stop it again at the finish: a reader
			// queued behind the publication goes ahead of the next writer.
			held := queuePinReader(t, ls)
			ls.txValidationCommitMutex.RUnlock()
			<-held

			published := ls.loadConsensusSnapshot().generation != before
			unlocked := conditionWithin(lockWait, func() bool {
				return tryLocker(ls) && tryLocker(&ls.rollbackMutex)
			})
			open := ls.txValidationTransitions.Load()
			ls.txValidationCommitMutex.RUnlock()
			testutil.RequireReceive(
				t, done, testutil.AsyncWait, "publisher returns",
			)

			require.True(t, published, "published inside the transition")
			require.True(t, unlocked, "locks released before the finish")
			require.Equal(t, int64(1), open, "transition open after the unlock")
			require.Zero(t, ls.txValidationTransitions.Load())
		})
	}
}

// TestEvaluationWithoutResultIgnoresPins: an evaluation with nothing to
// publish opens no transition, so it finishes while a header pin is held.
func TestEvaluationWithoutResultIgnoresPins(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prepare func(*testing.T, *blockfetchRollbackFixture) pinPublisher
	}{
		{
			name: "bump evaluation, version already in force",
			prepare: func(
				t *testing.T, f *blockfetchRollbackFixture,
			) pinPublisher {
				t.Helper()

				publisher := bumpPublisher(t, f)
				f.ls.Lock()
				defer f.ls.Unlock()

				f.ls.currentPParams = &babbage.BabbageProtocolParameters{
					ProtocolMajor: 9,
				}
				f.ls.publishSnapshotsLocked()

				return publisher
			},
		},
		{
			name: "stability evaluation, action within the era",
			prepare: func(
				t *testing.T, f *blockfetchRollbackFixture,
			) pinPublisher {
				t.Helper()

				return stabilityPublisherTo(t, f, 9)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newBlockfetchRollbackFixture(t)
			ls := f.ls
			publisher := tt.prepare(t, f)

			release, ok := ls.PinHeaderCryptoVerificationGeneration(
				ls.CurrentHeaderCryptoVerificationGeneration(),
			)
			require.True(t, ok)

			publisher.run(ls)
			finished := closedWithin(lockWait, publisher.done)
			release()
			<-publisher.done

			require.True(t, finished, "finished while the pin was held")
			require.False(t, publisher.applied())
		})
	}
}

// startAdvanceUnderLock runs an epoch-cache advance and takes the ledger lock
// once its nonce is computed.
func startAdvanceUnderLock(t *testing.T) (*LedgerState, <-chan struct{}) {
	t.Helper()

	computed := make(chan struct{})
	ls, advance := newAdvanceFixture(t, func(ls *LedgerState) {
		if ls.txValidationTransitions.Load() != 0 {
			t.Error("the transition begins after the nonce is computed")
		}

		ls.Lock()
		close(computed)
	})
	done := make(chan struct{})

	go func() {
		defer close(done)

		if err := advance(); err != nil {
			t.Errorf("advance: %v", err)
		}
	}()

	testutil.RequireReceive(t, computed, testutil.AsyncWait, "nonce computed")

	return ls, done
}

// startLedgerUnderLock runs Start up to its last steps before it publishes
// the reconstructed state, and takes the ledger lock there.
func startLedgerUnderLock(t *testing.T) (*LedgerState, <-chan struct{}) {
	t.Helper()

	db := newTestDB(t)
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(t, cm.SetLedger(testSecurityParamLedger{securityParam: 2}))
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, testHashBytes("nonce"), nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, 100, nil,
	))

	pparams, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		ProtocolMajor: 7,
	})
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		pparams, 0, 0, eras.ShelleyEraDesc.Id, nil,
	))

	genesis := newTestShelleyGenesisCfg(t)
	genesis.ByronGenesisHash = strings.Repeat("42", 32)
	genesis.ShelleyGenesis().InitialFunds = map[string]uint64{
		"60" + strings.Repeat("01", 28): 1_000_000,
	}
	ls, err := NewLedgerState(LedgerStateConfig{
		Database:          db,
		UtxoSet:           OpenLiveSetForTest(t, db),
		ChainManager:      cm,
		CardanoNodeConfig: genesis,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ls.Close()) })

	// Start queues the startup reward precompute after its last earlier
	// publication, so holding that queue's mutex stops it there. The
	// occupied worker slot keeps the precompute itself from running.
	ls.rewardPrecomputeMu.Lock()
	ls.rewardPrecomputeRunning = true

	done := make(chan struct{})
	id := make(chan []byte, 1)

	go func() {
		defer close(done)

		id <- goroutineID()

		if err := ls.Start(t.Context()); err != nil {
			t.Errorf("start: %v", err)
		}
	}()

	requireParked(t, <-id, "sync.Mutex.Lock", "queueStartupRewardPrecompute")
	ls.Lock()
	ls.rewardPrecomputeMu.Unlock()

	return ls, done
}

// TestAdvanceEpochCacheDrainsPinFirst: while a header pin is held, an advance
// waits for it with the ledger lock and rollbackMutex free.
func TestAdvanceEpochCacheDrainsPinFirst(t *testing.T) {
	t.Parallel()

	var release func()

	pinned := make(chan struct{})
	ls, advance := newAdvanceFixture(t, func(ls *LedgerState) {
		release, _ = ls.PinHeaderCryptoVerificationGeneration(
			ls.CurrentHeaderCryptoVerificationGeneration(),
		)
		close(pinned)
	})
	done := make(chan error, 1)

	go func() { done <- advance() }()

	testutil.RequireReceive(t, pinned, testutil.AsyncWait, "nonce computed")
	require.NotNil(t, release, "header pinned")
	requirePinWriterQueued(t, ls)

	ledgerFree := tryLocker(ls)
	rollbackFree := tryLocker(&ls.rollbackMutex)

	release()
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "advance returns",
	))
	require.True(t, ledgerFree, "ledger lock free while the pin drains")
	require.True(t, rollbackFree, "rollbackMutex free while the pin drains")
	require.Len(t, ls.loadConsensusSnapshot().epochCache, 2)
	require.Zero(t, ls.txValidationTransitions.Load())
}

// TestAdvanceEpochCacheEarlyReturnFinishesTransition: an advance that gives up
// after its nonce is computed leaves no transition open and no lock held.
func TestAdvanceEpochCacheEarlyReturnFinishesTransition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// interfere runs once the nonce is computed.
		interfere func(*LedgerState)
		// restore undoes what interfere holds, after the advance returned.
		restore func(*LedgerState)
		wantErr error
		// opensNone reports that the advance gives up before its transition.
		opensNone bool
	}{
		{
			name:      "rollback boundary busy",
			interfere: func(ls *LedgerState) { ls.rollbackMutex.Lock() },
			restore:   func(ls *LedgerState) { ls.rollbackMutex.Unlock() },
			wantErr:   errHeaderVerificationContextChanged,
			opensNone: true,
		},
		{
			name: "rolled back meanwhile",
			interfere: func(ls *LedgerState) {
				ls.Lock()
				defer ls.Unlock()

				ls.lastLocalRollbackSeq++
			},
			wantErr: errHeaderVerificationContextChanged,
		},
		{
			name: "cache already advanced",
			interfere: func(ls *LedgerState) {
				ls.Lock()
				defer ls.Unlock()

				next := ls.epochCache[0]
				next.EpochId++
				ls.epochCache = []models.Epoch{ls.epochCache[0], next}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ls, advance := newAdvanceFixture(t, tt.interfere)
			settled := ls.TxValidationSettledChan()
			err := advance()

			require.ErrorIs(t, err, tt.wantErr)

			if tt.restore != nil {
				tt.restore(ls)
			}

			// The advance has returned, so its finish has already closed it.
			opened := false
			select {
			case <-settled:
				opened = true
			default:
			}

			require.Equal(t, !tt.opensNone, opened, "transition opened")

			require.Zero(t, ls.txValidationTransitions.Load())
			require.True(t, tryLocker(ls))
			require.True(t, tryLocker(&ls.rollbackMutex))
		})
	}
}

// TestAdvanceEpochCacheBusyBoundaryIgnoresPin: an advance that finds
// rollbackMutex held once its nonce is computed returns while a pin is held.
func TestAdvanceEpochCacheBusyBoundaryIgnoresPin(t *testing.T) {
	t.Parallel()

	for _, fork := range []bool{false, true} {
		t.Run(fmt.Sprintf("fork validation %t", fork), func(t *testing.T) {
			t.Parallel()

			var release func()

			held := make(chan struct{})
			ls, _ := newAdvanceFixture(t, func(ls *LedgerState) {
				release, _ = ls.PinHeaderCryptoVerificationGeneration(
					ls.CurrentHeaderCryptoVerificationGeneration(),
				)
				ls.rollbackMutex.Lock()
				close(held)
			})
			ctx := context.WithValue(
				t.Context(), forkCandidateValidationContextKey{}, fork,
			)
			done := make(chan struct{})

			var err error

			go func() {
				defer close(done)

				err = ls.advanceEpochCacheToSlot(ctx, 1005)
			}()

			testutil.RequireReceive(
				t, held, testutil.AsyncWait, "nonce computed",
			)
			require.NotNil(t, release, "header pinned")

			returned := closedWithin(lockWait, done)

			release()
			<-done
			ls.rollbackMutex.Unlock()
			require.True(t, returned, "the advance waited for a pin")
			require.ErrorIs(t, err, errHeaderVerificationContextChanged)
			require.Len(t, ls.loadConsensusSnapshot().epochCache, 1)
			require.Zero(t, ls.txValidationTransitions.Load())
		})
	}
}

// TestAdvanceEpochCacheBoundaryTakenDuringDrain: a rollback that takes the
// boundary while an advance drains the pins makes the advance give up.
func TestAdvanceEpochCacheBoundaryTakenDuringDrain(t *testing.T) {
	t.Parallel()

	var release func()

	pinned := make(chan struct{})
	ls, advance := newAdvanceFixture(t, func(ls *LedgerState) {
		release, _ = ls.PinHeaderCryptoVerificationGeneration(
			ls.CurrentHeaderCryptoVerificationGeneration(),
		)
		close(pinned)
	})
	done := make(chan error, 1)

	go func() { done <- advance() }()

	testutil.RequireReceive(t, pinned, testutil.AsyncWait, "nonce computed")
	require.NotNil(t, release, "header pinned")
	requirePinWriterQueued(t, ls)
	ls.rollbackMutex.Lock()
	release()

	err := testutil.RequireReceive(
		t, done, testutil.AsyncWait, "advance returns",
	)

	ls.rollbackMutex.Unlock()
	require.ErrorIs(t, err, errHeaderVerificationContextChanged)
	require.Len(t, ls.loadConsensusSnapshot().epochCache, 1)
	require.Zero(t, ls.txValidationTransitions.Load())
}

// TestAdvanceEpochCacheForkValidationRefusesPin: under fork validation an
// advance gives up on a held pin and opens no transition. Without a pin it
// advances the cache.
func TestAdvanceEpochCacheForkValidationRefusesPin(t *testing.T) {
	t.Parallel()

	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned %t", pinned), func(t *testing.T) {
			t.Parallel()

			release := func() {}
			computed := make(chan struct{})
			ls, _ := newAdvanceFixture(t, func(ls *LedgerState) {
				if pinned {
					release, _ = ls.PinHeaderCryptoVerificationGeneration(
						ls.CurrentHeaderCryptoVerificationGeneration(),
					)
				}

				close(computed)
			})
			settled := ls.TxValidationSettledChan()
			ctx := context.WithValue(
				t.Context(), forkCandidateValidationContextKey{}, true,
			)
			done := make(chan struct{})

			var err error

			go func() {
				defer close(done)

				err = ls.advanceEpochCacheToSlot(ctx, 1005)
			}()

			testutil.RequireReceive(
				t, computed, testutil.AsyncWait, "nonce computed",
			)
			require.NotNil(t, release, "header pinned")

			returned := closedWithin(lockWait, done)

			release()
			<-done
			require.True(t, returned, "the advance waited for a pin")
			require.Zero(t, ls.txValidationTransitions.Load())

			if !pinned {
				require.NoError(t, err)
				require.Len(t, ls.loadConsensusSnapshot().epochCache, 2)

				return
			}

			require.ErrorIs(t, err, errHeaderVerificationContextUnavailable)
			require.Len(t, ls.loadConsensusSnapshot().epochCache, 1)

			select {
			case <-settled:
				t.Error("a refused advance opened a transition")
			default:
			}
		})
	}
}

// TestForkCandidateValidationRefusesPin: fork candidate validation returns
// while a header pin is held, although a block of the candidate lies past the
// live epoch cache. Without a pin the same check advances the cache.
func TestForkCandidateValidationRefusesPin(t *testing.T) {
	t.Parallel()

	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned %t", pinned), func(t *testing.T) {
			t.Parallel()

			f := newStaleForkFixture(t)
			ls := f.ls
			slot := f.candidate.path[0].Point.Slot

			// The live cache ends before the candidate's block. The stored
			// epoch covers it, so validation ticks no epoch of its own.
			ls.config.VerifyReplayHeaders = true
			ls.Lock()
			epoch := ls.epochCache[0]
			epoch.LengthInSlots = uint(slot - 1)
			ls.currentEpoch = epoch
			ls.epochCache = []models.Epoch{epoch}
			ls.publishSnapshotsLocked()
			ls.Unlock()

			release := func() {}
			computed := make(chan struct{})
			ls.config.Logger = slog.New(&epochForecastComputedHook{
				Handler: slog.NewTextHandler(
					io.Discard,
					&slog.HandlerOptions{Level: slog.LevelDebug},
				),
				onComputed: func() {
					if pinned {
						release, _ = ls.PinHeaderCryptoVerificationGeneration(
							ls.CurrentHeaderCryptoVerificationGeneration(),
						)
					}

					close(computed)
				},
			})
			done := make(chan struct{})

			var err error

			go func() {
				defer close(done)

				err = ls.validateForkCandidate(
					t.Context(), f.candidate.ancestor, f.candidate.localTip,
					[]gledger.Block{f.candidate.blocks[0].Block},
					f.candidate.path,
				)
			}()

			testutil.RequireReceive(
				t, computed, testutil.AsyncWait, "nonce computed",
			)
			require.NotNil(t, release, "header pinned")

			returned := closedWithin(lockWait, done)

			release()
			<-done
			require.True(t, returned, "validation waited for a pin")
			require.Zero(t, ls.txValidationTransitions.Load())

			// The synthetic header carries no valid proof, so the control
			// fails after the advance, and not with a transient error.
			require.Equal(t, pinned, IsHeaderVerificationContextTransient(err))

			wantEpochs := 2
			if pinned {
				wantEpochs = 1
			}

			require.Len(t, ls.loadConsensusSnapshot().epochCache, wantEpochs)
		})
	}
}

// newAdvanceFixture returns a ledger and an advance of its epoch cache to the
// next epoch. onComputed runs on the advancing goroutine once the nonce is
// computed.
func newAdvanceFixture(
	t *testing.T,
	onComputed func(*LedgerState),
) (*LedgerState, func() error) {
	t.Helper()

	f := newBlockfetchRollbackFixture(t)
	forgedPublisher(t, f)

	// An epoch with a nonce takes the computed path, which logs.
	epoch := f.ls.epochCache[0]
	epoch.Nonce = testHashBytes("source-epoch")
	f.ls.Lock()
	f.ls.currentEpoch = epoch
	f.ls.epochCache = []models.Epoch{epoch}
	f.ls.publishSnapshotsLocked()
	f.ls.Unlock()

	f.ls.config.Logger = slog.New(&epochForecastComputedHook{
		Handler: slog.NewTextHandler(
			io.Discard,
			&slog.HandlerOptions{Level: slog.LevelDebug},
		),
		onComputed: func() { onComputed(f.ls) },
	})

	return f.ls, func() error {
		return f.ls.advanceEpochCacheToSlot(context.Background(), 1005)
	}
}

// tryLocker reports whether l can be locked exclusively now.
func tryLocker(l interface {
	TryLock() bool
	Unlock()
},
) bool {
	if !l.TryLock() {
		return false
	}

	l.Unlock()

	return true
}

func conditionWithin(d time.Duration, ok func() bool) bool {
	deadline := time.NewTimer(d)
	defer deadline.Stop()

	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()

	for !ok() {
		select {
		case <-poll.C:
		case <-deadline.C:
			return false
		}
	}

	return true
}

func closedWithin(d time.Duration, chans ...chan struct{}) bool {
	deadline := time.NewTimer(d)
	defer deadline.Stop()

	for _, ch := range chans {
		select {
		case <-ch:
		case <-deadline.C:
			return false
		}
	}

	return true
}

// requirePinWriterQueued waits until a writer waits for a held pin. The caller
// knows a reader has it, so a refused reader means a queued writer.
func requirePinWriterQueued(t *testing.T, ls *LedgerState) {
	t.Helper()
	require.Eventually(t, func() bool {
		if ls.txValidationCommitMutex.TryRLock() {
			ls.txValidationCommitMutex.RUnlock()

			return false
		}

		return true
	}, testutil.AsyncWait, time.Millisecond, "no writer waits for the pin")
}

// queuePinReader queues a read hold on the generation pin behind a waiting
// writer. The returned channel is closed once the hold is taken.
func queuePinReader(t *testing.T, ls *LedgerState) <-chan struct{} {
	t.Helper()

	taken := make(chan struct{})
	id := make(chan []byte, 1)

	go func() {
		id <- goroutineID()

		ls.txValidationCommitMutex.RLock()
		close(taken)
	}()

	requireParked(t, <-id, "sync.RWMutex.RLock", "queuePinReader")

	return taken
}

// passPinWriters lets each writer that waits for the pin through, until the
// ledger lock is free. It takes a read hold behind the writer and then drops
// the one in front, so the pin holder's own release stays matched.
func passPinWriters(t *testing.T, ls *LedgerState) {
	t.Helper()
	require.True(t, conditionWithin(testutil.AsyncWait, func() bool {
		if tryLocker(ls) {
			return true
		}

		if ls.txValidationCommitMutex.TryRLock() {
			ls.txValidationCommitMutex.RUnlock()

			return false
		}

		retaken := queuePinReader(t, ls)
		ls.txValidationCommitMutex.RUnlock()
		<-retaken

		return false
	}), "the ring did not break")
}

// goroutineID returns the "goroutine N " prefix of the caller's stack.
func goroutineID() []byte {
	buf := make([]byte, 64)
	buf = buf[:runtime.Stack(buf, false)]

	return buf[:bytes.IndexByte(buf, '[')]
}

// requireParked waits until goroutine id is parked for reason inside fn. No
// lock tells that a goroutine has queued for it, so the stack has to.
func requireParked(t *testing.T, id []byte, reason, fn string) {
	t.Helper()

	buf := make([]byte, 1<<24)

	require.Eventually(t, func() bool {
		stacks := buf[:runtime.Stack(buf, true)]
		for stack := range bytes.SplitSeq(stacks, []byte("\n\n")) {
			if bytes.HasPrefix(stack, append(bytes.Clone(id), "["+reason...)) {
				return bytes.Contains(stack, []byte(fn))
			}
		}

		return false
	}, testutil.AsyncWait, 5*time.Millisecond, "not parked in %s", fn)
}
