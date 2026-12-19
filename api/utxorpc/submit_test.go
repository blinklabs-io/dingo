// Copyright 2025 Blink Labs Software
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

package utxorpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	submit "github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
)

func TestWaitForTxConfirmedTransaction(t *testing.T) {
	t.Parallel()

	tx := &txPatternTestTx{}
	testCases := []struct {
		name      string
		eventData any
		wantTx    gledger.Transaction
		wantOk    bool
	}{
		{
			name:      "raw blockfetch event",
			eventData: ledger.BlockfetchEvent{},
		},
		{
			name: "rollback event",
			eventData: ledger.TransactionEvent{
				Transaction: tx,
				Rollback:    true,
			},
		},
		{
			name: "committed apply event",
			eventData: ledger.TransactionEvent{
				Transaction: tx,
			},
			wantTx: tx,
			wantOk: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			gotTx, gotOk := waitForTxConfirmedTransaction(testCase.eventData)
			require.Equal(t, testCase.wantOk, gotOk)
			if testCase.wantOk {
				require.Same(t, testCase.wantTx, gotTx)
			} else {
				require.Nil(t, gotTx)
			}
		})
	}
}

type controlledWaitForTxEventBus struct {
	mu                        sync.Mutex
	cond                      *sync.Cond
	handler                   event.EventHandlerFunc
	subID                     event.EventSubscriberId
	inFlight                  int
	subscribed                chan struct{}
	unsubscribeAndWaitEntered chan struct{}
	unsubscribeAndWaitCalled  chan struct{}
	subscribeOnce             sync.Once
	unsubscribeEnteredOnce    sync.Once
	unsubscribeOnce           sync.Once
}

func newControlledWaitForTxEventBus() *controlledWaitForTxEventBus {
	eb := &controlledWaitForTxEventBus{
		subID:                     1,
		subscribed:                make(chan struct{}),
		unsubscribeAndWaitEntered: make(chan struct{}),
		unsubscribeAndWaitCalled:  make(chan struct{}),
	}
	eb.cond = sync.NewCond(&eb.mu)
	return eb
}

func (e *controlledWaitForTxEventBus) SubscribeFunc(
	_ event.EventType,
	handler event.EventHandlerFunc,
) event.EventSubscriberId {
	e.mu.Lock()
	if e.subID != 0 {
		e.handler = handler
	}
	subID := e.subID
	e.mu.Unlock()
	e.subscribeOnce.Do(func() { close(e.subscribed) })
	return subID
}

func (e *controlledWaitForTxEventBus) Unsubscribe(
	_ event.EventType,
	_ event.EventSubscriberId,
) {
	e.mu.Lock()
	e.handler = nil
	e.mu.Unlock()
}

func (e *controlledWaitForTxEventBus) UnsubscribeAndWait(
	_ event.EventType,
	_ event.EventSubscriberId,
) {
	e.mu.Lock()
	e.handler = nil
	e.unsubscribeEnteredOnce.Do(func() {
		close(e.unsubscribeAndWaitEntered)
	})
	for e.inFlight > 0 {
		e.cond.Wait()
	}
	e.mu.Unlock()
	e.unsubscribeOnce.Do(func() { close(e.unsubscribeAndWaitCalled) })
}

func (e *controlledWaitForTxEventBus) Deliver(evt event.Event) {
	e.mu.Lock()
	handler := e.handler
	if handler == nil {
		e.mu.Unlock()
		return
	}
	e.inFlight++
	e.mu.Unlock()

	handler(evt)

	e.mu.Lock()
	e.inFlight--
	e.cond.Broadcast()
	e.mu.Unlock()
}

type waitForTxLedgerStub struct {
	UtxorpcLedgerState
	transactionByHash func([]byte) (*models.Transaction, error)
}

// ExistingTransactionHashes observes ctx between hashes, as the database's
// context-bound read transaction does between queries.
func (s *waitForTxLedgerStub) ExistingTransactionHashes(
	ctx context.Context,
	hashes [][]byte,
) ([][]byte, error) {
	var found [][]byte
	for _, hash := range hashes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		record, err := s.transactionByHash(hash)
		if err != nil {
			return nil, err
		}
		if record != nil {
			found = append(found, hash)
		}
	}
	return found, nil
}

type blockingWaitForTxLedgerStub struct {
	UtxorpcLedgerState
	lookupStarted  chan waitForTxLookupStart
	lookupReturned chan struct{}
}

type waitForTxLookupStart struct {
	deadline    time.Time
	hasDeadline bool
}

func (s *blockingWaitForTxLedgerStub) ExistingTransactionHashes(
	ctx context.Context,
	_ [][]byte,
) ([][]byte, error) {
	deadline, hasDeadline := ctx.Deadline()
	s.lookupStarted <- waitForTxLookupStart{
		deadline:    deadline,
		hasDeadline: hasDeadline,
	}
	<-ctx.Done()
	close(s.lookupReturned)
	return nil, ctx.Err()
}

func TestWaitForTxAlreadyCommittedPreservesFirstRequestOrder(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	var txHashA common.Blake2b256
	txHashA[0] = 0xa1
	var txHashB common.Blake2b256
	txHashB[0] = 0xb2
	var lookupOrder [][]byte
	ledgerState := &waitForTxLedgerStub{
		transactionByHash: func(hash []byte) (*models.Transaction, error) {
			lookupOrder = append(lookupOrder, append([]byte(nil), hash...))
			return &models.Transaction{}, nil
		},
	}
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			LedgerState:   ledgerState,
			QueryDatabase: stubQueryDB(ledgerState),
			ServerTimeout: time.Second,
		}),
	}

	var responses []*submit.WaitForTxResponse
	err := server.waitForTx(
		context.Background(),
		[][]byte{txHashB.Bytes(), txHashA.Bytes(), txHashB.Bytes()},
		func(response *submit.WaitForTxResponse) error {
			responses = append(responses, response)
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, [][]byte{txHashB.Bytes(), txHashA.Bytes()}, lookupOrder)
	require.Len(t, responses, 2)
	require.Equal(t, txHashB.Bytes(), responses[0].GetRef())
	require.Equal(t, txHashA.Bytes(), responses[1].GetRef())
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx synchronous unsubscribe",
	)
}

func TestWaitForTxCommitDuringLookupIsConfirmedOnce(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name         string
		lookupResult *models.Transaction
	}{
		{
			name: "lookup snapshot misses concurrent commit",
		},
		{
			name:         "event and lookup both observe commit",
			lookupResult: &models.Transaction{},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			eb := newControlledWaitForTxEventBus()
			var txHash common.Blake2b256
			txHash[0] = 0xa7
			tx := &txPatternTestTx{hash: txHash}
			lookupCount := 0
			ledgerState := &waitForTxLedgerStub{
				transactionByHash: func(
					hash []byte,
				) (*models.Transaction, error) {
					lookupCount++
					require.Equal(t, txHash.Bytes(), hash)
					select {
					case <-eb.subscribed:
					default:
						t.Fatal("durable lookup ran before event subscription")
					}
					eb.Deliver(event.NewEvent(
						ledger.TransactionEventType,
						ledger.TransactionEvent{Transaction: tx},
					))
					return testCase.lookupResult, nil
				},
			}
			server := &submitServiceServer{
				utxorpc: NewUtxorpc(UtxorpcConfig{
					EventBus:      eb,
					LedgerState:   ledgerState,
					QueryDatabase: stubQueryDB(ledgerState),
					ServerTimeout: 100 * time.Millisecond,
				}),
			}

			var responses []*submit.WaitForTxResponse
			err := server.waitForTx(
				context.Background(),
				[][]byte{txHash.Bytes(), txHash.Bytes()},
				func(response *submit.WaitForTxResponse) error {
					responses = append(responses, response)
					return nil
				},
			)
			require.NoError(t, err)
			require.Equal(t, 1, lookupCount)
			require.Len(t, responses, 1)
			require.Equal(
				t,
				submit.Stage_STAGE_CONFIRMED,
				responses[0].GetStage(),
			)
			require.Equal(t, txHash.Bytes(), responses[0].GetRef())
			testutil.RequireReceive(
				t,
				eb.unsubscribeAndWaitCalled,
				time.Second,
				"WaitForTx synchronous unsubscribe",
			)
		})
	}
}

func TestWaitForTxCommittedLookupError(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	lookupErr := errors.New("lookup failed")
	ledgerState := &waitForTxLedgerStub{
		transactionByHash: func([]byte) (*models.Transaction, error) {
			return nil, lookupErr
		},
	}
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			LedgerState:   ledgerState,
			QueryDatabase: stubQueryDB(ledgerState),
			ServerTimeout: time.Second,
		}),
	}
	ref := bytes.Repeat([]byte{0xc3}, 32)

	err := server.waitForTx(
		context.Background(),
		[][]byte{ref},
		func(*submit.WaitForTxResponse) error {
			t.Fatal("a failed durable lookup must not confirm the transaction")
			return nil
		},
	)
	require.ErrorIs(t, err, lookupErr)
	require.ErrorContains(t, err, "lookup committed transactions")
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx synchronous unsubscribe after lookup error",
	)
}

func TestWaitForTxWithoutLedgerStateUsesCommittedEvents(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			ServerTimeout: time.Second,
		}),
	}
	var txHash common.Blake2b256
	txHash[0] = 0xd4
	tx := &txPatternTestTx{hash: txHash}
	responseCh := make(chan *submit.WaitForTxResponse, 1)
	resultCh := make(chan error, 1)
	go func() {
		resultCh <- server.waitForTx(
			context.Background(),
			[][]byte{txHash.Bytes()},
			func(response *submit.WaitForTxResponse) error {
				responseCh <- response
				return nil
			},
		)
	}()
	testutil.RequireReceive(
		t,
		eb.subscribed,
		time.Second,
		"WaitForTx subscription",
	)

	eb.Deliver(event.NewEvent(
		ledger.TransactionEventType,
		ledger.TransactionEvent{Transaction: tx},
	))
	response := testutil.RequireReceive(
		t,
		responseCh,
		time.Second,
		"event-only confirmation",
	)
	require.Equal(t, submit.Stage_STAGE_CONFIRMED, response.GetStage())
	require.Equal(t, txHash.Bytes(), response.GetRef())
	require.NoError(
		t,
		testutil.RequireReceive(t, resultCh, time.Second, "WaitForTx result"),
	)
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx synchronous unsubscribe",
	)
}

func TestWaitForTxBlockedSendDoesNotStallEventDelivery(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			ServerTimeout: time.Hour,
		}),
	}
	var txHashA common.Blake2b256
	txHashA[0] = 0xa1
	var txHashB common.Blake2b256
	txHashB[0] = 0xb2
	txA := &txPatternTestTx{hash: txHashA}
	txB := &txPatternTestTx{hash: txHashB}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sendStarted := make(chan struct{})
	var sendOnce sync.Once
	resultCh := make(chan error, 1)
	go func() {
		resultCh <- server.waitForTx(
			ctx,
			[][]byte{txHashA.Bytes(), txHashB.Bytes()},
			func(*submit.WaitForTxResponse) error {
				sendOnce.Do(func() { close(sendStarted) })
				<-ctx.Done()
				return ctx.Err()
			},
		)
	}()
	testutil.RequireReceive(
		t,
		eb.subscribed,
		time.Second,
		"WaitForTx subscription",
	)

	delivered := make(chan struct{})
	go func() {
		eb.Deliver(event.NewEvent(
			ledger.TransactionEventType,
			ledger.TransactionEvent{Transaction: txA},
		))
		close(delivered)
	}()
	testutil.RequireReceive(t, sendStarted, time.Second, "blocked stream send")
	testutil.RequireReceive(
		t,
		delivered,
		time.Second,
		"EventBus callback return while stream send is blocked",
	)
	secondDelivered := make(chan struct{})
	go func() {
		eb.Deliver(event.NewEvent(
			ledger.TransactionEventType,
			ledger.TransactionEvent{Transaction: txB},
		))
		close(secondDelivered)
	}()
	testutil.RequireReceive(
		t,
		secondDelivered,
		time.Second,
		"second EventBus callback while stream send is blocked",
	)
	duplicateDelivered := make(chan struct{})
	go func() {
		eb.Deliver(event.NewEvent(
			ledger.TransactionEventType,
			ledger.TransactionEvent{Transaction: txB},
		))
		close(duplicateDelivered)
	}()
	testutil.RequireReceive(
		t,
		duplicateDelivered,
		time.Second,
		"duplicate EventBus callback while stream send is blocked",
	)

	cancel()
	require.ErrorIs(
		t,
		testutil.RequireReceive(t, resultCh, time.Second, "WaitForTx result"),
		context.Canceled,
	)
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx synchronous unsubscribe",
	)
}

func TestWaitForTxTimeoutUsesSynchronousUnsubscribe(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			ServerTimeout: time.Millisecond,
		}),
	}

	err := server.waitForTx(
		context.Background(),
		[][]byte{bytes.Repeat([]byte{0xb2}, 32)},
		func(*submit.WaitForTxResponse) error {
			t.Fatal("timeout path must not send a response")
			return nil
		},
	)
	require.Equal(t, connect.CodeDeadlineExceeded, connect.CodeOf(err))
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx timeout synchronous unsubscribe",
	)
}

func TestWaitForTxTimeoutCancelsCommittedLookupAndUnsubscribes(
	t *testing.T,
) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	ledgerState := &blockingWaitForTxLedgerStub{
		lookupStarted:  make(chan waitForTxLookupStart, 1),
		lookupReturned: make(chan struct{}),
	}
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			LedgerState:   ledgerState,
			QueryDatabase: stubQueryDB(ledgerState),
			ServerTimeout: 100 * time.Millisecond,
		}),
	}
	resultCh := make(chan error, 1)

	go func() {
		resultCh <- server.waitForTx(
			t.Context(),
			[][]byte{bytes.Repeat([]byte{0xb3}, 32)},
			func(*submit.WaitForTxResponse) error {
				t.Error("timeout path must not send a response")
				return nil
			},
		)
	}()

	lookupStart := testutil.RequireReceive(
		t,
		ledgerState.lookupStarted,
		time.Second,
		"WaitForTx committed lookup start",
	)
	require.True(t, lookupStart.hasDeadline)
	require.False(t, lookupStart.deadline.IsZero())
	err := testutil.RequireReceive(
		t, resultCh, time.Second, "WaitForTx timeout result",
	)
	require.Equal(t, connect.CodeDeadlineExceeded, connect.CodeOf(err))
	testutil.RequireReceive(
		t,
		ledgerState.lookupReturned,
		time.Second,
		"WaitForTx committed lookup cancellation",
	)
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx timeout synchronous unsubscribe",
	)
}

func TestWaitForTxSendErrorUnsubscribesAfterOneSend(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			ServerTimeout: time.Hour,
		}),
	}
	var txHash common.Blake2b256
	txHash[0] = 0xd4
	tx := &txPatternTestTx{hash: txHash}
	sendStarted := make(chan struct{})
	releaseSend := make(chan struct{})
	sendErr := errors.New("send failed")
	var sendCount atomic.Int32
	resultCh := make(chan error, 1)
	go func() {
		resultCh <- server.waitForTx(
			context.Background(),
			[][]byte{txHash.Bytes()},
			func(*submit.WaitForTxResponse) error {
				sendCount.Add(1)
				close(sendStarted)
				<-releaseSend
				return sendErr
			},
		)
	}()
	testutil.RequireReceive(
		t,
		eb.subscribed,
		time.Second,
		"WaitForTx subscription",
	)

	eb.Deliver(event.NewEvent(
		ledger.TransactionEventType,
		ledger.TransactionEvent{Transaction: tx},
	))
	testutil.RequireReceive(t, sendStarted, time.Second, "WaitForTx send")
	eb.Deliver(event.NewEvent(
		ledger.TransactionEventType,
		ledger.TransactionEvent{Transaction: tx},
	))
	close(releaseSend)

	require.ErrorIs(
		t,
		testutil.RequireReceive(
			t,
			resultCh,
			time.Second,
			"WaitForTx send error",
		),
		sendErr,
	)
	require.Equal(t, int32(1), sendCount.Load())
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx send-error synchronous unsubscribe",
	)
}

type blockingHashTx struct {
	*txPatternTestTx
	entered chan struct{}
	release <-chan struct{}
	once    sync.Once
}

func (t *blockingHashTx) Hash() common.Blake2b256 {
	t.once.Do(func() { close(t.entered) })
	<-t.release
	return t.txPatternTestTx.Hash()
}

func TestWaitForTxUnsubscribeWaitsForInFlightCallback(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      eb,
			ServerTimeout: time.Hour,
		}),
	}
	var txHash common.Blake2b256
	txHash[0] = 0xe5
	hashEntered := make(chan struct{})
	releaseHash := make(chan struct{})
	tx := &blockingHashTx{
		txPatternTestTx: &txPatternTestTx{hash: txHash},
		entered:         hashEntered,
		release:         releaseHash,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var sendCalled atomic.Bool
	resultCh := make(chan error, 1)
	go func() {
		resultCh <- server.waitForTx(
			ctx,
			[][]byte{txHash.Bytes()},
			func(*submit.WaitForTxResponse) error {
				sendCalled.Store(true)
				return errors.New("unexpected send")
			},
		)
	}()
	testutil.RequireReceive(
		t,
		eb.subscribed,
		time.Second,
		"WaitForTx subscription",
	)

	delivered := make(chan struct{})
	go func() {
		eb.Deliver(event.NewEvent(
			ledger.TransactionEventType,
			ledger.TransactionEvent{Transaction: tx},
		))
		close(delivered)
	}()
	testutil.RequireReceive(
		t,
		hashEntered,
		time.Second,
		"transaction hash callback",
	)
	cancel()
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitEntered,
		time.Second,
		"WaitForTx entering synchronous unsubscribe",
	)
	select {
	case err := <-resultCh:
		t.Fatalf("WaitForTx returned before callback completed: %v", err)
	default:
	}

	close(releaseHash)
	testutil.RequireReceive(
		t,
		delivered,
		time.Second,
		"in-flight callback completion",
	)
	testutil.RequireReceive(
		t,
		eb.unsubscribeAndWaitCalled,
		time.Second,
		"WaitForTx synchronous unsubscribe completion",
	)
	require.ErrorIs(
		t,
		testutil.RequireReceive(
			t,
			resultCh,
			time.Second,
			"canceled WaitForTx result",
		),
		context.Canceled,
	)
	require.False(t, sendCalled.Load())
}

func TestWaitForTxRejectsFailedSubscription(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	eb.subID = 0
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{EventBus: eb}),
	}

	err := server.waitForTx(
		context.Background(),
		[][]byte{bytes.Repeat([]byte{0xc3}, 32)},
		func(*submit.WaitForTxResponse) error {
			t.Fatal("failed subscription must not send a response")
			return nil
		},
	)
	require.ErrorContains(
		t,
		err,
		"failed to subscribe to committed transaction events",
	)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	select {
	case <-eb.unsubscribeAndWaitCalled:
		t.Fatal("zero subscription ID must not be unsubscribed")
	default:
	}
}

// TxPattern test fixtures: two distinct mainnet-style addresses from gouroboros tests.
const (
	txPatternAddrA = "addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd"
	txPatternAddrB = "addr1qx2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer3n0d3vllmyqwsx5wktcd8cc3sq835lu7drv2xwl2wywfgse35a3x"
)

// txPatternTestTx is a minimal gledger.Transaction for TxPattern tests.
type txPatternTestTx struct {
	common.TransactionBodyBase
	hash     common.Blake2b256
	inputs   []common.TransactionInput
	consumed []common.TransactionInput
	produced []common.Utxo
	outs     []common.TransactionOutput
	collRet  common.TransactionOutput
	mint     *common.MultiAsset[common.MultiAssetTypeMint]
	certs    []common.Certificate
	// refInputs and collateral back ReferenceInputs and Collateral; invalid
	// makes IsValid report a phase-2 failure.
	refInputs  []common.TransactionInput
	collateral []common.TransactionInput
	invalid    bool
}

func (t *txPatternTestTx) ReferenceInputs() []common.TransactionInput { return t.refInputs }

func (t *txPatternTestTx) Collateral() []common.TransactionInput { return t.collateral }

func (t *txPatternTestTx) AssetMint() *common.MultiAsset[common.MultiAssetTypeMint] { return t.mint }

func (t *txPatternTestTx) Certificates() []common.Certificate {
	if t == nil {
		return nil
	}
	return t.certs
}

func (t *txPatternTestTx) ProtocolParameterUpdates() (
	uint64,
	map[common.Blake2b224]common.ProtocolParameterUpdate,
) {
	return 0, nil
}

func (t *txPatternTestTx) Inputs() []common.TransactionInput { return t.inputs }

func (t *txPatternTestTx) Outputs() []common.TransactionOutput { return t.outs }

func (t *txPatternTestTx) CollateralReturn() common.TransactionOutput { return t.collRet }

func (t *txPatternTestTx) Type() int { return 0 }

func (t *txPatternTestTx) Cbor() []byte { return nil }

func (t *txPatternTestTx) Hash() common.Blake2b256 { return t.hash }

func (t *txPatternTestTx) LeiosHash() common.Blake2b256 { return common.Blake2b256{} }

func (t *txPatternTestTx) Metadata() common.TransactionMetadatum { return nil }

func (t *txPatternTestTx) AuxiliaryData() common.AuxiliaryData { return nil }

func (t *txPatternTestTx) IsValid() bool { return !t.invalid }

func (t *txPatternTestTx) Consumed() []common.TransactionInput { return t.consumed }

func (t *txPatternTestTx) Produced() []common.Utxo { return t.produced }

func (t *txPatternTestTx) Witnesses() common.TransactionWitnessSet { return nil }

type txPatternTestInput struct {
	id  common.Blake2b256
	idx uint32
}

func (i *txPatternTestInput) Id() common.Blake2b256 { return i.id }

func (i *txPatternTestInput) Index() uint32 { return i.idx }

func (i *txPatternTestInput) String() string { return i.id.String() }

func (i *txPatternTestInput) Utxorpc() (*cardano.TxInput, error) { return nil, nil }

func (i *txPatternTestInput) ToPlutusData() data.PlutusData { return nil }

type txPatternTestOutput struct {
	addr common.Address
	ma   *common.MultiAsset[common.MultiAssetTypeOutput]
}

func (o *txPatternTestOutput) Address() common.Address { return o.addr }

func (o *txPatternTestOutput) Amount() *big.Int { return big.NewInt(1_000_000) }

func (o *txPatternTestOutput) Assets() *common.MultiAsset[common.MultiAssetTypeOutput] {
	return o.ma
}

func (o *txPatternTestOutput) Datum() *common.Datum { return nil }

func (o *txPatternTestOutput) DatumHash() *common.Blake2b256 { return nil }

func (o *txPatternTestOutput) Cbor() []byte { return nil }

func (o *txPatternTestOutput) Utxorpc() (*cardano.TxOutput, error) { return nil, nil }

func (o *txPatternTestOutput) ScriptRef() common.Script { return nil }

func (o *txPatternTestOutput) ToPlutusData() data.PlutusData { return nil }

func (o *txPatternTestOutput) String() string { return "" }

func txPatternMustAddr(t *testing.T, bech32 string) common.Address {
	t.Helper()
	addr, err := common.NewAddress(bech32)
	require.NoError(t, err)
	return addr
}

func txPatternMustAddrBytes(t *testing.T, bech32 string) []byte {
	t.Helper()
	b, err := txPatternMustAddr(t, bech32).Bytes()
	require.NoError(t, err)
	return b
}

func txPatternMustPaymentPartBytes(t *testing.T, bech32 string) []byte {
	t.Helper()
	addr := txPatternMustAddr(t, bech32)
	return addr.PaymentKeyHash().Bytes()
}

func txPatternMustDelegationPartBytes(t *testing.T, bech32 string) []byte {
	t.Helper()
	addr := txPatternMustAddr(t, bech32)
	return addr.StakeKeyHash().Bytes()
}

func txPatternTestUtxorpc(t *testing.T) *Utxorpc {
	t.Helper()
	eb := event.NewEventBus(nil, nil)
	t.Cleanup(eb.Stop)
	return NewUtxorpc(UtxorpcConfig{
		Logger:   slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus: eb,
	})
}

func (u *Utxorpc) matchesTxPattern(
	tx gledger.Transaction,
	pattern *cardano.TxPattern,
) predOutcome {
	return u.matchesTxPatternWithLookup(
		tx,
		pattern,
		cacheSpentOutputLookup(
			u.newTxInputSource(context.Background(), nil).lookup,
		),
	)
}

func TestTxPatternMatchProduces(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	bytesB := txPatternMustAddrBytes(t, txPatternAddrB)
	payA := txPatternMustPaymentPartBytes(t, txPatternAddrA)
	delA := txPatternMustDelegationPartBytes(t, txPatternAddrA)

	var policy common.Blake2b224
	copy(policy[:], []byte("policy123456789012345678901234"))
	assetName := []byte{0x41, 0x42}
	ma := common.NewMultiAsset(
		map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeOutput{
			policy: {cbor.NewByteString(assetName): big.NewInt(1)},
		},
	)

	u := txPatternTestUtxorpc(t)

	tests := []struct {
		name string
		tx   *txPatternTestTx
		pat  *cardano.TxOutputPattern
		want predOutcome
	}{
		{
			name: "address_match_on_output",
			tx: &txPatternTestTx{
				outs: []common.TransactionOutput{
					&txPatternTestOutput{addr: addrA},
				},
			},
			pat: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{
					ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
				},
			},
			want: predMatch,
		},
		{
			name: "address_no_match",
			tx: &txPatternTestTx{
				outs: []common.TransactionOutput{
					&txPatternTestOutput{addr: addrA},
				},
			},
			pat: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{ExactAddress: bytesB},
			},
			want: predNoMatch,
		},
		{
			name: "asset_match",
			tx: &txPatternTestTx{
				outs: []common.TransactionOutput{
					&txPatternTestOutput{addr: addrA, ma: &ma},
				},
			},
			pat: &cardano.TxOutputPattern{
				Asset: &cardano.AssetPattern{
					PolicyId:  policy[:],
					AssetName: assetName,
				},
			},
			want: predMatch,
		},
		{
			name: "payment_part_match",
			tx: &txPatternTestTx{
				outs: []common.TransactionOutput{
					&txPatternTestOutput{addr: addrA},
				},
			},
			pat: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{PaymentPart: payA},
			},
			want: predMatch,
		},
		{
			name: "delegation_part_match",
			tx: &txPatternTestTx{
				outs: []common.TransactionOutput{
					&txPatternTestOutput{addr: addrA},
				},
			},
			pat: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{DelegationPart: delA},
			},
			want: predMatch,
		},
		{
			name: "empty_outputs",
			tx:   &txPatternTestTx{},
			pat: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{
					ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
				},
			},
			want: predNoMatch,
		},
		{
			name: "collateral_return_not_in_produces",
			tx: &txPatternTestTx{
				outs:    nil,
				collRet: &txPatternTestOutput{addr: addrA},
			},
			pat: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{
					ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
				},
			},
			want: predNoMatch,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := u.txPatternMatchProduces(tt.tx, tt.pat)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestMatchConsumesWithLookup(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	addrB := txPatternMustAddr(t, txPatternAddrB)
	bytesA := txPatternMustAddrBytes(t, txPatternAddrA)
	bytesB := txPatternMustAddrBytes(t, txPatternAddrB)

	u := txPatternTestUtxorpc(t)

	t.Run("address_match", func(t *testing.T) {
		t.Parallel()
		tx := &txPatternTestTx{
			consumed: []common.TransactionInput{
				&txPatternTestInput{id: common.Blake2b256{0x01}, idx: 0},
			},
		}
		pat := &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: bytesA},
		}
		spent := &txPatternTestOutput{addr: addrA}
		got := u.matchConsumesWithLookup(
			tx,
			pat,
			func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
				return spent, nil
			},
		)
		require.Equal(t, predMatch, got)
	})

	t.Run("address_no_match", func(t *testing.T) {
		t.Parallel()
		tx := &txPatternTestTx{
			consumed: []common.TransactionInput{
				&txPatternTestInput{id: common.Blake2b256{0x02}, idx: 0},
			},
		}
		pat := &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: bytesB},
		}
		spent := &txPatternTestOutput{addr: addrA}
		got := u.matchConsumesWithLookup(
			tx,
			pat,
			func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
				return spent, nil
			},
		)
		require.Equal(t, predNoMatch, got)
	})

	t.Run("later_input_matches_after_first_no_match", func(t *testing.T) {
		t.Parallel()
		tx := &txPatternTestTx{
			consumed: []common.TransactionInput{
				&txPatternTestInput{id: common.Blake2b256{0x10}, idx: 0},
				&txPatternTestInput{id: common.Blake2b256{0x11}, idx: 0},
			},
		}
		pat := &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: bytesA},
		}
		var n int
		got := u.matchConsumesWithLookup(
			tx,
			pat,
			func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
				n++
				if n == 1 {
					return &txPatternTestOutput{addr: addrB}, nil
				}
				return &txPatternTestOutput{addr: addrA}, nil
			},
		)
		require.Equal(t, 2, n, "stub should run once per consumed input")
		require.Equal(t, predMatch, got)
	})

	t.Run("no_consumed_inputs", func(t *testing.T) {
		t.Parallel()
		tx := &txPatternTestTx{consumed: nil}
		pat := &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: bytesA},
		}
		got := u.matchConsumesWithLookup(
			tx,
			pat,
			func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
				t.Fatal("lookup must not be called when there are no inputs")
				return nil, nil
			},
		)
		require.Equal(t, predNoMatch, got)
	})
}

func TestMatchesTxPattern_ProducesOnly(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	bytesA := txPatternMustAddrBytes(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	tx := &txPatternTestTx{
		outs: []common.TransactionOutput{&txPatternTestOutput{addr: addrA}},
	}
	p := &cardano.TxPattern{
		Produces: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: bytesA},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

// Without LedgerState, consumed inputs cannot be resolved; consumes is unevaluable.
func TestMatchesTxPattern_ConsumesOnly_LookupFailsWithoutLedger(t *testing.T) {
	t.Parallel()
	bytesA := txPatternMustAddrBytes(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	tx := &txPatternTestTx{
		consumed: []common.TransactionInput{
			&txPatternTestInput{id: common.Blake2b256{0x99}, idx: 0},
		},
	}
	p := &cardano.TxPattern{
		Consumes: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: bytesA},
		},
	}
	require.Equal(t, predUnevaluable, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_TransferDoesNotMint(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	var policy common.Blake2b224
	copy(policy[:], []byte("policy123456789012345678901234"))
	assetName := []byte{0x41, 0x42}
	ma := common.NewMultiAsset(
		map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeOutput{
			policy: {cbor.NewByteString(assetName): big.NewInt(1)},
		},
	)
	tx := &txPatternTestTx{
		outs: []common.TransactionOutput{
			&txPatternTestOutput{addr: addrA, ma: &ma},
		},
	}
	p := &cardano.TxPattern{
		MintsAsset: &cardano.AssetPattern{
			PolicyId:  policy[:],
			AssetName: assetName,
		},
	}
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_MovesAssetOnly(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	var policy common.Blake2b224
	copy(policy[:], []byte("policy123456789012345678901234"))
	assetName := []byte{0x41, 0x42}
	ma := common.NewMultiAsset(
		map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeOutput{
			policy: {cbor.NewByteString(assetName): big.NewInt(1)},
		},
	)
	holder := &txPatternTestOutput{addr: addrA, ma: &ma}
	tx := &txPatternTestTx{
		outs:     []common.TransactionOutput{holder},
		produced: txPatternProduced(common.Blake2b256{}, holder),
	}
	p := &cardano.TxPattern{
		MovesAsset: &cardano.AssetPattern{
			PolicyId:  policy[:],
			AssetName: assetName,
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

// txPatternProduced returns outs as the Utxos Produced reports for them.
func txPatternProduced(
	hash common.Blake2b256,
	outs ...common.TransactionOutput,
) []common.Utxo {
	ret := make([]common.Utxo, 0, len(outs))
	for i, out := range outs {
		ret = append(ret, common.Utxo{
			Id:     &txPatternTestInput{id: hash, idx: uint32(i)},
			Output: out,
		})
	}
	return ret
}

// moves_asset reads only what a transaction spends and creates: the inputs
// and outputs of a valid transaction, the collateral inputs and collateral
// return of a phase-2 invalid one. A reference input is never spent.
// Fixtures set consumed and produced the way gouroboros Consumed and Produced
// derive them from the validity flag.
func TestMatchesTxPattern_MovesAssetSpentAndProducedOnly(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	addrB := txPatternMustAddr(t, txPatternAddrB)
	u := txPatternTestUtxorpc(t)
	policy := common.Blake2b224{0x72}
	ma := common.NewMultiAsset(
		map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeOutput{
			policy: {cbor.NewByteString([]byte("tok")): big.NewInt(1)},
		},
	)
	holder := &txPatternTestOutput{addr: addrA, ma: &ma}
	plain := &txPatternTestOutput{addr: addrB}
	holderIn := &txPatternTestInput{id: common.Blake2b256{0x01}, idx: 0}
	plainIn := &txPatternTestInput{id: common.Blake2b256{0x02}, idx: 0}
	lookup := func(in gledger.TransactionInput) (gledger.TransactionOutput, error) {
		if in.Id() == holderIn.id {
			return holder, nil
		}
		return plain, nil
	}
	hash := common.Blake2b256{0xaa}
	ins := []common.TransactionInput{plainIn}
	for _, tt := range []struct {
		name string
		tx   *txPatternTestTx
		want predOutcome
	}{
		{"valid reference input only", &txPatternTestTx{
			inputs: ins, consumed: ins,
			refInputs: []common.TransactionInput{holderIn},
			outs:      []common.TransactionOutput{plain},
			produced:  txPatternProduced(hash, plain),
		}, predNoMatch},
		{"valid collateral input and return only", &txPatternTestTx{
			inputs: ins, consumed: ins,
			collateral: []common.TransactionInput{holderIn},
			collRet:    holder,
			outs:       []common.TransactionOutput{plain},
			produced:   txPatternProduced(hash, plain),
		}, predNoMatch},
		{"valid spent input", &txPatternTestTx{
			inputs:   []common.TransactionInput{holderIn},
			consumed: []common.TransactionInput{holderIn},
			outs:     []common.TransactionOutput{plain},
			produced: txPatternProduced(hash, plain),
		}, predMatch},
		{"valid output", &txPatternTestTx{
			inputs: ins, consumed: ins,
			outs:     []common.TransactionOutput{holder},
			produced: txPatternProduced(hash, holder),
		}, predMatch},
		{"invalid collateral input", &txPatternTestTx{
			invalid:    true,
			inputs:     ins,
			collateral: []common.TransactionInput{holderIn},
			consumed:   []common.TransactionInput{holderIn},
			outs:       []common.TransactionOutput{plain},
			produced:   nil,
		}, predMatch},
		{"invalid collateral return", &txPatternTestTx{
			invalid:    true,
			inputs:     ins,
			collateral: ins,
			consumed:   ins,
			collRet:    holder,
			outs:       []common.TransactionOutput{plain},
			produced:   txPatternProduced(hash, holder),
		}, predMatch},
		{"invalid regular input and output only", &txPatternTestTx{
			invalid:    true,
			inputs:     []common.TransactionInput{holderIn},
			collateral: ins,
			consumed:   ins,
			outs:       []common.TransactionOutput{holder},
		}, predNoMatch},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, u.matchesTxPatternWithLookup(
				tt.tx,
				&cardano.TxPattern{
					MovesAsset: &cardano.AssetPattern{PolicyId: policy[:]},
				},
				lookup,
			))
		})
	}
}

// has_address reads the regular and collateral inputs but not the reference
// inputs, as cardano-node's txAddresses does, so a transaction that only reads
// a reference script or datum held at an address does not match it.
func TestMatchesTxPattern_HasAddressSkipsReferenceInputs(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	addrB := txPatternMustAddr(t, txPatternAddrB)
	u := txPatternTestUtxorpc(t)
	refIn := &txPatternTestInput{id: common.Blake2b256{0x03}, idx: 0}
	tx := &txPatternTestTx{
		refInputs: []common.TransactionInput{refIn},
		outs: []common.TransactionOutput{
			&txPatternTestOutput{addr: addrB},
		},
	}
	lookup := func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
		return &txPatternTestOutput{addr: addrA}, nil
	}
	pattern := &cardano.TxPattern{
		HasAddress: &cardano.AddressPattern{
			ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
		},
	}
	require.Equal(
		t,
		predNoMatch,
		u.matchesTxPatternWithLookup(tx, pattern, lookup),
	)

	in := &txPatternTestInput{id: common.Blake2b256{0x04}, idx: 0}
	for _, tt := range []struct {
		name string
		tx   *txPatternTestTx
	}{
		{"regular input", &txPatternTestTx{
			refInputs: tx.refInputs,
			inputs:    []common.TransactionInput{in},
			outs:      tx.outs,
		}},
		{"collateral input", &txPatternTestTx{
			refInputs:  tx.refInputs,
			collateral: []common.TransactionInput{in},
			outs:       tx.outs,
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(
				t,
				predMatch,
				u.matchesTxPatternWithLookup(tt.tx, pattern, lookup),
			)
		})
	}
}

func TestMatchesTxPattern_AssetPatternWithoutNameMatchesAnyName(
	t *testing.T,
) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	var policy, otherPolicy common.Blake2b224
	copy(policy[:], []byte("policy123456789012345678901234"))
	copy(otherPolicy[:], []byte("other1234567890123456789012345"))
	ma := common.NewMultiAsset(
		map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeOutput{
			policy: {cbor.NewByteString([]byte{0x41, 0x42}): big.NewInt(1)},
		},
	)
	holder := &txPatternTestOutput{addr: addrA, ma: &ma}
	producing := &txPatternTestTx{
		outs:     []common.TransactionOutput{holder},
		produced: txPatternProduced(common.Blake2b256{}, holder),
	}
	consuming := &txPatternTestTx{
		consumed: []common.TransactionInput{
			&txPatternTestInput{id: common.Blake2b256{0x01}, idx: 0},
		},
	}
	lookup := func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
		return holder, nil
	}
	for _, tt := range []struct {
		name    string
		tx      gledger.Transaction
		pattern func(*cardano.AssetPattern) *cardano.TxPattern
	}{
		{"produces", producing, func(ap *cardano.AssetPattern) *cardano.TxPattern {
			return &cardano.TxPattern{Produces: &cardano.TxOutputPattern{Asset: ap}}
		}},
		{"consumes", consuming, func(ap *cardano.AssetPattern) *cardano.TxPattern {
			return &cardano.TxPattern{Consumes: &cardano.TxOutputPattern{Asset: ap}}
		}},
		{"moves_asset", producing, func(ap *cardano.AssetPattern) *cardano.TxPattern {
			return &cardano.TxPattern{MovesAsset: ap}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, predMatch, u.matchesTxPatternWithLookup(
				tt.tx,
				tt.pattern(&cardano.AssetPattern{PolicyId: policy[:]}),
				lookup,
			))
			require.Equal(t, predNoMatch, u.matchesTxPatternWithLookup(
				tt.tx,
				tt.pattern(&cardano.AssetPattern{PolicyId: otherPolicy[:]}),
				lookup,
			))
			require.Equal(t, predNoMatch, u.matchesTxPatternWithLookup(
				tt.tx,
				tt.pattern(&cardano.AssetPattern{
					PolicyId:  policy[:],
					AssetName: []byte("other"),
				}),
				lookup,
			))
		})
	}
}

func TestMatchesTxPattern_HasAddressPaymentPartOnly(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	tx := &txPatternTestTx{
		outs: []common.TransactionOutput{
			&txPatternTestOutput{addr: addrA},
		},
	}
	p := &cardano.TxPattern{
		HasAddress: &cardano.AddressPattern{
			PaymentPart: txPatternMustPaymentPartBytes(t, txPatternAddrA),
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasAddressDelegationPartOnly(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	tx := &txPatternTestTx{
		outs: []common.TransactionOutput{
			&txPatternTestOutput{addr: addrA},
		},
	}
	p := &cardano.TxPattern{
		HasAddress: &cardano.AddressPattern{
			DelegationPart: txPatternMustDelegationPartBytes(t, txPatternAddrA),
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasAddressANDMismatch(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	tx := &txPatternTestTx{
		outs: []common.TransactionOutput{
			&txPatternTestOutput{addr: addrA},
		},
	}
	p := &cardano.TxPattern{
		HasAddress: &cardano.AddressPattern{
			ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
			// Deliberately mismatched with exact_address to assert AND semantics
			PaymentPart: txPatternMustPaymentPartBytes(t, txPatternAddrB),
		},
	}
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, p))
}

func certPatternHash28(seed byte) []byte {
	return bytes.Repeat([]byte{seed}, 28)
}

func certPatternHash32(seed byte) []byte {
	return bytes.Repeat([]byte{seed}, 32)
}

func TestMatchesTxPattern_HasCertificateStakeRegistration(t *testing.T) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(9)
	var ch common.CredentialHash
	copy(ch[:], h)
	cred := common.Credential{
		CredType:   common.CredentialTypeAddrKeyHash,
		Credential: ch,
	}
	regCert := &common.StakeRegistrationCertificate{
		CertType:        uint(common.CertificateTypeStakeRegistration),
		StakeCredential: cred,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{regCert}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_StakeRegistration{
				StakeRegistration: &cardano.StakeCredential{
					StakeCredential: &cardano.StakeCredential_AddrKeyHash{
						AddrKeyHash: h,
					},
				},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateStakeRegistrationMismatch(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(1)
	var ch common.CredentialHash
	copy(ch[:], h)
	cred := common.Credential{
		CredType:   common.CredentialTypeAddrKeyHash,
		Credential: ch,
	}
	regCert := &common.StakeRegistrationCertificate{
		CertType:        uint(common.CertificateTypeStakeRegistration),
		StakeCredential: cred,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{regCert}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_StakeRegistration{
				StakeRegistration: &cardano.StakeCredential{
					StakeCredential: &cardano.StakeCredential_AddrKeyHash{
						AddrKeyHash: certPatternHash28(2),
					},
				},
			},
		},
	}
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, p))
}

func testCertPoolRegistration(
	t *testing.T,
) *common.PoolRegistrationCertificate {
	t.Helper()
	var op common.PoolKeyHash
	copy(op[:], certPatternHash28(0x20))
	var vrf common.VrfKeyHash
	copy(vrf[:], certPatternHash32(0x21))
	cert := &common.PoolRegistrationCertificate{
		CertType:   uint(common.CertificateTypePoolRegistration),
		Operator:   op,
		VrfKeyHash: vrf,
		Pledge:     0,
		Cost:       0,
		Margin:     cbor.Rat{Rat: big.NewRat(0, 1)},
		PoolMetadata: &common.PoolMetadata{
			Url:  "",
			Hash: common.PoolMetadataHash{},
		},
	}
	require.NoError(t, cert.SetRewardAccountCredential(
		common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: common.CredentialHash(certPatternHash28(0x22)),
		},
		common.AddressNetworkTestnet,
	))
	return cert
}

func TestMatchesTxPattern_HasCertificateEmptyStakeDelegationTypeOnly(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	stake := certPatternHash28(3)
	var stakeCH common.CredentialHash
	copy(stakeCH[:], stake)
	var poolKH common.PoolKeyHash
	copy(poolKH[:], certPatternHash28(4))
	deleg := &common.StakeDelegationCertificate{
		CertType: uint(common.CertificateTypeStakeDelegation),
		StakeCredential: &common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: stakeCH,
		},
		PoolKeyHash: poolKH,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{deleg}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_StakeDelegation{
				StakeDelegation: &cardano.StakeDelegationPattern{},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateEmptyStakeDelegationWrongCertType(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(3)
	var ch common.CredentialHash
	copy(ch[:], h)
	regCert := &common.StakeRegistrationCertificate{
		CertType: uint(common.CertificateTypeStakeRegistration),
		StakeCredential: common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: ch,
		},
	}
	tx := &txPatternTestTx{certs: []common.Certificate{regCert}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_StakeDelegation{
				StakeDelegation: &cardano.StakeDelegationPattern{},
			},
		},
	}
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateEmptyStakeRegistrationTypeOnly(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(9)
	var ch common.CredentialHash
	copy(ch[:], h)
	regCert := &common.StakeRegistrationCertificate{
		CertType: uint(common.CertificateTypeStakeRegistration),
		StakeCredential: common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: ch,
		},
	}
	tx := &txPatternTestTx{certs: []common.Certificate{regCert}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_StakeRegistration{
				StakeRegistration: &cardano.StakeCredential{},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateEmptyPoolRetirementTypeOnly(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	var poolKH common.PoolKeyHash
	copy(poolKH[:], certPatternHash28(5))
	retire := &common.PoolRetirementCertificate{
		CertType:    uint(common.CertificateTypePoolRetirement),
		PoolKeyHash: poolKH,
		Epoch:       42,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{retire}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_PoolRetirement{
				PoolRetirement: &cardano.PoolRetirementPattern{},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificatePoolRetirementEpochOnlyNoPoolKey(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	var poolKH common.PoolKeyHash
	copy(poolKH[:], certPatternHash28(5))
	retire := &common.PoolRetirementCertificate{
		CertType:    uint(common.CertificateTypePoolRetirement),
		PoolKeyHash: poolKH,
		Epoch:       300,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{retire}}
	match := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_PoolRetirement{
				PoolRetirement: &cardano.PoolRetirementPattern{
					Epoch: 300,
				},
			},
		},
	}
	noMatch := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_PoolRetirement{
				PoolRetirement: &cardano.PoolRetirementPattern{
					Epoch: 301,
				},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, match))
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, noMatch))
}

func TestMatchesTxPattern_HasCertificateEmptyPoolRegistrationTypeOnly(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	poolCert := testCertPoolRegistration(t)
	tx := &txPatternTestTx{certs: []common.Certificate{poolCert}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_PoolRegistration{
				PoolRegistration: &cardano.PoolRegistrationPattern{},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateStakeDelegationPoolOnly(t *testing.T) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	stake := certPatternHash28(3)
	var stakeCH common.CredentialHash
	copy(stakeCH[:], stake)
	var poolKH common.PoolKeyHash
	copy(poolKH[:], certPatternHash28(4))
	deleg := &common.StakeDelegationCertificate{
		CertType: uint(common.CertificateTypeStakeDelegation),
		StakeCredential: &common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: stakeCH,
		},
		PoolKeyHash: poolKH,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{deleg}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_StakeDelegation{
				StakeDelegation: &cardano.StakeDelegationPattern{
					PoolKeyhash: certPatternHash28(4),
				},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificatePoolRetirementEpochWildcard(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	var poolKH common.PoolKeyHash
	copy(poolKH[:], certPatternHash28(5))
	retire := &common.PoolRetirementCertificate{
		CertType:    uint(common.CertificateTypePoolRetirement),
		PoolKeyHash: poolKH,
		Epoch:       200,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{retire}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_PoolRetirement{
				PoolRetirement: &cardano.PoolRetirementPattern{
					PoolKeyhash: certPatternHash28(5),
					Epoch:       0,
				},
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateAnyStakeCredential(t *testing.T) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(6)
	var ch common.CredentialHash
	copy(ch[:], h)
	cred := common.Credential{
		CredType:   common.CredentialTypeAddrKeyHash,
		Credential: ch,
	}
	regCert := &common.StakeRegistrationCertificate{
		CertType:        uint(common.CertificateTypeStakeRegistration),
		StakeCredential: cred,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{regCert}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_AnyStakeCredential{
				AnyStakeCredential: h,
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

// A pool registration carries no stake credential, as in the cardano-node and
// Dolos matchers: neither its reward account nor its owners match
// any_stake_credential. Its operator still matches by pool key hash.
func TestMatchesTxPattern_HasCertificateAnyStakeCredentialSkipsPoolRegistration(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	cert := testCertPoolRegistration(t)
	cert.PoolOwners = []common.AddrKeyHash{
		common.AddrKeyHash(certPatternHash28(0x24)),
	}
	tx := &txPatternTestTx{certs: []common.Certificate{cert}}
	certPattern := func(cp *cardano.CertificatePattern) *cardano.TxPattern {
		return &cardano.TxPattern{HasCertificate: cp}
	}
	anyStake := func(h []byte) *cardano.TxPattern {
		return certPattern(&cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_AnyStakeCredential{
				AnyStakeCredential: h,
			},
		})
	}
	for name, h := range map[string][]byte{
		"reward account": certPatternHash28(0x22),
		"owner":          certPatternHash28(0x24),
		"operator":       certPatternHash28(0x20),
	} {
		require.Equal(
			t, predNoMatch, u.matchesTxPattern(tx, anyStake(h)), name,
		)
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, certPattern(
		&cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_AnyPoolKeyhash{
				AnyPoolKeyhash: certPatternHash28(0x20),
			},
		},
	)), "operator by any_pool_keyhash")
	require.Equal(t, predMatch, u.matchesTxPattern(tx, certPattern(
		&cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_PoolRegistration{
				PoolRegistration: &cardano.PoolRegistrationPattern{
					Operator: certPatternHash28(0x20),
				},
			},
		},
	)), "operator by pool_registration")
}

func TestMatchesTxPattern_HasCertificateAnyStakeCredential_IgnoresGenesisDelegation(
	t *testing.T,
) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(0xAA)
	genesis := &common.GenesisKeyDelegationCertificate{
		CertType:            uint(common.CertificateTypeGenesisKeyDelegation),
		GenesisHash:         certPatternHash28(0xAB),
		GenesisDelegateHash: h,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{genesis}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_AnyStakeCredential{
				AnyStakeCredential: h,
			},
		},
	}
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateAnyDrep(t *testing.T) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(8)
	var ch common.CredentialHash
	copy(ch[:], h)
	cred := common.Credential{
		CredType:   common.CredentialTypeAddrKeyHash,
		Credential: ch,
	}
	regDrep := &common.RegistrationDrepCertificate{
		CertType:       uint(common.CertificateTypeRegistrationDrep),
		DrepCredential: cred,
		Amount:         1,
	}
	tx := &txPatternTestTx{certs: []common.Certificate{regDrep}}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_AnyDrep{
				AnyDrep: h,
			},
		},
	}
	require.Equal(t, predMatch, u.matchesTxPattern(tx, p))
}

func TestMatchesTxPattern_HasCertificateNoCerts(t *testing.T) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	tx := &txPatternTestTx{}
	p := &cardano.TxPattern{
		HasCertificate: &cardano.CertificatePattern{
			CertificateType: &cardano.CertificatePattern_AnyStakeCredential{
				AnyStakeCredential: certPatternHash28(7),
			},
		},
	}
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, p))
}

// An empty pattern, or an empty field of one, does not constrain the
// transaction, as in the cardano-node and Dolos matchers.
func TestMatchesTxPattern_EmptyPatternsMatch(t *testing.T) {
	t.Parallel()
	u := txPatternTestUtxorpc(t)
	h := certPatternHash28(7)
	var ch common.CredentialHash
	copy(ch[:], h)
	regCert := &common.StakeRegistrationCertificate{
		CertType: uint(common.CertificateTypeStakeRegistration),
		StakeCredential: common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: ch,
		},
	}
	withOutput := &txPatternTestTx{
		outs: []common.TransactionOutput{
			&txPatternTestOutput{addr: txPatternMustAddr(t, txPatternAddrA)},
		},
	}
	withCert := &txPatternTestTx{
		outs:  withOutput.outs,
		certs: []common.Certificate{regCert},
	}
	for name, tc := range map[string]struct {
		tx   *txPatternTestTx
		p    *cardano.TxPattern
		want predOutcome
	}{
		"empty pattern": {
			tx:   withOutput,
			p:    &cardano.TxPattern{},
			want: predMatch,
		},
		"has_address {}": {
			tx:   withOutput,
			p:    &cardano.TxPattern{HasAddress: &cardano.AddressPattern{}},
			want: predMatch,
		},
		"produces {}": {
			tx:   withOutput,
			p:    &cardano.TxPattern{Produces: &cardano.TxOutputPattern{}},
			want: predMatch,
		},
		"produces {address {}}": {
			tx: withOutput,
			p: &cardano.TxPattern{Produces: &cardano.TxOutputPattern{
				Address: &cardano.AddressPattern{},
			}},
			want: predMatch,
		},
		"has_certificate {} with a certificate": {
			tx: withCert,
			p: &cardano.TxPattern{
				HasCertificate: &cardano.CertificatePattern{},
			},
			want: predMatch,
		},
		"has_certificate {} without a certificate": {
			tx: withOutput,
			p: &cardano.TxPattern{
				HasCertificate: &cardano.CertificatePattern{},
			},
			want: predNoMatch,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, u.matchesTxPattern(tc.tx, tc.p))
		})
	}
}

func TestMatchesTxPattern_SignedMint(t *testing.T) {
	t.Parallel()

	policy := common.Blake2b224{1}
	name := []byte("asset")
	for _, tc := range []struct {
		name    string
		amount  *big.Int
		pattern *cardano.AssetPattern
		want    predOutcome
	}{
		{"mint", big.NewInt(1), &cardano.AssetPattern{PolicyId: policy[:], AssetName: name}, predMatch},
		{"burn", big.NewInt(-1), &cardano.AssetPattern{PolicyId: policy[:], AssetName: name}, predMatch},
		{"large_mint", new(big.Int).Lsh(big.NewInt(1), 80), &cardano.AssetPattern{PolicyId: policy[:], AssetName: name}, predMatch},
		{"large_burn", new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 80)), &cardano.AssetPattern{PolicyId: policy[:], AssetName: name}, predMatch},
		{"policy_only_mint", big.NewInt(1), &cardano.AssetPattern{PolicyId: policy[:]}, predMatch},
		{"policy_only_burn", big.NewInt(-1), &cardano.AssetPattern{PolicyId: policy[:]}, predMatch},
		{"zero", big.NewInt(0), &cardano.AssetPattern{PolicyId: policy[:], AssetName: name}, predNoMatch},
		{"nil_quantity", nil, &cardano.AssetPattern{PolicyId: policy[:]}, predNoMatch},
		{"wrong_policy", big.NewInt(1), &cardano.AssetPattern{PolicyId: []byte{2}, AssetName: name}, predNoMatch},
		{"wrong_name", big.NewInt(-1), &cardano.AssetPattern{PolicyId: policy[:], AssetName: []byte("other")}, predNoMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mint := common.NewMultiAsset(
				map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeMint{
					policy: {cbor.NewByteString(name): tc.amount},
				},
			)
			// No outputs or ledger lookup: only the signed mint field can match.
			tx := &txPatternTestTx{mint: &mint}
			u := txPatternTestUtxorpc(t)
			require.Equal(
				t,
				tc.want,
				u.matchesTxPattern(
					tx,
					&cardano.TxPattern{MintsAsset: tc.pattern},
				),
			)
		})
	}
}

// An AssetPattern field left empty matches any value, so a name-only pattern
// matches that name under any policy and an empty pattern any native asset.
func TestMatchesTxPattern_AssetPatternWithoutPolicyMatchesAnyPolicy(
	t *testing.T,
) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	policy := common.Blake2b224{7}
	name := []byte("token")
	held := common.NewMultiAsset(
		map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeOutput{
			policy: {cbor.NewByteString(name): big.NewInt(1)},
		},
	)
	mint := common.NewMultiAsset(
		map[common.Blake2b224]map[cbor.ByteString]common.MultiAssetTypeMint{
			policy: {cbor.NewByteString(name): big.NewInt(1)},
		},
	)
	holder := &txPatternTestOutput{addr: addrA, ma: &held}
	tx := &txPatternTestTx{
		outs:     []common.TransactionOutput{holder},
		produced: txPatternProduced(common.Blake2b256{}, holder),
		mint:     &mint,
	}
	// The consumed input resolves to the asset holder through the lookup, so
	// consumes is checked against the spent output rather than tx outputs.
	consuming := &txPatternTestTx{
		consumed: []common.TransactionInput{
			&txPatternTestInput{id: common.Blake2b256{0x01}, idx: 0},
		},
	}
	lookup := func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
		return holder, nil
	}
	for _, tt := range []struct {
		name    string
		tx      gledger.Transaction
		pattern func(*cardano.AssetPattern) *cardano.TxPattern
	}{
		{"mints_asset", tx, func(ap *cardano.AssetPattern) *cardano.TxPattern {
			return &cardano.TxPattern{MintsAsset: ap}
		}},
		{"moves_asset", tx, func(ap *cardano.AssetPattern) *cardano.TxPattern {
			return &cardano.TxPattern{MovesAsset: ap}
		}},
		{"produces", tx, func(ap *cardano.AssetPattern) *cardano.TxPattern {
			return &cardano.TxPattern{Produces: &cardano.TxOutputPattern{Asset: ap}}
		}},
		{"consumes", consuming, func(ap *cardano.AssetPattern) *cardano.TxPattern {
			return &cardano.TxPattern{Consumes: &cardano.TxOutputPattern{Asset: ap}}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			check := func(want predOutcome, ap *cardano.AssetPattern, msg string) {
				require.Equal(t, want, u.matchesTxPatternWithLookup(
					tt.tx, tt.pattern(ap), lookup,
				), msg)
			}
			check(predMatch, &cardano.AssetPattern{AssetName: name}, "name only")
			check(predMatch, &cardano.AssetPattern{}, "empty pattern")
			check(predNoMatch,
				&cardano.AssetPattern{AssetName: []byte("other")}, "other name")
			check(predNoMatch,
				&cardano.AssetPattern{PolicyId: []byte{8}, AssetName: name},
				"other policy")
		})
	}
}

func TestWaitForTxLimitsReferences(t *testing.T) {
	t.Parallel()

	ref := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	for _, tc := range []struct {
		name    string
		refs    [][]byte
		wantErr bool
	}{
		{"at the limit", [][]byte{ref(1), ref(2)}, false},
		{"duplicate at the limit", [][]byte{ref(1), ref(1)}, false},
		{"duplicate over the limit", [][]byte{ref(1), ref(1), ref(1)}, true},
		{"distinct over the limit", [][]byte{ref(1), ref(2), ref(3)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			eb := newControlledWaitForTxEventBus()
			lookups := 0
			server := &submitServiceServer{
				utxorpc: NewUtxorpc(UtxorpcConfig{
					EventBus: eb,
					LedgerState: &waitForTxLedgerStub{
						transactionByHash: func([]byte) (*models.Transaction, error) {
							lookups++
							return &models.Transaction{}, nil
						},
					},
					ServerTimeout: time.Second,
					MaxTxRefs:     2,
				}),
			}

			err := server.waitForTx(
				context.Background(),
				tc.refs,
				func(*submit.WaitForTxResponse) error { return nil },
			)

			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
			require.Zero(t, lookups, "no ledger access before the limit check")
			select {
			case <-eb.subscribed:
				t.Fatal("subscribed before the limit check")
			default:
			}
		})
	}
}

func TestWaitForTxLookupStopsOnCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lookups := 0
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus: newControlledWaitForTxEventBus(),
			LedgerState: &waitForTxLedgerStub{
				transactionByHash: func([]byte) (*models.Transaction, error) {
					lookups++
					cancel()
					return nil, nil
				},
			},
			ServerTimeout: time.Second,
		}),
	}
	refs := [][]byte{
		bytes.Repeat([]byte{1}, 32),
		bytes.Repeat([]byte{2}, 32),
		bytes.Repeat([]byte{3}, 32),
	}

	err := server.waitForTx(
		ctx, refs, func(*submit.WaitForTxResponse) error { return nil },
	)

	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, lookups)
}

type evalBusyLedgerStub struct {
	UtxorpcLedgerState
}

type cancelingEvalLedgerStub struct {
	UtxorpcLedgerState
	ctx context.Context
}

func (s *cancelingEvalLedgerStub) EvaluateTxContext(
	ctx context.Context,
	_ gledger.Transaction,
) (uint64, common.ExUnits, map[common.RedeemerKey]common.ExUnits, error) {
	s.ctx = ctx
	return 0, common.ExUnits{}, nil, ctx.Err()
}

func (evalBusyLedgerStub) EvaluateTxContext(
	context.Context,
	gledger.Transaction,
) (uint64, common.ExUnits, map[common.RedeemerKey]common.ExUnits, error) {
	return 0, common.ExUnits{}, nil, fmt.Errorf(
		"evaluate: %w", ledger.ErrEvaluationBusy,
	)
}

func TestEvalTxOverloadReturnsUnavailable(t *testing.T) {
	t.Parallel()

	_, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{LedgerState: evalBusyLedgerStub{}}),
	}

	_, err := server.EvalTx(
		context.Background(),
		connect.NewRequest(&submit.EvalTxRequest{
			Tx: &submit.AnyChainTx{
				Type: &submit.AnyChainTx_Raw{Raw: txCbor},
			},
		}),
	)

	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
}

func TestEvalTxPropagatesCancellation(t *testing.T) {
	t.Parallel()

	_, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	stub := &cancelingEvalLedgerStub{}
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{LedgerState: stub}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := server.EvalTx(
		ctx,
		connect.NewRequest(&submit.EvalTxRequest{
			Tx: &submit.AnyChainTx{
				Type: &submit.AnyChainTx_Raw{Raw: txCbor},
			},
		}),
	)

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, stub.ctx.Err(), context.Canceled)
}

// waitForTxLookupCountingLedger answers committed-state lookups for a fixed
// set of hashes and counts how often each kind of lookup is made.
type waitForTxLookupCountingLedger struct {
	UtxorpcLedgerState
	committed     map[string]bool
	batches       [][][]byte
	singleLookups int
}

func (l *waitForTxLookupCountingLedger) TransactionByHash(
	_ context.Context,
	hash []byte,
) (*models.Transaction, error) {
	l.singleLookups++
	if l.committed[string(hash)] {
		return &models.Transaction{Hash: hash}, nil
	}
	return nil, nil
}

func (l *waitForTxLookupCountingLedger) ExistingTransactionHashes(
	_ context.Context,
	hashes [][]byte,
) ([][]byte, error) {
	l.batches = append(l.batches, hashes)
	var found [][]byte
	for _, hash := range hashes {
		if l.committed[string(hash)] {
			found = append(found, hash)
		}
	}
	return found, nil
}

func TestWaitForTxLooksUpEveryReferenceInOneBatch(t *testing.T) {
	t.Parallel()
	refs := make([][]byte, 0, 50)
	committed := make(map[string]bool, len(refs))
	for i := range cap(refs) {
		ref := bytes.Repeat([]byte{byte(i + 1)}, 32)
		refs = append(refs, ref)
		committed[string(ref)] = true
	}
	ledgerState := &waitForTxLookupCountingLedger{committed: committed}
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:      newControlledWaitForTxEventBus(),
			LedgerState:   ledgerState,
			QueryDatabase: stubQueryDB(ledgerState),
			ServerTimeout: time.Second,
		}),
	}

	var responses [][]byte
	err := server.waitForTx(
		context.Background(),
		append(refs, refs[0]),
		func(response *submit.WaitForTxResponse) error {
			responses = append(responses, response.GetRef())
			return nil
		},
	)
	require.NoError(t, err)
	require.Zero(t, ledgerState.singleLookups)
	require.Equal(t, [][][]byte{refs}, ledgerState.batches)
	require.Equal(t, refs, responses)
}

// A pattern field whose bytes cannot equal any address component, such as a
// payment or delegation part that is not 28 bytes or an exact address that
// does not decode, is a plain non-match as in cardano-node's
// matchesAddressPatternBytes, so not() of it matches. It stays a non-match
// when an input cannot be resolved, since no output could match it.
func TestMatchesTxPattern_MalformedAddressBytesDoNotMatch(t *testing.T) {
	t.Parallel()
	addrA := txPatternMustAddr(t, txPatternAddrA)
	u := txPatternTestUtxorpc(t)
	unresolved := []common.TransactionInput{
		&txPatternTestInput{id: common.Blake2b256{0x05}, idx: 0},
	}
	tx := &txPatternTestTx{
		inputs:   unresolved,
		consumed: unresolved,
		outs:     []common.TransactionOutput{&txPatternTestOutput{addr: addrA}},
		produced: txPatternProduced(common.Blake2b256{}, &txPatternTestOutput{addr: addrA}),
	}
	lookup := func(gledger.TransactionInput) (gledger.TransactionOutput, error) {
		return nil, errors.New("input not resolved")
	}
	short := bytes.Repeat([]byte{0x01}, common.AddressHashSize-1)
	long := bytes.Repeat([]byte{0x01}, common.AddressHashSize+1)
	for _, tt := range []struct {
		name string
		ap   *cardano.AddressPattern
	}{
		{"payment part 27 bytes", &cardano.AddressPattern{PaymentPart: short}},
		{"delegation part 29 bytes", &cardano.AddressPattern{DelegationPart: long}},
		{"undecodable exact address", &cardano.AddressPattern{
			ExactAddress: bytes.Repeat([]byte{0xff}, 29),
		}},
		{"matching exact address with short payment part", &cardano.AddressPattern{
			ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
			PaymentPart:  short,
		}},
	} {
		for _, pt := range []struct {
			name    string
			pattern *cardano.TxPattern
		}{
			{"has_address", &cardano.TxPattern{HasAddress: tt.ap}},
			{"produces", &cardano.TxPattern{
				Produces: &cardano.TxOutputPattern{Address: tt.ap},
			}},
			{"consumes", &cardano.TxPattern{
				Consumes: &cardano.TxOutputPattern{Address: tt.ap},
			}},
		} {
			t.Run(tt.name+"/"+pt.name, func(t *testing.T) {
				t.Parallel()
				require.Equal(
					t,
					predNoMatch,
					u.matchesTxPatternWithLookup(tx, pt.pattern, lookup),
				)
				leaf := func(
					tx gledger.Transaction,
					p *cardano.TxPattern,
				) predOutcome {
					return u.matchesTxPatternWithLookup(tx, p, lookup)
				}
				not := txPredicateFromSubmit(&submit.TxPredicate{
					Not: []*submit.TxPredicate{matchSubmit(pt.pattern)},
				})
				require.Equal(
					t,
					predMatch,
					evalTxPredicateOutcome(tx, not, leaf),
				)
			})
		}
	}
}
