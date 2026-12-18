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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/livesettest"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/forging"
	dingleios "github.com/blinklabs-io/dingo/ledger/leios"
	gouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosfetch "github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	oleiosnotify "github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
	"github.com/stretchr/testify/require"
)

type fakeLeiosAnnouncementLedger struct {
	receiptMatches bool
	receiptCalls   int
	currentSlot    uint64
	currentSlotErr error
	slotTime       time.Time
	slotTimeErr    error
	// slotTimeFunc, when set, overrides slotTime with a per-slot mapping --
	// e.g. so a test can make one slot's binding read as expired while
	// another's does not. Every other caller leaves it nil and gets the
	// single fixed slotTime as before.
	slotTimeFunc     func(uint64) time.Time
	staleness        ledger.LeiosAnnouncementOCINStaleness
	err              error
	txValidationErr  error
	txValidationFunc func(context.Context, gledger.BlockHeader) error
	validated        int
	txValidated      int
}

func (f *fakeLeiosAnnouncementLedger) CurrentSlot() (uint64, error) {
	return f.currentSlot, f.currentSlotErr
}

func (f *fakeLeiosAnnouncementLedger) SlotToTime(
	slot uint64,
) (time.Time, error) {
	if f.slotTimeErr != nil {
		return time.Time{}, f.slotTimeErr
	}
	if f.slotTimeFunc != nil {
		return f.slotTimeFunc(slot), nil
	}
	return f.slotTime, nil
}

func (f *fakeLeiosAnnouncementLedger) ValidateLeiosAnnouncementHeader(
	gledger.BlockHeader,
) (ledger.LeiosAnnouncementOCINStaleness, error) {
	f.validated++
	return f.staleness, f.err
}

func (f *fakeLeiosAnnouncementLedger) ValidateLeiosEndorserBlockTransactions(
	ctx context.Context,
	header gledger.BlockHeader,
	_ []byte,
	_ [][]byte,
) error {
	f.txValidated++
	if f.txValidationFunc != nil {
		return f.txValidationFunc(ctx, header)
	}
	return f.txValidationErr
}

func mustCbor(t *testing.T, value any) cbor.RawMessage {
	t.Helper()
	data, err := cbor.Encode(value)
	require.NoError(t, err)
	return cbor.RawMessage(data)
}

func newTestOuroborosWithLeiosDB(t *testing.T) *Ouroboros {
	t.Helper()

	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, dbtest.CloseDatabase(db))
	})

	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(
		t,
		cm.SetLedger(testSecurityParamLedger{securityParam: 2160}),
	)

	ls, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database:       db,
		UtxoSet:        livesettest.OpenLedgerDB(t, db),
		ChainManager:   cm,
		EnableDijkstra: true,
		Logger: slog.New(
			slog.NewJSONHandler(io.Discard, nil),
		),
	})
	require.NoError(t, err)

	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: ls,
	})
	installTestLedger(o, ls)
	return o
}

func testDijkstraBlockRaw(
	t *testing.T,
	idx int,
) (ocommon.Point, cbor.RawMessage) {
	t.Helper()
	blockBody := gdijkstra.DijkstraBlockBody{
		InvalidTransactions: []uint{},
		Transactions:        []gdijkstra.DijkstraTransaction{},
		LeiosCertificate: &gdijkstra.DijkstraLeiosCertificate{
			Signers:             []byte{0x01},
			AggregatedSignature: make([]byte, 48),
		},
	}
	block := gdijkstra.DijkstraBlock{
		BlockHeader: &gdijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					Slot:          uint64(idx),
					BlockBodyHash: blockBody.Hash(),
					VrfKey:        make([]byte, 32),
					VrfResult: lcommon.VrfResult{
						Output: make([]byte, 64),
						Proof:  make([]byte, 80),
					},
					OpCert: babbage.BabbageOpCert{
						HotVkey:   make([]byte, 32),
						Signature: make([]byte, 64),
					},
					ProtoVersion: babbage.BabbageProtoVersion{
						Major: gdijkstra.MinProtocolVersionDijkstra,
					},
				},
				Signature: make([]byte, 448),
			},
		},
		BlockBody: blockBody,
	}
	raw, err := block.MarshalCBOR()
	require.NoError(t, err)
	decoded, err := gdijkstra.NewDijkstraBlockFromCbor(raw)
	require.NoError(t, err)
	hash := decoded.Hash()
	return ocommon.NewPoint(uint64(idx), hash.Bytes()), cbor.RawMessage(raw)
}

func testDijkstraAnnouncementHeaderRaw(t *testing.T) []byte {
	t.Helper()
	_, blockRaw := testDijkstraBlockRaw(t, 1)
	var components []cbor.RawMessage
	_, err := cbor.Decode(blockRaw, &components)
	require.NoError(t, err)
	require.Len(t, components, 2)

	var ebHash lcommon.Blake2b256
	ebHash[0] = 0xaa
	var headerTop []cbor.RawMessage
	_, err = cbor.Decode(components[0], &headerTop)
	require.NoError(t, err)
	require.Len(t, headerTop, 2)
	var headerBody []cbor.RawMessage
	_, err = cbor.Decode(headerTop[0], &headerBody)
	require.NoError(t, err)
	require.Contains(t, []int{10, 12}, len(headerBody))
	headerBody = append(
		headerBody[:10],
		mustCbor(t, false),
		mustCbor(t, []any{ebHash.Bytes(), uint64(1234)}),
	)
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err := cbor.Encode(headerTop)
	require.NoError(t, err)
	return headerRaw
}

func testLeiosEndorserBlockRaw(
	t *testing.T,
	idx int,
) (ocommon.Point, cbor.RawMessage) {
	t.Helper()
	return testLeiosEndorserBlockRawWithRefs(t, idx, 1)
}

func testLeiosEndorserBlockRawWithRefs(
	t *testing.T,
	idx int,
	refCount int,
) (ocommon.Point, cbor.RawMessage) {
	t.Helper()
	refs := make([]lcommon.LeiosTransactionReference, refCount)
	for refIdx := range refs {
		var hashSeed [12]byte
		binary.BigEndian.PutUint64(hashSeed[:8], uint64(idx))
		binary.BigEndian.PutUint32(hashSeed[8:], uint32(refIdx))
		refs[refIdx] = lcommon.LeiosTransactionReference{
			TransactionHash: lcommon.Blake2b256Hash(hashSeed[:]),
			TransactionSize: uint32(refIdx + 1),
		}
	}
	block := lcommon.LeiosEndorserBlock{
		TransactionReferences: refs,
	}
	raw, err := cbor.Encode(&block)
	require.NoError(t, err)
	hash := lcommon.Blake2b256Hash(raw)
	return ocommon.NewPoint(uint64(idx), hash.Bytes()), cbor.RawMessage(raw)
}

// ReleaseLeiosServeWaiters drains waits when a package fixture cleans up a
// connection without an owner.
func (o *Ouroboros) ReleaseLeiosServeWaiters(
	connId gouroboros.ConnectionId,
) {
	o.leiosServeWaitersMu.Lock()
	waiters := o.leiosServeWaiters[connId]
	delete(o.leiosServeWaiters, connId)
	o.leiosServeWaitersMu.Unlock()
	for _, waiter := range waiters {
		close(waiter.ch)
	}
}

func TestRetryableLeiosEndorserBlocksPreferNewestOccurrence(t *testing.T) {
	t.Parallel()

	entry := func(slot uint64, hashByte byte) *leiosEndorserBlockData {
		return &leiosEndorserBlockData{
			point: ocommon.Point{
				Slot: slot,
				Hash: []byte{hashByte},
			},
			blockRaw:              []byte{0x80},
			announcementHeaderRaw: []byte{0x80},
			slotVerified:          true,
		}
	}
	oldest := entry(40, 0x03)
	newerB := entry(42, 0x02)
	newerA := entry(42, 0x01)
	notVerified := entry(43, 0x00)
	notVerified.slotVerified = false

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	o.leiosEndorserBlocks = map[string]*leiosEndorserBlockData{
		"oldest":        oldest,
		"newer-b":       newerB,
		"newer-a":       newerA,
		"newer-a-alias": newerA,
		"not-verified":  notVerified,
	}

	require.Equal(
		t,
		[]*leiosEndorserBlockData{newerA, newerB, oldest},
		o.retryableLeiosEndorserBlocks(),
	)
}

func TestLeiosTxsFromBitmapPreservesRequestedOrder(t *testing.T) {
	t.Parallel()

	txs := []cbor.RawMessage{
		mustCbor(t, "tx0"),
		mustCbor(t, "tx1"),
		mustCbor(t, "tx2"),
		mustCbor(t, "tx3"),
	}

	// MSB-first (see leiosWindowNeededMask): txs 1 and 3 are bits 62 and 60.
	got := leiosTxsFromBitmap(txs, map[uint16]uint64{0: (1 << 62) | (1 << 60)})
	require.Equal(t, []cbor.RawMessage{txs[1], txs[3]}, got)
}

func TestLeiosFetchServerMissingDataUsesUnavailableErrors(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	point := ocommon.NewPoint(10, make([]byte, 32))

	msg, err := o.leiosfetchServerBlockRequest(
		oleiosfetch.CallbackContext{},
		point,
	)
	require.Nil(t, msg)
	require.ErrorIs(t, err, oleiosfetch.ErrBlockNotFound)

	msg, err = o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: 1},
	)
	require.Nil(t, msg)
	require.ErrorIs(t, err, oleiosfetch.ErrBlockTxsNotFound)
}

func TestLeiosFetchServerBlockTxsAnswersNotFoundWhenBodyMissing(
	t *testing.T,
) {
	t.Parallel()

	tx0, ref0 := testLeiosManifestTx(t, 0)
	tx1, ref1 := testLeiosManifestTx(t, 1)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref0, ref1},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(10, lcommon.Blake2b256Hash(blockRaw).Bytes())

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			nil,
			leiosStoreAuthoritative,
		),
	)
	o.retainLeiosPartialTxs(
		point.Slot,
		point.Hash,
		[]cbor.RawMessage{nil, tx1},
		nil,
	)

	// The reply carries no bitmap, so a request that includes a missing
	// transaction cannot be answered partially.
	for _, bitmap := range []map[uint16]uint64{
		{0: 1 << 63},
		{0: (1 << 63) | (1 << 62)},
	} {
		msg, err := o.leiosfetchServerBlockTxsRequest(
			oleiosfetch.CallbackContext{},
			point,
			bitmap,
		)
		require.Nil(t, msg)
		require.ErrorIs(t, err, oleiosfetch.ErrBlockTxsNotFound)
	}

	msg, err := o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: 1 << 62},
	)
	require.NoError(t, err)
	response, ok := msg.(*oleiosfetch.MsgBlockTxs)
	require.True(t, ok)
	require.Equal(t, []cbor.RawMessage{tx1}, response.TxsRaw)

	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			[]cbor.RawMessage{tx0, tx1},
			leiosStoreAuthoritative,
		),
	)
	msg, err = o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: (1 << 63) | (1 << 62)},
	)
	require.NoError(t, err)
	response, ok = msg.(*oleiosfetch.MsgBlockTxs)
	require.True(t, ok)
	require.Equal(t, []cbor.RawMessage{tx0, tx1}, response.TxsRaw)
	appended := append(response.TxsRaw[0], 0xff)
	require.Len(t, appended, len(tx0)+1)
	if !bytes.Equal(tx1, response.TxsRaw[1]) {
		t.Fatal("append overwrote the next served transaction")
	}
	response.TxsRaw[0][0] ^= 0xff
	msg, err = o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{}, point,
		map[uint16]uint64{0: (1 << 63) | (1 << 62)},
	)
	require.NoError(t, err)
	response, ok = msg.(*oleiosfetch.MsgBlockTxs)
	require.True(t, ok)
	if len(response.TxsRaw) != 2 ||
		!bytes.Equal(tx0, response.TxsRaw[0]) ||
		!bytes.Equal(tx1, response.TxsRaw[1]) {
		t.Fatal("mutating a served response changed the cached closure")
	}
}

func TestLeiosFetchServerBlockTxsRejectsOutOfRangeBitmap(t *testing.T) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRawWithRefs(t, 10, 2)

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			[]cbor.RawMessage{testDijkstraTx(t, 0), testDijkstraTx(t, 1)},
			leiosStoreAuthoritative,
		),
	)

	msg, err := o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: 0b100},
	)
	require.Error(t, err)
	require.Nil(t, msg)
	require.NotErrorIs(t, err, oleiosfetch.ErrBlockNotFound)
	require.NotErrorIs(t, err, oleiosfetch.ErrBlockTxsNotFound)
	require.Contains(t, err.Error(), "beyond")
}

func TestLeiosNotifyBlockTxsOfferCacheMissIsNonFatal(t *testing.T) {
	t.Parallel()

	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	conn, err := gouroboros.New()
	require.NoError(t, err)
	require.True(t, cm.AddConnection(conn, false, "127.0.0.1:1234"))
	defer func() {
		conn.ErrorChan() <- errors.New("test connection closed")
	}()

	o := newOuroboros(OuroborosConfig{
		ConnManager:        cm,
		EnableLeios:        true,
		EnableLeiosTxFetch: true,
	})
	offered := ocommon.NewPoint(99, bytes.Repeat([]byte{0xaa}, 32))
	o.leiosPeerAnnouncedForTest(conn.Id(), nil, offered)
	err = o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
		oleiosnotify.NewMsgBlockTxsOffer(offered),
	)
	require.NoError(t, err)
}

type misbehavingPrototypeVoteHandler struct{ fakeLeiosVoteHandler }

func (*misbehavingPrototypeVoteHandler) HandlePrototypeVote(
	string,
	lcommon.LeiosPrototypeVote,
) error {
	return dingleios.ErrPeerMisbehavior
}

func TestLeiosNotifyDisconnectsPeerAfterRepeatedInvalidPrototypeVotes(
	t *testing.T,
) {
	t.Parallel()
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	conn, err := gouroboros.New()
	require.NoError(t, err)
	require.True(t, cm.AddConnection(conn, false, "127.0.0.1:1234"))
	defer func() { conn.ErrorChan() <- errors.New("test connection closed") }()

	o := newOuroboros(OuroborosConfig{
		ConnManager: cm,
		EnableLeios: true,
	})
	o.leiosVotes = &misbehavingPrototypeVoteHandler{}
	vote := lcommon.LeiosPrototypeVote{}
	err = o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
		&oleiosnotify.MsgVotesOffer{PrototypeVotes: []lcommon.LeiosPrototypeVote{vote}},
	)
	require.ErrorIs(t, err, dingleios.ErrPeerMisbehavior)
}

func TestLeiosNotifyBlockAnnouncementIsConsumedAndDeduplicated(t *testing.T) {
	t.Parallel()

	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	conn, err := gouroboros.New()
	require.NoError(t, err)
	require.True(t, cm.AddConnection(conn, false, "127.0.0.1:1234"))
	defer func() {
		conn.ErrorChan() <- errors.New("test connection closed")
	}()

	_, blockRaw := testDijkstraBlockRaw(t, 1)
	var components []cbor.RawMessage
	_, err = cbor.Decode(blockRaw, &components)
	require.NoError(t, err)
	require.Len(t, components, 2)

	var ebHash lcommon.Blake2b256
	ebHash[0] = 0xaa
	var headerTop []cbor.RawMessage
	_, err = cbor.Decode(components[0], &headerTop)
	require.NoError(t, err)
	require.Len(t, headerTop, 2)
	var headerBody []cbor.RawMessage
	_, err = cbor.Decode(headerTop[0], &headerBody)
	require.NoError(t, err)
	require.Contains(t, []int{10, 12}, len(headerBody))
	headerBody = append(
		headerBody[:10],
		mustCbor(t, false),
		mustCbor(t, []any{ebHash.Bytes(), uint64(1234)}),
	)
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err := cbor.Encode(headerTop)
	require.NoError(t, err)

	o := newOuroboros(OuroborosConfig{ConnManager: cm, EnableLeios: true})
	o.leiosEBLog.registerConn("test", nil, nil)
	err = o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
		oleiosnotify.NewMsgBlockAnnouncement(
			uint(gdijkstra.EraIdDijkstra),
			headerRaw,
		),
	)
	require.NoError(t, err)
	err = o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
		oleiosnotify.NewMsgBlockAnnouncement(
			uint(gdijkstra.EraIdDijkstra),
			headerRaw,
		),
	)
	require.NoError(t, err)
	entry, _ := o.leiosEBLog.next("test")
	require.Nil(t, entry)

	record := func(raw []byte) error {
		header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
		if err != nil {
			return err
		}
		ebHash, ebSize, ok := header.LeiosAnnouncement()
		if !ok {
			return errors.New("missing announcement")
		}
		return o.recordLeiosAnnouncement(
			raw,
			header.Cbor(),
			ebHash,
			ebSize,
			header,
			"test",
			true,
		)
	}
	require.NoError(t, record(headerRaw))
	require.NoError(t, record(headerRaw))
	entry, _ = o.leiosEBLog.next("test")
	require.Nil(t, entry, "a validated announcement remains pending until its manifest is available")
	require.Len(t, o.leiosAnnouncements, 1)
	for _, announcement := range o.leiosAnnouncements {
		require.Equal(t, headerRaw, announcement.raw)
		require.NotEmpty(t, o.leiosRelayPendingAnnouncements)
	}

	// A different ranking block may not change the established size for the
	// same endorser-block hash.
	headerBody[len(headerBody)-1] = mustCbor(
		t,
		[]any{ebHash.Bytes(), uint64(4321)},
	)
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err = cbor.Encode(headerTop)
	require.NoError(t, err)
	require.ErrorContains(t, record(headerRaw), "inconsistent")

	// A peer may announce at most two distinct ranking blocks for one
	// slot/issuer election. The third distinct message is suppressed even when
	// its endorser-block size is otherwise consistent.
	headerBody[len(headerBody)-1] = mustCbor(
		t,
		[]any{ebHash.Bytes(), uint64(1234)},
	)
	headerBody[0] = mustCbor(t, uint64(2))
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err = cbor.Encode(headerTop)
	require.NoError(t, err)
	require.NoError(t, record(headerRaw))
	headerBody[0] = mustCbor(t, uint64(3))
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err = cbor.Encode(headerTop)
	require.NoError(t, err)
	require.ErrorContains(t, record(headerRaw), "third distinct")
}

func TestLeiosNotifyAnnouncementOCINVerdictControlsDiffusion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		staleness   ledger.LeiosAnnouncementOCINStaleness
		validateErr error
		wantRecord  bool
		wantRelay   bool
	}{
		{
			name:       "fresh announcement is processed and relayed",
			staleness:  ledger.LeiosAnnouncementFreshOCIN,
			wantRecord: true,
			wantRelay:  true,
		},
		{
			name:      "stale announcement is accepted and ignored",
			staleness: ledger.LeiosAnnouncementStaleOCIN,
		},
		{
			name:        "non OCIN validation failure keeps suppression behavior",
			validateErr: errors.New("invalid KES signature"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cm := connmanager.NewConnectionManager(
				connmanager.ConnectionManagerConfig{},
			)
			conn, err := gouroboros.New()
			require.NoError(t, err)
			require.True(t, cm.AddConnection(
				conn,
				false,
				"127.0.0.1:1234",
			))
			defer func() {
				conn.ErrorChan() <- errors.New("test connection closed")
			}()

			announcementLedger := &fakeLeiosAnnouncementLedger{
				currentSlot: 10,
				slotTime:    time.Now().Add(-time.Minute),
				staleness:   tt.staleness,
				err:         tt.validateErr,
			}
			o := newOuroboros(OuroborosConfig{
				ConnManager:             cm,
				EnableLeios:             true,
				LeiosAnnouncementLedger: announcementLedger,
			})
			o.leiosEBLog.registerConn("relay", nil, nil)

			err = o.leiosnotifyClientNotification(
				oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
				oleiosnotify.NewMsgBlockAnnouncement(
					uint(gdijkstra.EraIdDijkstra),
					testDijkstraAnnouncementHeaderRaw(t),
				),
			)
			require.NoError(
				t,
				err,
				"accepted-ignore and existing suppression must keep the bearer usable",
			)
			require.Equal(t, 1, announcementLedger.validated)
			require.Same(t, conn, cm.GetConnectionById(conn.Id()),
				"the announcement callback must not disconnect the peer")
			require.Equal(t, tt.wantRecord, len(o.leiosAnnouncements) == 1)
			entry, _ := o.leiosEBLog.next("relay")
			require.Nil(t, entry, "an unavailable manifest must not be advertised")
			require.Equal(t, tt.wantRelay, len(o.leiosRelayPendingAnnouncements) > 0)
		})
	}
}

func TestAcceptLeiosAnnouncementRejectsWithoutLedgerState(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	o.leiosDeferredAnnouncements["pending"] = leiosDeferredAnnouncement{
		raw: []byte("deferred"), source: "peer",
	}
	require.ErrorContains(
		t,
		o.acceptLeiosAnnouncement([]byte("not cbor"), "test"),
		"without announcement ledger",
	)
	require.Empty(t, o.leiosAnnouncements)
	require.Empty(t, o.leiosEBLog.items)
	_, stillDeferred := o.leiosDeferredAnnouncements["pending"]
	require.True(t, stillDeferred)
}

func TestAcceptLeiosAnnouncementDeduplicatesBeforeValidation(t *testing.T) {
	t.Parallel()
	announcementLedger := &fakeLeiosAnnouncementLedger{
		currentSlot: 10,
		slotTime:    time.Now().Add(-time.Minute),
		staleness:   ledger.LeiosAnnouncementFreshOCIN,
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: announcementLedger,
	})
	raw := testDijkstraAnnouncementHeaderRaw(t)
	require.NoError(t, o.acceptLeiosAnnouncement(raw, "first-peer"))
	require.NoError(t, o.acceptLeiosAnnouncement(raw, "second-peer"))
	require.Equal(t, 1, announcementLedger.validated,
		"an identical announced ranking block must not repeat ledger validation",
	)
	require.Empty(t, o.leiosAnnouncementInFlight)
}

func TestRepeatedInvalidLeiosAnnouncementsArePenalizedPerConnection(t *testing.T,
) {
	t.Parallel()
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	invalid := errors.New("invalid ranking block")
	for range leiosInvalidAnnouncementLimit - 1 {
		require.NoError(t, o.recordInvalidLeiosAnnouncement("connection-a", invalid))
	}
	require.ErrorIs(t,
		o.recordInvalidLeiosAnnouncement("connection-a", invalid), invalid,
	)
	require.NoError(t,
		o.recordInvalidLeiosAnnouncement("connection-b", invalid),
		"one connection's invalid-message count must not penalize another",
	)
}

func TestLeiosNotifyOpaqueAnnouncementsDoNotAffectPeerPenalty(t *testing.T) {
	t.Parallel()

	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{})
	conn, err := gouroboros.New()
	require.NoError(t, err)
	require.True(t, cm.AddConnection(conn, false, "127.0.0.1:1234"))
	defer func() { conn.ErrorChan() <- errors.New("test connection closed") }()

	o := newOuroboros(OuroborosConfig{
		ConnManager: cm,
		EnableLeios: true,
		LeiosAnnouncementLedger: &fakeLeiosAnnouncementLedger{
			currentSlot: 10,
		},
	})
	message := oleiosnotify.NewMsgBlockAnnouncement(
		uint(gdijkstra.EraIdDijkstra),
		cbor.RawMessage{0x01},
	)
	for range leiosInvalidAnnouncementLimit {
		require.NoError(t, o.leiosnotifyClientNotification(
			oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
			message,
		))
	}
	malformed := oleiosnotify.NewMsgBlockAnnouncement(
		uint(gdijkstra.EraIdDijkstra),
		cbor.RawMessage{0xff},
	)
	for range leiosInvalidAnnouncementLimit - 1 {
		require.NoError(t, o.leiosnotifyClientNotification(
			oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
			malformed,
		))
	}
	require.ErrorContains(t, o.leiosnotifyClientNotification(
		oleiosnotify.CallbackContext{ConnectionId: conn.Id()},
		malformed,
	), "repeated invalid announcements")
}

func TestLeiosAnnouncementValidationCapacityDoesNotCountAsPeerMisbehavior(
	t *testing.T,
) {
	t.Parallel()
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	for idx := range leiosMaxAnnouncementValidationInFlight {
		_, release, err := o.reserveLeiosAnnouncementValidation(
			fmt.Sprintf("rb-%d", idx),
			lcommon.Blake2b256{},
			0,
			nil,
			time.Now(),
		)
		require.NoError(t, err)
		require.NotNil(t, release)
	}
	_, _, capacityErr := o.reserveLeiosAnnouncementValidation(
		"overflow-rb", lcommon.Blake2b256{}, 0, nil, time.Now(),
	)
	require.ErrorIs(t, capacityErr, errLeiosAnnouncementValidationBudget)
	require.NoError(t, o.handleInvalidLeiosAnnouncement("honest-peer", capacityErr))

	invalid := errors.New("invalid announcement")
	for range leiosInvalidAnnouncementLimit - 1 {
		require.NoError(t, o.handleInvalidLeiosAnnouncement("honest-peer", invalid))
	}
	require.ErrorIs(
		t,
		o.handleInvalidLeiosAnnouncement("honest-peer", invalid),
		invalid,
	)
}

func TestLeiosAnnouncementLocalStateFailuresDoNotPenalizePeer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		setup func(*fakeLeiosAnnouncementLedger, error)
	}{
		{
			name: "slot time unavailable",
			setup: func(l *fakeLeiosAnnouncementLedger, err error) {
				l.slotTimeErr = err
			},
		},
	}

	raw := testDijkstraAnnouncementHeaderRaw(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			localErr := errors.New("local ledger state unavailable")
			announcementLedger := &fakeLeiosAnnouncementLedger{
				currentSlot: 10,
				slotTime:    time.Now().Add(-time.Minute),
				staleness:   ledger.LeiosAnnouncementFreshOCIN,
			}
			tt.setup(announcementLedger, localErr)
			o := newOuroboros(OuroborosConfig{
				EnableLeios:             true,
				LeiosAnnouncementLedger: announcementLedger,
			})

			for range leiosInvalidAnnouncementLimit {
				err := o.acceptLeiosAnnouncement(raw, "peer-a")
				require.ErrorIs(t, err, errLeiosAnnouncementLocalState)
				require.ErrorIs(t, err, localErr)
				require.NoError(t, o.handleInvalidLeiosAnnouncement("peer-a", err))
			}

			invalid := errors.New("invalid announcement")
			for range leiosInvalidAnnouncementLimit - 1 {
				require.NoError(t, o.handleInvalidLeiosAnnouncement("peer-a", invalid))
			}
			require.ErrorIs(
				t,
				o.handleInvalidLeiosAnnouncement("peer-a", invalid),
				invalid,
			)
		})
	}
}

func TestDeferredLeiosAnnouncementDoesNotPenalizePeer(t *testing.T) {
	t.Parallel()

	probe := newTestOuroborosWithLeiosDB(t)
	raw := testDijkstraAnnouncementHeaderRaw(t)
	header, err := decodeLeiosAnnouncementHeader(raw)
	require.NoError(t, err)
	deferredErr := testLedgerState(t, probe).ValidateChainSelectionHeaderCrypto(header)
	require.Error(t, deferredErr)
	require.True(t, ledger.IsHeaderVerificationDeferred(deferredErr))

	announcementLedger := &fakeLeiosAnnouncementLedger{
		currentSlot: 10,
		slotTime:    time.Now().Add(-time.Minute),
		staleness:   ledger.LeiosAnnouncementFreshOCIN,
		err:         deferredErr,
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: announcementLedger,
	})
	for range leiosInvalidAnnouncementLimit {
		err := o.acceptLeiosAnnouncement(raw, "peer-a")
		require.Error(t, err)
		require.True(t, ledger.IsHeaderVerificationDeferred(err))
		require.NoError(t, o.handleInvalidLeiosAnnouncement("peer-a", err))
	}
	require.Len(t, o.leiosDeferredAnnouncements, 1)

	invalid := errors.New("invalid announcement")
	for range leiosInvalidAnnouncementLimit - 1 {
		require.NoError(t, o.handleInvalidLeiosAnnouncement("peer-a", invalid))
	}
	require.ErrorIs(t, o.handleInvalidLeiosAnnouncement("peer-a", invalid), invalid)
}

func TestFarFutureLeiosAnnouncementDisconnectsImmediately(t *testing.T) {
	t.Parallel()

	arrival := time.Now()
	announcementLedger := &fakeLeiosAnnouncementLedger{
		slotTime:  arrival.Add(leiosAnnouncementClockSkew + time.Nanosecond),
		staleness: ledger.LeiosAnnouncementFreshOCIN,
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: announcementLedger,
	})
	raw := testDijkstraAnnouncementHeaderRaw(t)
	err := o.acceptLeiosAnnouncementAt(raw, "peer-a", true, nil, arrival)
	require.ErrorIs(t, err, errLeiosAnnouncementExceedsClockSkew)
	require.ErrorIs(t, o.handleInvalidLeiosAnnouncement("peer-a", err), err)
	require.Zero(t, announcementLedger.validated)
}

// The skew bound applies to every copy of a beyond-window header, however the
// duplicate bookkeeping would otherwise have dispositioned it, and it leaves
// that bookkeeping untouched.
func TestFarFutureLeiosAnnouncementIgnoresDuplicateShortcuts(t *testing.T) {
	t.Parallel()

	raw := testDijkstraAnnouncementHeaderRaw(t)
	header, err := decodeLeiosAnnouncementHeader(raw)
	require.NoError(t, err)
	ebHash, ebSize, ok := header.LeiosAnnouncement()
	require.True(t, ok)
	key := string(header.Hash().Bytes())
	arrival := time.Now()
	newFarFuture := func(
		t *testing.T,
	) (*Ouroboros, *fakeLeiosAnnouncementLedger) {
		t.Helper()
		l := &fakeLeiosAnnouncementLedger{
			slotTime:  arrival.Add(leiosAnnouncementClockSkew + time.Nanosecond),
			staleness: ledger.LeiosAnnouncementFreshOCIN,
		}
		return newOuroboros(OuroborosConfig{
			EnableLeios:             true,
			LeiosAnnouncementLedger: l,
		}), l
	}
	accept := func(o *Ouroboros) error {
		return o.acceptLeiosAnnouncementAt(raw, "peer-b", true, nil, arrival)
	}

	t.Run("in flight", func(t *testing.T) {
		t.Parallel()
		o, l := newFarFuture(t)
		_, release, err := o.reserveLeiosAnnouncementValidation(
			key, ebHash, ebSize, header.Cbor(), time.Time{},
		)
		require.NoError(t, err)
		defer release()
		require.ErrorIs(t, accept(o), errLeiosAnnouncementExceedsClockSkew)
		require.True(t, o.leiosAnnouncementInFlight[key].earliest.IsZero())
		require.Zero(t, l.validated)
	})
	t.Run("validation budget full", func(t *testing.T) {
		t.Parallel()
		o, l := newFarFuture(t)
		for i := range leiosMaxAnnouncementValidationInFlight {
			o.leiosAnnouncementInFlight[fmt.Sprintf("other-%d", i)] =
				&leiosAnnouncementValidation{}
		}
		require.ErrorIs(t, accept(o), errLeiosAnnouncementExceedsClockSkew)
		require.Zero(t, l.validated)
	})
	t.Run("already recorded", func(t *testing.T) {
		t.Parallel()
		o, l := newFarFuture(t)
		o.leiosAnnouncements[key] = leiosAnnouncement{
			ebHash:    ebHash,
			ebSize:    ebSize,
			headerRaw: header.Cbor(),
		}
		require.ErrorIs(t, accept(o), errLeiosAnnouncementExceedsClockSkew)
		require.Zero(t, l.validated)
	})
}

func TestNearFutureLeiosAnnouncementWaitsUntilOnset(t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		raw := testDijkstraAnnouncementHeaderRaw(t)
		arrival := time.Now()
		wait := leiosAnnouncementClockSkew
		announcementLedger := &fakeLeiosAnnouncementLedger{
			slotTime:  arrival.Add(wait),
			staleness: ledger.LeiosAnnouncementFreshOCIN,
		}
		o := newOuroboros(OuroborosConfig{
			EnableLeios:             true,
			LeiosAnnouncementLedger: announcementLedger,
		})
		require.NoError(t, o.acceptLeiosAnnouncementAt(
			raw, "peer-a", true, nil, arrival,
		))
		require.Equal(t, wait, time.Since(arrival))
		require.Equal(t, 1, announcementLedger.validated)
	})
}

func TestNearFutureLeiosAnnouncementStopsWithConnection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		raw := testDijkstraAnnouncementHeaderRaw(t)
		arrival := time.Now()
		announcementLedger := &fakeLeiosAnnouncementLedger{
			slotTime:  arrival.Add(leiosAnnouncementClockSkew),
			staleness: ledger.LeiosAnnouncementFreshOCIN,
		}
		o := newOuroboros(OuroborosConfig{
			EnableLeios:             true,
			LeiosAnnouncementLedger: announcementLedger,
		})
		done := make(chan any)
		result := make(chan error, 1)
		go func() {
			result <- o.acceptLeiosAnnouncementAt(
				raw, "peer-a", true, done, arrival,
			)
		}()
		// The acceptor is now blocked on the onset timer.
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("returned before the connection closed: %v", err)
		default:
		}
		close(done)
		synctest.Wait()
		err := <-result
		require.ErrorIs(t, err, errLeiosAnnouncementLocalState)
		require.Zero(t, time.Since(arrival))
		require.Zero(t, announcementLedger.validated)
	})
}

// A copy of a header another connection is validating still waits for the
// slot's onset, so the in-flight shortcut cannot authorize it early.
func TestNearFutureLeiosAnnouncementInFlightCopyWaitsUntilOnset(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		raw := testDijkstraAnnouncementHeaderRaw(t)
		header, err := decodeLeiosAnnouncementHeader(raw)
		require.NoError(t, err)
		ebHash, ebSize, ok := header.LeiosAnnouncement()
		require.True(t, ok)
		arrival := time.Now()
		announcementLedger := &fakeLeiosAnnouncementLedger{
			slotTime:  arrival.Add(leiosAnnouncementClockSkew),
			staleness: ledger.LeiosAnnouncementFreshOCIN,
		}
		o := newOuroboros(OuroborosConfig{
			EnableLeios:             true,
			LeiosAnnouncementLedger: announcementLedger,
		})
		_, release, err := o.reserveLeiosAnnouncementValidation(
			string(header.Hash().Bytes()),
			ebHash, ebSize, header.Cbor(), time.Time{},
		)
		require.NoError(t, err)
		defer release()
		err = o.acceptLeiosAnnouncementAt(raw, "peer-b", true, nil, arrival)
		require.ErrorIs(t, err, errLeiosAnnouncementInFlight)
		require.Equal(t, leiosAnnouncementClockSkew, time.Since(arrival))
	})
}

// When the onset timer and the connection's done channel are both ready the
// select may pick either; a closed connection must win every time.
func TestAwaitLeiosAnnouncementOnsetPrefersClosedConnection(t *testing.T) {
	t.Parallel()

	for range 64 {
		onset := make(chan time.Time, 1)
		onset <- time.Now()
		done := make(chan any)
		close(done)
		require.False(t, awaitLeiosAnnouncementOnset(onset, done))
	}
	onset := make(chan time.Time, 1)
	onset <- time.Now()
	require.True(t, awaitLeiosAnnouncementOnset(onset, make(chan any)))
	onset <- time.Now()
	require.True(t, awaitLeiosAnnouncementOnset(onset, nil))
}

// The forge loop rebases endorser-block selection onto the certified closure.
// It needs the closure's transactions, not the manifest's references: a
// reference hashes the whole block_transaction, while the mempool keys a
// transaction by its id (the body hash), so excluding by reference hash never
// matched a pooled transaction.
func TestEndorserBlockClosureTxsByHashReturnsManifestOrderTransactions(
	t *testing.T,
) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRawWithRefs(t, 10, 2)
	txsRaw := []cbor.RawMessage{testDijkstraTx(t, 0), testDijkstraTx(t, 1)}

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		txsRaw,
		leiosStoreAuthoritative,
	))

	got, ok := o.EndorserBlockClosureTxsByHash(point.Hash, point.Slot)
	require.True(t, ok)
	require.Equal(t, txsRaw, got)
	for _, raw := range got {
		tx, err := safedecode.DijkstraBlockTransaction(raw)
		require.NoError(t, err)
		require.NotEqual(
			t,
			lcommon.Blake2b256Hash(raw),
			tx.Hash(),
			"a manifest reference hash is not the transaction id",
		)
	}
	// The result is a copy; the cached closure is unaffected by edits.
	got[0][0] ^= 0xff
	cached, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.Equal(t, testDijkstraTx(t, 0), cached.txsRaw[0])
}

// Covers the historical-serving path: after the in-memory EB cache is gone,
// lookup reloads manifest+txs from blob storage and leios-fetch serves them.
func TestLeiosEndorserBlockLookupReloadsFromDBAndServesFetchRequests(
	t *testing.T,
) {
	t.Parallel()

	tx0, ref0 := testLeiosManifestTx(t, 0)
	tx1, ref1 := testLeiosManifestTx(t, 1)
	blockRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref0, ref1},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		10,
		lcommon.Blake2b256Hash(blockRaw).Bytes(),
	)
	txsRaw := []cbor.RawMessage{
		tx0,
		tx1,
	}

	o := newTestOuroborosWithLeiosDB(t)
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			txsRaw,
			leiosStoreAuthoritative,
		),
	)

	o.leiosMu.Lock()
	o.leiosEndorserBlocks = make(map[string]*leiosEndorserBlockData)
	o.leiosMu.Unlock()

	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.Equal(t, point.Slot, data.point.Slot)
	require.Equal(t, point.Hash, data.point.Hash)
	require.Equal(t, []byte(blockRaw), data.blockRaw)
	require.Equal(t, txsRaw, data.txsRaw)
	require.True(t, data.completeTxCache())

	o.leiosMu.Lock()
	o.leiosEndorserBlocks = make(map[string]*leiosEndorserBlockData)
	o.leiosMu.Unlock()

	blockResp, err := o.leiosfetchServerBlockRequest(
		oleiosfetch.CallbackContext{},
		point,
	)
	require.NoError(t, err)
	blockMsg, ok := blockResp.(*oleiosfetch.MsgBlock)
	require.True(t, ok)
	require.Equal(t, cbor.RawMessage(blockRaw), blockMsg.BlockRaw)

	o.leiosMu.Lock()
	o.leiosEndorserBlocks = make(map[string]*leiosEndorserBlockData)
	o.leiosMu.Unlock()

	txsResp, err := o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: (1 << 63) | (1 << 62)},
	)
	require.NoError(t, err)
	txsMsg, ok := txsResp.(*oleiosfetch.MsgBlockTxs)
	require.True(t, ok)
	require.Equal(t, txsRaw, txsMsg.TxsRaw)
}

func TestStoreLeiosEndorserBlockRejectsPointHashMismatch(t *testing.T) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRaw(t, 10)
	point.Hash[0] ^= 0xff

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	err := o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		nil,
		leiosStoreAuthoritative,
	)
	require.ErrorContains(
		t,
		err,
		"leios endorser block cache: point hash mismatch",
	)

	_, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.False(t, ok)
}

func TestLeiosEndorserBlockLookupExpiresStaleEntries(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	point, raw := testLeiosEndorserBlockRaw(t, 1)
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(point, raw, nil, leiosStoreAuthoritative),
	)
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)

	o.leiosMu.Lock()
	data.insertedAt = time.Now().Add(-leiosEndorserBlockCacheTTL - time.Second)
	o.leiosMu.Unlock()

	_, ok = o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.False(t, ok)

	o.leiosMu.RLock()
	cacheEntries := len(o.leiosEndorserBlocks)
	o.leiosMu.RUnlock()
	require.Zero(t, cacheEntries)
}

func TestLeiosEndorserBlockCachePrunesExpiredEntries(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	oldPoint, oldRaw := testLeiosEndorserBlockRaw(t, 1)
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			oldPoint,
			oldRaw,
			nil,
			leiosStoreAuthoritative,
		),
	)
	oldData, ok := o.lookupLeiosEndorserBlock(oldPoint.Slot, oldPoint.Hash)
	require.True(t, ok)

	o.leiosMu.Lock()
	oldData.insertedAt = time.Now().
		Add(-leiosEndorserBlockCacheTTL - time.Second)
	o.leiosMu.Unlock()

	newPoint, newRaw := testLeiosEndorserBlockRaw(t, 2)
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			newPoint,
			newRaw,
			nil,
			leiosStoreAuthoritative,
		),
	)

	_, ok = o.lookupLeiosEndorserBlock(oldPoint.Slot, oldPoint.Hash)
	require.False(t, ok)
	_, ok = o.lookupLeiosEndorserBlock(newPoint.Slot, newPoint.Hash)
	require.True(t, ok)
}

func TestLeiosEndorserBlockCachePrunesBySize(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	var lastPoint ocommon.Point
	for idx := range leiosEndorserBlockCacheMaxEntries + 1 {
		point, raw := testLeiosEndorserBlockRaw(t, idx)
		require.NoError(
			t,
			o.storeLeiosEndorserBlock(point, raw, nil, leiosStoreAuthoritative),
		)
		lastPoint = point
	}

	o.leiosMu.RLock()
	cacheEntries := len(o.leiosEndorserBlocks)
	o.leiosMu.RUnlock()
	require.LessOrEqual(t, cacheEntries, leiosEndorserBlockCacheMaxEntries)
	_, ok := o.lookupLeiosEndorserBlock(lastPoint.Slot, lastPoint.Hash)
	require.True(t, ok)
}

// buildDijkstraLeiosBlockRaw assembles a Dijkstra block [header, block_body]
// whose header carries the 12-field Leios extension. The extension elements
// (ext) and three-element block_body (bodyElems) are supplied as raw CBOR.
// The header is assembled directly because DijkstraBlockHeader.MarshalCBOR
// drops the extension for in-process-constructed headers.
func buildDijkstraLeiosBlockRaw(
	t *testing.T,
	slot uint64,
	prevHash []byte,
	ext []cbor.RawMessage,
	bodyElems []cbor.RawMessage,
) cbor.RawMessage {
	t.Helper()
	require.Len(t, bodyElems, 3)
	headerBody := babbage.BabbageBlockHeaderBody{
		Slot:     slot,
		PrevHash: lcommon.NewBlake2b256(prevHash),
		BlockBodyHash: lcommon.NewBlake2b256(
			make([]byte, lcommon.Blake2b256Size),
		),
		VrfKey: make([]byte, 32),
		VrfResult: lcommon.VrfResult{
			Output: make([]byte, 64),
			Proof:  make([]byte, 80),
		},
		OpCert: babbage.BabbageOpCert{
			HotVkey:   make([]byte, 32),
			Signature: make([]byte, 64),
		},
		ProtoVersion: babbage.BabbageProtoVersion{
			Major: gdijkstra.MinProtocolVersionDijkstra,
		},
	}
	bodyCbor, err := cbor.Encode(&headerBody)
	require.NoError(t, err)
	var babbageElems []cbor.RawMessage
	_, err = cbor.Decode(bodyCbor, &babbageElems)
	require.NoError(t, err)
	headerBodyElems := append(babbageElems, ext...)
	headerBody12, err := cbor.Encode(headerBodyElems)
	require.NoError(t, err)
	kesSig, err := cbor.Encode(make([]byte, 448))
	require.NoError(t, err)
	headerRaw, err := cbor.Encode([]cbor.RawMessage{
		cbor.RawMessage(headerBody12), cbor.RawMessage(kesSig),
	})
	require.NoError(t, err)
	blockBodyRaw, err := cbor.Encode(bodyElems)
	require.NoError(t, err)
	blockRaw, err := cbor.Encode([]cbor.RawMessage{
		cbor.RawMessage(headerRaw), cbor.RawMessage(blockBodyRaw),
	})
	require.NoError(t, err)
	return cbor.RawMessage(blockRaw)
}

func testDijkstraCertRBBodyElems(t *testing.T) []cbor.RawMessage {
	t.Helper()
	return []cbor.RawMessage{
		mustCbor(t, []cbor.RawMessage{}), // transactions (empty on a CertRB)
		mustCbor(
			t,
			[]any{[]byte{0x01}, make([]byte, lcommon.LeiosBlsSignatureSize)},
		), // leios_certificate
		mustCbor(t, nil), // peras_certificate
	}
}

// testDijkstraCertRBRaw builds a certifying ranking block: a 12-field header
// with leios_certified=true and no announcement, empty transaction segments,
// and a leios_certificate.
func testDijkstraCertRBRaw(
	t *testing.T,
	slot uint64,
	prevHash []byte,
) cbor.RawMessage {
	t.Helper()
	ext := []cbor.RawMessage{mustCbor(t, true), mustCbor(t, nil)}
	return buildDijkstraLeiosBlockRaw(
		t, slot, prevHash, ext, testDijkstraCertRBBodyElems(t),
	)
}

func testDijkstraTx(t *testing.T, seed byte) cbor.RawMessage {
	t.Helper()
	return testDijkstraTxIndex(t, int(seed))
}

func testDijkstraTxIndex(t *testing.T, index int) cbor.RawMessage {
	t.Helper()
	// A complete Dijkstra block_transaction:
	// [body, witness_set, aux, is_valid].
	tx, err := dijkstraTestTx(index)
	require.NoError(t, err)
	return tx
}

func dijkstraTestTx(index int) (cbor.RawMessage, error) {
	txHash := make([]byte, lcommon.Blake2b256Size)
	txHash[0] = byte(index)
	body, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{[]any{txHash, uint64(0)}}},
		1: []any{[]any{append([]byte{0x61}, make([]byte, 28)...), uint64(1000000)}},
		2: 100_000 + uint64(index),
	})
	if err != nil {
		return nil, err
	}
	witnesses, err := cbor.Encode(map[uint]any{})
	if err != nil {
		return nil, err
	}
	valid, err := cbor.Encode(true)
	if err != nil {
		return nil, err
	}
	auxiliaryData, err := cbor.Encode(nil)
	if err != nil {
		return nil, err
	}
	encoded, err := cbor.Encode([]cbor.RawMessage{
		body, witnesses, auxiliaryData, valid,
	})
	return cbor.RawMessage(encoded), err
}

func testDijkstraBlockTx(t *testing.T, seed byte) cbor.RawMessage {
	t.Helper()
	return testDijkstraTx(t, seed)
}

func testLeiosManifestTx(
	t *testing.T,
	seed byte,
) (cbor.RawMessage, lcommon.LeiosTransactionReference) {
	t.Helper()
	return testLeiosManifestTxIndex(t, int(seed))
}

func testLeiosManifestTxIndex(
	t *testing.T,
	index int,
) (cbor.RawMessage, lcommon.LeiosTransactionReference) {
	t.Helper()
	txCbor := testDijkstraTxIndex(t, index)
	var txElems []cbor.RawMessage
	bytesRead, err := cbor.Decode(txCbor, &txElems)
	require.NoError(t, err)
	require.Equal(t, len(txCbor), bytesRead)
	require.NotEmpty(t, txElems)
	// Test fixture is small, so the length fits in uint32.
	txSize := uint32(len(txCbor)) //nolint:gosec // G115
	return txCbor, lcommon.LeiosTransactionReference{
		TransactionHash: lcommon.Blake2b256Hash(txCbor),
		TransactionSize: txSize,
	}
}

func TestValidateLeiosEndorserBlockTxsBindsManifestOrder(t *testing.T) {
	t.Parallel()

	tx1, ref1 := testLeiosManifestTx(t, 1)
	tx2, ref2 := testLeiosManifestTx(t, 2)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref1, ref2},
	}.MarshalCBOR()
	require.NoError(t, err)

	require.NoError(t, validateLeiosEndorserBlockTxs(
		manifestRaw,
		[]cbor.RawMessage{tx1, tx2},
	))

	for name, txs := range map[string][]cbor.RawMessage{
		"substituted": {tx2, tx2},
		"reordered":   {tx2, tx1},
	} {
		t.Run(name, func(t *testing.T) {
			err := validateLeiosEndorserBlockTxs(manifestRaw, txs)
			require.ErrorContains(t, err, "endorser tx 0 hash mismatch")
		})
	}
}

func TestValidateLeiosEndorserBlockTxsRejectsMalformedManifest(t *testing.T) {
	t.Parallel()

	tx, ref := testLeiosManifestTx(t, 1)
	hashRaw, err := cbor.Encode(ref.TransactionHash)
	require.NoError(t, err)
	sizeRaw, err := cbor.Encode(uint16(ref.TransactionSize))
	require.NoError(t, err)

	duplicateManifest := append([]byte{0x81, 0xa2}, hashRaw...)
	duplicateManifest = append(duplicateManifest, sizeRaw...)
	duplicateManifest = append(duplicateManifest, hashRaw...)
	duplicateManifest = append(duplicateManifest, sizeRaw...)
	zeroSizeManifest := append([]byte{0x81, 0xa1}, hashRaw...)
	zeroSizeManifest = append(zeroSizeManifest, 0x00)

	for name, manifest := range map[string][]byte{
		"missing references":   {0x81, 0xa0},
		"duplicate references": duplicateManifest,
		"zero reference size":  zeroSizeManifest,
	} {
		t.Run(name, func(t *testing.T) {
			err := validateLeiosEndorserBlockTxs(
				manifest,
				[]cbor.RawMessage{tx},
			)
			require.Error(t, err)
		})
	}
}

func TestValidateLeiosEndorserBlockTxsRejectsWrongSizeAndMalformedBody(
	t *testing.T,
) {
	t.Parallel()

	tx, ref := testLeiosManifestTx(t, 1)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)

	tests := map[string]cbor.RawMessage{
		"wrong size":     append(cbor.RawMessage(nil), tx...),
		"malformed body": {0xff},
		"trailing bytes": append(append(cbor.RawMessage(nil), tx...), 0x00),
	}
	for name, candidate := range tests {
		t.Run(name, func(t *testing.T) {
			manifest := manifestRaw
			candidateRef := ref
			if name == "wrong size" {
				candidateRef.TransactionSize++
				manifest, err = lcommon.LeiosEndorserBlock{
					TransactionReferences: []lcommon.LeiosTransactionReference{
						candidateRef,
					},
				}.MarshalCBOR()
				require.NoError(t, err)
			}
			require.Error(
				t,
				validateLeiosEndorserBlockTxs(
					manifest,
					[]cbor.RawMessage{candidate},
				),
			)
		})
	}
}

func TestStoreLeiosEndorserBlockRejectsMalformedCompleteBodyBeforePublication(
	t *testing.T,
) {
	t.Parallel()

	txRaw := cbor.RawMessage{0x82, 0xa0, 0xa0}
	blockRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		77,
		lcommon.Blake2b256Hash(blockRaw).Bytes(),
	)
	o := newTestOuroborosWithLeiosDB(t)
	o.leiosEBLog.registerConn("relay", nil, nil)

	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		nil,
		leiosStorePeerOffered,
	))
	publish := o.bindLeiosEndorserBlockSlot(point.Hash, point.Slot)
	require.NotNil(t, publish)
	publish()
	manifestOffer, _ := o.leiosEBLog.next("relay")
	require.Nil(t, manifestOffer, "incomplete or malformed closures must not be advertised")

	waitCtx, cancel := context.WithCancel(t.Context())
	ready := make(chan bool, 1)
	go func() {
		ready <- o.waitForLeiosEndorserClosure(
			waitCtx,
			point.Slot,
			point.Hash,
		)
	}()
	testutil.WaitForCondition(
		t,
		func() bool {
			o.leiosMu.RLock()
			defer o.leiosMu.RUnlock()
			return len(o.leiosClosureWaiters[leiosBlockKey(
				point.Slot,
				point.Hash,
			)]) == 1
		},
		testutil.AsyncWait,
		"closure waiter to register",
	)

	err = o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStorePeerOffered,
	)
	require.ErrorContains(t, err, "decode endorser tx 0")
	// Signalling closure readiness wakes and deregisters every waiter, so a
	// waiter still registered after the store returned was never signalled.
	o.leiosMu.RLock()
	waiters := len(o.leiosClosureWaiters[leiosBlockKey(point.Slot, point.Hash)])
	o.leiosMu.RUnlock()
	require.Equal(t, 1, waiters,
		"malformed transaction must not signal closure readiness")
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.False(t, data.completeTxCache())
	relayOffer, _ := o.leiosEBLog.next("relay")
	require.Nil(t, relayOffer)

	cancel()
	require.False(t, testutil.RequireReceive(
		t,
		ready,
		testutil.AsyncWait,
		"closure waiter cancellation",
	))
	_, err = o.leiosDatabase().GetLeiosEBTxs(point.Hash, point.Slot)
	require.Error(t, err)
}

type manifestTxRequester struct {
	txs []cbor.RawMessage
}

func (r manifestTxRequester) BlockTxsRequest(
	_ context.Context,
	point ocommon.Point,
	bitmaps map[uint16]uint64,
) (protocol.Message, error) {
	indices := leiosBitmapTxIndices(bitmaps)
	txs := make([]cbor.RawMessage, 0, len(indices))
	for _, index := range indices {
		if index >= 0 && index < len(r.txs) {
			txs = append(txs, r.txs[index])
		}
	}
	return oleiosfetch.NewMsgBlockTxs(txs), nil
}

type recordingManifestTxRequester struct {
	txs       []cbor.RawMessage
	requested []int
}

func (r *recordingManifestTxRequester) BlockTxsRequest(
	_ context.Context,
	point ocommon.Point,
	bitmaps map[uint16]uint64,
) (protocol.Message, error) {
	indices := leiosBitmapTxIndices(bitmaps)
	r.requested = append(r.requested, indices...)
	txs := make([]cbor.RawMessage, 0, len(indices))
	for _, index := range indices {
		if index >= 0 && index < len(r.txs) {
			txs = append(txs, r.txs[index])
		}
	}
	return oleiosfetch.NewMsgBlockTxs(txs), nil
}

func TestFetchLeiosEbTxsBatchedRefetchesMismatchedRetainedPartial(
	t *testing.T,
) {
	t.Parallel()

	tx1, ref1 := testLeiosManifestTx(t, 1)
	tx2, ref2 := testLeiosManifestTx(t, 2)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref1, ref2},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(123, lcommon.Blake2b256Hash(manifestRaw).Bytes())
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			manifestRaw,
			nil,
			leiosStoreAuthoritative,
		),
	)

	// Seed index 0 with the body for index 1. A resumed fetch must discard it
	// before computing its request bitmap, then replace it in the retained set.
	o.retainLeiosPartialTxs(
		point.Slot,
		point.Hash,
		[]cbor.RawMessage{tx2, nil},
		nil,
	)
	requester := &recordingManifestTxRequester{
		txs: []cbor.RawMessage{tx1, tx2},
	}
	txs, err := o.fetchLeiosEbTxsBatched(requester, point, 2, manifestRaw)
	require.NoError(t, err)
	require.Contains(t, requester.requested, 0)
	require.NoError(t, validateLeiosEndorserBlockTxs(manifestRaw, txs))

	cached, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.Equal(t, 2, cached.partialTxCount())
	require.NoError(t, validateLeiosEndorserBlockTxs(
		manifestRaw,
		leiosCollectTxs(cached.partialTxs),
	))
}

func TestValidatedLeiosFetchRejectsMismatchBeforePartialRetention(
	t *testing.T,
) {
	t.Parallel()

	tx1, ref1 := testLeiosManifestTx(t, 1)
	tx2, ref2 := testLeiosManifestTx(t, 2)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref1, ref2},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		123,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	o := newOuroboros(OuroborosConfig{})
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			manifestRaw,
			nil,
			leiosStoreAuthoritative,
		),
	)

	_, err = o.fetchLeiosEbTxsBatched(
		manifestTxRequester{txs: []cbor.RawMessage{tx2, tx1}},
		point,
		2,
		manifestRaw,
	)
	require.ErrorContains(t, err, "endorser tx 0 hash mismatch")
	cached, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.False(t, cached.completeTxCache())
	require.Zero(t, cached.partialTxCount())

	txs, err := o.fetchLeiosEbTxsBatched(
		manifestTxRequester{txs: []cbor.RawMessage{tx1, tx2}},
		point,
		2,
		manifestRaw,
	)
	require.NoError(t, err)
	require.NoError(t, validateLeiosEndorserBlockTxs(manifestRaw, txs))
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			manifestRaw,
			txs,
			leiosStoreAuthoritative,
		),
	)
	cached, ok = o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.True(t, cached.completeTxCache())
}

func TestLoadLeiosEBFromDBRejectsTransactionsThatMismatchManifest(
	t *testing.T,
) {
	t.Parallel()

	_, ref := testLeiosManifestTx(t, 1)
	mismatchedTx, _ := testLeiosManifestTx(t, 2)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		123,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	o := newTestOuroborosWithLeiosDB(t)
	db := o.leiosDatabase()
	require.NotNil(t, db)
	require.NoError(t, db.SetLeiosEB(
		point.Slot,
		point.Hash,
		manifestRaw,
		[]cbor.RawMessage{mismatchedTx},
	))

	cached, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok, "the valid manifest should remain available")
	require.False(
		t,
		cached.completeTxCache(),
		"mismatched persisted transactions must be refetched",
	)
	require.Empty(t, cached.txsRaw)
}

func TestLoadLeiosEBFromDBRejectsMalformedCompleteTransactions(
	t *testing.T,
) {
	t.Parallel()

	malformedTx := cbor.RawMessage{0x82, 0xa0, 0xa0}
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(malformedTx),
			TransactionSize: uint32(len(malformedTx)),
		}},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(
		124,
		lcommon.Blake2b256Hash(manifestRaw).Bytes(),
	)
	o := newTestOuroborosWithLeiosDB(t)
	db := o.leiosDatabase()
	require.NotNil(t, db)
	require.NoError(t, db.SetLeiosEB(
		point.Slot,
		point.Hash,
		manifestRaw,
		[]cbor.RawMessage{malformedTx},
	))
	o.leiosEBLog.registerConn("relay", nil, nil)

	cached, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok, "the valid manifest should remain available")
	require.False(t, cached.completeTxCache())
	require.Empty(t, cached.txsRaw)
	_, ok = o.EndorserBlockTxsByHash(point.Hash, point.Slot)
	require.False(t, ok)

	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		manifestRaw,
		nil,
		leiosStorePeerOffered,
	))
	manifestOffer, _ := o.leiosEBLog.next("relay")
	require.Nil(t, manifestOffer, "incomplete or malformed closures must not be advertised")
	relayOffer, _ := o.leiosEBLog.next("relay")
	require.Nil(t, relayOffer, "malformed persisted transactions must not be relayed")
}

func TestSpliceEndorserTxsIntoDijkstraBlockFillsCertRB(t *testing.T) {
	t.Parallel()

	certRB := testDijkstraCertRBRaw(
		t,
		100,
		make([]byte, lcommon.Blake2b256Size),
	)
	// Endorser-block transaction bytes use the mempool transaction order,
	// where is_valid precedes auxiliary_data. The served Dijkstra block uses
	// the block transaction order, where auxiliary_data precedes is_valid.
	ebTxs := make([]cbor.RawMessage, 0, 2)
	wantBlockTxs := make([][]byte, 0, 2)
	for seed := byte(1); seed <= 2; seed++ {
		ebTxs = append(ebTxs, testDijkstraTx(t, seed))
		wantBlockTxs = append(
			wantBlockTxs,
			[]byte(testDijkstraBlockTx(t, seed)),
		)
	}

	merged, err := spliceEndorserTxsIntoDijkstraBlock(certRB, ebTxs)
	require.NoError(t, err)

	// The header is preserved byte-for-byte so the served block's hash is
	// unchanged.
	origTop := make([]cbor.RawMessage, 0)
	mergedTop := make([]cbor.RawMessage, 0)
	_, err = cbor.Decode(certRB, &origTop)
	require.NoError(t, err)
	_, err = cbor.Decode(merged, &mergedTop)
	require.NoError(t, err)
	require.Len(t, origTop, 2)
	require.Len(t, mergedTop, 2)
	require.Equal(t, []byte(origTop[0]), []byte(mergedTop[0]))

	// The transaction segment now holds the endorser block's transactions; the
	// The peras segment is preserved and the certificate is cleared.
	origBody := make([]cbor.RawMessage, 0)
	mergedBody := make([]cbor.RawMessage, 0)
	_, err = cbor.Decode(origTop[1], &origBody)
	require.NoError(t, err)
	_, err = cbor.Decode(mergedTop[1], &mergedBody)
	require.NoError(t, err)
	require.Len(t, origBody, 3)
	require.Len(t, mergedBody, 3)
	require.Equal(t, []byte(origBody[2]), []byte(mergedBody[2]))
	// The certificate segment is cleared, not preserved: CIP-0164 forbids a
	// body carrying both a certificate and transactions.
	require.NotEqual(t, []byte(origBody[1]), []byte(mergedBody[1]))
	var mergedCert any
	_, err = cbor.Decode(mergedBody[1], &mergedCert)
	require.NoError(t, err)
	require.Nil(t, mergedCert)

	var mergedTxs []cbor.RawMessage
	_, err = cbor.Decode(mergedBody[0], &mergedTxs)
	require.NoError(t, err)
	require.Len(t, mergedTxs, 2)
	require.Equal(t, wantBlockTxs[0], []byte(mergedTxs[0]))
	require.Equal(t, wantBlockTxs[1], []byte(mergedTxs[1]))

	// The merged block deliberately has a stale body hash: the preserved header
	// still commits to the original empty body, so a full parse (which verifies
	// the body hash) rejects it. This is why the merge is node-to-client only,
	// where clients trust the node and do not re-verify the body hash.
	_, err = gdijkstra.NewDijkstraBlockFromCbor(merged)
	require.ErrorContains(t, err, "body hash")

	// The stale body hash must be the ONLY thing standing between a client and
	// the merged block. gouroboros raises the CIP-0164
	// certificate-or-transactions violation inside
	// DijkstraBlockBody.UnmarshalCBOR, where no VerifyConfig Skip field reaches
	// it, so a body carrying both would be undecodable rather than merely
	// body-hash-stale and no client could read what the node serves.
	decoded, err := gdijkstra.NewDijkstraBlockFromCbor(
		merged,
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	require.NoError(t, err)
	require.Len(t, decoded.Transactions(), 2)
}

func TestSpliceEndorserTxsKeepsIsValidFlag(t *testing.T) {
	t.Parallel()

	body := mustCbor(t, []any{uint64(1)})
	witnesses := mustCbor(t, map[uint]any{})
	auxiliaryData := mustCbor(t, map[uint]any{0: []byte{0x01}})
	certRB := testDijkstraCertRBRaw(
		t,
		100,
		make([]byte, lcommon.Blake2b256Size),
	)

	for _, isValid := range []bool{true, false} {
		blockTx := mustCbor(t, []cbor.RawMessage{
			body, witnesses, auxiliaryData, mustCbor(t, isValid),
		})
		merged, err := spliceEndorserTxsIntoDijkstraBlock(
			certRB,
			[]cbor.RawMessage{blockTx},
		)
		require.NoError(t, err)

		var top []cbor.RawMessage
		_, err = cbor.Decode(merged, &top)
		require.NoError(t, err)
		var blockBody []cbor.RawMessage
		_, err = cbor.Decode(top[1], &blockBody)
		require.NoError(t, err)
		var transactions []cbor.RawMessage
		_, err = cbor.Decode(blockBody[0], &transactions)
		require.NoError(t, err)
		require.Equal(t, []cbor.RawMessage{blockTx}, transactions)
	}
}

func TestSpliceEndorserTxsRejectsBlockWithExistingTxs(t *testing.T) {
	t.Parallel()

	ext := []cbor.RawMessage{mustCbor(t, true), mustCbor(t, nil)}
	body := testDijkstraCertRBBodyElems(t)
	body[0] = mustCbor(t, []cbor.RawMessage{testDijkstraBlockTx(t, 9)}) // non-empty
	block := buildDijkstraLeiosBlockRaw(
		t, 101, make([]byte, lcommon.Blake2b256Size), ext, body,
	)
	_, err := spliceEndorserTxsIntoDijkstraBlock(
		block, []cbor.RawMessage{testDijkstraTx(t, 1)},
	)
	require.Error(t, err)
}

func TestSpliceEndorserTxsRejectsWrongShape(t *testing.T) {
	t.Parallel()

	// A three-element top-level array is not a Dijkstra [header, block_body].
	notADijkstraBlock := mustCbor(t, []cbor.RawMessage{
		mustCbor(t, 1), mustCbor(t, 2), mustCbor(t, 3),
	})
	_, err := spliceEndorserTxsIntoDijkstraBlock(notADijkstraBlock, nil)
	require.Error(t, err)
}

func TestLeiosAnnouncementFromBlockCbor(t *testing.T) {
	t.Parallel()

	ebHash := make([]byte, lcommon.Blake2b256Size)
	ebHash[0] = 0xAB
	announcement := mustCbor(t, []any{ebHash, uint64(4096)})
	ext := []cbor.RawMessage{mustCbor(t, false), announcement}
	announcing := buildDijkstraLeiosBlockRaw(
		t, 50, make([]byte, lcommon.Blake2b256Size), ext,
		testDijkstraCertRBBodyElems(t),
	)
	got, ok := leiosAnnouncementFromBlockCbor(announcing)
	require.True(t, ok)
	require.Equal(t, ebHash, got.Bytes())

	// A certificate-only RB announces nothing.
	certRB := testDijkstraCertRBRaw(t, 51, make([]byte, lcommon.Blake2b256Size))
	_, ok = leiosAnnouncementFromBlockCbor(certRB)
	require.False(t, ok)

	// prototype-2026w29 also permits a CertRB to announce a new EB. The
	// announcement parser returns that current EB; certified-closure resolution
	// independently follows the parent block.
	combined := buildDijkstraLeiosBlockRaw(
		t,
		52,
		make([]byte, lcommon.Blake2b256Size),
		[]cbor.RawMessage{mustCbor(t, true), announcement},
		testDijkstraCertRBBodyElems(t),
	)
	got, ok = leiosAnnouncementFromBlockCbor(combined)
	require.True(t, ok)
	require.Equal(t, ebHash, got.Bytes())
}

func TestCertifiedEndorserBlockHashTriState(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})

	// A non-certifying Dijkstra block is not a CertRB: certified=false.
	_, blockRaw := testDijkstraBlockRaw(t, 1)
	_, _, certified, resolved := o.certifiedEndorserBlockHash(
		context.Background(),
		blockRaw,
	)
	require.False(t, certified)
	require.False(t, resolved)

	// A CertRB whose parent announcement cannot be resolved (no ledger state)
	// must report certified=true, resolved=false so the caller disconnects
	// instead of downgrading a certified block to the raw serve path.
	certRB := testDijkstraCertRBRaw(t, 2, make([]byte, lcommon.Blake2b256Size))
	_, _, certified, resolved = o.certifiedEndorserBlockHash(
		context.Background(),
		certRB,
	)
	require.True(t, certified)
	require.False(t, resolved)
}

// A certified ranking block whose endorser reference cannot be resolved (parent
// missing / no announcement) must never be downgraded to the raw serve path; it
// returns an error so the caller closes the connection.
func TestServeLeiosRankingBlockCborDisconnectsOnUnresolvedCertifiedBlock(
	t *testing.T,
) {
	t.Parallel()

	// No ledger state, so a CertRB's parent announcement cannot be resolved.
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	certRB := testDijkstraCertRBRaw(t, 5, make([]byte, lcommon.Blake2b256Size))
	block := models.Block{Cbor: certRB, Slot: 5, Hash: []byte{0x05}}

	got, err := o.serveLeiosRankingBlockCbor(block, gouroboros.ConnectionId{}, nil)
	require.Error(t, err)
	require.ErrorIs(t, err, errLeiosClosureUnresolved)
	require.Nil(t, got)
	// It must not have fallen through to serving the raw certified block.
	require.NotEqual(t, []byte(certRB), got)
}

func TestServeLeiosRankingBlockCborServesRawForNonCertifiedBlock(t *testing.T) {
	t.Parallel()

	// A non-certifying Dijkstra block is served unchanged.
	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	_, blockRaw := testDijkstraBlockRaw(t, 6)
	block := models.Block{Cbor: blockRaw, Slot: 6, Hash: []byte{0x06}}

	got, err := o.serveLeiosRankingBlockCbor(block, gouroboros.ConnectionId{}, nil)
	require.NoError(t, err)
	require.Equal(t, []byte(blockRaw), got)
}

func TestWaitForLeiosEndorserClosureReturnsWhenAlreadyCached(t *testing.T) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRaw(t, 10)

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			[]cbor.RawMessage{testDijkstraTx(t, 0)},
			leiosStoreAuthoritative,
		),
	)

	ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
	defer cancel()
	require.True(t, o.waitForLeiosEndorserClosure(ctx, point.Slot, point.Hash))
}

func TestWaitForLeiosEndorserClosureWakesOnStore(t *testing.T) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRaw(t, 11)

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	result := make(chan bool, 1)
	go func() {
		result <- o.waitForLeiosEndorserClosure(
			t.Context(),
			point.Slot,
			point.Hash,
		)
	}()

	// Register the waiter before storing so the store exercises the
	// wake-on-signal path rather than the already-cached fast path.
	testutil.WaitForCondition(
		t,
		func() bool {
			o.leiosMu.RLock()
			defer o.leiosMu.RUnlock()
			return len(
				o.leiosClosureWaiters[leiosBlockKey(point.Slot, point.Hash)],
			) > 0
		},
		testutil.AsyncWait,
		"closure waiter to register",
	)

	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			[]cbor.RawMessage{testDijkstraTx(t, 0)},
			leiosStoreAuthoritative,
		),
	)

	require.True(
		t,
		testutil.RequireReceive(
			t,
			result,
			testutil.AsyncWait,
			"closure wait to resolve after store",
		),
	)
}

func TestWaitForLeiosEndorserClosureTimesOutAndCleansUp(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	ebHash := make([]byte, lcommon.Blake2b256Size)
	ebHash[0] = 0xbb

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, o.waitForLeiosEndorserClosure(ctx, 999, ebHash))

	o.leiosMu.RLock()
	waiters := len(o.leiosClosureWaiters)
	o.leiosMu.RUnlock()
	require.Zero(t, waiters)
}

func TestValidateLeiosEndorserBlockForHeaderWaitsForRemoteBody(t *testing.T) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	ref := lcommon.LeiosTransactionReference{
		TransactionHash: lcommon.Blake2b256Hash(txRaw),
		TransactionSize: uint32(len(txRaw)),
	}
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(71, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)

	validationStarted := make(chan struct{})
	finishValidation := make(chan struct{})
	releaseValidation := sync.OnceFunc(func() { close(finishValidation) })
	validationLedger := &fakeLeiosAnnouncementLedger{
		txValidationFunc: func(ctx context.Context, _ gledger.BlockHeader) error {
			close(validationStarted)
			select {
			case <-finishValidation:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Second,
	})
	defer func() { require.NoError(t, o.Close()) }()
	defer releaseValidation()
	votes := &fakeLeiosVoteHandler{}
	o.leiosVotes = votes
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		nil,
		leiosStorePeerOffered,
	))

	result := make(chan error, 1)
	go func() {
		result <- o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		)
	}()
	testutil.WaitForCondition(t, func() bool {
		o.leiosMu.RLock()
		defer o.leiosMu.RUnlock()
		return len(o.leiosClosureWaiters[leiosBlockKey(
			point.Slot,
			point.Hash,
		)]) == 1
	}, testutil.AsyncWait, "header validation to wait for the remote transaction body")
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStorePeerOffered,
	))
	testutil.RequireReceive(
		t, validationStarted, testutil.AsyncWait, "endorser validation is pending",
	)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err = o.ValidateAvailableLeiosEndorserBlockForHeader(
		ctx, header, ledger.LeiosEndorserBlockBasisHash(header),
	)
	require.ErrorContains(t, err, "endorser validation is pending")
	releaseValidation()
	require.NoError(t, testutil.RequireReceive(
		t,
		result,
		testutil.AsyncWait,
		"remote endorser validation",
	))
	require.Equal(t, 1, validationLedger.txValidated)
	require.NoError(t, o.ValidateAvailableLeiosEndorserBlockForHeader(
		t.Context(), header, ledger.LeiosEndorserBlockBasisHash(header),
	))
	require.Eventually(t, func() bool {
		votes.mu.Lock()
		defer votes.mu.Unlock()
		return len(votes.ebs) == 1
	}, testutil.AsyncWait, time.Millisecond)
}

func TestValidateLeiosEndorserBlockForHeaderKeepsCallerValidationBudget(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(72, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)

	// The caller's context has no deadline, so a deadline here can only be
	// the tail budget that bounds the closure wait.
	validationLedger := &fakeLeiosAnnouncementLedger{
		txValidationFunc: func(ctx context.Context, _ gledger.BlockHeader) error {
			if deadline, ok := ctx.Deadline(); ok {
				return fmt.Errorf(
					"validation inherited the tail-budget deadline %v",
					deadline,
				)
			}
			return ctx.Err()
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  testutil.AsyncWait,
	})
	defer func() { require.NoError(t, o.Close()) }()
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStorePeerOffered,
	))

	require.NoError(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		),
	)
	require.Equal(t, 1, validationLedger.txValidated)
}

func TestValidateLeiosEndorserBlockForHeaderAcceptsForgedGenesisParent(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(0, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	var headerTop []cbor.RawMessage
	_, err = cbor.Decode(headerRaw, &headerTop)
	require.NoError(t, err)
	var headerBody []cbor.RawMessage
	_, err = cbor.Decode(headerTop[0], &headerBody)
	require.NoError(t, err)
	headerBody[0] = mustCbor(t, uint64(0))
	headerBody[2] = cbor.RawMessage{0xf6}
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err = cbor.Encode(headerTop)
	require.NoError(t, err)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	require.Zero(t, header.PrevHash())

	validationLedger := &fakeLeiosAnnouncementLedger{}
	o := newTestOuroborosWithLeiosDB(t)
	o.leiosAnnouncementLedger = validationLedger
	installTestLedger(o, newTestLedgerState(t))
	defer func() { require.NoError(t, o.Close()) }()
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStoreAuthoritative,
	))

	tipHash := make([]byte, lcommon.Blake2b256Size)
	tipHash[0] = 1
	setTestLedgerTip(t, o, ochainsync.Tip{
		Point: ocommon.NewPoint(1, tipHash),
	})
	require.ErrorIs(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosValidationParentHash(header),
		),
		ledger.ErrLeiosValidationParentUnavailable,
	)
	setTestLedgerTip(t, o, ochainsync.Tip{})
	require.NoError(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosValidationParentHash(header),
		),
	)
	require.Equal(t, 1, validationLedger.txValidated)
}

func TestValidateLeiosEndorserBlockForHeaderRejectsNonOriginParentMismatch(
	t *testing.T,
) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRaw(t, 72)
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	var headerTop []cbor.RawMessage
	_, err := cbor.Decode(headerRaw, &headerTop)
	require.NoError(t, err)
	var headerBody []cbor.RawMessage
	_, err = cbor.Decode(headerTop[0], &headerBody)
	require.NoError(t, err)
	headerBody[0] = mustCbor(t, uint64(1))
	headerBody[2] = mustCbor(t, make([]byte, lcommon.Blake2b256Size))
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err = cbor.Encode(headerTop)
	require.NoError(t, err)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)

	o := newTestOuroborosWithLeiosDB(t)
	o.leiosAnnouncementLedger = &fakeLeiosAnnouncementLedger{}
	defer func() { require.NoError(t, o.Close()) }()

	require.ErrorIs(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		),
		ledger.ErrLeiosValidationParentUnavailable,
	)
}

func TestValidateLeiosEndorserBlockForHeaderBindsBodyArrivingAfterWait(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(72, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	validationLedger := &fakeLeiosAnnouncementLedger{}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Second,
	})
	defer func() { require.NoError(t, o.Close()) }()
	votes := &fakeLeiosVoteHandler{}
	o.leiosVotes = votes

	result := make(chan error, 1)
	go func() {
		result <- o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		)
	}()
	key := leiosBlockKey(point.Slot, point.Hash)
	testutil.WaitForCondition(t, func() bool {
		o.leiosMu.RLock()
		defer o.leiosMu.RUnlock()
		return len(o.leiosClosureWaiters[key]) == 1 &&
			len(o.leiosSelectedHeaders[key]) == 1
	}, testutil.AsyncWait, "selected header authority and closure waiter")
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStorePeerOffered,
	))
	require.NoError(t, testutil.RequireReceive(
		t,
		result,
		testutil.AsyncWait,
		"late complete body validation",
	))
	require.Equal(t, 1, validationLedger.txValidated)
	require.Eventually(t, func() bool {
		votes.mu.Lock()
		defer votes.mu.Unlock()
		return len(votes.ebs) == 1
	}, testutil.AsyncWait, time.Millisecond)
	o.leiosMu.RLock()
	require.Empty(t, o.leiosSelectedHeaders[key])
	o.leiosMu.RUnlock()
}

func TestSelectedLeiosHeaderAuthoritySeparatesDistinctRawHeaders(t *testing.T) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRaw(t, 78)
	headerRawA := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	var headerTop []cbor.RawMessage
	_, err := cbor.Decode(headerRawA, &headerTop)
	require.NoError(t, err)
	var signature []byte
	_, err = cbor.Decode(headerTop[1], &signature)
	require.NoError(t, err)
	require.NotEmpty(t, signature)
	signature[0] ^= 0xff
	headerTop[1], err = cbor.Encode(signature)
	require.NoError(t, err)
	headerRawB, err := cbor.Encode(headerTop)
	require.NoError(t, err)
	require.NotEqual(t, headerRawA, headerRawB)
	headerA, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRawA)
	require.NoError(t, err)
	headerB, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRawB)
	require.NoError(t, err)
	require.NotEqual(t, headerA.Cbor(), headerB.Cbor())
	require.Equal(t, headerA.PrevHash(), headerB.PrevHash())
	require.Equal(t, headerA.SlotNumber(), headerB.SlotNumber())

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	defer func() { require.NoError(t, o.Close()) }()
	releaseA, err := o.retainSelectedLeiosHeader(headerA)
	require.NoError(t, err)
	releaseB, err := o.retainSelectedLeiosHeader(headerB)
	require.NoError(t, err)
	key := leiosBlockKey(point.Slot, point.Hash)
	parentKey := string(ledger.LeiosValidationParentHash(headerA))
	o.leiosMu.RLock()
	require.Len(t, o.leiosSelectedHeaders[key][parentKey], 2)
	o.leiosMu.RUnlock()

	var releases sync.WaitGroup
	releases.Add(2)
	go func() {
		defer releases.Done()
		releaseA()
	}()
	go func() {
		defer releases.Done()
		releaseB()
	}()
	releases.Wait()
	o.leiosMu.RLock()
	require.Empty(t, o.leiosSelectedHeaders[key])
	o.leiosMu.RUnlock()
}

func TestValidateLeiosEndorserBlockForHeaderMissingBodyFailsClosed(t *testing.T,
) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRaw(t, 73)
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: &fakeLeiosAnnouncementLedger{},
		LeiosTxFetchTailBudget:  20 * time.Millisecond,
	})
	defer func() { require.NoError(t, o.Close()) }()
	votes := &fakeLeiosVoteHandler{}
	o.leiosVotes = votes
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		nil,
		leiosStorePeerOffered,
	))

	err = o.ValidateLeiosEndorserBlockForHeader(
		t.Context(),
		header,
		ledger.LeiosEndorserBlockBasisHash(header),
	)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, votes.ebs)
	o.leiosMu.RLock()
	waiters := len(o.leiosClosureWaiters)
	o.leiosMu.RUnlock()
	require.Zero(t, waiters)
}

func TestValidateAvailableLeiosEndorserBlockForHeaderDoesNotWait(t *testing.T) {
	t.Parallel()
	point, blockRaw := testLeiosEndorserBlockRaw(t, 76)
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	validationLedger := &fakeLeiosAnnouncementLedger{}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Minute,
	})
	defer func() { require.NoError(t, o.Close()) }()
	require.NoError(t, o.storeLeiosEndorserBlock(
		point, blockRaw, nil, leiosStorePeerOffered,
	))

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err = o.ValidateAvailableLeiosEndorserBlockForHeader(
		ctx, header, ledger.LeiosEndorserBlockBasisHash(header),
	)
	require.ErrorContains(t, err, "closure not yet available")
	require.Zero(t, validationLedger.txValidated)
}

func TestValidateAvailableLeiosEndorserBlockForHeaderDefersVerdict(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		cachedStatus  uint8
		validationErr error
	}{
		{name: "unknown", cachedStatus: leiosEBValidationUnknown},
		{
			name:          "valid for another basis",
			cachedStatus:  leiosEBValidationValid,
			validationErr: ledger.ErrInvalidLeiosEndorserBlockTransactions,
		},
		{
			name:         "invalid for another basis",
			cachedStatus: leiosEBValidationInvalid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			key, data := testLeiosValidationEntry(t, 77, 0)
			header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(
				data.announcementHeaderRaw,
			)
			require.NoError(t, err)
			basis := ledger.LeiosEndorserBlockBasisHash(header)
			// The apply callback has the selected header even when the
			// lookup has no peer announcement bound to its cached bytes.
			data.announcementHeaderRaw = nil
			data.insertedAt = time.Now()
			data.semanticValidationStatus = tc.cachedStatus
			otherBasis := lcommon.Blake2b256Hash([]byte("other basis"))
			data.semanticValidationParent = otherBasis.Bytes()

			validated := make(chan lcommon.Blake2b256, 1)
			validationLedger := &fakeLeiosAnnouncementLedger{
				txValidationFunc: func(
					_ context.Context, header gledger.BlockHeader,
				) error {
					validated <- header.Hash()
					return tc.validationErr
				},
			}
			o := newOuroboros(OuroborosConfig{
				EnableLeios:             true,
				LeiosAnnouncementLedger: validationLedger,
				LeiosTxFetchTailBudget:  time.Minute,
			})
			defer func() { require.NoError(t, o.Close()) }()
			o.leiosEndorserBlocks[key] = data

			err = o.ValidateAvailableLeiosEndorserBlockForHeader(
				t.Context(), header, basis,
			)
			require.ErrorContains(t, err, "validation not yet available")
			require.Equal(t, header.Hash(), testutil.RequireReceive(
				t, validated, testutil.AsyncWait, "background validation of selected header",
			))
			o.leiosValidationWG.Wait()

			err = o.ValidateAvailableLeiosEndorserBlockForHeader(
				t.Context(), header, basis,
			)
			if tc.validationErr != nil {
				require.ErrorIs(t, err, tc.validationErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 1, validationLedger.txValidated)
		})
	}
}

func TestValidateAvailableLeiosEndorserBlockForHeaderKeepsSelectedBasis(
	t *testing.T,
) {
	t.Parallel()

	key, data := testLeiosValidationEntry(t, 77, 0)
	data.insertedAt = time.Now()
	oldHeaderRaw := data.announcementHeaderRaw
	var headerItems, headerBody []cbor.RawMessage
	_, err := cbor.Decode(oldHeaderRaw, &headerItems)
	require.NoError(t, err)
	_, err = cbor.Decode(headerItems[0], &headerBody)
	require.NoError(t, err)
	headerBody[2] = mustCbor(t, lcommon.Blake2b256Hash([]byte("selected parent")))
	headerItems[0] = mustCbor(t, headerBody)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(
		mustCbor(t, headerItems),
	)
	require.NoError(t, err)
	basis := ledger.LeiosEndorserBlockBasisHash(header)

	release := make(chan struct{})
	releaseWorkers := sync.OnceFunc(func() { close(release) })
	selectedValidated := make(chan lcommon.Blake2b256, 1)
	validationLedger := &concurrentLeiosValidationLedger{
		validate: func(headerToCheck gledger.BlockHeader) error {
			if headerToCheck.Hash() == header.Hash() {
				selectedValidated <- headerToCheck.Hash()
				return nil
			}
			<-release
			return nil
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Minute,
	})
	defer func() { require.NoError(t, o.Close()) }()
	defer releaseWorkers()
	otherKey, other := testLeiosValidationEntry(t, 78, 1)
	o.leiosEndorserBlocks[key] = data
	o.leiosEndorserBlocks[otherKey] = other
	o.scheduleLeiosEndorserBlockValidation(data.point, data)
	o.scheduleLeiosEndorserBlockValidation(other.point, other)
	require.Len(t, o.leiosValidationSlots, cap(o.leiosValidationSlots))

	err = o.ValidateAvailableLeiosEndorserBlockForHeader(
		t.Context(), header, basis,
	)
	require.ErrorContains(t, err, "validation not yet available")
	require.Empty(t, selectedValidated, "both workers are still busy")
	releaseWorkers()
	o.leiosValidationWG.Wait()
	require.Equal(t, header.Hash(), testutil.RequireReceive(
		t, selectedValidated, testutil.AsyncWait, "deferred selected-basis validation",
	))
	require.NoError(t, o.ValidateAvailableLeiosEndorserBlockForHeader(
		t.Context(), header, basis,
	))
	o.leiosMu.RLock()
	current := o.leiosEndorserBlocks[key]
	o.leiosMu.RUnlock()
	require.Equal(t, oldHeaderRaw, current.announcementHeaderRaw)
}

func TestValidateLeiosEndorserBlockBindingRejectsNilHeader(t *testing.T) {
	t.Parallel()

	var header *gdijkstra.DijkstraBlockHeader
	err := validateLeiosEndorserBlockBinding(
		header,
		&leiosEndorserBlockData{},
	)
	require.ErrorIs(t, err, ledger.ErrInvalidLeiosEndorserBlockTransactions)
}

func TestValidateLeiosEndorserBlockForHeaderZeroBudgetFailsImmediately(
	t *testing.T,
) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRaw(t, 75)
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: &fakeLeiosAnnouncementLedger{},
	})
	defer func() { require.NoError(t, o.Close()) }()
	votes := &fakeLeiosVoteHandler{}
	o.leiosVotes = votes
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		nil,
		leiosStorePeerOffered,
	))

	result := make(chan error, 1)
	go func() {
		result <- o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		)
	}()
	err = testutil.RequireReceive(
		t,
		result,
		testutil.AsyncWait,
		"zero-budget endorser validation",
	)
	require.ErrorContains(t, err, "tail retry disabled")
	require.Empty(t, votes.ebs)
	o.leiosMu.RLock()
	waiters := len(o.leiosClosureWaiters)
	o.leiosMu.RUnlock()
	require.Zero(t, waiters)
}

func TestValidateLeiosEndorserBlockForHeaderRejectsSizeBeforePublication(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(76, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)+1),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	validationLedger := &fakeLeiosAnnouncementLedger{}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Second,
	})
	defer func() { require.NoError(t, o.Close()) }()
	votes := &fakeLeiosVoteHandler{}
	pipeline := &recordingLeiosPipelineHandler{}
	o.leiosVotes = votes
	o.leiosPipeline = pipeline
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStorePeerOffered,
	))

	err = o.recordLeiosAnnouncement(
		headerRaw,
		header.Cbor(),
		testEbHash(point),
		uint64(len(blockRaw)+1),
		header,
		"test",
		false,
	)
	require.ErrorContains(t, err, "does not match announcement size")
	require.Empty(t, votes.ebs)
	require.Zero(t, pipeline.observed)
	require.Zero(t, validationLedger.txValidated)
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.False(t, data.slotVerified)

	asyncLedger := &fakeLeiosAnnouncementLedger{slotTime: time.Now()}
	async := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: asyncLedger,
	})
	defer func() { require.NoError(t, async.Close()) }()
	asyncVotes := &fakeLeiosVoteHandler{}
	asyncPipeline := &recordingLeiosPipelineHandler{}
	async.leiosVotes = asyncVotes
	async.leiosPipeline = asyncPipeline
	require.NoError(t, async.recordLeiosAnnouncement(
		headerRaw,
		header.Cbor(),
		testEbHash(point),
		uint64(len(blockRaw)+1),
		header,
		"test",
		false,
	))
	require.NoError(t, async.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStorePeerOffered,
	))
	async.leiosValidationWG.Wait()
	data, ok = async.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.Equal(t, uint8(leiosEBValidationInvalid), data.semanticValidationStatus)
	require.Empty(t, asyncVotes.ebs)
	require.Zero(t, asyncPipeline.observed)
	require.Zero(t, asyncLedger.txValidated)
}

func TestWrappedLeiosAnnouncementUsesBareHeaderForSemanticValidation(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(42, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	wrappedRaw, err := cbor.Encode([]any{
		uint8(gledger.EraIdDijkstra), cbor.RawMessage(headerRaw),
	})
	require.NoError(t, err)
	validatedHeader := make(chan []byte, 1)
	announcementLedger := &fakeLeiosAnnouncementLedger{
		currentSlot: 100,
		slotTime:    time.Now().Add(-time.Minute),
		staleness:   ledger.LeiosAnnouncementFreshOCIN,
		txValidationFunc: func(_ context.Context, header gledger.BlockHeader) error {
			validatedHeader <- slices.Clone(header.Cbor())
			return nil
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: announcementLedger,
	})
	defer func() { require.NoError(t, o.Close()) }()
	o.leiosEBLog.registerConn("peer", nil, nil)
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStoreAuthoritative,
	))

	require.NoError(t, o.acceptLeiosAnnouncement(wrappedRaw, "peer"))
	// Bare local diffusion and era-wrapped peer announcements are the same
	// ranking header for duplicate detection, despite having different wire
	// envelopes.
	require.NoError(t, o.acceptLeiosAnnouncement(headerRaw, "peer-2"))
	decodedHeader, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	key := string(decodedHeader.Hash().Bytes())
	o.leiosAnnouncementsMu.Lock()
	announcement, ok := o.leiosAnnouncements[key]
	o.leiosAnnouncementsMu.Unlock()
	require.True(t, ok)
	require.Equal(t, wrappedRaw, announcement.raw)
	require.Equal(t, headerRaw, announcement.headerRaw)
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	require.True(t, ok)
	require.Equal(t, headerRaw, data.announcementHeaderRaw)
	relayEntry, _ := o.leiosEBLog.next("peer")
	require.NotNil(t, relayEntry)
	require.Equal(t, wrappedRaw, relayEntry.announcement)
	require.Equal(
		t,
		headerRaw,
		testutil.RequireReceive(
			t,
			validatedHeader,
			testutil.AsyncWait,
			"semantic validation of the accepted wrapped announcement",
		),
	)
}

func TestValidateLeiosEndorserBlockForHeaderRetriesStorageFault(t *testing.T) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	ref := lcommon.LeiosTransactionReference{
		TransactionHash: lcommon.Blake2b256Hash(txRaw),
		TransactionSize: uint32(len(txRaw)),
	}
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(77, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	var validationLedger *fakeLeiosAnnouncementLedger
	validationLedger = &fakeLeiosAnnouncementLedger{
		txValidationFunc: func(context.Context, gledger.BlockHeader) error {
			if validationLedger.txValidated == 1 {
				return ledger.ErrLedgerViewStorageFault
			}
			return nil
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Second,
	})
	defer func() { require.NoError(t, o.Close()) }()
	votes := &fakeLeiosVoteHandler{}
	pipeline := &recordingLeiosPipelineHandler{}
	o.leiosVotes = votes
	o.leiosPipeline = pipeline
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStorePeerOffered,
	))
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosMu.Lock()
	current := o.leiosEndorserBlocks[key]
	verified := *current
	verified.slotVerified = true
	for _, cacheKey := range current.cacheKeys {
		if o.leiosEndorserBlocks[cacheKey] == current {
			o.leiosEndorserBlocks[cacheKey] = &verified
		}
	}
	o.leiosMu.Unlock()

	require.ErrorIs(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		),
		ledger.ErrLedgerViewStorageFault,
	)
	o.leiosMu.RLock()
	require.Equal(
		t,
		uint8(leiosEBValidationUnknown),
		o.leiosEndorserBlocks[key].semanticValidationStatus,
	)
	o.leiosMu.RUnlock()
	require.NoError(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		),
	)
	require.Equal(t, 2, validationLedger.txValidated)
	require.Len(t, votes.ebs, 1)
	require.Equal(t, 1, pipeline.observed)
}

func TestValidateLeiosEndorserBlockForHeaderPreservesCachedInvalidVerdict(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(78, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)
	validationLedger := &fakeLeiosAnnouncementLedger{
		txValidationErr: ledger.ErrInvalidLeiosEndorserBlockTransactions,
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Second,
	})
	defer func() { require.NoError(t, o.Close()) }()
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStoreAuthoritative,
	))

	require.ErrorIs(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		),
		ledger.ErrInvalidLeiosEndorserBlockTransactions,
	)
	require.ErrorIs(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			header,
			ledger.LeiosEndorserBlockBasisHash(header),
		),
		ledger.ErrInvalidLeiosEndorserBlockTransactions,
	)
	require.Equal(t, 1, validationLedger.txValidated)
}

func TestValidateLeiosEndorserBlockForHeaderRevalidatesDistinctParent(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	ref := lcommon.LeiosTransactionReference{
		TransactionHash: lcommon.Blake2b256Hash(txRaw),
		TransactionSize: uint32(len(txRaw)),
	}
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(74, lcommon.Blake2b256Hash(blockRaw).Bytes())
	headerRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	headerA, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)

	var headerTop []cbor.RawMessage
	_, err = cbor.Decode(headerRaw, &headerTop)
	require.NoError(t, err)
	var headerBody []cbor.RawMessage
	_, err = cbor.Decode(headerTop[0], &headerBody)
	require.NoError(t, err)
	distinctParent := lcommon.NewBlake2b256([]byte("distinct-parent"))
	headerBody[2] = mustCbor(t, distinctParent)
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	headerRaw, err = cbor.Encode(headerTop)
	require.NoError(t, err)
	headerB, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(headerRaw)
	require.NoError(t, err)

	rejectedParent := errors.New("parent-specific validation failure")
	validationLedger := &fakeLeiosAnnouncementLedger{
		txValidationFunc: func(_ context.Context, header gledger.BlockHeader) error {
			if header.PrevHash() == distinctParent {
				return rejectedParent
			}
			return nil
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
		LeiosTxFetchTailBudget:  time.Second,
	})
	defer func() { require.NoError(t, o.Close()) }()
	votes := &fakeLeiosVoteHandler{}
	o.leiosVotes = votes
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{txRaw},
		leiosStoreAuthoritative,
	))

	require.NoError(
		t,
		o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			headerA,
			ledger.LeiosEndorserBlockBasisHash(headerA),
		),
	)
	key := leiosBlockKey(point.Slot, point.Hash)
	otherParentDone := make(chan struct{})
	o.leiosMu.Lock()
	current := o.leiosEndorserBlocks[key]
	require.NotNil(t, current)
	pendingOtherParent := *current
	pendingOtherParent.semanticValidationStatus = leiosEBValidationPending
	pendingOtherParent.semanticValidationParent = headerA.PrevHash().Bytes()
	pendingOtherParent.semanticValidationDone = otherParentDone
	for _, cacheKey := range current.cacheKeys {
		if o.leiosEndorserBlocks[cacheKey] == current {
			o.leiosEndorserBlocks[cacheKey] = &pendingOtherParent
		}
	}
	o.leiosMu.Unlock()

	result := make(chan error, 1)
	go func() {
		result <- o.ValidateLeiosEndorserBlockForHeader(
			t.Context(),
			headerB,
			ledger.LeiosEndorserBlockBasisHash(headerB),
		)
	}()
	require.ErrorIs(
		t,
		testutil.RequireReceive(
			t,
			result,
			testutil.AsyncWait,
			"distinct-parent validation to supersede pending work",
		),
		rejectedParent,
	)
	require.Nil(t, o.updateLeiosEndorserBlockValidation(
		key,
		headerA.PrevHash().Bytes(),
		otherParentDone,
		leiosEBValidationUnknown,
	))
	testutil.RequireReceive(
		t,
		otherParentDone,
		testutil.AsyncWait,
		"superseded parent completion cleanup",
	)
	require.Equal(t, 2, validationLedger.txValidated)
	require.Len(t, votes.ebs, 1)
}

// The background validator pins the verdict to the announcing header it
// read, the current one rather than a stale copy, and to that header's own
// point, the state its endorser block validates against.
func TestScheduleLeiosEndorserBlockValidationUsesCurrentHeaderBasis(
	t *testing.T,
) {
	t.Parallel()

	txRaw := testDijkstraTx(t, 0)
	blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash(txRaw),
			TransactionSize: uint32(len(txRaw)),
		}},
	})
	require.NoError(t, err)
	point := ocommon.NewPoint(79, lcommon.Blake2b256Hash(blockRaw).Bytes())
	staleHeaderRaw := testDijkstraAnnouncementHeaderRawFor(
		t,
		point.Slot,
		testEbHash(point),
		uint64(len(blockRaw)),
	)
	var headerTop []cbor.RawMessage
	_, err = cbor.Decode(staleHeaderRaw, &headerTop)
	require.NoError(t, err)
	var headerBody []cbor.RawMessage
	_, err = cbor.Decode(headerTop[0], &headerBody)
	require.NoError(t, err)
	currentParent := lcommon.NewBlake2b256([]byte("current-parent"))
	headerBody[2] = mustCbor(t, currentParent)
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	currentHeaderRaw, err := cbor.Encode(headerTop)
	require.NoError(t, err)

	validationStarted := make(chan struct{})
	releaseValidation := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseValidation) }) }
	validationLedger := &fakeLeiosAnnouncementLedger{
		txValidationFunc: func(context.Context, gledger.BlockHeader) error {
			close(validationStarted)
			<-releaseValidation
			return nil
		},
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: validationLedger,
	})
	defer func() { require.NoError(t, o.Close()) }()
	defer release()
	key := leiosBlockKey(point.Slot, point.Hash)
	current := &leiosEndorserBlockData{
		point:                    point,
		blockRaw:                 blockRaw,
		txCount:                  1,
		txsRaw:                   []cbor.RawMessage{txRaw},
		announcementHeaderRaw:    currentHeaderRaw,
		semanticValidationStatus: leiosEBValidationUnknown,
		slotVerified:             true,
		cacheKeys:                []string{key},
	}
	o.leiosMu.Lock()
	o.leiosEndorserBlocks[key] = current
	o.leiosMu.Unlock()
	stale := *current
	stale.announcementHeaderRaw = staleHeaderRaw
	o.scheduleLeiosEndorserBlockValidation(point, &stale)
	testutil.RequireReceive(
		t,
		validationStarted,
		testutil.AsyncWait,
		"semantic validation start",
	)
	o.leiosMu.RLock()
	gotBasis := append(
		[]byte(nil),
		o.leiosEndorserBlocks[key].semanticValidationParent...,
	)
	o.leiosMu.RUnlock()
	currentHeader, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(
		currentHeaderRaw,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		ledger.LeiosEndorserBlockBasisHash(currentHeader),
		gotBasis,
	)
	release()
	o.leiosValidationWG.Wait()
}

func TestAwaitMergedLeiosRankingBlockTimesOut(t *testing.T) {
	t.Parallel()

	certRB := testDijkstraCertRBRaw(t, 42, make([]byte, lcommon.Blake2b256Size))
	var ebHash lcommon.Blake2b256
	ebHash[0] = 0xcc

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	ctx, cancel := context.WithTimeout(
		context.Background(),
		20*time.Millisecond,
	)
	defer cancel()
	merged, ok := o.awaitMergedLeiosRankingBlock(ctx, certRB, ebHash, 42)
	require.False(t, ok)
	require.Nil(t, merged)
}

func TestServeLeiosCertRbWithWaitErrorsOnTimeout(t *testing.T) {
	t.Parallel()

	// A certifying ranking block whose endorser closure never arrives must
	// surface an error (so the caller closes the connection) rather than
	// serving the raw, empty-transaction block.
	certRB := testDijkstraCertRBRaw(t, 77, make([]byte, lcommon.Blake2b256Size))
	var ebHash lcommon.Blake2b256
	ebHash[0] = 0xdd

	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosClosureWaitTimeout: 20 * time.Millisecond,
	})
	block := models.Block{Cbor: certRB, Slot: 77, Hash: []byte{0x77}}
	got, err := o.serveLeiosCertRbWithWait(
		block,
		ebHash,
		77,
		gouroboros.ConnectionId{},
		nil,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, errLeiosClosureUnresolved)
	require.Nil(t, got)
	require.Contains(t, err.Error(), "timeout")
}

// TestStoreLeiosEndorserBlockManifestDoesNotClobberCachedTxs reproduces the
// field failure where a producer repeatedly logged "certified Leios endorser
// block unavailable" for an endorser block whose transactions had already been
// fetched in full, minutes earlier, several times over.
//
// The relay offers every endorser block on every connection, so a
// manifest-only store (txsRaw nil, from the MsgBlockOffer handler) routinely
// lands AFTER the transactions have been fetched by some other connection.
// Replacing the cache entry then drops the transaction set, making a complete
// endorser block report itself unavailable again.
func TestStoreLeiosEndorserBlockManifestDoesNotClobberCachedTxs(t *testing.T) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRawWithRefs(t, 2636557, 2)
	txsRaw := []cbor.RawMessage{
		testDijkstraTx(t, 0),
		testDijkstraTx(t, 1),
	}

	o := newOuroboros(OuroborosConfig{EnableLeios: true})

	// One connection delivers the manifest, another completes the txs.
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			nil,
			leiosStoreAuthoritative,
		),
	)
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			txsRaw,
			leiosStoreAuthoritative,
		),
	)
	gotTxs, ok := o.EndorserBlockTxsByHash(point.Hash, point.Slot)
	require.True(t, ok)
	require.Equal(t, txsRaw, gotTxs)
	gotManifest, gotTxs, ok := o.EndorserBlockDataByHash(point.Hash, point.Slot)
	require.True(t, ok)
	require.Equal(t, []byte(blockRaw), gotManifest)
	require.Equal(t, txsRaw, gotTxs)
	gotManifest[0] ^= 0xff
	gotTxs[0][0] ^= 0xff
	gotManifest, gotTxs, ok = o.EndorserBlockDataByHash(point.Hash, point.Slot)
	require.True(t, ok)
	require.Equal(t, []byte(blockRaw), gotManifest)
	require.Equal(t, txsRaw, gotTxs)

	// Every remaining connection's redundant manifest fetch must leave the
	// completed transaction set intact.
	for range 3 {
		require.NoError(
			t,
			o.storeLeiosEndorserBlock(
				point,
				blockRaw,
				nil,
				leiosStoreAuthoritative,
			),
		)
		data, found := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		require.True(t, found)
		require.True(
			t,
			data.completeTxCache(),
			"redundant manifest store dropped the cached endorser transactions",
		)
	}

	gotTxs, ok = o.EndorserBlockTxsByHash(point.Hash, point.Slot)
	require.True(t, ok)
	require.Equal(t, txsRaw, gotTxs)

	// The leios-fetch serving path must keep answering downstream peers too.
	txsResp, err := o.leiosfetchServerBlockTxsRequest(
		oleiosfetch.CallbackContext{},
		point,
		map[uint16]uint64{0: (1 << 63) | (1 << 62)},
	)
	require.NoError(t, err)
	txsMsg, ok := txsResp.(*oleiosfetch.MsgBlockTxs)
	require.True(t, ok)
	require.Equal(t, txsRaw, txsMsg.TxsRaw)
}

// TestStoreLeiosEndorserBlockKeepsLargerTxSet guards the general invariant:
// a store never shrinks a cached endorser block's transaction set, whichever
// caller supplies the smaller one.
func TestStoreLeiosEndorserBlockKeepsLargerTxSet(t *testing.T) {
	t.Parallel()

	point, blockRaw := testLeiosEndorserBlockRawWithRefs(t, 4242, 3)
	full := []cbor.RawMessage{
		testDijkstraTx(t, 0),
		testDijkstraTx(t, 1),
		testDijkstraTx(t, 2),
	}

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			full,
			leiosStoreAuthoritative,
		),
	)
	require.NoError(
		t,
		o.storeLeiosEndorserBlock(
			point,
			blockRaw,
			full[:1],
			leiosStoreAuthoritative,
		),
	)

	gotTxs, ok := o.EndorserBlockTxsByHash(point.Hash, point.Slot)
	require.True(t, ok)
	require.Equal(t, full, gotTxs)
}

// testDijkstraAnnouncingBlockRaw builds a full, correctly-hashed Dijkstra
// ranking block (header and body, not just a header) that announces
// ebHash/ebSize at slot. Unlike testDijkstraAnnouncementHeaderRawFor, the
// result is insertable into a real chain via LedgerState.Chain().AddBlock, so
// certifiedEndorserBlockHash can resolve it as a genuine parent block through
// LedgerState.BlockByHash rather than only through header decoding.
func testDijkstraAnnouncingBlockRaw(
	t *testing.T,
	slot uint64,
	ebHash lcommon.Blake2b256,
	ebSize uint64,
) []byte {
	t.Helper()
	_, blockRaw := testDijkstraBlockRaw(t, int(slot))
	var components []cbor.RawMessage
	_, err := cbor.Decode(blockRaw, &components)
	require.NoError(t, err)
	require.Len(t, components, 2)

	var headerTop []cbor.RawMessage
	_, err = cbor.Decode(components[0], &headerTop)
	require.NoError(t, err)
	require.Len(t, headerTop, 2)
	var headerBody []cbor.RawMessage
	_, err = cbor.Decode(headerTop[0], &headerBody)
	require.NoError(t, err)
	require.Contains(t, []int{10, 12}, len(headerBody))
	headerBody = append(
		headerBody[:10],
		mustCbor(t, false),
		mustCbor(t, []any{ebHash.Bytes(), ebSize}),
	)
	headerTop[0], err = cbor.Encode(headerBody)
	require.NoError(t, err)
	components[0], err = cbor.Encode(headerTop)
	require.NoError(t, err)
	raw, err := cbor.Encode(components)
	require.NoError(t, err)
	return raw
}

// TestResolveCertifiedEndorserTxsWithholdsUnverifiedSlot is the third named
// consumer of the slot-verification contract: resolveCertifiedEndorserTxs
// backs the node-to-client CertRB merge path (mergedLeiosRankingBlockCbor),
// so a complete-but-unbound endorser block must not resolve there either, the
// same as the ledger-facing and forge-loop providers. This exercises the full
// certifiedEndorserBlockHash resolution (a real announcing parent block
// inserted into the ledger's chain), not just the cache lookup, so it also
// guards that resolved=true alone is not treated as sufficient.
func TestResolveCertifiedEndorserTxsWithholdsUnverifiedSlot(t *testing.T) {
	t.Parallel()

	manifestPoint, manifestRaw := testLeiosEndorserBlockRawWithRefs(t, 10, 1)
	ebHash := testEbHash(manifestPoint)

	// The parent announces the EB at its own slot, matching manifestPoint's
	// slot: the endorser block shares its announcing ranking block's slot, so
	// certifiedEndorserBlockHash's derived ebSlot must equal the slot the
	// manifest is actually stored under for the lookup below to hit the same
	// occurrence.
	parentRaw := testDijkstraAnnouncingBlockRaw(
		t,
		manifestPoint.Slot,
		ebHash,
		uint64(len(manifestRaw)),
	)
	parentBlock, err := gdijkstra.NewDijkstraBlockFromCbor(parentRaw)
	require.NoError(t, err)

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	installTestLedger(o, newTestLedgerState(t))
	require.NoError(
		t,
		o.ledgerState.Chain().AddBlock(context.Background(), parentBlock, nil),
	)

	certRB := testDijkstraCertRBRaw(t, 11, parentBlock.Hash().Bytes())

	// Sanity check: the parent resolves through the real ledger lookup, not
	// just header decoding.
	gotHash, gotSlot, certified, resolved := o.certifiedEndorserBlockHash(
		context.Background(),
		certRB,
	)
	require.True(t, certified)
	require.True(t, resolved)
	require.Equal(t, ebHash, gotHash)
	require.Equal(t, manifestPoint.Slot, gotSlot)

	require.NoError(t, o.storeLeiosEndorserBlock(
		manifestPoint,
		manifestRaw,
		[]cbor.RawMessage{testDijkstraTx(t, 0)},
		leiosStorePeerOffered,
	))
	data, ok := o.lookupLeiosEndorserBlock(manifestPoint.Slot, ebHash.Bytes())
	require.True(t, ok)
	require.True(t, data.completeTxCache())
	require.False(t, data.slotVerified)

	_, ok = o.resolveCertifiedEndorserTxs(context.Background(), certRB)
	require.False(
		t,
		ok,
		"a complete but unverified endorser block must not merge into NtC",
	)
	merged, mergedOk, err := o.mergedLeiosRankingBlockCbor(
		context.Background(),
		certRB,
	)
	require.NoError(t, err)
	require.False(t, mergedOk)
	require.Equal(t, []byte(certRB), merged)

	// Once the slot is corroborated, the same closure resolves.
	o.bindLeiosEndorserBlockSlot(ebHash.Bytes(), manifestPoint.Slot)
	txs, ok := o.resolveCertifiedEndorserTxs(context.Background(), certRB)
	require.True(t, ok)
	require.Len(t, txs, 1)
}

// TestMaxVerifiedEndorserBlockSlotTracksOnlyCorroboratedSlots pins the
// spoof-resistance of the forge gate's Leios input.
//
// The forge gate treats a corroborated endorser block at slot S as proof a
// ranking block exists at S, and uses that only to REFUSE to forge. A
// peer-offered manifest carries nothing but that connection's claim about which
// slot the block belongs to, so counting unverified offers would let a single
// peer suppress block production by offering a manifest bound to a slot near
// the current one. Only corroborated occurrences may advance it.
func TestMaxVerifiedEndorserBlockSlotTracksOnlyCorroboratedSlots(t *testing.T) {
	t.Parallel()

	o := newOuroboros(OuroborosConfig{EnableLeios: true})
	require.Zero(t, o.MaxVerifiedEndorserBlockSlot())

	// A corroborated occurrence advances it.
	point, blockRaw := testLeiosEndorserBlockRaw(t, 10)
	require.NoError(t, o.storeLeiosEndorserBlock(
		point,
		blockRaw,
		[]cbor.RawMessage{testDijkstraTx(t, 0)},
		leiosStoreAuthoritative,
	))
	require.Equal(t, uint64(10), o.MaxVerifiedEndorserBlockSlot())

	// A peer-offered occurrence at a HIGHER slot, with no announcement to
	// corroborate the binding, must not.
	offered, offeredRaw := testLeiosEndorserBlockRaw(t, 99)
	require.NoError(t, o.storeLeiosEndorserBlock(
		offered,
		offeredRaw,
		[]cbor.RawMessage{testDijkstraTx(t, 1)},
		leiosStorePeerOffered,
	))
	require.Equal(
		t,
		uint64(10),
		o.MaxVerifiedEndorserBlockSlot(),
		"an unverified peer claim must not be able to hold back forging",
	)

	// Monotonic: an older corroborated occurrence does not move it back. The
	// question it answers -- is there a block at least this recent -- stays
	// true across a fork.
	older, olderRaw := testLeiosEndorserBlockRaw(t, 5)
	require.NoError(t, o.storeLeiosEndorserBlock(
		older,
		olderRaw,
		[]cbor.RawMessage{testDijkstraTx(t, 2)},
		leiosStoreAuthoritative,
	))
	require.Equal(t, uint64(10), o.MaxVerifiedEndorserBlockSlot())

	// A newer corroborated occurrence advances it.
	newer, newerRaw := testLeiosEndorserBlockRaw(t, 42)
	require.NoError(t, o.storeLeiosEndorserBlock(
		newer,
		newerRaw,
		[]cbor.RawMessage{testDijkstraTx(t, 3)},
		leiosStoreAuthoritative,
	))
	require.Equal(t, uint64(42), o.MaxVerifiedEndorserBlockSlot())
}

func TestLeiosEndorserBlockTxCborAcceptsOnlyBlockTransaction(t *testing.T) {
	t.Parallel()

	blockTx := testDijkstraTx(t, 3)
	got, err := leiosEndorserBlockTxCbor(blockTx)
	require.NoError(t, err)
	require.Equal(t, []byte(blockTx), got)

	var parts []cbor.RawMessage
	_, err = cbor.Decode(blockTx, &parts)
	require.NoError(t, err)
	for name, raw := range map[string]cbor.RawMessage{
		"byte string wrapper": mustCbor(t, []byte(blockTx)),
		"tag 24 wrapper": mustCbor(t, cbor.Tag{
			Number: 24, Content: []byte(blockTx),
		}),
		"without is_valid": mustCbor(t, parts[:3]),
		"mempool order": mustCbor(t, []cbor.RawMessage{
			parts[0], parts[1], parts[3], parts[2],
		}),
		"trailing bytes": append(
			append(cbor.RawMessage{}, blockTx...), 0x00,
		),
		"validity not a boolean": mustCbor(t, []cbor.RawMessage{
			parts[0], parts[1], parts[2], parts[2],
		}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := leiosEndorserBlockTxCbor(raw)
			require.Error(t, err)
		})
	}
}

// Transaction lists persisted before leios-fetch dropped its byte-string
// wrapping fail manifest revalidation on reload and are discarded, leaving the
// manifest so the transactions are fetched again.
func TestLeiosReloadDiscardsLegacyWrappedPersistedTxs(t *testing.T) {
	t.Parallel()

	tx, ref := testLeiosManifestTx(t, 5)
	manifestRaw, err := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{ref},
	}.MarshalCBOR()
	require.NoError(t, err)
	point := ocommon.NewPoint(77, lcommon.Blake2b256Hash(manifestRaw).Bytes())
	o := newTestOuroborosWithLeiosDB(t)
	db := o.leiosDatabase()
	require.NoError(t, db.SetLeiosEB(
		point.Slot,
		point.Hash,
		manifestRaw,
		[]cbor.RawMessage{mustCbor(t, []byte(tx))},
	))

	data, ok := o.loadLeiosEBFromDB(point.Slot, point.Hash)
	require.True(t, ok)
	require.False(t, data.completeTxCache())
	require.Empty(t, data.txsRaw)
}

func (f *fakeLeiosAnnouncementLedger) MatchesLeiosAnnouncement(context.Context, lcommon.BlockHeader, []byte, [][]byte,
) bool {
	f.receiptCalls++
	return f.receiptMatches
}

func TestValidateLeiosEndorserBlockForHeaderReusesLocalReceipt(t *testing.T) {
	t.Parallel()
	for _, matches := range []bool{true, false} {
		t.Run(fmt.Sprint(matches), func(t *testing.T) {
			t.Parallel()
			txRaw := testDijkstraTx(t, 0)
			blockRaw, err := cbor.Encode(&lcommon.LeiosEndorserBlock{TransactionReferences: []lcommon.LeiosTransactionReference{{TransactionHash: lcommon.Blake2b256Hash(txRaw), TransactionSize: uint32(len(txRaw))}}})
			require.NoError(t, err)
			point := ocommon.NewPoint(10, lcommon.Blake2b256Hash(blockRaw).Bytes())
			header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(testDijkstraAnnouncementHeaderRawFor(t, point.Slot, testEbHash(point), uint64(len(blockRaw))))
			require.NoError(t, err)
			validationLedger := &fakeLeiosAnnouncementLedger{receiptMatches: matches}
			o := newTestOuroborosWithLeiosDB(t)
			o.leiosAnnouncementLedger = validationLedger
			installTestLedger(o, newTestLedgerState(t))
			setTestLedgerTip(t, o, ochainsync.Tip{Point: ocommon.NewPoint(point.Slot-1, header.PrevHash().Bytes())})
			defer func() { require.NoError(t, o.Close()) }()
			require.NoError(t, o.storeLeiosEndorserBlock(point, blockRaw, []cbor.RawMessage{txRaw}, leiosStoreAuthoritative))
			ctx := forging.WithLeiosValidationReceipt(t.Context(), validationLedger)
			require.NoError(t, o.ValidateLeiosEndorserBlockForHeader(ctx, header, header.PrevHash().Bytes()))
			require.Equal(t, 1, validationLedger.receiptCalls)
			expected := 1
			if matches {
				expected = 0
			}
			require.Equal(t, expected, validationLedger.txValidated)
		})
	}
}
