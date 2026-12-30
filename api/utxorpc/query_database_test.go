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

package utxorpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
)

// A core-tier node has no IndexerDB: the QueryService reads live outputs by
// reference from the ledger's UTxO set and refuses what only history can
// answer, rather than reading the ledger's database, which holds no UTxO,
// datum or transaction rows.
func TestCoreQueryServiceReadsTheLedgerAndRefusesHistory(t *testing.T) {
	t.Parallel()

	// The api harness finds a live output of the shared fixture chain.
	api := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 20})
	apiCli := queryconnect.NewQueryServiceClient(
		api.Client, api.Server.URL, connect.WithGRPC(),
	)
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: 20,
		tune: func(cfg *UtxorpcConfig) {
			ledger, ok := cfg.LedgerState.(QueryLedger)
			require.True(t, ok)
			cfg.QueryDatabase = NewLedgerQueryDatabase(ledger)
		},
	})
	cli := queryconnect.NewQueryServiceClient(
		core.Client, core.Server.URL, connect.WithGRPC(),
	)

	// The budget covers the RPCs only, not building the harnesses.
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	search, err := apiCli.SearchUtxos(
		ctx, connect.NewRequest(&query.SearchUtxosRequest{MaxItems: 1}),
	)
	require.NoError(t, err)
	require.NotEmpty(t, search.Msg.GetItems())
	ref := search.Msg.GetItems()[0].GetTxoRef()

	read, err := cli.ReadUtxos(ctx, connect.NewRequest(
		&query.ReadUtxosRequest{Keys: []*query.TxoRef{ref}},
	))
	require.NoError(t, err)
	require.Len(t, read.Msg.GetItems(), 1)
	require.Equal(
		t,
		ref.GetHash(),
		read.Msg.GetItems()[0].GetTxoRef().GetHash(),
	)
	require.Equal(
		t,
		ref.GetIndex(),
		read.Msg.GetItems()[0].GetTxoRef().GetIndex(),
	)
	tip := core.LS.Tip()
	require.Equal(t, tip.Point.Slot, read.Msg.GetLedgerTip().GetSlot())

	_, err = cli.ReadTx(ctx, connect.NewRequest(
		&query.ReadTxRequest{Hash: api.IndexedTxHashes[0]},
	))
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
}

// recordingQueryDB answers queries itself; calls counts what reached it.
type recordingQueryDB struct {
	ready    map[indexerdb.Kind]bool
	tip      ochainsync.Tip
	tipErr   error
	searches int
	datums   int
	txs      int
	refs     int
}

func (d *recordingQueryDB) Datums(
	context.Context, [][]byte,
) ([]*models.Datum, ochainsync.Tip, error) {
	d.datums++
	return nil, d.tip, errors.New("unexpected datum read")
}

func (d *recordingQueryDB) TransactionByHash(
	context.Context, []byte,
) (*models.Transaction, ochainsync.Tip, error) {
	d.txs++
	return nil, d.tip, d.tipErr
}

func (d *recordingQueryDB) UtxosByRefsBounded(
	context.Context, []models.UtxoId, int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	d.refs++
	return nil, d.tip, d.tipErr
}

func (d *recordingQueryDB) UtxosByAddressBoundedPage(
	context.Context, *models.UtxoWithOrderingQuery, int, int64,
) (models.UtxoAddressPage, ochainsync.Tip, error) {
	d.searches++
	return models.UtxoAddressPage{}, d.tip, d.tipErr
}

func (d *recordingQueryDB) UtxoByRefIncludingSpent(
	context.Context, []byte, uint32,
) (*models.Utxo, error) {
	d.refs++
	return nil, database.ErrUtxoNotFound
}

func (d *recordingQueryDB) Tip() (ochainsync.Tip, error) { return d.tip, d.tipErr }

func (d *recordingQueryDB) Ready(kind indexerdb.Kind) (bool, error) {
	return d.ready[kind], nil
}

type featureRecordingQueryDB struct {
	*recordingQueryDB
	featureReady map[ReadinessKind]bool
}

type datumFallbackLedger struct {
	datums       map[string]*models.Datum
	requested    [][]byte
	extraResults int
	inlineReads  int
	tip          func() ochainsync.Tip
}

func (*datumFallbackLedger) UtxosByRefsBounded(
	context.Context,
	[]models.UtxoId,
	int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	return nil, ochainsync.Tip{}, nil
}

func (*datumFallbackLedger) UtxosByAddressBoundedPageAtTip(
	context.Context,
	*models.UtxoWithOrderingQuery,
	int,
	int64,
) (models.UtxoAddressPage, ochainsync.Tip, error) {
	return models.UtxoAddressPage{}, ochainsync.Tip{}, nil
}

func (l *datumFallbackLedger) InlineDatumsAtTip(
	_ context.Context,
	hashes [][]byte,
) ([]*models.Datum, ochainsync.Tip, error) {
	l.inlineReads++
	out := make([]*models.Datum, len(hashes)+l.extraResults)
	for i, hash := range hashes {
		l.requested = append(l.requested, bytes.Clone(hash))
		out[i] = l.datums[string(hash)]
	}
	return out, l.Tip(), nil
}

func (l *datumFallbackLedger) Tip() ochainsync.Tip {
	if l.tip != nil {
		return l.tip()
	}
	return ochainsync.Tip{}
}

func (d *featureRecordingQueryDB) ReadyFeature(
	kind ReadinessKind,
) (bool, error) {
	return d.featureReady[kind], nil
}

// stubQueryDatabase serves the QueryService reads from the rows a ledger stub
// answers itself, always ready and at the stub's tip.
type stubQueryDatabase struct{ ls UtxorpcLedgerState }

func stubQueryDB(ls UtxorpcLedgerState) QueryDatabase {
	return stubQueryDatabase{ls: ls}
}

func (s stubQueryDatabase) Datums(
	ctx context.Context, hashes [][]byte,
) ([]*models.Datum, ochainsync.Tip, error) {
	datums, err := s.ls.(interface {
		Datums(context.Context, [][]byte) ([]*models.Datum, error)
	}).Datums(ctx, hashes)
	return datums, s.ls.Tip(), err
}

func (s stubQueryDatabase) TransactionByHash(
	ctx context.Context, hash []byte,
) (*models.Transaction, ochainsync.Tip, error) {
	tx, err := s.ls.(interface {
		TransactionByHash(context.Context, []byte) (*models.Transaction, error)
	}).TransactionByHash(ctx, hash)
	if tx == nil || err != nil {
		return nil, ochainsync.Tip{}, err
	}
	return tx, s.ls.Tip(), nil
}

func (s stubQueryDatabase) UtxosByRefsBounded(
	ctx context.Context, refs []models.UtxoId, maxBytes int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	// A real ledger reports the tip it read at; a stub that answers without
	// one is read at its Tip.
	if l, ok := s.ls.(interface {
		UtxosByRefsBounded(
			context.Context, []models.UtxoId, int64,
		) ([]models.Utxo, ochainsync.Tip, error)
	}); ok {
		return l.UtxosByRefsBounded(ctx, refs, maxBytes)
	}
	utxos, err := s.ls.(interface {
		UtxosByRefsBounded(
			context.Context, []models.UtxoId, int64,
		) ([]models.Utxo, error)
	}).UtxosByRefsBounded(ctx, refs, maxBytes)
	return utxos, s.ls.Tip(), err
}

func (s stubQueryDatabase) UtxosByAddressBoundedPage(
	ctx context.Context,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
) (models.UtxoAddressPage, ochainsync.Tip, error) {
	if l, ok := s.ls.(interface {
		UtxosByAddressBoundedPageAtTip(
			context.Context, *models.UtxoWithOrderingQuery, int, int64,
		) (models.UtxoAddressPage, ochainsync.Tip, error)
	}); ok {
		return l.UtxosByAddressBoundedPageAtTip(ctx, q, maxCandidates, maxBytes)
	}
	page, err := s.ls.(interface {
		UtxosByAddressBoundedPage(
			context.Context, *models.UtxoWithOrderingQuery, int, int64,
		) (models.UtxoAddressPage, error)
	}).UtxosByAddressBoundedPage(ctx, q, maxCandidates, maxBytes)
	return page, s.ls.Tip(), err
}

// UtxoByRefIncludingSpent finds nothing: the ledger stub, which input
// resolution asks first, holds every output these tests know.
func (stubQueryDatabase) UtxoByRefIncludingSpent(
	context.Context, []byte, uint32,
) (*models.Utxo, error) {
	return nil, database.ErrUtxoNotFound
}

func (s stubQueryDatabase) Tip() (ochainsync.Tip, error) {
	return s.ls.Tip(), nil
}

func (stubQueryDatabase) Ready(indexerdb.Kind) (bool, error) {
	return true, nil
}

// panicLedger fails the test, by nil dereference, if a query reaches the
// ledger instead of the query database.
type panicLedger struct{ UtxorpcLedgerState }

// SlotToTime is genesis arithmetic rather than a ledger data read, so the
// chain points a query reports may still take their timestamps from it.
func (panicLedger) SlotToTime(slot uint64) (time.Time, error) {
	return time.Unix(int64(slot), 0), nil
}

func newQuerySrv(db QueryDatabase) *queryServiceServer {
	return &queryServiceServer{utxorpc: NewUtxorpc(UtxorpcConfig{
		Logger:        discardLogger(),
		LedgerState:   panicLedger{},
		QueryDatabase: db,
	})}
}

func TestQueryServiceReadsTheQueryDatabase(t *testing.T) {
	t.Parallel()
	hash := make([]byte, 32)
	db := &recordingQueryDB{
		ready: map[indexerdb.Kind]bool{
			indexerdb.KindCurrent: true,
			indexerdb.KindHistory: true,
		},
		tip: ochainsync.Tip{
			Point:       ocommon.NewPoint(77, []byte{0xaa}),
			BlockNumber: 9,
		},
	}
	srv := newQuerySrv(db)
	ctx := context.Background()

	search, err := srv.SearchUtxos(
		ctx,
		connect.NewRequest(&query.SearchUtxosRequest{MaxItems: 1}),
	)
	require.NoError(t, err)
	require.Equal(t, 1, db.searches)
	require.Equal(t, uint64(77), search.Msg.GetLedgerTip().GetSlot())
	require.Equal(t, uint64(9), search.Msg.GetLedgerTip().GetHeight())

	read, err := srv.ReadUtxos(ctx, connect.NewRequest(&query.ReadUtxosRequest{
		Keys: []*query.TxoRef{{Hash: hash, Index: 0}},
	}))
	require.NoError(t, err)
	require.Empty(t, read.Msg.GetItems(), "the store holds no such UTxO")
	require.Equal(t, 1, db.refs)

	_, err = srv.ReadTx(
		ctx,
		connect.NewRequest(&query.ReadTxRequest{Hash: hash}),
	)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
	require.Equal(t, 1, db.txs)
}

func TestQueryServiceRefusesUntilTheIndexerIsReady(t *testing.T) {
	t.Parallel()
	hash := make([]byte, 32)
	db := &recordingQueryDB{ready: map[indexerdb.Kind]bool{
		indexerdb.KindHistory: true,
	}}
	srv := newQuerySrv(db)
	ctx := context.Background()

	_, err := srv.SearchUtxos(
		ctx,
		connect.NewRequest(&query.SearchUtxosRequest{MaxItems: 1}),
	)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	_, err = srv.ReadUtxos(ctx, connect.NewRequest(&query.ReadUtxosRequest{
		Keys: []*query.TxoRef{{Hash: hash}},
	}))
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Zero(t, db.searches+db.refs, "a refused query reads nothing")

	// History is ready, so the same store now answers a history read.
	_, err = srv.ReadTx(
		ctx,
		connect.NewRequest(&query.ReadTxRequest{Hash: hash}),
	)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	db.ready[indexerdb.KindHistory] = false
	_, err = srv.ReadTx(
		ctx,
		connect.NewRequest(&query.ReadTxRequest{Hash: hash}),
	)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	_, err = srv.ReadData(ctx, connect.NewRequest(&query.ReadDataRequest{
		Keys: [][]byte{hash},
	}))
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Zero(t, db.datums)
}

func TestQueryServiceGatesDatumAndTransactionBackfillsIndependently(
	t *testing.T,
) {
	t.Parallel()
	hash := make([]byte, 32)
	db := &featureRecordingQueryDB{
		recordingQueryDB: &recordingQueryDB{ready: map[indexerdb.Kind]bool{
			indexerdb.KindCurrent: true,
			indexerdb.KindHistory: true,
		}},
		featureReady: map[ReadinessKind]bool{
			ReadinessCurrent:   true,
			ReadinessTxHistory: true,
		},
	}
	srv := newQuerySrv(db)

	_, err := srv.ReadData(
		t.Context(),
		connect.NewRequest(&query.ReadDataRequest{Keys: [][]byte{hash}}),
	)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Zero(t, db.datums)
	_, err = srv.ReadTx(
		t.Context(),
		connect.NewRequest(&query.ReadTxRequest{Hash: hash}),
	)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
	require.Equal(t, 1, db.txs)

	db.featureReady[ReadinessDatumIndex] = true
	db.featureReady[ReadinessTxHistory] = false
	_, err = srv.ReadData(
		t.Context(),
		connect.NewRequest(&query.ReadDataRequest{Keys: [][]byte{hash}}),
	)
	require.ErrorContains(t, err, "unexpected datum read")
	require.Equal(t, 1, db.datums)
	_, err = srv.ReadTx(
		t.Context(),
		connect.NewRequest(&query.ReadTxRequest{Hash: hash}),
	)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Equal(t, 1, db.txs)
}

func stableDatumGeneration() (uint64, bool) {
	return 1, true
}

func TestFeatureQueryDatabaseFallsBackToLiveInlineDatums(t *testing.T) {
	t.Parallel()
	core, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(
		t,
		core,
		dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	indexedRaw := []byte{0x01}
	indexedHash := lcommon.Blake2b256Hash(indexedRaw).Bytes()
	archive := testutil.NewPayloadArchive()
	datumDB.Metadata().(types.PayloadResolverSetter).SetPayloadResolver(archive)
	txn := datumDB.Transaction(t.Context(), true)
	defer txn.Rollback() //nolint:errcheck
	txn.Metadata().(types.PayloadLocatorSetter).SetPayloadLocator(archive)
	require.NoError(t, datumDB.SetDatum(indexedRaw, 1, txn))
	require.NoError(t, txn.Commit())
	liveRaw := []byte{0x02}
	liveHash := lcommon.Blake2b256Hash(liveRaw).Bytes()
	missingHash := bytes.Repeat([]byte{0x03}, 32)
	ledger := &datumFallbackLedger{datums: map[string]*models.Datum{
		string(liveHash): {Hash: liveHash, RawDatum: liveRaw},
	}}
	db := NewFeatureLedgerQueryDatabase(
		ledger,
		datumDB,
		stableDatumGeneration,
		false,
		nil,
	)

	got, _, err := db.Datums(
		t.Context(),
		[][]byte{indexedHash, liveHash, missingHash},
	)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, indexedRaw, got[0].RawDatum)
	require.Equal(t, liveRaw, got[1].RawDatum)
	require.Nil(t, got[2])
	require.Equal(t, [][]byte{liveHash, missingHash}, ledger.requested)
}

func TestFeatureQueryDatabaseRejectsMismatchedLiveDatumResults(t *testing.T) {
	t.Parallel()
	core, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(
		t,
		core,
		dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	ledger := &datumFallbackLedger{extraResults: 1}
	db := NewFeatureLedgerQueryDatabase(
		ledger,
		datumDB,
		stableDatumGeneration,
		false,
		nil,
	)

	_, _, err = db.Datums(
		t.Context(),
		[][]byte{bytes.Repeat([]byte{0x01}, 32)},
	)
	require.ErrorContains(
		t,
		err,
		"inline datum lookup returned 2 results for 1 hashes",
	)
}

func coreTestOutput(
	t *testing.T,
	payment, stake byte,
	datum *data.PlutusData,
) []byte {
	t.Helper()
	var stakeKey []byte
	addrType := uint8(lcommon.AddressTypeKeyNone)
	if stake != 0 {
		stakeKey = bytes.Repeat([]byte{stake}, lcommon.AddressHashSize)
		addrType = lcommon.AddressTypeKeyKey
	}
	addr, err := lcommon.NewAddressFromParts(
		addrType,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{payment}, lcommon.AddressHashSize),
		stakeKey,
	)
	require.NoError(t, err)
	out := babbage.BabbageTransactionOutput{
		OutputAddress: addr,
		OutputAmount:  mary.MaryTransactionOutputValue{Amount: 2_000_000},
	}
	if datum != nil {
		raw, err := data.Encode(*datum)
		require.NoError(t, err)
		optionCbor, err := cbor.Encode(
			[]any{babbage.DatumOptionTypeData, cbor.WrappedCbor(raw)},
		)
		require.NoError(t, err)
		var opt babbage.BabbageTransactionOutputDatumOption
		require.NoError(t, opt.UnmarshalCBOR(optionCbor))
		out.DatumOption = &opt
	}
	raw, err := cbor.Encode(&out)
	require.NoError(t, err)
	return raw
}

func addressPredicate(
	pattern *utxorpcCardano.AddressPattern,
) *query.UtxoPredicate {
	return &query.UtxoPredicate{Match: &query.AnyUtxoPattern{
		UtxoPattern: &query.AnyUtxoPattern_Cardano{
			Cardano: &utxorpcCardano.TxOutputPattern{Address: pattern},
		},
	}}
}

// The core-tier QueryService answers every UTxO read from the ledger's live
// set. The outputs here exist only in that set, which a core node's consensus
// database does not hold, so a read of any other store finds none of them.
func TestCoreQueryServiceServesLiveSetOnlyOutputs(t *testing.T) {
	t.Parallel()
	// A page examines at most maxHistoryItems+1 candidates.
	const maxHistoryItems = 3
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:       20,
		maxHistoryItems: maxHistoryItems,
		tune: func(cfg *UtxorpcConfig) {
			ledger, ok := cfg.LedgerState.(QueryLedger)
			require.True(t, ok)
			cfg.QueryDatabase = NewLedgerQueryDatabase(ledger)
		},
	})
	cli := queryconnect.NewQueryServiceClient(
		core.Client, core.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	datum := data.NewInteger(big.NewInt(4242))
	targetA := coreTestOutput(t, 0xA1, 0xB1, nil)
	targetDatum := coreTestOutput(t, 0xA2, 0, &datum)
	other := coreTestOutput(t, 0xC1, 0, nil)
	txid := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

	// Outputs of other addresses sort before every target by reference and
	// outnumber the candidates a page examines.
	var added []ledger.UtxoOutput
	for i := range 2 * (maxHistoryItems + 1) {
		added = append(added, ledger.UtxoOutput{
			Ref: models.UtxoId{
				Hash: txid(0x01),
				Idx:  uint32(i),
			}, //nolint:gosec // small test value
			Cbor: other,
		})
	}
	added = append(
		added,
		ledger.UtxoOutput{
			Ref:  models.UtxoId{Hash: txid(0x10), Idx: 0},
			Cbor: targetA,
		},
		ledger.UtxoOutput{
			Ref:  models.UtxoId{Hash: txid(0x10), Idx: 1},
			Cbor: targetA,
		},
		ledger.UtxoOutput{
			Ref:  models.UtxoId{Hash: txid(0x11), Idx: 0},
			Cbor: targetA,
		},
		ledger.UtxoOutput{
			Ref:  models.UtxoId{Hash: txid(0x12), Idx: 0},
			Cbor: targetA,
		},
		ledger.UtxoOutput{
			Ref:  models.UtxoId{Hash: txid(0x20), Idx: 0},
			Cbor: targetDatum,
		},
	)
	set := livesettest.OpenLedgerDB(t, core.DB)
	tip := core.LS.Tip().Point
	require.NoError(t, set.ApplyUtxoChanges(nil, []ledger.UtxoEvent{{
		Point: tip, Added: added,
	}}))
	// 0x12#0 is spent after it was created.
	require.NoError(t, set.ApplyUtxoChanges(nil, []ledger.UtxoEvent{{
		Point:   tip,
		Removed: []models.UtxoId{{Hash: txid(0x12), Idx: 0}},
	}}))

	liveRef := &query.TxoRef{Hash: txid(0x10), Index: 1}
	spentRef := &query.TxoRef{Hash: txid(0x12), Index: 0}
	read, err := cli.ReadUtxos(ctx, connect.NewRequest(
		&query.ReadUtxosRequest{Keys: []*query.TxoRef{liveRef}},
	))
	require.NoError(t, err)
	require.Len(t, read.Msg.GetItems(), 1)
	require.Equal(t, liveRef.GetHash(), read.Msg.GetItems()[0].GetTxoRef().GetHash())
	read, err = cli.ReadUtxos(ctx, connect.NewRequest(
		&query.ReadUtxosRequest{Keys: []*query.TxoRef{spentRef}},
	))
	require.NoError(t, err)
	require.Empty(t, read.Msg.GetItems())
	read, err = cli.ReadUtxos(ctx, connect.NewRequest(
		&query.ReadUtxosRequest{Keys: []*query.TxoRef{spentRef, liveRef}},
	))
	require.NoError(t, err)
	require.Len(t, read.Msg.GetItems(), 1)
	require.Equal(t, liveRef.GetHash(), read.Msg.GetItems()[0].GetTxoRef().GetHash())
	// A key repeated in the request, even as a separate message, names one
	// UTxO, which the response returns once in first-request order.
	otherRef := &query.TxoRef{Hash: txid(0x11), Index: 0}
	read, err = cli.ReadUtxos(ctx, connect.NewRequest(
		&query.ReadUtxosRequest{Keys: []*query.TxoRef{
			otherRef, liveRef, spentRef, liveRef,
			{Hash: txid(0x11), Index: 0},
		}},
	))
	require.NoError(t, err)
	var readRefs []string
	for _, item := range read.Msg.GetItems() {
		readRefs = append(readRefs, fmt.Sprintf(
			"%x#%d",
			item.GetTxoRef().GetHash()[:1],
			item.GetTxoRef().GetIndex(),
		))
	}
	require.Equal(t, []string{"11#0", "10#1"}, readRefs)

	// Paging over an address returns its live outputs in reference order,
	// each once, and never the spent one.
	pred := addressPredicate(&utxorpcCardano.AddressPattern{
		PaymentPart: bytes.Repeat([]byte{0xA1}, lcommon.AddressHashSize),
	})
	var got []string
	token := ""
	for pages := 0; ; pages++ {
		require.Less(t, pages, 10, "paging did not end")
		res, err := cli.SearchUtxos(ctx, connect.NewRequest(
			&query.SearchUtxosRequest{
				Predicate: pred, MaxItems: 1, StartToken: token,
			},
		))
		require.NoError(t, err)
		for _, item := range res.Msg.GetItems() {
			got = append(got, fmt.Sprintf(
				"%x#%d",
				item.GetTxoRef().GetHash()[:1],
				item.GetTxoRef().GetIndex(),
			))
		}
		token = res.Msg.GetNextToken()
		if token == "" {
			break
		}
	}
	require.Equal(t, []string{"10#0", "10#1", "11#0"}, got)

	// The stake credential and the exact address find the same outputs.
	addrA, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0xA1}, lcommon.AddressHashSize),
		bytes.Repeat([]byte{0xB1}, lcommon.AddressHashSize),
	)
	require.NoError(t, err)
	rawA, err := addrA.Bytes()
	require.NoError(t, err)
	for _, p := range []*utxorpcCardano.AddressPattern{
		{ExactAddress: rawA},
		{DelegationPart: bytes.Repeat([]byte{0xB1}, lcommon.AddressHashSize)},
	} {
		res, err := cli.SearchUtxos(ctx, connect.NewRequest(
			&query.SearchUtxosRequest{Predicate: addressPredicate(p)},
		))
		require.NoError(t, err)
		require.Len(t, res.Msg.GetItems(), 3)
	}

	// A live page reports each output's lovelace, which the set stores only
	// inside the CBOR.
	livePage, err := core.LS.UtxosByAddressBoundedPage(
		ctx,
		&models.UtxoWithOrderingQuery{
			Limit: 10,
			AddressPatterns: []models.UtxoAddressPattern{{
				PaymentPart: bytes.Repeat(
					[]byte{0xA1},
					lcommon.AddressHashSize,
				),
			}},
		},
		100, 1<<20,
	)
	require.NoError(t, err)
	require.Len(t, livePage.Utxos, 3)
	for _, u := range livePage.Utxos {
		require.EqualValues(t, 2_000_000, u.Amount)
	}

	// An address with nothing live finds nothing.
	res, err := cli.SearchUtxos(ctx, connect.NewRequest(
		&query.SearchUtxosRequest{Predicate: addressPredicate(
			&utxorpcCardano.AddressPattern{
				PaymentPart: bytes.Repeat(
					[]byte{0xEE},
					lcommon.AddressHashSize,
				),
			},
		)},
	))
	require.NoError(t, err)
	require.Empty(t, res.Msg.GetItems())

	// An inline datum of a live output is found by its hash.
	decoded, err := gledger.NewTransactionOutputFromCbor(targetDatum)
	require.NoError(t, err)
	hash := decoded.DatumHash()
	require.NotNil(t, hash)
	rd, err := cli.ReadData(ctx, connect.NewRequest(
		&query.ReadDataRequest{Keys: [][]byte{hash.Bytes()}},
	))
	require.NoError(t, err)
	require.Len(t, rd.Msg.GetValues(), 1)
	// A field mask selects fields of each datum, and keeps the ledger tip.
	masked, err := cli.ReadData(ctx, connect.NewRequest(
		&query.ReadDataRequest{
			Keys:      [][]byte{hash.Bytes()},
			FieldMask: maskOf("key"),
		},
	))
	require.NoError(t, err)
	require.Len(t, masked.Msg.GetValues(), 1)
	require.Equal(t, hash.Bytes(), masked.Msg.GetValues()[0].GetKey())
	require.Empty(t, masked.Msg.GetValues()[0].GetNativeBytes())
	require.Nil(t, masked.Msg.GetValues()[0].GetCardano())
	require.NotNil(t, masked.Msg.GetLedgerTip())
	_, err = cli.ReadData(ctx, connect.NewRequest(
		&query.ReadDataRequest{Keys: [][]byte{bytes.Repeat([]byte{0x77}, 32)}},
	))
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))

	// The output carries the inline datum itself, not only its hash.
	datumRead, err := cli.ReadUtxos(ctx, connect.NewRequest(
		&query.ReadUtxosRequest{Keys: []*query.TxoRef{
			{Hash: txid(0x20), Index: 0},
		}},
	))
	require.NoError(t, err)
	require.Len(t, datumRead.Msg.GetItems(), 1)
	gotDatum := datumRead.Msg.GetItems()[0].GetCardano().GetDatum()
	require.Equal(t, hash.Bytes(), gotDatum.GetHash())
	require.Equal(
		t, int64(4242), gotDatum.GetPayload().GetBigInt().GetInt(),
	)
	rawDatum, err := data.Encode(datum)
	require.NoError(t, err)
	require.Equal(t, rawDatum, gotDatum.GetOriginalCbor())
}

// tipReportingLedger answers the UTxO reads with the ledger tip they were read
// at, as ledger.LedgerState does; its Tip is deliberately elsewhere.
type tipReportingLedger struct {
	UtxorpcLedgerState
	readTip ochainsync.Tip
}

func (l tipReportingLedger) UtxosByRefsBounded(
	context.Context, []models.UtxoId, int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	return nil, l.readTip, nil
}

func (l tipReportingLedger) UtxosByAddressBoundedPageAtTip(
	context.Context, *models.UtxoWithOrderingQuery, int, int64,
) (models.UtxoAddressPage, ochainsync.Tip, error) {
	return models.UtxoAddressPage{}, l.readTip, nil
}

// stubQueryDB serves a ledger whose UTxO reads report their own tip, as the
// real ledger does, and passes that tip through.
func TestStubQueryDBServesLedgerReadsAtTheirTip(t *testing.T) {
	t.Parallel()
	readTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(42, []byte{0x42}),
		BlockNumber: 7,
	}
	db := stubQueryDB(tipReportingLedger{readTip: readTip})
	_, tip, err := db.UtxosByRefsBounded(t.Context(), nil, 0)
	require.NoError(t, err)
	require.Equal(t, readTip, tip)
	_, tip, err = db.UtxosByAddressBoundedPage(
		t.Context(), &models.UtxoWithOrderingQuery{}, 1, 0,
	)
	require.NoError(t, err)
	require.Equal(t, readTip, tip)
}

// heldTipLedger is a core ledger mid fork switch: its raw tip is the
// fork's ancestor while readers are shown the tip from before the switch.
type heldTipLedger struct {
	datumFallbackLedger
	visible ochainsync.Tip
}

func (l *heldTipLedger) VisibleTip() ochainsync.Tip { return l.visible }

// A core node's query tip is the one readers are shown, so SearchUtxos and
// ReadData never report a fork switch's ancestor.
func TestLedgerQueryDatabaseTipIsVisibleTip(t *testing.T) {
	t.Parallel()
	ancestor := ochainsync.Tip{
		Point: ocommon.NewPoint(10, bytes.Repeat([]byte{0xa}, 32)), BlockNumber: 5,
	}
	prior := ochainsync.Tip{
		Point: ocommon.NewPoint(12, bytes.Repeat([]byte{0xb}, 32)), BlockNumber: 6,
	}
	l := &heldTipLedger{visible: prior}
	l.tip = func() ochainsync.Tip { return ancestor }
	tip, err := NewLedgerQueryDatabase(l).Tip()
	require.NoError(t, err)
	require.Equal(t, prior, tip)
}

func (l *heldTipLedger) SettledTip(context.Context) (ochainsync.Tip, error) {
	return l.visible, nil
}

// Datums answered wholly from the datum index bracket the read with the
// settled tip, so ReadData never reports a fork switch's ancestor.
func TestFeatureQueryDatabaseIndexedDatumsReportSettledTip(t *testing.T) {
	t.Parallel()
	core, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(t, core, dbtest.IndexerOptions{})
	require.NoError(t, err)
	raw := []byte{0x01}
	hash := lcommon.Blake2b256Hash(raw).Bytes()
	archive := testutil.NewPayloadArchive()
	datumDB.Metadata().(types.PayloadResolverSetter).SetPayloadResolver(archive)
	txn := datumDB.Transaction(t.Context(), true)
	defer txn.Rollback() //nolint:errcheck
	txn.Metadata().(types.PayloadLocatorSetter).SetPayloadLocator(archive)
	require.NoError(t, datumDB.SetDatum(raw, 1, txn))
	require.NoError(t, txn.Commit())
	ancestor := ochainsync.Tip{
		Point: ocommon.NewPoint(10, bytes.Repeat([]byte{0xa}, 32)), BlockNumber: 5,
	}
	prior := ochainsync.Tip{
		Point: ocommon.NewPoint(12, bytes.Repeat([]byte{0xb}, 32)), BlockNumber: 6,
	}
	l := &heldTipLedger{visible: prior}
	l.tip = func() ochainsync.Tip { return ancestor }
	db := NewFeatureLedgerQueryDatabase(l, datumDB, stableDatumGeneration, false, nil)

	got, tip, err := db.Datums(t.Context(), [][]byte{hash})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, prior, tip)
}
