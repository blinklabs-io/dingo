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

package forging

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// leiosClosureRebaseFixture is a ranking block's parent state holding two
// outputs, a certified closure spending the first, and a mempool that still
// holds the closure's transaction, a different transaction spending the same
// output, and an unrelated transaction spending the second.
type leiosClosureRebaseFixture struct {
	closureRaw [][]byte
	mempool    []MempoolTransaction
	validator  *leiosOverlayValidator
	unrelated  MempoolTransaction
}

func newLeiosClosureRebaseFixture(t *testing.T) leiosClosureRebaseFixture {
	t.Helper()
	closureCbor := makeMinimalTxCbor(t, 0x11, 0)
	// Same input as the closure transaction, a different fee.
	closureInput := make([]byte, 32)
	closureInput[0] = 0x11
	conflictCbor, err := cbor.Encode([]any{
		map[uint]any{
			0: cbor.Tag{
				Number:  258,
				Content: []any{[]any{closureInput, uint64(0)}},
			},
			1: []any{
				[]any{
					append([]byte{0x61}, make([]byte, 28)...),
					uint64(900000),
				},
			},
			2: uint64(300000),
		},
		map[uint]any{},
		true,
		nil,
	})
	require.NoError(t, err)
	unrelatedCbor := makeMinimalTxCbor(t, 0x55, 0)
	closureTx, err := conway.NewConwayTransactionFromCbor(closureCbor)
	require.NoError(t, err)
	conflictTx, err := conway.NewConwayTransactionFromCbor(conflictCbor)
	require.NoError(t, err)
	unrelatedTx, err := conway.NewConwayTransactionFromCbor(unrelatedCbor)
	require.NoError(t, err)
	require.NotEqual(t, closureTx.Hash(), conflictTx.Hash())
	require.Equal(t, closureTx.Inputs()[0], conflictTx.Inputs()[0])

	unrelated := MempoolTransaction{
		Hash: unrelatedTx.Hash().String(),
		Cbor: unrelatedCbor,
		Type: conway.TxTypeConway,
	}
	return leiosClosureRebaseFixture{
		closureRaw: [][]byte{blockTxFromMempool(t, closureCbor)},
		mempool: []MempoolTransaction{
			{
				Hash: closureTx.Hash().String(),
				Cbor: closureCbor,
				Type: conway.TxTypeConway,
			},
			{
				Hash: conflictTx.Hash().String(),
				Cbor: conflictCbor,
				Type: conway.TxTypeConway,
			},
			unrelated,
		},
		validator: &leiosOverlayValidator{
			base: map[utxoref.Key]struct{}{
				utxoref.ForInput(closureTx.Inputs()[0]):   {},
				utxoref.ForInput(unrelatedTx.Inputs()[0]): {},
			},
		},
		unrelated: unrelated,
	}
}

// An endorser block announced by a certifying ranking block extends the state
// after the certified closure. The closure's transactions are already applied
// there, and so is every input they spend, so neither the closure transaction
// nor one conflicting with it may be selected, although both are still valid
// against the parent state the validator sees.
func TestSelectValidLeiosTransactionsRebasesOntoCertifiedClosure(t *testing.T) {
	fixture := newLeiosClosureRebaseFixture(t)

	// Without the closure the parent state accepts the closure transaction,
	// which is what re-packed an already-certified closure.
	selected, _, err := selectValidLeiosTransactions(context.Background(),
		fixture.mempool,
		fixture.validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{},
	)
	require.NoError(t, err)
	require.Equal(t, fixture.mempool[0].Hash, selected[0].Hash)

	closure, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	selected, _, err = selectValidLeiosTransactions(context.Background(),
		fixture.mempool,
		fixture.validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{closure: closure},
	)
	require.NoError(t, err)
	require.Equal(t, []MempoolTransaction{fixture.unrelated}, selected)
}

// The closure is served as block_transaction CBOR, whose blake2b-256 is the
// manifest reference. The mempool keys transactions by transaction id, so the
// closure must be matched by id; the reference hash never matches.
func TestNewLeiosCertifiedClosureKeysByTransactionID(t *testing.T) {
	fixture := newLeiosClosureRebaseFixture(t)
	closure, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	require.True(t, closure.applies(fixture.mempool[0].Hash))
	require.False(t, closure.applies(
		lcommon.Blake2b256Hash(fixture.closureRaw[0]).String(),
	))
	require.False(t, closure.applies(fixture.unrelated.Hash))

	_, err = newLeiosCertifiedClosure([][]byte{{0x01}})
	require.Error(t, err)
}

// The forge loop's end-to-end path: a ranking block that certifies its
// parent's endorser block and announces a new one must leave the certified
// closure, and anything spending its inputs, out of the new endorser block.
func TestCheckAndForgeLeiosEBExcludesCertifiedClosure(t *testing.T) {
	fixture := newLeiosClosureRebaseFixture(t)
	caster := &forgerTestLeiosCaster{}
	forger := &BlockForger{
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:    time.Now,
		// No slot clock: the selection budget is this reserve from now.
		forgeEBSelectionReserve: time.Hour,
		leiosChecker:            &forgerTestLeiosChecker{allowed: true},
		eraParams: &mockPParamsProvider{
			pparams: &conway.ConwayProtocolParameters{},
		},
		leiosMempool: forgerTestMempoolProvider{
			txs: fixture.mempool,
		},
		leiosValidator: fixture.validator,
		leiosEBCaster:  caster,
		leiosCerts: &forgerTestLeiosCerts{
			closureTxs:   fixture.closureRaw,
			closureTxsOK: true,
		},
	}
	closure, err := forger.certifiedClosureForRebase(
		lcommon.NewBlake2b256(bytes.Repeat([]byte{0x33}, 32)),
		9,
	)
	require.NoError(t, err)
	announcement, err := forger.checkAndForgeLeiosEB(
		context.Background(),
		10,
		leiosSelectionBasis{closure: closure},
	)
	require.NoError(t, err)
	require.NotNil(t, announcement)
	require.Equal(
		t,
		[][]byte{blockTxFromMempool(t, fixture.unrelated.Cbor)},
		caster.txBodies,
	)
}

// parentPinnedValidator is leiosOverlayValidator with the ledger's
// parent-pinned session: the session opens only when the ledger tip is the
// requested parent.
type parentPinnedValidator struct {
	*leiosOverlayValidator
	tip        []byte
	gotParents [][]byte
}

func (v *parentPinnedValidator) WithTxValidationSessionAtParent(
	_ context.Context,
	parentHash []byte,
	fn func(
		validate TxValidationFunc,
		stillCurrent func() bool,
		commitIfCurrent func(func() error) (bool, error),
	) error,
) error {
	v.gotParents = append(v.gotParents, parentHash)
	if !bytes.Equal(parentHash, v.tip) {
		return fmt.Errorf(
			"%w: tip %x, parent %x",
			ErrTxValidationParentMismatch,
			v.tip,
			parentHash,
		)
	}
	return fn(
		v.ValidateTxWithOverlay,
		func() bool { return true },
		func(commit func() error) (bool, error) { return true, commit() },
	)
}

var _ ParentPinnedTxValidationSessionProvider = (*parentPinnedValidator)(nil)

// The forger builds on the primary chain tip while the tip gates let the
// ledger trail it by a short apply backlog. Endorser-block selection must not
// validate against that trailing state, which has not applied the parent's
// blocks or any certified closure they carry: it is pinned to the parent, and
// skipped while the ledger is elsewhere.
func TestCheckAndForgeLeiosEBRequiresLedgerAtParent(t *testing.T) {
	fixture := newLeiosClosureRebaseFixture(t)
	parent := bytes.Repeat([]byte{0x77}, 32)
	validator := &parentPinnedValidator{
		leiosOverlayValidator: fixture.validator,
		tip:                   bytes.Repeat([]byte{0x66}, 32),
	}
	caster := &forgerTestLeiosCaster{}
	forger := &BlockForger{
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:    time.Now,
		// No slot clock: the selection budget is this reserve from now.
		forgeEBSelectionReserve: time.Hour,
		leiosChecker:            &forgerTestLeiosChecker{allowed: true},
		eraParams: &mockPParamsProvider{
			pparams: &conway.ConwayProtocolParameters{},
		},
		leiosMempool: forgerTestMempoolProvider{
			txs: fixture.mempool,
		},
		leiosValidator: validator,
		leiosEBCaster:  caster,
	}

	announcement, err := forger.checkAndForgeLeiosEB(
		context.Background(),
		10,
		leiosSelectionBasis{parentHash: parent},
	)
	require.NoError(t, err)
	require.Nil(t, announcement, "a trailing ledger must not select")
	require.Empty(t, caster.hash)
	require.Equal(t, [][]byte{parent}, validator.gotParents)

	validator.tip = parent
	announcement, err = forger.checkAndForgeLeiosEB(
		context.Background(),
		10,
		leiosSelectionBasis{parentHash: parent},
	)
	require.NoError(t, err)
	require.NotNil(t, announcement)
	require.NotEmpty(t, caster.hash)
}

type leiosRecordingReceipt struct{}

func (leiosRecordingReceipt) MatchesLeiosAnnouncement(
	context.Context,
	lcommon.BlockHeader,
	[]byte,
	[][]byte,
) bool {
	return true
}

// leiosClosureProvider is a PreparedLeiosSelectionProvider over the overlay
// validator. It records what the selection hands it, so a test counts
// validations instead of timing them.
type leiosClosureProvider struct {
	*leiosOverlayValidator
	sessions       int
	digest         []byte
	seededConsumed int
	validated      []string
	admitted       [][]byte
}

func (p *leiosClosureProvider) WithPreparedLeiosSelection(
	ctx context.Context,
	_ []byte,
	_ uint64,
	fn func(
		func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func([]byte) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	p.sessions++
	p.digest = LeiosCertifiedClosureDigestFromContext(ctx)
	validate := func(
		raw []byte,
		consumed map[utxoref.Key]struct{},
		created map[utxoref.Key]lcommon.Utxo,
	) (lcommon.Transaction, error) {
		if p.validated == nil {
			p.seededConsumed = len(consumed)
		}
		tx, err := safedecode.DijkstraBlockTransaction(raw)
		if err != nil {
			return nil, err
		}
		p.validated = append(p.validated, tx.Hash().String())
		return tx, p.ValidateTxWithOverlay(tx, consumed, created, nil)
	}
	admit := func(raw []byte) error {
		p.admitted = append(p.admitted, raw)
		return nil
	}
	if err := fn(validate, nil, admit, func() bool { return true }); err != nil {
		return nil, err
	}
	return leiosRecordingReceipt{}, nil
}

func newLeiosClosureProviderForger(
	fixture leiosClosureRebaseFixture,
	provider *leiosClosureProvider,
	caster *forgerTestLeiosCaster,
) *BlockForger {
	return &BlockForger{
		logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:                     time.Now,
		forgeEBSelectionReserve: time.Hour,
		leiosChecker:            &forgerTestLeiosChecker{allowed: true},
		eraParams: &mockPParamsProvider{
			pparams: &conway.ConwayProtocolParameters{},
		},
		leiosMempool:   forgerTestMempoolProvider{txs: fixture.mempool},
		leiosValidator: provider,
		leiosEBCaster:  caster,
		leiosCerts: &forgerTestLeiosCerts{
			closureTxs:   fixture.closureRaw,
			closureTxsOK: true,
		},
	}
}

// A ranking block that certifies the previous endorser block and announces a
// new one still obtains a validation receipt: selection honours the closure
// and the receipt is minted under the closure's digest.
func TestCheckAndForgeLeiosEBMintsReceiptUnderCertifiedClosure(t *testing.T) {
	t.Parallel()
	fixture := newLeiosClosureRebaseFixture(t)
	provider := &leiosClosureProvider{leiosOverlayValidator: fixture.validator}
	caster := &forgerTestLeiosCaster{}
	forger := newLeiosClosureProviderForger(fixture, provider, caster)
	closure, err := forger.certifiedClosureForRebase(
		lcommon.NewBlake2b256(bytes.Repeat([]byte{0x33}, 32)),
		9,
	)
	require.NoError(t, err)
	require.NotEmpty(t, closure.digest)
	var receipt LeiosValidationReceipt
	announcement, err := forger.checkAndForgeLeiosEB(
		t.Context(),
		10,
		leiosSelectionBasis{
			closure:    closure,
			receipt:    &receipt,
			parentHash: []byte{0x01},
			slot:       10,
		},
	)
	require.NoError(t, err)
	require.NotNil(t, announcement)
	require.NotNil(t, receipt, "a closure basis must still mint a receipt")
	require.Equal(t, 1, provider.sessions)
	require.Equal(t, closure.digest, provider.digest)
	require.Equal(t, 1, provider.seededConsumed, "closure inputs seed consumed")
	require.Equal(
		t,
		[]string{fixture.mempool[1].Hash, fixture.unrelated.Hash},
		provider.validated,
		"the closure transaction is never validated; its conflict is refused",
	)
	require.Equal(
		t,
		[][]byte{blockTxFromMempool(t, fixture.unrelated.Cbor)},
		caster.txBodies,
	)
}

// Selection honours the closure even when called directly: the closure
// transaction is skipped without validation, and a transaction conflicting
// with it is refused by the seeded consumed set.
func TestSelectPreparedLeiosTransactionsHonoursClosure(t *testing.T) {
	t.Parallel()
	fixture := newLeiosClosureRebaseFixture(t)
	provider := &leiosClosureProvider{leiosOverlayValidator: fixture.validator}
	closure, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	selected, _, receipt, err := selectPreparedLeiosTransactions(
		t.Context(),
		fixture.mempool,
		provider,
		leiosSelectionLimits{},
		leiosSelectionBasis{closure: closure, parentHash: []byte{0x01}},
	)
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.Equal(t, []MempoolTransaction{fixture.unrelated}, selected)
	require.NotContains(t, provider.validated, fixture.mempool[0].Hash)
	require.Equal(t, closure.digest, provider.digest)
}

// A closure with no identity cannot bind a receipt, so the forger keeps that
// selection on the ordinary validator path and mints none.
func TestCheckAndForgeLeiosEBKeepsUnidentifiedClosureOffPreparedPath(
	t *testing.T,
) {
	t.Parallel()
	fixture := newLeiosClosureRebaseFixture(t)
	provider := &leiosClosureProvider{leiosOverlayValidator: fixture.validator}
	caster := &forgerTestLeiosCaster{}
	forger := newLeiosClosureProviderForger(fixture, provider, caster)
	closure, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	closure.digest = nil
	var receipt LeiosValidationReceipt
	_, err = forger.checkAndForgeLeiosEB(
		t.Context(),
		10,
		leiosSelectionBasis{
			closure:    closure,
			receipt:    &receipt,
			parentHash: []byte{0x01},
			slot:       10,
		},
	)
	require.NoError(t, err)
	require.Nil(t, receipt)
	require.Zero(t, provider.sessions)
}

func TestNewLeiosCertifiedClosureDigestCoversOrderedBytes(t *testing.T) {
	t.Parallel()
	fixture := newLeiosClosureRebaseFixture(t)
	a, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	b, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	require.Equal(t, a.digest, b.digest)
	other := [][]byte{blockTxFromMempool(t, makeMinimalTxCbor(t, 0x55, 0))}
	c, err := newLeiosCertifiedClosure(other)
	require.NoError(t, err)
	require.NotEqual(t, a.digest, c.digest)
}

type leiosClosureToken struct {
	raw []byte
	tx  lcommon.Transaction
}

func (t leiosClosureToken) Transaction() lcommon.Transaction { return t.tx }
func (t leiosClosureToken) BlockTransactionCbor() []byte     { return t.raw }

// leiosClosureParallelProvider adds the parallel selection capability, which
// selectPreparedLeiosTransactions prefers.
type leiosClosureParallelProvider struct {
	*leiosClosureProvider
}

func (p leiosClosureParallelProvider) WithParallelLeiosSelection(
	ctx context.Context,
	_ []byte,
	_ uint64,
	fn func(
		func([]byte) (PreparedLeiosTransaction, error),
		func(PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func(PreparedLeiosTransaction) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	p.sessions++
	p.digest = LeiosCertifiedClosureDigestFromContext(ctx)
	prepare := func(raw []byte) (PreparedLeiosTransaction, error) {
		tx, err := safedecode.DijkstraBlockTransaction(raw)
		return leiosClosureToken{raw: raw, tx: tx}, err
	}
	validate := func(
		token PreparedLeiosTransaction,
		consumed map[utxoref.Key]struct{},
		created map[utxoref.Key]lcommon.Utxo,
	) (lcommon.Transaction, error) {
		if p.validated == nil {
			p.seededConsumed = len(consumed)
		}
		tx := token.Transaction()
		p.validated = append(p.validated, tx.Hash().String())
		return tx, p.ValidateTxWithOverlay(tx, consumed, created, nil)
	}
	admit := func(token PreparedLeiosTransaction) error {
		p.admitted = append(p.admitted, token.BlockTransactionCbor())
		return nil
	}
	if err := fn(prepare, validate, nil, admit, func() bool { return true }); err != nil {
		return nil, err
	}
	return leiosRecordingReceipt{}, nil
}

func TestSelectParallelPreparedLeiosTransactionsHonoursClosure(t *testing.T) {
	t.Parallel()
	fixture := newLeiosClosureRebaseFixture(t)
	provider := leiosClosureParallelProvider{
		&leiosClosureProvider{leiosOverlayValidator: fixture.validator},
	}
	closure, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	selected, _, receipt, err := selectPreparedLeiosTransactions(
		t.Context(),
		fixture.mempool,
		provider,
		leiosSelectionLimits{},
		leiosSelectionBasis{closure: closure, parentHash: []byte{0x01}},
	)
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.Equal(t, []MempoolTransaction{fixture.unrelated}, selected)
	require.NotContains(t, provider.validated, fixture.mempool[0].Hash)
	require.Equal(t, 1, provider.seededConsumed)
	require.Equal(t, closure.digest, provider.digest)
}

// leiosBoundReceipt matches an announcement only under the certified closure
// digest it was minted with, which is how the ledger's receipt binds one.
type leiosBoundReceipt struct {
	closure []byte
}

func (r *leiosBoundReceipt) MatchesLeiosAnnouncement(
	ctx context.Context,
	_ lcommon.BlockHeader,
	_ []byte,
	_ [][]byte,
) bool {
	return bytes.Equal(LeiosCertifiedClosureDigestFromContext(ctx), r.closure)
}

// leiosBindingProvider mints a leiosBoundReceipt under the closure digest the
// selection context carries.
type leiosBindingProvider struct {
	*leiosClosureProvider
	minted *leiosBoundReceipt
}

func (p *leiosBindingProvider) WithPreparedLeiosSelection(
	ctx context.Context,
	parent []byte,
	slot uint64,
	fn func(
		func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		TxRefScriptSizeFunc,
		func([]byte) error,
		func() bool,
	) error,
) (LeiosValidationReceipt, error) {
	if _, err := p.leiosClosureProvider.WithPreparedLeiosSelection(
		ctx, parent, slot, fn,
	); err != nil {
		return nil, err
	}
	p.minted = &leiosBoundReceipt{
		closure: bytes.Clone(LeiosCertifiedClosureDigestFromContext(ctx)),
	}
	return p.minted, nil
}

// A ranking block that certifies its parent's endorser block and announces a
// new one hands its own announcement validator the selection receipt together
// with the certified closure's digest, so the announcement is accepted from
// the receipt and the full endorser-block validation is never reached.
func TestCheckAndForgeProductionReusesReceiptForCertifyingAnnouncement(
	t *testing.T,
) {
	t.Parallel()
	fixture := newLeiosClosureRebaseFixture(t)
	expectedClosure, err := newLeiosCertifiedClosure(fixture.closureRaw)
	require.NoError(t, err)
	creds := setupTestCredentials(t)
	block := newForgerTestBlock(10, 2)
	builder := &forgerTestBuilder{block: block, cbor: block.cbor}
	broadcaster := &forgerTestBroadcaster{}
	ebHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x33}, 32))
	rbHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x44}, 32))
	cert := &lcommon.LeiosEbCertificate{
		SlotNo:              9,
		EndorserBlockHash:   ebHash,
		Signers:             []byte{0x80},
		AggregatedSignature: make([]byte, lcommon.LeiosBlsSignatureSize),
	}
	provider := &leiosBindingProvider{
		leiosClosureProvider: &leiosClosureProvider{
			leiosOverlayValidator: fixture.validator,
		},
	}
	caster := &forgerTestLeiosCaster{}
	validations := 0
	fullValidations := 0
	var announcedClosure []byte
	var announcedReceipt LeiosValidationReceipt
	forger, err := NewBlockForger(ForgerConfig{
		Mode:             ModeProduction,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		Credentials:      creds,
		LeaderChecker:    forgerTestLeader{},
		BlockBuilder:     builder,
		BlockBroadcaster: broadcaster,
		SlotClock: forgerTestSlotClock{
			currentSlot:       10,
			chainTipSlot:      9,
			chainTipHash:      rbHash.Bytes(),
			slotsPerKESPeriod: 100,
		},
		LeiosCertificateProvider: &forgerTestLeiosCerts{
			closureTxs:   fixture.closureRaw,
			closureTxsOK: true,
			eligible: []LeiosCertifiedEndorserBlock{{
				SlotNo:            9,
				EndorserBlockHash: ebHash,
				Certificate:       cert,
				AnnouncingRbHash:  rbHash,
			}},
		},
		LeiosCertificationTimingChecker: forgerTestCertTiming{},
		LeiosParentAnnouncementProvider: &forgerTestLeiosParentAnnouncement{
			rbHash: rbHash, hash: ebHash, ok: true,
		},
		EraParams: &mockPParamsProvider{
			pparams: &conway.ConwayProtocolParameters{},
		},
		LeiosProduceChecker: &forgerTestLeiosChecker{allowed: true},
		LeiosEBBroadcaster:  caster,
		LeiosTxValidator:    provider,
		// Stands in for the node's validator: a receipt that matches the
		// announcement replaces full validation, anything else falls back.
		LeiosAnnouncementValidator: func(
			ctx context.Context,
			header lcommon.BlockHeader,
		) error {
			validations++
			announcedClosure = LeiosCertifiedClosureDigestFromContext(ctx)
			announcedReceipt = LeiosValidationReceiptFromContext(ctx)
			if announcedReceipt == nil ||
				!announcedReceipt.MatchesLeiosAnnouncement(
					ctx, header, header.PrevHash().Bytes(), caster.txBodies,
				) {
				fullValidations++
			}
			return nil
		},
		LeiosMempool: forgerTestMempoolProvider{txs: fixture.mempool},
		PromRegistry: prometheus.NewRegistry(),
	})
	require.NoError(t, err)

	require.NoError(t, forger.checkAndForgeProduction(t.Context()))

	require.Same(t, cert, builder.leiosData.Certificate)
	require.NotNil(t, builder.leiosData.Announcement)
	require.Equal(
		t,
		[][]byte{blockTxFromMempool(t, fixture.unrelated.Cbor)},
		caster.txBodies,
	)
	require.Equal(t, 1, provider.sessions)
	require.Equal(t, expectedClosure.digest, provider.digest)
	require.NotNil(t, provider.minted)
	require.Equal(t, 1, validations)
	require.Same(t, provider.minted, announcedReceipt)
	require.Equal(t, expectedClosure.digest, announcedClosure)
	require.Zero(t, fullValidations)
}

// spendTxCbor is a transaction spending one output and paying lovelace to a
// fixed address, so two of them over one input differ only in the amount.
func spendTxCbor(
	t *testing.T,
	input []byte,
	index uint64,
	lovelace uint64,
) []byte {
	t.Helper()
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: cbor.Tag{
				Number:  258,
				Content: []any{[]any{input, index}},
			},
			1: []any{
				[]any{append([]byte{0x61}, make([]byte, 28)...), lovelace},
			},
			2: uint64(200000),
		},
		map[uint]any{},
		true,
		nil,
	})
	require.NoError(t, err)
	return raw
}

// The state an endorser block extends holds the outputs its certified closure
// creates and lacks those the closure spends again. A candidate spending an
// output the closure leaves unspent is selectable, and one spending an output
// a later closure transaction consumed is not, on every selection path.
func TestSelectionSeesClosureCreatedOutputs(t *testing.T) {
	t.Parallel()
	first := makeMinimalTxCbor(t, 0x11, 0)
	firstTx, err := conway.NewConwayTransactionFromCbor(first)
	require.NoError(t, err)
	second := spendTxCbor(t, firstTx.Hash().Bytes(), 0, 1000000)
	secondTx, err := conway.NewConwayTransactionFromCbor(second)
	require.NoError(t, err)
	spendsSpent := MempoolTransaction{Type: conway.TxTypeConway}
	spendsSpent.Cbor = spendTxCbor(t, firstTx.Hash().Bytes(), 0, 900000)
	spendsLive := MempoolTransaction{Type: conway.TxTypeConway}
	spendsLive.Cbor = spendTxCbor(t, secondTx.Hash().Bytes(), 0, 900000)
	for _, candidate := range []*MempoolTransaction{&spendsSpent, &spendsLive} {
		tx, err := conway.NewConwayTransactionFromCbor(candidate.Cbor)
		require.NoError(t, err)
		candidate.Hash = tx.Hash().String()
	}
	require.NotEqual(t, secondTx.Hash(), spendsSpent.Hash)
	mempool := []MempoolTransaction{spendsSpent, spendsLive}
	closure, err := newLeiosCertifiedClosure([][]byte{
		blockTxFromMempool(t, first),
		blockTxFromMempool(t, second),
	})
	require.NoError(t, err)
	newValidator := func() *leiosOverlayValidator {
		return &leiosOverlayValidator{base: map[utxoref.Key]struct{}{
			utxoref.ForInput(firstTx.Inputs()[0]): {},
		}}
	}
	basis := leiosSelectionBasis{closure: closure, parentHash: []byte{0x01}}

	t.Run("validator", func(t *testing.T) {
		t.Parallel()
		selected, _, err := selectValidLeiosTransactions(
			t.Context(), mempool, newValidator(), leiosSelectionLimits{}, basis,
		)
		require.NoError(t, err)
		require.Equal(t, []MempoolTransaction{spendsLive}, selected)
	})
	t.Run("prepared", func(t *testing.T) {
		t.Parallel()
		provider := &leiosClosureProvider{leiosOverlayValidator: newValidator()}
		selected, _, _, err := selectPreparedLeiosTransactions(
			t.Context(), mempool, provider, leiosSelectionLimits{}, basis,
		)
		require.NoError(t, err)
		require.Equal(t, []MempoolTransaction{spendsLive}, selected)
	})
	t.Run("parallel prepared", func(t *testing.T) {
		t.Parallel()
		provider := leiosClosureParallelProvider{
			&leiosClosureProvider{leiosOverlayValidator: newValidator()},
		}
		selected, _, _, err := selectPreparedLeiosTransactions(
			t.Context(), mempool, provider, leiosSelectionLimits{}, basis,
		)
		require.NoError(t, err)
		require.Equal(t, []MempoolTransaction{spendsLive}, selected)
	})
}
