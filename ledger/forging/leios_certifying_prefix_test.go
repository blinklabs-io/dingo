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
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// zeroMeasureProvider hands the selection a reference-script measure that
// charges nothing, which the Dijkstra ranking capacity needs and the base
// provider leaves nil.
type zeroMeasureProvider struct {
	*leiosBindingProvider
}

func (p *zeroMeasureProvider) WithPreparedLeiosSelection(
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
	return p.leiosBindingProvider.WithPreparedLeiosSelection(
		ctx,
		parent,
		slot,
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ TxRefScriptSizeFunc,
			admit func([]byte) error,
			stillCurrent func() bool,
		) error {
			return fn(
				validate,
				func(
					lcommon.Transaction,
					map[utxoref.Key]struct{},
					map[utxoref.Key]lcommon.Utxo,
				) (uint64, error) {
					return 0, nil
				},
				admit,
				stillCurrent,
			)
		},
	)
}

// forgeWithDijkstraLimits forges one production block under Dijkstra
// parameters that admit one mempool transaction into the ranking block, with
// or without an eligible certificate, and returns the builder that received
// the block's Leios data.
func forgeWithDijkstraLimits(t *testing.T, certify bool) *forgerTestBuilder {
	t.Helper()

	fixture := newLeiosClosureRebaseFixture(t)
	second := makeMinimalTxCbor(t, 0x66, 0)
	secondTx, err := conway.NewConwayTransactionFromCbor(second)
	require.NoError(t, err)
	fixture.mempool = append(fixture.mempool, MempoolTransaction{
		Hash: secondTx.Hash().String(),
		Cbor: second,
		Type: conway.TxTypeConway,
	})
	fixture.validator.base[utxoref.ForInput(secondTx.Inputs()[0])] = struct{}{}
	creds := setupTestCredentials(t)
	block := newForgerTestBlock(10, 2)
	builder := &forgerTestBuilder{block: block, cbor: block.cbor}
	ebHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x33}, 32))
	rbHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x44}, 32))
	cert := &lcommon.LeiosEbCertificate{
		SlotNo:              9,
		EndorserBlockHash:   ebHash,
		Signers:             []byte{0x80},
		AggregatedSignature: make([]byte, lcommon.LeiosBlsSignatureSize),
	}
	var eligible []LeiosCertifiedEndorserBlock
	if certify {
		eligible = []LeiosCertifiedEndorserBlock{{
			SlotNo:            9,
			EndorserBlockHash: ebHash,
			Certificate:       cert,
			AnnouncingRbHash:  rbHash,
		}}
	}
	provider := &zeroMeasureProvider{
		leiosBindingProvider: &leiosBindingProvider{
			leiosClosureProvider: &leiosClosureProvider{
				leiosOverlayValidator: fixture.validator,
			},
		},
	}
	// The body size admits one mempool transaction into the ranking block.
	pparams := &dijkstra.DijkstraProtocolParameters{
		MaxEndorserBlockTxsSize:        260000,
		MaxEndorserBlockReferencesSize: 40000,
	}
	pparams.MaxBlockBodySize = 130
	pparams.MaxTxSize = 16384
	forger, err := NewBlockForger(ForgerConfig{
		Mode:             ModeProduction,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		Credentials:      creds,
		LeaderChecker:    forgerTestLeader{},
		BlockBuilder:     builder,
		BlockBroadcaster: &forgerTestBroadcaster{},
		SlotClock: forgerTestSlotClock{
			currentSlot:       10,
			chainTipSlot:      9,
			chainTipHash:      rbHash.Bytes(),
			slotsPerKESPeriod: 100,
		},
		LeiosCertificateProvider: &forgerTestLeiosCerts{
			closureTxs:   fixture.closureRaw,
			closureTxsOK: true,
			eligible:     eligible,
		},
		LeiosCertificationTimingChecker: forgerTestCertTiming{},
		LeiosParentAnnouncementProvider: &forgerTestLeiosParentAnnouncement{
			rbHash: rbHash, hash: ebHash, ok: true,
		},
		EraParams:           &mockPParamsProvider{pparams: pparams},
		LeiosProduceChecker: &forgerTestLeiosChecker{allowed: true},
		LeiosEBBroadcaster:  &forgerTestLeiosCaster{},
		LeiosTxValidator:    provider,
		LeiosAnnouncementValidator: func(
			context.Context,
			lcommon.BlockHeader,
		) error {
			return nil
		},
		LeiosMempool: forgerTestMempoolProvider{txs: fixture.mempool},
		PromRegistry: prometheus.NewRegistry(),
	})
	require.NoError(t, err)

	require.NoError(t, forger.checkAndForgeProduction(t.Context()))

	return builder
}

// A ranking block that embeds a certificate may carry no transactions, so
// the transactions that fit its body are not a ranking prefix: the endorser
// block it announces is built from them, and a prefix would make the builder
// drop the announcement. Dijkstra parameters set the ranking limits that
// select the prefix; Conway parameters set none, so they never show it.
func TestCertifyingBlockCarriesNoRankingPrefix(t *testing.T) {
	t.Parallel()

	builder := forgeWithDijkstraLimits(t, true)

	require.NotNil(t, builder.leiosData.Certificate)
	require.NotNil(t, builder.leiosData.Announcement)
	require.Empty(
		t,
		builder.leiosData.rankingTransactions,
		"a certifying ranking block carries no transactions, so no ranking prefix may be selected for it",
	)
}

// A Dijkstra ranking block that certifies nothing carries transactions of
// its own, so the ranking limits still select its prefix.
func TestDijkstraBlockWithoutCertificateStillGetsRankingPrefix(t *testing.T) {
	t.Parallel()

	builder := forgeWithDijkstraLimits(t, false)

	require.NotNil(t, builder.leiosData)
	require.Nil(t, builder.leiosData.Certificate)
	require.NotEmpty(
		t,
		builder.leiosData.rankingTransactions,
		"a block that certifies nothing keeps its ranking prefix",
	)
}
