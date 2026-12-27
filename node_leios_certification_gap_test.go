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

package dingo

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/leios"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// The Leios managers derive their windows from the ledger's protocol
// parameters: with a certification gap of 120 slots, a vote and a quorum a
// minute after the announcement are still in time, past the configured
// 20-slot deadline.
func TestLeiosManagersFollowLedgerCertificationGap(t *testing.T) {
	t.Parallel()

	nodeCfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("musashi"),
	)
	require.NoError(t, err)
	genesis := nodeCfg.DijkstraGenesis()
	genesis.LeiosAnnouncementPeriodLength = 20_000
	genesis.LeiosVotePeriodLength = 30_000
	genesis.LeiosDiffusionPeriodLength = 30_000
	// The wall clock is about a minute into the first epoch.
	nodeCfg.ShelleyGenesis().SystemStart = time.Now().Add(-time.Minute)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(t, nil)
	require.NoError(t, err)
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Stop)
	cm, err := chain.NewManager(context.Background(), db, bus)
	require.NoError(t, err)
	require.NoError(
		t,
		cm.SetLedger(nodeTestSecurityParamLedger{securityParam: 432}),
	)
	registry := prometheus.NewRegistry()
	dataDir := t.TempDir()
	loadLiveUtxoSetFamiliesAtOrigin(t, db, dataDir)
	n := &Node{
		config: NewConfig(
			WithDatabasePath(dataDir),
			WithLogger(logger),
			WithNetwork("musashi"),
			WithCardanoNodeConfig(nodeCfg),
			WithPrometheusRegistry(registry),
		),
		eventBus:     bus,
		db:           db,
		chainManager: cm,
		ctx:          t.Context(),
	}
	require.NoError(t, n.openUtxoSet())
	t.Cleanup(func() { require.NoError(t, n.closeUtxoSet()) })
	ledgerState, err := ledger.NewLedgerState(n.ledgerStateConfig())
	require.NoError(t, err)
	n.setLedgerState(ledgerState)
	require.NoError(t, ledgerState.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, ledgerState.Close()) })
	gap, err := ledgerState.LeiosCertificationGap(1)
	require.NoError(t, err)
	require.Equal(t, uint64(120), gap)

	require.NoError(t, n.initLeiosVoteManager(t.Context()))
	t.Cleanup(func() { require.NoError(t, n.leiosVoteManager.Stop()) })
	require.NoError(t, n.initLeiosPipelineManager(t.Context()))
	t.Cleanup(func() { require.NoError(t, n.leiosPipelineManager.Stop()) })

	ebHash := lcommon.NewBlake2b256([]byte("long-gap-eb"))
	require.NoError(t, n.leiosVoteManager.HandleLegacyVote(
		"peer",
		lcommon.LeiosLegacyVote{
			SlotNo:            1,
			EndorserBlockHash: ebHash,
			VoterId:           0,
			VoteSignature:     make([]byte, 48),
		},
	))
	families, err := registry.Gather()
	require.NoError(t, err)
	var reasons []string
	for _, family := range families {
		if family.GetName() != "dingo_metrics_leios_votes_rejected_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				reasons = append(reasons, label.GetValue())
			}
		}
	}
	require.NotEmpty(t, reasons, "an unsigned vote must be rejected")
	require.NotContains(t, reasons, "slot_window")

	n.leiosPipelineManager.ObserveEndorserBlock(1, ebHash)
	bus.Publish(leios.EbQuorumEventType, event.NewEvent(
		leios.EbQuorumEventType,
		leios.EbQuorumEvent{
			SlotNo:            1,
			EndorserBlockHash: ebHash,
			AnnouncingRbHash:  lcommon.NewBlake2b256([]byte("long-gap-rb")),
			Certificate:       &lcommon.LeiosEbCertificate{},
		},
	))
	// The endorser block was observed before the quorum, so it is certified
	// without the announcing block being on the chain.
	testutil.WaitForCondition(t, func() bool {
		return len(n.leiosPipelineManager.EligibleCertifiedEbs()) == 1
	}, 5*time.Second, "certificate discarded before the certification gap")
}
