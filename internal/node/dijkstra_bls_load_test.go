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

package node

import (
	"testing"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestLoadLedgerStateConfigSelectsDijkstraBlsProofDomain(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		network     string
		proofDomain lcommon.DijkstraBlsProofDomain
		keyEncoding lcommon.DijkstraBlsKeyEncoding
		headerHash  lcommon.DijkstraHeaderHashEncoding
	}{
		{
			"dijkstra",
			lcommon.DijkstraBlsProofDomainLegacySig,
			lcommon.DijkstraBlsKeyEncodingCompressed,
			lcommon.DijkstraHeaderHashFullCbor,
		},
		{
			"musashi",
			lcommon.DijkstraBlsProofDomainPop,
			lcommon.DijkstraBlsKeyEncodingUncompressed,
			lcommon.DijkstraHeaderHashBodyAndSignature,
		},
		{
			"preview",
			lcommon.DijkstraBlsProofDomainPop,
			lcommon.DijkstraBlsKeyEncodingUncompressed,
			lcommon.DijkstraHeaderHashBodyAndSignature,
		},
	} {
		t.Run(tc.network, func(t *testing.T) {
			t.Parallel()
			cfg := &config.Config{Network: tc.network}
			nodeCfg, err := nodestorage.LoadNodeConfig(cfg)
			require.NoError(t, err)
			ledgerCfg := loadLedgerStateConfig(
				cfg,
				nodeCfg,
				nil,
				nil,
				nil,
				nil,
			)
			require.Equal(
				t,
				tc.proofDomain,
				ledgerCfg.DijkstraBlsProofDomain,
			)
			require.Equal(
				t,
				tc.keyEncoding,
				ledgerCfg.DijkstraBlsKeyEncoding,
			)
			require.Equal(
				t,
				tc.headerHash,
				ledgerCfg.DijkstraHeaderHashEncoding,
			)
			require.True(
				t,
				ledgerCfg.EnableDijkstra,
				"load must know the same implemented eras as serve",
			)
		})
	}
}
