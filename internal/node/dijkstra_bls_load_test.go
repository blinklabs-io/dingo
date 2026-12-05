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
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func TestLoadWithDBSelectsDijkstraBlsProofDomain(t *testing.T) {
	// Not t.Parallel: replaces the package-level newLedgerStateForLoad seam.
	stop := errors.New("ledger config captured")
	prior := newLedgerStateForLoad
	t.Cleanup(func() { newLedgerStateForLoad = prior })
	var captured ledger.LedgerStateConfig
	newLedgerStateForLoad = func(c ledger.LedgerStateConfig) (*ledger.LedgerState, error) { captured = c; return nil, stop }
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
			// LoadWithDB drops deferred indexes before it reaches the seam, so
			// each network gets its own database.
			db := newTestDB(t)
			err := LoadWithDB(
				context.Background(),
				&config.Config{Network: tc.network},
				slog.New(slog.NewTextHandler(io.Discard, nil)),
				"unused",
				db,
			)
			require.ErrorIs(t, err, stop)
			require.Equal(
				t,
				tc.proofDomain,
				captured.DijkstraBlsProofDomain,
			)
			require.Equal(
				t,
				tc.keyEncoding,
				captured.DijkstraBlsKeyEncoding,
			)
			require.Equal(
				t,
				tc.headerHash,
				captured.DijkstraHeaderHashEncoding,
			)
			require.True(
				t,
				captured.EnableDijkstra,
				"load must know the same implemented eras as serve",
			)
		})
	}
}
