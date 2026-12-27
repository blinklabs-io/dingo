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
	"errors"
	"testing"

	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Any chain can fork into Dijkstra, whose ranking blocks certify endorser
// blocks, so a default-run-mode node off the Leios prototype network must be
// able to verify a certificate and fetch the endorser block it certifies.
func TestNodeRunActivatesLeiosForDefaultRunMode(t *testing.T) {
	t.Parallel()

	fixture, err := testfixtures.GenerateCertifiedEndorserBlock(100)
	require.NoError(t, err)
	certificate := fixture.Certifier.BlockBody.LeiosCertificate

	n := newAPIPluginRuntimeNode(t)
	require.False(t, n.config.isMusashiNetwork())
	require.Empty(t, n.config.cfg.StartEra)

	errProbe := errors.New("probe done")
	var verifyErr error
	var enableLeios, enableTxFetch, followsChain bool
	// An API provider starts after the Leios managers and Ouroboros exist.
	probe := &apiLifecycleProbe{onStart: func() error {
		verifyErr = n.ledgerStateConfig().ValidateLeiosCertificate(
			0,
			fixture.Certifier.PrevHash().Bytes(),
			certificate.Signers,
			certificate.AggregatedSignature,
		)
		enableLeios = n.ouroborosConfig.EnableLeios
		enableTxFetch = n.ouroborosConfig.EnableLeiosTxFetch
		followsChain = n.ouroborosConfig.LeiosFollowsChain
		return errProbe
	}}
	registerAPIProbe(
		t,
		n.pluginHost,
		plugin.CapabilityAPIBlockfrost,
		"probe",
		probe,
	)
	selectAPIProbe(n, plugin.CapabilityAPIBlockfrost, "probe", 13000)

	require.ErrorIs(t, n.Run(context.Background()), errProbe)
	// The empty ledger has no committee, so the certificate cannot verify;
	// what matters is that a verifier answers.
	require.Error(t, verifyErr)
	assert.NotContains(
		t,
		verifyErr.Error(),
		"leios vote manager is unavailable",
	)
	assert.True(t, enableLeios, "leios-notify and leios-fetch offered")
	assert.True(t, enableTxFetch, "endorser transactions fetched")
	assert.True(t, followsChain, "requests wait for the chain and the peer")
}
