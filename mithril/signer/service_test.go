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

package signer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	dingo "github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mithril"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serviceConfig configures an enabled signer on the generated pool keys,
// pointed at endpoint.
func serviceConfig(
	keys poolKeys,
	endpoint string,
) *config.Config {
	cfg := &config.Config{Network: "devnet"}
	cfg.Mithril.AllowInsecureHTTP = true
	cfg.Mithril.Signer = config.MithrilSignerConfig{
		Enabled:            true,
		KESKey:             keys.kes,
		OperationalCert:    keys.opCert,
		ColdVKey:           keys.coldVKey,
		STMKey:             keys.stmKey,
		AggregatorEndpoint: endpoint,
	}
	return cfg
}

func serviceEnv(slot func() (uint64, bool, error)) dingo.NodeServiceEnv {
	return dingo.NodeServiceEnv{
		Logger:         slog.New(slog.NewJSONHandler(io.Discard, nil)),
		PromRegistry:   prometheus.NewRegistry(),
		ShelleyGenesis: testGenesis(),
		LedgerView:     fakeLedger{},
		WallClockSlot:  slot,
		// The signer reads its own pool's stake to register; no signer set
		// is published here, so nothing else is asked.
		PoolStakes: func(
			_ uint64, pools []lcommon.PoolKeyHash,
		) ([]uint64, error) {
			stakes := make([]uint64, len(pools))
			for i := range stakes {
				stakes[i] = 1000
			}
			return stakes, nil
		},
	}
}

// registrationAggregator is an aggregator that is empty apart from recording
// the signer's registration.
func registrationAggregator(
	t *testing.T,
) (*httptest.Server, <-chan map[string]any) {
	t.Helper()
	registrations := make(chan map[string]any, 4)
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/epoch-settings":
				writeJSON(w, map[string]any{
					"epoch":           testEpoch,
					"current_signers": []any{},
					"next_signers":    []any{},
				})
			case "/register-signer":
				registrations <- decodeBody(t, r)
				w.WriteHeader(http.StatusCreated)
			default:
				// Stake lookups after registration; the signer retries.
				http.NotFound(w, r)
			}
		},
	))
	t.Cleanup(srv.Close)
	return srv, registrations
}

func TestServiceRegistersWithAggregator(t *testing.T) {
	t.Parallel()
	srv, registrations := registrationAggregator(t)
	cfg := serviceConfig(newPoolKeys(t, testOpCertStartPeriod), srv.URL)

	stop, err := Service(cfg)(
		t.Context(),
		serviceEnv(func() (uint64, bool, error) { return testSlot, true, nil }),
	)
	require.NoError(t, err)
	got := testutil.RequireReceive(t, registrations, testWait, "registration")
	assert.Equal(t, float64(testEpoch+1), got["epoch"])
	assert.Equal(t, float64(testRelativeKESPeriod), got["kes_period"])
	assert.Contains(t, got["party_id"], "pool1")
	stop()
	// Stop is idempotent.
	stop()
}

func TestServiceRestartReusesMetricsAndRegistrationProgress(t *testing.T) {
	t.Parallel()
	srv, registrations := registrationAggregator(t)
	progress := &roundProgress{}
	service := serviceWithProgress(
		serviceConfig(newPoolKeys(t, testOpCertStartPeriod), srv.URL),
		progress,
	)
	env := serviceEnv(func() (uint64, bool, error) {
		return testSlot, true, nil
	})

	stop, err := service(t.Context(), env)
	require.NoError(t, err)
	testutil.RequireReceive(t, registrations, testWait, "first registration")
	require.Eventually(t, func() bool {
		return progress.isRegistered(testEpoch)
	}, testWait, time.Millisecond)
	stop()

	stop, err = service(t.Context(), env)
	require.NoError(t, err)
	defer stop()
	testutil.RequireNoReceive(
		t,
		registrations,
		100*time.Millisecond,
		"duplicate registration after service restart",
	)
}

func TestServiceFailsOnInvalidCredentials(t *testing.T) {
	t.Parallel()
	keys := newPoolKeys(t, testOpCertStartPeriod)
	cfg := serviceConfig(keys, "https://aggregator.example/aggregator")
	cfg.Mithril.Signer.ColdVKey = filepath.Join(t.TempDir(), "absent.vkey")

	_, err := Service(cfg)(
		t.Context(),
		serviceEnv(func() (uint64, bool, error) { return testSlot, true, nil }),
	)
	require.ErrorContains(t, err, "load cold verification key")
}

func TestServiceDefersWhenSlotCannotBePlaced(t *testing.T) {
	t.Parallel()
	keys := newPoolKeys(t, testOpCertStartPeriod)
	cfg := serviceConfig(keys, "https://aggregator.example/aggregator")
	cfg.Mithril.AllowInsecureHTTP = false

	// Credentials are valid but the wall-clock slot is not known yet: the
	// service starts, and its first registration waits for the slot.
	stop, err := Service(cfg)(
		t.Context(),
		serviceEnv(func() (uint64, bool, error) { return 0, false, nil }),
	)
	require.NoError(t, err)
	stop()

	// A failing slot clock is not the same as one that is merely not ready.
	_, err = Service(cfg)(
		t.Context(),
		serviceEnv(func() (uint64, bool, error) {
			return 0, false, errors.New("history unreadable")
		}),
	)
	require.ErrorContains(t, err, "history unreadable")
}

func TestSignerEndpoint(t *testing.T) {
	t.Parallel()
	var cfg config.MithrilConfig

	// Nothing configured on a network with a published aggregator.
	preprod, err := signerEndpoint(cfg, "preprod")
	require.NoError(t, err)
	assert.Contains(t, preprod, "preprod")

	cfg.AggregatorURL = "https://bootstrap.example/aggregator"
	endpoint, err := signerEndpoint(cfg, "preprod")
	require.NoError(t, err)
	assert.Equal(t, cfg.AggregatorURL, endpoint)

	cfg.Signer.AggregatorEndpoint = "https://signer.example/aggregator"
	endpoint, err = signerEndpoint(cfg, "preprod")
	require.NoError(t, err)
	assert.Equal(t, cfg.Signer.AggregatorEndpoint, endpoint)

	// A network without a published aggregator needs an explicit endpoint.
	_, err = signerEndpoint(config.MithrilConfig{}, "devnet")
	require.ErrorContains(
		t,
		err,
		"mithril.signer.aggregatorEndpoint is required",
	)
}

// A ledger that cannot answer for the epoch yet leaves the Cardano stake
// distribution for a later round instead of failing this one; any other error
// still fails it.
func TestStakeDistributionReportsAnUnavailableSnapshotAsMissingData(
	t *testing.T,
) {
	t.Parallel()
	failWith := func(
		err error,
	) func(uint64) (map[lcommon.PoolKeyHash]uint64, error) {
		return func(uint64) (map[lcommon.PoolKeyHash]uint64, error) {
			return nil, err
		}
	}
	_, err := stakeDistribution(failWith(fmt.Errorf(
		"%w: epoch 7 mark snapshot is empty",
		ledger.ErrLeaderStakeSnapshotUnavailable,
	)))(7)
	require.ErrorIs(t, err, mithril.ErrSignedDataUnavailable)
	require.ErrorIs(t, err, ledger.ErrLeaderStakeSnapshotUnavailable)

	closed := errors.New("database closed")
	_, err = stakeDistribution(failWith(closed))(7)
	require.ErrorIs(t, err, closed)
	require.NotErrorIs(t, err, mithril.ErrSignedDataUnavailable)
}

// TestNodeRunsTheSigner starts a node with the signer service enabled against
// a stub aggregator: the signer reaches the aggregator once the node's slot
// clock is usable, and the node stops it on shutdown. The stub answers 404 to
// every request, and the first request, to /epoch-settings, is what shows the
// service ran.
func TestNodeRunsTheSigner(t *testing.T) {
	t.Parallel()
	requests := make(chan string, 16)
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			select {
			case requests <- r.URL.Path:
			default:
			}
			http.NotFound(w, r)
		},
	))
	t.Cleanup(srv.Close)
	keys := newPoolKeys(t, 0)

	cardanoCfg, err := cardano.NewCardanoNodeConfigFromFile(
		filepath.Join("..", "..", "config", "cardano", "devnet", "config.json"),
	)
	require.NoError(t, err)
	// A recent start keeps the wall clock inside the confirmed era history
	// of a node that has applied nothing yet.
	cardanoCfg.ShelleyGenesis().SystemStart = time.Now().Add(-time.Second)
	node, err := dingo.New(dingo.NewConfig(
		dingo.WithDatabasePath(t.TempDir()),
		dingo.WithNetwork("devnet"),
		dingo.WithCardanoNodeConfig(cardanoCfg),
		dingo.WithNetworkMagic(cardanoCfg.ShelleyGenesis().NetworkMagic),
		dingo.WithPrometheusRegistry(prometheus.NewRegistry()),
		dingo.WithStorageMode(dingo.StorageModeCore),
		dingo.WithListeners(dingo.ListenerConfig{
			ListenNetwork: "tcp",
			ListenAddress: "127.0.0.1:0",
		}),
		dingo.WithMidnightConfig(dingo.MidnightConfig{Port: 0}),
		// The built-in UTxO RPC server defaults to a fixed port, which
		// another node on the host can hold; port 0 takes an ephemeral one.
		dingo.WithPluginSelection(
			hostplugin.CapabilityAPIUtxorpc,
			hostplugin.Selection{
				Provider: "builtin",
				Config:   map[string]any{"port": uint(0)},
			},
		),
		dingo.WithShutdownTimeout(5*time.Second),
		dingo.WithNodeService(Service(serviceConfig(keys, srv.URL))),
	))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- node.Run(ctx) }()

	// Run returning before the signer calls the aggregator means the node
	// failed to start; report its error instead of waiting out the request.
	select {
	case path := <-requests:
		assert.Equal(t, "/epoch-settings", path, "the signer's first request")
	case err := <-done:
		require.FailNow(t, "node stopped before the signer called the aggregator", "Run: %v", err)
	case <-time.After(testutil.AsyncWait):
		require.FailNow(t, "timeout waiting for the signer's first request")
	}

	require.NoError(t, node.Stop())
	cancel()
	require.NoError(
		t,
		testutil.RequireReceive(t, done, testutil.AsyncWait, "Run returns"),
	)
}

func TestServiceForChainsRunsEachChainsOwnSigner(t *testing.T) {
	t.Parallel()
	srv, registrations := registrationAggregator(t)
	service := ServiceForChains([]config.NamedChainConfig{
		{Name: "off", Config: &config.Config{}},
		{Name: "missing", Config: nil},
		{
			Name:   "on",
			Config: serviceConfig(newPoolKeys(t, testOpCertStartPeriod), srv.URL),
		},
	})
	slot := func() (uint64, bool, error) { return testSlot, true, nil }
	for _, name := range []string{"off", "missing", "unknown"} {
		env := serviceEnv(slot)
		env.ChainName = name
		stop, err := service(t.Context(), env)
		require.NoError(t, err, name)
		assert.Nil(t, stop, name)
	}

	env := serviceEnv(slot)
	env.ChainName = "on"
	stop, err := service(t.Context(), env)
	require.NoError(t, err)
	require.NotNil(t, stop)
	defer stop()
	testutil.RequireReceive(t, registrations, testWait, "registration")
}
