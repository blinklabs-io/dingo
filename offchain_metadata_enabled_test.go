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
	"net/http"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type refusingTransport struct{}

func (refusingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("no network in tests")
}

// offchainMetadataCases are the settings a caller can give, and whether the
// fetcher runs for each in API storage mode.
var offchainMetadataCases = []struct {
	name    string
	setting *bool
	runs    bool
}{
	{name: "unset", runs: true},
	{name: "enabled", setting: new(true), runs: true},
	{name: "disabled", setting: new(false), runs: false},
}

// The start decision Run and reinitializeAPIServers share is covered here for
// every setting, so the node-level tests below need only the disabled case.
func TestOffchainMetadataSettingControlsFetcherStart(t *testing.T) {
	t.Parallel()

	for _, tc := range offchainMetadataCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n, err := New(storageRequirementsTestConfig(
				WithStorageMode(StorageModeAPI),
				WithOffchainMetadataConfig(
					OffchainMetadataConfig{Enabled: tc.setting},
				),
			))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, n.Stop()) })

			consumers, err := n.enabledStorageConsumers()
			require.NoError(t, err)
			var found bool
			for _, consumer := range consumers {
				if consumer.name == "off-chain metadata fetcher" {
					found = true
					assert.Equal(t, tc.runs, consumer.enabled)
				}
			}
			assert.True(t, found)
			assert.Equal(t, tc.runs, n.offchainMetadataFetcherEnabled())
		})
	}
}

// Core storage mode never starts the fetcher, whatever the setting.
func TestOffchainMetadataFetcherOffInCoreMode(t *testing.T) {
	t.Parallel()

	n, err := New(storageRequirementsTestConfig(
		WithStorageMode(StorageModeCore),
		WithOffchainMetadataConfig(
			OffchainMetadataConfig{Enabled: new(true)},
		),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, n.Stop()) })
	assert.False(t, n.offchainMetadataFetcherEnabled())
}

// An internal config built by hand, not through LoadConfig, carries no
// setting and must leave the fetcher on.
func TestOffchainMetadataEnabledForHandBuiltInternalConfig(t *testing.T) {
	t.Parallel()

	cfg, err := NewConfigFromInternal(
		&internalconfig.Config{}, nil, nil, nil, nil,
	)
	require.NoError(t, err)
	n := &Node{config: cfg}
	assert.True(t, n.offchainMetadataSettingEnabled())
}

// stubTokenRegistry keeps the sync off the network. A caller's transport is
// refused unless private addresses are allowed.
func stubTokenRegistry() ConfigOptionFunc {
	return WithTokenRegistryConfig(TokenRegistryConfig{
		Enabled:               true,
		AllowPrivateAddresses: true,
		HTTPClient:            &http.Client{Transport: refusingTransport{}},
	})
}

// A disabled fetcher does not take the token registry sync with it: the sync
// has its own switch.
func TestRunSkipsDisabledOffchainMetadataFetcher(t *testing.T) {
	t.Parallel()

	n, writer, runErr, _ := startIndexerNode(
		t, t.TempDir(), func(n *Node) {
			WithOffchainMetadataConfig(
				OffchainMetadataConfig{Enabled: new(false)},
			)(&n.config)
			stubTokenRegistry()(&n.config)
		},
	)
	requireWriterStarted(t, writer, runErr)
	requireStartupComplete(t, n, runErr)

	assert.Nil(t, n.offchainMetadataFetcher, "off-chain metadata fetcher")
	assert.NotNil(t, n.tokenRegistrySync, "token registry sync started")
}

func TestReinitializeAPIServersSkipsDisabledOffchainMetadataFetcher(
	t *testing.T,
) {
	t.Parallel()

	n, _ := newLiveLifecycleTestNodeWithStorageMode(
		t,
		1,
		nil,
		disabledLiveLifecycleTestWorkerPoolCfg,
		StorageModeCore,
	)
	WithStorageMode(StorageModeAPI)(&n.config)
	// No API server has to listen for this path.
	for _, capability := range []plugin.Capability{
		plugin.CapabilityAPIUtxorpc,
		plugin.CapabilityAPIBlockfrost,
		plugin.CapabilityAPIKupo,
		plugin.CapabilityAPIMesh,
		plugin.CapabilityAPIMcp,
		plugin.CapabilityAPIOgmios,
	} {
		WithPluginSelection(capability, plugin.Selection{
			Provider: "builtin", Config: map[string]any{"port": uint(0)},
		})(&n.config)
	}
	WithOffchainMetadataConfig(
		OffchainMetadataConfig{Enabled: new(false)},
	)(&n.config)
	stubTokenRegistry()(&n.config)
	n.config.syncCompatFields()
	storageFeatures, err := n.storagePlan()
	require.NoError(t, err)
	n.config.storageFeatures = storageFeatures
	indexer, err := dbtest.NewDatabase(t, &database.Config{
		Role:        database.RoleIndexer,
		StorageMode: string(StorageModeAPI),
	})
	require.NoError(t, err)
	n.indexerDB = indexer
	t.Cleanup(func() {
		if n.tokenRegistrySync != nil {
			assert.NoError(
				t,
				n.tokenRegistrySync.Stop(
					context.WithoutCancel(t.Context()),
				),
			)
		}
		if n.offchainMetadataFetcher != nil {
			assert.NoError(
				t,
				n.offchainMetadataFetcher.Stop(
					context.WithoutCancel(t.Context()),
				),
			)
		}
	})

	require.NoError(t, n.reinitializeAPIServers())

	assert.Nil(t, n.offchainMetadataFetcher, "off-chain metadata fetcher")
	assert.NotNil(t, n.tokenRegistrySync, "token registry sync started")
}
