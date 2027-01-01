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

package plugins

import (
	"context"
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func TestResolveStorageForwardsDiskFullReport(t *testing.T) {
	t.Parallel()
	host := plugin.NewHost()
	var got blob.ProviderDependencies
	stop := errors.New("captured")
	require.NoError(t, plugin.Register(
		host,
		plugin.Descriptor{
			Capability: plugin.CapabilityStorageBlob,
			Name:       "capture",
		},
		func() struct{} { return struct{}{} },
		func(_ context.Context, _ struct{}, deps blob.ProviderDependencies) (blob.BlobStore, plugin.Instance, error) {
			got = deps
			return nil, nil, stop
		},
	))
	reported := false
	_, err := ResolveStorage(
		t.Context(),
		host,
		StorageSelections{Blob: plugin.Selection{Provider: "capture"}},
		StorageDependencies{OnDiskFull: func(error) { reported = true }},
	)
	require.ErrorIs(t, err, stop)
	require.NotNil(t, got.OnDiskFull)
	got.OnDiskFull(nil)
	require.True(t, reported)
}
