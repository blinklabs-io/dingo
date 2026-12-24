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

package metadata

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndexerProfileNamespaceName(t *testing.T) {
	t.Parallel()
	name := IndexerProfileNamespaceName("ledger", "public", "datum_index")
	require.LessOrEqual(t, len(name), 63)
	require.Equal(t, name, IndexerProfileNamespaceName(
		"ledger", "public", "datum_index",
	))
	require.NotEqual(t, name, IndexerProfileNamespaceName(
		"ledger", "public", "another_profile",
	))
	require.NotEqual(t, name, CoreNamespaceName("ledger", "public"))
}

func TestIndexerProfileContext(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	require.Empty(t, IndexerProfile(ctx))
	profileCtx := WithIndexerProfile(ctx, "datum_index")
	require.False(t, IndexerProfileAccepted(profileCtx))
	require.Equal(t, "datum_index", IndexerProfile(profileCtx))
	require.True(t, IndexerProfileAccepted(profileCtx))
	require.Empty(t, IndexerProfile(ctx))
	require.Equal(t, ctx, WithIndexerProfile(ctx, ""))
}
