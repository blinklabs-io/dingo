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

package migrations_test

import (
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// registryBeforeUtxoSpendRows returns registry without utxo-spend-rows and
// the migrations after it. A test that rewinds schema_migrations and replays
// earlier migrations needs the columns those migrations' SQL names, which
// utxo-spend-rows drops.
func registryBeforeUtxoSpendRows(
	tb testing.TB,
	registry []migrations.Migration,
) []migrations.Migration {
	tb.Helper()
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "utxo-spend-rows"
	})
	require.GreaterOrEqual(tb, index, 0)
	return registry[:index]
}
