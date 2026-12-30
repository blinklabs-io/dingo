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

package sqlstore

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// testConsensusCopyCarriesAddressDictionary copies an address dictionary row
// written by the store's own writer, then checks that the destination's
// writer resolves the same address to the copied row rather than adding one.
func testConsensusCopyCarriesAddressDictionary(
	t *testing.T,
	source, dest *Store,
) {
	t.Helper()
	ctx := context.Background()
	address := append(bytes.Repeat([]byte{0x61}, 255), 'q', 1)
	sourceDB := newDialectQueryer(source.writeDB, source.dialect.Name())
	ids, err := ensureAddresses(
		ctx, sourceDB, nil, [][]byte{address}, source.dialect.ParameterLimit(),
	)
	require.NoError(t, err)
	want := ids[string(address)]
	require.NotZero(t, want)

	require.NoError(t, source.CopyConsensusStateTo(ctx, dest, nil))

	destDB := newDialectQueryer(dest.writeDB, dest.dialect.Name())
	got, err := ensureAddresses(
		ctx, destDB, nil, [][]byte{address}, dest.dialect.ParameterLimit(),
	)
	require.NoError(t, err)
	require.Equal(t, want, got[string(address)])
	var count int
	require.NoError(t, dest.writeDB.QueryRowContext(
		ctx, `SELECT COUNT(*) FROM address`,
	).Scan(&count))
	require.Equal(t, 1, count)
}

func TestConsensusCopyCarriesAddressDictionary(t *testing.T) {
	t.Parallel()
	source, _ := newManagementTestStoreWithRawDB(t)
	dest, _ := newManagementTestStoreWithRawDB(t)
	testConsensusCopyCarriesAddressDictionary(t, source, dest)
}
