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

package sqlite

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// TestOffchainDiscoveryRereadsInPlaceDrepAnchor pins that discovery re-reads
// rows below its forward cursor: the drep table keeps one row per DRep and
// updates its anchor in place, so a new anchor arrives without a new row id.
func TestOffchainDiscoveryRereadsInPlaceDrepAnchor(t *testing.T) {
	t.Parallel()
	store, _ := newSharedSQLStore(t)

	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)
	credential := bytes.Repeat([]byte{0x11}, 32)
	hashA := bytes.Repeat([]byte{0x41}, 32)
	hashB := bytes.Repeat([]byte{0x42}, 32)
	urlA := "https://metadata.example.test/drep-a.json"
	urlB := "https://metadata.example.test/drep-b.json"

	// DRep registers with anchor A.
	require.NoError(t, store.SetDrep(0, credential, 10, urlA, hashA, true, nil))
	created, err := store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	require.Equal(t, 1, created)

	doc, err := store.GetOffchainMetadata(
		models.OffchainMetadataSourceDrep,
		urlA,
		hashA,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, doc)

	// DRep publishes a new anchor: production updates the drep row in place
	// (same row id) through the (credential_tag, credential) upsert.
	require.NoError(t, store.SetDrep(0, credential, 20, urlB, hashB, true, nil))

	created, err = store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	doc, err = store.GetOffchainMetadata(
		models.OffchainMetadataSourceDrep,
		urlB,
		hashB,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, doc, "updated drep anchor was never discovered")
	require.Equal(t, 1, created)
}

// TestOffchainDiscoveryDrainsAppendedRowsAndPagesRescan pins that one pass
// discovers every appended row, more than a 64-row page, through the forward
// cursor, while the in-place rescan still reads one 64-row page per pass and
// wraps at the table end.
func TestOffchainDiscoveryDrainsAppendedRowsAndPagesRescan(t *testing.T) {
	t.Parallel()
	store, _ := newSharedSQLStore(t)

	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)
	const total = 150
	const cursorKey = "offchain-metadata-discovery:" +
		models.OffchainMetadataSourceDrep
	const highWaterKey = "offchain-metadata-discovery-high-water:" +
		models.OffchainMetadataSourceDrep
	for i := range total {
		credential := bytes.Repeat([]byte{byte(i + 1)}, 32)
		hash := bytes.Repeat([]byte{byte(i + 1)}, 32)
		url := fmt.Sprintf("https://metadata.example.test/drep-%d.json", i)
		require.NoError(
			t,
			store.SetDrep(0, credential, 10, url, hash, true, nil),
		)
	}

	created, err := store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	require.Equal(t, total, created, "one pass discovers every appended row")
	highWater, err := store.GetSyncState(highWaterKey, nil)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprint(total), highWater)
	cursor, err := store.GetSyncState(cursorKey, nil)
	require.NoError(t, err)
	require.Equal(t, "64", cursor, "the rescan reads one page per pass")

	created, err = store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	require.Zero(t, created)
	cursor, err = store.GetSyncState(cursorKey, nil)
	require.NoError(t, err)
	require.Equal(t, "128", cursor)

	_, err = store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	cursor, err = store.GetSyncState(cursorKey, nil)
	require.NoError(t, err)
	require.Equal(t, "0", cursor, "the rescan wraps at the table end")
}

// TestOffchainDiscoveryFindsAppendAfterWrap pins that a row appended after the
// in-place rescan wrapped is discovered on the next pass, not after the rescan
// walks the whole table again.
func TestOffchainDiscoveryFindsAppendAfterWrap(t *testing.T) {
	t.Parallel()
	store, _ := newSharedSQLStore(t)

	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)
	const total = 130
	const cursorKey = "offchain-metadata-discovery:" +
		models.OffchainMetadataSourceDrep
	setDrep := func(i int) (string, []byte) {
		credential := bytes.Repeat([]byte{byte(i + 1)}, 32)
		hash := bytes.Repeat([]byte{byte(i + 1)}, 32)
		url := fmt.Sprintf("https://metadata.example.test/drep-%d.json", i)
		require.NoError(
			t,
			store.SetDrep(0, credential, 10, url, hash, true, nil),
		)
		return url, hash
	}
	for i := range total {
		setDrep(i)
	}
	for pass := 0; ; pass++ {
		require.Less(t, pass, 10, "rescan cursor never wrapped")
		_, err := store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
		require.NoError(t, err)
		cursor, err := store.GetSyncState(cursorKey, nil)
		require.NoError(t, err)
		if cursor == "0" {
			break
		}
	}

	url, hash := setDrep(total)
	created, err := store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	require.Equal(t, 1, created)
	doc, err := store.GetOffchainMetadata(
		models.OffchainMetadataSourceDrep,
		url,
		hash,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, doc, "appended drep anchor was not discovered")
}

// TestOffchainDiscoverySkipsNullAnchorRow pins that a source row with a NULL
// anchor neither fails the pass nor stalls the scan on the page holding it.
func TestOffchainDiscoverySkipsNullAnchorRow(t *testing.T) {
	t.Parallel()
	store, writeDB := newSharedSQLStore(t)

	now := time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)
	hashA := bytes.Repeat([]byte{0x41}, 32)
	hashC := bytes.Repeat([]byte{0x43}, 32)
	urlA := "https://metadata.example.test/drep-a.json"
	urlC := "https://metadata.example.test/drep-c.json"
	require.NoError(t, store.SetDrep(
		0, bytes.Repeat([]byte{0x01}, 32), 10, urlA, hashA, true, nil,
	))
	_, err := writeDB.ExecContext(
		t.Context(),
		"INSERT INTO drep (credential, credential_tag, anchor_url,"+
			" anchor_hash, added_slot) VALUES (?, 0, NULL, NULL, 10)",
		bytes.Repeat([]byte{0x02}, 32),
	)
	require.NoError(t, err)
	require.NoError(t, store.SetDrep(
		0, bytes.Repeat([]byte{0x03}, 32), 10, urlC, hashC, true, nil,
	))

	created, err := store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	require.Equal(t, 2, created)
	doc, err := store.GetOffchainMetadata(
		models.OffchainMetadataSourceDrep,
		urlC,
		hashC,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, doc, "row after the NULL anchor was not discovered")

	created, err = store.EnsureOffchainMetadataPointers(t.Context(), now, nil)
	require.NoError(t, err)
	require.Equal(t, 0, created)
}

// TestOffchainFetchBatchLeaseRunsFromClaim pins that a claim made after the
// due cutoff is leased from the claim time: a long fetch pass reuses its
// start time as the cutoff, and a lease measured from that cutoff would
// already have expired when the row was claimed.
func TestOffchainFetchBatchLeaseRunsFromClaim(t *testing.T) {
	t.Parallel()
	store, _ := newSharedSQLStore(t)

	cutoff := time.Now().Add(-2 * time.Hour)
	credential := bytes.Repeat([]byte{0x21}, 32)
	hash := bytes.Repeat([]byte{0x22}, 32)
	require.NoError(t, store.SetDrep(
		0,
		credential,
		10,
		"https://metadata.example.test/drep-lease.json",
		hash,
		true,
		nil,
	))
	_, err := store.EnsureOffchainMetadataPointers(
		t.Context(),
		cutoff.Add(-time.Minute),
		nil,
	)
	require.NoError(t, err)

	claimStart := time.Now()
	batch, err := store.GetOffchainMetadataFetchBatch(t.Context(), 10, cutoff, nil)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.NotNil(t, batch[0].NextFetchAfter)
	require.True(t, batch[0].NextFetchAfter.After(claimStart))

	doc, err := store.GetOffchainMetadata(
		models.OffchainMetadataSourceDrep,
		"https://metadata.example.test/drep-lease.json",
		hash,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, doc)
	require.NotNil(t, doc.NextFetchAfter)
	require.True(t, doc.NextFetchAfter.After(claimStart))
}
