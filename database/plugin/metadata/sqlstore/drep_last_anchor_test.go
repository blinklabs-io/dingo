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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

func TestGetDrepLastCertificateAnchors(t *testing.T) {
	t.Parallel()

	store := newMigratedTestStore(t)
	credential := bytes.Repeat([]byte{0xA1}, 28)
	hash := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	addCert := func(
		table, column string,
		slot uint64,
		certIndex int,
		url string,
		anchorHash []byte,
	) {
		t.Helper()
		result, err := store.writeDB.Exec(
			"INSERT INTO certs (slot, cert_index) VALUES (?, ?)",
			slot, certIndex,
		)
		require.NoError(t, err)
		certID, err := result.LastInsertId()
		require.NoError(t, err)
		query := "INSERT INTO " + table + " (" + column +
			", credential_tag, certificate_id, added_slot"
		args := []any{credential, 0, certID, slot}
		if table == "deregistration_drep" {
			query += ") VALUES (?, ?, ?, ?)"
		} else {
			query += ", anchor_url, anchor_hash) VALUES (?, ?, ?, ?, ?, ?)"
			args = append(args, url, anchorHash)
		}
		_, err = store.writeDB.Exec(query, args...)
		require.NoError(t, err)
	}
	ref := models.NewStakeCredentialRef(0, credential)
	// The same hash as a script credential is a different DRep.
	scriptRef := models.NewStakeCredentialRef(1, credential)
	refs := []models.StakeCredentialRef{ref, scriptRef}
	requireAnchor := func(wantURL string, wantHash []byte) {
		t.Helper()
		anchors, err := store.GetDrepLastCertificateAnchors(refs, nil)
		require.NoError(t, err)
		anchor, ok := anchors[ref.MapKey()]
		require.True(t, ok)
		require.Equal(t, wantURL, anchor.URL)
		require.Equal(t, wantHash, anchor.Hash)
		require.NotContains(t, anchors, scriptRef.MapKey())
	}

	anchors, err := store.GetDrepLastCertificateAnchors(refs, nil)
	require.NoError(t, err)
	require.Empty(t, anchors, "a DRep with no certificate has no anchor")

	addCert("registration_drep", "drep_credential", 100, 0, "https://a", hash(1))
	requireAnchor("https://a", hash(1))

	addCert("update_drep", "credential", 200, 0, "https://b", hash(2))
	requireAnchor("https://b", hash(2))

	addCert("deregistration_drep", "drep_credential", 300, 0, "", nil)
	requireAnchor("https://b", hash(2))

	// A re-registration without an anchor clears it, as the ledger does;
	// an older anchor does not show through.
	addCert("registration_drep", "drep_credential", 400, 0, "", nil)
	requireAnchor("", nil)

	// Within one transaction the later certificate wins.
	addCert("deregistration_drep", "drep_credential", 500, 0, "", nil)
	addCert("registration_drep", "drep_credential", 600, 0, "https://c", hash(3))
	addCert("update_drep", "credential", 600, 1, "https://d", hash(4))
	requireAnchor("https://d", hash(4))
}

func TestGetOffchainMetadataByPointersReadsOnlyRequestedVersions(t *testing.T) {
	t.Parallel()

	store := newMigratedTestStore(t)
	hash := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	insert := func(source, url string, anchorHash []byte) {
		t.Helper()
		_, err := store.writeDB.Exec(
			`INSERT INTO offchain_metadata (source_type, url, hash, status, content)
			 VALUES (?, ?, ?, 'fetched', ?)`,
			source, url, anchorHash, []byte(url+string(anchorHash[:1])),
		)
		require.NoError(t, err)
	}
	// Two versions republished at one URL, a second URL, and a source the
	// caller does not ask for.
	insert(models.OffchainMetadataSourceDrep, "https://a", hash(1))
	insert(models.OffchainMetadataSourceDrep, "https://a", hash(2))
	insert(models.OffchainMetadataSourceDrepUpdate, "https://b", hash(3))
	insert(models.OffchainMetadataSourcePool, "https://a", hash(1))

	docs, err := store.GetOffchainMetadataByPointers(
		[]string{
			models.OffchainMetadataSourceDrep,
			models.OffchainMetadataSourceDrepUpdate,
		},
		[]models.OffchainMetadataPointer{
			{URL: " https://a ", Hash: hash(1)},
			{URL: "https://b", Hash: hash(3)},
			// Crosses the requested URLs and hashes without being requested.
			{URL: "https://c", Hash: hash(2)},
		},
		nil,
	)
	require.NoError(t, err)
	got := map[string]string{}
	for _, doc := range docs {
		got[doc.SourceType+" "+doc.URL] = string(doc.Hash[:1])
	}
	require.Equal(t, map[string]string{
		models.OffchainMetadataSourceDrep + " https://a":       string(hash(1)[:1]),
		models.OffchainMetadataSourceDrepUpdate + " https://b": string(hash(3)[:1]),
	}, got)
}
