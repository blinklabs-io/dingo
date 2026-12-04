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

package blockfrost

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	mockcerts "github.com/blinklabs-io/ouroboros-mock/certificates"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func insertPoolOffchainMetadata(
	t *testing.T,
	raw *sql.DB,
	url string,
	hash []byte,
	status string,
	content []byte,
) {
	t.Helper()
	_, err := raw.Exec(
		`INSERT INTO offchain_metadata (url, source_type, status, hash, content)
		 VALUES (?, ?, ?, ?, ?)`,
		url, models.OffchainMetadataSourcePool, status, hash, content,
	)
	require.NoError(t, err)
}

// The off-chain fields of a pool certificate's metadata come from the
// document fetched for that certificate's own anchor hash, not from another
// document published later at the same URL.
func TestNodeAdapterTransactionPoolUpdatesOffchainMetadata(t *testing.T) {
	t.Parallel()
	const metadataURL = "https://pool.example/metadata.json"
	certHash := bytes.Repeat([]byte{0x11}, lcommon.Blake2b256Size)
	laterHash := bytes.Repeat([]byte{0x22}, lcommon.Blake2b256Size)
	unfetchedHash := bytes.Repeat([]byte{0x33}, lcommon.Blake2b256Size)

	registration := func(
		operator byte,
		metadataHash []byte,
	) lcommon.CertificateWrapper {
		builder := mockcerts.NewPoolRegistration(0).
			WithOperator(bytes.Repeat([]byte{operator}, lcommon.Blake2b224Size)).
			WithVrfKeyHash(make([]byte, lcommon.Blake2b256Size)).
			WithRewardAccountKey(make([]byte, lcommon.Blake2b224Size)).
			WithCost(340_000_000).
			WithMargin(1, 100)
		if metadataHash != nil {
			builder = builder.WithMetadata(metadataURL, metadataHash)
		}
		cert, err := builder.Build()
		require.NoError(t, err)
		return lcommon.CertificateWrapper{
			Type:        uint(lcommon.CertificateTypePoolRegistration),
			Certificate: cert,
		}
	}

	adapter, raw, db := newDBBackedAdapter(t)
	adapter.slotTime = testSlotTime
	seedEpochs(t, adapter, raw, 0, 1)
	tx := depositTestConwayTx(1, []lcommon.CertificateWrapper{
		registration(0x0a, certHash),
		registration(0x0b, unfetchedHash),
		registration(0x0c, nil),
	})
	block, err := mockfixtures.NewBlockBuilder(
		gledger.GetEraById(uint8(conway.EraIdConway)),
	).
		WithBlockNumber(1).
		WithSlot(100).
		WithTransactions(tx).
		Build()
	require.NoError(t, err)
	hash := indexDepositTestBlock(
		t,
		adapter,
		db,
		raw,
		block,
		conway.EraIdConway,
	)
	for certIndex := range 3 {
		_, err := raw.Exec(
			`INSERT INTO certs (transaction_id, certificate_id, slot, cert_index, cert_type)
			 VALUES ((SELECT id FROM "transaction" WHERE hash = ?), 0, ?, ?, ?)`,
			hash,
			block.SlotNumber(),
			certIndex,
			uint(lcommon.CertificateTypePoolRegistration),
		)
		require.NoError(t, err)
	}

	insertPoolOffchainMetadata(
		t,
		raw,
		metadataURL,
		certHash,
		models.OffchainMetadataStatusFetched,
		[]byte(
			`{"name":"Cert Pool","description":"at cert","ticker":"CERT","homepage":"https://cert.example"}`,
		),
	)
	insertPoolOffchainMetadata(
		t,
		raw,
		metadataURL,
		laterHash,
		models.OffchainMetadataStatusFetched,
		[]byte(
			`{"name":"Later Pool","description":"later","ticker":"LATER","homepage":"https://later.example"}`,
		),
	)

	got, err := adapter.TransactionPoolUpdates(context.Background(), hash)
	require.NoError(t, err)
	require.Len(t, got, 3)

	byHash := map[string]*TransactionPoolMetadataInfo{}
	for _, row := range got {
		if row.Metadata == nil {
			continue
		}
		byHash[row.Metadata.Hash] = row.Metadata
	}
	require.Len(
		t,
		byHash,
		2,
		"the certificate without an anchor has nil metadata",
	)

	fetched := byHash[hex.EncodeToString(certHash)]
	require.NotNil(t, fetched)
	require.Equal(t, metadataURL, fetched.URL)
	require.NotNil(
		t,
		fetched.Ticker,
		"ticker from the document matching the anchor hash",
	)
	require.Equal(t, "CERT", *fetched.Ticker)
	require.NotNil(t, fetched.Name)
	require.Equal(t, "Cert Pool", *fetched.Name)
	require.NotNil(t, fetched.Description)
	require.Equal(t, "at cert", *fetched.Description)
	require.NotNil(t, fetched.Homepage)
	require.Equal(t, "https://cert.example", *fetched.Homepage)

	unfetched := byHash[hex.EncodeToString(unfetchedHash)]
	require.NotNil(t, unfetched)
	require.Equal(t, metadataURL, unfetched.URL)
	require.Nil(
		t,
		unfetched.Ticker,
		"no document was fetched for this anchor hash",
	)
	require.Nil(t, unfetched.Name)
	require.Nil(t, unfetched.Description)
	require.Nil(t, unfetched.Homepage)
}

// Every metadata object carries the six keys tx_content_pool_certs requires,
// with the off-chain ones null when no document was fetched and all of them
// null when the certificate has no anchor.
func TestHandleTransactionPoolUpdatesMetadataConformsToOpenAPI(t *testing.T) {
	t.Parallel()
	doc := loadPinnedBlockfrostOpenAPI(t)
	var operation openAPIOperation
	for _, op := range doc.operations() {
		if op.key() == "GET /api/v0/txs/{hash}/pool_updates" {
			operation = op
		}
	}
	require.NotNil(t, operation.value, "pinned OpenAPI has the operation")

	ticker := "TICK"
	name := "Pool"
	description := "A pool"
	homepage := "https://pool.example"
	row := func(metadata *TransactionPoolMetadataInfo) TransactionPoolUpdateInfo {
		return TransactionPoolUpdateInfo{
			Metadata:      metadata,
			Owners:        []string{},
			Relays:        []TransactionPoolRelayInfo{},
			ActiveEpoch:   3,
			FixedCost:     "340000000",
			Pledge:        "0",
			PoolID:        "pool1pu5jlj4q9w9jlxeu370a3c9myx47md5j5m2str0naunn2q3lkdy",
			RewardAccount: "stake1u9ylzsgxaa6xctf4juup682ar3juj85n8tx3hthnljg47zctvm3rc",
			VrfKey:        "b4506cbdf5faeeb7bc771d0c17eea2e7f94749ec5a3ebd2a1ce4d0d5ec4ae6ed",
		}
	}
	node := &mockNode{}
	node.transactionPoolUpdates = []TransactionPoolUpdateInfo{
		row(&TransactionPoolMetadataInfo{
			URL:         "https://pool.example/metadata.json",
			Hash:        hex.EncodeToString(bytes.Repeat([]byte{0x11}, 32)),
			Ticker:      &ticker,
			Name:        &name,
			Description: &description,
			Homepage:    &homepage,
		}),
		row(&TransactionPoolMetadataInfo{
			URL:  "https://pool.example/metadata.json",
			Hash: hex.EncodeToString(bytes.Repeat([]byte{0x22}, 32)),
		}),
		row(nil),
	}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(
		http.MethodGet,
		"/api/v0/txs/"+hex.EncodeToString(bytes.Repeat([]byte{0x01}, 32))+
			"/pool_updates",
		nil,
	)
	newTestBlockfrost(node).handler().ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	requireOperationResponseConforms(t, doc, operation, recorder)

	var body []struct {
		Metadata map[string]*string `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	require.Len(t, body, 3)
	require.NotNil(t, body[0].Metadata["ticker"])
	require.Equal(t, ticker, *body[0].Metadata["ticker"])
	require.Equal(t, name, *body[0].Metadata["name"])
	require.Equal(t, description, *body[0].Metadata["description"])
	require.Equal(t, homepage, *body[0].Metadata["homepage"])
	for _, key := range []string{"ticker", "name", "description", "homepage"} {
		value, ok := body[1].Metadata[key]
		require.True(t, ok, "metadata carries %q", key)
		require.Nil(t, value, "%q is null without a fetched document", key)
	}
	// A certificate without an anchor, as in preview transaction
	// e3ca57e8f323265742a8f4e79ff9af884c9ff8719bd4f7788adaea4c33ba07b6,
	// still carries the object, with all six keys null.
	require.NotNil(t, body[2].Metadata)
	for _, key := range []string{
		"url", "hash", "ticker", "name", "description", "homepage",
	} {
		value, ok := body[2].Metadata[key]
		require.True(t, ok, "anchorless metadata carries %q", key)
		require.Nil(t, value, "%q is null without an anchor", key)
	}
}
