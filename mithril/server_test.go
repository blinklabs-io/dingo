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

package mithril

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serverFixture is a produced snapshot behind a running handler.
type serverFixture struct {
	srv      *httptest.Server
	store    ArtifactStore
	dir      string
	artifact *CardanoDatabaseSnapshot
	pubKey   string
}

func newServerFixture(t *testing.T, cfg ServerConfig) *serverFixture {
	t.Helper()
	db := newCardanoDB(t, 3)
	pub, key := newSigningKey(t)
	store, dir := newLocalStore(t)
	artifact, err := CreateSnapshot(
		context.Background(), newSnapshotConfig(t, db, store, key),
	)
	require.NoError(t, err)
	cfg.Store = store
	cfg.Logger = slog.New(slog.DiscardHandler)
	srv := newMithrilTestServer(t, cfg)
	return &serverFixture{
		srv: srv, store: store, dir: dir, artifact: artifact,
		pubKey: mithrilJSONHexKey(t, pub),
	}
}

func newMithrilTestServer(
	t *testing.T,
	cfg ServerConfig,
) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.NotFoundHandler())
	if cfg.PublicBaseURL == "" {
		cfg.PublicBaseURL = "http://" + srv.Listener.Addr().String()
	}
	srv.Config.Handler = NewServerHandler(cfg)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, url string, header ...string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(
		context.Background(), http.MethodGet, url, nil,
	)
	require.NoError(t, err)
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	client := newIsolatedTestClient(t)
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := client.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// newIsolatedTestClient returns a client with a transport of its own.
// httptest.Server.Close calls CloseIdleConnections on http.DefaultTransport,
// which breaks a request another parallel test has in flight on it, so a
// parallel test must never send through the default transport.
func newIsolatedTestClient(t *testing.T) *http.Client {
	t.Helper()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}
}

func getBody(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return data
}

func TestServerListsAndDescribesSnapshots(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})

	resp := get(t, f.srv.URL+"/artifact/cardano-database")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var items []CardanoDatabaseSnapshotListItem
	require.NoError(t, json.Unmarshal(getBody(t, resp), &items))
	require.Len(t, items, 1)
	assert.Equal(t, f.artifact.Hash, items[0].Hash)
	assert.Equal(t, f.artifact.MerkleRoot, items[0].MerkleRoot)
	assert.Equal(t, f.artifact.Beacon, items[0].Beacon)

	resp = get(t, f.srv.URL+"/artifact/cardano-database/"+f.artifact.Hash)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var detail CardanoDatabaseSnapshot
	require.NoError(t, json.Unmarshal(getBody(t, resp), &detail))
	assert.Equal(t, f.artifact.ComputeHash(), detail.Hash)
	assert.Equal(t, f.artifact.MerkleRoot, detail.MerkleRoot)

	base := f.srv.URL + "/download/" + f.artifact.Hash
	require.Len(t, detail.Digests.Locations, 1)
	assert.Equal(t, locationTypeCloudStorage, detail.Digests.Locations[0].Type)
	assert.Equal(t, base+"/digests.tar.zst", detail.Digests.Locations[0].URI)
	require.Len(t, detail.Immutables.Locations, 1)
	assert.Equal(
		t,
		base+"/{immutable_file_number}.tar.zst",
		detail.Immutables.Locations[0].URITemplate,
	)
	require.Len(t, detail.Ancillary.Locations, 1)
	assert.Equal(
		t,
		base+"/ancillary.tar.zst",
		detail.Ancillary.Locations[0].URI,
	)
}

func TestServerDetailUsesConfiguredPublicBaseURL(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{
		PublicBaseURL: "https://snapshots.example.test",
	})
	req := httptest.NewRequest(
		http.MethodGet,
		"/artifact/cardano-database/"+f.artifact.Hash,
		nil,
	)
	req.Host = "attacker.example"
	req.Header.Set("X-Forwarded-Host", "forwarded-attacker.example")
	req.Header.Set("X-Forwarded-Proto", "http")
	resp := httptest.NewRecorder()
	f.srv.Config.Handler.ServeHTTP(resp, req)

	require.Equal(t, http.StatusOK, resp.Code)
	var detail CardanoDatabaseSnapshot
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &detail))
	wantBase := "https://snapshots.example.test/download/" + f.artifact.Hash
	require.Len(t, detail.Digests.Locations, 1)
	assert.Equal(
		t, wantBase+"/digests.tar.zst", detail.Digests.Locations[0].URI,
	)
	require.Len(t, detail.Immutables.Locations, 1)
	assert.Equal(
		t, wantBase+"/{immutable_file_number}.tar.zst",
		detail.Immutables.Locations[0].URITemplate,
	)
	require.Len(t, detail.Ancillary.Locations, 1)
	assert.Equal(
		t, wantBase+"/ancillary.tar.zst", detail.Ancillary.Locations[0].URI,
	)
}

func TestServerListsNewestFirstAndSkipsIncompleteSnapshots(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})
	// A second, newer snapshot of a longer database.
	db := newCardanoDB(t, 4)
	_, key := newSigningKey(t)
	cfg := newSnapshotConfig(t, db, f.store, key)
	cfg.CreatedAt = snapshotCreatedAt.Add(time.Hour)
	newer, err := CreateSnapshot(context.Background(), cfg)
	require.NoError(t, err)
	// A snapshot whose metadata was never written is still being produced.
	require.NoError(t, f.store.Put(
		context.Background(),
		strings.Repeat("a", 64)+"/00000.tar.zst",
		strings.NewReader("partial"),
	))

	resp := get(t, f.srv.URL+"/artifact/cardano-database")
	var items []CardanoDatabaseSnapshotListItem
	require.NoError(t, json.Unmarshal(getBody(t, resp), &items))
	require.Len(t, items, 2)
	assert.Equal(t, newer.Hash, items[0].Hash)
	assert.Equal(t, f.artifact.Hash, items[1].Hash)
}

func TestServerRejectsUnknownAndMalformedPaths(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})
	hash := f.artifact.Hash
	// Objects that exist but are outside the served shape: a directory that
	// is not a hash, and a certificate under a name that is not one.
	for _, key := range []string{
		"notahash/artifact.json",
		"notahash/digests.tar.zst",
		"certificates/notahash.json",
	} {
		require.NoError(t, f.store.Put(
			context.Background(), key,
			strings.NewReader(`{"hash":"notahash"}`),
		))
	}
	for _, p := range []string{
		"/artifact/cardano-database/notahash",
		"/download/notahash/digests.tar.zst",
		"/certificate/notahash",
	} {
		resp := get(t, f.srv.URL+p)
		assert.Equal(t, http.StatusNotFound, resp.StatusCode, p)
	}
	for _, p := range []string{
		"/artifact/cardano-database/" + strings.Repeat("0", 64),
		"/artifact/cardano-database/not-a-hash",
		"/download/" + hash + "/artifact.json",
		"/download/" + hash + "/..%2f" + hash + "%2fartifact.json",
		"/download/" + hash + "/00009.tar.zst",
		"/download/" + hash + "/x.tar.zst",
		"/download/not-a-hash/digests.tar.zst",
		"/certificate/" + strings.Repeat("0", 64),
	} {
		resp := get(t, f.srv.URL+p)
		assert.Equal(t, http.StatusNotFound, resp.StatusCode, p)
	}
	// The mux redirects a dot-segment path to its cleaned form; either way it
	// must not reach the store.
	for _, p := range []string{
		"/artifact/cardano-database/..", "/certificate/..",
	} {
		resp := get(t, f.srv.URL+p)
		assert.NotEqual(t, http.StatusOK, resp.StatusCode, p)
	}
}

func TestServerServesByteRanges(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})
	name := "/download/" + f.artifact.Hash + "/00001.tar.zst"
	full, err := os.ReadFile( //nolint:gosec // test temp dir
		filepath.Join(f.dir, f.artifact.Hash, "00001.tar.zst"),
	)
	require.NoError(t, err)
	require.Greater(t, len(full), 20)

	resp := get(t, f.srv.URL+name)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "bytes", resp.Header.Get("Accept-Ranges"))
	assert.Equal(t, full, getBody(t, resp))

	resp = get(t, f.srv.URL+name, "Range", "bytes=10-19")
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	assert.Equal(
		t,
		"bytes 10-19/"+itoa(len(full)),
		resp.Header.Get("Content-Range"),
	)
	assert.Equal(t, full[10:20], getBody(t, resp))

	resp = get(t, f.srv.URL+name, "Range", "bytes=10-")
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	assert.Equal(t, full[10:], getBody(t, resp))
}

func TestServerRedirectsFilesWhenConfigured(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{
		RedirectBaseURL: "https://cdn.example.net/mithril/",
	})
	resp := get(t, f.srv.URL+"/download/"+f.artifact.Hash+"/ancillary.tar.zst")
	require.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
	assert.Equal(
		t,
		"https://cdn.example.net/mithril/"+f.artifact.Hash+"/ancillary.tar.zst",
		resp.Header.Get("Location"),
	)
	// Metadata is always answered locally.
	resp = get(t, f.srv.URL+"/artifact/cardano-database/"+f.artifact.Hash)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestServerServesStoredCertificates(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})
	certHash := strings.Repeat("c", 64)
	body := `{"hash":"` + certHash + `"}`
	require.NoError(t, f.store.Put(
		context.Background(),
		"certificates/"+certHash+".json",
		strings.NewReader(body),
	))
	resp := get(t, f.srv.URL+"/certificate/"+certHash)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.JSONEq(t, body, string(getBody(t, resp)))
}

type blockingListStore struct {
	ArtifactStore
	entered  chan struct{}
	release  chan struct{}
	calls    atomic.Int32
	blockAll bool
}

func (s *blockingListStore) Subdirs(
	ctx context.Context,
	_ string,
) ([]string, error) {
	if call := s.calls.Add(1); call > 1 && !s.blockAll {
		return nil, nil
	}
	s.entered <- struct{}{}
	select {
	case <-s.release:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func createdSignatureHandler(
	handled *atomic.Int32,
) signatureRequestHandler {
	return func(
		w http.ResponseWriter,
		_ *http.Request,
		_ registerSignatureRequest,
	) {
		if handled != nil {
			handled.Add(1)
		}
		w.WriteHeader(http.StatusCreated)
	}
}

// TestServerSnapshotBootstrapsThroughClient runs the production download path
// against the handler: resolve the latest artifact, verify the digest merkle
// root, fetch and verify every immutable archive, and extract the ancillary.
func TestServerSnapshotBootstrapsThroughClient(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})
	result, err := Bootstrap(context.Background(), BootstrapConfig{
		Network:           "preprod",
		Backend:           BackendV2,
		AggregatorURL:     f.srv.URL,
		AllowInsecureHTTP: true,
		DownloadDir:       t.TempDir(),
		Logger:            slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	assert.Equal(t, f.artifact.Hash, result.Snapshot.Digest)
	for num := range 2 {
		for _, ext := range immutableFileExtensions {
			name := itoa5(num) + "." + ext
			got, err := os.ReadFile( //nolint:gosec // test temp dir
				filepath.Join(result.ImmutableDir, name),
			)
			require.NoError(t, err)
			assert.Equal(
				t, []byte("immutable-"+name+"-data"), got, name,
			)
		}
	}
	for _, ext := range immutableFileExtensions {
		name := "00002." + ext
		got, err := os.ReadFile( //nolint:gosec // test temp dir
			filepath.Join(result.AncillaryDir, "immutable", name),
		)
		require.NoError(t, err)
		assert.Equal(t, []byte("immutable-"+name+"-data"), got, name)
	}
	_, err = os.Stat(
		filepath.Join(result.AncillaryDir, "ledger", "100", "state"),
	)
	require.NoError(t, err)
}

func itoa(n int) string { return strconv.Itoa(n) }

func itoa5(n int) string { return fmt.Sprintf("%05d", n) }

// newSyncableDB writes a cardano-node database directory whose immutable
// blocks and ledger state Sync can import.
func newSyncableDB(t *testing.T) string {
	t.Helper()
	db := t.TempDir()
	files, blockHash := validImmutableFiles(t, 1000)
	for name, content := range files {
		require.NoError(t, os.MkdirAll(
			filepath.Join(db, filepath.Dir(name)), 0o750,
		))
		require.NoError(t, os.WriteFile(
			filepath.Join(db, name), content, 0o640,
		))
	}
	unfinished, _ := validImmutableChunk(t, 1001, 0, common.Blake2b256{})
	for name, content := range unfinished {
		name = strings.Replace(name, "00000", "00001", 1)
		require.NoError(t, os.WriteFile(
			filepath.Join(db, name), content, 0o640,
		))
	}
	require.NoError(t, os.MkdirAll(filepath.Join(db, "ledger", "100"), 0o750))
	require.NoError(t, os.WriteFile(
		filepath.Join(db, "ledger", "100", "state"),
		minimalLedgerState(t, 1000, blockHash),
		0o640,
	))
	return db
}

// TestServerSnapshotSyncsEndToEnd runs the whole `dingo mithril sync` pipeline
// against a produced snapshot: bootstrap from the handler, import the ledger
// state from the ancillary archive and load the immutable blocks.
func TestServerSnapshotSyncsEndToEnd(t *testing.T) {
	t.Parallel()

	db := newSyncableDB(t)
	_, key := newSigningKey(t)
	store, _ := newLocalStore(t)
	_, err := CreateSnapshot(
		context.Background(), newSnapshotConfig(t, db, store, key),
	)
	require.NoError(t, err)
	srv := newMithrilTestServer(t, ServerConfig{Store: store})

	result, err := Sync(context.Background(), SyncConfig{
		UtxoSet:           newSyncTestSet(t),
		Network:           "preprod",
		DataDir:           t.TempDir(),
		Backend:           BackendV2,
		AggregatorURL:     srv.URL,
		AllowInsecureHTTP: true,
		VerifyCertChain:   false,
		CleanupAfterLoad:  false,
		Logger:            slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(1000), result.LedgerSlot)
}

// Concurrent listing requests share one catalog scan and all receive its
// result after it completes.
func TestServerCoalescesConcurrentCatalogRequests(t *testing.T) {
	t.Parallel()

	const requests = immutableDownloadWorkers + 1
	store := &blockingListStore{
		entered:  make(chan struct{}, 1),
		release:  make(chan struct{}),
		blockAll: true,
	}
	t.Cleanup(func() {
		select {
		case <-store.release:
		default:
			close(store.release)
		}
	})
	handler := NewServerHandler(ServerConfig{
		Store:         store,
		PublicBaseURL: "http://127.0.0.1",
	})
	codes := make(chan int, requests)
	for range requests {
		go func() {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(
				rec,
				httptest.NewRequest(
					http.MethodGet, "/artifact/cardano-database", nil,
				),
			)
			codes <- rec.Code
		}()
	}
	testutil.RequireReceive(
		t, store.entered, testutil.AsyncWait, "single catalog scan",
	)
	close(store.release)
	for range requests {
		code := testutil.RequireReceive(
			t, codes, testutil.AsyncWait, "admitted response",
		)
		assert.Equal(t, http.StatusOK, code)
	}
	assert.Equal(t, int32(1), store.calls.Load())
}

// rangeCountingStore reports itself as remote and counts the backend range
// requests an objectReader-style reader would issue: one each time a read
// starts after the position moved.
type rangeCountingStore struct {
	ArtifactStore
	opens atomic.Int64
}

func (s *rangeCountingStore) streamsRemoteObjects() bool { return true }

func (s *rangeCountingStore) Open(
	ctx context.Context,
	key string,
) (io.ReadSeekCloser, error) {
	inner, err := s.ArtifactStore.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	return &rangeCountingReader{ReadSeekCloser: inner, store: s}, nil
}

type rangeCountingReader struct {
	io.ReadSeekCloser
	store   *rangeCountingStore
	started bool
}

func (r *rangeCountingReader) Read(p []byte) (int, error) {
	if !r.started {
		r.started = true
		r.store.opens.Add(1)
	}
	return r.ReadSeekCloser.Read(p)
}

func (r *rangeCountingReader) Seek(off int64, whence int) (int64, error) {
	cur, err := r.ReadSeekCloser.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	next, err := r.ReadSeekCloser.Seek(off, whence)
	if err == nil && next != cur {
		r.started = false
	}
	return next, err
}

func TestServerLimitsMultipartRangesOnRemoteStores(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})
	counting := &rangeCountingStore{ArtifactStore: f.store}
	srv := newMithrilTestServer(t, ServerConfig{
		Store: counting, Logger: slog.New(slog.DiscardHandler),
	})
	name := "/download/" + f.artifact.Hash + "/00001.tar.zst"
	full, err := os.ReadFile( //nolint:gosec // test temp dir
		filepath.Join(f.dir, f.artifact.Hash, "00001.tar.zst"),
	)
	require.NoError(t, err)
	require.Greater(t, len(full), 20)

	// A single range, including padded and empty list elements, is served.
	for _, h := range []string{"bytes=10-19", "bytes= 10-19 ,", "bytes=,10-19"} {
		before := counting.opens.Load()
		resp := get(t, srv.URL+name, "Range", h)
		require.Equal(t, http.StatusPartialContent, resp.StatusCode, h)
		assert.Equal(t, "application/zstd", resp.Header.Get("Content-Type"), h)
		assert.Equal(t, full[10:20], getBody(t, resp), h)
		assert.Equal(t, int64(1), counting.opens.Load()-before, h)
	}

	// More than one range is answered as the whole object from one backend
	// read, never as a multipart body.
	for _, h := range []string{
		"bytes=0-0,2-2",
		"bytes=0-0, 2-2",
		"bytes=0-9,5-14,10-19",
		"bytes=0-0" + strings.Repeat(",0-0", 50),
	} {
		before := counting.opens.Load()
		resp := get(t, srv.URL+name, "Range", h)
		require.Equal(t, http.StatusOK, resp.StatusCode, h)
		assert.Empty(t, resp.Header.Get("Content-Range"), h)
		assert.NotContains(t, resp.Header.Get("Content-Type"), "multipart", h)
		assert.Equal(t, full, getBody(t, resp), h)
		assert.Equal(t, int64(1), counting.opens.Load()-before, h)
	}

	// The metadata of a stored certificate is limited the same way.
	certHash := strings.Repeat("c", 64)
	body := `{"hash":"` + certHash + `"}`
	require.NoError(t, counting.Put(
		t.Context(), "certificates/"+certHash+".json", strings.NewReader(body),
	))
	resp := get(t, srv.URL+"/certificate/"+certHash, "Range", "bytes=0-0,2-2")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	assert.Equal(t, body, string(getBody(t, resp)))
}

func TestServerKeepsMultipartRangesOnLocalStores(t *testing.T) {
	t.Parallel()

	f := newServerFixture(t, ServerConfig{})
	resp := get(
		t, f.srv.URL+"/download/"+f.artifact.Hash+"/00001.tar.zst",
		"Range", "bytes=0-0,2-2",
	)
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	assert.Contains(t, resp.Header.Get("Content-Type"), "multipart/byteranges")
	_ = getBody(t, resp)
}

// TestParsePublicBaseURLErrorOmitsValue covers a value that does not parse:
// url.Parse quotes its whole input, which may carry credentials.
func TestParsePublicBaseURLErrorOmitsValue(t *testing.T) {
	t.Parallel()

	const (
		user   = "SENTINEL-PUBLIC-USER"
		secret = "SENTINEL-PUBLIC-SECRET"
	)
	_, err := parsePublicBaseURL(
		"https://" + user + ":" + secret + "/x@snapshots.example.org",
	)

	require.Error(t, err)
	assert.NotContains(t, err.Error(), user)
	assert.NotContains(t, err.Error(), secret)
}
