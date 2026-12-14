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

package offchainmetadata

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

const (
	syncSubjectNut  = "00000002df633853f6a47465c9496721d2d5b1291b8398016c0e87ae6e7574636f696e"
	syncSubjectDjed = "8db269c3ec630e06ae29f74bc39edd1f87c819f1056206e879a1cd61446a65644d6963726f555344"
)

var testTokenRegistryManifestPrivateKey = ed25519.NewKeyFromSeed(
	bytes.Repeat([]byte{0x46}, ed25519.SeedSize),
)

func testTokenRegistryManifestKey() string {
	return hex.EncodeToString(
		testTokenRegistryManifestPrivateKey.Public().(ed25519.PublicKey),
	)
}

func testTokenRegistrySnapshotIdentity(serverURL string) string {
	return tokenRegistrySnapshotIdentity(
		serverURL,
		serverURL+"/manifest",
		testTokenRegistryManifestPrivateKey.Public().(ed25519.PublicKey),
		false,
	)
}

func signedTokenRegistryManifest(
	t *testing.T,
	archiveURL string,
	archive []byte,
	sequence uint64,
) []byte {
	t.Helper()
	digest := blake2b.Sum256(archive)
	return signedTokenRegistryManifestValue(t, tokenRegistryManifest{
		Version:       tokenRegistryManifestVersion,
		Sequence:      sequence,
		ArchiveURL:    archiveURL,
		ArchiveBytes:  int64(len(archive)),
		ArchiveDigest: hex.EncodeToString(digest[:]),
	})
}

func signedTokenRegistryManifestValue(
	t *testing.T,
	manifest tokenRegistryManifest,
) []byte {
	t.Helper()
	payload, err := json.Marshal(manifest)
	require.NoError(t, err)
	message := append([]byte(tokenRegistryManifestDomain), payload...)
	envelope, err := json.Marshal(tokenRegistryManifestEnvelope{
		Payload: base64.RawURLEncoding.EncodeToString(payload),
		Signature: base64.RawURLEncoding.EncodeToString(
			ed25519.Sign(testTokenRegistryManifestPrivateKey, message),
		),
	})
	require.NoError(t, err)
	return envelope
}

// fakeTokenRegistryStore records what the syncer writes without a database.
type fakeTokenRegistryStore struct {
	mu              sync.Mutex
	entries         map[string]models.TokenRegistryEntry
	syncState       map[string]string
	upserts         int
	prunes          int
	lastPruneCutoff time.Time
	upsertErr       error
	upsertFailFrom  int
	upsertHook      func()
	ops             []string
	syncStateErr    map[string]error
	commitErr       error
	maxBatchBytes   int64
	transactionHook func()
}

type fakeTokenRegistryTxn struct {
	store     *fakeTokenRegistryStore
	entries   map[string]models.TokenRegistryEntry
	syncState map[string]string
	prunes    int
	cutoff    time.Time
	closed    bool
}

func newFakeTokenRegistryStore() *fakeTokenRegistryStore {
	return &fakeTokenRegistryStore{
		entries:   make(map[string]models.TokenRegistryEntry),
		syncState: make(map[string]string),
	}
}

func (f *fakeTokenRegistryStore) UpsertTokenRegistryEntries(
	_ context.Context,
	entries []models.TokenRegistryEntry,
	syncedAt time.Time,
	txn types.Txn,
) (int, error) {
	f.mu.Lock()
	hook := f.upsertHook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.upsertErr != nil {
		return 0, f.upsertErr
	}
	f.upserts++
	f.ops = append(f.ops, "upsert")
	var batchBytes int64
	for idx := range entries {
		batchBytes += tokenRegistryEntryRetainedBytes(&entries[idx])
	}
	if batchBytes > f.maxBatchBytes {
		f.maxBatchBytes = batchBytes
	}
	if f.upsertFailFrom > 0 && f.upserts >= f.upsertFailFrom {
		return 0, errors.New("simulated store failure mid-snapshot")
	}
	target := f.entries
	if fakeTxn, ok := txn.(*fakeTokenRegistryTxn); ok {
		target = fakeTxn.entries
	}
	for _, entry := range entries {
		entry.UpdatedAt = syncedAt
		target[entry.Subject] = entry
	}
	return len(entries), nil
}

func (f *fakeTokenRegistryStore) PruneTokenRegistryEntriesBefore(
	_ context.Context,
	cutoff time.Time,
	txn types.Txn,
) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	target := f.entries
	if fakeTxn, ok := txn.(*fakeTokenRegistryTxn); ok {
		target = fakeTxn.entries
		fakeTxn.prunes++
		fakeTxn.cutoff = cutoff
	} else {
		f.prunes++
		f.lastPruneCutoff = cutoff
	}
	removed := 0
	for subject, entry := range target {
		if entry.UpdatedAt.Before(cutoff) {
			delete(target, subject)
			removed++
		}
	}
	return removed, nil
}

func (f *fakeTokenRegistryStore) GetSyncState(
	key string,
	_ types.Txn,
) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.syncState[key], nil
}

func (f *fakeTokenRegistryStore) SetSyncState(
	key, value string, txn types.Txn,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, "set:"+key)
	if err, ok := f.syncStateErr[key]; ok && err != nil {
		return err
	}
	if fakeTxn, ok := txn.(*fakeTokenRegistryTxn); ok {
		fakeTxn.syncState[key] = value
	} else {
		f.syncState[key] = value
	}
	return nil
}

func (f *fakeTokenRegistryStore) Transaction(_ context.Context) types.Txn {
	f.mu.Lock()
	hook := f.transactionHook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	entries := make(map[string]models.TokenRegistryEntry, len(f.entries))
	maps.Copy(entries, f.entries)
	syncState := make(map[string]string, len(f.syncState))
	maps.Copy(syncState, f.syncState)
	return &fakeTokenRegistryTxn{
		store: f, entries: entries, syncState: syncState,
	}
}

type completionReadCloser struct {
	reader   *bytes.Reader
	consumed atomic.Bool
}

func (r *completionReadCloser) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if r.reader.Len() == 0 {
		r.consumed.Store(true)
	}
	return n, err
}

func (r *completionReadCloser) Close() error { return nil }

func (t *fakeTokenRegistryTxn) Commit() error {
	t.store.mu.Lock()
	defer t.store.mu.Unlock()
	if t.closed {
		return errors.New("transaction already closed")
	}
	t.closed = true
	if t.store.commitErr != nil {
		return t.store.commitErr
	}
	t.store.entries = t.entries
	t.store.syncState = t.syncState
	t.store.prunes += t.prunes
	if !t.cutoff.IsZero() {
		t.store.lastPruneCutoff = t.cutoff
	}
	return nil
}

func (t *fakeTokenRegistryTxn) Rollback() error {
	t.store.mu.Lock()
	defer t.store.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	return nil
}

func (f *fakeTokenRegistryStore) opLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ops...)
}

func (f *fakeTokenRegistryStore) failSyncState(key string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.syncStateErr == nil {
		f.syncStateErr = make(map[string]error)
	}
	f.syncStateErr[key] = err
}

func (f *fakeTokenRegistryStore) snapshot() map[string]models.TokenRegistryEntry {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]models.TokenRegistryEntry, len(f.entries))
	maps.Copy(out, f.entries)
	return out
}

func (f *fakeTokenRegistryStore) state(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.syncState[key]
}

// mappingJSON builds a CIP-26 mapping document in the registry's real shape.
func mappingJSON(subject, name, ticker, logo string) string {
	parts := []string{`"subject":"` + subject + `"`}
	if name != "" {
		parts = append(
			parts,
			`"name":{"sequenceNumber":0,"value":"`+name+`","signatures":[]}`,
		)
	}
	if ticker != "" {
		parts = append(
			parts,
			`"ticker":{"sequenceNumber":0,"value":"`+ticker+`","signatures":[]}`,
		)
	}
	if logo != "" {
		parts = append(
			parts,
			`"logo":{"sequenceNumber":0,"value":"`+logo+`","signatures":[]}`,
		)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// tarballOf builds a gzipped tar in the layout codeload serves: every path is
// under a single generated top-level directory.
func tarballOf(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name:     "cardano-token-registry-master/",
		Typeflag: tar.TypeDir,
		Mode:     0o755,
	}))
	for name, body := range files {
		require.NoError(t, tw.WriteHeader(&tar.Header{
			Name:     "cardano-token-registry-master/" + name,
			Typeflag: tar.TypeReg,
			Mode:     0o644,
			Size:     int64(len(body)),
		}))
		_, err := tw.Write([]byte(body))
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())
	return buf.Bytes()
}

type registryServer struct {
	*httptest.Server
	mu               sync.Mutex
	requests         int
	lastIfNoneMatch  string
	etag             string
	body             []byte
	status           int
	sequence         uint64
	archiveURL       string
	notModifiedOnTag bool
	manifestDelay    time.Duration
	archiveDelay     time.Duration
}

var testRegistryServers sync.Map

func newRegistryServer(t *testing.T, body []byte) *registryServer {
	t.Helper()
	rs := &registryServer{
		body: body, etag: `"abc123"`, status: http.StatusOK, sequence: 1,
	}
	rs.Server = httptest.NewTLSServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rs.mu.Lock()
			etag, body, status, sequence, archiveURL :=
				rs.etag, rs.body, rs.status, rs.sequence, rs.archiveURL
			delay := rs.archiveDelay
			if r.URL.Path == "/manifest" {
				delay = rs.manifestDelay
			}
			conditional := rs.notModifiedOnTag
			if r.URL.Path == "/manifest" {
				rs.requests++
				rs.lastIfNoneMatch = r.Header.Get("If-None-Match")
			}
			rs.mu.Unlock()
			if delay > 0 {
				timer := time.NewTimer(delay)
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-r.Context().Done():
					// Abort rather than return: see
					// TestTokenRegistrySyncFetchErrorStaysIdentifiable.
					panic(http.ErrAbortHandler)
				}
			}
			if r.URL.Path == "/manifest" {
				if etag != "" {
					w.Header().Set("ETag", etag)
				}
				if conditional && r.Header.Get("If-None-Match") == etag {
					w.WriteHeader(http.StatusNotModified)
					return
				}
				_, _ = w.Write(signedTokenRegistryManifest(
					t,
					archiveURL,
					body,
					sequence,
				))
				return
			}
			if etag != "" {
				w.Header().Set("ETag", etag)
			}
			if status != http.StatusOK {
				w.WriteHeader(status)
				return
			}
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(body)
		}),
	)
	rs.archiveURL = rs.URL
	testRegistryServers.Store(rs.URL, rs)
	t.Cleanup(func() {
		testRegistryServers.Delete(rs.URL)
		rs.Close()
	})
	return rs
}

func (rs *registryServer) setBody(body []byte, etag string) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.body = body
	rs.etag = etag
	rs.sequence++
}

func (rs *registryServer) setStatus(status int) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.status = status
	rs.sequence++
	rs.etag = fmt.Sprintf(`"status-%d-%d"`, status, rs.sequence)
}

func (rs *registryServer) setSequence(sequence uint64) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.sequence = sequence
	rs.etag = fmt.Sprintf(`"sequence-%d"`, sequence)
}

func (rs *registryServer) requestCount() int {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.requests
}

func (rs *registryServer) ifNoneMatch() string {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.lastIfNoneMatch
}

func newTestSync(
	t *testing.T,
	store TokenRegistryStore,
	url string,
	mutate func(*TokenRegistryConfig),
) *TokenRegistrySync {
	t.Helper()
	manifestURL := strings.TrimRight(url, "/") + "/manifest"
	serverURL := url
	if parsed, err := neturl.Parse(url); err == nil && parsed.Host != "" {
		serverURL = parsed.Scheme + "://" + parsed.Host
		parsed.User = nil
		parsed.Path = "/manifest"
		parsed.RawPath = ""
		parsed.RawQuery = ""
		parsed.Fragment = ""
		manifestURL = parsed.String()
	}
	cfg := TokenRegistryConfig{
		Store:       store,
		SourceURL:   url,
		ManifestURL: manifestURL,
		TrustedManifestKey: hex.EncodeToString(
			testTokenRegistryManifestPrivateKey.Public().(ed25519.PublicKey),
		),
		Network: "mainnet",
		// httptest binds loopback, which the SSRF guard blocks by default.
		AllowPrivateAddresses: true,
		// Every sync built here carries a credential header, so each
		// redaction check also covers it.
		Headers: map[string]string{"Authorization": "Bearer " + redactHeader},
	}
	if value, ok := testRegistryServers.Load(serverURL); ok {
		server := value.(*registryServer)
		server.mu.Lock()
		server.archiveURL = url
		server.mu.Unlock()
		cfg.HTTPClient = server.Client()
	}
	if mutate != nil {
		mutate(&cfg)
	}
	sync, err := NewTokenRegistrySync(cfg)
	require.NoError(t, err)
	return sync
}

func TestTokenRegistrySyncStoresMappings(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"README.md": "not a mapping",
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed,
			"Djed USD",
			"DJED",
			"",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(t, 2, written)
	entries := store.snapshot()
	require.Len(t, entries, 2)
	require.Equal(t, "nutcoin", entries[syncSubjectNut].Name)
	require.Equal(t, "NUT", entries[syncSubjectNut].Ticker)
	require.Equal(t, "Djed USD", entries[syncSubjectDjed].Name)
}

func TestTokenRegistryManifestRejectsInvalidSignature(t *testing.T) {
	t.Parallel()
	body := []byte("snapshot")
	raw := signedTokenRegistryManifest(
		t,
		"https://registry.example/snapshot.tar.gz",
		body,
		1,
	)
	var envelope tokenRegistryManifestEnvelope
	require.NoError(t, json.Unmarshal(raw, &envelope))
	signature, err := base64.RawURLEncoding.DecodeString(envelope.Signature)
	require.NoError(t, err)
	signature[0] ^= 0xff
	envelope.Signature = base64.RawURLEncoding.EncodeToString(signature)
	raw, err = json.Marshal(envelope)
	require.NoError(t, err)

	_, err = verifyTokenRegistryManifest(
		raw,
		testTokenRegistryManifestPrivateKey.Public().(ed25519.PublicKey),
		"https://registry.example/snapshot.tar.gz",
	)
	require.ErrorContains(t, err, "invalid signature")
}

func TestTokenRegistrySyncRejectsHTTPSRedirectToHTTP(t *testing.T) {
	t.Parallel()
	plain := httptest.NewServer(http.HandlerFunc(
		func(http.ResponseWriter, *http.Request) {},
	))
	t.Cleanup(plain.Close)
	secure := httptest.NewTLSServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, plain.URL, http.StatusFound)
		},
	))
	t.Cleanup(secure.Close)
	sync, err := NewTokenRegistrySync(TokenRegistryConfig{
		Store:                 newFakeTokenRegistryStore(),
		SourceURL:             secure.URL + "/snapshot.tar.gz",
		ManifestURL:           secure.URL + "/manifest",
		TrustedManifestKey:    testTokenRegistryManifestKey(),
		HTTPClient:            secure.Client(),
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)

	_, err = sync.SyncOnce(t.Context())
	for errors.Unwrap(err) != nil {
		err = errors.Unwrap(err)
	}
	require.EqualError(t, err, "token registry URLs must use HTTPS")
}

func TestTokenRegistrySnapshotRequiresManifestSizeAndDigest(t *testing.T) {
	t.Parallel()
	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	})
	server := newRegistryServer(t, body)
	sync := newTestSync(t, newFakeTokenRegistryStore(), server.URL, nil)
	digest := blake2b.Sum256(body)
	manifest := tokenRegistryManifest{
		Version:       tokenRegistryManifestVersion,
		Sequence:      1,
		ArchiveURL:    server.URL,
		ArchiveBytes:  int64(len(body)),
		ArchiveDigest: hex.EncodeToString(digest[:]),
	}

	wrongSize := manifest
	wrongSize.ArchiveBytes++
	_, err := sync.stageAuthenticatedSnapshot(
		t.Context(),
		bytes.NewReader(body),
		wrongSize,
	)
	require.ErrorContains(t, err, "manifest declares")

	wrongDigest := manifest
	wrongDigest.ArchiveDigest = strings.Repeat("0", 64)
	_, err = sync.stageAuthenticatedSnapshot(
		t.Context(),
		bytes.NewReader(body),
		wrongDigest,
	)
	require.ErrorContains(t, err, "digest does not match")
}

func TestTokenRegistrySnapshotChecksDigestBeforeParsingArchive(t *testing.T) {
	t.Parallel()
	body := []byte("not a gzip archive")
	server := newRegistryServer(t, body)
	sync := newTestSync(t, newFakeTokenRegistryStore(), server.URL, nil)
	digest := blake2b.Sum256([]byte("different archive"))
	_, err := sync.stageAuthenticatedSnapshot(
		t.Context(),
		bytes.NewReader(body),
		tokenRegistryManifest{
			ArchiveBytes:  int64(len(body)),
			ArchiveDigest: hex.EncodeToString(digest[:]),
		},
	)
	require.ErrorContains(t, err, "digest does not match manifest")
}

func TestTokenRegistrySnapshotDigestCoversResponseThroughEOF(t *testing.T) {
	t.Parallel()
	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	})
	server := newRegistryServer(t, body)
	sync := newTestSync(t, newFakeTokenRegistryStore(), server.URL, nil)
	digest := blake2b.Sum256(body)
	tracked := &completionReadCloser{reader: bytes.NewReader(body)}
	stage, err := sync.stageAuthenticatedSnapshot(
		t.Context(),
		tracked,
		tokenRegistryManifest{
			ArchiveBytes:  int64(len(body)),
			ArchiveDigest: hex.EncodeToString(digest[:]),
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stage.close(os.Remove)) })
	require.True(t, tracked.consumed.Load())
}

func TestTokenRegistryManifestSequencePolicy(t *testing.T) {
	t.Parallel()
	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	})

	t.Run("lower rejected", func(t *testing.T) {
		t.Parallel()
		server := newRegistryServer(t, body)
		store := newFakeTokenRegistryStore()
		store.syncState[tokenRegistrySnapshotIDKey] =
			testTokenRegistrySnapshotIdentity(server.URL)
		store.syncState[tokenRegistryManifestSequence] = "2"
		store.syncState[tokenRegistrySnapshotDigestKey] = strings.Repeat("a", 64)
		sync := newTestSync(t, store, server.URL, nil)
		_, err := sync.SyncOnce(t.Context())
		require.ErrorContains(t, err, "below stored sequence")
		require.Equal(t, "2", store.state(tokenRegistryManifestSequence))
	})

	t.Run("lower accepted explicitly", func(t *testing.T) {
		t.Parallel()
		server := newRegistryServer(t, body)
		store := newFakeTokenRegistryStore()
		store.syncState[tokenRegistrySnapshotIDKey] =
			testTokenRegistrySnapshotIdentity(server.URL)
		store.syncState[tokenRegistryManifestSequence] = "2"
		store.syncState[tokenRegistrySnapshotDigestKey] = strings.Repeat("a", 64)
		sync := newTestSync(t, store, server.URL, func(cfg *TokenRegistryConfig) {
			cfg.AllowRollback = true
		})
		_, err := sync.SyncOnce(t.Context())
		require.NoError(t, err)
		require.Equal(t, "1", store.state(tokenRegistryManifestSequence))
	})

	t.Run("same sequence different digest rejected", func(t *testing.T) {
		t.Parallel()
		server := newRegistryServer(t, body)
		store := newFakeTokenRegistryStore()
		store.syncState[tokenRegistrySnapshotIDKey] =
			testTokenRegistrySnapshotIdentity(server.URL)
		store.syncState[tokenRegistryManifestSequence] = "1"
		store.syncState[tokenRegistrySnapshotDigestKey] = strings.Repeat("a", 64)
		sync := newTestSync(t, store, server.URL, func(cfg *TokenRegistryConfig) {
			cfg.AllowRollback = true
		})
		_, err := sync.SyncOnce(t.Context())
		require.ErrorContains(t, err, "changes digest")
		require.Equal(t, "1", store.state(tokenRegistryManifestSequence))
	})
}

func TestTokenRegistrySyncPersistsAndSendsETag(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	})
	server := newRegistryServer(t, body)
	server.notModifiedOnTag = true
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	written, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, written)
	require.Equal(
		t,
		`"abc123"`,
		store.state(TokenRegistrySyncStateKey),
	)

	// The registry is ~240MB for mainnet; a second sync against an unchanged
	// registry must cost one conditional request, not another full download.
	written, err = sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Zero(t, written)
	require.Equal(t, `"abc123"`, server.ifNoneMatch())
	require.Equal(t, 2, server.requestCount())
	require.Equal(t, 1, store.upserts, "304 must not write to the store")
}

func TestTokenRegistrySyncClearsOmittedManifestETag(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	})
	server := newRegistryServer(t, body)
	server.notModifiedOnTag = true
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, `"abc123"`, store.state(TokenRegistrySyncStateKey))

	server.mu.Lock()
	server.etag = ""
	server.mu.Unlock()
	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Zero(t, written)
	require.Empty(t, store.state(TokenRegistrySyncStateKey))
	require.Equal(t, 1, store.upserts)
}

func TestTokenRegistrySyncDropsLogosByDefault(t *testing.T) {
	t.Parallel()

	// Logos are roughly 90% of registry bytes; storing them is opt-in.
	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "iVBORw0KGgoAAAA=",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Empty(t, store.snapshot()[syncSubjectNut].Logo)
}

func TestTokenRegistrySyncStoresLogosWhenEnabled(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "iVBORw0KGgoAAAA=",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.StoreLogos = true
	})

	_, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(t, "iVBORw0KGgoAAAA=", store.snapshot()[syncSubjectNut].Logo)
}

func TestTokenRegistrySyncIgnoresNonMappingFiles(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"README.md":          "hello",
		"mappings/notes.txt": "not json",
		"nix/default.nix":    "{}",
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"",
			"",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(t, 1, written)
}

func TestTokenRegistrySyncSkipsMalformedMappings(t *testing.T) {
	t.Parallel()

	// A complete authenticated snapshot is applied atomically. Valid rows from
	// an archive with unusable mappings must not become visible on their own.
	body := tarballOf(t, map[string]string{
		"mappings/broken.json":    `{"subject": `,
		"mappings/nosubject.json": `{"name":{"value":"x"}}`,
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"",
			"",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	var transactionCalls atomic.Int64
	store.transactionHook = func() { transactionCalls.Add(1) }
	sync := newTestSync(t, store, server.URL, nil)

	written, err := sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "unusable mappings: 2")
	require.Zero(t, written)
	require.Zero(t, transactionCalls.Load())
	require.Zero(t, store.upserts)
	require.Empty(t, store.ops)
	require.Empty(t, store.snapshot())
}

func TestTokenRegistrySyncSkipsSubjectOnlyMappings(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": `{"subject":"` + syncSubjectNut + `"}`,
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Zero(t, written)
}

func TestTokenRegistrySyncRejectsOversizedBody(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"",
			"",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.MaxBytes = 8
	})

	_, err := sync.SyncOnce(t.Context())

	require.Error(t, err)
	require.Empty(t, store.state(TokenRegistrySyncStateKey),
		"a failed sync must not record the ETag")
}

func TestTokenRegistrySyncRejectsExcessiveDecompressedContent(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	gz := gzip.NewWriter(&body)
	tw := tar.NewWriter(gz)
	content := make([]byte, 64<<10)
	_, err := rand.New(rand.NewSource(1)).Read(content)
	require.NoError(t, err)
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name: "cardano-token-registry-master/README.md", Typeflag: tar.TypeReg,
		Mode: 0o644, Size: int64(len(content)),
	}))
	_, err = tw.Write(content)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())

	tracked := &countingTestReader{reader: bytes.NewReader(body.Bytes())}
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, "https://registry.invalid", func(c *TokenRegistryConfig) {
		c.MaxDecompressedBytes = 4 << 10
	})

	_, err = sync.stageSnapshot(t.Context(), tracked)

	require.ErrorContains(t, err, "decompressed")
	require.Less(t, tracked.read, int64(body.Len()), "reader must stop before consuming the full archive")
	require.Empty(t, store.snapshot())
}

type countingTestReader struct {
	reader io.Reader
	read   int64
}

func (r *countingTestReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.read += int64(n)
	return n, err
}

func TestTokenRegistrySyncRejectsExcessiveArchiveEntries(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"README.md": "one",
		"LICENSE":   "two",
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "", "",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.MaxArchiveEntries = 2
	})

	_, err := sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "archive entries")
	require.Empty(t, store.snapshot())
	require.Empty(t, store.state(tokenRegistryStampKey))
}

func TestTokenRegistrySyncRejectsExcessiveAcceptedMappings(t *testing.T) {
	t.Parallel()

	subjects := manySubjects(3)
	files := make(map[string]string, len(subjects))
	for idx, subject := range subjects {
		files["mappings/"+subject+".json"] = mappingJSON(
			subject, fmt.Sprintf("token %d", idx), "", "",
		)
	}
	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "established", "", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.MaxAcceptedEntries = 2
		c.MaxBatchBytes = 100
	})
	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	entriesBefore := store.snapshot()
	stampBefore := store.state(tokenRegistryStampKey)
	etagBefore := store.state(TokenRegistrySyncStateKey)
	identityBefore := store.state(tokenRegistrySnapshotIDKey)
	server.setBody(tarballOf(t, files), `"too-many"`)

	_, err = sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "accepted mappings")
	require.Equal(t, entriesBefore, store.snapshot())
	require.Equal(t, stampBefore, store.state(tokenRegistryStampKey))
	require.Equal(t, etagBefore, store.state(TokenRegistrySyncStateKey))
	require.Equal(t, identityBefore, store.state(tokenRegistrySnapshotIDKey))
}

func TestTokenRegistrySyncBoundsRetainedBatchBytes(t *testing.T) {
	t.Parallel()

	subjects := manySubjects(4)
	files := make(map[string]string, len(subjects))
	for _, subject := range subjects {
		files["mappings/"+subject+".json"] = mappingJSON(
			subject, strings.Repeat("N", 150), "", "",
		)
	}
	server := newRegistryServer(t, tarballOf(t, files))
	store := newFakeTokenRegistryStore()
	const maxBatchBytes int64 = 400
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.MaxBatchBytes = maxBatchBytes
	})

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(t, len(subjects), written)
	require.LessOrEqual(t, store.maxBatchBytes, maxBatchBytes)
}

// TestTokenRegistrySyncSkipsEntryAboveRetainedBatchLimit verifies that a
// retained-batch limit below the default per-entry limit rejects the partial
// snapshot and keeps the previously stored rows.
func TestTokenRegistrySyncSkipsEntryAboveRetainedBatchLimit(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed,
			"stored before oversized mapping",
			"DJED",
			"",
		),
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"small mapping remains available",
			"NUT",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	const maxBatchBytes int64 = 300
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.MaxBatchBytes = maxBatchBytes
	})

	written, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 2, written)
	require.Len(t, store.snapshot(), 2)
	prunesBefore := store.prunes

	oversized := mappingJSON(
		syncSubjectDjed,
		strings.Repeat("X", 300),
		"DJED",
		"",
	)
	oversizedEntry, err := ParseTokenRegistryEntry([]byte(oversized))
	require.NoError(t, err)
	require.Greater(
		t,
		tokenRegistryEntryRetainedBytes(oversizedEntry),
		maxBatchBytes,
	)
	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectDjed + ".json": oversized,
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"updated mapping must not leak from rejected snapshot",
			"NUT",
			"",
		),
	}), `"etag2"`)

	written, err = sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "unusable mappings: 1")
	require.Zero(t, written)
	require.LessOrEqual(t, store.maxBatchBytes, maxBatchBytes)
	require.Equal(t, prunesBefore, store.prunes,
		"a skipped entry must defer reconciliation")
	entries := store.snapshot()
	require.Equal(
		t,
		"stored before oversized mapping",
		entries[syncSubjectDjed].Name,
		"the previous usable mapping must remain stored",
	)
	require.Equal(t, "small mapping remains available", entries[syncSubjectNut].Name)
}

func TestTokenRegistrySyncIngestsArtifactBeforeTransaction(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	})
	tracked := &completionReadCloser{reader: bytes.NewReader(body)}
	client := &http.Client{Transport: roundTripFunc(func(
		req *http.Request,
	) (*http.Response, error) {
		responseBody := io.ReadCloser(tracked)
		contentType := "application/gzip"
		if req.URL.Path == "/manifest" {
			responseBody = io.NopCloser(bytes.NewReader(
				signedTokenRegistryManifest(
					t,
					"https://registry.example.test/archive.tar.gz",
					body,
					1,
				),
			))
			contentType = "application/json"
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"ETag":         []string{`"etag"`},
				"Content-Type": []string{contentType},
			},
			Body:          responseBody,
			ContentLength: -1,
		}, nil
	})}
	store := newFakeTokenRegistryStore()
	transactionStarted := false
	store.transactionHook = func() {
		transactionStarted = true
		require.True(
			t,
			tracked.consumed.Load(),
			"metadata transaction began before artifact ingestion completed",
		)
	}
	sync, err := NewTokenRegistrySync(TokenRegistryConfig{
		Store:                 store,
		SourceURL:             "https://registry.example.test/archive.tar.gz",
		ManifestURL:           "https://registry.example.test/manifest",
		TrustedManifestKey:    testTokenRegistryManifestKey(),
		HTTPClient:            client,
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(t, 1, written)
	require.True(t, transactionStarted)
}

func TestTokenRegistrySyncSkipsOversizedMapping(t *testing.T) {
	t.Parallel()

	huge := strings.Repeat("A", 4096)
	body := tarballOf(t, map[string]string{
		"mappings/huge.json": mappingJSON(
			syncSubjectDjed,
			huge,
			"",
			"",
		),
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"",
			"",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.MaxEntryBytes = 1024
	})

	written, err := sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "unusable mappings: 1")
	require.Zero(t, written)
	require.Empty(t, store.snapshot())
}

func TestTokenRegistrySyncErrorsOnBadStatus(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, nil)
	server.status = http.StatusInternalServerError
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())

	require.Error(t, err)
	require.Contains(t, err.Error(), "500")
	require.Empty(t, store.state(TokenRegistrySyncStateKey))
}

func TestTokenRegistrySyncErrorsOnNonGzipBody(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, []byte("this is not a gzip stream"))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())

	require.Error(t, err)
}

func TestTokenRegistrySyncBlocksPrivateAddressesByDefault(t *testing.T) {
	t.Parallel()

	// The SSRF guard the per-URL fetcher uses applies here too: a registry
	// source URL is operator-supplied, and must not become a way to make the
	// node fetch from its own network.
	server := newRegistryServer(t, nil)
	store := newFakeTokenRegistryStore()
	sync, err := NewTokenRegistrySync(TokenRegistryConfig{
		Store:              store,
		SourceURL:          server.URL,
		ManifestURL:        server.URL + "/manifest",
		TrustedManifestKey: testTokenRegistryManifestKey(),
		Network:            "mainnet",
	})
	require.NoError(t, err)

	_, err = sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "validate token registry source URL failed")
}

func TestNewTokenRegistrySyncResolvesSourceByNetwork(t *testing.T) {
	t.Parallel()

	for network, want := range map[string]string{
		"mainnet": "cardano-foundation/cardano-token-registry",
		"preprod": "input-output-hk/metadata-registry-testnet",
		"preview": "input-output-hk/metadata-registry-testnet",
		"devnet":  "input-output-hk/metadata-registry-testnet",
	} {
		t.Run(network, func(t *testing.T) {
			t.Parallel()
			sync, err := NewTokenRegistrySync(TokenRegistryConfig{
				Store:              newFakeTokenRegistryStore(),
				Network:            network,
				ManifestURL:        "https://registry.example.test/manifest",
				TrustedManifestKey: testTokenRegistryManifestKey(),
			})
			require.NoError(t, err)
			require.Contains(t, sync.SourceURL(), want)
		})
	}
}

func TestNewTokenRegistrySyncPrefersExplicitSourceURL(t *testing.T) {
	t.Parallel()

	sync, err := NewTokenRegistrySync(TokenRegistryConfig{
		Store:              newFakeTokenRegistryStore(),
		Network:            "mainnet",
		SourceURL:          "https://mirror.example.test/registry.tar.gz",
		ManifestURL:        "https://mirror.example.test/manifest",
		TrustedManifestKey: testTokenRegistryManifestKey(),
	})

	require.NoError(t, err)
	require.Equal(
		t,
		"https://mirror.example.test/registry.tar.gz",
		sync.SourceURL(),
	)
}

// gateProbeContext reports the first time SyncOnce selects on its Done
// channel, which is the point where a call that cannot get the sync slot is
// about to wait for it.
type gateProbeContext struct {
	context.Context
	reached chan struct{}
	once    sync.Once
	cancel  context.CancelFunc
}

func (c *gateProbeContext) withCancel() context.CancelFunc {
	c.Context, c.cancel = context.WithCancel(c.Context)
	return c.cancel
}

func (c *gateProbeContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.reached) })
	return c.Context.Done()
}

// requireGoroutineBlocked blocks until goroutine id is parked in state, read
// from a full stack dump. The state is how a goroutine that is waiting is told
// apart from one that is merely still running toward the wait.
func requireGoroutineBlocked(t *testing.T, id, state, msg string) {
	t.Helper()
	header := "goroutine " + id + " [" + state
	testutil.WaitForCondition(t, func() bool {
		buf := make([]byte, 1<<20)
		for {
			n := runtime.Stack(buf, true)
			if n < len(buf) {
				buf = buf[:n]
				break
			}
			buf = make([]byte, 2*len(buf))
		}
		return strings.Contains(string(buf), header)
	}, testutil.AsyncWait, msg)
}

// startLabeled starts the worker under a pprof label unique to the test so the
// goroutine it spawns inherits it and can be told apart from every other
// goroutine in the process.
func startLabeled(t *testing.T, s *TokenRegistrySync) {
	t.Helper()
	var err error
	pprof.Do(
		t.Context(),
		pprof.Labels("tokenregistrytest", t.Name()),
		func(ctx context.Context) { err = s.Start(ctx) },
	)
	require.NoError(t, err)
}

// requireLabeledGoroutineIn blocks until a goroutine carrying this test's
// label has frame on its stack. While another call holds the sync slot, a
// worker inside SyncOnce can only be waiting for that slot.
func requireLabeledGoroutineIn(t *testing.T, frame, msg string) {
	t.Helper()
	testutil.WaitForCondition(t, func() bool {
		var buf bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&buf, 1); err != nil {
			return false
		}
		for group := range strings.SplitSeq(buf.String(), "\n\n") {
			if strings.Contains(group, `"`+t.Name()+`"`) &&
				strings.Contains(group, frame) {
				return true
			}
		}
		return false
	}, testutil.AsyncWait, msg)
}

func TestTokenRegistrySyncStartStop(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"",
			"",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.Interval = time.Hour
	})

	require.NoError(t, sync.Start(t.Context()))
	require.Error(t, sync.Start(t.Context()), "double Start must be refused")

	require.Eventually(t, func() bool {
		return len(store.snapshot()) == 1
	}, testutil.AsyncWait, 10*time.Millisecond)

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, sync.Stop(stopCtx))
	require.NoError(t, sync.Stop(stopCtx), "Stop must be idempotent")
}

// TestNewTokenRegistrySyncClientTimeout covers how the configured request
// timeout bounds the HTTP client. A caller-supplied client with no Timeout of
// its own is bounded explicitly, because secureHTTPClient does not set one and
// a stalled source could otherwise hold SyncOnce open past the whole-download
// budget. A caller who asked for something tighter than the configured budget
// meant it, so that is not loosened.
func TestNewTokenRegistrySyncClientTimeout(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		client *http.Client
		want   time.Duration
	}{
		"caller client without timeout is bounded": {
			client: &http.Client{},
			want:   42 * time.Second,
		},
		"stricter caller timeout is kept": {
			client: &http.Client{Timeout: 5 * time.Second},
			want:   5 * time.Second,
		},
		"default client is bounded": {
			want: 42 * time.Second,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			sync, err := NewTokenRegistrySync(TokenRegistryConfig{
				Store:              newFakeTokenRegistryStore(),
				Network:            "mainnet",
				ManifestURL:        "https://registry.example.test/manifest",
				TrustedManifestKey: testTokenRegistryManifestKey(),
				HTTPClient:         tc.client,
				RequestTimeout:     42 * time.Second,
			})

			require.NoError(t, err)
			require.Equal(t, tc.want, sync.client.Timeout)
		})
	}
}

func TestTokenRegistrySyncSharesDownloadTimeout(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	})
	server := newRegistryServer(t, body)
	server.mu.Lock()
	server.manifestDelay = 100 * time.Millisecond
	server.archiveDelay = 100 * time.Millisecond
	server.mu.Unlock()
	sync := newTestSync(
		t,
		newFakeTokenRegistryStore(),
		server.URL,
		func(cfg *TokenRegistryConfig) {
			cfg.RequestTimeout = 150 * time.Millisecond
		},
	)

	_, err := sync.SyncOnce(t.Context())

	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestTokenRegistrySyncStopWaitsForWorkerAfterContextExpiry is the shutdown
// safety property: node_shutdown.go closes the metadata store immediately
// after Stop returns, so a Stop that gives up on an expired context would
// leave the worker free to use a closed store. Stop must therefore keep
// waiting for the worker to exit even once its context is done.
func TestTokenRegistrySyncStopWaitsForWorkerAfterContextExpiry(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "", "",
		),
	})
	server := newRegistryServer(t, body)
	store := newFakeTokenRegistryStore()
	// Block the worker inside a store write, where cancelling its context
	// does not release it. This is the case a context-bounded Stop would
	// return early on.
	release := make(chan struct{})
	entered := make(chan struct{})
	store.upsertHook = func() {
		close(entered)
		<-release
	}
	var releaseOnce sync.Once
	releaseWorker := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseWorker()
	sync := newTestSync(t, store, server.URL, func(c *TokenRegistryConfig) {
		c.Interval = time.Hour
	})
	require.NoError(t, sync.Start(t.Context()))
	testutil.RequireReceive(
		t,
		entered,
		testutil.AsyncWait,
		"worker did not reach the store write",
	)

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	type stopResult struct {
		err    error
		exited bool
	}
	stopped := make(chan stopResult, 1)
	stopperID := make(chan string, 1)
	go func() {
		var buf [64]byte
		line := string(buf[:runtime.Stack(buf[:], false)])
		fields := strings.Fields(line)
		stopperID <- fields[1]
		err := sync.Stop(expired)
		// Read at the instant Stop returns: the contract is that the worker
		// has already exited, not merely been signaled.
		var exited bool
		select {
		case <-sync.done:
			exited = true
		default:
		}
		stopped <- stopResult{err: err, exited: exited}
	}()

	// The worker is still parked in the store write, so the only way Stop can
	// be parked in a channel receive is the wait on the worker's done channel
	// that follows the expired context: its other wait is a select. Seeing it
	// there, rather than a timer expiring, proves Stop is blocked on the
	// worker before the worker is released.
	requireGoroutineBlocked(
		t,
		testutil.RequireReceive(
			t,
			stopperID,
			testutil.AsyncWait,
			"Stop goroutine did not start",
		),
		"chan receive",
		"Stop did not block waiting for the worker to exit",
	)

	releaseWorker()
	res := testutil.RequireReceive(
		t,
		stopped,
		testutil.AsyncWait,
		"Stop did not return after the worker drained",
	)
	require.NoError(t, res.err)
	require.True(
		t,
		res.exited,
		"Stop returned before the worker goroutine exited",
	)
}

// TestTokenRegistrySyncRetiresSubjectsDroppedUpstream is the reconciliation
// property: an upsert-only sync would serve a delisted token's metadata
// forever, because nothing in a later snapshot mentions it.
func TestTokenRegistrySyncRetiresSubjectsDroppedUpstream(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed,
			"Djed USD",
			"DJED",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 2)

	// The next snapshot no longer carries DJED.
	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	}), `"etag2"`)

	_, err = sync.SyncOnce(t.Context())

	require.NoError(t, err)
	entries := store.snapshot()
	require.Contains(t, entries, syncSubjectNut)
	require.NotContains(t, entries, syncSubjectDjed)
}

// TestTokenRegistrySyncRetiresSubjectsThatLoseAllProperties covers the other
// way a subject stops being useful: it stays in the archive but its properties
// are removed, so the parser yields an empty entry the sync skips. Skipping
// alone would leave the old row serving stale metadata.
func TestTokenRegistrySyncRetiresSubjectsThatLoseAllProperties(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 1)

	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": `{"subject":"` + syncSubjectNut + `"}`,
	}), `"etag2"`)

	_, err = sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.NotContains(t, store.snapshot(), syncSubjectNut)
}

// TestTokenRegistrySyncDoesNotPruneOnFailedSnapshot is the safety half:
// pruning against a snapshot that never finished would delete live subjects
// the failed run simply had not reached yet.
func TestTokenRegistrySyncDoesNotPruneOnFailedSnapshot(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 1)
	sequenceAfterSuccess := store.state(tokenRegistryManifestSequence)
	digestAfterSuccess := store.state(tokenRegistrySnapshotDigestKey)
	// The first, successful sync legitimately reconciles; only the failed one
	// that follows must not.
	prunesAfterSuccess := store.prunes

	server.setStatus(http.StatusInternalServerError)

	_, err = sync.SyncOnce(t.Context())

	require.Error(t, err)
	require.Equal(
		t,
		prunesAfterSuccess,
		store.prunes,
		"a failed snapshot must not prune",
	)
	require.Contains(t, store.snapshot(), syncSubjectNut)
	require.Equal(
		t,
		sequenceAfterSuccess,
		store.state(tokenRegistryManifestSequence),
	)
	require.Equal(
		t,
		digestAfterSuccess,
		store.state(tokenRegistrySnapshotDigestKey),
	)
}

// TestTokenRegistrySyncDoesNotPruneOnNotModified: a 304 applies no snapshot,
// so there is nothing to reconcile against.
func TestTokenRegistrySyncDoesNotPruneOnNotModified(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	}))
	server.notModifiedOnTag = true
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	prunesAfterFirst := store.prunes

	_, err = sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(t, prunesAfterFirst, store.prunes)
	require.Contains(t, store.snapshot(), syncSubjectNut)
}

// manySubjects builds n distinct, valid registry subjects.
func manySubjects(n int) []string {
	out := make([]string, 0, n)
	for i := range n {
		// 56 hex characters: a policy ID with the index encoded in the tail.
		out = append(out, fmt.Sprintf("%048x%08x", i, i))
	}
	return out
}

// TestTokenRegistrySyncFailureAfterBatchFlushRollsBackSnapshot covers a store
// failure after one batch has executed in the transaction. No row or snapshot
// state from the rejected artifact may become visible.
func TestTokenRegistrySyncFailureAfterBatchFlushRollsBackSnapshot(
	t *testing.T,
) {
	t.Parallel()

	// A subject already served from an earlier, successful snapshot.
	established := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed, "Djed USD", "DJED", "",
		),
	})
	server := newRegistryServer(t, established)
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)
	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, "DJED", store.snapshot()[syncSubjectDjed].Ticker)
	prunesBefore := store.prunes
	etagBefore := store.state(TokenRegistrySyncStateKey)

	// The next snapshot spans more than one batch, and the store fails on
	// the second write -- after the first has already been committed.
	files := map[string]string{}
	for i, subject := range manySubjects(tokenRegistryBatchSize + 50) {
		files["mappings/"+subject+".json"] = mappingJSON(
			subject,
			fmt.Sprintf("token %d", i),
			"",
			"",
		)
	}
	server.setBody(tarballOf(t, files), `"etag2"`)
	store.mu.Lock()
	store.upsertFailFrom = store.upserts + 2
	store.mu.Unlock()

	_, err = sync.SyncOnce(t.Context())

	require.Error(t, err)
	entries := store.snapshot()
	require.Contains(
		t,
		entries,
		syncSubjectDjed,
		"a mid-snapshot failure must not drop an already-served subject",
	)
	require.Equal(
		t,
		"DJED",
		entries[syncSubjectDjed].Ticker,
		"an already-served subject must keep its properties",
	)
	require.Len(t, entries, 1, "rejected snapshot rows must roll back")
	require.Equal(
		t,
		prunesBefore,
		store.prunes,
		"a partial snapshot must not prune",
	)
	require.Equal(
		t,
		etagBefore,
		store.state(TokenRegistrySyncStateKey),
		"a partial snapshot must not advance the ETag, so the next run retries it in full",
	)
}

// TestTokenRegistrySyncRetriesAfterRolledBackSnapshot completes the story: a
// failed attempt leaves no partial rows, and the next pass applies the whole
// snapshot.
func TestTokenRegistrySyncRetriesAfterRolledBackSnapshot(t *testing.T) {
	t.Parallel()

	subjects := manySubjects(tokenRegistryBatchSize + 50)
	files := map[string]string{}
	for i, subject := range subjects {
		files["mappings/"+subject+".json"] = mappingJSON(
			subject,
			fmt.Sprintf("token %d", i),
			"",
			"",
		)
	}
	server := newRegistryServer(t, tarballOf(t, files))
	store := newFakeTokenRegistryStore()
	store.upsertFailFrom = 2
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.Error(t, err)
	require.Empty(t, store.snapshot())
	require.Empty(t, store.state(tokenRegistryStampKey))
	require.Empty(t, store.state(TokenRegistrySyncStateKey))

	// Clear the fault; the retry sees the same registry.
	store.mu.Lock()
	store.upsertFailFrom = 0
	store.mu.Unlock()

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(t, len(subjects), written)
	require.Len(t, store.snapshot(), len(subjects))
}

func TestTokenRegistrySyncReportsStagingCleanupFailure(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)
	cleanupErr := errors.New("simulated staging cleanup failure")
	var stagePath string
	sync.removeStageFile = func(path string) error {
		stagePath = path
		require.NoError(t, os.Remove(path))
		return cleanupErr
	}

	written, err := sync.SyncOnce(t.Context())

	require.Zero(t, written)
	require.ErrorIs(t, err, cleanupErr)
	require.Len(
		t,
		store.snapshot(),
		1,
		"the snapshot commits before its staging file is removed",
	)
	require.NotEmpty(t, store.state(TokenRegistrySyncStateKey))
	_, statErr := os.Stat(stagePath)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestTokenRegistrySyncPreservesPrimaryErrorWhenCleanupFails(
	t *testing.T,
) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	primaryErr := errors.New("simulated upsert failure")
	store.upsertErr = primaryErr
	sync, logs := captureSync(t, store, server.URL)
	cleanupErr := errors.New("simulated staging cleanup failure")
	sync.removeStageFile = func(path string) error {
		require.NoError(t, os.Remove(path))
		return cleanupErr
	}

	written, err := sync.SyncOnce(t.Context())

	require.Zero(t, written)
	require.ErrorIs(t, err, primaryErr)
	require.NotErrorIs(t, err, cleanupErr)
	require.Empty(t, store.snapshot())
	require.Contains(
		t,
		logs.String(),
		"cleaning token registry staging file failed after sync error",
	)
	require.Contains(t, logs.String(), cleanupErr.Error())
}

// TestTokenRegistrySyncDoesNotPruneEmptySnapshot guards the worst failure
// this design can produce. A 200 carrying a well-formed archive with no
// usable mappings -- an upstream layout change that moves or renames
// mappings/, a truncated-but-valid artifact, a mirror serving the wrong
// repository -- would otherwise reconcile the whole table to nothing and
// record the ETag, leaving the node serving no registry metadata at all
// until the archive changes again.
func TestTokenRegistrySyncDoesNotPruneEmptySnapshot(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)
	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 1)
	prunesBefore := store.prunes
	etagBefore := store.state(TokenRegistrySyncStateKey)

	// Same repository, but nothing the sync recognizes as a mapping.
	server.setBody(tarballOf(t, map[string]string{
		"README.md":            "the layout changed",
		"elsewhere/moved.json": mappingJSON(syncSubjectDjed, "Djed", "", ""),
	}), `"etag-empty"`)

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Zero(t, written)
	require.Equal(
		t,
		prunesBefore,
		store.prunes,
		"an empty snapshot must not reconcile the table to nothing",
	)
	require.Contains(t, store.snapshot(), syncSubjectNut)
	require.Equal(
		t,
		etagBefore,
		store.state(TokenRegistrySyncStateKey),
		"an empty snapshot must not be recorded, so the next run retries it",
	)
}

// TestTokenRegistrySyncEmptyFirstSnapshotIsNotAnError covers a node whose
// very first sync sees nothing usable: there is nothing to protect, so this
// is a quiet no-op rather than a failure.
func TestTokenRegistrySyncEmptyFirstSnapshotIsNotAnError(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"README.md": "no mappings here",
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	written, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Zero(t, written)
	require.Empty(t, store.snapshot())
}

// TestTokenRegistrySyncStampsWholeSeconds pins the stamp the prune compares
// against to second resolution. MySQL's `datetime` column carries no
// fractional seconds, so a sub-second stamp would be stored rounded while the
// prune compared against the unrounded value -- deleting the very snapshot
// just written. Truncating at the source keeps written value and cutoff
// identical on every backend.
func TestTokenRegistrySyncStampsWholeSeconds(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)
	sync.now = func() time.Time {
		return time.Date(2026, 8, 20, 12, 0, 0, 123456789, time.UTC)
	}

	_, err := sync.SyncOnce(t.Context())

	require.NoError(t, err)
	stamp := store.snapshot()[syncSubjectNut].UpdatedAt
	require.Equal(t, stamp.Truncate(time.Second), stamp)
	require.Equal(t, store.lastPruneCutoff, stamp)
}

// TestTokenRegistrySyncIgnoresETagFromADifferentSource covers an operator
// repointing sourceUrl, or a network change. The stored validator belongs to
// the old source; sending it to a new one risks accepting a 304 that means
// "your copy of the *other* registry is current", leaving this node serving
// the wrong network's metadata forever.
func TestTokenRegistrySyncIgnoresETagFromADifferentSource(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	})
	first := newRegistryServer(t, body)
	first.notModifiedOnTag = true
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, first.URL, nil)
	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)

	// A different source that happens to use the same validator value.
	second := newRegistryServer(t, body)
	second.notModifiedOnTag = true
	moved := newTestSync(t, store, second.URL, nil)

	written, err := moved.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(
		t,
		1,
		written,
		"a new source must be fetched in full, not short-circuited by the previous source's ETag",
	)
	require.Empty(
		t,
		second.ifNoneMatch(),
		"the previous source's ETag must not be sent to a new source",
	)
}

func TestTokenRegistrySyncScopesManifestStateToSnapshotIdentity(t *testing.T) {
	t.Parallel()

	bodyA := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "from source A", "AAA", "",
		),
	})
	bodyB := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed, "from source B", "BBB", "",
		),
	})

	for name, sequences := range map[string][2]uint64{
		"lower sequence":                 {2, 1},
		"same sequence different digest": {1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sourceA := newRegistryServer(t, bodyA)
			sourceA.setSequence(sequences[0])
			sourceB := newRegistryServer(t, bodyB)
			sourceB.setSequence(sequences[1])
			store := newFakeTokenRegistryStore()

			_, err := newTestSync(t, store, sourceA.URL, nil).
				SyncOnce(t.Context())
			require.NoError(t, err)

			written, err := newTestSync(t, store, sourceB.URL, nil).
				SyncOnce(t.Context())

			require.NoError(t, err)
			require.Equal(t, 1, written)
			require.Equal(
				t,
				strconv.FormatUint(sequences[1], 10),
				store.state(tokenRegistryManifestSequence),
			)
			entries := store.snapshot()
			require.Contains(t, entries, syncSubjectDjed)
			require.NotContains(t, entries, syncSubjectNut)
		})
	}
}

// TestTokenRegistrySyncRollsBackWhenMappingsSkipped keeps authenticated state
// and served rows on the same complete snapshot when one mapping is unusable.
func TestTokenRegistrySyncRollsBackWhenMappingsSkipped(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed,
			"Djed USD",
			"DJED",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)
	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 2)
	prunesBefore := store.prunes
	sequenceBefore := store.state(tokenRegistryManifestSequence)
	digestBefore := store.state(tokenRegistrySnapshotDigestKey)
	snapshotBefore := store.snapshot()

	// DJED's mapping goes bad; NUT's is unchanged.
	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
		"mappings/" + syncSubjectDjed + ".json": `{"subject": `,
	}), `"etag2"`)

	_, err = sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "unusable mappings: 1")
	require.Equal(
		t,
		prunesBefore,
		store.prunes,
		"a snapshot with skipped mappings must not reconcile",
	)
	require.Contains(
		t,
		store.snapshot(),
		syncSubjectDjed,
		"a subject whose mapping failed to parse must keep its stored metadata",
	)
	require.Equal(t, snapshotBefore, store.snapshot())
	require.Equal(
		t,
		sequenceBefore,
		store.state(tokenRegistryManifestSequence),
	)
	require.Equal(
		t,
		digestBefore,
		store.state(tokenRegistrySnapshotDigestKey),
	)
}

// TestTokenRegistrySyncKeysETagByLogoMode covers flipping storeLogos on an
// otherwise unchanged registry. The stored validator would otherwise produce
// a 304, applySnapshot would never run, and the new logo setting would never
// take effect: enabling would never backfill logos, and disabling would leave
// them stored indefinitely.
func TestTokenRegistrySyncKeysETagByLogoMode(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "iVBORw0KGgoAAAA=",
		),
	})
	server := newRegistryServer(t, body)
	server.notModifiedOnTag = true
	store := newFakeTokenRegistryStore()

	withLogos := newTestSync(
		t,
		store,
		server.URL,
		func(c *TokenRegistryConfig) {
			c.StoreLogos = true
		},
	)
	_, err := withLogos.SyncOnce(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, store.snapshot()[syncSubjectNut].Logo)

	// Same source, same registry content, logos now off.
	withoutLogos := newTestSync(t, store, server.URL, nil)
	withoutLogos.now = func() time.Time {
		return time.Date(2026, 8, 20, 12, 5, 0, 0, time.UTC)
	}

	written, err := withoutLogos.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(
		t,
		1,
		written,
		"a logo-mode change must force a full fetch, not be short-circuited by a 304",
	)
	entries := store.snapshot()
	require.Contains(t, entries, syncSubjectNut)
	require.Empty(t, entries[syncSubjectNut].Logo)
}

// TestTokenRegistrySyncStampsAreStrictlyIncreasing keeps reconciliation
// correct when two snapshots land inside the same wall-clock second, which a
// sub-second configured interval makes reachable. Equal stamps would make the
// prune's `updated_at < cutoff` preserve subjects the newer snapshot dropped.
func TestTokenRegistrySyncStampsAreStrictlyIncreasing(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed,
			"Djed USD",
			"DJED",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)
	// A clock frozen inside one second: both snapshots would share a stamp.
	frozen := time.Date(2026, 8, 20, 12, 0, 0, 250000000, time.UTC)
	sync.now = func() time.Time { return frozen }

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 2)
	first := store.snapshot()[syncSubjectNut].UpdatedAt

	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	}), `"etag2"`)

	_, err = sync.SyncOnce(t.Context())

	require.NoError(t, err)
	second := store.snapshot()[syncSubjectNut].UpdatedAt
	require.True(
		t,
		second.After(first),
		"a later snapshot must carry a strictly greater stamp (%s vs %s)",
		second, first,
	)
	require.NotContains(
		t,
		store.snapshot(),
		syncSubjectDjed,
		"reconciliation must still retire a dropped subject within the same second",
	)
}

// TestTokenRegistrySyncSerializesConcurrentCalls covers two SyncOnce calls
// overlapping. Interleaved snapshots let an older one finish last and
// overwrite the newer one's properties, reintroduce subjects the newer
// registry dropped, and record its own stale ETag as current.
//
// SyncOnce is exported, and the previous change already conceded that it can
// run alongside the worker loop by guarding the stamp sequence; serializing
// the whole operation is what that concession actually requires.
func TestTokenRegistrySyncSerializesConcurrentCalls(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	// Park the first call inside its store write and hold it there.
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var once sync.Once
	store.upsertHook = func() {
		once.Do(func() {
			entered <- struct{}{}
			<-release
		})
	}
	var releaseOnce sync.Once
	releaseFirst := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseFirst()
	sync := newTestSync(t, store, server.URL, nil)

	firstDone := make(chan error, 1)
	go func() { _, err := sync.SyncOnce(t.Context()); firstDone <- err }()
	testutil.RequireReceive(
		t,
		entered,
		testutil.AsyncWait,
		"first sync did not reach the store write",
	)
	requestsDuringFirst := server.requestCount()

	// The second call, queued behind the first, is abandoned by cancelling
	// its context once it has reached the slot. A serialized call returns the
	// bare context error having issued no request; one that did not wait for
	// the slot proceeds into the fetch and fails with a wrapped request error.
	secondCtx := &gateProbeContext{
		Context: t.Context(),
		reached: make(chan struct{}),
	}
	cancelSecond := secondCtx.withCancel()
	secondDone := make(chan error, 1)
	go func() { _, err := sync.SyncOnce(secondCtx); secondDone <- err }()
	testutil.RequireReceive(
		t,
		secondCtx.reached,
		testutil.AsyncWait,
		"second sync did not reach the sync slot",
	)
	cancelSecond()
	require.Equal(
		t,
		context.Canceled,
		testutil.RequireReceive(
			t,
			secondDone,
			testutil.AsyncWait,
			"second sync did not abandon its wait for the slot",
		),
		"an overlapping SyncOnce must wait for the slot, not start its own sync",
	)
	require.Equal(
		t,
		requestsDuringFirst,
		server.requestCount(),
		"an overlapping SyncOnce must not issue its own fetch while the first runs",
	)

	// The slot is released once the first sync finishes, so a later call runs.
	releaseFirst()
	require.NoError(t, testutil.RequireReceive(
		t, firstDone, testutil.AsyncWait, "first sync did not finish",
	))
	// The deadline only turns a slot that was never released into a failure
	// rather than a hang.
	laterCtx, cancelLater := context.WithTimeout(
		t.Context(),
		testutil.AsyncWait,
	)
	defer cancelLater()
	_, err := sync.SyncOnce(laterCtx)
	require.NoError(t, err)
	require.Contains(t, store.snapshot(), syncSubjectNut)
}

// TestTokenRegistrySyncStopNotBlockedByExternalSync covers a regression the
// serialization in the previous round introduced. An external SyncOnce call
// with its own uncancelled context holds the sync slot; the worker then
// blocks waiting for it. If that wait is not cancellation-aware, Stop -- which
// deliberately waits for the worker to exit -- is held for as long as the
// external sync runs, up to the whole-download timeout.
func TestTokenRegistrySyncStopNotBlockedByExternalSync(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var once sync.Once
	store.upsertHook = func() {
		once.Do(func() {
			entered <- struct{}{}
			<-release
		})
	}
	var releaseOnce sync.Once
	releaseExternal := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseExternal()
	registrySync := newTestSync(
		t,
		store,
		server.URL,
		func(c *TokenRegistryConfig) {
			c.Interval = time.Hour
		},
	)

	// An external caller, with a context the node's shutdown cannot cancel.
	external := make(chan error, 1)
	go func() {
		_, err := registrySync.SyncOnce(context.Background())
		external <- err
	}()
	testutil.RequireReceive(
		t,
		entered,
		testutil.AsyncWait,
		"external sync did not reach the store write",
	)

	// The worker starts and queues behind the external call. Until it is
	// waiting for the slot, Stop could cancel it before it ever reaches the
	// wait this test is about.
	startLabeled(t, registrySync)
	requireLabeledGoroutineIn(
		t,
		"(*TokenRegistrySync).SyncOnce",
		"worker did not queue behind the external sync",
	)

	stopped := make(chan error, 1)
	go func() { stopped <- registrySync.Stop(context.Background()) }()

	require.NoError(t, testutil.RequireReceive(
		t,
		stopped,
		testutil.AsyncWait,
		"Stop blocked behind an external SyncOnce",
	))

	releaseExternal()
	require.NoError(t, testutil.RequireReceive(
		t, external, testutil.AsyncWait, "external sync did not finish",
	))
}

// TestNewTokenRegistrySyncClampsInterval keeps the configured interval at a
// sane floor. A sub-second interval would hammer a source that serves a
// roughly 240MB artifact, and it is also what makes same-second snapshots --
// and therefore stamps forced ahead of wall clock -- reachable at all.
func TestNewTokenRegistrySyncClampsInterval(t *testing.T) {
	t.Parallel()

	for name, configured := range map[string]time.Duration{
		"sub-second": 500 * time.Millisecond,
		"one second": time.Second,
		"negative":   -time.Hour,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sync, err := NewTokenRegistrySync(TokenRegistryConfig{
				Store:              newFakeTokenRegistryStore(),
				Network:            "mainnet",
				ManifestURL:        "https://registry.example.test/manifest",
				TrustedManifestKey: testTokenRegistryManifestKey(),
				Interval:           configured,
			})

			require.NoError(t, err)
			require.GreaterOrEqual(
				t,
				sync.interval,
				minTokenRegistryInterval,
				"interval must be clamped to the floor",
			)
		})
	}
}

func TestNewTokenRegistrySyncKeepsIntervalAboveFloor(t *testing.T) {
	t.Parallel()

	sync, err := NewTokenRegistrySync(TokenRegistryConfig{
		Store:              newFakeTokenRegistryStore(),
		Network:            "mainnet",
		ManifestURL:        "https://registry.example.test/manifest",
		TrustedManifestKey: testTokenRegistryManifestKey(),
		Interval:           90 * time.Minute,
	})

	require.NoError(t, err)
	require.Equal(t, 90*time.Minute, sync.interval)
}

// TestTokenRegistrySyncForcesFullApplyWhenSwitchingBack covers a source the
// node used before, moved away from, and later returned to. Per-source ETag
// keys are not enough: the old source's validator is still stored, but the
// table now holds the *other* source's snapshot, so a 304 would skip
// reconciliation and leave the intervening source's metadata in place.
func TestTokenRegistrySyncForcesFullApplyWhenSwitchingBack(t *testing.T) {
	t.Parallel()

	bodyA := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "from source A", "AAA", "",
		),
	})
	bodyB := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed, "from source B", "BBB", "",
		),
	})
	sourceA := newRegistryServer(t, bodyA)
	sourceA.notModifiedOnTag = true
	sourceB := newRegistryServer(t, bodyB)
	sourceB.sequence = 2
	sourceB.etag = `"b-etag"`
	store := newFakeTokenRegistryStore()
	clock := time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC)

	// 1. Sync source A.
	syncA := newTestSync(t, store, sourceA.URL, nil)
	syncA.now = func() time.Time { return clock }
	_, err := syncA.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Contains(t, store.snapshot(), syncSubjectNut)

	// 2. Operator repoints at source B; its snapshot replaces A's.
	syncB := newTestSync(t, store, sourceB.URL, nil)
	syncB.now = func() time.Time { return clock.Add(time.Minute) }
	_, err = syncB.SyncOnce(t.Context())
	require.NoError(t, err)
	entries := store.snapshot()
	require.Contains(t, entries, syncSubjectDjed)
	require.NotContains(t, entries, syncSubjectNut)

	// 3. Operator repoints back at source A, whose content never changed.
	sourceA.setSequence(3)
	syncBack := newTestSync(t, store, sourceA.URL, nil)
	syncBack.now = func() time.Time { return clock.Add(2 * time.Minute) }
	written, err := syncBack.SyncOnce(t.Context())

	require.NoError(t, err)
	require.Equal(
		t,
		1,
		written,
		"returning to a source must re-apply it in full, not accept a 304 for a snapshot the table no longer holds",
	)
	final := store.snapshot()
	require.Contains(t, final, syncSubjectNut)
	require.NotContains(
		t,
		final,
		syncSubjectDjed,
		"the intervening source's metadata must not survive",
	)
}

// TestTokenRegistrySyncForcesFullApplyWhenLogoModeReturns is the same hazard
// for the logo-storage mode: on, off, then on again against an unchanged
// registry must actually restore logos.
func TestTokenRegistrySyncForcesFullApplyWhenLogoModeReturns(t *testing.T) {
	t.Parallel()

	body := tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "iVBORw0KGgoAAAA=",
		),
	})
	server := newRegistryServer(t, body)
	server.notModifiedOnTag = true
	store := newFakeTokenRegistryStore()
	clock := time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC)

	withLogos := newTestSync(
		t,
		store,
		server.URL,
		func(c *TokenRegistryConfig) {
			c.StoreLogos = true
		},
	)
	withLogos.now = func() time.Time { return clock }
	_, err := withLogos.SyncOnce(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, store.snapshot()[syncSubjectNut].Logo)

	withoutLogos := newTestSync(t, store, server.URL, nil)
	withoutLogos.now = func() time.Time { return clock.Add(time.Minute) }
	_, err = withoutLogos.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Empty(t, store.snapshot()[syncSubjectNut].Logo)

	// Back on, same registry bytes.
	logosAgain := newTestSync(
		t,
		store,
		server.URL,
		func(c *TokenRegistryConfig) {
			c.StoreLogos = true
		},
	)
	logosAgain.now = func() time.Time { return clock.Add(2 * time.Minute) }

	_, err = logosAgain.SyncOnce(t.Context())

	require.NoError(t, err)
	require.NotEmpty(
		t,
		store.snapshot()[syncSubjectNut].Logo,
		"re-enabling logos must re-apply the snapshot rather than accept a 304",
	)
}

// TestTokenRegistrySyncStampSurvivesRestart covers a process or lifecycle
// restart landing in the same wall-clock second as the previous snapshot. The
// stamp sequence lives in memory, so a restart resets it; a fresh snapshot
// could then reuse the previous stamp and the prune's `updated_at < cutoff`
// would spare exactly the subjects the new snapshot dropped.
func TestTokenRegistrySyncStampSurvivesRestart(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed,
			"Djed USD",
			"DJED",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	// One frozen instant shared by both runs: the restart lands inside the
	// same second as the sync before it.
	frozen := time.Date(2026, 8, 20, 12, 0, 0, 400000000, time.UTC)

	before := newTestSync(t, store, server.URL, nil)
	before.now = func() time.Time { return frozen }
	_, err := before.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 2)

	// Restart: a brand-new instance over the same store, no in-memory state.
	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	}), `"etag2"`)
	afterRestart := newTestSync(t, store, server.URL, nil)
	afterRestart.now = func() time.Time { return frozen }

	_, err = afterRestart.SyncOnce(t.Context())

	require.NoError(t, err)
	require.NotContains(
		t,
		store.snapshot(),
		syncSubjectDjed,
		"a restart within the same second must still retire a dropped subject",
	)
	require.Contains(t, store.snapshot(), syncSubjectNut)
}

// indexOfOp returns the position of the first op equal to want, or -1.
func indexOfOp(ops []string, want string) int {
	for i, op := range ops {
		if op == want {
			return i
		}
	}
	return -1
}

// TestTokenRegistrySyncPersistsStampBeforeApplying pins the ordering that
// makes the state crash-safe without a transaction spanning it.
//
// The three state values are written with separate calls, so a crash can land
// between them. Writing the stamp *before* the rows it stamps keeps the
// invariant "persisted stamp >= the table's highest stamp" true at every
// instant: a crash mid-apply then leaves the stamp ahead of the table, which
// is the safe direction, because the next snapshot is guaranteed a strictly
// greater stamp and will prune what this one left behind.
func TestTokenRegistrySyncPersistsStampBeforeApplying(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)

	ops := store.opLog()
	stampAt := indexOfOp(ops, "set:"+tokenRegistryStampKey)
	upsertAt := indexOfOp(ops, "upsert")
	require.NotEqual(t, -1, stampAt, "stamp must be persisted: %v", ops)
	require.NotEqual(t, -1, upsertAt, "rows must be written: %v", ops)
	require.Less(
		t,
		stampAt,
		upsertAt,
		"the stamp must be persisted before the rows it stamps: %v",
		ops,
	)
}

// TestTokenRegistrySyncPersistsETagBeforeIdentity pins the other half of the
// ordering. The identity is the gate that authorizes replaying the tag, so it
// must be written last: a crash between the two then leaves the gate shut and
// the next run re-applies in full, rather than leaving the gate open over a
// tag that was never updated.
func TestTokenRegistrySyncPersistsETagBeforeIdentity(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "nutcoin", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)

	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)

	ops := store.opLog()
	etagAt := indexOfOp(ops, "set:"+TokenRegistrySyncStateKey)
	identityAt := indexOfOp(ops, "set:"+tokenRegistrySnapshotIDKey)
	require.NotEqual(t, -1, etagAt, "etag must be persisted: %v", ops)
	require.NotEqual(t, -1, identityAt, "identity must be persisted: %v", ops)
	require.Less(
		t,
		etagAt,
		identityAt,
		"the identity gate must be written after the tag it authorizes: %v",
		ops,
	)
}

// TestTokenRegistrySyncStateWriteFailureRollsBackApply proves validator state
// cannot diverge from the rows it describes. A failure writing the ETag rolls
// back the new rows, prune, stamp, and identity together.
func TestTokenRegistrySyncStateWriteFailureRollsBackApply(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
		"mappings/" + syncSubjectDjed + ".json": mappingJSON(
			syncSubjectDjed,
			"Djed USD",
			"DJED",
			"",
		),
	}))
	store := newFakeTokenRegistryStore()
	frozen := time.Date(2026, 8, 20, 12, 0, 0, 400000000, time.UTC)

	first := newTestSync(t, store, server.URL, nil)
	first.now = func() time.Time { return frozen }
	_, err := first.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Len(t, store.snapshot(), 2)
	stampBefore := store.state(tokenRegistryStampKey)
	etagBefore := store.state(TokenRegistrySyncStateKey)
	identityBefore := store.state(tokenRegistrySnapshotIDKey)

	// The tag write fails after rows and pruning have executed in the same
	// transaction.
	store.failSyncState(TokenRegistrySyncStateKey, errors.New("crash"))
	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut,
			"nutcoin",
			"NUT",
			"",
		),
	}), `"etag2"`)

	restarted := newTestSync(t, store, server.URL, nil)
	restarted.now = func() time.Time { return frozen }
	_, err = restarted.SyncOnce(t.Context())

	require.ErrorContains(t, err, "entity tag")
	require.Len(t, store.snapshot(), 2)
	require.Contains(t, store.snapshot(), syncSubjectDjed)
	require.Equal(t, stampBefore, store.state(tokenRegistryStampKey))
	require.Equal(t, etagBefore, store.state(TokenRegistrySyncStateKey))
	require.Equal(t, identityBefore, store.state(tokenRegistrySnapshotIDKey))
}

func TestTokenRegistrySyncCommitFailureDoesNotAdvanceSnapshot(t *testing.T) {
	t.Parallel()

	server := newRegistryServer(t, tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "old name", "NUT", "",
		),
	}))
	store := newFakeTokenRegistryStore()
	sync := newTestSync(t, store, server.URL, nil)
	_, err := sync.SyncOnce(t.Context())
	require.NoError(t, err)
	entriesBefore := store.snapshot()
	stampBefore := store.state(tokenRegistryStampKey)
	etagBefore := store.state(TokenRegistrySyncStateKey)
	identityBefore := store.state(tokenRegistrySnapshotIDKey)

	server.setBody(tarballOf(t, map[string]string{
		"mappings/" + syncSubjectNut + ".json": mappingJSON(
			syncSubjectNut, "new name", "NEW", "",
		),
	}), `"etag2"`)
	store.mu.Lock()
	store.commitErr = errors.New("simulated commit failure")
	store.mu.Unlock()

	_, err = sync.SyncOnce(t.Context())

	require.ErrorContains(t, err, "commit token registry snapshot")
	require.Equal(t, entriesBefore, store.snapshot())
	require.Equal(t, stampBefore, store.state(tokenRegistryStampKey))
	require.Equal(t, etagBefore, store.state(TokenRegistrySyncStateKey))
	require.Equal(t, identityBefore, store.state(tokenRegistrySnapshotIDKey))
}

func TestTokenRegistrySyncUpstreamArchiveWithoutManifest(t *testing.T) {
	t.Parallel()
	body := tarballOf(t, map[string]string{
		"registry/aaaa.json": `{"subject":"aaaa","name":{"value":"not an asset"}}`, "registry/" + syncSubjectNut + ".json": mappingJSON(syncSubjectNut, "nutcoin", "NUT", "")})
	var requests atomic.Int32
	var corrupt atomic.Bool
	var nonAssetsOnly atomic.Bool
	nonAssetArchive := tarballOf(t, map[string]string{"registry/aaaa.json": `{"subject":"aaaa","name":{"value":"not an asset"}}`})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/archive.tar.gz", r.URL.Path)
		requests.Add(1)
		if nonAssetsOnly.Load() {
			_, _ = w.Write(nonAssetArchive)
			return
		}
		if corrupt.Load() {
			_, _ = w.Write(body[:len(body)/2])
			return
		}
		if r.Header.Get("If-None-Match") == `"upstream"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"upstream"`)
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	store := newFakeTokenRegistryStore()
	syncer, err := NewTokenRegistrySync(TokenRegistryConfig{Store: store, SourceURL: server.URL + "/archive.tar.gz", HTTPClient: server.Client(), AllowPrivateAddresses: true})
	require.NoError(t, err)
	written, err := syncer.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, written)
	require.Equal(t, "nutcoin", store.snapshot()[syncSubjectNut].Name)
	// A fresh worker must reuse the persisted archive validator.
	syncer, err = NewTokenRegistrySync(TokenRegistryConfig{Store: store, SourceURL: server.URL + "/archive.tar.gz", HTTPClient: server.Client(), AllowPrivateAddresses: true})
	require.NoError(t, err)
	written, err = syncer.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Zero(t, written)
	require.EqualValues(t, 2, requests.Load())
	require.Len(t, store.snapshot(), 1)
	corrupt.Store(true)
	written, err = syncer.SyncOnce(t.Context())
	require.Error(t, err)
	require.Zero(t, written)
	require.Equal(t, "nutcoin", store.snapshot()[syncSubjectNut].Name)
	require.Equal(t, `"upstream"`, store.state(TokenRegistrySyncStateKey))
	nonAssetsOnly.Store(true)
	written, err = syncer.SyncOnce(t.Context())
	require.NoError(t, err)
	require.Zero(t, written)
	require.Equal(t, "nutcoin", store.snapshot()[syncSubjectNut].Name)
	require.Equal(t, `"upstream"`, store.state(TokenRegistrySyncStateKey))
}
