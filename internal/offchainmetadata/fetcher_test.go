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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type fakeStore struct{}

func (fakeStore) EnsureOffchainMetadataPointers(
	context.Context,
	time.Time,
	types.Txn,
) (int, error) {
	return 0, nil
}

func (fakeStore) GetOffchainMetadataFetchBatch(
	context.Context,
	int,
	time.Time,
	types.Txn,
) ([]models.OffchainMetadata, error) {
	return nil, nil
}

func (fakeStore) SetOffchainMetadataFetchResult(
	context.Context,
	*models.OffchainMetadata,
	types.Txn,
) error {
	return nil
}

type batchStore struct {
	fakeStore
	batch   []models.OffchainMetadata
	results []models.OffchainMetadata
}

func (s *batchStore) GetOffchainMetadataFetchBatch(
	context.Context,
	int,
	time.Time,
	types.Txn,
) ([]models.OffchainMetadata, error) {
	return append([]models.OffchainMetadata(nil), s.batch...), nil
}

func (s *batchStore) SetOffchainMetadataFetchResult(
	_ context.Context,
	doc *models.OffchainMetadata,
	_ types.Txn,
) error {
	s.results = append(s.results, *doc)
	return nil
}

type cancelCheckStore struct {
	called bool
}

func (s *cancelCheckStore) EnsureOffchainMetadataPointers(
	context.Context,
	time.Time,
	types.Txn,
) (int, error) {
	s.called = true
	return 0, nil
}

func (s *cancelCheckStore) GetOffchainMetadataFetchBatch(
	context.Context,
	int,
	time.Time,
	types.Txn,
) ([]models.OffchainMetadata, error) {
	s.called = true
	return nil, nil
}

func (s *cancelCheckStore) SetOffchainMetadataFetchResult(
	context.Context,
	*models.OffchainMetadata,
	types.Txn,
) error {
	s.called = true
	return nil
}

func TestFetchOneStoresVerifiedContent(t *testing.T) {
	t.Parallel()

	body := []byte(`{"name":"Test Pool"}`)
	hash := blake2b.Sum256(body)
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		},
	))
	t.Cleanup(server.Close)

	fetcher, err := New(Config{
		Store:                 fakeStore{},
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)
	now := time.Unix(100, 0).UTC()
	fetcher.now = func() time.Time { return now }

	doc := models.OffchainMetadata{
		URL:  server.URL,
		Hash: hash[:],
	}
	fetcher.fetchOne(context.Background(), &doc)

	require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
	require.Equal(t, body, doc.Content)
	require.Equal(t, hash[:], doc.BodyHash)
	require.Equal(t, "application/json", doc.ContentType)
	require.Equal(t, uint(1), doc.FetchAttempts)
	require.Equal(t, uint(http.StatusOK), doc.LastHTTPStatus)
	require.NotNil(t, doc.FetchedAt)
	require.True(t, doc.FetchedAt.Equal(now))
	require.Nil(t, doc.NextFetchAfter)
	require.Empty(t, doc.LastError)
}

func TestFetchOneStoresVerifiedIPFSContent(t *testing.T) {
	t.Parallel()

	body := []byte(`{"abstract":"Proposal metadata"}`)
	hash := blake2b.Sum256(body)
	requestedPath := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			requestedPath <- r.URL.Path
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		},
	))
	t.Cleanup(server.Close)

	fetcher, err := New(Config{
		Store:                 fakeStore{},
		HTTPClient:            server.Client(),
		IPFSGatewayURL:        server.URL + "/ipfs/",
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)
	now := time.Unix(150, 0).UTC()
	fetcher.now = func() time.Time { return now }

	doc := models.OffchainMetadata{
		URL:  "ipfs://bafkqaaa/proposal.json",
		Hash: hash[:],
	}
	fetcher.fetchOne(context.Background(), &doc)

	select {
	case path := <-requestedPath:
		require.Equal(t, "/ipfs/bafkqaaa/proposal.json", path)
	default:
		require.Fail(t, "expected IPFS gateway request")
	}
	require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
	require.Equal(t, body, doc.Content)
	require.Equal(t, hash[:], doc.BodyHash)
	require.Equal(t, "application/json", doc.ContentType)
	require.Equal(t, uint(1), doc.FetchAttempts)
	require.Equal(t, uint(http.StatusOK), doc.LastHTTPStatus)
	require.NotNil(t, doc.FetchedAt)
	require.True(t, doc.FetchedAt.Equal(now))
	require.Nil(t, doc.NextFetchAfter)
	require.Empty(t, doc.LastError)
}

func TestResolveFetchURLAcceptsBase64URLCID(t *testing.T) {
	t.Parallel()

	cidStr := "uAVUSIGZoeq34Yr13bI_Bi46fjiAIlxSFbuIzs5AqWR0NXykl"

	resolved, err := resolveFetchURL(
		"ipfs://"+cidStr+"/metadata.json",
		"https://gateway.example/ipfs/",
		true,
	)

	require.NoError(t, err)
	require.Contains(t, cidStr, "_")
	require.Contains(t, resolved, cidStr+"/metadata.json")
}

func TestFetchOneSanitizesContentType(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name         string
		responseType string
		expected     string
	}{
		{
			name:         "html is not stored verbatim",
			responseType: "text/html; charset=utf-8",
			expected:     "application/octet-stream",
		},
		{
			name:         "json parameters are dropped",
			responseType: "application/json; charset=utf-8",
			expected:     "application/json",
		},
		{
			name:         "json-ld is allowed",
			responseType: "application/ld+json",
			expected:     "application/ld+json",
		},
		{
			name:         "plain text is allowed",
			responseType: "text/plain; charset=utf-8",
			expected:     "text/plain",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := []byte(`{"name":"Test Pool"}`)
			hash := blake2b.Sum256(body)
			server := httptest.NewServer(http.HandlerFunc(
				func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", tc.responseType)
					_, _ = w.Write(body)
				},
			))
			t.Cleanup(server.Close)

			fetcher, err := New(Config{
				Store:                 fakeStore{},
				HTTPClient:            server.Client(),
				AllowPrivateAddresses: true,
			})
			require.NoError(t, err)

			doc := models.OffchainMetadata{
				URL:  server.URL,
				Hash: hash[:],
			}
			fetcher.fetchOne(context.Background(), &doc)

			require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
			require.Equal(t, tc.expected, doc.ContentType)
		})
	}
	// db-sync matches accepted types case-sensitively, so an upper-case
	// header fails the fetch; the stored type is still lowercased.
	require.Equal(t, "application/json", sanitizeContentType("APPLICATION/JSON"))
}

func TestFetchOneRejectsHashMismatch(t *testing.T) {
	t.Parallel()

	body := []byte(`{"name":"bad"}`)
	wrongHash := blake2b.Sum256([]byte("expected"))
	actualHash := blake2b.Sum256(body)
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(body)
		},
	))
	t.Cleanup(server.Close)

	fetcher, err := New(Config{
		Store:                 fakeStore{},
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)
	now := time.Unix(200, 0).UTC()
	fetcher.now = func() time.Time { return now }

	doc := models.OffchainMetadata{
		URL:  server.URL,
		Hash: wrongHash[:],
	}
	fetcher.fetchOne(context.Background(), &doc)

	require.Equal(t, models.OffchainMetadataStatusFailed, doc.Status)
	require.Contains(t, doc.LastError, "metadata hash mismatch")
	require.Empty(t, doc.Content)
	require.Equal(t, actualHash[:], doc.BodyHash)
	require.NotNil(t, doc.NextFetchAfter)
	require.True(t, doc.NextFetchAfter.After(now))
}

func TestFetchOneRejectsPrivateURLByDefault(t *testing.T) {
	t.Parallel()

	body := []byte(`{"name":"local"}`)
	hash := blake2b.Sum256(body)
	fetcher, err := New(Config{
		Store: fakeStore{},
	})
	require.NoError(t, err)
	now := time.Unix(300, 0).UTC()
	fetcher.now = func() time.Time { return now }

	doc := models.OffchainMetadata{
		URL:  "http://127.0.0.1/metadata.json",
		Hash: hash[:],
	}
	fetcher.fetchOne(context.Background(), &doc)

	require.Equal(t, models.OffchainMetadataStatusFailed, doc.Status)
	require.Contains(t, doc.LastError, "not allowed")
	require.Empty(t, doc.Content)
}

func TestNewSecuresCustomHTTPClientRedirects(t *testing.T) {
	t.Parallel()

	fetcher, err := New(Config{
		Store: fakeStore{},
		HTTPClient: &http.Client{
			Transport: http.DefaultTransport,
		},
	})
	require.NoError(t, err)

	req, err := http.NewRequest(
		http.MethodGet,
		"http://127.0.0.1/metadata.json",
		nil,
	)
	require.NoError(t, err)
	viaReq, err := http.NewRequest(
		http.MethodGet,
		"http://metadata.example/pool.json",
		nil,
	)
	require.NoError(t, err)

	err = fetcher.client.CheckRedirect(req, []*http.Request{viaReq})
	require.ErrorContains(t, err, "not allowed")
}

func TestNewSecuresCustomHTTPClientTransportDialers(t *testing.T) {
	t.Parallel()

	customDialCalled := false
	customDial := func(context.Context, string, string) (net.Conn, error) {
		customDialCalled = true
		return nil, errors.New("custom dial should not be used")
	}
	customDialNoContext := func(string, string) (net.Conn, error) {
		customDialCalled = true
		return nil, errors.New("custom dial should not be used")
	}
	fetcher, err := New(Config{
		Store: fakeStore{},
		HTTPClient: &http.Client{
			Transport: &http.Transport{
				Proxy:          http.ProxyFromEnvironment,
				Dial:           customDialNoContext,
				DialContext:    customDial,
				DialTLS:        customDialNoContext,
				DialTLSContext: customDial,
			},
		},
	})
	require.NoError(t, err)

	transport, ok := fetcher.client.Transport.(*http.Transport)
	require.True(t, ok)
	require.Nil(t, transport.Proxy)
	require.Nil(t, transport.Dial)
	require.Nil(t, transport.DialTLS)
	require.Nil(t, transport.DialTLSContext)
	_, err = transport.DialContext(
		context.Background(),
		"tcp",
		"127.0.0.1:80",
	)
	require.ErrorContains(t, err, "not allowed")
	require.False(t, customDialCalled)
}

func TestNewRejectsCustomRoundTripperWhenPrivateAddressesBlocked(t *testing.T) {
	t.Parallel()

	_, err := New(Config{
		Store: fakeStore{},
		HTTPClient: &http.Client{
			Transport: roundTripFunc(
				func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(bytes.NewReader(nil)),
					}, nil
				},
			),
		},
	})

	require.ErrorContains(t, err, "cannot enforce private-address restrictions")
}

func TestRunOnceSkipsFetchResultWhenCanceled(t *testing.T) {
	t.Parallel()

	requestStarted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(
		func(_ http.ResponseWriter, r *http.Request) {
			close(requestStarted)
			<-r.Context().Done()
		},
	))
	t.Cleanup(server.Close)

	hash := blake2b.Sum256([]byte("metadata"))
	store := &batchStore{
		batch: []models.OffchainMetadata{
			{
				ID:   1,
				URL:  server.URL,
				Hash: hash[:],
			},
		},
	}
	fetcher, err := New(Config{
		Store:                 store,
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		fetcher.runOnce(ctx)
	}()

	testutil.RequireReceive(
		t,
		requestStarted,
		testutil.AsyncWait,
		"off-chain metadata request should start",
	)
	cancel()
	testutil.RequireReceive(
		t,
		done,
		testutil.AsyncWait,
		"runOnce should return after parent context cancellation",
	)
	require.Empty(t, store.results)
}

type pagedStore struct {
	fakeStore
	pages   [][]models.OffchainMetadata
	results []models.OffchainMetadata
}

func (s *pagedStore) GetOffchainMetadataFetchBatch(
	context.Context,
	int,
	time.Time,
	types.Txn,
) ([]models.OffchainMetadata, error) {
	if len(s.pages) == 0 {
		return nil, nil
	}
	page := s.pages[0]
	s.pages = s.pages[1:]
	return page, nil
}

func (s *pagedStore) SetOffchainMetadataFetchResult(
	_ context.Context,
	doc *models.OffchainMetadata,
	_ types.Txn,
) error {
	s.results = append(s.results, *doc)
	return nil
}

func TestRunOnceFetchesEveryDueBatch(t *testing.T) {
	t.Parallel()

	body := []byte(`{"name":"doc"}`)
	hash := blake2b.Sum256(body)
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		},
	))
	t.Cleanup(server.Close)

	store := &pagedStore{}
	for page := range 3 {
		store.pages = append(store.pages, []models.OffchainMetadata{
			{ID: uint(page*2 + 1), URL: server.URL, Hash: hash[:]},
			{ID: uint(page*2 + 2), URL: server.URL, Hash: hash[:]},
		})
	}
	fetcher, err := New(Config{
		Store:                 store,
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
		BatchSize:             2,
	})
	require.NoError(t, err)

	fetcher.runOnce(t.Context())

	require.Len(t, store.results, 6)
	for _, doc := range store.results {
		require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
	}
}

// TestRunOnceDrainsRealStoreOnce runs a pass against the SQLite store with
// more due rows than one batch, half of them failing: the pass must end, fetch
// every due row, and fetch none twice, because each row it processes is
// either finished or leased or rescheduled past the pass's due cutoff.
func TestRunOnceDrainsRealStoreOnce(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	template, err := dbtest.MetadataTemplateBytes()
	require.NoError(t, err)
	require.NoError(t, dbtest.SeedMetadataTemplateBytes(dataDir, template))
	store, err := sqlite.NewSQLStore(
		sqlite.Config{DataDir: dataDir},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	body := []byte(`{"name":"doc"}`)
	hash := blake2b.Sum256(body)
	var mu sync.Mutex
	hits := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			hits[r.URL.Path]++
			if hits[r.URL.Path] > 1 {
				// A refetch means the pass will not end on its own.
				cancel()
			}
			mu.Unlock()
			if strings.HasPrefix(r.URL.Path, "/fail-") {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		},
	))
	t.Cleanup(server.Close)

	const rows = 7
	urls := make([]string, 0, rows)
	for i := range rows {
		kind := "ok"
		if i%2 == 1 {
			kind = "fail"
		}
		url := fmt.Sprintf("%s/%s-%d", server.URL, kind, i)
		urls = append(urls, url)
		credential := bytes.Repeat([]byte{byte(i + 1)}, 28)
		require.NoError(
			t,
			store.SetDrep(0, credential, 10, url, hash[:], true, nil),
		)
	}

	fetcher, err := New(Config{
		Store:                 store,
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
		BatchSize:             2,
	})
	require.NoError(t, err)
	passStart := time.Now()
	fetcher.runOnce(ctx)
	require.NoError(t, ctx.Err(), "pass refetched a row or did not end")

	mu.Lock()
	require.Len(t, hits, rows)
	for p, n := range hits {
		require.Equal(t, 1, n, p)
	}
	mu.Unlock()
	for _, url := range urls {
		doc, err := store.GetOffchainMetadata(
			models.OffchainMetadataSourceDrep,
			url,
			hash[:],
			nil,
		)
		require.NoError(t, err)
		require.NotNil(t, doc, url)
		if strings.Contains(url, "/fail-") {
			require.Equal(t, models.OffchainMetadataStatusFailed, doc.Status)
			require.NotNil(t, doc.NextFetchAfter)
			require.True(t, doc.NextFetchAfter.After(passStart), url)
			continue
		}
		require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
	}
}

// TestFetchOneRejectsHTMLBeforeHash covers an anchor URL that redirects to
// an HTML page: like db-sync, the fetch fails on the content type, not on
// the hash the page cannot match.
func TestFetchOneRejectsHTMLBeforeHash(t *testing.T) {
	t.Parallel()

	expected := blake2b.Sum256([]byte("expected"))
	mux := http.NewServeMux()
	mux.HandleFunc("/short", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/landing", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/landing", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte("<html><body>landing</body></html>"))
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	fetcher, err := New(Config{
		Store:                 fakeStore{},
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)

	doc := models.OffchainMetadata{
		URL:  server.URL + "/short",
		Hash: expected[:],
	}
	require.NoError(t, fetcher.fetchOne(t.Context(), &doc))

	require.Equal(t, models.OffchainMetadataStatusFailed, doc.Status)
	require.Equal(
		t,
		models.OffchainFetchErrBadContentTypePrefix+"text/html; charset=utf-8",
		doc.LastError,
	)
	require.Equal(t, uint(http.StatusOK), doc.LastHTTPStatus)
	require.Empty(t, doc.Content)
}

// A document whose hash matches its anchor is kept whatever Content-Type or
// 2xx status the server answers with: the hash authenticates it.
func TestFetchOneKeepsHashMatchedDocumentOfAnyTypeAndStatus(t *testing.T) {
	t.Parallel()

	body := []byte(`{"body":{"givenName":"x"}}`)
	expected := blake2b.Sum256(body)
	for _, test := range []struct {
		name        string
		contentType string
		status      int
	}{
		{"xml content type", "application/xml", http.StatusOK},
		{"upper-case content type", "APPLICATION/JSON", http.StatusOK},
		{"non-200 success", "application/json", http.StatusNonAuthoritativeInfo},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(
				func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", test.contentType)
					w.WriteHeader(test.status)
					_, _ = w.Write(body)
				},
			))
			t.Cleanup(server.Close)
			fetcher, err := New(Config{
				Store:                 fakeStore{},
				HTTPClient:            server.Client(),
				AllowPrivateAddresses: true,
			})
			require.NoError(t, err)

			doc := models.OffchainMetadata{
				URL:        server.URL + "/doc.json",
				Hash:       expected[:],
				SourceType: models.OffchainMetadataSourceDrep,
			}
			require.NoError(t, fetcher.fetchOne(t.Context(), &doc))

			require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
			require.Equal(t, body, doc.Content)
			require.Empty(t, doc.LastError)
		})
	}
}

// A document that fails its hash and arrives with a non-200 success status
// reports that status, as db-sync does, rather than a hash mismatch.
func TestFetchOneReportsNon200BeforeHashMismatch(t *testing.T) {
	t.Parallel()

	expected := blake2b.Sum256([]byte("expected"))
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNonAuthoritativeInfo)
			_, _ = w.Write([]byte(`{}`))
		},
	))
	t.Cleanup(server.Close)
	fetcher, err := New(Config{
		Store:                 fakeStore{},
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)

	doc := models.OffchainMetadata{URL: server.URL, Hash: expected[:]}
	require.NoError(t, fetcher.fetchOne(t.Context(), &doc))

	require.Equal(t, models.OffchainMetadataStatusFailed, doc.Status)
	require.Equal(t, "unexpected HTTP status 203", doc.LastError)
}

func TestRunOnceSkipsStoreWhenCanceled(t *testing.T) {
	t.Parallel()

	store := &cancelCheckStore{}
	fetcher, err := New(Config{
		Store: store,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	fetcher.runOnce(ctx)

	require.False(t, store.called)
}

func TestReadLimitedRejectsOversizeBody(t *testing.T) {
	t.Parallel()

	_, err := readLimited(bytes.NewReader([]byte("abcd")), 3)
	require.ErrorContains(t, err, "exceeds 3 bytes")
}

func TestResolveIPFSURLUsesGatewayIPFSPath(t *testing.T) {
	t.Parallel()

	fetchURL, err := resolveFetchURL(
		"ipfs://bafkqaaa/some file.json",
		"https://gateway.example",
		false,
	)

	require.NoError(t, err)
	require.Equal(
		t,
		"https://gateway.example/ipfs/bafkqaaa/some%20file.json",
		fetchURL,
	)
}

func TestResolveIPFSURLRejectsPathTraversal(t *testing.T) {
	t.Parallel()

	_, err := resolveFetchURL(
		"ipfs://bafkqaaa/../secret.json",
		"https://gateway.example/ipfs/",
		false,
	)

	require.ErrorContains(t, err, "invalid IPFS path segment")
}

// TestResolveIPFSURLMalformedGatewayErrorOmitsGateway covers a gateway URL
// that does not parse. url.Parse quotes its whole input, and a '/' in a
// password ends the authority early, so the error must not quote it.
func TestResolveIPFSURLMalformedGatewayErrorOmitsGateway(t *testing.T) {
	t.Parallel()

	const (
		username = "SENTINEL-GATEWAY-USER"
		secret   = "SENTINEL-GATEWAY-SECRET"
	)
	_, err := resolveFetchURL(
		"ipfs://bafkqaaa",
		"https://"+username+":"+secret+"/x@gateway.example/ipfs/",
		false,
	)

	require.Error(t, err)
	require.NotContains(t, err.Error(), username)
	require.NotContains(t, err.Error(), secret)
	// The cause stays reachable for callers that classify it.
	var parseErr *url.Error
	require.ErrorAs(t, err, &parseErr)
}

func TestResolveFetchURLRejectsBroadcastIPv4(t *testing.T) {
	t.Parallel()

	_, err := resolveFetchURL(
		"http://255.255.255.255/metadata.json",
		"https://gateway.example/ipfs/",
		false,
	)

	require.ErrorContains(t, err, "not allowed")
}

// newFetchTestServerDoc starts a test server that serves body for every
// request and returns a Fetcher wired to that server plus an OffchainMetadata
// document for sourceType whose Hash is body's blake2b digest, so the fetch
// passes hash verification and only per-source handling is under test. The
// server is closed on test cleanup.
func newFetchTestServerDoc(
	t *testing.T,
	sourceType string,
	body []byte,
) (*Fetcher, models.OffchainMetadata) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(body)
		},
	))
	t.Cleanup(server.Close)

	fetcher, err := New(Config{
		Store:                 fakeStore{},
		HTTPClient:            server.Client(),
		AllowPrivateAddresses: true,
	})
	require.NoError(t, err)

	hash := blake2b.Sum256(body)
	return fetcher, models.OffchainMetadata{
		SourceType: sourceType,
		URL:        server.URL,
		Hash:       hash[:],
	}
}

// TestFetchOneEnforcesPerSourcePoolMetadataSizeLimit verifies that a pool
// document is capped at 512 bytes at fetch time even though the fetcher's
// generic max bytes (here left at the default 1 MiB) is far larger: pool
// sources get the stake-pool-specific limit, not the generic one.
func TestFetchOneEnforcesPerSourcePoolMetadataSizeLimit(t *testing.T) {
	t.Parallel()

	padding := strings.Repeat("a", 500)
	body := []byte(
		`{"name":"` + padding + `","description":"d","ticker":"TEST",` +
			`"homepage":"https://example.com"}`,
	)
	require.Greater(t, len(body), poolMetadataMaxBytes)
	fetcher, doc := newFetchTestServerDoc(
		t,
		models.OffchainMetadataSourcePool,
		body,
	)
	fetcher.fetchOne(context.Background(), &doc)

	require.Equal(t, models.OffchainMetadataStatusFailed, doc.Status)
	require.Contains(
		t, doc.LastError, models.OffchainFetchErrBodyTooLargePrefix,
	)
	require.Empty(t, doc.Content)
}

// TestFetchOneDoesNotReducePoolLimitForOtherSources verifies the per-source
// limit does not leak into non-pool sources: a 600-byte body (over the pool
// limit but well under the generic limit) fetches successfully for a DRep
// source, since only pool sources are capped at 512 bytes.
func TestFetchOneDoesNotReducePoolLimitForOtherSources(t *testing.T) {
	t.Parallel()

	body := []byte(
		`{"abstract":"` + strings.Repeat("a", 600) + `"}`,
	)
	require.Greater(t, len(body), poolMetadataMaxBytes)
	fetcher, doc := newFetchTestServerDoc(
		t,
		models.OffchainMetadataSourceDrep,
		body,
	)
	fetcher.fetchOne(context.Background(), &doc)

	require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
	require.Equal(t, body, doc.Content)
	require.Empty(t, doc.LastError)
}

// TestFetchOneRejectsInvalidPoolMetadataContent verifies that a hash-valid
// pool document failing stake-pool schema validation (here, a bare "{}",
// missing every required field) is marked failed with the decode-error
// classification rather than stored as a successful fetch.
func TestFetchOneRejectsInvalidPoolMetadataContent(t *testing.T) {
	t.Parallel()

	body := []byte(`{}`)
	fetcher, doc := newFetchTestServerDoc(
		t,
		models.OffchainMetadataSourcePool,
		body,
	)
	fetcher.fetchOne(context.Background(), &doc)

	require.Equal(t, models.OffchainMetadataStatusFailed, doc.Status)
	require.Contains(
		t, doc.LastError, models.OffchainFetchErrDecodeErrorPrefix,
	)
	require.Empty(t, doc.Content)
}

// TestFetchOneAcceptsValidPoolMetadataContent verifies that a hash-valid,
// schema-valid pool document is stored as a successful fetch, unaffected by
// the new per-source validation.
func TestFetchOneAcceptsValidPoolMetadataContent(t *testing.T) {
	t.Parallel()

	body := []byte(
		`{"name":"Test Pool","description":"A pool used for testing.",` +
			`"ticker":"TEST","homepage":"https://example.com"}`,
	)
	fetcher, doc := newFetchTestServerDoc(
		t,
		models.OffchainMetadataSourcePool,
		body,
	)
	fetcher.fetchOne(context.Background(), &doc)

	require.Equal(t, models.OffchainMetadataStatusFetched, doc.Status)
	require.Equal(t, body, doc.Content)
	require.Empty(t, doc.LastError)
}
