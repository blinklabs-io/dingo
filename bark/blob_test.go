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

package bark

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	archive "github.com/blinklabs-io/bark/proto/v1alpha1/archive"
	archiveconnect "github.com/blinklabs-io/bark/proto/v1alpha1/archive/archivev1alpha1connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/netguard"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gconway "github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeArchive serves FetchBlock responses pointing at downloadURL, where
// downloadURL replies with the configured CBOR bytes per (slot, hash).
//
// substituteBody models a misbehaving or hostile archive: when set, the
// download endpoint serves those bytes for every request regardless of which
// block was actually asked for.
type fakeArchive struct {
	t              *testing.T
	downloadURL    string
	blocks         map[string][]byte // hex(hash) -> CBOR bytes
	prevHash       []byte
	height         uint64
	blockType      archive.BlockType
	redirectURL    string
	oversize       bool
	substituteBody []byte

	// serveNotFound models the archive answering a well-formed request for
	// a block it does not hold: an empty blocks list with the reference
	// echoed under not_found, rather than a transport error.
	serveNotFound bool

	// notFoundRef, when set alongside serveNotFound, is echoed under
	// not_found in place of the reference that was asked about. It models
	// a confused or hostile archive answering about a different block.
	notFoundRef *archive.BlockRef

	fetchCalls int

	fetchUserAgent    string
	downloadUserAgent string
}

func (a *fakeArchive) FetchBlock(
	_ context.Context,
	req *connect.Request[archive.FetchBlockRequest],
) (*connect.Response[archive.FetchBlockResponse], error) {
	a.fetchCalls++
	a.fetchUserAgent = req.Header().Get("User-Agent")
	resp := &archive.FetchBlockResponse{}
	for _, b := range req.Msg.GetBlocks() {
		hashHex := b.GetHash()
		if a.serveNotFound {
			missing := a.notFoundRef
			if missing == nil {
				missing = &archive.BlockRef{Hash: b.Hash, Slot: b.Slot}
			}
			resp.NotFound = append(resp.NotFound, missing)
			continue
		}
		if _, ok := a.blocks[hashHex]; !ok {
			a.t.Fatalf("fakeArchive: unexpected block requested: %s", hashHex)
		}
		resp.Blocks = append(resp.Blocks, &archive.SignedUrl{
			Block: &archive.BlockRef{
				Hash:   b.Hash,
				Slot:   b.Slot,
				Height: new(a.height),
			},
			Url: a.downloadURL + "?hash=" + hashHex,
			Meta: &archive.BlockMeta{
				Type:     a.blockType.Enum(),
				PrevHash: new(hex.EncodeToString(a.prevHash)),
			},
		})
	}
	return connect.NewResponse(resp), nil
}

// startFakeArchive boots an httptest server that serves both the bark
// archive connect handler and a /download endpoint returning raw CBOR
// keyed by ?hash=<hex>. Returns the base URL (for the connect client)
// and a pointer to the handler so tests can inspect call counts.
func startFakeArchive(
	t *testing.T,
	blocks map[string][]byte,
) (string, *fakeArchive, *http.Client) {
	return startFakeArchiveWithOptions(t, blocks)
}

func startFakeArchiveWithOptions(
	t *testing.T,
	blocks map[string][]byte,
	opts ...connect.HandlerOption,
) (string, *fakeArchive, *http.Client) {
	t.Helper()
	mux := http.NewServeMux()
	a := &fakeArchive{
		t:         t,
		blocks:    blocks,
		prevHash:  bytes.Repeat([]byte{0x11}, 32),
		height:    42,
		blockType: archive.BlockType_BLOCK_TYPE_CONWAY,
	}
	mux.HandleFunc(
		"/download",
		func(w http.ResponseWriter, r *http.Request) {
			a.downloadUserAgent = r.Header.Get("User-Agent")
			if a.redirectURL != "" {
				http.Redirect(w, r, a.redirectURL, http.StatusFound)
				return
			}
			if a.oversize {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(
					bytes.Repeat([]byte{0xFF}, defaultMaxArchiveBlockSize+1),
				)
				return
			}
			if a.substituteBody != nil {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(a.substituteBody)
				return
			}
			hashHex := r.URL.Query().Get("hash")
			cbor, ok := a.blocks[hashHex]
			if !ok {
				http.Error(w, "unknown hash", http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(cbor)
		},
	)

	archivePath, archiveHandler := archiveconnect.NewArchiveServiceHandler(a, opts...)
	mux.Handle(archivePath, archiveHandler)

	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	a.downloadURL = srv.URL + "/download"
	return srv.URL, a, srv.Client()
}

// newTestDB builds an in-memory dingo database for use as the upstream
// blob source. The default plugins (badger blob, sqlite metadata) are
// adequate for these iterator tests, and going through database.New
// avoids reaching into a specific blob plugin.
func newTestDB(t *testing.T) *database.Database {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err, "failed to create test database")
	return db
}

// newBarkBlobStoreForTest builds a BlobStoreBark wrapping db's blob store
// and pointed at baseURL. Direct struct construction lets the tests inject
// a fake archive client while focusing on the iterator path.
func newBarkBlobStoreForTest(
	t *testing.T,
	db *database.Database,
	baseURL string,
	httpClient *http.Client,
) *BlobStoreBark {
	t.Helper()
	base, err := url.Parse(baseURL)
	require.NoError(t, err)
	localHost := base.Hostname()
	store, err := NewBarkBlobStore(BlobStoreBarkConfig{
		BaseUrl:                            baseURL,
		HTTPClient:                         httpClient,
		BlockDownloadAllowPrivateAddresses: true,
		lookupIPAddr: func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
		dialContext: func(
			ctx context.Context,
			network string,
			address string,
		) (net.Conn, error) {
			_, port, splitErr := net.SplitHostPort(address)
			if splitErr != nil {
				return nil, splitErr
			}
			return (&net.Dialer{}).DialContext(
				ctx,
				network,
				net.JoinHostPort(localHost, port),
			)
		},
	}, db.Blob())
	require.NoError(t, err)
	return store
}

// TestValidateArchiveURL covers the URL security rules enforced before any
// download is attempted: HTTPS-only, no credentials, and allowed host only.
func TestValidateArchiveURL(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com:9091",
		[]string{"https://s3.example.com/block"},
	)
	require.NoError(t, err)
	cases := []struct {
		name    string
		url     string
		wantErr string
	}{
		{
			name: "valid expected host",
			url:  "https://archive.example.com:9091/block?sig=abc",
		},
		{name: "valid HTTPS", url: "https://s3.example.com/block?sig=abc"},
		{
			name: "explicit default HTTPS port",
			url:  "https://s3.example.com:443/block?sig=abc",
		},
		{
			name: "numeric equivalent default HTTPS port",
			url:  "https://s3.example.com:0443/block?sig=abc",
		},
		{
			name:    "wrong port on expected host",
			url:     "https://archive.example.com/block?sig=abc",
			wantErr: "not allowed",
		},
		{
			name:    "wrong port on allowed host",
			url:     "https://s3.example.com:444/block?sig=abc",
			wantErr: "not allowed",
		},
		{
			name:    "non-HTTPS external",
			url:     "http://s3.example.com/block",
			wantErr: "HTTPS",
		},
		{
			name:    "FTP scheme",
			url:     "ftp://s3.example.com/block",
			wantErr: "HTTPS",
		},
		{
			name:    "embedded credentials",
			url:     "https://user:pass@s3.example.com/block",
			wantErr: "credential",
		},
		{name: "missing host", url: "https:///block", wantErr: "host"},
		{
			name:    "disallowed host",
			url:     "https://evil.example.com/block",
			wantErr: "not allowed",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := validateArchiveURL(c.url, allowedOrigins)
			if c.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), c.wantErr)
			}
		})
	}
}

func TestArchiveDownloadOriginsAllowsAuthenticatedServiceURL(t *testing.T) {
	t.Parallel()

	origins, err := archiveDownloadOrigins(
		"https://bark:secret@archive.example.com:9091/api",
		nil,
	)
	require.NoError(t, err)
	assert.Contains(
		t,
		origins,
		"https://archive.example.com:9091",
	)
}

// TestArchiveDownloadOriginsErrorOmitsEntrySecrets covers rejected
// allowlist entries: the startup error must name the entry by position
// without echoing any part of it that could be a credential. Scheme and
// host are shown only for an entry with no '@'.
func TestArchiveDownloadOriginsErrorOmitsEntrySecrets(t *testing.T) {
	t.Parallel()

	const (
		user   = "SENTINEL-ORIGIN-USER"
		secret = "SENTINEL-ORIGIN-SECRET"
	)
	tests := []struct {
		name  string
		entry string
		host  string
	}{
		{
			name:  "username without scheme",
			entry: secret + "@blocks.example:8443",
		},
		{
			name:  "user and password",
			entry: "https://" + user + ":" + secret + "@blocks.example",
		},
		{
			name:  "uppercase scheme",
			entry: "HTTPS://" + user + ":" + secret + "@blocks.example",
		},
		{
			name:  "multiple at signs",
			entry: "https://" + user + "@" + secret + "@blocks.example",
		},
		{
			name:  "encoded at sign",
			entry: "https://" + user + "%40x:" + secret + "@blocks.example",
		},
		{
			name:  "ipv6 host",
			entry: "https://" + user + ":" + secret + "@[::1]:8443",
		},
		{
			name:  "slash in password ends authority",
			entry: "https://" + user + ":" + secret + "/x@blocks.example",
		},
		{
			name:  "numeric password ends authority at slash",
			entry: "https://" + user + ":70000/x@blocks.example",
		},
		{
			name:  "schemeless with scheme separator in query",
			entry: user + ":" + secret + "@blocks.example/?next=https://y",
		},
		{
			name:  "schemeless host and port with separator in query",
			entry: "blocks.example:8443/?next=http://" + secret,
		},
		{
			name:  "separator in path",
			entry: user + ":" + secret + "@blocks.example/a://b",
		},
		{
			name:  "plain HTTP with query",
			entry: "http://blocks.example/?token=" + secret,
			host:  "blocks.example",
		},
		{
			name:  "unparseable",
			entry: "https://" + user + ":" + secret + "@blocks .example",
		},
		{
			name:  "control character",
			entry: "https://" + user + ":" + secret + "@blocks\x7f.example",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := archiveDownloadOrigins(
				"https://archive.example.com/api",
				[]string{"https://ok.example", tc.entry},
			)
			require.Error(t, err)
			// A parsed scheme is lowercased, so compare folded.
			message := strings.ToLower(err.Error())
			assert.NotContains(t, message, strings.ToLower(secret))
			assert.NotContains(t, message, strings.ToLower(user))
			assert.NotContains(t, message, "70000")
			assert.Contains(t, err.Error(), "index 1")
			if tc.host != "" {
				assert.Contains(t, err.Error(), tc.host)
			}
		})
	}
}

// TestArchiveDownloadOriginsBaseURLErrorOmitsSecrets covers the base URL,
// whose rejection reaches the same startup error.
func TestArchiveDownloadOriginsBaseURLErrorOmitsSecrets(t *testing.T) {
	t.Parallel()

	const (
		user   = "SENTINEL-BASE-USER"
		secret = "SENTINEL-BASE-SECRET"
	)
	for _, base := range []string{
		"https://" + user + ":" + secret + "/x@archive.example.com",
		"https://" + user + ":" + secret + "@archive.example.com:99999",
		"https://" + user + ":70000/x@archive.example.com",
		"https://" + user + ":" + secret + "@archive .example.com",
	} {
		_, err := archiveDownloadOrigins(base, nil)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), secret)
		assert.NotContains(t, err.Error(), user)
	}
}

func TestArchiveDownloadOriginsAnchorsHTTPServiceAtHTTPS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		baseURL    string
		wantOrigin string
	}{
		{
			name:       "explicit port",
			baseURL:    "http://archive.example.com:9091/api",
			wantOrigin: "https://archive.example.com:9091",
		},
		{
			name:       "default port",
			baseURL:    "http://archive.example.com/api",
			wantOrigin: "https://archive.example.com:443",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			origins, err := archiveDownloadOrigins(tc.baseURL, nil)
			require.NoError(t, err)
			assert.Contains(t, origins, tc.wantOrigin)
		})
	}
}

func TestArchiveHTTPClientValidatesRedirectOrigin(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com",
		[]string{"cdn.example.com:8443"},
	)
	require.NoError(t, err)
	client := archiveDownloadHTTPClient(
		&http.Client{Transport: &http.Transport{}},
		allowedOrigins,
		false,
		func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("not used")
		},
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
	)
	allowed, err := http.NewRequest(
		http.MethodGet,
		"https://cdn.example.com:8443/block",
		nil,
	)
	require.NoError(t, err)
	require.NoError(t, client.CheckRedirect(allowed, nil))

	disallowed, err := http.NewRequest(
		http.MethodGet,
		"https://cdn.example.com/block",
		nil,
	)
	require.NoError(t, err)
	err = client.CheckRedirect(disallowed, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not allowed")
}

func TestArchiveHTTPClientValidatesRedirectAfterCallerPolicy(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com",
		nil,
	)
	require.NoError(t, err)
	client := archiveDownloadHTTPClient(
		&http.Client{
			Transport: &http.Transport{},
			CheckRedirect: func(req *http.Request, _ []*http.Request) error {
				redirectURL, parseErr := url.Parse(
					"https://evil.example.com/block",
				)
				if parseErr != nil {
					return parseErr
				}
				req.URL = redirectURL
				return nil
			},
		},
		allowedOrigins,
		false,
		func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("not used")
		},
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
	)
	redirect, err := http.NewRequest(
		http.MethodGet,
		"https://archive.example.com/block",
		nil,
	)
	require.NoError(t, err)
	err = client.CheckRedirect(redirect, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not allowed")
}

type customRoundTripper struct{}

func (customRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("custom transport called")
}

func TestArchiveHTTPClientReplacesCustomTransport(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com",
		nil,
	)
	require.NoError(t, err)
	original := &http.Client{Transport: customRoundTripper{}}
	client := archiveDownloadHTTPClient(
		original,
		allowedOrigins,
		false,
		nil,
		nil,
	)

	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	assert.Nil(t, transport.Proxy)
	assert.NotNil(t, transport.DialContext)
	assert.IsType(t, customRoundTripper{}, original.Transport)
}

func TestArchiveHTTPClientRejectsPrivateResolvedAddress(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com",
		nil,
	)
	require.NoError(t, err)
	dialed := false
	client := archiveDownloadHTTPClient(
		&http.Client{Transport: &http.Transport{}},
		allowedOrigins,
		false,
		func(context.Context, string, string) (net.Conn, error) {
			dialed = true
			return nil, errors.New("unexpected dial")
		},
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
		},
	)
	transport := client.Transport.(*http.Transport)
	_, err = transport.DialContext(
		context.Background(),
		"tcp",
		"archive.example.com:443",
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, netguard.ErrBlockedDestination)
	assert.False(t, dialed)
}

func TestArchiveHTTPClientDisablesProxy(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com",
		nil,
	)
	require.NoError(t, err)
	client := archiveDownloadHTTPClient(
		&http.Client{
			Transport: &http.Transport{Proxy: http.ProxyFromEnvironment},
		},
		allowedOrigins,
		false,
		func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("not used")
		},
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
	)
	assert.Nil(t, client.Transport.(*http.Transport).Proxy)
}

func TestBarkServiceHTTPClientEnforcesTransportPolicy(t *testing.T) {
	t.Parallel()

	client, err := barkServiceHTTPClient(
		&http.Client{
			Transport: &http.Transport{Proxy: http.ProxyFromEnvironment},
		},
		"https://bark.example.com/api",
		false,
		func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("not used")
		},
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
	)
	require.NoError(t, err)
	assert.Nil(t, client.Transport.(*http.Transport).Proxy)

	sameOrigin, err := http.NewRequest(
		http.MethodPost,
		"https://bark.example.com/other",
		nil,
	)
	require.NoError(t, err)
	require.NoError(t, client.CheckRedirect(sameOrigin, nil))

	otherOrigin, err := http.NewRequest(
		http.MethodPost,
		"https://other.example.com/api",
		nil,
	)
	require.NoError(t, err)
	err = client.CheckRedirect(otherOrigin, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsafe Bark service redirect")
}

func TestArchiveDownloadHTTPClientDiscardsCallerDialer(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com",
		nil,
	)
	require.NoError(t, err)
	callerDialed := false
	client := archiveDownloadHTTPClient(
		&http.Client{Transport: &http.Transport{
			DialContext: func(
				context.Context,
				string,
				string,
			) (net.Conn, error) {
				callerDialed = true
				return nil, errors.New("caller dialer used")
			},
		}},
		allowedOrigins,
		false,
		nil,
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
	)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = client.Transport.(*http.Transport).DialContext(
		ctx,
		"tcp",
		"archive.example.com:443",
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, callerDialed)
}

func TestArchiveHTTPClientAllowPrivateKeepsOtherChecks(t *testing.T) {
	t.Parallel()

	allowedOrigins, err := archiveDownloadOrigins(
		"https://archive.example.com",
		nil,
	)
	require.NoError(t, err)
	var dialedAddress string
	client := archiveDownloadHTTPClient(
		&http.Client{
			Transport: &http.Transport{Proxy: http.ProxyFromEnvironment},
		},
		allowedOrigins,
		true,
		func(_ context.Context, _ string, address string) (net.Conn, error) {
			dialedAddress = address
			return nil, errors.New("dial reached")
		},
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("10.0.0.5")}}, nil
		},
	)
	transport := client.Transport.(*http.Transport)
	assert.Nil(t, transport.Proxy)

	_, err = transport.DialContext(
		context.Background(),
		"tcp",
		"archive.example.com:443",
	)
	require.Error(t, err)
	assert.NotErrorIs(t, err, netguard.ErrBlockedDestination)
	assert.Equal(t, "archive.example.com:443", dialedAddress)

	for _, target := range []string{
		"https://other.example.com/block",
		"http://archive.example.com/block",
	} {
		redirect, err := http.NewRequest(http.MethodGet, target, nil)
		require.NoError(t, err)
		err = client.CheckRedirect(redirect, nil)
		require.Error(t, err, target)
		assert.Contains(t, err.Error(), "unsafe archive redirect", target)
	}
}

// TestGetBlock_PrivateArchiveDownloadRequiresOptIn serves the archive and its
// download origin from loopback, the shape of a private S3-compatible store.
func TestGetBlock_PrivateArchiveDownloadRequiresOptIn(t *testing.T) {
	t.Parallel()

	block := archiveBlockFixtures(t, 2)[1]
	hash := block.Hash()
	for _, allowPrivate := range []bool{false, true} {
		t.Run(fmt.Sprintf("allowPrivate=%t", allowPrivate), func(t *testing.T) {
			t.Parallel()

			db := newTestDB(t)
			blocks, configure := serveArchiveBlock(t, block)
			baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
			configure(fakeArch)
			store, err := NewBarkBlobStore(BlobStoreBarkConfig{
				BaseUrl:                            baseURL,
				HTTPClient:                         httpClient,
				BlockDownloadAllowPrivateAddresses: allowPrivate,
			}, db.Blob())
			require.NoError(t, err)
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			cbor, _, err := store.GetBlock(rTxn, block.SlotNumber(), hash[:])
			if !allowPrivate {
				require.Error(t, err)
				assert.ErrorIs(t, err, netguard.ErrBlockedDestination)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, block.Cbor(), cbor)
		})
	}
}

func TestArchiveServiceClientAllowsConfiguredLocalEndpointWithOptIn(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	baseURL, archiveServer, httpClient := startFakeArchive(t, nil)
	archiveServer.serveNotFound = true
	store, err := NewBarkBlobStore(BlobStoreBarkConfig{
		BaseUrl:                            baseURL,
		HTTPClient:                         httpClient,
		BlockDownloadAllowPrivateAddresses: true,
	}, db.Blob())
	require.NoError(t, err)
	slot := uint64(1)
	hash := strings.Repeat("00", 32)

	_, err = store.archiveClient.FetchBlock(
		context.Background(),
		connect.NewRequest(&archive.FetchBlockRequest{
			Blocks: []*archive.BlockRef{{
				Slot: &slot,
				Hash: &hash,
			}},
		}),
	)
	require.NoError(t, err)
	assert.Equal(t, 1, archiveServer.fetchCalls)
}

func TestArchiveServiceClientRejectsPrivateDestinationByDefault(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	baseURL, archiveServer, httpClient := startFakeArchive(t, nil)
	archiveServer.serveNotFound = true
	store, err := NewBarkBlobStore(BlobStoreBarkConfig{
		BaseUrl:    baseURL,
		HTTPClient: httpClient,
	}, db.Blob())
	require.NoError(t, err)
	slot := uint64(1)
	hash := strings.Repeat("00", 32)

	_, err = store.archiveClient.FetchBlock(
		t.Context(),
		connect.NewRequest(&archive.FetchBlockRequest{
			Blocks: []*archive.BlockRef{{Slot: &slot, Hash: &hash}},
		}),
	)
	require.Error(t, err)
	assert.ErrorIs(t, err, netguard.ErrBlockedDestination)
	assert.Equal(t, 0, archiveServer.fetchCalls)
}

func TestArchiveServiceClientRejectsCrossOriginRedirect(t *testing.T) {
	t.Parallel()

	var targetCalled atomic.Bool
	target := httptest.NewTLSServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			targetCalled.Store(true)
			w.WriteHeader(http.StatusNoContent)
		},
	))
	t.Cleanup(target.Close)

	redirector := httptest.NewTLSServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(
				w,
				r,
				target.URL+r.URL.Path,
				http.StatusTemporaryRedirect,
			)
		},
	))
	t.Cleanup(redirector.Close)

	rootCAs := x509.NewCertPool()
	rootCAs.AddCert(redirector.Certificate())
	rootCAs.AddCert(target.Certificate())
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = redirector.Client().Transport.(*http.Transport).
		TLSClientConfig.Clone()
	transport.TLSClientConfig.RootCAs = rootCAs

	db := newTestDB(t)
	store, err := NewBarkBlobStore(BlobStoreBarkConfig{
		BaseUrl:                            redirector.URL,
		HTTPClient:                         &http.Client{Transport: transport},
		BlockDownloadAllowPrivateAddresses: true,
	}, db.Blob())
	require.NoError(t, err)

	_, err = store.archiveClient.FetchBlock(
		t.Context(),
		connect.NewRequest(&archive.FetchBlockRequest{}),
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsafe Bark service redirect")
	assert.False(t, targetCalled.Load())
}

func TestArchiveServiceClientBoundsDecodedResponse(t *testing.T) {
	t.Parallel()

	const hash = "00"
	baseURL, archiveServer, httpClient := startFakeArchiveWithOptions(
		t,
		map[string][]byte{hash: nil},
		connect.WithCompressMinBytes(1),
	)
	archiveServer.downloadURL = "https://archive.example/" +
		strings.Repeat("a", archiveClientMaxResponseBody)
	db := newTestDB(t)
	store, err := NewBarkBlobStore(BlobStoreBarkConfig{
		BaseUrl:                            baseURL,
		HTTPClient:                         httpClient,
		BlockDownloadAllowPrivateAddresses: true,
	}, db.Blob())
	require.NoError(t, err)

	_, err = store.archiveClient.FetchBlock(
		t.Context(),
		connect.NewRequest(&archive.FetchBlockRequest{
			Blocks: []*archive.BlockRef{{Hash: new(hash)}},
		}),
	)
	require.Error(t, err)
	assert.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))
	assert.Contains(t, err.Error(), "larger than configured max")
}

// TestGetBlock_RejectsUnconfiguredHost verifies that an HTTPS URL is still
// rejected when it points at a host outside the expected/allowlisted set.
func TestGetBlock_RejectsUnconfiguredHost(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	const slot uint64 = 504
	hash := bytes.Repeat([]byte{0x55}, 32)

	baseURL, fakeArch, httpClient := startFakeArchive(t, map[string][]byte{
		hex.EncodeToString(hash): []byte("cbor"),
	})
	fakeArch.downloadURL = "https://evil.example.com/block"

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	_, _, err := store.GetBlock(rTxn, slot, hash)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not allowed")
}

// TestGetBlock_RejectsRedirect verifies that the HTTP client does not follow
// redirects returned by the download server.
func TestGetBlock_RejectsRedirect(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	const slot uint64 = 502
	hash := bytes.Repeat([]byte{0x33}, 32)

	baseURL, fakeArch, httpClient := startFakeArchive(t, map[string][]byte{
		hex.EncodeToString(hash): []byte("cbor"),
	})
	fakeArch.redirectURL = "http://evil.example.com/block"

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	_, _, err := store.GetBlock(rTxn, slot, hash)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "redirect")
}

// TestGetBlock_CapsResponseSize verifies that a download response larger than
// defaultMaxArchiveBlockSize is rejected rather than fully buffered into memory.
func TestGetBlock_CapsResponseSize(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	const slot uint64 = 503
	hash := bytes.Repeat([]byte{0x44}, 32)

	baseURL, fakeArch, httpClient := startFakeArchive(t, map[string][]byte{
		hex.EncodeToString(hash): []byte("placeholder"),
	})
	fakeArch.oversize = true

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	_, _, err := store.GetBlock(rTxn, slot, hash)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "limit")
}

// TestGetBlock_BoundedByConfiguredBlockSize pins that the download bound is the
// limit the store was configured with, not the compile-time default: a block one
// byte over the configured limit is refused and one at the limit is accepted.
func TestGetBlock_BoundedByConfiguredBlockSize(t *testing.T) {
	t.Parallel()

	block := archiveBlockFixtures(t, 2)[1]
	hash := block.Hash()
	size := uint64(len(block.Cbor()))
	require.Less(
		t,
		size,
		uint64(defaultMaxArchiveBlockSize),
		"the fixture must fit the default so only the configured limit can refuse it",
	)

	for _, tc := range []struct {
		name    string
		limit   uint64
		wantErr bool
	}{
		{name: "one byte over the limit", limit: size - 1, wantErr: true},
		{name: "at the limit", limit: size},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			blocks, configure := serveArchiveBlock(t, block)
			baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
			configure(fakeArch)
			store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
			store.config.MaxBlockSize = func() uint64 { return tc.limit }
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			_, _, err := store.GetBlock(rTxn, block.SlotNumber(), hash[:])
			if tc.wantErr {
				require.ErrorContains(t, err, "limit")
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestGetBlock_RejectsTruncatedArchiveBlock pins that a download cut short of
// the block it announced is refused rather than accepted as the block.
func TestGetBlock_RejectsTruncatedArchiveBlock(t *testing.T) {
	t.Parallel()

	block := archiveBlockFixtures(t, 2)[1]
	hash := block.Hash()
	db := newTestDB(t)
	blocks, configure := serveArchiveBlock(t, block)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)
	fakeArch.substituteBody = block.Cbor()[:len(block.Cbor())/2]

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	_, _, err := store.GetBlock(rTxn, block.SlotNumber(), hash[:])
	require.ErrorIs(t, err, ErrArchiveBlockUndecodable)
}

// archiveBlockFixtures returns count real Conway blocks whose CBOR
// round-trips through ledger.NewBlockFromCbor, so Hash(), SlotNumber(),
// BlockNumber(), and PrevHash() are internally consistent with the bytes.
// That consistency is precisely what the archive verification path checks,
// so hand-rolled CBOR would not exercise it.
func archiveBlockFixtures(t *testing.T, count int) []gledger.Block {
	t.Helper()
	blocks, err := fixtures.GenerateConwayChain(
		1,                    // startBlockNumber
		lcommon.Blake2b256{}, // prevHash of the first block
		1000,                 // startSlot
		10,                   // slotIncrement
		count,
	)
	require.NoError(t, err)
	require.Len(t, blocks, count)
	return blocks
}

// serveArchiveBlock points the fake archive at a real block: it serves the
// block's CBOR and reports metadata consistent with the block contents.
func serveArchiveBlock(
	t *testing.T, block gledger.Block,
) (map[string][]byte, func(*fakeArchive)) {
	t.Helper()
	hash := block.Hash()
	prevHash := block.PrevHash()
	return map[string][]byte{
			hex.EncodeToString(hash[:]): block.Cbor(),
		}, func(a *fakeArchive) {
			a.height = block.BlockNumber()
			a.prevHash = prevHash[:]
			a.blockType = archive.BlockType_BLOCK_TYPE_CONWAY
		}
}

// TestGetBlock_AcceptsVerifiedArchiveBlock is the happy path: an archive that
// serves the block that was actually requested is accepted, and the returned
// metadata is derived from the decoded block.
//
// The "archive omits metadata" case is what proves the derivation: with the
// archive reporting nothing, correct height and previous hash can only have
// come from decoding the block bytes.
// TestGetBlock_SendsSharedUserAgent cannot run in parallel: it sets the
// process-wide user-agent override so the assertion distinguishes Dingo's
// value from connect-go's and net/http's own defaults.
// Not t.Parallel: t.Setenv changes the process-wide user agent.
func TestGetBlock_SendsSharedUserAgent(t *testing.T) {
	t.Setenv("DINGO_HTTP_USER_AGENT", "dingo-test-agent/1")

	block := archiveBlockFixtures(t, 2)[1]
	hash := block.Hash()
	db := newTestDB(t)
	blocks, configure := serveArchiveBlock(t, block)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	_, _, err := store.GetBlock(rTxn, block.SlotNumber(), hash[:])
	require.NoError(t, err)
	assert.Equal(t, "dingo-test-agent/1", fakeArch.fetchUserAgent,
		"archive RPC must carry the shared user-agent")
	assert.Equal(t, "dingo-test-agent/1", fakeArch.downloadUserAgent,
		"block download must carry the shared user-agent")
}

// TestGetBlock_VerifiesArchiveBlockUnderChainHeaderIdentity pins that an
// archive block is hashed under the chain's configured Dijkstra header
// identity. A historical prototype chain identifies its Conway-typed Leios
// blocks by the full-CBOR header hash, so the same bytes carry a different
// hash than under the current identity.
func TestGetBlock_VerifiesArchiveBlockUnderChainHeaderIdentity(t *testing.T) {
	t.Parallel()

	extended := testutil.ExtendConwayHeaderWithLeios(
		t,
		testutil.BuildDecodableConwayBlockBytes(t, 42, 7),
	)
	historical, err := models.DecodeConwayBlock(
		extended,
		lcommon.DijkstraHeaderHashFullCbor,
	)
	require.NoError(t, err)
	current, err := models.DecodeConwayBlock(extended)
	require.NoError(t, err)
	require.NotEqual(t, historical.Hash(), current.Hash())

	for _, tc := range []struct {
		name     string
		encoding func() lcommon.DijkstraHeaderHashEncoding
		wantHash lcommon.Blake2b256
		wantErr  bool
	}{
		{
			name: "historical identity accepts the full-CBOR hash",
			encoding: func() lcommon.DijkstraHeaderHashEncoding {
				return lcommon.DijkstraHeaderHashFullCbor
			},
			wantHash: historical.Hash(),
		},
		{
			name:     "default identity accepts the current hash",
			wantHash: current.Hash(),
		},
		{
			name: "historical identity rejects the current hash",
			encoding: func() lcommon.DijkstraHeaderHashEncoding {
				return lcommon.DijkstraHeaderHashFullCbor
			},
			wantHash: current.Hash(),
			wantErr:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB(t)
			hash := tc.wantHash
			baseURL, fakeArch, httpClient := startFakeArchive(
				t,
				map[string][]byte{hex.EncodeToString(hash[:]): extended},
			)
			prevHash := current.PrevHash()
			fakeArch.height = current.BlockNumber()
			fakeArch.prevHash = prevHash[:]
			fakeArch.blockType = archive.BlockType_BLOCK_TYPE_CONWAY

			store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
			store.config.HeaderHashEncoding = tc.encoding
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			_, _, err := store.GetBlock(rTxn, 42, hash[:])
			if tc.wantErr {
				require.ErrorIs(t, err, ErrArchiveBlockHashMismatch)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestGetBlock_AcceptsVerifiedArchiveBlock(t *testing.T) {
	t.Parallel()

	// Use the second block so PrevHash is a real hash rather than zeroes.
	block := archiveBlockFixtures(t, 2)[1]
	hash := block.Hash()
	prevHash := block.PrevHash()

	tests := []struct {
		name   string
		mutate func(*fakeArchive)
	}{
		{
			name:   "archive reports consistent metadata",
			mutate: func(*fakeArchive) {},
		},
		{
			name: "archive omits metadata",
			mutate: func(a *fakeArchive) {
				a.height = 0
				a.prevHash = nil
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB(t)
			blocks, configure := serveArchiveBlock(t, block)
			baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
			configure(fakeArch)
			tc.mutate(fakeArch)

			store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			cbor, meta, err := store.GetBlock(
				rTxn, block.SlotNumber(), hash[:],
			)
			require.NoError(t, err)
			assert.Equal(t, block.Cbor(), cbor)
			assert.Equal(t, uint(gledger.BlockTypeConway), meta.Type,
				"type must come from the decoded block")
			assert.Equal(t, block.BlockNumber(), meta.Height,
				"height must come from the decoded block")
			assert.Equal(t, prevHash[:], meta.PrevHash,
				"previous hash must come from the decoded block")
		})
	}
}

// realEraBlock loads a block produced by the reference implementation for the
// named era fixture, returning its CBOR and true block type.
func realEraBlock(t *testing.T, name string) ([]byte, uint) {
	t.Helper()
	root, err := fixtures.ExtractEmbeddedFixtures(t.TempDir())
	require.NoError(t, err)
	f, err := fixtures.NewFixture(
		root,
		root+"/ouroboros-consensus/ouroboros-consensus-cardano/golden/"+
			"cardano/CardanoNodeToNodeVersion2/"+name,
	)
	require.NoError(t, err)
	raw, err := f.ConsensusLedgerBlockBytes()
	require.NoError(t, err)
	blockType, err := f.LedgerBlockType()
	require.NoError(t, err)
	return raw, blockType
}

type eraChainGenerator func(
	uint64,
	lcommon.Blake2b256,
	uint64,
	uint64,
	int,
) ([]gledger.Block, error)

func generatedEraBlock(
	t *testing.T,
	generate eraChainGenerator,
	blockType uint,
) ([]byte, uint) {
	t.Helper()
	blocks, err := generate(1, lcommon.Blake2b256{}, 2, 1, 1)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	return blocks[0].Cbor(), blockType
}

func generatedUnclassifiableBabbageBlock(t *testing.T) ([]byte, uint) {
	t.Helper()
	blocks, err := fixtures.GenerateBabbageChainWithProtocolVersion(
		1,
		lcommon.Blake2b256{},
		2,
		1,
		99,
		0,
		1,
	)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	return blocks[0].Cbor(), gledger.BlockTypeBabbage
}

// TestGetBlock_AcceptsArchiveBlockTypeMismatch covers an archive that serves
// genuine block bytes under an adjacent, layout-compatible era. The block
// hash for Shelley and later covers the header alone, and adjacent eras share
// its layout, so the bytes decode under the claimed era with an identical
// hash and slot. The returned bytes are therefore still the requested block;
// only BlockMetadata.Type follows the claim, the residual
// internal/blockverify.TestHashAcceptsAdjacentEraMisclassification pins too.
func TestGetBlock_AcceptsArchiveBlockTypeMismatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		block    func(*testing.T) ([]byte, uint)
		claimed  archive.BlockType
		claimedN uint
	}{
		{
			name: "babbage served as conway",
			block: func(t *testing.T) ([]byte, uint) {
				return generatedEraBlock(
					t,
					fixtures.GenerateBabbageChain,
					gledger.BlockTypeBabbage,
				)
			},
			claimed:  archive.BlockType_BLOCK_TYPE_CONWAY,
			claimedN: gledger.BlockTypeConway,
		},
		{
			name: "shelley served as mary",
			block: func(t *testing.T) ([]byte, uint) {
				return generatedEraBlock(
					t,
					fixtures.GenerateShelleyChain,
					gledger.BlockTypeShelley,
				)
			},
			claimed:  archive.BlockType_BLOCK_TYPE_MARY,
			claimedN: gledger.BlockTypeMary,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw, trueType := tc.block(t)
			require.NotEqual(t, trueType, tc.claimedN,
				"fixture era must differ from the claimed era")

			decoded, err := gledger.NewBlockFromCbor(trueType, raw)
			require.NoError(t, err,
				"fixture must decode in its genuine era")
			hash := decoded.Hash()
			// The misreported era must still decode, otherwise the test
			// would pass for the wrong reason.
			_, err = gledger.NewBlockFromCbor(tc.claimedN, raw)
			require.NoError(
				t,
				err,
				"cross-era decode must succeed for this test to be meaningful",
			)

			db := newTestDB(t)
			baseURL, fakeArch, httpClient := startFakeArchive(
				t, map[string][]byte{hex.EncodeToString(hash[:]): raw},
			)
			fakeArch.blockType = tc.claimed
			fakeArch.height = decoded.BlockNumber()
			prevHash := decoded.PrevHash()
			fakeArch.prevHash = prevHash[:]

			store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			cbor, meta, err := store.GetBlock(
				rTxn,
				decoded.SlotNumber(),
				hash[:],
			)
			require.NoError(t, err)
			assert.Equal(t, raw, cbor)
			assert.Equal(t, tc.claimedN, meta.Type)
		})
	}
}

// TestGetBlock_AcceptsByronMainArchiveBlock verifies that the decoded body,
// including its SSC proof, is authenticated before archive data is served.
func TestGetBlock_AcceptsByronMainArchiveBlock(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(filepath.Join(
		"..", "ledger", "testdata", "mainnet-byron-4471207.cbor",
	))
	require.NoError(t, err)
	trueType := uint(gledger.BlockTypeByronMain)
	decoded, err := gledger.NewBlockFromCbor(trueType, raw)
	require.NoError(t, err)
	require.EqualValues(t, 4_471_207, decoded.SlotNumber())
	require.Len(t, decoded.Transactions(), 2)
	hash := decoded.Hash()

	db := newTestDB(t)
	baseURL, fakeArch, httpClient := startFakeArchive(
		t, map[string][]byte{hex.EncodeToString(hash[:]): raw},
	)
	fakeArch.blockType = archive.BlockType_BLOCK_TYPE_BYRON_MAIN
	fakeArch.height = decoded.BlockNumber()
	prevHash := decoded.PrevHash()
	fakeArch.prevHash = prevHash[:]

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	blockCbor, meta, err := store.GetBlock(
		rTxn, decoded.SlotNumber(), hash[:],
	)
	require.NoError(t, err)
	assert.Equal(t, raw, blockCbor)
	assert.Equal(t, uint(gledger.BlockTypeByronMain), meta.Type)
	assert.Equal(t, decoded.BlockNumber(), meta.Height)
	assert.Equal(t, prevHash[:], meta.PrevHash)
}

// TestGetBlock_AcceptsByronEpochBoundaryArchiveBlock verifies that archive
// decoding also authenticates Byron epoch boundary blocks.
func TestGetBlock_AcceptsByronEpochBoundaryArchiveBlock(t *testing.T) {
	t.Parallel()

	raw, trueType := realEraBlock(t, "Block_Byron_EBB")
	require.Equal(t, uint(gledger.BlockTypeByronEbb), trueType,
		"fixture must be a Byron epoch boundary block")
	decoded, err := gledger.NewBlockFromCbor(trueType, raw)
	require.NoError(t, err)
	hash := decoded.Hash()

	db := newTestDB(t)
	baseURL, fakeArch, httpClient := startFakeArchive(
		t, map[string][]byte{hex.EncodeToString(hash[:]): raw},
	)
	fakeArch.blockType = archive.BlockType_BLOCK_TYPE_BYRON_EBB_UNSPECIFIED
	fakeArch.height = decoded.BlockNumber()
	prevHash := decoded.PrevHash()
	fakeArch.prevHash = prevHash[:]

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	cbor, meta, err := store.GetBlock(rTxn, decoded.SlotNumber(), hash[:])
	require.NoError(t, err)
	assert.Equal(t, raw, cbor)
	assert.Equal(t, uint(gledger.BlockTypeByronEbb), meta.Type)
}

// TestGetBlock_AcceptsUnclassifiableEra covers a genuine block whose header
// announces a protocol major (99) that gledger.DetermineBlockType maps to no
// era. The era is the claimed type the bytes decode under, not that field.
func TestGetBlock_AcceptsUnclassifiableEra(t *testing.T) {
	t.Parallel()

	raw, trueType := generatedUnclassifiableBabbageBlock(t)
	decoded, err := gledger.NewBlockFromCbor(trueType, raw)
	require.NoError(t, err)
	hash := decoded.Hash()

	db := newTestDB(t)
	baseURL, fakeArch, httpClient := startFakeArchive(
		t, map[string][]byte{hex.EncodeToString(hash[:]): raw},
	)
	fakeArch.blockType = archive.BlockType(
		trueType,
	) //nolint:gosec // fixture-derived era
	fakeArch.height = decoded.BlockNumber()
	prevHash := decoded.PrevHash()
	fakeArch.prevHash = prevHash[:]

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	cbor, meta, err := store.GetBlock(rTxn, decoded.SlotNumber(), hash[:])
	require.NoError(t, err)
	assert.Equal(t, raw, cbor)
	assert.Equal(t, trueType, meta.Type)
}

// TestGetBlock_AcceptsHardForkBoundaryProtocolMajor covers a genuine Babbage
// block whose header announces Conway's protocol major, as a producer does
// once it is ready for the next hard fork. The archive's Babbage claim must
// be accepted even though gledger.DetermineBlockType would not map that
// header to Babbage.
func TestGetBlock_AcceptsHardForkBoundaryProtocolMajor(t *testing.T) {
	t.Parallel()

	blocks, err := fixtures.GenerateBabbageChainWithProtocolVersion(
		1, lcommon.Blake2b256{}, 2, 1,
		gconway.MinProtocolVersionConway, 0,
		1,
	)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	raw := blocks[0].Cbor()
	trueType := uint(gledger.BlockTypeBabbage)

	decoded, err := gledger.NewBlockFromCbor(trueType, raw)
	require.NoError(t, err, "fixture must decode as a genuine Babbage block")
	hash := decoded.Hash()

	db := newTestDB(t)
	baseURL, fakeArch, httpClient := startFakeArchive(
		t, map[string][]byte{hex.EncodeToString(hash[:]): raw},
	)
	fakeArch.blockType = archive.BlockType_BLOCK_TYPE_BABBAGE
	fakeArch.height = decoded.BlockNumber()
	prevHash := decoded.PrevHash()
	fakeArch.prevHash = prevHash[:]

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	cbor, meta, err := store.GetBlock(rTxn, decoded.SlotNumber(), hash[:])
	require.NoError(t, err)
	assert.Equal(t, raw, cbor)
	assert.Equal(t, uint(trueType), meta.Type)
}

// TestGetBlock_RejectsMisreportedEraThatChangesTheBlock covers an archive
// that misreports a block's era in a way that would change the block the node
// accepts: a claimed era whose decoder cannot read the bytes, and a body
// re-encoded under the genuine header and served as an adjacent era. Both
// must be rejected; the only misreport that succeeds is the layout-compatible
// one TestGetBlock_AcceptsArchiveBlockTypeMismatch pins, which returns the
// genuine bytes.
func TestGetBlock_RejectsMisreportedEraThatChangesTheBlock(t *testing.T) {
	t.Parallel()

	babbage := func(t *testing.T) ([]byte, uint) {
		return generatedEraBlock(
			t,
			fixtures.GenerateBabbageChain,
			gledger.BlockTypeBabbage,
		)
	}
	tests := []struct {
		name    string
		block   func(*testing.T) ([]byte, uint)
		claimed archive.BlockType
		tamper  bool
	}{
		{
			name:    "babbage served as alonzo",
			block:   babbage,
			claimed: archive.BlockType_BLOCK_TYPE_ALONZO,
		},
		{
			name: "shelley served as babbage",
			block: func(t *testing.T) ([]byte, uint) {
				return generatedEraBlock(
					t,
					fixtures.GenerateShelleyChain,
					gledger.BlockTypeShelley,
				)
			},
			claimed: archive.BlockType_BLOCK_TYPE_BABBAGE,
		},
		{
			name:    "babbage served as byron main",
			block:   babbage,
			claimed: archive.BlockType_BLOCK_TYPE_BYRON_MAIN,
		},
		{
			name:    "babbage with a re-encoded body served as conway",
			block:   babbage,
			claimed: archive.BlockType_BLOCK_TYPE_CONWAY,
			tamper:  true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			raw, trueType := tc.block(t)
			decoded, err := gledger.NewBlockFromCbor(trueType, raw)
			require.NoError(t, err, "fixture must decode in its genuine era")
			hash := decoded.Hash()
			served := raw
			if tc.tamper {
				served = reencodeBlockBody(t, raw)
				// The re-encoded block keeps its header, so only the body hash
				// can tell it apart: it must decode once that check is skipped.
				_, err = gledger.NewBlockFromCbor(
					gledger.BlockTypeConway,
					served,
					lcommon.VerifyConfig{SkipBodyHashValidation: true},
				)
				require.NoError(t, err)
			}

			db := newTestDB(t)
			baseURL, fakeArch, httpClient := startFakeArchive(
				t, map[string][]byte{hex.EncodeToString(hash[:]): served},
			)
			fakeArch.blockType = tc.claimed
			fakeArch.height = decoded.BlockNumber()
			prevHash := decoded.PrevHash()
			fakeArch.prevHash = prevHash[:]

			store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			body, _, err := store.GetBlock(
				rTxn,
				decoded.SlotNumber(),
				hash[:],
			)
			require.ErrorIs(t, err, ErrArchiveBlockUndecodable)
			require.Nil(t, body)
		})
	}
}

// reencodeBlockBody re-encodes a Shelley-family block's invalid-transactions
// list as an indefinite-length array. The header, and so the block hash, is
// unchanged; the decoded content is unchanged; only the body hash no longer
// matches the bytes.
func reencodeBlockBody(t *testing.T, raw []byte) []byte {
	t.Helper()
	var parts []cbor.RawMessage
	_, err := cbor.Decode(raw, &parts)
	require.NoError(t, err)
	require.Len(t, parts, 5, "expected a five-element block array")
	require.Equal(t, cbor.RawMessage{0x80}, parts[4])
	parts[4] = cbor.RawMessage{0x9f, 0xff}
	out, err := cbor.Encode(parts)
	require.NoError(t, err)
	return out
}

// TestGetBlock_RejectsArchiveBlockForDifferentPoint is the core regression for
// the finding: the archive is asked for one block and answers with a
// different, individually valid block. The substituted block must not reach
// the caller.
func TestGetBlock_RejectsArchiveBlockForDifferentPoint(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	chain := archiveBlockFixtures(t, 2)
	requested, substituted := chain[0], chain[1]

	blocks, configure := serveArchiveBlock(t, requested)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)
	fakeArch.substituteBody = substituted.Cbor()

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	requestedHash := requested.Hash()
	_, _, err := store.GetBlock(
		rTxn, requested.SlotNumber(), requestedHash[:],
	)
	require.ErrorIs(t, err, ErrArchiveBlockHashMismatch)
}

// TestGetBlock_RejectsUndecodableArchiveBlock covers an archive response that
// is not a well-formed block at all.
func TestGetBlock_RejectsUndecodableArchiveBlock(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := archiveBlockFixtures(t, 1)[0]

	blocks, configure := serveArchiveBlock(t, block)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)
	fakeArch.substituteBody = []byte("not-a-block")

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	hash := block.Hash()
	_, _, err := store.GetBlock(rTxn, block.SlotNumber(), hash[:])
	require.ErrorIs(t, err, ErrArchiveBlockUndecodable)
}

// TestGetBlock_RejectsArchiveBlockSlotMismatch covers a block whose bytes are
// genuine but which does not sit at the slot the caller asked about.
func TestGetBlock_RejectsArchiveBlockSlotMismatch(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := archiveBlockFixtures(t, 1)[0]

	blocks, configure := serveArchiveBlock(t, block)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	hash := block.Hash()
	_, _, err := store.GetBlock(rTxn, block.SlotNumber()+1, hash[:])
	require.ErrorIs(t, err, ErrArchiveBlockSlotMismatch)
}

// TestGetBlock_RejectsArchiveMetadataMismatch covers Bark-supplied metadata
// that contradicts the block it accompanies. The block bytes verify, so the
// disagreement means the archive is misreporting and must not be trusted.
func TestGetBlock_RejectsArchiveMetadataMismatch(t *testing.T) {
	t.Parallel()

	block := archiveBlockFixtures(t, 2)[1]
	hash := block.Hash()

	tests := []struct {
		name    string
		mutate  func(*fakeArchive)
		wantErr string
	}{
		{
			name:    "height disagrees with block",
			mutate:  func(a *fakeArchive) { a.height = block.BlockNumber() + 7 },
			wantErr: "height",
		},
		{
			name: "previous hash disagrees with block",
			mutate: func(a *fakeArchive) {
				a.prevHash = bytes.Repeat([]byte{0x99}, 32)
			},
			wantErr: "previous hash",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB(t)
			blocks, configure := serveArchiveBlock(t, block)
			baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
			configure(fakeArch)
			tc.mutate(fakeArch)

			store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			_, _, err := store.GetBlock(rTxn, block.SlotNumber(), hash[:])
			require.ErrorIs(t, err, ErrArchiveMetadataMismatch)
			// The sentinel pins the code path; the detail distinguishes
			// which field disagreed.
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestBarkIterator_RejectsArchiveBlockForDifferentPoint proves the iterator's
// expired-history resolution is covered by the same verification as GetBlock,
// rather than being a second, unchecked way into archive data.
func TestBarkIterator_RejectsArchiveBlockForDifferentPoint(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	chain := archiveBlockFixtures(t, 2)
	requested, substituted := chain[0], chain[1]
	hash := requested.Hash()

	require.NoError(t, db.BlockCreate(models.Block{
		Slot: requested.SlotNumber(),
		Hash: hash[:],
		Cbor: requested.Cbor(),
		Type: gledger.BlockTypeConway,
	}, nil))

	wTxn := db.BlobTxn(true)
	require.NoError(t, wTxn.Do(func(txn *database.Txn) error {
		return db.Blob().TombstoneBlock(
			txn.Blob(), requested.SlotNumber(), hash[:],
		)
	}))

	blocks, configure := serveArchiveBlock(t, requested)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)
	fakeArch.substituteBody = substituted.Cbor()

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	it := store.NewIterator(rTxn, types.BlobIteratorOptions{
		Prefix: []byte(types.BlockBlobKeyPrefix),
	})
	require.NotNil(t, it)
	t.Cleanup(it.Close)

	var sawExpired bool
	for it.Seek([]byte(types.BlockBlobKeyPrefix)); it.ValidForPrefix(
		[]byte(types.BlockBlobKeyPrefix),
	); it.Next() {
		item := it.Item()
		require.NotNil(t, item)
		if bytes.HasSuffix(
			item.Key(), []byte(types.BlockBlobMetadataKeySuffix),
		) {
			continue
		}
		sawExpired = true
		_, err := item.ValueCopy(nil)
		require.ErrorIs(t, err, ErrArchiveBlockHashMismatch,
			"iterator must not surface a block the archive substituted")
	}
	require.NoError(t, it.Err())
	require.True(t, sawExpired, "iterator did not visit the bp key")
}

// TestBarkIterator_ResolvesExpiredHistoryViaArchive seeds the database with a
// block, marks it expired locally, then iterates through the bark wrapper.
// ValueCopy must surface the archive's CBOR, not the local expiry marker.
func TestBarkIterator_ResolvesExpiredHistoryViaArchive(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	// A real block: the archive-resolved bytes are hash-verified against the
	// requested point, so fabricated CBOR would be rejected on arrival.
	block := archiveBlockFixtures(t, 2)[1]
	blockHash := block.Hash()
	slot := block.SlotNumber()
	hash := blockHash[:]
	cbor := block.Cbor()

	require.NoError(t, db.BlockCreate(models.Block{
		Slot: slot,
		Hash: hash,
		Cbor: cbor,
		Type: gledger.BlockTypeConway,
	}, nil))

	wTxn := db.BlobTxn(true)
	require.NoError(t, wTxn.Do(func(txn *database.Txn) error {
		return db.Blob().TombstoneBlock(txn.Blob(), slot, hash)
	}))

	blocks, configure := serveArchiveBlock(t, block)
	baseURL, archiveSrv, httpClient := startFakeArchive(t, blocks)
	configure(archiveSrv)
	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)

	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	it := store.NewIterator(rTxn, types.BlobIteratorOptions{
		Prefix: []byte(types.BlockBlobKeyPrefix),
	})
	require.NotNil(t, it)
	t.Cleanup(it.Close)

	var (
		seenBp   bool
		gotValue []byte
	)
	for it.Seek([]byte(types.BlockBlobKeyPrefix)); it.ValidForPrefix(
		[]byte(types.BlockBlobKeyPrefix),
	); it.Next() {
		item := it.Item()
		require.NotNil(t, item)
		k := item.Key()
		// Skip the metadata key — TombstoneBlock removes it, but a fresh
		// fixture might still see it before commit; either way, expiry
		// markers never live there so it's not interesting for this assertion.
		if bytes.HasSuffix(k, []byte(types.BlockBlobMetadataKeySuffix)) {
			continue
		}
		require.False(t, seenBp,
			"expected exactly one bp key in this fixture")
		seenBp = true
		v, err := item.ValueCopy(nil)
		require.NoError(t, err)
		gotValue = v
	}
	require.NoError(t, it.Err())
	require.True(t, seenBp, "iterator did not visit the bp key")

	assert.False(t, types.IsBlockTombstone(gotValue),
		"ValueCopy must not surface the raw expiry marker — the wrapper "+
			"is supposed to resolve it via the archive")
	assert.Equal(t, cbor, gotValue,
		"ValueCopy must return the archive-served CBOR for expired history")
	assert.Equal(t, 1, archiveSrv.fetchCalls,
		"exactly one archive FetchBlock call expected for one expired block")
}

// TestUpstreamIterator_SurfacesTypedHistoryExpiredError proves the contract
// bark relies on: the underlying plugin iterator returns a typed
// *types.HistoryExpiredError (carrying slot+hash) from ValueCopy when
// it encounters an expiry marker, so the bark wrapper can resolve via
// errors.As without parsing any blob keys.
func TestUpstreamIterator_SurfacesTypedHistoryExpiredError(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	const slot uint64 = 300
	hash := bytes.Repeat([]byte{0xEF}, 32)

	require.NoError(t, db.BlockCreate(models.Block{
		Slot: slot,
		Hash: hash,
		Cbor: []byte("orig-cbor"),
		Type: 1,
	}, nil))

	wTxn := db.BlobTxn(true)
	require.NoError(t, wTxn.Do(func(txn *database.Txn) error {
		return db.Blob().TombstoneBlock(txn.Blob(), slot, hash)
	}))

	upstream := db.Blob()
	// db.Blob() is non-nil: database.New rejects a nil or typed-nil blob
	// store (database/database.go), so the nil-receiver branch of
	// blobStoreRef.blobStore that nilaway traces is unreachable for any
	// constructed database.
	//nolint:nilaway // database.New requires a non-nil blob store
	rTxn := upstream.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })
	it := upstream.NewIterator(rTxn, types.BlobIteratorOptions{
		Prefix: []byte(types.BlockBlobKeyPrefix),
	})
	t.Cleanup(it.Close)

	var typedErrSeen bool
	for it.Seek([]byte(types.BlockBlobKeyPrefix)); it.ValidForPrefix(
		[]byte(types.BlockBlobKeyPrefix),
	); it.Next() {
		item := it.Item()
		require.NotNil(t, item)
		k := item.Key()
		if bytes.HasSuffix(k, []byte(types.BlockBlobMetadataKeySuffix)) {
			continue
		}
		_, err := item.ValueCopy(nil)
		require.Error(t, err,
			"upstream ValueCopy on expired history must surface an error")
		var historyErr *types.HistoryExpiredError
		require.True(t, errors.As(err, &historyErr),
			"upstream error must be (or wrap) *HistoryExpiredError so "+
				"bark can extract slot/hash with errors.As")
		assert.Equal(t, slot, historyErr.Slot)
		assert.Equal(t, hash, historyErr.Hash)
		require.True(t, errors.Is(err, types.ErrHistoryExpired),
			"typed error must still satisfy errors.Is(ErrHistoryExpired)")
		typedErrSeen = true
	}
	require.True(t, typedErrSeen,
		"iterator did not surface the expiry marker we just wrote")
}

// TestBarkIterator_PassesThroughLiveValues checks that values at non-bp
// keys (here: bi index pointers) and at non-expired bp keys go
// straight through without any archive call.
func TestBarkIterator_PassesThroughLiveValues(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	const slot uint64 = 200
	hash := bytes.Repeat([]byte{0xCD}, 32)
	cbor := []byte("live-block-cbor")

	require.NoError(t, db.BlockCreate(models.Block{
		Slot: slot,
		Hash: hash,
		Cbor: cbor,
		Type: 1,
	}, nil))

	// Empty block map — any archive call would fatal in the fake handler.
	baseURL, archiveSrv, httpClient := startFakeArchive(t, map[string][]byte{})
	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)

	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	// Iterate bp prefix: the live block's CBOR must come through verbatim.
	it := store.NewIterator(rTxn, types.BlobIteratorOptions{
		Prefix: []byte(types.BlockBlobKeyPrefix),
	})
	t.Cleanup(it.Close)
	var found bool
	for it.Seek([]byte(types.BlockBlobKeyPrefix)); it.ValidForPrefix(
		[]byte(types.BlockBlobKeyPrefix),
	); it.Next() {
		item := it.Item()
		require.NotNil(t, item)
		k := item.Key()
		if bytes.HasSuffix(k, []byte(types.BlockBlobMetadataKeySuffix)) {
			continue
		}
		v, err := item.ValueCopy(nil)
		require.NoError(t, err)
		assert.Equal(t, cbor, v)
		found = true
	}
	require.NoError(t, it.Err())
	require.True(t, found)

	// Iterate bi prefix: the value is the bp key reference (not a CBOR
	// payload); it must pass through unchanged regardless of expiry markers
	// elsewhere.
	itBi := store.NewIterator(rTxn, types.BlobIteratorOptions{
		Prefix: []byte(types.BlockBlobIndexKeyPrefix),
	})
	t.Cleanup(itBi.Close)
	var biSeen bool
	for itBi.Seek(
		[]byte(types.BlockBlobIndexKeyPrefix),
	); itBi.ValidForPrefix(
		[]byte(types.BlockBlobIndexKeyPrefix),
	); itBi.Next() {
		item := itBi.Item()
		require.NotNil(t, item)
		v, err := item.ValueCopy(nil)
		require.NoError(t, err)
		assert.Equal(t, types.BlockBlobKey(slot, hash), v)
		biSeen = true
	}
	require.NoError(t, itBi.Err())
	require.True(t, biSeen, "iterator did not visit the bi key")

	assert.Zero(t, archiveSrv.fetchCalls,
		"no archive call must occur when no tombstones are present")
}

// TestGetBlock_ReportsArchiveNotFoundAsMissingKey pins the client half of
// the batched archive contract: a block the archive does not hold now comes
// back as an ordinary response carrying a not_found reference, not as a
// transport error, and the wrapper has to translate that into the same
// types.ErrBlobKeyNotFound a local blob store reports so callers can tell a
// missing block from a broken archive.
func TestGetBlock_ReportsArchiveNotFoundAsMissingKey(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := archiveBlockFixtures(t, 1)[0]

	blocks, configure := serveArchiveBlock(t, block)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)
	fakeArch.serveNotFound = true

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	hash := block.Hash()
	_, _, err := store.GetBlock(rTxn, block.SlotNumber(), hash[:])
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)
}

// TestGetBlock_RejectsArchiveNotFoundForDifferentBlock pins the other half
// of that translation. A block the archive returns is re-verified against
// the requested slot and hash by verifyArchiveBlock, but nothing
// re-verifies an absence, so an archive echoing a reference that was never
// asked about must not be able to make this node record the requested
// block as missing. Each case below answers about some other block, and
// none of them may map to types.ErrBlobKeyNotFound.
func TestGetBlock_RejectsArchiveNotFoundForDifferentBlock(t *testing.T) {
	t.Parallel()

	block := archiveBlockFixtures(t, 1)[0]
	hash := block.Hash()
	hashHex := hex.EncodeToString(hash[:])
	slot := block.SlotNumber()

	for _, testCase := range []struct {
		name string
		ref  *archive.BlockRef
	}{
		{
			name: "different hash",
			ref: &archive.BlockRef{
				Hash: new(strings.Repeat("ab", 32)),
				Slot: new(slot),
			},
		},
		{
			name: "different slot",
			ref: &archive.BlockRef{
				Hash: new(hashHex),
				Slot: new(slot + 1),
			},
		},
		{
			name: "hash omitted",
			ref:  &archive.BlockRef{Slot: new(slot)},
		},
		{
			name: "slot omitted",
			ref:  &archive.BlockRef{Hash: new(hashHex)},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			db := newTestDB(t)
			blocks, configure := serveArchiveBlock(t, block)
			baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
			configure(fakeArch)
			fakeArch.serveNotFound = true
			fakeArch.notFoundRef = testCase.ref

			store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
			rTxn := store.NewTransaction(false)
			t.Cleanup(func() { _ = rTxn.Rollback() })

			_, _, err := store.GetBlock(rTxn, slot, hash[:])
			require.Error(t, err)
			require.NotErrorIs(t, err, types.ErrBlobKeyNotFound)
		})
	}
}

// TestGetBlock_AcceptsArchiveNotFoundWithDifferentHashCase pins that the
// echoed hash is compared as hex text rather than as bytes of a string:
// the field is case-insensitive hex, and an archive that upper-cases it is
// still answering about the block that was requested.
func TestGetBlock_AcceptsArchiveNotFoundWithDifferentHashCase(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := archiveBlockFixtures(t, 1)[0]
	hash := block.Hash()
	slot := block.SlotNumber()

	blocks, configure := serveArchiveBlock(t, block)
	baseURL, fakeArch, httpClient := startFakeArchive(t, blocks)
	configure(fakeArch)
	fakeArch.serveNotFound = true
	fakeArch.notFoundRef = &archive.BlockRef{
		Hash: new(strings.ToUpper(hex.EncodeToString(hash[:]))),
		Slot: new(slot),
	}

	store := newBarkBlobStoreForTest(t, db, baseURL, httpClient)
	rTxn := store.NewTransaction(false)
	t.Cleanup(func() { _ = rTxn.Rollback() })

	_, _, err := store.GetBlock(rTxn, slot, hash[:])
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)
}

// TestRetiredBlockServedByArchiveIsNotLocal covers a block that a rollback
// retired from the local chain while the archive still holds it. A by-point
// read falls through to the archive and finds the block with ID 0, so it
// cannot answer whether the block is on the chain; the local-only read refuses
// it. The ledger's apply check and ledger-tip backstop rely on the local read.
func TestRetiredBlockServedByArchiveIsNotLocal(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := archiveBlockFixtures(t, 2)[1]
	blockHash := block.Hash()
	point := ocommon.NewPoint(block.SlotNumber(), blockHash[:])

	require.NoError(t, db.BlockCreate(models.Block{
		Slot:     point.Slot,
		Hash:     point.Hash,
		Cbor:     block.Cbor(),
		Type:     gledger.BlockTypeConway,
		Number:   block.BlockNumber(),
		PrevHash: block.PrevHash().Bytes(),
	}, nil))

	stored, err := database.BlockByPoint(t.Context(), db, point)
	require.NoError(t, err)
	require.NotZero(t, stored.ID)

	// The archive keeps serving the block after the local chain drops it,
	// as a remote archive that never saw this node's rollback does.
	blocks, configure := serveArchiveBlock(t, block)
	baseURL, archiveSrv, httpClient := startFakeArchive(t, blocks)
	configure(archiveSrv)
	db.SetBlobStore(newBarkBlobStoreForTest(t, db, baseURL, httpClient))

	// Retire the block as a peer rollback's chain half does.
	txn := db.BlockBlobTxn()
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return database.BlockRetireTxn(txn, stored)
	}))

	retired, err := database.BlockByPoint(t.Context(), db, point)
	require.NoError(t, err)
	require.Zero(t, retired.ID,
		"the archive serves the retired block without a local ID")

	_, err = database.BlockIDByPointLocal(db, point)
	require.ErrorIs(t, err, models.ErrBlockNotFound,
		"a block the local chain retired must not be found locally")
}
