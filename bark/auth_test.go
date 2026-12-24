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
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	archivev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/archive"
	archiveconnect "github.com/blinklabs-io/bark/proto/v1alpha1/archive/archivev1alpha1connect"
	databasev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/database"
	databaseconnect "github.com/blinklabs-io/bark/proto/v1alpha1/database/databasev1alpha1connect"
	lifecyclev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/lifecycle"
	lifecycleconnect "github.com/blinklabs-io/bark/proto/v1alpha1/lifecycle/lifecyclev1alpha1connect"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
)

// TestStartChecksPinnedClientCertificateSettings pins that pinning a client
// certificate is the operator's choice: a node that pins none starts with its
// services anonymous, and one that pins some must also name the CA and the
// TLS key pair the check depends on.
func TestStartChecksPinnedClientCertificateSettings(t *testing.T) {
	t.Parallel()

	serverCert, serverKey := writeTestTLSCertKey(t)
	_, _, caCert := writeTestCA(t)
	pin := []string{strings.Repeat("ab", 32)}

	tests := []struct {
		name    string
		cfg     func(*testing.T) BarkConfig
		wantErr string
	}{
		{
			name: "database pins without a client CA",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					Lifecycle:                       newTestLifecycleService(t),
					SnapshotDir:                     t.TempDir(),
					TlsCertFilePath:                 serverCert,
					TlsKeyFilePath:                  serverKey,
					OperatorCertificateFingerprints: pin,
				}
			},
			wantErr: "TlsClientCAFilePath",
		},
		{
			name: "database pins without a server certificate",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					Lifecycle:                       newTestLifecycleService(t),
					SnapshotDir:                     t.TempDir(),
					TlsClientCAFilePath:             caCert,
					OperatorCertificateFingerprints: pin,
				}
			},
			wantErr: "TlsCertFilePath and TlsKeyFilePath",
		},
		{
			name: "lifecycle pins without a client CA",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					Node:                                     &fakeNode{},
					TlsCertFilePath:                          serverCert,
					TlsKeyFilePath:                           serverKey,
					LifecycleOperatorCertificateFingerprints: pin,
				}
			},
			wantErr: "TlsClientCAFilePath",
		},
		{
			name: "both services without pins or TLS",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					Lifecycle:   newTestLifecycleService(t),
					SnapshotDir: t.TempDir(),
					Node:        &fakeNode{},
				}
			},
		},
		{
			name: "both services with a client CA and no pins",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					Lifecycle:           newTestLifecycleService(t),
					SnapshotDir:         t.TempDir(),
					Node:                &fakeNode{},
					TlsCertFilePath:     serverCert,
					TlsKeyFilePath:      serverKey,
					TlsClientCAFilePath: caCert,
				}
			},
		},
		{
			name: "pins for a service that is not mounted",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					OperatorCertificateFingerprints:          pin,
					LifecycleOperatorCertificateFingerprints: pin,
				}
			},
		},
		{
			name: "client CA without a server certificate",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{TlsClientCAFilePath: caCert}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := tc.cfg(t)
			cfg.DB = newTestDB(t)
			cfg.Host = "127.0.0.1"
			b, err := NewBark(cfg)
			require.NoError(t, err)
			err = b.Start(t.Context())
			if err == nil {
				_ = b.Stop(context.Background())
			}
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestNewBarkNormalizesOperatorCertificateFingerprints(t *testing.T) {
	t.Parallel()

	b, err := NewBark(BarkConfig{
		DB: newTestDB(t),
		OperatorCertificateFingerprints: []string{
			strings.Repeat("AB:", 31) + "AB",
		},
		LifecycleOperatorCertificateFingerprints: []string{
			" " + strings.Repeat("CD", 32) + " ",
		},
	})
	require.NoError(t, err)
	require.Contains(t, b.operatorFingerprints, strings.Repeat("ab", 32))
	require.Contains(
		t, b.lifecycleOperatorFingerprints, strings.Repeat("cd", 32),
	)

	_, err = NewBark(BarkConfig{
		DB:                              newTestDB(t),
		OperatorCertificateFingerprints: []string{"invalid"},
	})
	require.ErrorContains(t, err, "invalid operator certificate fingerprint")

	_, err = NewBark(BarkConfig{
		DB:                                       newTestDB(t),
		LifecycleOperatorCertificateFingerprints: []string{"abcd"},
	})
	require.ErrorContains(
		t, err, "invalid lifecycle operator certificate fingerprint",
	)
}

// TestPeerCertContextMiddlewareKeysOffVerifiedChains pins that only a chain
// the server verified counts: PeerCertificates holds whatever the client
// sent, verified or not.
func TestPeerCertContextMiddlewareKeysOffVerifiedChains(t *testing.T) {
	t.Parallel()

	leaf, _, _ := writeTestCA(t)
	interceptor := &pinnedClientCertInterceptor{
		logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		pinned: map[string]struct{}{certFingerprint(leaf): {}},
	}

	cases := []struct {
		name         string
		tlsState     *tls.ConnectionState
		wantVerified bool
	}{
		{name: "plaintext connection"},
		{
			name: "certificate presented but not verified",
			tlsState: &tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{leaf},
			},
		},
		{
			name: "certificate presented and verified",
			tlsState: &tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{leaf},
				VerifiedChains:   [][]*x509.Certificate{{leaf}},
			},
			wantVerified: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var gotCtx context.Context
			next := http.HandlerFunc(
				func(_ http.ResponseWriter, r *http.Request) {
					gotCtx = r.Context()
				},
			)
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			req.TLS = tc.tlsState
			peerCertContextMiddleware(next).ServeHTTP(
				httptest.NewRecorder(), req,
			)

			id := peerIdentityFromContext(gotCtx)
			require.Equal(t, tc.wantVerified, id.Verified)
			err := interceptor.authorize(
				gotCtx, databaseconnect.DatabaseServiceRestoreProcedure,
			)
			if tc.wantVerified {
				require.NoError(t, err)
				return
			}
			require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(err))
		})
	}
}

// TestPinnedServiceRequiresPinnedCertificatesOverTLS drives a real listener:
// the database service, which pins a certificate, answers only a certificate
// that the client CA verified and that is pinned. The lifecycle service, which
// pins none, and ArchiveService on the same listener still answer an
// anonymous client.
func TestPinnedServiceRequiresPinnedCertificatesOverTLS(t *testing.T) {
	t.Parallel()

	serverCert, serverKey := writeTestTLSCertKey(t)
	ca, caKey, caCert := writeTestCA(t)
	pinnedCert, pinnedKey := writeTestClientCert(t, ca, caKey, "pinned")
	unpinnedCert, unpinnedKey := writeTestClientCert(t, ca, caKey, "unpinned")
	otherCA, otherCAKey, _ := writeTestCA(t)
	foreignCert, foreignKey := writeTestClientCert(
		t, otherCA, otherCAKey, "foreign",
	)

	b, err := NewBark(BarkConfig{
		DB:                  newTestDB(t),
		Lifecycle:           newTestLifecycleService(t),
		Node:                &fakeNode{},
		SnapshotDir:         t.TempDir(),
		Host:                "127.0.0.1",
		TlsCertFilePath:     serverCert,
		TlsKeyFilePath:      serverKey,
		TlsClientCAFilePath: caCert,
		OperatorCertificateFingerprints: []string{
			testCertificateFingerprint(t, pinnedCert),
		},
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() { _ = b.Stop(context.Background()) })

	listSnapshots := func(t *testing.T, certPath, keyPath string) error {
		t.Helper()
		client := databaseconnect.NewDatabaseServiceClient(
			mtlsHTTPClient(t, certPath, keyPath), "https://"+b.Addr(),
		)
		_, err := client.ListSnapshots(
			t.Context(),
			connect.NewRequest(&databasev1alpha1.ListSnapshotsRequest{}),
		)
		return err
	}

	t.Run("anonymous client is unauthenticated", func(t *testing.T) {
		err := listSnapshots(t, "", "")
		require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(err))
	})
	t.Run("verified but unpinned certificate is denied", func(t *testing.T) {
		err := listSnapshots(t, unpinnedCert, unpinnedKey)
		require.Equal(t, connect.CodePermissionDenied, connect.CodeOf(err))
	})
	t.Run("certificate from another CA never reaches the handler",
		func(t *testing.T) {
			// The handshake may reject the chain, or the client may go on
			// without presenting it and be treated as anonymous.
			require.Error(t, listSnapshots(t, foreignCert, foreignKey))
		})
	t.Run("pinned certificate is served", func(t *testing.T) {
		require.NoError(t, listSnapshots(t, pinnedCert, pinnedKey))
	})
	t.Run("unpinned lifecycle service stays anonymous", func(t *testing.T) {
		for _, creds := range [][2]string{
			{"", ""},
			{unpinnedCert, unpinnedKey},
		} {
			client := lifecycleconnect.NewLifecycleServiceClient(
				mtlsHTTPClient(t, creds[0], creds[1]), "https://"+b.Addr(),
			)
			_, err := client.GetStatus(
				t.Context(),
				connect.NewRequest(&lifecyclev1alpha1.GetStatusRequest{}),
			)
			require.NoError(t, err)
		}
	})
	t.Run("ArchiveService stays anonymous", func(t *testing.T) {
		client := archiveconnect.NewArchiveServiceClient(
			mtlsHTTPClient(t, "", ""), "https://"+b.Addr(),
		)
		_, err := client.FetchBlock(
			t.Context(),
			connect.NewRequest(&archivev1alpha1.FetchBlockRequest{}),
		)
		// The handler itself answers: an empty request is invalid. An
		// unmounted service would say Unimplemented instead.
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err), err)
	})
}

// TestPinnedLifecycleServiceRequiresPinnedCertificate pins that the lifecycle
// service has its own list: a certificate pinned for it is served, and an
// anonymous caller or one pinned only for the database service is not.
func TestPinnedLifecycleServiceRequiresPinnedCertificate(t *testing.T) {
	t.Parallel()

	serverCert, serverKey := writeTestTLSCertKey(t)
	ca, caKey, caCert := writeTestCA(t)
	lifecycleCert, lifecycleKey := writeTestClientCert(
		t, ca, caKey, "lifecycle",
	)
	databaseCert, databaseKey := writeTestClientCert(t, ca, caKey, "database")
	node := &fakeNode{}

	b, err := NewBark(BarkConfig{
		DB:                  newTestDB(t),
		Lifecycle:           newTestLifecycleService(t),
		SnapshotDir:         t.TempDir(),
		Node:                node,
		Host:                "127.0.0.1",
		TlsCertFilePath:     serverCert,
		TlsKeyFilePath:      serverKey,
		TlsClientCAFilePath: caCert,
		OperatorCertificateFingerprints: []string{
			testCertificateFingerprint(t, databaseCert),
		},
		LifecycleOperatorCertificateFingerprints: []string{
			testCertificateFingerprint(t, lifecycleCert),
		},
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() { _ = b.Stop(context.Background()) })

	stop := func(t *testing.T, certPath, keyPath string) error {
		t.Helper()
		client := lifecycleconnect.NewLifecycleServiceClient(
			mtlsHTTPClient(t, certPath, keyPath), "https://"+b.Addr(),
		)
		_, err := client.Stop(
			t.Context(),
			connect.NewRequest(&lifecyclev1alpha1.StopRequest{}),
		)
		return err
	}

	err = stop(t, "", "")
	require.Equal(t, connect.CodeUnauthenticated, connect.CodeOf(err))
	err = stop(t, databaseCert, databaseKey)
	require.Equal(t, connect.CodePermissionDenied, connect.CodeOf(err))
	require.Empty(t, node.recorded())
	require.NoError(t, stop(t, lifecycleCert, lifecycleKey))
	require.Len(t, node.recorded(), 1)
}

// TestUnpinnedServicesServeAnonymousPlaintext pins the default: with no
// fingerprint set, the database and lifecycle services answer an anonymous
// caller over plaintext HTTP.
func TestUnpinnedServicesServeAnonymousPlaintext(t *testing.T) {
	t.Parallel()

	b, err := NewBark(BarkConfig{
		DB:          newTestDB(t),
		Lifecycle:   newTestLifecycleService(t),
		SnapshotDir: t.TempDir(),
		Node:        &fakeNode{},
		Host:        "127.0.0.1",
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() { _ = b.Stop(context.Background()) })

	_, err = databaseconnect.NewDatabaseServiceClient(
		testutil.NewHTTPClient(t), "http://"+b.Addr(),
	).ListSnapshots(
		t.Context(),
		connect.NewRequest(&databasev1alpha1.ListSnapshotsRequest{}),
	)
	require.NoError(t, err)
	_, err = lifecycleconnect.NewLifecycleServiceClient(
		testutil.NewHTTPClient(t), "http://"+b.Addr(),
	).GetStatus(
		t.Context(),
		connect.NewRequest(&lifecyclev1alpha1.GetStatusRequest{}),
	)
	require.NoError(t, err)
}

// TestLoadClientCAPoolRejectsMalformedCertificates pins that every block in
// the CA bundle must be a parseable certificate. A block the pool silently
// skipped would leave clients signed by that CA failing the handshake with no
// error at startup.
func TestLoadClientCAPoolRejectsMalformedCertificates(t *testing.T) {
	t.Parallel()
	_, _, goodPath := writeTestCA(t)
	good, err := os.ReadFile(goodPath)
	require.NoError(t, err)
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, data, 0o600))
		return p
	}

	pool, err := loadClientCAPool(goodPath)
	require.NoError(t, err)
	require.NotNil(t, pool)

	badCert := pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: []byte("not a certificate"),
	})
	for name, data := range map[string][]byte{
		"good then malformed": append(append([]byte{}, good...), badCert...),
		"wrong block type": append(append([]byte{}, good...), pem.EncodeToMemory(
			&pem.Block{Type: "PUBLIC KEY", Bytes: []byte{1}},
		)...),
		"no PEM": []byte("plain text"),
	} {
		_, err := loadClientCAPool(write(strings.ReplaceAll(name, " ", "-"), data))
		require.Error(t, err, name)
	}
}
