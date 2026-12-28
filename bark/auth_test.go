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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/bark/eventtype"
	archivev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/archive"
	archiveconnect "github.com/blinklabs-io/bark/proto/v1alpha1/archive/archivev1alpha1connect"
	databasev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/database"
	databaseconnect "github.com/blinklabs-io/bark/proto/v1alpha1/database/databasev1alpha1connect"
	eventv1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/event"
	eventconnect "github.com/blinklabs-io/bark/proto/v1alpha1/event/eventv1alpha1connect"
	lifecyclev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/lifecycle"
	lifecycleconnect "github.com/blinklabs-io/bark/proto/v1alpha1/lifecycle/lifecyclev1alpha1connect"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/event"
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
		"good then truncated": append(
			append([]byte{}, good...),
			[]byte("-----BEGIN CERTIFICATE-----\nMIIB")...,
		),
		"wrong block type": append(append([]byte{}, good...), pem.EncodeToMemory(
			&pem.Block{Type: "PUBLIC KEY", Bytes: []byte{1}},
		)...),
		"no PEM": []byte("plain text"),
	} {
		_, err := loadClientCAPool(write(strings.ReplaceAll(name, " ", "-"), data))
		require.Error(t, err, name)
	}
}

// writeTestClientCertSubject is writeTestClientCert with a full subject, for
// certificates that carry attributes besides the common name.
func writeTestClientCertSubject(
	t *testing.T,
	caCert *x509.Certificate,
	caKey *ecdsa.PrivateKey,
	subject pkix.Name,
) (certPath, keyPath string) {
	t.Helper()
	return writeTestClientCertWithEKU(
		t, caCert, caKey, subject,
		[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	)
}

func writeTestClientCertWithEKU(
	t *testing.T,
	caCert *x509.Certificate,
	caKey *ecdsa.PrivateKey,
	subject pkix.Name,
	ekus []x509.ExtKeyUsage,
) (certPath, keyPath string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: serial,
		Subject:      subject,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  ekus,
	}, caCert, &priv.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	dir := t.TempDir()
	certPath = filepath.Join(dir, "client.crt")
	keyPath = filepath.Join(dir, "client.key")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(
		&pem.Block{Type: "CERTIFICATE", Bytes: der},
	), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(
		&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER},
	), 0o600))
	return certPath, keyPath
}

func parseTestCert(t *testing.T, certPath string) *x509.Certificate {
	t.Helper()
	pemBytes, err := os.ReadFile(certPath)
	require.NoError(t, err)
	block, _ := pem.Decode(pemBytes)
	require.NotNil(t, block)
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	return cert
}

// replaceTestFile writes data over path through a rename, as a Kubernetes
// Secret volume or an atomic writer does, so the path names a new file. The
// next handshake sees it; no wait is needed.
func replaceTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp := path + ".tmp"
	require.NoError(t, os.WriteFile(tmp, data, 0o600))
	require.NoError(t, os.Rename(tmp, path))
}

func readTestFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}

// TestCNOnlySubject pins the CN-only rule: one common name and no other
// attribute, including attributes pkix.Name has no field for.
func TestCNOnlySubject(t *testing.T) {
	t.Parallel()
	ca, caKey, _ := writeTestCA(t)
	oidDomainComponent := asn1.ObjectIdentifier{
		0, 9, 2342, 19200300, 100, 1, 25,
	}
	for _, tc := range []struct {
		name    string
		subject pkix.Name
		want    bool
	}{
		{
			name:    "common name alone",
			subject: pkix.Name{CommonName: "operator-admin"},
			want:    true,
		},
		{
			name: "organization",
			subject: pkix.Name{
				CommonName: "operator-admin", Organization: []string{"Spoof"},
			},
		},
		{
			name: "organizational unit",
			subject: pkix.Name{
				CommonName:         "operator-admin",
				OrganizationalUnit: []string{"ops"},
			},
		},
		{
			name: "serial number",
			subject: pkix.Name{
				CommonName: "operator-admin", SerialNumber: "1",
			},
		},
		{
			name: "domain component",
			subject: pkix.Name{
				CommonName: "operator-admin",
				ExtraNames: []pkix.AttributeTypeAndValue{
					{Type: oidDomainComponent, Value: "example"},
				},
			},
		},
		{
			name: "two common names",
			subject: pkix.Name{
				ExtraNames: []pkix.AttributeTypeAndValue{
					{Type: oidCommonName, Value: "operator-admin"},
					{Type: oidCommonName, Value: "operator-admin"},
				},
			},
		},
		{name: "empty subject", subject: pkix.Name{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			certPath, _ := writeTestClientCertSubject(t, ca, caKey, tc.subject)
			require.Equal(t, tc.want, cnOnlySubject(parseTestCert(t, certPath)))
		})
	}
}

// TestPinnedClientCertInterceptorAuthorizesCommonNames pins the decision
// order: an unverified caller is unauthenticated, a pinned fingerprint is
// admitted whatever its subject, and a listed common name only from a
// CN-only subject. A procedure filter leaves every other procedure open.
func TestPinnedClientCertInterceptorAuthorizesCommonNames(t *testing.T) {
	t.Parallel()
	ca, caKey, _ := writeTestCA(t)
	identityWithEKU := func(
		subject pkix.Name, ekus []x509.ExtKeyUsage,
	) peerIdentity {
		certPath, _ := writeTestClientCertWithEKU(t, ca, caKey, subject, ekus)
		leaf := parseTestCert(t, certPath)
		return peerIdentity{
			Verified:      true,
			CommonName:    leaf.Subject.CommonName,
			Fingerprint:   certFingerprint(leaf),
			CNOnlySubject: cnOnlySubject(leaf),
			ClientAuthEKU: slices.Contains(
				leaf.ExtKeyUsage, x509.ExtKeyUsageClientAuth,
			),
		}
	}
	identity := func(subject pkix.Name) peerIdentity {
		return identityWithEKU(
			subject, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		)
	}
	admin := identity(pkix.Name{CommonName: "operator-admin"})
	absentEKU := identityWithEKU(pkix.Name{CommonName: "operator-admin"}, nil)
	anyEKU := identityWithEKU(
		pkix.Name{CommonName: "operator-admin"},
		[]x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	)
	serverOnlyEKU := identityWithEKU(
		pkix.Name{CommonName: "operator-admin"},
		[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	)
	pinnedAbsentEKU := identityWithEKU(
		pkix.Name{CommonName: "operator-admin"}, nil,
	)
	spoof := identity(pkix.Name{
		CommonName: "operator-admin", Organization: []string{"Spoof"},
	})
	pinnedSpoof := identity(pkix.Name{
		CommonName: "operator-admin", Organization: []string{"Pinned"},
	})
	other := identity(pkix.Name{CommonName: "someone-else"})
	interceptor := &pinnedClientCertInterceptor{
		logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		pinned: map[string]struct{}{
			pinnedSpoof.Fingerprint:     {},
			pinnedAbsentEKU.Fingerprint: {},
		},
		commonNames: map[string]struct{}{"operator-admin": {}},
		procedures:  eventPublishProcedures,
	}
	authorize := func(id peerIdentity, procedure string) error {
		ctx := context.Background()
		if id.Verified {
			ctx = withPeerIdentity(ctx, id)
		}
		return interceptor.authorize(ctx, procedure)
	}
	code := func(id peerIdentity, procedure string) connect.Code {
		err := authorize(id, procedure)
		require.Error(t, err)
		return connect.CodeOf(err)
	}
	const publish = eventconnect.EventServicePublishProcedure
	const publishBatch = eventconnect.EventServicePublishBatchProcedure
	require.Equal(t, connect.CodeUnauthenticated, code(peerIdentity{}, publish))
	require.Equal(t, connect.CodeUnauthenticated,
		code(peerIdentity{}, publishBatch))
	require.NoError(t, authorize(admin, publish))
	require.NoError(t, authorize(admin, publishBatch))
	require.Equal(t, connect.CodePermissionDenied, code(absentEKU, publish),
		"common-name authorization requires explicit client-auth EKU")
	require.Equal(t, connect.CodePermissionDenied, code(anyEKU, publish),
		"ExtKeyUsageAny alone must not satisfy common-name client-auth EKU")
	require.Equal(t, connect.CodePermissionDenied, code(serverOnlyEKU, publish),
		"server-auth-only EKU must not satisfy common-name client-auth EKU")
	require.NoError(t, authorize(pinnedAbsentEKU, publish),
		"a pinned fingerprint remains admitted without client-auth EKU")
	require.Equal(t, connect.CodePermissionDenied, code(spoof, publish))
	require.NoError(t, authorize(pinnedSpoof, publish),
		"a pinned fingerprint is admitted whatever its subject")
	require.Equal(t, connect.CodePermissionDenied, code(other, publish))
	for _, open := range []string{
		eventconnect.EventServiceSubscribeProcedure,
		eventconnect.EventServiceSubscribeWithAckProcedure,
		eventconnect.EventServiceListEventTypesProcedure,
		eventconnect.EventServiceGetEventSchemaProcedure,
	} {
		require.NoError(t, authorize(peerIdentity{}, open), open)
		require.NoError(t, authorize(spoof, open), open)
	}
}

// TestStartChecksClientCommonNameSettings pins that a common name list, like
// a fingerprint, needs the server key pair and an explicit client CA, and
// only for a service that is mounted: event publish lists need the
// EventService with publishing on.
func TestStartChecksClientCommonNameSettings(t *testing.T) {
	t.Parallel()

	serverCert, serverKey := writeTestTLSCertKey(t)
	_, _, caCert := writeTestCA(t)
	names := []string{"operator-admin"}
	newBus := func(t *testing.T) *event.EventBus {
		bus := event.NewEventBus(nil, nil)
		t.Cleanup(bus.Close)
		return bus
	}
	for _, tc := range []struct {
		name    string
		cfg     func(*testing.T) BarkConfig
		wantErr string
	}{
		{
			name: "database common names without a client CA",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					Lifecycle:                 newTestLifecycleService(t),
					SnapshotDir:               t.TempDir(),
					TlsCertFilePath:           serverCert,
					TlsKeyFilePath:            serverKey,
					OperatorClientCommonNames: names,
				}
			},
			wantErr: "TlsClientCAFilePath",
		},
		{
			name: "lifecycle common names without a server certificate",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					Node:                               &fakeNode{},
					TlsClientCAFilePath:                caCert,
					LifecycleOperatorClientCommonNames: names,
				}
			},
			wantErr: "TlsCertFilePath and TlsKeyFilePath",
		},
		{
			name: "event publish common names without a client CA",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					EventBus:                              newBus(t),
					EventPublishEnabled:                   true,
					TlsCertFilePath:                       serverCert,
					TlsKeyFilePath:                        serverKey,
					EventPublishOperatorClientCommonNames: names,
				}
			},
			wantErr: "TlsClientCAFilePath",
		},
		{
			name: "event publish fingerprints without TLS",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					EventBus:            newBus(t),
					EventPublishEnabled: true,
					EventPublishOperatorCertificateFingerprints: []string{
						strings.Repeat("ab", 32),
					},
				}
			},
			wantErr: "TlsCertFilePath and TlsKeyFilePath",
		},
		{
			name: "event publish common names with publishing off",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					EventBus:                              newBus(t),
					EventPublishOperatorClientCommonNames: names,
				}
			},
		},
		{
			name: "common names for services that are not mounted",
			cfg: func(t *testing.T) BarkConfig {
				return BarkConfig{
					OperatorClientCommonNames:             names,
					LifecycleOperatorClientCommonNames:    names,
					EventPublishOperatorClientCommonNames: names,
				}
			},
		},
	} {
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

func TestNewBarkRejectsEmptyClientCommonNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		cfg  BarkConfig
		want string
	}{
		{
			cfg:  BarkConfig{OperatorClientCommonNames: []string{" "}},
			want: "invalid operator client common name",
		},
		{
			cfg:  BarkConfig{LifecycleOperatorClientCommonNames: []string{""}},
			want: "invalid lifecycle operator client common name",
		},
		{
			cfg: BarkConfig{
				EventPublishOperatorCertificateFingerprints: []string{"xyz"},
			},
			want: "invalid event publish operator certificate fingerprint",
		},
	} {
		tc.cfg.DB = newTestDB(t)
		_, err := NewBark(tc.cfg)
		require.ErrorContains(t, err, tc.want)
	}
	b, err := NewBark(BarkConfig{
		DB:                        newTestDB(t),
		OperatorClientCommonNames: []string{" operator-admin "},
	})
	require.NoError(t, err)
	require.Contains(t, b.operatorCommonNames, "operator-admin")
}

// testPublishedEvent is a valid remote event for Publish.
func testPublishedEvent(id string) *eventv1alpha1.Event {
	return &eventv1alpha1.Event{
		Id:           id,
		EventType:    eventtype.PeerChurn,
		OriginNodeId: "node-b",
	}
}

// TestCommonNamePrincipalsOverTLS drives one real listener with all three
// guarded services opted in by common name. A CN-only certificate from the
// client CA is served, and so is its renewal (new key, new fingerprint, same
// name); one whose subject adds an organization is denied; an anonymous
// caller is unauthenticated. ArchiveService, EventService's subscriptions and
// its schema calls still serve anonymous callers on the same listener.
func TestCommonNamePrincipalsOverTLS(t *testing.T) {
	t.Parallel()

	serverCert, serverKey := writeTestTLSCertKey(t)
	ca, caKey, caCert := writeTestCA(t)
	adminSubject := pkix.Name{CommonName: "operator-admin"}
	adminCert, adminKey := writeTestClientCertSubject(
		t, ca, caKey, adminSubject,
	)
	renewedCert, renewedKey := writeTestClientCertSubject(
		t, ca, caKey, adminSubject,
	)
	require.NotEqual(t,
		testCertificateFingerprint(t, adminCert),
		testCertificateFingerprint(t, renewedCert),
	)
	spoofCert, spoofKey := writeTestClientCertSubject(t, ca, caKey, pkix.Name{
		CommonName: "operator-admin", Organization: []string{"Spoof"},
	})
	noEKUCert, noEKUKey := writeTestClientCertWithEKU(
		t, ca, caKey, adminSubject, nil,
	)
	anyEKUCert, anyEKUKey := writeTestClientCertWithEKU(
		t, ca, caKey, adminSubject, []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	)
	otherCert, otherKey := writeTestClientCertSubject(
		t, ca, caKey, pkix.Name{CommonName: "someone-else"},
	)
	foreignCA, foreignCAKey, _ := writeTestCA(t)
	foreignCert, foreignKey := writeTestClientCertSubject(
		t, foreignCA, foreignCAKey, adminSubject,
	)
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	names := []string{"operator-admin"}

	b, err := NewBark(BarkConfig{
		DB:                                    newTestDB(t),
		Lifecycle:                             newTestLifecycleService(t),
		SnapshotDir:                           t.TempDir(),
		Node:                                  &fakeNode{},
		EventBus:                              bus,
		EventPublishEnabled:                   true,
		EventNodeID:                           "node-a",
		Host:                                  "127.0.0.1",
		TlsCertFilePath:                       serverCert,
		TlsKeyFilePath:                        serverKey,
		TlsClientCAFilePath:                   caCert,
		OperatorClientCommonNames:             names,
		LifecycleOperatorClientCommonNames:    names,
		EventPublishOperatorClientCommonNames: names,
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() { _ = b.Stop(context.Background()) })
	url := "https://" + b.Addr()

	type creds struct{ cert, key string }
	anonymous := creds{}
	admin := creds{adminCert, adminKey}
	renewed := creds{renewedCert, renewedKey}
	spoof := creds{spoofCert, spoofKey}
	other := creds{otherCert, otherKey}

	listSnapshots := func(c creds) error {
		_, err := databaseconnect.NewDatabaseServiceClient(
			mtlsHTTPClient(t, c.cert, c.key), url,
		).ListSnapshots(
			t.Context(),
			connect.NewRequest(&databasev1alpha1.ListSnapshotsRequest{}),
		)
		return err
	}
	getStatus := func(c creds) error {
		_, err := lifecycleconnect.NewLifecycleServiceClient(
			mtlsHTTPClient(t, c.cert, c.key), url,
		).GetStatus(
			t.Context(),
			connect.NewRequest(&lifecyclev1alpha1.GetStatusRequest{}),
		)
		return err
	}
	var published atomic.Int64
	publish := func(c creds) error {
		_, err := eventconnect.NewEventServiceClient(
			mtlsHTTPClient(t, c.cert, c.key), url,
		).Publish(t.Context(), connect.NewRequest(&eventv1alpha1.PublishRequest{
			Event: testPublishedEvent(
				fmt.Sprintf("probe-%d", published.Add(1)),
			),
		}))
		return err
	}
	publishBatch := func(c creds) error {
		_, err := eventconnect.NewEventServiceClient(
			mtlsHTTPClient(t, c.cert, c.key), url,
		).PublishBatch(
			t.Context(),
			connect.NewRequest(&eventv1alpha1.PublishBatchRequest{
				Events: []*eventv1alpha1.Event{testPublishedEvent(
					fmt.Sprintf("probe-%d", published.Add(1)),
				)},
			}),
		)
		return err
	}

	for name, call := range map[string]func(creds) error{
		"DatabaseService.ListSnapshots": listSnapshots,
		"LifecycleService.GetStatus":    getStatus,
		"EventService.Publish":          publish,
		"EventService.PublishBatch":     publishBatch,
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, connect.CodeUnauthenticated,
				connect.CodeOf(call(anonymous)))
			require.NoError(t, call(admin))
			require.NoError(t, call(renewed),
				"a renewed certificate with the same name is admitted")
			require.Equal(t, connect.CodePermissionDenied,
				connect.CodeOf(call(spoof)),
				"a subject with more than the common name is denied")
			require.Equal(t, connect.CodePermissionDenied,
				connect.CodeOf(call(creds{noEKUCert, noEKUKey})),
				"a certificate without explicit client-auth EKU is denied")
			require.Equal(t, connect.CodePermissionDenied,
				connect.CodeOf(call(creds{anyEKUCert, anyEKUKey})),
				"ExtKeyUsageAny alone is denied")
			require.Equal(t, connect.CodePermissionDenied,
				connect.CodeOf(call(other)))
			// The handshake may reject the chain, or the client may go on
			// without presenting it and be treated as anonymous.
			require.Error(t, call(creds{foreignCert, foreignKey}))
		})
	}

	t.Run("ArchiveService stays anonymous", func(t *testing.T) {
		_, err := archiveconnect.NewArchiveServiceClient(
			mtlsHTTPClient(t, "", ""), url,
		).FetchBlock(
			t.Context(),
			connect.NewRequest(&archivev1alpha1.FetchBlockRequest{}),
		)
		// The handler itself answers: an empty request is invalid.
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err), err)
	})

	t.Run("EventService schema calls stay anonymous", func(t *testing.T) {
		client := eventconnect.NewEventServiceClient(
			mtlsHTTPClient(t, "", ""), url,
		)
		_, err := client.ListEventTypes(
			t.Context(),
			connect.NewRequest(&eventv1alpha1.ListEventTypesRequest{}),
		)
		require.NoError(t, err)
		_, err = client.GetEventSchema(
			t.Context(),
			connect.NewRequest(&eventv1alpha1.GetEventSchemaRequest{
				EventType: eventtype.PeerChurn,
			}),
		)
		require.NoError(t, err)
	})

	t.Run("EventService subscriptions stay anonymous", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		received := make(chan *eventv1alpha1.Event, 1)
		failed := make(chan error, 1)
		subscriber := eventconnect.NewEventServiceClient(
			mtlsHTTPClient(t, "", ""), url,
		)
		publisher := eventconnect.NewEventServiceClient(
			mtlsHTTPClient(t, adminCert, adminKey), url,
		)
		go func() {
			stream, err := subscriber.Subscribe(ctx, connect.NewRequest(
				&eventv1alpha1.SubscribeRequest{
					Filter: &eventv1alpha1.EventFilter{
						EventTypes: []string{eventtype.PeerChurn},
					},
				},
			))
			if err != nil {
				failed <- err
				return
			}
			if !stream.Receive() {
				failed <- stream.Err()
				return
			}
			received <- stream.Msg().GetEvent()
		}()
		// The subscription sees events published after it registers, which
		// the client cannot observe, so publish until one arrives. The
		// condition runs on its own goroutine, so it only records outcomes.
		var got *eventv1alpha1.Event
		var subscribeErr, publishErr error
		require.Eventually(t, func() bool {
			select {
			case subscribeErr = <-failed:
				return true
			case got = <-received:
				return true
			default:
			}
			_, publishErr = publisher.Publish(ctx, connect.NewRequest(
				&eventv1alpha1.PublishRequest{Event: testPublishedEvent(
					fmt.Sprintf("probe-%d", published.Add(1)),
				)},
			))
			return publishErr != nil
		}, testutil.AsyncWait, 10*time.Millisecond)
		require.NoError(t, subscribeErr, "anonymous Subscribe must be served")
		require.NoError(t, publishErr)
		require.NotNil(t, got)
		require.Equal(t, "node-b", got.GetOriginNodeId())
	})
}

// TestUnconfiguredEventPublishStaysAnonymous pins the default: with
// publishing on and no publish principals, an anonymous caller reaches the
// Publish handler over plaintext HTTP.
func TestUnconfiguredEventPublishStaysAnonymous(t *testing.T) {
	t.Parallel()

	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	b, err := NewBark(BarkConfig{
		DB:                  newTestDB(t),
		EventBus:            bus,
		EventPublishEnabled: true,
		EventNodeID:         "node-a",
		Host:                "127.0.0.1",
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() { _ = b.Stop(context.Background()) })

	_, err = eventconnect.NewEventServiceClient(
		testutil.NewHTTPClient(t), "http://"+b.Addr(),
	).Publish(t.Context(), connect.NewRequest(&eventv1alpha1.PublishRequest{
		Event: testPublishedEvent("anonymous"),
	}))
	require.NoError(t, err)
}

// servedServerCertificate opens a new TLS connection to addr and returns the
// server's leaf certificate and the negotiated protocol.
func servedServerCertificate(t *testing.T, addr string) ([]byte, string) {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec // test-only, throwaway server cert
		NextProtos:         []string{"h2", "http/1.1"},
	})
	require.NoError(t, err)
	defer conn.Close()
	state := conn.ConnectionState()
	require.NotEmpty(t, state.PeerCertificates)
	return state.PeerCertificates[0].Raw, state.NegotiatedProtocol
}

// TestBarkReloadsServerCertificateAndClientCABundle rotates every TLS file
// of a running Bark, with no restart: the server certificate, and the client
// CA bundle through a [oldCA, newCA] overlap to the new CA alone. Clients of
// each CA are served exactly while their CA is in the bundle, writes that do
// not load leave the previous files in service, and HTTP/2 survives.
func TestBarkReloadsServerCertificateAndClientCABundle(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	caPath := filepath.Join(dir, "ca.crt")
	cert1, key1 := writeTestTLSCertKey(t)
	cert2, key2 := writeTestTLSCertKey(t)
	cert3, key3 := writeTestTLSCertKey(t)
	replaceTestFile(t, certPath, readTestFile(t, cert1))
	replaceTestFile(t, keyPath, readTestFile(t, key1))
	oldCA, oldCAKey, oldCAPath := writeTestCA(t)
	newCA, newCAKey, newCAPath := writeTestCA(t)
	replaceTestFile(t, caPath, readTestFile(t, oldCAPath))
	adminSubject := pkix.Name{CommonName: "operator-admin"}
	oldCert, oldKey := writeTestClientCertSubject(
		t, oldCA, oldCAKey, adminSubject,
	)
	newCert, newKey := writeTestClientCertSubject(
		t, newCA, newCAKey, adminSubject,
	)

	b, err := NewBark(BarkConfig{
		DB:                        newTestDB(t),
		Lifecycle:                 newTestLifecycleService(t),
		SnapshotDir:               t.TempDir(),
		Host:                      "127.0.0.1",
		TlsCertFilePath:           certPath,
		TlsKeyFilePath:            keyPath,
		TlsClientCAFilePath:       caPath,
		OperatorClientCommonNames: []string{"operator-admin"},
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() { _ = b.Stop(context.Background()) })
	addr := b.Addr()

	listSnapshots := func(client *http.Client) error {
		_, err := databaseconnect.NewDatabaseServiceClient(
			client, "https://"+addr,
		).ListSnapshots(
			t.Context(),
			connect.NewRequest(&databasev1alpha1.ListSnapshotsRequest{}),
		)
		return err
	}
	// Each call uses a new client, so a new connection and handshake.
	call := func(certPath, keyPath string) error {
		return listSnapshots(mtlsHTTPClient(t, certPath, keyPath))
	}
	serves := func(certPath, keyPath string) {
		t.Helper()
		served, proto := servedServerCertificate(t, addr)
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		require.NoError(t, err)
		require.True(t, bytes.Equal(cert.Certificate[0], served),
			"unexpected server certificate")
		require.Equal(t, "h2", proto)
	}

	serves(cert1, key1)
	require.NoError(t, call(oldCert, oldKey))
	require.Error(t, call(newCert, newKey))

	// A client of the old CA keeps a session ticket from this point.
	sessions := tls.NewLRUClientSessionCache(4)
	resuming := func() *http.Client {
		client := mtlsHTTPClient(t, oldCert, oldKey)
		transport, ok := client.Transport.(*http.Transport)
		require.True(t, ok)
		transport.TLSClientConfig.ClientSessionCache = sessions
		return client
	}
	require.NoError(t, listSnapshots(resuming()))

	// Overlap: both CAs are trusted.
	replaceTestFile(t, caPath, append(
		readTestFile(t, oldCAPath), readTestFile(t, newCAPath)...,
	))
	require.NoError(t, call(oldCert, oldKey))
	require.NoError(t, call(newCert, newKey))

	// The server certificate is renewed.
	replaceTestFile(t, certPath, readTestFile(t, cert2))
	replaceTestFile(t, keyPath, readTestFile(t, key2))
	serves(cert2, key2)
	require.NoError(t, call(newCert, newKey))

	// Writes that do not load leave the previous files in service: a CA
	// bundle cut short (either malformed DER or an unterminated PEM block),
	// and a certificate that lands before its key.
	overlapBundle := readTestFile(t, caPath)
	replaceTestFile(t, caPath, append(
		append([]byte{}, overlapBundle...),
		pem.EncodeToMemory(&pem.Block{
			Type: "CERTIFICATE", Bytes: []byte("truncated"),
		})...,
	))
	require.NoError(t, call(oldCert, oldKey))
	require.NoError(t, call(newCert, newKey))
	replaceTestFile(t, caPath, append(
		append([]byte{}, overlapBundle...),
		[]byte("-----BEGIN CERTIFICATE-----\nMIIB")...,
	))
	require.NoError(t, call(oldCert, oldKey))
	require.NoError(t, call(newCert, newKey))
	replaceTestFile(t, certPath, readTestFile(t, cert3))
	serves(cert2, key2)
	replaceTestFile(t, keyPath, readTestFile(t, key3))
	serves(cert3, key3)

	// The old CA leaves the bundle: its clients are no longer verified,
	// including one resuming a session from before, and the new CA's are.
	replaceTestFile(t, caPath, readTestFile(t, newCAPath))
	require.Error(t, call(oldCert, oldKey))
	require.Error(t, listSnapshots(resuming()))
	require.NoError(t, call(newCert, newKey))

	_, err = archiveconnect.NewArchiveServiceClient(
		mtlsHTTPClient(t, "", ""), "https://"+addr,
	).FetchBlock(
		t.Context(),
		connect.NewRequest(&archivev1alpha1.FetchBlockRequest{}),
	)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err), err)
}
