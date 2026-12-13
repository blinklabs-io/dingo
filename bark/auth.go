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
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"connectrpc.com/connect"
)

// Bark's database and lifecycle services restore, truncate, stop and restart
// the node. By default they serve anonymous callers like every other Bark
// service. An operator who lists client certificate fingerprints for one of
// them opts that service into mutual TLS: every call to it then needs a
// client certificate that the configured client CA verified and whose
// fingerprint is listed. The CA alone never authorizes a caller: trusting it
// would admit every certificate it ever issued, which for a public CA is
// everyone. The listener asks every client for a certificate and verifies one
// that is presented, but only an opted-in service requires it: ArchiveService,
// EventService, health and reflection accept a client that presents none.

// peerIdentity is what peerCertContextMiddleware records about the client
// certificate of a request.
type peerIdentity struct {
	Verified    bool
	CommonName  string
	Fingerprint string
}

type peerIdentityContextKey struct{}

func withPeerIdentity(ctx context.Context, id peerIdentity) context.Context {
	return context.WithValue(ctx, peerIdentityContextKey{}, id)
}

// peerIdentityFromContext returns the identity peerCertContextMiddleware
// recorded, or the zero value (not verified) when it never ran.
func peerIdentityFromContext(ctx context.Context) peerIdentity {
	id, _ := ctx.Value(peerIdentityContextKey{}).(peerIdentity)
	return id
}

// certFingerprint is the hex SHA-256 of the certificate's DER bytes.
func certFingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:])
}

// peerCertContextMiddleware records the client certificate of each request
// for the interceptors, which run after Connect, gRPC and gRPC-Web routing.
// It reads VerifiedChains, not PeerCertificates: the latter holds whatever
// the client sent, while the former is set only for a chain that verified
// against the client CA. A client that does not present its certificate is
// recorded as anonymous.
func peerCertContextMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var id peerIdentity
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 &&
			len(r.TLS.VerifiedChains[0]) > 0 {
			leaf := r.TLS.VerifiedChains[0][0]
			id = peerIdentity{
				Verified:    true,
				CommonName:  leaf.Subject.CommonName,
				Fingerprint: certFingerprint(leaf),
			}
		}
		next.ServeHTTP(w, r.WithContext(withPeerIdentity(r.Context(), id)))
	})
}

var errAnonymousPrivilegedCall = errors.New(
	"this bark service requires a verified client certificate",
)

var errUnpinnedClientCertificate = errors.New(
	"the client certificate is not pinned for this bark service",
)

// normalizeOperatorCertificateFingerprints accepts hex SHA-256 fingerprints
// in either case, with or without colons, and returns them in lowercase hex.
func normalizeOperatorCertificateFingerprints(
	values []string,
) (map[string]struct{}, error) {
	ret := make(map[string]struct{}, len(values))
	for _, value := range values {
		normalized := strings.ReplaceAll(strings.TrimSpace(value), ":", "")
		decoded, err := hex.DecodeString(normalized)
		if err != nil {
			return nil, fmt.Errorf("%q is not hexadecimal: %w", value, err)
		}
		if len(decoded) != sha256.Size {
			return nil, fmt.Errorf(
				"%q decodes to %d bytes, expected %d",
				value,
				len(decoded),
				sha256.Size,
			)
		}
		ret[hex.EncodeToString(decoded)] = struct{}{}
	}
	return ret, nil
}

// loadClientCAPool reads the PEM bundle of CAs that may sign client
// certificates.
func loadClientCAPool(path string) (*x509.CertPool, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// Parse every block rather than AppendCertsFromPEM, which skips a block
	// it cannot parse: a CA dropped that way would fail its clients' handshakes
	// with nothing reported at startup.
	pool := x509.NewCertPool()
	count := 0
	for rest := pemBytes; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf(
				"%s holds a %q block; only certificates are allowed",
				path, block.Type,
			)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%s: certificate %d: %w", path, count+1, err)
		}
		pool.AddCert(cert)
		count++
	}
	if count == 0 {
		return nil, fmt.Errorf("%s holds no PEM certificate", path)
	}
	return pool, nil
}

// pinnedClientCertInterceptor admits a call only from a verified client
// certificate whose fingerprint is pinned.
type pinnedClientCertInterceptor struct {
	logger *slog.Logger
	pinned map[string]struct{}
}

func (i *pinnedClientCertInterceptor) authorize(
	ctx context.Context,
	procedure string,
) error {
	id := peerIdentityFromContext(ctx)
	if !id.Verified {
		i.logger.Warn(
			"rejected bark RPC without a verified client certificate",
			"component", "bark",
			"procedure", procedure,
		)
		return connect.NewError(
			connect.CodeUnauthenticated,
			errAnonymousPrivilegedCall,
		)
	}
	if _, ok := i.pinned[id.Fingerprint]; !ok {
		i.logger.Warn(
			"rejected bark RPC from an unpinned client certificate",
			"component", "bark",
			"procedure", procedure,
			"client_cn", id.CommonName,
			"client_cert_fingerprint", id.Fingerprint,
		)
		return connect.NewError(
			connect.CodePermissionDenied,
			errUnpinnedClientCertificate,
		)
	}
	i.logger.Info(
		"bark RPC authorized",
		"component", "bark",
		"procedure", procedure,
		"client_cn", id.CommonName,
		"client_cert_fingerprint", id.Fingerprint,
	)
	return nil
}

func (i *pinnedClientCertInterceptor) WrapUnary(
	next connect.UnaryFunc,
) connect.UnaryFunc {
	return func(
		ctx context.Context,
		req connect.AnyRequest,
	) (connect.AnyResponse, error) {
		if err := i.authorize(ctx, req.Spec().Procedure); err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

func (i *pinnedClientCertInterceptor) WrapStreamingClient(
	next connect.StreamingClientFunc,
) connect.StreamingClientFunc {
	return next
}

func (i *pinnedClientCertInterceptor) WrapStreamingHandler(
	next connect.StreamingHandlerFunc,
) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		if err := i.authorize(ctx, conn.Spec().Procedure); err != nil {
			return err
		}
		return next(ctx, conn)
	}
}

// pinsDatabaseService and pinsLifecycleService report whether the operator
// opted the mounted service into pinned client certificates.
func (b *Bark) pinsDatabaseService() bool {
	return b.config.Lifecycle != nil && len(b.operatorFingerprints) > 0
}

func (b *Bark) pinsLifecycleService() bool {
	return b.config.Node != nil && len(b.lifecycleOperatorFingerprints) > 0
}

// checkPinnedClientCertTLS reports a setting that pinned client certificates
// need and the operator left out. Nothing is required of a node that pins no
// certificate: its services stay anonymous.
func (b *Bark) checkPinnedClientCertTLS() error {
	if !b.pinsDatabaseService() && !b.pinsLifecycleService() {
		return nil
	}
	if b.config.TlsCertFilePath == "" || b.config.TlsKeyFilePath == "" {
		return errors.New(
			"bark: TlsCertFilePath and TlsKeyFilePath are required when " +
				"operator certificate fingerprints are set",
		)
	}
	if b.config.TlsClientCAFilePath == "" {
		return errors.New(
			"bark: TlsClientCAFilePath is required when operator " +
				"certificate fingerprints are set",
		)
	}
	return nil
}

// pinnedClientCertOptions returns the handler options that enforce pinned
// client certificates, or none when the operator pinned no certificate.
func (b *Bark) pinnedClientCertOptions(
	pinned map[string]struct{},
) []connect.HandlerOption {
	if len(pinned) == 0 {
		return nil
	}
	return []connect.HandlerOption{
		connect.WithInterceptors(&pinnedClientCertInterceptor{
			logger: b.config.Logger,
			pinned: pinned,
		}),
	}
}
