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
	"encoding/asn1"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"connectrpc.com/connect"
	eventconnect "github.com/blinklabs-io/bark/proto/v1alpha1/event/eventv1alpha1connect"
	"github.com/blinklabs-io/dingo/internal/tlsutil"
)

// Bark's database and lifecycle services restore, truncate, stop and restart
// the node, and EventService's Publish and PublishBatch write into its event
// stream. By default they serve anonymous callers like every other Bark
// service. An operator who lists client certificate fingerprints or client
// common names for one of them opts it into mutual TLS: every call to it then
// needs a client certificate that the configured client CA verified, and
// either its fingerprint is listed or its common name is listed, its subject
// holds nothing but that common name, and its extended key usage explicitly
// includes client authentication.
//
// The CA alone never authorizes a caller: trusting it would admit every
// certificate it ever issued, which for a public CA is everyone. A common name
// list is meant for a private CA that issues certificates to the operator's
// own clients, so their certificates can be renewed (new key, new
// fingerprint) without editing the node's configuration. Requiring the
// subject to be the common name alone keeps a certificate issued for some
// other purpose, which carries an organization or other attributes, from
// passing for an operator that happens to share its common name. A
// fingerprint pins one exact certificate, whatever its subject.
//
// The listener asks every client for a certificate and verifies one that is
// presented, but only an opted-in service requires it: ArchiveService,
// EventService's subscriptions and schema calls, health and reflection accept
// a client that presents none.

// peerIdentity is what peerCertContextMiddleware records about the client
// certificate of a request.
type peerIdentity struct {
	Verified    bool
	CommonName  string
	Fingerprint string
	// CNOnlySubject reports that the subject is a single, non-empty common
	// name and no other attribute.
	CNOnlySubject bool
	// ClientAuthEKU reports that the leaf certificate's extended key usage
	// explicitly includes x509.ExtKeyUsageClientAuth.
	ClientAuthEKU bool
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

// oidCommonName is the X.520 commonName attribute type.
var oidCommonName = asn1.ObjectIdentifier{2, 5, 4, 3}

// cnOnlySubject reports whether cert's subject is one non-empty common name
// and nothing else. Subject.Names holds every attribute of the subject,
// including those pkix.Name has no field for (domain components, user IDs,
// email addresses), so checking it covers attributes the named fields miss.
func cnOnlySubject(cert *x509.Certificate) bool {
	names := cert.Subject.Names
	return cert.Subject.CommonName != "" &&
		len(names) == 1 &&
		names[0].Type.Equal(oidCommonName)
}

// peerCertContextMiddleware records the client certificate of each request
// for the interceptors, which run after Connect, gRPC and gRPC-Web routing.
// It reads VerifiedChains, not PeerCertificates: the latter holds whatever
// the client sent, while the former is set only for a chain that verified
// against the client CA for client authentication. A client that does not
// present its certificate is recorded as anonymous.
func peerCertContextMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var id peerIdentity
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 &&
			len(r.TLS.VerifiedChains[0]) > 0 {
			leaf := r.TLS.VerifiedChains[0][0]
			id = peerIdentity{
				Verified:      true,
				CommonName:    leaf.Subject.CommonName,
				Fingerprint:   certFingerprint(leaf),
				CNOnlySubject: cnOnlySubject(leaf),
				ClientAuthEKU: slices.Contains(
					leaf.ExtKeyUsage, x509.ExtKeyUsageClientAuth,
				),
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

var errClientSubjectNotCNOnly = errors.New(
	"the client certificate's subject must be its common name alone",
)

var errClientMissingClientAuthEKU = errors.New(
	"the client certificate must explicitly allow client authentication",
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

// normalizeOperatorClientCommonNames trims each common name and refuses an
// empty one, which would otherwise match no certificate and read as if it
// authorized something. Names are compared exactly, case included.
func normalizeOperatorClientCommonNames(
	values []string,
) (map[string]struct{}, error) {
	ret := make(map[string]struct{}, len(values))
	for _, value := range values {
		name := strings.TrimSpace(value)
		if name == "" {
			return nil, errors.New("a client common name is empty")
		}
		ret[name] = struct{}{}
	}
	return ret, nil
}

// loadClientCAPool reads the PEM bundle of CAs that may sign client
// certificates, failing on any block that is not a parseable certificate.
func loadClientCAPool(path string) (*x509.CertPool, error) {
	return tlsutil.LoadCertPool(path)
}

// pinnedClientCertInterceptor admits a call only from a verified client
// certificate whose fingerprint is pinned, or whose common name is listed in
// commonNames and whose subject is that common name alone.
type pinnedClientCertInterceptor struct {
	logger      *slog.Logger
	pinned      map[string]struct{}
	commonNames map[string]struct{}
	// procedures, when non-nil, limits the check to these procedures; every
	// other procedure of the service is served as before.
	procedures map[string]struct{}
}

func (i *pinnedClientCertInterceptor) authorize(
	ctx context.Context,
	procedure string,
) error {
	if i.procedures != nil {
		if _, guarded := i.procedures[procedure]; !guarded {
			return nil
		}
	}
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
	authorizedBy := ""
	if _, ok := i.pinned[id.Fingerprint]; ok {
		authorizedBy = "fingerprint"
	} else if _, ok := i.commonNames[id.CommonName]; ok {
		if !id.CNOnlySubject {
			i.logger.Warn(
				"rejected bark RPC from a client certificate whose subject "+
					"holds more than its common name",
				"component", "bark",
				"procedure", procedure,
				"client_cn", id.CommonName,
				"client_cert_fingerprint", id.Fingerprint,
			)
			return connect.NewError(
				connect.CodePermissionDenied,
				errClientSubjectNotCNOnly,
			)
		}
		if !id.ClientAuthEKU {
			i.logger.Warn(
				"rejected bark RPC from a client certificate without "+
					"explicit client-auth extended key usage",
				"component", "bark",
				"procedure", procedure,
				"client_cn", id.CommonName,
				"client_cert_fingerprint", id.Fingerprint,
			)
			return connect.NewError(
				connect.CodePermissionDenied,
				errClientMissingClientAuthEKU,
			)
		}
		authorizedBy = "common_name"
	}
	if authorizedBy == "" {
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
		"authorized_by", authorizedBy,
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

// normalizeOperatorPrincipals normalizes one service's fingerprint and
// common name lists; what names the service in errors.
func normalizeOperatorPrincipals(
	what string,
	fingerprints, commonNames []string,
) (fps, cns map[string]struct{}, err error) {
	fps, err = normalizeOperatorCertificateFingerprints(fingerprints)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"bark: invalid %s certificate fingerprint: %w", what, err,
		)
	}
	cns, err = normalizeOperatorClientCommonNames(commonNames)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"bark: invalid %s client common name: %w", what, err,
		)
	}
	return fps, cns, nil
}

// eventPublishProcedures are the EventService calls the event publish
// principals guard. Subscriptions and the schema calls stay open.
var eventPublishProcedures = map[string]struct{}{
	eventconnect.EventServicePublishProcedure:      {},
	eventconnect.EventServicePublishBatchProcedure: {},
}

// pinsDatabaseService, pinsLifecycleService and pinsEventPublish report
// whether the operator opted the mounted service into client certificates.
func (b *Bark) pinsDatabaseService() bool {
	return b.config.Lifecycle != nil &&
		(len(b.operatorFingerprints) > 0 || len(b.operatorCommonNames) > 0)
}

func (b *Bark) pinsLifecycleService() bool {
	return b.config.Node != nil &&
		(len(b.lifecycleOperatorFingerprints) > 0 ||
			len(b.lifecycleOperatorCommonNames) > 0)
}

func (b *Bark) pinsEventPublish() bool {
	return b.config.EventBus != nil && b.config.EventPublishEnabled &&
		(len(b.eventPublishOperatorFingerprints) > 0 ||
			len(b.eventPublishOperatorCommonNames) > 0)
}

// checkPinnedClientCertTLS reports a setting that client certificate
// authorization needs and the operator left out. A service that lists
// principals needs the server key pair and an explicitly configured client
// CA: without one, nothing would verify the certificate, and the system roots
// are never used in its place. Nothing is required of a node that lists no
// principal: its services stay anonymous.
func (b *Bark) checkPinnedClientCertTLS() error {
	if !b.pinsDatabaseService() && !b.pinsLifecycleService() &&
		!b.pinsEventPublish() {
		return nil
	}
	if b.config.TlsCertFilePath == "" || b.config.TlsKeyFilePath == "" {
		return errors.New(
			"bark: TlsCertFilePath and TlsKeyFilePath are required when " +
				"operator certificate fingerprints or client common names " +
				"are set",
		)
	}
	if b.config.TlsClientCAFilePath == "" {
		return errors.New(
			"bark: TlsClientCAFilePath is required when operator " +
				"certificate fingerprints or client common names are set",
		)
	}
	return nil
}

// pinnedClientCertOptions returns the handler options that admit only the
// pinned fingerprints and listed common names, limited to procedures when it
// is non-nil, or none when both lists are empty.
func (b *Bark) pinnedClientCertOptions(
	pinned, commonNames, procedures map[string]struct{},
) []connect.HandlerOption {
	if len(pinned) == 0 && len(commonNames) == 0 {
		return nil
	}
	return []connect.HandlerOption{
		connect.WithInterceptors(&pinnedClientCertInterceptor{
			logger:      b.config.Logger,
			pinned:      pinned,
			commonNames: commonNames,
			procedures:  procedures,
		}),
	}
}
