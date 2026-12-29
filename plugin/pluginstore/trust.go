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

package pluginstore

import (
	"fmt"
	"regexp"

	"github.com/sigstore/sigstore-go/pkg/verify"
)

const (
	// GitHubActionsIssuer is the OIDC issuer of GitHub Actions workflows,
	// which sign the first-party plugin releases.
	GitHubActionsIssuer = "https://token.actions.githubusercontent.com"

	// ReleaseSubjectPattern matches the identity of the dingo-plugins release
	// workflow running on a version tag.
	ReleaseSubjectPattern = `^https://github\.com/blinklabs-io/dingo-plugins/` +
		`\.github/workflows/release\.yml@refs/tags/v[0-9]+\.[0-9]+\.[0-9]+$`
)

// Identity is one signer a trust policy accepts: a certificate issuer and a
// pattern the certificate's subject alternative name must match in full.
type Identity struct {
	Issuer  string `yaml:"issuer"  json:"issuer"`
	Subject string `yaml:"subject" json:"subject"`
}

// TrustPolicy says whose signatures an install accepts.
type TrustPolicy struct {
	// Identities are the accepted signers. Empty selects DefaultIdentities.
	Identities []Identity `yaml:"identities"`
	// TrustedRoot is the path to a Sigstore trusted_root.json. Empty fetches
	// the public-good root over TUF, which needs network access.
	TrustedRoot string `yaml:"trustedRoot"`
}

// DefaultIdentities accepts only Blink Labs' release signing identity.
func DefaultIdentities() []Identity {
	return []Identity{{
		Issuer:  GitHubActionsIssuer,
		Subject: ReleaseSubjectPattern,
	}}
}

// EffectiveIdentities returns the configured identities, or the default when
// none are configured.
func (p TrustPolicy) EffectiveIdentities() []Identity {
	if len(p.Identities) == 0 {
		return DefaultIdentities()
	}
	return p.Identities
}

// Validate refuses an identity that cannot constrain a signer.
func (p TrustPolicy) Validate() error {
	for i, id := range p.Identities {
		if id.Issuer == "" || id.Subject == "" {
			return fmt.Errorf(
				"trust identity %d needs both an issuer and a subject", i,
			)
		}
		if _, err := regexp.Compile(id.Subject); err != nil {
			return fmt.Errorf(
				"trust identity %d subject is not a valid pattern: %w", i, err,
			)
		}
	}
	return nil
}

func (p TrustPolicy) certificateIdentities() ([]verify.CertificateIdentity, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	ids := p.EffectiveIdentities()
	out := make([]verify.CertificateIdentity, 0, len(ids))
	for _, id := range ids {
		// sigstore-go matches the pattern anywhere in the subject, so it
		// is anchored here to make "match in full" true.
		ci, err := verify.NewShortCertificateIdentity(
			id.Issuer, "", "", "^(?:"+id.Subject+")$",
		)
		if err != nil {
			return nil, fmt.Errorf("build trust identity: %w", err)
		}
		out = append(out, ci)
	}
	return out, nil
}
