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

package ledger

import (
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ErrRegisteredDepositMissing reports a registered stake account, stake pool
// or DRep whose deposit the ledger state does not hold. The reference ledger
// keeps a non-optional deposit for each of them, so the state is incomplete
// rather than the deposit being zero: a read fails instead of answering zero,
// which would refund or report an amount that was never paid. State written
// before deposits were recorded for every registration is rebuilt by
// resyncing the database.
var ErrRegisteredDepositMissing = errors.New(
	"registered entity has no recorded deposit; the ledger state is incomplete and the database must be resynced",
)

func registeredDepositMissing(kind string, id []byte) error {
	return fmt.Errorf("%w: %s %x", ErrRegisteredDepositMissing, kind, id)
}

// certificateCarriesDeposit reports whether the certificate registers an
// entity whose deposit the era's certificate-deposit function computes.
func certificateCarriesDeposit(cert lcommon.Certificate) bool {
	switch cert.(type) {
	case *lcommon.PoolRegistrationCertificate,
		*lcommon.StakeRegistrationCertificate,
		*lcommon.RegistrationCertificate,
		*lcommon.RegistrationDrepCertificate,
		*lcommon.StakeRegistrationDelegationCertificate,
		*lcommon.StakeVoteRegistrationDelegationCertificate,
		*lcommon.VoteRegistrationDelegationCertificate:
		return true
	default:
		return false
	}
}

// requireCertificateDeposit fails a registration certificate that has no
// deposit although the ledger's era charges one, so the set never records a
// registered entity without it. The deposit is computed with the ledger's own
// era and parameters, which agree, so a missing one means the parameters are
// absent or not of the ledger's era rather than a block of an earlier era.
func requireCertificateDeposit(
	cert lcommon.Certificate,
	ledgerEraId uint,
	deposit *uint64,
) error {
	if deposit != nil || !certificateCarriesDeposit(cert) {
		return nil
	}
	era := eras.GetEraById(ledgerEraId)
	if era == nil || era.CertDepositFunc == nil {
		return nil
	}
	return fmt.Errorf(
		"%w: certificate %T has no deposit under the ledger era's parameters",
		ErrRegisteredDepositMissing, cert,
	)
}
