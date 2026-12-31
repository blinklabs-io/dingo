// Copyright 2025 Blink Labs Software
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

// calculateCertificateDeposit calculates the certificate deposit using the
// era's certificate deposit function.
//
// eraId is the era whose parameters pparams are: the ledger's era, not the
// block's, because certificates are applied under the ledger's parameters
// and the block that opens an epoch can be of the era before it.
//
// A nil return reports that the deposit is *unknown*, which is not the same
// answer as a deposit of zero. The recorded value is what a later legacy stake
// deregistration is refunded at: gouroboros'
// UtxoValidateValueNotConservedUtxo reads it through
// lcommon.StakeCredentialDepositState and treats any non-nil value as
// authoritative, falling back to the current KeyDeposit only when the state
// reports absence. Reporting zero for an uncomputable deposit therefore
// refunds zero and fails value conservation on an otherwise valid
// transaction, whereas reporting absence falls back to KeyDeposit. Absence
// is reported for an era with no certificate-deposit function, which has no
// certificates, and for parameters that are not of eraId's type.
//
// A genuinely computed zero stays zero and must not be folded into the
// unknown case: config/cardano/devnet/shelley-genesis.json sets
// "keyDeposit": 0, so every stake registration on dingo's own devnet records
// an authoritative zero deposit.
func (ls *LedgerState) calculateCertificateDeposit(
	cert lcommon.Certificate,
	eraId uint,
	pparams lcommon.ProtocolParameters,
) (*uint64, error) {
	era := eras.GetEraById(eraId)
	if era == nil {
		return nil, fmt.Errorf("unknown era ID %d", eraId)
	}

	// If this era doesn't support certificates (like Byron), no deposit can be
	// computed. Report absence rather than zero.
	if era.CertDepositFunc == nil {
		return nil, nil
	}

	certDeposit, err := era.CertDepositFunc(cert, pparams)
	if err != nil {
		// Parameters of another era than eraId cannot price the certificate.
		// The deposit is unknown, not zero.
		if errors.Is(err, eras.ErrIncompatibleProtocolParams) {
			return nil, nil
		}
		return nil, err
	}

	return &certDeposit, nil
}
