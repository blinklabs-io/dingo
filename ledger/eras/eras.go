// Copyright 2024 Blink Labs Software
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

package eras

import (
	"encoding/binary"
	"errors"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// praosVRFNonceValue computes the nonce contribution from a Praos
// (Babbage/Conway) block's VRF output. In Praos, the VRF output
// is NOT used raw — it goes through domain separation and double
// hashing matching the Haskell vrfNonceValue function:
//
//	hashVRF SVRFNonce cert = blake2b_256("N" || rawVrfOutput)
//	vrfNonceValue = blake2b_256(hashVRF result)
//
// This differs from TPraos (Shelley–Alonzo) which uses the raw
// 64-byte NonceVrf output directly via coerce.
//
// Ref: Ouroboros.Consensus.Protocol.Praos.VRF (vrfNonceValue, hashVRF)
func praosVRFNonceValue(vrfOutput []byte) []byte {
	// Step 1: range extension with domain separator "N"
	tagged := make([]byte, 1+len(vrfOutput))
	tagged[0] = 'N'
	copy(tagged[1:], vrfOutput)
	rangeExtended := lcommon.Blake2b256Hash(tagged)
	// Step 2: nonce generation
	nonceValue := lcommon.Blake2b256Hash(rangeExtended.Bytes())
	return nonceValue.Bytes()
}

// vrfFreeNonceDomain separates the VRF-free nonce contribution from every
// other hash in the protocol.
const vrfFreeNonceDomain = "dingo/tachys-vrffree-nonce/v1"

// praosNonceContribution returns the nonce contribution of a Praos block.
//
// A header with a VRF output contributes the Praos value derived from it. A
// header with none is a VRF-free header, whose leader schedule is public:
// it contributes a hash of its slot, which is the only thing the chain fixes
// about the block. The rolling nonce is then a function of the slots that
// have blocks, and carries no entropy beyond that. Validation decides which
// headers a network accepts, and a network that requires a VRF certificate
// never accepts an empty one, so the two cases do not mix on one chain.
func praosNonceContribution(slot uint64, vrfOutput []byte) []byte {
	if len(vrfOutput) != 0 {
		return praosVRFNonceValue(vrfOutput)
	}
	input := make([]byte, 0, len(vrfFreeNonceDomain)+8)
	input = append(input, vrfFreeNonceDomain...)
	input = binary.BigEndian.AppendUint64(input, slot)
	return lcommon.Blake2b256Hash(input).Bytes()
}

var ErrIncompatibleProtocolParams = errors.New("pparams are not expected type")

// ErrNilLedgerState is returned when a transaction is validated without the
// ledger state its rules read.
var ErrNilLedgerState = errors.New("transaction validation has no ledger state")

// ErrNoCostModelForPlutusV2 is returned when a transaction's PlutusV2
// redeemer is evaluated against HardForkBabbage's fabricated cost model
// rather than real governance/protocol-update data.
// Real cardano-ledger rejects such a transaction outright, at the UTXOW
// level, before any script evaluation runs: the formal rule "languages txw
// ⊆ dom(costmdls pp)" (eras/alonzo/impl/src/Cardano/Ledger/Alonzo/Rules/Utxow.hs,
// eras/babbage/impl/src/Cardano/Ledger/Babbage/Rules/Utxow.hs, both in
// IntersectMBO/cardano-ledger) is checked unconditionally against the
// languages the transaction's witnesses actually use, raising `NoCostModel`
// (Cardano.Ledger.Alonzo.Plutus.Context.CollectError) when a used language
// has no entry in the current protocol parameters' cost-models map at all.
// On a real network during the pre-update gap, PlutusV2 genuinely has no
// entry in that map, so this is not a hypothetical: a real
// IntersectMBO/cardano-node bug report shows exactly this rejection reachable
// in practice, and cardano-ledger's own Conway conformance suite
// (Test.Cardano.Ledger.Conway.Imp.UtxosSpec) has the identical-shaped test for
// PlutusV3 at the Conway boundary. Dingo's HardForkBabbage instead fabricates a
// value specifically so CostModels[1] is never genuinely absent (needed for
// eras.DefaultPlutusV2CostModel's own internal-validation-continuity purpose),
// so a literal "is the language a map key" check would never fire here -- the
// equivalent condition is "is the entry still the fabricated one", tracked as
// LedgerState.syntheticV2CostModel and reachable from era-package validation
// code via syntheticV2CostModelReporter.
var ErrNoCostModelForPlutusV2 = errors.New(
	"no cost model for PlutusV2 script (still HardForkBabbage's synthetic default)",
)

// syntheticV2CostModelReporter is implemented by ledger.LedgerView
// (ledger/view.go's SyntheticV2CostModelInEffect), declared locally here to
// avoid a package cycle: this package cannot import ledger, which already
// imports this package. Every ValidateTxFunc/EvaluateTxFunc caller in
// ledger/state.go always passes a *ledger.LedgerView as the
// lcommon.LedgerState argument, so the type assertion below succeeds in
// practice; a caller passing some other lcommon.LedgerState implementation
// (e.g. a test-only stub) simply skips this check, which is safe -- it does
// not itself validate anything else this check depends on.
type syntheticV2CostModelReporter interface {
	SyntheticV2CostModelInEffect() bool
}

// syntheticV2CostModelInEffect reports whether ls (the lcommon.LedgerState
// passed into a ValidateTxFunc/EvaluateTxFunc implementation) reports that
// the current PlutusV2 cost model is still HardForkBabbage's fabricated
// default. See syntheticV2CostModelReporter and ErrNoCostModelForPlutusV2.
func syntheticV2CostModelInEffect(ls lcommon.LedgerState) bool {
	reporter, ok := stateCapability[syntheticV2CostModelReporter](ls)
	return ok && reporter.SyntheticV2CostModelInEffect()
}

// paramUpdateHasPlutusV2CostModel reports whether a decoded protocol-
// parameter update's CostModels map explicitly specifies a PlutusV2 cost
// model (key 1). Shared by every era's EraDesc.ParamUpdateHasPlutusV2CostModelFunc
// implementation.
func paramUpdateHasPlutusV2CostModel(costModels map[uint][]int64) bool {
	_, ok := costModels[1]
	return ok
}

type EraDesc struct {
	DecodePParamsFunc       func([]byte) (lcommon.ProtocolParameters, error)
	DecodePParamsUpdateFunc func([]byte) (any, error)
	PParamsUpdateFunc       func(lcommon.ProtocolParameters, any) (lcommon.ProtocolParameters, error)
	// ParamUpdateHasPlutusV2CostModelFunc reports whether a decoded
	// DecodePParamsUpdateFunc value (the enacted update itself, not the
	// merged result) explicitly specifies a PlutusV2 cost model (map key
	// 1). This is the pre-Conway equivalent of
	// governance.EnactmentResult.PlutusV2CostModelWritten, used by
	// database.ComputeAndApplyPParamUpdates: on a network that forks into
	// Babbage before receiving a real PlutusV2 cost model, that model can
	// arrive through this classic Shelley-style update system rather than
	// CIP-1694 governance (as it did on real mainnet, well before Conway
	// governance existed), and that path needs the same real-write
	// provenance signal EnactProposal provides for Conway/Dijkstra --
	// comparing the merged result's value before and after is unsound for
	// the same reason it is there.
	// nil for eras with no CostModels concept at all (Byron, Shelley,
	// Allegra, Mary).
	ParamUpdateHasPlutusV2CostModelFunc func(any) bool
	HardForkFunc                        func(*cardano.CardanoNodeConfig, lcommon.ProtocolParameters) (lcommon.ProtocolParameters, error)
	EpochLengthFunc                     func(*cardano.CardanoNodeConfig) (uint, uint, error)
	CalculateEtaVFunc                   func(*cardano.CardanoNodeConfig, []byte, ledger.Block) ([]byte, error)
	CertDepositFunc                     func(lcommon.Certificate, lcommon.ProtocolParameters) (uint64, error)
	ValidateTxFunc                      func(lcommon.Transaction, uint64, lcommon.LedgerState, lcommon.ProtocolParameters) error
	EvaluateTxFunc                      func(lcommon.Transaction, lcommon.LedgerState, lcommon.ProtocolParameters) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error)
	Name                                string
	Id                                  uint
	// MinMajorVersion and MaxMajorVersion are the inclusive protocol-major
	// version range covered by this era. Adjacent eras must meet without
	// gap or overlap (cur.MinMajorVersion == prev.MaxMajorVersion + 1).
	MinMajorVersion uint
	MaxMajorVersion uint
}

var Eras = []EraDesc{
	ByronEraDesc,
	ShelleyEraDesc,
	AllegraEraDesc,
	MaryEraDesc,
	AlonzoEraDesc,
	BabbageEraDesc,
	ConwayEraDesc,
}

var ErasWithDijkstra = []EraDesc{
	ByronEraDesc,
	ShelleyEraDesc,
	AllegraEraDesc,
	MaryEraDesc,
	AlonzoEraDesc,
	BabbageEraDesc,
	ConwayEraDesc,
	DijkstraEraDesc,
}

// ActiveEras returns the era table for a runtime configuration. Dijkstra is
// experimental and intentionally excluded from the package-level default table.
func ActiveEras(enableDijkstra bool) []EraDesc {
	if enableDijkstra {
		return ErasWithDijkstra
	}
	return Eras
}

// EraForVersionIn finds the descriptor whose inclusive major version range
// contains majorVersion. It returns nil and false when no era matches.
func EraForVersionIn(
	eraList []EraDesc,
	majorVersion uint,
) (*EraDesc, bool) {
	for i := range eraList {
		if majorVersion >= eraList[i].MinMajorVersion &&
			majorVersion <= eraList[i].MaxMajorVersion {
			return &eraList[i], true
		}
	}
	return nil, false
}

// GetEraById returns the descriptor for any era known to this build. Runtime
// active-era checks should use GetEraByIdIn with ActiveEras.
func GetEraById(eraId uint) *EraDesc {
	return GetEraByIdIn(ErasWithDijkstra, eraId)
}

func GetEraByIdIn(eraList []EraDesc, eraId uint) *EraDesc {
	for i := range eraList {
		if eraList[i].Id == eraId {
			return &eraList[i]
		}
	}
	return nil
}

// IsCompatibleEraIn checks if a transaction era is valid
// for the current ledger era. Cardano allows transactions
// from the current era and the immediately previous era
// (era - 1) after a hard fork. The previous era is
// determined by the ordering of eraList, not by
// numeric ID arithmetic.
//
// Returns true if txEraId matches the ledgerEraId or if
// txEraId is the era immediately preceding ledgerEraId
// in the known era sequence. Returns false for unknown
// era IDs that don't match, future eras, or eras more
// than one step back.
func IsCompatibleEraIn(
	eraList []EraDesc,
	txEraId, ledgerEraId uint,
) bool {
	if txEraId == ledgerEraId {
		return true
	}
	// Find the ledger era's index in the Eras slice
	ledgerIdx := -1
	for i := range eraList {
		if eraList[i].Id == ledgerEraId {
			ledgerIdx = i
			break
		}
	}
	// Unknown ledger era: only exact match is valid
	// (already handled above)
	if ledgerIdx < 0 {
		return false
	}
	// Check if txEraId is the immediately previous era
	if ledgerIdx > 0 && eraList[ledgerIdx-1].Id == txEraId {
		return true
	}
	return false
}
