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

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// shelleyGenesisMainnet/TestnetNetworkId are the two values cardano-
// ledger's NetworkId enum serializes into shelley-genesis.json's
// networkId field. BBODY's `netId == Mainnet` predicate reads the
// same field. Anything else is a configuration error and we refuse to
// guess in either direction.
const (
	shelleyGenesisMainnetNetworkId = "Mainnet"
	shelleyGenesisTestnetNetworkId = "Testnet"
)

type dijkstraHeaderProvider interface {
	DijkstraHeader() *dijkstra.DijkstraBlockHeader
}

func underlyingDijkstraHeader(
	header lcommon.BlockHeader,
) (*dijkstra.DijkstraBlockHeader, bool) {
	switch h := header.(type) {
	case *dijkstra.DijkstraBlockHeader:
		return h, h != nil
	case dijkstraHeaderProvider:
		ret := h.DijkstraHeader()
		return ret, ret != nil
	default:
		return nil, false
	}
}

func unwrapDijkstraHeader(header lcommon.BlockHeader) lcommon.BlockHeader {
	if h, ok := underlyingDijkstraHeader(header); ok {
		return h
	}
	return header
}

// errUnknownNetwork is returned when the network identity cannot be
// determined — Cardano node config or Shelley genesis is missing, or
// the genesis carries an unrecognized networkId. The header-version
// validator surfaces this as a validation failure rather than picking
// a silent default that could weaken or strengthen the rule.
var errUnknownNetwork = errors.New(
	"cannot determine network identity from Shelley genesis",
)

// dijkstraMajorVersion is the protocol major version at which the
// header pvMajor "too high" check becomes mandatory on every network.
// This value matches the Haskell `natVersion @12` in cardano-ledger's
// BBODY rule and the Dijkstra era major-version range in gouroboros.
const dijkstraMajorVersion uint = 12

// HeaderProtocolVersionTooHighError is returned when a block header's
// protocol major version is more than one ahead of the current pparams
// protocol major version. Mirrors cardano-ledger's HeaderProtVerTooHigh
// failure from the BBODY rule.
type HeaderProtocolVersionTooHighError struct {
	Supplied uint
	Expected uint
}

func (e *HeaderProtocolVersionTooHighError) Error() string {
	return fmt.Sprintf(
		"header protocol major version %d exceeds expected maximum %d",
		e.Supplied, e.Expected,
	)
}

// UnsupportedHeaderProtocolVersionError is returned when a block header's
// protocol major version is newer than the eras enabled by this node.
type UnsupportedHeaderProtocolVersionError struct {
	Supplied uint
	Maximum  uint
}

func (e *UnsupportedHeaderProtocolVersionError) Error() string {
	return fmt.Sprintf(
		"header protocol major version %d exceeds node maximum %d",
		e.Supplied, e.Maximum,
	)
}

// HeaderProtocolMajor extracts the protocol major version stored in a
// block header. Returns (0, false) for Byron-era headers, which use a
// different consensus mechanism (PBFT) and do not carry a Praos-style
// ProtVer field.
func HeaderProtocolMajor(header lcommon.BlockHeader) (uint, bool) {
	header = unwrapDijkstraHeader(header)
	switch h := header.(type) {
	case *dijkstra.DijkstraBlockHeader:
		// DijkstraBlockHeader embeds BabbageBlockHeader but is a
		// distinct concrete type, so it needs its own case — a type
		// switch matches the dynamic type, not embedded promotions, and
		// would otherwise fall through to default and silently skip the
		// "too high" check for every Dijkstra-era block.
		return uint(h.Body.ProtoVersion.Major), true
	case *conway.ConwayBlockHeader:
		return uint(h.Body.ProtoVersion.Major), true
	case *babbage.BabbageBlockHeader:
		return uint(h.Body.ProtoVersion.Major), true
	case *alonzo.AlonzoBlockHeader:
		return uint(h.Body.ProtoMajorVersion), true
	case *mary.MaryBlockHeader:
		return uint(h.Body.ProtoMajorVersion), true
	case *allegra.AllegraBlockHeader:
		return uint(h.Body.ProtoMajorVersion), true
	case *shelley.ShelleyBlockHeader:
		return uint(h.Body.ProtoMajorVersion), true
	default:
		// Byron and any unknown header type — skip the check rather
		// than fabricating a value. NOTE: every new Praos-family era
		// must be given an explicit case above. A missing case lands
		// here and silently disables the "too high" check for that
		// era's blocks (see the Dijkstra case).
		return 0, false
	}
}

// ValidateHeaderProtocolVersion enforces cardano-ledger's BBODY-rule
// check that a block header's protocol major version is not more than
// one ahead of the current pparams protocol major version. A header
// equal to or one greater than current is accepted; anything beyond
// that is rejected with HeaderProtocolVersionTooHighError.
//
// The check is skipped on testnets (isMainnet == false) while the
// current pparams major version is below Dijkstra (12). This mirrors
// the relaxation that cardano-ledger allows to support ephemeral testnets that
// enable experimental hard forks or rebuild chains in much older eras.
//
// Byron-era headers are also skipped, as they have no ProtVer field.
func ValidateHeaderProtocolVersion(
	header lcommon.BlockHeader,
	curPvMajor uint,
	isMainnet bool,
) error {
	if !isMainnet && curPvMajor < dijkstraMajorVersion {
		return nil
	}
	bhMajor, ok := HeaderProtocolMajor(header)
	if !ok {
		return nil
	}
	nextMajor := curPvMajor + 1
	if bhMajor > nextMajor {
		return &HeaderProtocolVersionTooHighError{
			Supplied: bhMajor,
			Expected: nextMajor,
		}
	}
	return nil
}

// isMainnet reports whether this LedgerState is configured for Cardano
// mainnet, derived from the Shelley genesis networkId field and, where
// available, the network dingo was started with. The networkId check is
// the literal port of cardano-ledger's `netId == Mainnet` predicate used
// by the BBODY rule, but it is not sufficient on its own: a foreign chain
// that reuses Cardano mainnet's identity for wire compatibility declares
// the same networkId (and often the same network magic) while running its
// own, independent hard-fork schedule. gouroboros's own network registry
// contains exactly this case — prime-mainnet declares networkId=Mainnet
// and magic 764824073, byte-identical to real Cardano mainnet. Enforcing
// cardano-ledger's mainnet-only BBODY strictness there rejects headers a
// chain's own nodes have already built on top of.
//
// A Mainnet-tagged genesis is only overridden to non-mainnet when both the
// genesis actually loaded carries mainnet's network magic AND
// ls.config.Network names a network gouroboros itself registers as
// sharing that magic (currently just prime-mainnet) — the narrow, known
// identity-reuse case this function exists to handle. Checking only the
// registry's canonical magic for the configured name, without also
// checking sg.NetworkMagic, would let Network="prime-mainnet" disable the
// BBODY check for a genesis whose own magic doesn't actually match either
// network — a misconfigured or corrupted genesis file, not the identity-
// reuse case being handled. Any
// other named network paired with a Mainnet-tagged genesis is a
// configuration mismatch, not a recognized alias, and falls through to
// the genesis-only answer (true) rather than silently relaxing the BBODY
// check for a misconfigured node: a node started with, say, Network=
// "preview" against a genesis that (incorrectly) declares Mainnet must
// not have mainnet's strictness relaxed just because the name isn't
// literally "mainnet". An unset or unrecognized Network name (a config
// built from a raw NetworkMagic, or an embedder that never set it) falls
// back to the networkId-only check, preserving prior behavior for every
// caller that predates this field.
//
// Apex Fusion's Vector mainnet and Vector testnet are the same identity-reuse
// case, but gouroboros registers neither, so no configured name can select
// the override for them. The hash of the loaded Shelley genesis does, whatever
// name dingo was started with: it is the chain's initial nonce, so a genesis
// carrying it cannot follow real Cardano mainnet.
//
// Fails closed: when CardanoNodeConfig or Shelley genesis is missing,
// or the networkId field carries an unrecognized value, returns
// errUnknownNetwork rather than silently picking a default. Callers
// must treat that as a validation failure — picking either branch of
// `Mainnet || pre-Dijkstra` blindly would either bypass the rule on a
// real testnet or weaken it on mainnet.
func (ls *LedgerState) isMainnet() (bool, error) {
	if ls.config.CardanoNodeConfig == nil {
		return false, errUnknownNetwork
	}
	sg := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if sg == nil {
		return false, errUnknownNetwork
	}
	switch sg.NetworkId {
	case shelleyGenesisMainnetNetworkId:
		if _, ok := ls.config.CardanoNodeConfig.VectorNetwork(); ok {
			return false, nil
		}
		if ls.config.Network != "" &&
			sg.NetworkMagic == ouroboros.NetworkCardanoMainnet.NetworkMagic {
			if known, ok := ouroboros.NetworkByName(ls.config.Network); ok &&
				known.Name != ouroboros.NetworkCardanoMainnet.Name &&
				known.NetworkMagic == ouroboros.NetworkCardanoMainnet.NetworkMagic {
				// Only a network gouroboros itself registers as sharing
				// mainnet's magic (currently just prime-mainnet) may
				// override a Mainnet-tagged genesis to non-mainnet, and
				// only when the genesis actually loaded also carries
				// mainnet's magic — not merely the registry's canonical
				// value for the configured name. Without the sg.NetworkMagic
				// check, Network="prime-mainnet" paired with a loaded
				// genesis whose own magic is neither real mainnet's nor
				// prime-mainnet's (e.g. a misconfigured or corrupted
				// genesis file) would still disable the BBODY check, since
				// the registry lookup only reflects prime-mainnet's known
				// magic, not what was actually loaded. Any other named
				// network paired with a Mainnet-tagged genesis is a
				// configuration mismatch, not a known identity-reuse case,
				// and falls through to the genesis-only answer (true)
				// rather than silently relaxing the BBODY check for a
				// misconfigured node.
				return false, nil
			}
		}
		return true, nil
	case shelleyGenesisTestnetNetworkId:
		return false, nil
	default:
		return false, fmt.Errorf(
			"%w: unrecognized networkId %q",
			errUnknownNetwork, sg.NetworkId,
		)
	}
}

// validateBlockHeaderProtocolVersion is the LedgerState-bound entry
// point for header protocol-version checks. It first rejects versions newer
// than the eras enabled by this node on every network, then delegates the
// network-specific BBODY rule to ValidateHeaderProtocolVersion. If the network
// cannot be identified, it returns the underlying error so the block is
// rejected rather than validated against a guessed network.
//
// A header that carries no protocol major version has nothing to compare, so
// it returns before reading pparams. That is Byron, which has no ProtVer field
// -- and Byron is the one era validated while pparams is legitimately nil,
// because a network with a Byron prefix has no protocol parameters until the
// Shelley transition. Reading them first would reject every block of the
// prefix under ValidateHistorical. ValidateHeaderProtocolVersion skips the
// same headers for the same reason; this only moves the test ahead of the
// pparams read. An unrecognized header type reports no version too, but it
// reaches this return only with nil pparams, which the envelope check already
// rejects for anything non-Byron -- and ValidateHeaderProtocolVersion skips it
// regardless, so nothing is weakened. HeaderProtocolMajor carries the standing
// note that a new Praos-family era needs an explicit case there.
//
// The early return also skips the ls.isMainnet() call below, so a header with
// no version is accepted without the network having to be identifiable. That is
// deliberate: there is nothing to validate against a network-specific rule when
// the header carries no version, so failing closed on an unidentifiable network
// would reject the whole Byron prefix over a value it never consults.
//
// For every header that does carry a version, pparams is required and a nil
// value is an error. Such a block cannot reach here with nil pparams anyway:
// ledgerProcessBlock runs validateInboundBlockEnvelope first, which rejects a
// non-Byron block without protocol parameters, and the era transition installs
// them at the epoch break ahead of the first post-Byron block. See
// TestByronShelleyBoundaryEnvelopeRequiresProtocolParameters and
// TestByronBlockHeaderProtocolVersionSkippedWithoutPParams.
func (ls *LedgerState) validateBlockHeaderProtocolVersion(
	header lcommon.BlockHeader,
	pparams lcommon.ProtocolParameters,
) error {
	if err := ls.validateSupportedHeaderProtocolVersion(header); err != nil {
		return err
	}
	if _, ok := HeaderProtocolMajor(header); !ok {
		return nil
	}
	pv, err := GetProtocolVersion(pparams)
	if err != nil {
		return fmt.Errorf(
			"validate header protocol version: %w", err,
		)
	}
	mainnet, err := ls.isMainnet()
	if err != nil {
		return fmt.Errorf(
			"validate header protocol version: %w", err,
		)
	}
	return ValidateHeaderProtocolVersion(header, pv.Major, mainnet)
}

// validateSupportedHeaderProtocolVersion rejects a header newer than the eras
// enabled by this node without applying the network-specific BBODY rule.
func (ls *LedgerState) validateSupportedHeaderProtocolVersion(
	header lcommon.BlockHeader,
) error {
	bhMajor, ok := HeaderProtocolMajor(header)
	if !ok {
		return nil
	}
	activeEras := ls.eraList()
	maxMajor := activeEras[len(activeEras)-1].MaxMajorVersion
	if bhMajor > maxMajor {
		return &UnsupportedHeaderProtocolVersionError{
			Supplied: bhMajor,
			Maximum:  maxMajor,
		}
	}
	return nil
}
