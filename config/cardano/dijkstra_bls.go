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

package cardano

import (
	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

type dijkstraProtocolPolicy struct {
	proofDomain         lcommon.DijkstraBlsProofDomain
	keyEncoding         lcommon.DijkstraBlsKeyEncoding
	headerHash          lcommon.DijkstraHeaderHashEncoding
	legacyPraosHeader   bool
	legacyNodeToNodeV16 bool
}

// DijkstraPoolBlsProofDomain selects the proof domain for the configured
// chain. Exact historical chain identities retain their earlier policy.
func DijkstraPoolBlsProofDomain(
	c *CardanoNodeConfig,
	network string,
	magic uint32,
) lcommon.DijkstraBlsProofDomain {
	return dijkstraProtocolPolicyFor(c, network, magic).proofDomain
}

// DijkstraPoolBlsKeyEncoding selects the pool-registration key encoding for
// the configured chain. Current chains use uncompressed keys and proofs;
// exact historical prototype identities retain their compressed encoding.
func DijkstraPoolBlsKeyEncoding(
	c *CardanoNodeConfig,
	network string,
	magic uint32,
) lcommon.DijkstraBlsKeyEncoding {
	return dijkstraProtocolPolicyFor(c, network, magic).keyEncoding
}

// DijkstraBlockHeaderHashEncoding selects the chain identity used by
// Dijkstra headers. Current chains hash the signed body and raw KES signature;
// exact historical prototype identities retain the full-header CBOR hash.
func DijkstraBlockHeaderHashEncoding(
	c *CardanoNodeConfig,
	network string,
	magic uint32,
) lcommon.DijkstraHeaderHashEncoding {
	return dijkstraProtocolPolicyFor(c, network, magic).headerHash
}

// DijkstraLegacyPraosHeader reports whether the exact historical chain uses
// the pre-Node-12 ten-field header body. Current Dijkstra chains require twelve
// fields even when they carry no certificate or announcement.
func DijkstraLegacyPraosHeader(
	c *CardanoNodeConfig,
	network string,
	magic uint32,
) bool {
	return dijkstraProtocolPolicyFor(c, network, magic).legacyPraosHeader
}

// DijkstraLegacyNodeToNodeV16 selects the five-field version-16 proposal only
// for exact historical DijkstraNet genesis identities. Current chains keep the
// reference four-field proposal independently of their block-header encoding.
func DijkstraLegacyNodeToNodeV16(
	c *CardanoNodeConfig,
	network string,
	magic uint32,
) bool {
	return dijkstraProtocolPolicyFor(c, network, magic).legacyNodeToNodeV16
}

func dijkstraProtocolPolicyFor(
	c *CardanoNodeConfig,
	network string,
	magic uint32,
) dijkstraProtocolPolicy {
	current := dijkstraProtocolPolicy{
		proofDomain: lcommon.DijkstraBlsProofDomainPop,
		keyEncoding: lcommon.DijkstraBlsKeyEncodingUncompressed,
		headerHash:  lcommon.DijkstraHeaderHashBodyAndSignature,
	}
	if c == nil {
		return current
	}
	genesis := c.ShelleyGenesis()
	if genesis == nil {
		return current
	}
	// The Conway guardrails refresh changed DijkstraNet's genesis hash without
	// changing its BLS or header encodings. Both exact identities therefore
	// retain the same legacy wire policy.
	dijkstra := ouroboros.NetworkCardanoDijkstra
	if networkIdentityMatches(
		network,
		magic,
		dijkstra.Name,
		dijkstra.NetworkMagic,
	) && genesis.NetworkMagic == dijkstra.NetworkMagic &&
		(genesisHashesMatch(
			c,
			"245e5b28a31c6bc3e8b78f1223294ae09e57b6d2543b51aba7cf9dadff161238",
			"b47eb627b52bf9cfe5ffd865658b47b5747a088d150a9c27216de374e836c385",
			"387a7c4880477ce7b128566fa7f9f9ed99ee04476084e9f6332b6d42d907faab",
			"e18ab8efc363ad170142706723568f1520a57f0dc05354e1d458041da18a3704",
			"ad58e282eff1f48c241faf6319f88ed54843821627a6be69470f05d7904e4601",
		) || genesisHashesMatch(
			c,
			"245e5b28a31c6bc3e8b78f1223294ae09e57b6d2543b51aba7cf9dadff161238",
			"b47eb627b52bf9cfe5ffd865658b47b5747a088d150a9c27216de374e836c385",
			"387a7c4880477ce7b128566fa7f9f9ed99ee04476084e9f6332b6d42d907faab",
			"936651ce6cfb3b25e6352ff5be409e9d60dc53a929adeb5b874d41956cb1b937",
			"ad58e282eff1f48c241faf6319f88ed54843821627a6be69470f05d7904e4601",
		)) {
		return dijkstraProtocolPolicy{
			proofDomain:         lcommon.DijkstraBlsProofDomainLegacySig,
			legacyPraosHeader:   true,
			legacyNodeToNodeV16: true,
			keyEncoding:         lcommon.DijkstraBlsKeyEncodingCompressed,
			headerHash:          lcommon.DijkstraHeaderHashFullCbor,
		}
	}
	musashi := ouroboros.NetworkCardanoMusashi
	if networkIdentityMatches(
		network,
		magic,
		musashi.Name,
		musashi.NetworkMagic,
	) && genesis.NetworkMagic == musashi.NetworkMagic &&
		genesisHashesMatch(
			c,
			"3cbc289e3855d93a54877d5106743e1a77cdee3aaed675e62f19c2a373d698a2",
			"d1b19e006c1198fb7ac9d53073c1a9f77acb1a9474c92310006ae4418290cda3",
			"a0f11e3609a551b5f6cb8feeeea30cb5b70839ec9dffcd726a5323a1e3f3b12a",
			"7e237f0c935539f5571297e3171946dd83929719496cbf51d0dab814a47ae0de",
			"868a465b7115ae653ec532f46eca1a31a89211a96e810d78f82d6e60e3cdca87",
		) {
		return dijkstraProtocolPolicy{
			proofDomain: lcommon.DijkstraBlsProofDomainPop,
			keyEncoding: lcommon.DijkstraBlsKeyEncodingCompressed,
			headerHash:  lcommon.DijkstraHeaderHashFullCbor,
		}
	}
	return current
}

func networkIdentityMatches(
	network string,
	magic uint32,
	wantNetwork string,
	wantMagic uint32,
) bool {
	return (network == wantNetwork || magic == wantMagic) &&
		(network == "" || network == wantNetwork) &&
		(magic == 0 || magic == wantMagic)
}

func genesisHashesMatch(
	c *CardanoNodeConfig,
	byron string,
	shelley string,
	alonzo string,
	conway string,
	dijkstra string,
) bool {
	return c.ByronGenesisHash == byron &&
		c.ShelleyGenesisHash == shelley &&
		c.AlonzoGenesisHash == alonzo &&
		c.ConwayGenesisHash == conway &&
		c.DijkstraGenesisHash == dijkstra
}
