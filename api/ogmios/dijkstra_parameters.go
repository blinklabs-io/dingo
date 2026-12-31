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

package ogmios

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// Milliseconds is a duration in milliseconds.
type Milliseconds uint64

func (m Milliseconds) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]uint64{"milliseconds": uint64(m)})
}

// DijkstraParameters are the protocol parameters the Dijkstra era adds for
// Leios, Peras, the pool pledge rules and reference input fees.
// MaxStakePoolPledgeLeverage and PerasBootstrapRound are optional in the
// ledger and are written as null when unset.
type DijkstraParameters struct {
	MaxStakePoolPledgeLeverage              *Ratio         `json:"maxStakePoolPledgeLeverage"`
	MinStakePoolMargin                      *Ratio         `json:"minStakePoolMargin"`
	LeiosAnnouncementPeriodLength           Milliseconds   `json:"leiosAnnouncementPeriodLength"`
	LeiosVotePeriodLength                   Milliseconds   `json:"leiosVotePeriodLength"`
	LeiosDiffusionPeriodLength              Milliseconds   `json:"leiosDiffusionPeriodLength"`
	LeiosCommitteeSize                      uint64         `json:"leiosCommitteeSize"`
	LeiosQuorumStakeThreshold               *Ratio         `json:"leiosQuorumStakeThreshold"`
	MaxEndorserBlockReferencesSize          Bytes          `json:"maxEndorserBlockReferencesSize"`
	MaxEndorserBlockTransactionsSize        Bytes          `json:"maxEndorserBlockTransactionsSize"`
	MaxExecutionUnitsPerEndorserBlock       ExecutionUnits `json:"maxExecutionUnitsPerEndorserBlock"`
	MaxReferenceScriptsSizePerEndorserBlock Bytes          `json:"maxReferenceScriptsSizePerEndorserBlock"`
	PerasMinCandidateBlockAge               uint64         `json:"perasMinCandidateBlockAge"`
	PerasHealingFactor                      *Ratio         `json:"perasHealingFactor"`
	PerasCertificateBoost                   uint64         `json:"perasCertificateBoost"`
	PerasTargetCommitteeSize                uint64         `json:"perasTargetCommitteeSize"`
	PerasBootstrapRound                     *uint64        `json:"perasBootstrapRound"`
	PerasQuorumThresholdSafetyMargin        *Ratio         `json:"perasQuorumThresholdSafetyMargin"`
	ReferenceInputsCostPerMultiAssetByte    uint64         `json:"referenceInputsCostPerMultiAssetByte"`
	ReferenceInputsCostPerDatumByte         uint64         `json:"referenceInputsCostPerDatumByte"`
}

// NewDijkstraParameters reads the parameters the Dijkstra era adds from p. It
// returns nil when p has none of them: a Dijkstra parameter set written before
// Leios and Peras leaves their required ratios unset, and Ogmios has no form
// for such a set, so those fields are left out rather than invented.
func NewDijkstraParameters(
	p *dijkstra.DijkstraProtocolParameters,
) (*DijkstraParameters, error) {
	if p == nil || !ratioSet(p.LeiosQuorumStakeThreshold) {
		return nil, nil
	}
	required := func(name string, r *cbor.Rat) (*Ratio, error) {
		if !ratioSet(r) {
			return nil, fmt.Errorf("%s is missing", name)
		}
		return NewRatio(r.Rat), nil
	}
	if p.MaxEndorserBlockExUnits.Memory < 0 ||
		p.MaxEndorserBlockExUnits.Steps < 0 {
		return nil, errors.New("negative endorser block execution units")
	}
	ret := &DijkstraParameters{
		LeiosAnnouncementPeriodLength:  Milliseconds(p.LeiosAnnouncementPeriodLength),
		LeiosVotePeriodLength:          Milliseconds(p.LeiosVotePeriodLength),
		LeiosDiffusionPeriodLength:     Milliseconds(p.LeiosDiffusionPeriodLength),
		LeiosCommitteeSize:             uint64(p.LeiosCommitteeSize),
		MaxEndorserBlockReferencesSize: Bytes(p.MaxEndorserBlockReferencesSize),
		MaxEndorserBlockTransactionsSize: Bytes(
			p.MaxEndorserBlockTxsSize,
		),
		MaxExecutionUnitsPerEndorserBlock: ExecutionUnits{
			Memory: uint64(p.MaxEndorserBlockExUnits.Memory),
			CPU:    uint64(p.MaxEndorserBlockExUnits.Steps),
		},
		MaxReferenceScriptsSizePerEndorserBlock: Bytes(
			p.MaxRefScriptSizePerEndorserBlock,
		),
		PerasMinCandidateBlockAge:            uint64(p.PerasMinCandidateBlockAge),
		PerasCertificateBoost:                uint64(p.PerasCertBoost),
		PerasTargetCommitteeSize:             uint64(p.PerasTargetCommitteeSize),
		ReferenceInputsCostPerMultiAssetByte: p.RefInputsCostPerMultiAssetByte,
		ReferenceInputsCostPerDatumByte:      p.RefInputsCostPerDatumByte,
	}
	if ratioSet(p.MaxPledgeLeverage) {
		ret.MaxStakePoolPledgeLeverage = NewRatio(p.MaxPledgeLeverage.Rat)
	}
	if p.PerasBootstrapRound != nil {
		round := uint64(*p.PerasBootstrapRound)
		ret.PerasBootstrapRound = &round
	}
	var err error
	if ret.MinStakePoolMargin, err = required(
		"minimum pool margin", p.MinPoolMargin,
	); err != nil {
		return nil, err
	}
	if ret.LeiosQuorumStakeThreshold, err = required(
		"Leios quorum stake threshold", p.LeiosQuorumStakeThreshold,
	); err != nil {
		return nil, err
	}
	if ret.PerasHealingFactor, err = required(
		"Peras healing factor", p.PerasHealingFactor,
	); err != nil {
		return nil, err
	}
	if ret.PerasQuorumThresholdSafetyMargin, err = required(
		"Peras quorum threshold safety margin",
		p.PerasQuorumThresholdSafetyMargin,
	); err != nil {
		return nil, err
	}
	return ret, nil
}

func ratioSet(r *cbor.Rat) bool {
	return r != nil && r.Rat != nil
}
