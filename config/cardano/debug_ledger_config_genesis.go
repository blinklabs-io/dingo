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
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// encodeCompactShelleyGenesis encodes the ShelleyGenesis held by a
// CompactGenesis: the genesis with its initial funds, staking and
// extraConfig emptied (compactGenesis in
// Ouroboros.Consensus.Shelley.Ledger.Config), so a genesis extraConfig never
// reaches the encoding.
func encodeCompactShelleyGenesis(sg *shelley.ShelleyGenesis) ([]byte, error) {
	slotMicros, err := ratToInteger(sg.SlotLength.Rat, 1_000_000)
	if err != nil {
		return nil, fmt.Errorf(
			"debug ledger config: Shelley slot length: %w",
			err,
		)
	}
	networkID, err := shelleyNetworkID(sg.NetworkId)
	if err != nil {
		return nil, err
	}
	var w cborWriter
	w.array(16)
	w.utcTime(sg.SystemStart)
	w.uint(uint64(sg.NetworkMagic))
	w.uint(networkID)
	// The genesis encodes its active slot coefficient without tag 30.
	if err := w.rat(sg.ActiveSlotsCoeff.Rat, false); err != nil {
		return nil, err
	}
	w.nat(int64(sg.SecurityParam))
	w.nat(int64(sg.EpochLength))
	w.nat(int64(sg.SlotsPerKESPeriod))
	w.nat(int64(sg.MaxKESEvolutions))
	w.uint(slotMicros)
	w.nat(int64(sg.UpdateQuorum))
	w.uint(sg.MaxLovelaceSupply)
	if err := writeShelleyGenesisPParams(&w, sg); err != nil {
		return nil, err
	}
	if err := writeGenDelegs(&w, sg.GenDelegs); err != nil {
		return nil, err
	}
	w.mapHeader(0)
	w.array(2)
	w.mapHeader(0)
	w.mapHeader(0)
	// sgExtraConfig is a StrictMaybe; SNothing is an empty array.
	w.array(0)
	if w.err != nil {
		return nil, w.err
	}
	return w.Bytes(), nil
}

// writeShelleyGenesisPParams writes the genesis protocol parameters as the
// Shelley ledger encodes them, with the protocol version as one pair.
func writeShelleyGenesisPParams(
	w *cborWriter,
	sg *shelley.ShelleyGenesis,
) error {
	p := sg.ProtocolParameters
	w.array(17)
	for _, v := range []uint{
		p.MinFeeA, p.MinFeeB, p.MaxBlockBodySize, p.MaxTxSize,
		p.MaxBlockHeaderSize, p.KeyDeposit, p.PoolDeposit, p.MaxEpoch, p.NOpt,
	} {
		w.uint(uint64(v))
	}
	if err := writeRats(w, p.A0, p.Rho, p.Tau, p.Decentralization); err != nil {
		return err
	}
	if p.ExtraEntropy.Type == 0 {
		w.array(1)
		w.uint(0)
	} else {
		w.array(2)
		w.uint(1)
		w.bytes(p.ExtraEntropy.Value[:])
	}
	w.array(2)
	w.uint(uint64(p.ProtocolVersion.Major))
	w.uint(uint64(p.ProtocolVersion.Minor))
	w.uint(uint64(p.MinUtxoValue))
	w.uint(uint64(p.MinPoolCost))
	return nil
}

// writeByronPartialLedgerConfig writes a ByronPartialLedgerConfig: the Byron
// ledger Config (Cardano.Chain.Genesis.Config) and the trigger into Shelley.
func (c *CardanoNodeConfig) writeByronPartialLedgerConfig(w *cborWriter) error {
	genesisHash, err := hex.DecodeString(c.ByronGenesisHash)
	if err != nil || len(genesisHash) != 32 {
		return fmt.Errorf(
			"debug ledger config: invalid Byron genesis hash %q",
			c.ByronGenesisHash,
		)
	}
	var requiresMagic uint64
	switch c.RequiresNetworkMagic {
	case "", "RequiresNoMagic":
	case "RequiresMagic":
		requiresMagic = 1
	default:
		return fmt.Errorf(
			"debug ledger config: invalid RequiresNetworkMagic %q",
			c.RequiresNetworkMagic,
		)
	}
	w.array(2)
	w.array(4)
	if err := c.writeByronGenesisData(w); err != nil {
		return err
	}
	w.bytes(genesisHash)
	w.uint(requiresMagic)
	// UTxOConfiguration with no asset-locked source addresses.
	w.array(1)
	w.tag(258)
	w.array(0)
	c.writeTrigger(w, shelleyBasedEras[0])
	return nil
}

// writeByronGenesisData writes Cardano.Chain.Genesis.Data.GenesisData. Its
// key hash set and balance and delegation maps are each wrapped in a
// one-element array.
func (c *CardanoNodeConfig) writeByronGenesisData(w *cborWriter) error {
	bg := c.byronGenesis
	w.array(8)

	keyHashes := make([][]byte, 0, len(bg.BootStakeholders))
	for k := range bg.BootStakeholders {
		kb, err := hex.DecodeString(k)
		if err != nil {
			return fmt.Errorf("decode Byron boot stakeholder %q: %w", k, err)
		}
		keyHashes = append(keyHashes, kb)
	}
	slices.SortFunc(keyHashes, bytes.Compare)
	w.array(1)
	w.tag(258)
	w.array(uint64(len(keyHashes)))
	for _, kb := range keyHashes {
		w.bytes(kb)
	}

	w.array(1)
	err := writeHashKeyedMap(w, bg.HeavyDelegation, func(
		d byron.ByronGenesisHeavyDelegation,
	) error {
		issuer, err := base64.StdEncoding.DecodeString(d.IssuerPk)
		if err != nil {
			return fmt.Errorf("decode Byron delegation issuer key: %w", err)
		}
		delegate, err := base64.StdEncoding.DecodeString(d.DelegatePk)
		if err != nil {
			return fmt.Errorf("decode Byron delegation delegate key: %w", err)
		}
		sig, err := hex.DecodeString(d.Cert)
		if err != nil {
			return fmt.Errorf("decode Byron delegation certificate: %w", err)
		}
		w.array(4)
		w.nat(int64(d.Omega))
		w.bytes(issuer)
		w.bytes(delegate)
		w.bytes(sig)
		return nil
	})
	if err != nil {
		return err
	}

	w.utcTime(time.Unix(int64(bg.StartTime), 0))

	if err := writeByronNonAvvmBalances(w, bg.NonAvvmBalances); err != nil {
		return err
	}

	bv := bg.BlockVersionData
	w.array(14)
	w.nat(int64(bv.ScriptVersion))
	w.nat(int64(bv.SlotDuration))
	w.nat(int64(bv.MaxBlockSize))
	w.nat(int64(bv.MaxHeaderSize))
	w.nat(int64(bv.MaxTxSize))
	w.nat(int64(bv.MaxProposalSize))
	w.nat(int64(bv.MpcThd))
	w.nat(int64(bv.HeavyDelThd))
	w.nat(int64(bv.UpdateVoteThd))
	w.nat(int64(bv.UpdateProposalThd))
	w.nat(int64(bv.UpdateImplicit))
	w.array(3)
	w.nat(int64(bv.SoftforkRule.InitThd))
	w.nat(int64(bv.SoftforkRule.MinThd))
	w.nat(int64(bv.SoftforkRule.ThdDecrement))
	// TxFeePolicyTxSizeLinear: tag 0 and the CBOR-in-CBOR coefficients.
	var policy cborWriter
	policy.array(2)
	policy.nat(int64(bv.TxFeePolicy.Summand))
	policy.nat(int64(bv.TxFeePolicy.Multiplier))
	if policy.err != nil {
		return policy.err
	}
	w.array(2)
	w.uint(0)
	w.tag(24)
	w.bytes(policy.Bytes())
	w.uint(bv.UnlockStakeEpoch)

	w.nat(int64(bg.ProtocolConsts.K))
	w.nat(int64(bg.ProtocolConsts.ProtocolMagic))

	return writeByronAvvmBalances(w, bg.AvvmDistr)
}

// writeByronNonAvvmBalances writes GenesisNonAvvmBalances. Haskell orders a
// Byron Address by its root hash first, which leads its inner payload.
func writeByronNonAvvmBalances(
	w *cborWriter,
	balances map[string]string,
) error {
	type entry struct {
		addr, payload []byte
		amount        uint64
	}
	entries := make([]entry, 0, len(balances))
	for a, amt := range balances {
		addr, err := lcommon.NewAddress(a)
		if err != nil {
			return fmt.Errorf("decode Byron balance address %q: %w", a, err)
		}
		addrBytes, err := addr.Bytes()
		if err != nil {
			return err
		}
		var parts struct {
			cbor.StructAsArray
			Payload cbor.Tag
			Crc     uint32
		}
		if _, err := cbor.Decode(addrBytes, &parts); err != nil {
			return fmt.Errorf("decode Byron balance address %q: %w", a, err)
		}
		payload, ok := parts.Payload.Content.([]byte)
		if !ok {
			return fmt.Errorf("byron balance address %q has no payload", a)
		}
		amount, err := strconv.ParseUint(strings.TrimSpace(amt), 10, 64)
		if err != nil {
			return fmt.Errorf("decode Byron balance %q: %w", amt, err)
		}
		entries = append(entries, entry{addrBytes, payload, amount})
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return bytes.Compare(a.payload, b.payload)
	})
	w.array(1)
	w.mapHeader(uint64(len(entries)))
	for _, e := range entries {
		w.raw(e.addr)
		w.uint(e.amount)
	}
	return nil
}

// writeByronAvvmBalances writes GenesisAvvmBalances, keyed by
// CompactRedeemVerificationKey: the 32-byte key as four little-endian words,
// ordered by the key's bytes.
func writeByronAvvmBalances(w *cborWriter, distr map[string]string) error {
	type entry struct {
		key    []byte
		amount uint64
	}
	entries := make([]entry, 0, len(distr))
	for k, amt := range distr {
		key, err := base64.URLEncoding.DecodeString(k)
		if err != nil || len(key) != 32 {
			return fmt.Errorf("decode AVVM redeem key %q", k)
		}
		amount, err := strconv.ParseUint(strings.TrimSpace(amt), 10, 64)
		if err != nil {
			return fmt.Errorf("decode AVVM balance %q: %w", amt, err)
		}
		entries = append(entries, entry{key, amount})
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return bytes.Compare(a.key, b.key)
	})
	w.array(1)
	w.mapHeader(uint64(len(entries)))
	for _, e := range entries {
		w.array(4)
		for i := 0; i < 32; i += 8 {
			w.uint(binary.LittleEndian.Uint64(e.key[i : i+8]))
		}
		w.uint(e.amount)
	}
	return nil
}

func writeAlonzoGenesis(w *cborWriter, c *CardanoNodeConfig) error {
	ag := c.alonzoGenesis
	v1, ok := ag.CostModels["PlutusV1"]
	if !ok {
		return errors.New(
			"debug ledger config: Alonzo genesis has no PlutusV1 cost model",
		)
	}
	w.array(9)
	w.uint(ag.LovelacePerUtxoWord)
	writeCostModel(w, v1)
	w.array(2)
	prices := ag.ExecutionPrices
	if err := writeRats(w, prices.Mem, prices.Steps); err != nil {
		return err
	}
	for _, ex := range []struct{ mem, steps uint64 }{
		{ag.MaxTxExUnits.Mem, ag.MaxTxExUnits.Steps},
		{ag.MaxBlockExUnits.Mem, ag.MaxBlockExUnits.Steps},
	} {
		w.array(2)
		w.uint(ex.mem)
		w.uint(ex.steps)
	}
	w.uint(uint64(ag.MaxValueSize))
	w.uint(uint64(ag.CollateralPercentage))
	w.uint(uint64(ag.MaxCollateralInputs))
	writeAlonzoExtraConfig(w, ag.ExtraConfig)
	return nil
}

// alonzoCostModelLanguages maps a genesis cost model key to the ledger's
// language number, in the order the ledger's Map writes them.
var alonzoCostModelLanguages = []struct {
	key  string
	lang uint64
}{
	{"PlutusV1", 0},
	{"PlutusV2", 1},
	{"PlutusV3", 2},
}

// writeAlonzoExtraConfig writes agExtraConfig, a StrictMaybe
// AlonzoExtraConfig: the one-field record holding its cost models, null when
// the extraConfig has none. CostModels is a Map from language number to the
// parameter list, which encCBOR writes indefinite-length past 23 entries
// (encodeList in Cardano.Ledger.Binary.Encoding.Encoder).
func writeAlonzoExtraConfig(
	w *cborWriter,
	ec *alonzo.AlonzoGenesisExtraConfig,
) {
	if ec == nil {
		w.array(0)
		return
	}
	w.array(1)
	w.array(1)
	if ec.CostModels == nil {
		w.null()
		return
	}
	var count uint64
	for _, l := range alonzoCostModelLanguages {
		if _, ok := ec.CostModels[l.key]; ok {
			count++
		}
	}
	w.mapHeader(count)
	for _, l := range alonzoCostModelLanguages {
		values, ok := ec.CostModels[l.key]
		if !ok {
			continue
		}
		w.uint(l.lang)
		w.variableList(len(values), func() {
			for _, v := range values {
				w.int(v)
			}
		})
	}
}

func writeConwayGenesis(w *cborWriter, c *CardanoNodeConfig) error {
	cg := c.conwayGenesis
	if len(cg.Delegs) != 0 || len(cg.InitialDReps) != 0 {
		return errors.New(
			"debug ledger config: Conway genesis delegs and " +
				"initialDReps are not supported",
		)
	}
	w.array(6)

	// UpgradeConwayPParams.
	w.array(10)
	pv := cg.PoolVotingThresholds
	w.array(5)
	if err := writeRats(
		w,
		pv.MotionNoConfidence, pv.CommitteeNormal, pv.CommitteeNoConfidence,
		pv.HardForkInitiation, pv.PpSecurityGroup,
	); err != nil {
		return err
	}
	dv := cg.DRepVotingThresholds
	w.array(10)
	if err := writeRats(
		w,
		dv.MotionNoConfidence, dv.CommitteeNormal, dv.CommitteeNoConfidence,
		dv.UpdateToConstitution, dv.HardForkInitiation, dv.PpNetworkGroup,
		dv.PpEconomicGroup, dv.PpTechnicalGroup, dv.PpGovGroup,
		dv.TreasuryWithdrawal,
	); err != nil {
		return err
	}
	w.uint(uint64(cg.MinCommitteeSize))
	w.uint(cg.CommitteeTermLimit)
	w.uint(cg.GovActionValidityPeriod)
	w.uint(cg.GovActionDeposit)
	w.uint(cg.DRepDeposit)
	w.uint(cg.DRepInactivityPeriod)
	if err := writeRats(w, cg.MinFeeRefScriptCostPerByte); err != nil {
		return err
	}
	writeCostModel(w, cg.PlutusV3CostModel)

	// Constitution: the anchor and an optional guardrails script hash,
	// null when absent.
	dataHash, err := hex.DecodeString(cg.Constitution.Anchor.DataHash)
	if err != nil {
		return fmt.Errorf("decode constitution anchor hash: %w", err)
	}
	w.array(2)
	w.array(2)
	w.text(cg.Constitution.Anchor.Url)
	w.bytes(dataHash)
	if cg.Constitution.Script == "" {
		w.null()
	} else {
		script, err := hex.DecodeString(cg.Constitution.Script)
		if err != nil {
			return fmt.Errorf("decode constitution script hash: %w", err)
		}
		w.bytes(script)
	}

	if err := writeConwayCommittee(w, cg.Committee.Members); err != nil {
		return err
	}
	if err := writeRats(w, cg.Committee.Threshold); err != nil {
		return err
	}

	// No initial delegations or DReps.
	w.mapHeader(0)
	w.mapHeader(0)
	return writeConwayExtraConfig(w, cg.ExtraConfig)
}

// writeConwayExtraConfig writes cgExtraConfig, a StrictMaybe
// ConwayExtraConfig: the record of the delegation and DRep InjectionData,
// each NoInjection when its key is absent.
func writeConwayExtraConfig(w *cborWriter, raw json.RawMessage) error {
	if extra := strings.TrimSpace(string(raw)); extra == "" || extra == "null" {
		w.array(0)
		return nil
	}
	var ec struct {
		Delegs       json.RawMessage `json:"delegs"`
		InitialDReps json.RawMessage `json:"initialDReps"`
	}
	if err := json.Unmarshal(raw, &ec); err != nil {
		return fmt.Errorf("decode Conway genesis extraConfig: %w", err)
	}
	w.array(1)
	w.array(2)
	if err := writeInjectionData(w, ec.Delegs, "delegs"); err != nil {
		return err
	}
	return writeInjectionData(w, ec.InitialDReps, "initialDReps")
}

// writeInjectionData writes an InjectionData (Cardano.Ledger.Shelley.Genesis):
// [0] for NoInjection, [1, path segments, hash] for a file and [2, ListMap]
// for embedded data. Only empty embedded data is supported: writing entries
// needs the Delegatee and DRepState encodings in the JSON object's order.
func writeInjectionData(w *cborWriter, raw json.RawMessage, name string) error {
	if extra := strings.TrimSpace(string(raw)); extra == "" || extra == "null" {
		w.array(1)
		w.uint(0)
		return nil
	}
	var inj struct {
		File *[]string                   `json:"file"`
		Hash string                      `json:"hash"`
		Data *map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &inj); err != nil {
		return fmt.Errorf("decode Conway genesis extraConfig %s: %w", name, err)
	}
	switch {
	case inj.File != nil && inj.Data != nil:
		return fmt.Errorf(
			"debug ledger config: Conway genesis extraConfig %s has both "+
				"file and data",
			name,
		)
	case inj.File != nil:
		hash, err := hex.DecodeString(inj.Hash)
		if err != nil || len(hash) != 32 {
			return fmt.Errorf(
				"debug ledger config: Conway genesis extraConfig %s hash %q",
				name,
				inj.Hash,
			)
		}
		w.array(3)
		w.uint(1)
		segments := *inj.File
		w.variableList(len(segments), func() {
			for _, s := range segments {
				w.text(s)
			}
		})
		w.bytes(hash)
	case inj.Data != nil:
		if len(*inj.Data) != 0 {
			return fmt.Errorf(
				"debug ledger config: Conway genesis extraConfig %s data "+
					"is not supported",
				name,
			)
		}
		w.array(2)
		w.uint(2)
		w.mapHeader(0)
	default:
		w.array(1)
		w.uint(0)
	}
	return nil
}

// writeConwayCommittee writes [members, ...] up to the threshold: the member
// map from credential to expiry epoch. Haskell's Credential puts
// ScriptHashObj before KeyHashObj, then orders by hash.
func writeConwayCommittee(w *cborWriter, members map[string]int) error {
	type entry struct {
		credType uint64
		hash     []byte
		epoch    uint64
	}
	entries := make([]entry, 0, len(members))
	for k, epoch := range members {
		var e entry
		var hexHash string
		switch {
		case strings.HasPrefix(k, "scriptHash-"):
			e.credType = 1
			hexHash = strings.TrimPrefix(k, "scriptHash-")
		case strings.HasPrefix(k, "keyHash-"):
			hexHash = strings.TrimPrefix(k, "keyHash-")
		default:
			return fmt.Errorf("debug ledger config: committee member %q", k)
		}
		hash, err := hex.DecodeString(hexHash)
		if err != nil {
			return fmt.Errorf("decode committee member %q: %w", k, err)
		}
		if epoch < 0 {
			return fmt.Errorf("committee member %q has a negative epoch", k)
		}
		e.hash = hash
		e.epoch = uint64(epoch)
		entries = append(entries, e)
	}
	slices.SortFunc(entries, func(a, b entry) int {
		if a.credType != b.credType {
			// ScriptHashObj (1) sorts first.
			if a.credType > b.credType {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.hash, b.hash)
	})
	w.array(2)
	w.mapHeader(uint64(len(entries)))
	for _, e := range entries {
		w.array(2)
		w.uint(e.credType)
		w.bytes(e.hash)
		w.uint(e.epoch)
	}
	return nil
}

// dijkstraUpgradePParams holds UpgradeDijkstraPParams in cardano-node 11.2.1's
// encoding order.
type dijkstraUpgradePParams struct {
	maxRefScriptSizePerBlock         uint64
	maxRefScriptSizePerTx            uint64
	refScriptCostStride              uint64
	refScriptCostMultiplier          *big.Rat
	maxPledgeLeverage                *big.Rat
	minPoolMargin                    *big.Rat
	plutusV4CostModel                []int64
	leiosAnnouncementPeriodLength    uint64
	leiosVotePeriodLength            uint64
	leiosDiffusionPeriodLength       uint64
	leiosCommitteeSize               uint64
	leiosQuorumStakeThreshold        *big.Rat
	maxEndorserBlockReferencesSize   uint64
	maxEndorserBlockTxsSize          uint64
	maxEndorserBlockExMem            uint64
	maxEndorserBlockExSteps          uint64
	maxRefScriptSizePerEndorserBlock uint64
	perasMinCandidateBlockAge        uint64
	perasHealingFactor               *big.Rat
	perasCertBoost                   uint64
	perasTargetCommitteeSize         uint64
	perasBootstrapRound              *uint64
	perasQuorumThresholdSafetyMargin *big.Rat
	refInputsCostPerMultiAssetPolicy uint64
	refInputsCostPerDatumByte        uint64
}

// emptyDijkstraUpgradePParams is cardano-node's emptyDijkstraGenesis
// (Cardano.Node.Protocol.Dijkstra), which the node uses when its
// configuration names no Dijkstra genesis file.
func emptyDijkstraUpgradePParams() dijkstraUpgradePParams {
	return dijkstraUpgradePParams{
		maxRefScriptSizePerBlock:         1048576,
		maxRefScriptSizePerTx:            204800,
		refScriptCostStride:              25600,
		refScriptCostMultiplier:          big.NewRat(6, 5),
		minPoolMargin:                    new(big.Rat),
		plutusV4CostModel:                plutusV4ExampleValues,
		leiosAnnouncementPeriodLength:    1000,
		leiosVotePeriodLength:            1000,
		leiosDiffusionPeriodLength:       1000,
		leiosCommitteeSize:               1,
		leiosQuorumStakeThreshold:        new(big.Rat),
		perasHealingFactor:               big.NewRat(1, 2),
		perasTargetCommitteeSize:         1,
		perasQuorumThresholdSafetyMargin: new(big.Rat),
	}
}

func dijkstraUpgradePParamsFromGenesis(
	g *dijkstra.DijkstraGenesis,
) (dijkstraUpgradePParams, error) {
	// committeeStakeCoverage and quorumStakeThreshold are not fields of
	// cardano-node 11.2.1's UpgradeDijkstraPParams, whose FromJSON ignores
	// them.
	rat := func(r *cbor.Rat) *big.Rat {
		if r == nil || r.Rat == nil {
			return new(big.Rat)
		}
		return r.Rat
	}
	if g.MaxEndorserBlockExUnits.Memory < 0 ||
		g.MaxEndorserBlockExUnits.Steps < 0 {
		return dijkstraUpgradePParams{}, errors.New(
			"debug ledger config: negative Dijkstra endorser block execution units",
		)
	}
	p := dijkstraUpgradePParams{
		maxRefScriptSizePerBlock: uint64(g.MaxRefScriptSizePerBlock),
		maxRefScriptSizePerTx:    uint64(g.MaxRefScriptSizePerTx),
		refScriptCostStride:      uint64(g.RefScriptCostStride),
		refScriptCostMultiplier:  rat(g.RefScriptCostMultiplier),
		minPoolMargin:            rat(g.MinPoolMargin),
		plutusV4CostModel:        g.PlutusV4CostModel,
		leiosAnnouncementPeriodLength: uint64(
			g.LeiosAnnouncementPeriodLength,
		),
		leiosVotePeriodLength:      uint64(g.LeiosVotePeriodLength),
		leiosDiffusionPeriodLength: uint64(g.LeiosDiffusionPeriodLength),
		leiosCommitteeSize:         uint64(g.LeiosCommitteeSize),
		leiosQuorumStakeThreshold:  rat(g.LeiosQuorumStakeThreshold),
		maxEndorserBlockReferencesSize: uint64(
			g.MaxEndorserBlockReferencesSize,
		),
		maxEndorserBlockTxsSize: uint64(g.MaxEndorserBlockTxsSize),
		maxEndorserBlockExMem: uint64(
			g.MaxEndorserBlockExUnits.Memory,
		),
		maxEndorserBlockExSteps: uint64(
			g.MaxEndorserBlockExUnits.Steps,
		),
		maxRefScriptSizePerEndorserBlock: uint64(
			g.MaxRefScriptSizePerEndorserBlock,
		),
		perasMinCandidateBlockAge: uint64(g.PerasMinCandidateBlockAge),
		perasHealingFactor:        rat(g.PerasHealingFactor),
		perasCertBoost:            uint64(g.PerasCertBoost),
		perasTargetCommitteeSize:  uint64(g.PerasTargetCommitteeSize),
		perasQuorumThresholdSafetyMargin: rat(
			g.PerasQuorumThresholdSafetyMargin,
		),
		refInputsCostPerMultiAssetPolicy: g.RefInputsCostPerMultiAssetByte,
		refInputsCostPerDatumByte:        g.RefInputsCostPerDatumByte,
	}
	if g.MaxPledgeLeverage != nil && g.MaxPledgeLeverage.Rat != nil {
		p.maxPledgeLeverage = g.MaxPledgeLeverage.Rat
	}
	if g.PerasBootstrapRound != nil {
		round := uint64(*g.PerasBootstrapRound)
		p.perasBootstrapRound = &round
	}
	return p, nil
}

// writeDijkstraGenesis writes a DijkstraGenesis: a one-field record holding
// its UpgradeDijkstraPParams.
func writeDijkstraGenesis(w *cborWriter, g *dijkstra.DijkstraGenesis) error {
	p := emptyDijkstraUpgradePParams()
	if g != nil {
		var err error
		if p, err = dijkstraUpgradePParamsFromGenesis(g); err != nil {
			return err
		}
	}
	w.array(1)
	w.array(24)
	w.uint(p.maxRefScriptSizePerBlock)
	w.uint(p.maxRefScriptSizePerTx)
	w.uint(p.refScriptCostStride)
	if err := w.rat(p.refScriptCostMultiplier, true); err != nil {
		return err
	}
	// MaxPledgeLeverage is a NonNegativeInterval, null when SNothing.
	if p.maxPledgeLeverage == nil {
		w.null()
	} else if err := w.rat(p.maxPledgeLeverage, true); err != nil {
		return err
	}
	if err := w.rat(p.minPoolMargin, true); err != nil {
		return err
	}
	writeCostModel(w, p.plutusV4CostModel)
	w.uint(p.leiosAnnouncementPeriodLength)
	w.uint(p.leiosVotePeriodLength)
	w.uint(p.leiosDiffusionPeriodLength)
	w.uint(p.leiosCommitteeSize)
	if err := w.rat(p.leiosQuorumStakeThreshold, true); err != nil {
		return err
	}
	w.uint(p.maxEndorserBlockReferencesSize)
	w.uint(p.maxEndorserBlockTxsSize)
	w.array(2)
	w.uint(p.maxEndorserBlockExMem)
	w.uint(p.maxEndorserBlockExSteps)
	w.uint(p.maxRefScriptSizePerEndorserBlock)
	w.uint(p.perasMinCandidateBlockAge)
	if err := w.rat(p.perasHealingFactor, true); err != nil {
		return err
	}
	w.uint(p.perasCertBoost)
	w.uint(p.perasTargetCommitteeSize)
	if p.perasBootstrapRound == nil {
		w.array(0)
	} else {
		w.array(1)
		w.uint(*p.perasBootstrapRound)
	}
	if err := w.rat(p.perasQuorumThresholdSafetyMargin, true); err != nil {
		return err
	}
	w.uint(p.refInputsCostPerMultiAssetPolicy)
	w.uint(p.refInputsCostPerDatumByte)
	return nil
}

// plutusV4ExampleValues is the PlutusV4 cost model of cardano-node's
// emptyDijkstraGenesis (Cardano.Node.Protocol.Dijkstra).
var plutusV4ExampleValues = []int64{
	205665, 812, 1, 1, 1000, 571, 0, 1, 1000, 24177, 4, 1, 1000, 32, 117366,
	10475, 4, 23000, 100, 23000, 100, 23000, 100, 23000, 100, 23000, 100,
	23000, 100, 100, 100, 23000, 100, 19537, 32, 175354, 32, 46417, 4, 221973,
	511, 0, 1, 89141, 32, 497525, 14068, 4, 2, 196500, 453240, 220, 0, 1, 1,
	1000, 28662, 4, 2, 245000, 216773, 62, 1, 1060367, 12586, 1, 208512, 421,
	1, 187000, 1000, 52998, 1, 80436, 32, 43249, 32, 1000, 32, 80556, 1,
	57667, 4, 1000, 10, 197145, 156, 1, 197145, 156, 1, 204924, 473, 1,
	208896, 511, 1, 52467, 32, 64832, 32, 65493, 32, 22558, 32, 16563, 32,
	76511, 32, 196500, 453240, 220, 0, 1, 1, 69522, 11687, 0, 1, 60091, 32,
	196500, 453240, 220, 0, 1, 1, 196500, 453240, 220, 0, 1, 1, 1159724,
	392670, 0, 2, 806990, 30482, 4, 1927926, 82523, 4, 265318, 0, 4, 0, 85931,
	32, 205665, 812, 1, 1, 41182, 32, 212342, 32, 31220, 32, 32696, 32, 43357,
	32, 32247, 32, 38314, 32, 35190005, 10, 57996947, 18975, 10, 39121781,
	32260, 10, 23000, 100, 23000, 100, 832808, 18, 3209094, 6, 331451, 1,
	65990684, 23097, 18, 114242, 18, 94393407, 87060, 18, 16420089, 18,
	2145798, 36, 3795345, 12, 889023, 1, 204237282, 23271, 36, 129165, 36,
	189977790, 85902, 36, 33012864, 36, 388443360, 1, 401885761, 72, 2331379,
	72, 1927926, 82523, 4, 117366, 10475, 4, 1292075, 24469, 74, 0, 1, 936157,
	49601, 237, 0, 1,
}
