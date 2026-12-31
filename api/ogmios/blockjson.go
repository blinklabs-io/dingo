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
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"reflect"

	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// byronLovelacePortionScale is the denominator of a Byron LovelacePortion.
const byronLovelacePortionScale = 1_000_000_000_000_000

// byronBlockSignatureHeavy is the only block signature kind the Byron ledger
// accepts: a heavyweight delegation certificate and the signature it vouches
// for.
const byronBlockSignatureHeavy = 2

// encodeBlock renders block as the Ogmios v7.0.0 `Block` schema
// (cardano.json#/definitions/Block), key for key as Ogmios does. It returns an
// error rather than an approximation for anything it cannot reproduce. A Byron
// main block's slot is counted in epochs of byronEpochSlots slots.
func encodeBlock(
	block gledger.Block,
	byronEpochSlots uint64,
) (map[string]any, error) {
	if isNilBlock(block) {
		return nil, errors.New("nil block")
	}
	switch b := block.(type) {
	case *byron.ByronEpochBoundaryBlock:
		return encodeByronBoundaryBlock(b)
	case *byron.ByronMainBlock:
		return encodeByronMainBlock(b, byronEpochSlots)
	case *shelley.ShelleyBlock:
		if b.BlockHeader == nil {
			return nil, errors.New("block has no header")
		}
		return encodeTPraosBlock(b, "shelley", &b.BlockHeader.Body)
	case *allegra.AllegraBlock:
		if b.BlockHeader == nil {
			return nil, errors.New("block has no header")
		}
		return encodeTPraosBlock(b, "allegra", &b.BlockHeader.Body)
	case *mary.MaryBlock:
		if b.BlockHeader == nil {
			return nil, errors.New("block has no header")
		}
		return encodeTPraosBlock(b, "mary", &b.BlockHeader.Body)
	case *alonzo.AlonzoBlock:
		if b.BlockHeader == nil {
			return nil, errors.New("block has no header")
		}
		return encodeTPraosBlock(b, "alonzo", &b.BlockHeader.Body)
	case *babbage.BabbageBlock:
		if b.BlockHeader == nil {
			return nil, errors.New("block has no header")
		}
		return encodePraosBlock(b, "babbage", &b.BlockHeader.Body)
	case *conway.ConwayBlock:
		if b.BlockHeader == nil {
			return nil, errors.New("block has no header")
		}
		return encodePraosBlock(b, "conway", &b.BlockHeader.Body)
	case *dijkstra.DijkstraBlock:
		if b.BlockHeader == nil {
			return nil, errors.New("block has no header")
		}
		ret, err := encodePraosBlock(b, "dijkstra", &b.BlockHeader.Body)
		if err != nil {
			return nil, err
		}
		encodeLeiosHeader(ret, b.BlockHeader)
		return ret, nil
	}
	return nil, fmt.Errorf("unsupported block type %T", block)
}

// encodeBlockTransactions renders a block's transactions in block order. The
// key is always present, as an empty array for a block without any.
func encodeBlockTransactions(block gledger.Block) ([]any, error) {
	txs := block.Transactions()
	ret := make([]any, 0, len(txs))
	for i, tx := range txs {
		encoded, err := encodeTransaction(tx)
		if err != nil {
			return nil, fmt.Errorf("transaction %d: %w", i, err)
		}
		ret = append(ret, encoded)
	}
	return ret, nil
}

// encodeAncestor renders a previous block hash. Ogmios prints "genesis" when
// the header has none; the ledger decodes an absent hash as all zeroes, which
// no real header hash can be.
func encodeAncestor(prev lcommon.Blake2b256) string {
	if prev == (lcommon.Blake2b256{}) {
		return "genesis"
	}
	return prev.String()
}

func encodeVrfResult(vrf lcommon.VrfResult) map[string]any {
	return map[string]any{
		"output": hex.EncodeToString(vrf.Output),
		"proof":  hex.EncodeToString(vrf.Proof),
	}
}

func encodeOperationalCertificate(
	hotVkey []byte,
	sequence, kesPeriod uint64,
	signature []byte,
) map[string]any {
	return map[string]any{
		"count": sequence,
		"sigma": hex.EncodeToString(signature),
		"kes": map[string]any{
			"period":          kesPeriod,
			"verificationKey": hex.EncodeToString(hotVkey),
		},
	}
}

func encodeProtocolVersion(major, minor uint64) map[string]any {
	return map[string]any{
		"version": map[string]any{"major": major, "minor": minor},
	}
}

// encodeTPraosBlock renders a Shelley, Allegra, Mary or Alonzo block: the
// header carries a nonce VRF result next to the leader VRF result, and the
// body size sits beside the transactions rather than in the header object.
func encodeTPraosBlock(
	block gledger.Block,
	era string,
	body *shelley.ShelleyBlockHeaderBody,
) (map[string]any, error) {
	txs, err := encodeBlockTransactions(block)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"type":     "praos",
		"era":      era,
		"id":       block.Hash().String(),
		"ancestor": encodeAncestor(body.PrevHash),
		"nonce":    encodeVrfResult(body.NonceVrf),
		"height":   body.BlockNumber,
		"slot":     body.Slot,
		"issuer": map[string]any{
			"verificationKey":    hex.EncodeToString(body.IssuerVkey[:]),
			"vrfVerificationKey": hex.EncodeToString(body.VrfKey),
			"leaderValue":        encodeVrfResult(body.LeaderVrf),
			"operationalCertificate": encodeOperationalCertificate(
				body.OpCertHotVkey,
				body.OpCertSequenceNumber,
				body.OpCertKesPeriod,
				body.OpCertSignature,
			),
		},
		"protocol": encodeProtocolVersion(
			body.ProtoMajorVersion,
			body.ProtoMinorVersion,
		),
		"size":         map[string]any{"bytes": body.BlockBodySize},
		"transactions": txs,
	}, nil
}

// encodePraosBlock renders a Babbage, Conway or Dijkstra block: a single VRF
// result serves as the leader value and there is no nonce.
func encodePraosBlock(
	block gledger.Block,
	era string,
	body *babbage.BabbageBlockHeaderBody,
) (map[string]any, error) {
	txs, err := encodeBlockTransactions(block)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"type":     "praos",
		"era":      era,
		"id":       block.Hash().String(),
		"size":     map[string]any{"bytes": body.BlockBodySize},
		"height":   body.BlockNumber,
		"slot":     body.Slot,
		"ancestor": encodeAncestor(body.PrevHash),
		"issuer": map[string]any{
			"verificationKey":    hex.EncodeToString(body.IssuerVkey[:]),
			"vrfVerificationKey": hex.EncodeToString(body.VrfKey),
			"operationalCertificate": encodeOperationalCertificate(
				body.OpCert.HotVkey,
				body.OpCert.SequenceNumber,
				body.OpCert.KesPeriod,
				body.OpCert.Signature,
			),
			"leaderValue": encodeVrfResult(body.VrfResult),
		},
		"protocol": encodeProtocolVersion(
			body.ProtoVersion.Major,
			body.ProtoVersion.Minor,
		),
		"transactions": txs,
	}, nil
}

// encodeLeiosHeader rewrites a Dijkstra block whose header carries the Leios
// fields after the protocol version. In that header the second protocol
// version number is the producer's self-reported software tag, not a minor
// version, so Ogmios writes it as softwareTag beside the major version and
// adds the Leios fields under "leios". A header without them keeps the
// Babbage form.
func encodeLeiosHeader(ret map[string]any, header *dijkstra.DijkstraBlockHeader) {
	certified, ok := header.LeiosCertified()
	if !ok {
		return
	}
	version := header.Body.ProtoVersion
	ret["protocol"] = map[string]any{
		"version":     map[string]any{"major": version.Major},
		"softwareTag": version.Minor,
	}
	leios := map[string]any{"blockBodyContainsLeiosCert": certified}
	if hash, size, ok := header.LeiosAnnouncement(); ok {
		leios["ebReferencesAnnouncement"] = map[string]any{
			"hash": hash.String(),
			"size": map[string]any{"bytes": size},
		}
	}
	ret["leios"] = leios
}

// encodeByronBoundaryBlock renders an epoch boundary block. Ogmios prints the
// previous hash with the same hex encoding whether it is the genesis hash or a
// header hash.
func encodeByronBoundaryBlock(
	block *byron.ByronEpochBoundaryBlock,
) (map[string]any, error) {
	if block.BlockHeader == nil {
		return nil, errors.New("block has no header")
	}
	return map[string]any{
		"type":     "ebb",
		"era":      "byron",
		"id":       block.Hash().String(),
		"ancestor": block.BlockHeader.PrevBlock.String(),
		"height":   block.BlockHeader.ConsensusData.Difficulty.Value,
	}, nil
}

// encodeByronMainBlock renders a Byron main block as Ogmios's
// encodeABlockOrBoundary does. The delegation certificate, the block signature
// and the votes are not typed by the ledger package, so they are read from the
// block's CBOR.
func encodeByronMainBlock(
	block *byron.ByronMainBlock,
	epochSlots uint64,
) (map[string]any, error) {
	header := block.BlockHeader
	if header == nil {
		return nil, errors.New("block has no header")
	}
	raw := block.Cbor()
	if len(raw) == 0 {
		return nil, errors.New("block has no CBOR encoding")
	}
	var items []cbor.RawMessage
	if _, err := cbor.Decode(raw, &items); err != nil || len(items) != 3 {
		return nil, errors.New("malformed byron block envelope")
	}
	signature, err := byronBlockSignatureCertificate(items[0])
	if err != nil {
		return nil, err
	}
	var body []cbor.RawMessage
	if _, err := cbor.Decode(items[1], &body); err != nil || len(body) != 4 {
		return nil, errors.New("malformed byron block body")
	}
	certificates, err := encodeByronDelegationPayload(body[2])
	if err != nil {
		return nil, err
	}
	slot, err := header.SlotNumberWithEpochLength(epochSlots)
	if err != nil {
		return nil, fmt.Errorf("byron slot: %w", err)
	}
	txs, err := encodeBlockTransactions(block)
	if err != nil {
		return nil, err
	}
	protocol := map[string]any{
		"id": header.ProtocolMagic,
		"version": map[string]any{
			"major": header.ExtraData.BlockVersion.Major,
			"minor": header.ExtraData.BlockVersion.Minor,
			"patch": header.ExtraData.BlockVersion.Unknown,
		},
		"software": map[string]any{
			"appName": header.ExtraData.SoftwareVersion.Name,
			"number":  header.ExtraData.SoftwareVersion.Version,
		},
	}
	update, err := encodeByronUpdatePayload(
		block.Body.UpdPayload.Proposals,
		body[3],
	)
	if err != nil {
		return nil, err
	}
	if update != nil {
		protocol["update"] = update
	}
	return map[string]any{
		"type":                    "bft",
		"era":                     "byron",
		"id":                      block.Hash().String(),
		"ancestor":                header.PrevBlock.String(),
		"height":                  header.ConsensusData.Difficulty.Value,
		"slot":                    slot,
		"size":                    map[string]any{"bytes": len(raw)},
		"transactions":            txs,
		"operationalCertificates": certificates,
		"protocol":                protocol,
		"issuer": map[string]any{
			"verificationKey": hex.EncodeToString(signature.IssuerVK),
		},
		"delegate": map[string]any{
			"verificationKey": hex.EncodeToString(signature.DelegateVK),
		},
	}, nil
}

// byronBlockSignatureCertificate reads the delegation certificate out of a
// header's block signature, [2, [certificate, signature]].
func byronBlockSignatureCertificate(
	rawHeader cbor.RawMessage,
) (*byron.DelegationCertificate, error) {
	var header []cbor.RawMessage
	if _, err := cbor.Decode(rawHeader, &header); err != nil ||
		len(header) != 5 {
		return nil, errors.New("malformed byron block header")
	}
	var consensus []cbor.RawMessage
	if _, err := cbor.Decode(header[3], &consensus); err != nil ||
		len(consensus) != 4 {
		return nil, errors.New("malformed byron consensus data")
	}
	var signature []cbor.RawMessage
	if _, err := cbor.Decode(consensus[3], &signature); err != nil ||
		len(signature) != 2 {
		return nil, errors.New("malformed byron block signature")
	}
	var kind uint64
	if _, err := cbor.Decode(signature[0], &kind); err != nil ||
		kind != byronBlockSignatureHeavy {
		return nil, errors.New("unsupported byron block signature kind")
	}
	var proxy []cbor.RawMessage
	if _, err := cbor.Decode(signature[1], &proxy); err != nil ||
		len(proxy) != 2 {
		return nil, errors.New("malformed byron block signature")
	}
	cert, err := byron.ParseDelegationCertificate(proxy[0])
	if err != nil {
		return nil, fmt.Errorf("byron block signature: %w", err)
	}
	return cert, nil
}

func encodeByronDelegationPayload(raw cbor.RawMessage) ([]any, error) {
	var certs []cbor.RawMessage
	if _, err := cbor.Decode(raw, &certs); err != nil {
		return nil, fmt.Errorf("decode byron delegation payload: %w", err)
	}
	ret := make([]any, 0, len(certs))
	for i, c := range certs {
		cert, err := byron.ParseDelegationCertificate(c)
		if err != nil {
			return nil, fmt.Errorf("byron delegation certificate %d: %w", i, err)
		}
		ret = append(ret, map[string]any{
			"issuer": map[string]any{
				"verificationKey": hex.EncodeToString(cert.IssuerVK),
			},
			"delegate": map[string]any{
				"verificationKey": hex.EncodeToString(cert.DelegateVK),
			},
		})
	}
	return ret, nil
}

// encodeByronUpdatePayload renders a block's update payload, or nil when it
// holds neither a proposal nor a vote: Ogmios omits the key then.
func encodeByronUpdatePayload(
	proposals []byron.ByronUpdateProposal,
	rawPayload cbor.RawMessage,
) (map[string]any, error) {
	var payload []cbor.RawMessage
	if _, err := cbor.Decode(rawPayload, &payload); err != nil ||
		len(payload) != 2 {
		return nil, errors.New("malformed byron update payload")
	}
	var rawVotes []cbor.RawMessage
	if _, err := cbor.Decode(payload[1], &rawVotes); err != nil {
		return nil, fmt.Errorf("decode byron update votes: %w", err)
	}
	if len(proposals) > 1 {
		return nil, errors.New("byron update payload has several proposals")
	}
	if len(proposals) == 0 && len(rawVotes) == 0 {
		return nil, nil
	}
	votes := make([]any, 0, len(rawVotes))
	for i, v := range rawVotes {
		vote, err := byron.ParseUpdateVote(v)
		if err != nil {
			return nil, fmt.Errorf("byron update vote %d: %w", i, err)
		}
		votes = append(votes, map[string]any{
			"proposal": map[string]any{
				"id": hex.EncodeToString(vote.ProposalId),
			},
			"voter": map[string]any{
				"verificationKey": hex.EncodeToString(vote.VoterVK),
			},
		})
	}
	ret := map[string]any{"votes": votes}
	if len(proposals) == 1 {
		proposal, err := encodeByronUpdateProposal(&proposals[0])
		if err != nil {
			return nil, err
		}
		ret["proposal"] = proposal
	}
	return ret, nil
}

func encodeByronUpdateProposal(
	p *byron.ByronUpdateProposal,
) (map[string]any, error) {
	raw := p.Cbor()
	var fields []cbor.RawMessage
	if _, err := cbor.Decode(raw, &fields); err != nil || len(fields) != 7 {
		return nil, errors.New("malformed byron update proposal")
	}
	var tags map[string][]cbor.RawMessage
	if _, err := cbor.Decode(fields[3], &tags); err != nil {
		return nil, fmt.Errorf("decode byron proposal metadata: %w", err)
	}
	metadata := make(map[string]any, len(tags))
	for tag, entry := range tags {
		var installer []byte
		if len(entry) != 4 {
			return nil, errors.New("malformed byron installer hash")
		}
		if _, err := cbor.Decode(entry[1], &installer); err != nil {
			return nil, fmt.Errorf("decode byron installer hash: %w", err)
		}
		metadata[tag] = hex.EncodeToString(installer)
	}
	parameters, err := encodeByronParametersUpdate(&p.BlockVersionMod)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"version": map[string]any{
			"major": p.BlockVersion.Major,
			"minor": p.BlockVersion.Minor,
			"patch": p.BlockVersion.Unknown,
		},
		"software": map[string]any{
			"appName": p.SoftwareVersion.Name,
			"number":  p.SoftwareVersion.Version,
		},
		"parameters": parameters,
		"metadata":   metadata,
	}, nil
}

func byronPortion(p byron.ByronLovelacePortion) string {
	r := new(big.Rat).SetFrac(
		new(big.Int).SetUint64(uint64(p)),
		big.NewInt(byronLovelacePortionScale),
	)
	return r.Num().String() + "/" + r.Denom().String()
}

// roundHalfEven divides num by den the way Haskell's round does, to the
// nearest integer and to the even one on a tie.
func roundHalfEven(num, den *big.Int) *big.Int {
	quotient, remainder := new(big.Int).QuoRem(num, den, new(big.Int))
	twice := new(big.Int).Lsh(remainder, 1)
	switch twice.CmpAbs(den) {
	case 1:
	case 0:
		if quotient.Bit(0) == 0 {
			return quotient
		}
	default:
		return quotient
	}
	if num.Sign() < 0 {
		return quotient.Sub(quotient, big.NewInt(1))
	}
	return quotient.Add(quotient, big.NewInt(1))
}

// encodeByronParametersUpdate renders the optional parameter changes of an
// update proposal, keeping only the fields the proposal sets.
func encodeByronParametersUpdate(
	m *byron.ByronUpdateProposalBlockVersionMod,
) (map[string]any, error) {
	ret := map[string]any{}
	if len(m.ScriptVersion) == 1 {
		ret["scriptVersion"] = m.ScriptVersion[0]
	}
	if len(m.SlotDuration) == 1 {
		ret["slotDuration"] = jsonInteger{m.SlotDuration[0]}
	}
	for key, values := range map[string][]*big.Int{
		"maxBlockBodySize":      m.MaxBlockSize,
		"maxBlockHeaderSize":    m.MaxHeaderSize,
		"maxTransactionSize":    m.MaxTxSize,
		"maxUpdateProposalSize": m.MaxProposalSize,
	} {
		if len(values) == 1 {
			ret[key] = map[string]any{"bytes": jsonInteger{values[0]}}
		}
	}
	for key, values := range map[string][]byron.ByronLovelacePortion{
		"multiPartyComputationThreshold": m.MpcThd,
		"heavyDelegationThreshold":       m.HeavyDelThd,
		"updateVoteThreshold":            m.UpdateVoteThd,
		"updateProposalThreshold":        m.UpdateProposalThd,
	} {
		if len(values) == 1 {
			ret[key] = byronPortion(values[0])
		}
	}
	if len(m.UpdateImplicit) == 1 {
		ret["updateProposalTimeToLive"] = m.UpdateImplicit[0]
	}
	if len(m.UnlockStakeEpoch) == 1 {
		ret["unlockStakeEpoch"] = m.UnlockStakeEpoch[0]
	}
	if len(m.SoftForkRule) == 1 {
		rule := m.SoftForkRule[0]
		ret["softForkInitThreshold"] = byronPortion(rule.InitThreshold)
		ret["softForkMinThreshold"] = byronPortion(rule.MinThreshold)
		ret["softForkDecrementThreshold"] = byronPortion(
			rule.ThresholdDecrement,
		)
	}
	if len(m.TxFeePolicy) == 1 {
		policy := m.TxFeePolicy[0]
		if policy.SummandNano == nil || policy.MultiplierNano == nil {
			return nil, errors.New("incomplete byron fee policy")
		}
		nano := big.NewInt(1_000_000_000)
		ret["minFeeConstant"] = lovelace(
			roundHalfEven(policy.SummandNano, nano),
		)
		ret["minFeeCoefficient"] = jsonInteger{
			roundHalfEven(policy.MultiplierNano, nano),
		}
	}
	return ret, nil
}

// isNilBlock reports a nil interface or a nil pointer inside one. Only the
// kinds that can be nil are asked, as reflect panics on the rest.
func isNilBlock(block gledger.Block) bool {
	if block == nil {
		return true
	}
	value := reflect.ValueOf(block)
	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func,
		reflect.Interface, reflect.Chan:
		return value.IsNil()
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8,
		reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint,
		reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Uintptr, reflect.Float32, reflect.Float64, reflect.Complex64,
		reflect.Complex128, reflect.Array, reflect.String, reflect.Struct,
		reflect.UnsafePointer:
		return false
	}
	return false
}
