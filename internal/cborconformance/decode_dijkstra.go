// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"fmt"
	"math/big"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
)

// dijkstraProtocolVersion is the protocol version whose decoders the Dijkstra
// rules follow.
const dijkstraProtocolVersion = 12

// dijkstraRationalRules are the rules whose value is one tag-30 rational, and
// dijkstraRationalArrayRules those whose value is an array of them. Dijkstra
// bounds the raw numerator and denominator to Word64, where the earlier eras
// reduce the fraction first, so a wider pair that reduces to a small one is
// valid in Conway and not in Dijkstra.
var (
	dijkstraRationalRules = map[string]struct{}{
		"nonnegative-interval": {},
		"unit-interval":        {},
	}
	dijkstraRationalArrayRules = map[string]struct{}{
		"drep-voting-thresholds": {},
		"ex-unit-prices":         {},
		"pool-voting-thresholds": {},
	}
)

// dijkstraByteRules are the byte-string rules and their length bounds. The
// Dijkstra reference decoders accept the indefinite-length form of a byte
// string, which the Conway ones refuse.
var dijkstraByteRules = map[string][2]int{
	"addr-keyhash":           {28, 28},
	"guardrails-script-hash": {28, 28},
	"hash28":                 {28, 28},
	"policy-id":              {28, 28},
	"pool-keyhash":           {28, 28},
	"script-hash":            {28, 28},
	"auxiliary-data-hash":    {32, 32},
	"hash32":                 {32, 32},
	"script-data-hash":       {32, 32},
	"transaction-id":         {32, 32},
	"vrf-keyhash":            {32, 32},
	"kes-vkey":               {32, 32},
	"vrf-vkey":               {32, 32},
	"vkey":                   {32, 32},
	"signature":              {64, 64},
	"asset-name":             {0, 32},
	"ipv4":                   {4, 4},
	"ipv6":                   {16, 16},
}

// dijkstraTextRules are the text-string rules and their length bounds. Like
// the byte-string rules, they accept the indefinite-length form in Dijkstra.
var dijkstraTextRules = map[string][2]int{
	"dns-name": {0, 128},
	"url":      {0, 128},
}

// dijkstraRecordRules are the rules whose values are ledger records that the
// Dijkstra decoders read through the shared decoders of the earlier eras.
// From protocol version 12 the reference ledger reads a record's array or map
// in either length form (decodeRecordNamed with the fields in its body), while
// before it the record arrays are definite-only (Coders' RecD), which is what
// the shared decoders enforce. The Dijkstra block, transaction, output and
// governance decoders rewrite their input to the definite form first; a sample
// of one of these rules is a record on its own, so it is rewritten here.
// Plutus data, metadata, scripts and the byte-exact rules keep their encoding
// and are not listed.
var dijkstraRecordRules = map[string]struct{}{
	"alonzo-transaction-output":  {},
	"anchor":                     {},
	"babbage-transaction-output": {},
	"bootstrap-witness":          {},
	"certificate":                {},
	"certificates":               {},
	"constitution":               {},
	"cost-models":                {},
	"credential":                 {},
	"drep":                       {},
	"drep-voting-thresholds":     {},
	"ex-unit-prices":             {},
	"ex-units":                   {},
	"gov-action-id":              {},
	"mint":                       {},
	"multiasset-positive-coin":   {},
	"operational-cert":           {},
	"pool-metadata":              {},
	"pool-voting-thresholds":     {},
	"proposal-procedures":        {},
	"protocol-version":           {},
	"relay":                      {},
	"transaction-input":          {},
	"transaction-output":         {},
	"value":                      {},
	"vkeywitness":                {},
	"voter":                      {},
	"voting-procedure":           {},
	"voting-procedures":          {},
	"withdrawals":                {},
}

// dijkstraRecordForm returns raw with its indefinite-length arrays and maps
// rewritten to the definite form when rule is a Dijkstra record rule, and raw
// unchanged otherwise.
func dijkstraRecordForm(rule string, raw []byte) ([]byte, error) {
	if _, ok := dijkstraRecordRules[rule]; !ok {
		return raw, nil
	}
	return dijkstra.DefiniteLengthContainers(raw)
}

// reencodeDijkstra decodes and re-encodes a sample of a rule whose Dijkstra
// form differs from Conway's. It reports false for the rules that follow the
// Conway implementation.
func reencodeDijkstra(rule string, raw []byte) ([]byte, bool, error) {
	if bounds, ok := dijkstraByteRules[rule]; ok {
		encoded, err := reencodeByteString(raw, bounds[0], bounds[1], false)
		return encoded, true, err
	}
	if bounds, ok := dijkstraTextRules[rule]; ok {
		encoded, err := reencodeText(raw, bounds[0], bounds[1], false)
		return encoded, true, err
	}
	if _, ok := dijkstraRationalRules[rule]; ok {
		if err := common.ValidateNonNegativeBoundedRatCBORForVersion(
			raw, dijkstraProtocolVersion,
		); err != nil {
			return nil, true, fmt.Errorf("%s: %w", rule, err)
		}
		return nil, false, nil
	}
	if _, ok := dijkstraRationalArrayRules[rule]; ok {
		if err := common.ValidateNonNegativeBoundedRatArrayCBORForVersion(
			raw, dijkstraProtocolVersion,
		); err != nil {
			return nil, true, fmt.Errorf("%s: %w", rule, err)
		}
		return nil, false, nil
	}
	var (
		encoded []byte
		err     error
	)
	switch rule {
	case "bootstrap-witness":
		// The 32-byte chain code is enforced by the witness set decoder, so
		// the witness goes through it before the shared decoder re-encodes it.
		err = checkDijkstraBootstrapWitness(raw)
		if err == nil {
			return nil, false, nil
		}
	case "babbage-transaction-output", "transaction-output":
		// The Dijkstra output decoder also refuses an empty multiasset map.
		var output dijkstra.DijkstraTransactionOutput
		_, err = cbor.DecodeExact(raw, &output)
		if err == nil {
			return nil, false, nil
		}
	case "multiasset-positive-coin":
		// Conway accepts an empty outer map; Dijkstra does not.
		err = checkNonEmptyMultiAsset[uint64](raw)
		if err == nil {
			return nil, false, nil
		}
	case "value":
		err = checkNonEmptyValue(raw)
		if err == nil {
			return nil, false, nil
		}
	case "block":
		var block ledger.Block
		block, err = ledger.NewBlockFromCbor(
			ledger.BlockTypeDijkstra,
			raw,
			common.VerifyConfig{SkipBodyHashValidation: true},
		)
		if err == nil {
			encoded, err = cbor.Encode(block)
		}
	case "eb-announcement":
		encoded, err = reencodeChecked[ebAnnouncement](
			raw,
			func(value ebAnnouncement) error {
				if len(value.Hash) != common.Blake2b256Size {
					return fmt.Errorf(
						"announced endorser block hash must be %d bytes, got %d",
						common.Blake2b256Size,
						len(value.Hash),
					)
				}
				return nil
			},
		)
	case "header-body":
		encoded, err = reencodeDijkstraHeaderBody(raw)
	case "header":
		var header *dijkstra.DijkstraBlockHeader
		header, err = dijkstra.NewDijkstraBlockHeaderFromCbor(raw)
		if err == nil {
			encoded, err = storedEncoding(header)
		}
	case "block-body":
		encoded, err = reencodeStored[dijkstra.DijkstraBlockBody](raw)
	case "sub-transaction-body":
		encoded, err = reencodeStored[dijkstra.DijkstraSubTransactionBody](raw)
	case "transaction":
		encoded, err = reencodeStored[dijkstra.DijkstraTransaction](raw)
	case "transaction-body":
		encoded, err = reencodeStored[dijkstra.DijkstraTransactionBody](raw)
	case "transaction-witness-set":
		encoded, err = reencodeStored[dijkstra.DijkstraTransactionWitnessSet](
			raw,
		)
	case "redeemers":
		encoded, err = reencodeStored[dijkstra.DijkstraRedeemers](raw)
	case "gov-action":
		encoded, err = reencodeTyped[dijkstra.DijkstraGovAction](raw)
	case "proposal-procedure":
		encoded, err = reencodeTyped[dijkstra.DijkstraProposalProcedure](raw)
	case "protocol-param-update":
		encoded, err = reencodeStored[dijkstra.DijkstraProtocolParameterUpdate](
			raw,
		)
	case "account-balance-interval":
		encoded, err = reencodeTyped[dijkstra.DijkstraAccountBalanceInterval](
			raw,
		)
	case "account-balance-intervals":
		encoded, err = reencodeTyped[dijkstra.DijkstraAccountBalanceIntervals](
			raw,
		)
	default:
		return nil, false, nil
	}
	if err != nil {
		return nil, true, fmt.Errorf("%s: %w", rule, err)
	}
	return encoded, true, nil
}

// ebAnnouncement is the Leios endorser-block announcement a Dijkstra header
// body carries: [announced_eb : hash32, announced_eb_size : uint .size 4].
// The hash decodes as bytes, as the Dijkstra header decoder reads it.
type ebAnnouncement struct {
	cbor.StructAsArray
	Hash []byte
	Size uint32
}

// reencodeDijkstraHeaderBody decodes a header body with the Dijkstra header
// decoder, which accepts the ten Praos fields alone or followed by the two
// Leios fields. The body is wrapped in a header with a zeroed signature of the
// fixed length the header decoder demands, and the decoder keeps the body's
// original bytes.
func reencodeDijkstraHeaderBody(raw []byte) ([]byte, error) {
	// A 448-byte string: major type 2 with a two-byte length.
	signature := append([]byte{0x59, 0x01, 0xc0}, make([]byte, 448)...)
	wrapped := make([]byte, 0, len(raw)+1+len(signature))
	wrapped = append(wrapped, 0x82)
	wrapped = append(wrapped, raw...)
	wrapped = append(wrapped, signature...)
	header, err := dijkstra.NewDijkstraBlockHeaderFromCbor(wrapped)
	if err != nil {
		return nil, err
	}
	return storedEncoding(&header.Body)
}

// checkDijkstraBootstrapWitness decodes raw as the only bootstrap witness of a
// Dijkstra transaction witness set.
func checkDijkstraBootstrapWitness(raw []byte) error {
	set := append([]byte{0xa1, 0x02, 0x81}, raw...)
	var witnesses dijkstra.DijkstraTransactionWitnessSet
	if _, err := cbor.DecodeExact(set, &witnesses); err != nil {
		return err
	}
	return nil
}

// checkNonEmptyMultiAsset rejects an empty multiasset map the way the
// Dijkstra transaction body decoder does.
func checkNonEmptyMultiAsset[T int64 | uint64 | *big.Int](raw []byte) error {
	var assets common.MultiAsset[T]
	if _, err := cbor.DecodeExact(raw, &assets); err != nil {
		return err
	}
	return assets.CheckForEmptyMultiAsset()
}

func checkNonEmptyValue(raw []byte) error {
	var value mary.MaryTransactionOutputValue
	if _, err := cbor.DecodeExact(raw, &value); err != nil {
		return err
	}
	return value.Assets.CheckForEmptyMultiAsset()
}
