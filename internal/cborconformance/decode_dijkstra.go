// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"fmt"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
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
	var (
		encoded []byte
		err     error
	)
	switch rule {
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
