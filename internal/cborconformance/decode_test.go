// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"bytes"
	"strings"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/common"
)

func TestConwayNativeScriptRejectsDijkstraConstructor(t *testing.T) {
	t.Parallel()
	raw, err := cbor.Encode(common.NativeScriptRequireGuard{
		Type: 6,
		Credential: common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: common.CredentialHash{0x01},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "native-script", raw); err == nil {
		t.Fatal("accepted a Dijkstra native script constructor in Conway")
	}
	script, err := cbor.Encode([]any{
		common.ScriptRefTypeNativeScript,
		cbor.RawMessage(raw),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "script", script); err == nil {
		t.Fatal(
			"accepted a Dijkstra native script constructor in a Conway script",
		)
	}
}

func TestConwayRedeemerRejectsDijkstraTag(t *testing.T) {
	t.Parallel()
	raw, err := cbor.Encode([]any{
		uint8(6),
		uint32(0),
		cbor.RawMessage{0x00},
		[]uint64{0, 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "redeemer", raw); err == nil {
		t.Fatal("accepted a Dijkstra redeemer tag in Conway")
	}
}

func TestConwayCorpusShapeConstraints(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		rule string
		raw  []byte
	}{
		{
			name: "wide positive bignum tag",
			rule: "big-int",
			raw:  []byte{0xd8, 2, 0x41, 1},
		},
		{
			name: "wide negative bignum tag",
			rule: "big-int",
			raw:  []byte{0xd8, 3, 0x41, 0},
		},
		{
			name: "widest positive bignum tag",
			rule: "big-int",
			raw:  []byte{0xdb, 0, 0, 0, 0, 0, 0, 0, 2, 0x41, 1},
		},
		{
			name: "widest negative bignum tag",
			rule: "big-int",
			raw:  []byte{0xdb, 0, 0, 0, 0, 0, 0, 0, 3, 0x41, 0},
		},
		{name: "empty certificates", rule: "certificates", raw: []byte{0x80}},
		{
			name: "empty tagged certificates",
			rule: "certificates",
			raw:  []byte{0xd9, 0x01, 0x02, 0x80},
		},
		{
			name: "empty proposals",
			rule: "proposal-procedures",
			raw:  []byte{0x80},
		},
		{
			name: "empty tagged proposals",
			rule: "proposal-procedures",
			raw:  []byte{0xd9, 0x01, 0x02, 0x80},
		},
		{name: "empty mint", rule: "mint", raw: []byte{0xa0}},
		{name: "empty votes", rule: "voting-procedures", raw: []byte{0xa0}},
		{name: "empty withdrawals", rule: "withdrawals", raw: []byte{0xa0}},
		{
			name: "bignum over 64 bytes",
			rule: "big-int",
			raw:  append([]byte{0xc2, 0x58, 0x41}, make([]byte, 65)...),
		},
		{
			name: "execution memory not integer",
			rule: "ex-units",
			raw:  []byte{0x82, 0xf6, 0x00},
		},
		{
			name: "native script threshold not integer",
			rule: "native-script",
			raw:  []byte{0x83, 0x03, 0xf6, 0x80},
		},
		{
			name: "auxiliary native script threshold not integer",
			rule: "auxiliary-scripts",
			raw:  []byte{0x81, 0x83, 0x03, 0xf6, 0x80},
		},
		{
			name: "wrapped native script threshold not integer",
			rule: "script",
			raw:  []byte{0x82, 0x00, 0x83, 0x03, 0xf6, 0x80},
		},
		{
			name: "redeemer tag not integer",
			rule: "redeemer",
			raw:  []byte{0x84, 0xf6, 0x00, 0x00, 0x82, 0x00, 0x00},
		},
		{
			name: "redeemer execution memory not integer",
			rule: "redeemer",
			raw:  []byte{0x84, 0x00, 0x00, 0x00, 0x82, 0xf6, 0x00},
		},
		{
			name: "redeemer map key tag not integer",
			rule: "redeemers",
			raw:  []byte{0xa1, 0x82, 0xf6, 0x00, 0x82, 0x00, 0x82, 0x00, 0x00},
		},
		{
			name: "redeemer array execution memory not integer",
			rule: "redeemers",
			raw:  []byte{0x81, 0x84, 0x00, 0x00, 0x00, 0x82, 0xf6, 0x00},
		},
		{
			name: "redeemer map execution memory not integer",
			rule: "redeemers",
			raw:  []byte{0xa1, 0x82, 0x00, 0x00, 0x82, 0x00, 0x82, 0xf6, 0x00},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := reencode(EraConway, test.rule, test.raw); err == nil {
				t.Fatalf("accepted invalid %s CBOR", test.rule)
			}
		})
	}
}

func TestBoundedBytesLimitAppliesToEachChunk(t *testing.T) {
	t.Parallel()
	chunk := append([]byte{0x58, 64}, bytes.Repeat([]byte{7}, 64)...)
	wire := append(append(append([]byte{0x5f}, chunk...), chunk...), 0xff)
	encoded, err := reencode(EraConway, "bounded-bytes", wire)
	if err != nil {
		t.Fatal(err)
	}
	var decoded []byte
	if _, err := cbor.DecodeExact(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, bytes.Repeat([]byte{7}, 128)) {
		t.Fatal("chunk contents changed")
	}
	for _, invalid := range [][]byte{
		append([]byte{0x58, 128}, bytes.Repeat([]byte{7}, 128)...),
		append(append([]byte{0x5f, 0x58, 65}, bytes.Repeat([]byte{7}, 65)...), 0xff),
	} {
		if _, err := reencode(EraConway, "bounded-bytes", invalid); err == nil {
			t.Fatal("accepted a byte string chunk longer than 64 bytes")
		}
	}
}

func TestConwayHeaderBodyRejectsIndefiniteVRFResult(t *testing.T) {
	t.Parallel()
	fields := []cbor.RawMessage{
		{0x00}, {0x00}, {0xf6}, {0x40}, {0x40},
		{0x9f, 0x40, 0x40, 0xff}, {0x00}, {0x40}, {0x80}, {0x82, 0x00, 0x00},
	}
	raw, err := cbor.Encode(fields)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateConwayHeaderBodyCBOR(raw); err == nil {
		t.Fatal("accepted an indefinite header-body VRF result")
	}
}

func TestConwayVotingProcedureRejectsIndefiniteArray(t *testing.T) {
	t.Parallel()
	if _, err := reencode(EraConway, "voting-procedure", []byte{0x9f, 0x01, 0xf6, 0xff}); err == nil {
		t.Fatal("accepted an indefinite Conway voting procedure")
	}
}

func TestConwayAuxiliaryDataEnforcesMetadataValueLimit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		value    any
		wantFail bool
	}{
		{name: "text at limit", value: strings.Repeat("x", 64)},
		{name: "text above limit", value: strings.Repeat("x", 65), wantFail: true},
		{name: "bytes at limit", value: make([]byte, 64)},
		{name: "bytes above limit", value: make([]byte, 65), wantFail: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			metadata, err := cbor.Encode(map[uint]any{0: test.value})
			if err != nil {
				t.Fatal(err)
			}
			fields, err := cbor.Encode(map[uint]cbor.RawMessage{0: metadata})
			if err != nil {
				t.Fatal(err)
			}
			raw, err := cbor.Encode(cbor.RawTag{
				Number:  cbor.CborTagMap,
				Content: fields,
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = reencode(EraConway, "auxiliary-data", raw)
			if test.wantFail && err == nil {
				t.Fatal("accepted metadata value over the 64-byte limit")
			}
			if !test.wantFail && err != nil {
				t.Fatalf("rejected metadata value at the limit: %v", err)
			}
		})
	}
}

func TestConwayDataRequiresTag24WrappedPlutusData(t *testing.T) {
	t.Parallel()
	inner := []byte{0x01}
	wrapper, err := cbor.Encode(cbor.WrappedCbor(inner))
	if err != nil {
		t.Fatal(err)
	}
	got, err := reencode(EraConway, "data", wrapper)
	if err != nil {
		t.Fatalf("rejected tag 24 wrapping valid Plutus data: %v", err)
	}
	want, err := cbor.Encode(cbor.WrappedCbor(inner))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Fatalf("re-encoded data = %x, want %x", got, want)
	}

	plainBytes, err := cbor.Encode(inner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "data", plainBytes); err == nil {
		t.Fatal("accepted Plutus data without the required tag 24 wrapper")
	}
	if _, err := reencode(EraConway, "data", []byte{0xd8, 0x18, 0x5f, 0x41, 0x80, 0xff}); err == nil {
		t.Fatal("accepted an indefinite byte string around tag 24 Plutus data")
	}
}

func TestConwayPoolMetadataRejectsIndefiniteStrings(t *testing.T) {
	t.Parallel()
	hash := append([]byte{0x58, 0x20}, make([]byte, 32)...)
	validFields := []cbor.RawMessage{{0x60}, hash}
	valid, err := cbor.Encode(validFields)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "pool-metadata", valid); err != nil {
		t.Fatalf("rejected definite pool metadata: %v", err)
	}

	indefiniteArray := append([]byte{0x9f}, validFields[0]...)
	indefiniteArray = append(indefiniteArray, hash...)
	indefiniteArray = append(indefiniteArray, 0xff)
	if _, err := reencode(EraConway, "pool-metadata", indefiniteArray); err != nil {
		t.Fatalf("rejected a valid indefinite outer array: %v", err)
	}

	indefiniteURL := append([]byte{0x82, 0x7f, 0x61, 'a', 0xff}, hash...)
	if _, err := reencode(EraConway, "pool-metadata", indefiniteURL); err == nil {
		t.Fatal("accepted an indefinite pool metadata URL")
	}
	indefiniteHash := append(
		[]byte{0x82, 0x60, 0x5f, 0x58, 0x20},
		make([]byte, 32)...)
	indefiniteHash = append(indefiniteHash, 0xff)
	if _, err := reencode(EraConway, "pool-metadata", indefiniteHash); err == nil {
		t.Fatal("accepted an indefinite pool metadata hash")
	}
}

func TestConwayMultiAssetRejectsIndefiniteStrings(t *testing.T) {
	t.Parallel()
	policyID := append([]byte{0x58, 0x1c}, make([]byte, 28)...)
	valid := append([]byte{0xa1}, policyID...)
	valid = append(valid, 0xa1, 0x41, 'a', 0x01)
	indefinite := append([]byte{0xa1}, policyID...)
	indefinite = append(indefinite, 0xa1, 0x5f, 0x41, 'a', 0xff, 0x01)

	for _, rule := range []string{"mint", "multiasset-positive-coin"} {
		t.Run(rule, func(t *testing.T) {
			t.Parallel()
			if _, err := reencode(EraConway, rule, valid); err != nil {
				t.Fatalf("rejected definite asset name: %v", err)
			}
			if _, err := reencode(EraConway, rule, indefinite); err == nil {
				t.Fatal("accepted an indefinite asset-name byte string")
			}
		})
	}
}

func TestConwayMetadataRejectsDuplicateLabels(t *testing.T) {
	t.Parallel()
	if _, err := reencode(EraConway, "metadata", []byte{0xa2, 0x01, 0x80, 0x01, 0x80}); err == nil {
		t.Fatal("accepted duplicate top-level metadata labels")
	}
}

func TestConwayTransactionBodyRejectsNullFieldValues(t *testing.T) {
	t.Parallel()
	if _, err := reencode(EraConway, "transaction-body", []byte{0xa1, 0x03, 0xf6}); err == nil {
		t.Fatal("accepted a null transaction-body field value")
	}
}

func TestConwayBlockRejectsNullMapAndArrayFields(t *testing.T) {
	t.Parallel()
	if err := validateConwayBlockCBOR([]byte{0x85, 0x80, 0x80, 0x80, 0xf6, 0x80}); err == nil {
		t.Fatal("accepted null for the block auxiliary-data map")
	}
	if err := validateConwayBlockCBOR([]byte{0x85, 0x80, 0x80, 0x80, 0xa0, 0xf6}); err == nil {
		t.Fatal("accepted null for the block invalid-transaction array")
	}
	if err := validateConwayBlockCBOR([]byte{0x84, 0x80, 0x80, 0x80, 0xa0}); err != nil {
		t.Fatalf(
			"rejected a block without optional invalid-transaction indices: %v",
			err,
		)
	}
}

func TestConwayBlockRejectsUnorderedInvalidTransactionIndexes(t *testing.T) {
	t.Parallel()
	for _, indexes := range [][]uint64{{0, 0}, {1, 0}} {
		raw, err := cbor.Encode(
			[]any{[]any{}, []any{}, []any{}, map[uint]any{}, indexes},
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := validateConwayBlockCBOR(raw); err == nil {
			t.Fatalf("accepted invalid transaction indexes %v", indexes)
		}
	}
}

func TestConwayOperationalCertRejectsIndefiniteByteStrings(t *testing.T) {
	t.Parallel()
	valid, err := cbor.Encode([]any{
		make([]byte, 32), uint64(0), uint64(0), make([]byte, 64),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "operational-cert", valid); err != nil {
		t.Fatalf("rejected definite operational certificate: %v", err)
	}

	indefinite := append([]byte{0x84, 0x5f, 0x58, 0x20}, make([]byte, 32)...)
	indefinite = append(indefinite, 0xff, 0x00, 0x00, 0x5f, 0x58, 0x40)
	indefinite = append(indefinite, make([]byte, 64)...)
	indefinite = append(indefinite, 0xff, 0xff)
	if _, err := reencode(EraConway, "operational-cert", indefinite); err == nil {
		t.Fatal("accepted indefinite operational certificate byte strings")
	}
}

func TestConwayConstitutionRejectsIndefiniteScriptHash(t *testing.T) {
	t.Parallel()
	indefiniteHash := append(
		[]byte{0x82, 0x82, 0x60, 0x58, 0x20},
		make([]byte, 32)...)
	indefiniteHash = append(indefiniteHash, 0xff, 0x5f, 0x58, 0x1c)
	indefiniteHash = append(indefiniteHash, make([]byte, 28)...)
	indefiniteHash = append(indefiniteHash, 0xff)
	if err := validateConwayConstitutionCBOR(indefiniteHash); err == nil {
		t.Fatal("accepted an indefinite constitution script hash")
	}

	validNull := []byte{0x82, 0x82, 0x60, 0x58, 0x20}
	validNull = append(validNull, make([]byte, 32)...)
	validNull = append(validNull, 0xf6)
	if err := validateConwayConstitutionCBOR(validNull); err != nil {
		t.Fatalf("rejected a constitution with no script hash: %v", err)
	}
}

func TestConwayConstitutionRejectsIndefiniteOuterArray(t *testing.T) {
	t.Parallel()
	anchor, err := cbor.Encode(common.GovAnchor{
		Url:      "https://example.com",
		DataHash: [32]byte{},
	})
	if err != nil {
		t.Fatal(err)
	}
	valid, err := cbor.Encode([]cbor.RawMessage{anchor, {0xf6}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "constitution", valid); err != nil {
		t.Fatalf("rejected a definite constitution array: %v", err)
	}

	indefinite := append([]byte{0x9f}, valid[1:]...)
	indefinite = append(indefinite, 0xff)
	if _, err := reencode(EraConway, "constitution", indefinite); err == nil {
		t.Fatal("accepted an indefinite constitution array")
	}
}

func TestConwayMetadatumEnforcesMetadataValueLimit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		value    any
		wantFail bool
	}{
		{name: "text at limit", value: strings.Repeat("x", 64)},
		{name: "text above limit", value: strings.Repeat("x", 65), wantFail: true},
		{name: "bytes at limit", value: make([]byte, 64)},
		{name: "bytes above limit", value: make([]byte, 65), wantFail: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw, err := cbor.Encode(test.value)
			if err != nil {
				t.Fatal(err)
			}
			_, err = reencode(EraConway, "metadatum", raw)
			if test.wantFail && err == nil {
				t.Fatal("accepted metadata value over the 64-byte limit")
			}
			if !test.wantFail && err != nil {
				t.Fatalf("rejected metadata value at the limit: %v", err)
			}
		})
	}
}

func TestConwayCostModelsRejectNullParameters(t *testing.T) {
	t.Parallel()
	if _, err := reencode(EraConway, "cost-models", []byte{0xa1, 0x03, 0x82, 0xf6, 0x00}); err == nil {
		t.Fatal("accepted null as a cost-model integer")
	}
	if _, err := reencode(EraConway, "cost-models", []byte{0xa1, 0x03, 0x82, 0x01, 0x00}); err != nil {
		t.Fatalf("rejected integer cost-model parameters: %v", err)
	}
}

func TestConwayWithdrawalsRejectNullAmounts(t *testing.T) {
	t.Parallel()
	address := make([]byte, 29)
	address[0] = 0xe0
	key, err := cbor.Encode(cbor.NewByteString(address))
	if err != nil {
		t.Fatal(err)
	}
	invalid := append([]byte{0xa1}, key...)
	invalid = append(invalid, 0xf6)
	if _, err := reencode(EraConway, "withdrawals", invalid); err == nil {
		t.Fatal("accepted null as a withdrawal amount")
	}
	valid := append([]byte{0xa1}, key...)
	valid = append(valid, 0x00)
	if _, err := reencode(EraConway, "withdrawals", valid); err != nil {
		t.Fatalf("rejected an unsigned withdrawal amount: %v", err)
	}
}

func TestConwayWithdrawalsUseLedgerMapOrder(t *testing.T) {
	t.Parallel()
	hash := bytes.Repeat([]byte{0x33}, common.AddressHashSize)
	testnetScript, err := common.NewAddressFromParts(
		common.AddressTypeNoneScript,
		common.AddressNetworkTestnet,
		nil,
		hash,
	)
	if err != nil {
		t.Fatal(err)
	}
	testnetKey, err := common.NewAddressFromParts(
		common.AddressTypeNoneKey,
		common.AddressNetworkTestnet,
		nil,
		hash,
	)
	if err != nil {
		t.Fatal(err)
	}
	mainnetKey, err := common.NewAddressFromParts(
		common.AddressTypeNoneKey,
		common.AddressNetworkMainnet,
		nil,
		hash,
	)
	if err != nil {
		t.Fatal(err)
	}
	values := map[*common.Address]uint64{
		&mainnetKey:    3,
		&testnetKey:    2,
		&testnetScript: 1,
	}
	raw, err := cbor.Encode(values)
	if err != nil {
		t.Fatal(err)
	}
	actual, err := reencodeWithdrawals(raw)
	if err != nil {
		t.Fatal(err)
	}
	addresses := []*common.Address{&testnetScript, &testnetKey, &mainnetKey}
	amounts := []uint64{1, 2, 3}
	expected := []byte{0xa3}
	for i, address := range addresses {
		encodedAddress, err := cbor.Encode(address)
		if err != nil {
			t.Fatal(err)
		}
		encodedAmount, err := cbor.Encode(amounts[i])
		if err != nil {
			t.Fatal(err)
		}
		expected = append(expected, encodedAddress...)
		expected = append(expected, encodedAmount...)
	}
	if !bytes.Equal(actual, expected) {
		t.Fatalf(
			"ledger-ordered withdrawal map = %x, want %x",
			actual,
			expected,
		)
	}
	if bytes.Equal(actual, raw) {
		t.Fatal(
			"input already used ledger ordering; fixture does not distinguish encoders",
		)
	}
}

func TestConwayProtocolVersionUsesSpecifiedIntegerWidths(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		rule     string
		raw      []byte
		wantFail bool
	}{
		{
			name: "maximum minor version",
			rule: "protocol-version",
			raw:  []byte{0x82, 0x00, 0x1a, 0xff, 0xff, 0xff, 0xff},
		},
		{
			name: "indefinite version array",
			rule: "protocol-version",
			raw:  []byte{0x9f, 0x00, 0x01, 0xff},
		},
		{
			name: "major version limit",
			rule: "major-protocol-version",
			raw:  []byte{0x0d},
		},
		{
			name:     "major version above limit",
			rule:     "major-protocol-version",
			raw:      []byte{0x0e},
			wantFail: true,
		},
		{
			name:     "protocol major above limit",
			rule:     "protocol-version",
			raw:      []byte{0x82, 0x0e, 0x00},
			wantFail: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := reencode(EraConway, test.rule, test.raw)
			if test.wantFail && err == nil {
				t.Fatal("accepted an out-of-range major protocol version")
			}
			if !test.wantFail && err != nil {
				t.Fatalf("rejected a protocol version in range: %v", err)
			}
		})
	}
}

func TestConwayAuxiliaryDataMapRejectsNullScript(t *testing.T) {
	t.Parallel()
	content, err := cbor.Encode(map[uint][]any{2: {nil}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := cbor.Encode(
		cbor.RawTag{Number: cbor.CborTagMap, Content: content},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "auxiliary-data-map", raw); err == nil {
		t.Fatal("accepted null as an auxiliary script")
	}
}

func TestConwayTransactionOutputMapsRequireAddressAndValue(t *testing.T) {
	t.Parallel()
	address := make([]byte, 29)
	address[0] = 0x61
	raw, err := cbor.Encode(map[uint]any{0: cbor.NewByteString(address)})
	if err != nil {
		t.Fatal(err)
	}
	for _, rule := range []string{"transaction-output", "babbage-transaction-output"} {
		t.Run(rule, func(t *testing.T) {
			if _, err := reencode(EraConway, rule, raw); err == nil {
				t.Fatal(
					"accepted a map output without its required value field",
				)
			}
		})
	}
}

func TestConwayProposalProceduresRejectDuplicateElements(t *testing.T) {
	t.Parallel()
	rewardAccount := make([]byte, 29)
	rewardAccount[0] = 0xe0
	proposal, err := cbor.Encode([]any{
		uint64(0),
		cbor.NewByteString(rewardAccount),
		[]any{uint8(6)},
		[]any{"", cbor.NewByteString(make([]byte, 32))},
	})
	if err != nil {
		t.Fatal(err)
	}
	setContent, err := cbor.Encode([]cbor.RawMessage{proposal, proposal})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := cbor.Encode(
		cbor.RawTag{Number: cbor.CborTagSet, Content: setContent},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "proposal-procedures", raw); err == nil {
		t.Fatal("accepted duplicate Conway proposal procedures")
	}
}

func TestConwayCertificateSetsCanonicalizePoolOwners(t *testing.T) {
	t.Parallel()
	operator := make([]byte, 28)
	vrfKeyHash := make([]byte, 32)
	rewardAccount := make([]byte, 29)
	rewardAccount[0] = 0xe0
	owner := make([]byte, 28)
	poolCertificate, err := cbor.Encode([]any{
		uint64(common.CertificateTypePoolRegistration),
		cbor.NewByteString(operator),
		cbor.NewByteString(vrfKeyHash),
		uint64(1),
		uint64(1),
		common.NewGenesisRat(1, 2),
		cbor.NewByteString(rewardAccount),
		[]any{cbor.NewByteString(owner)},
		[]any{},
		nil,
	})
	if err != nil {
		t.Fatal(err)
	}
	bareSet, err := cbor.Encode([]cbor.RawMessage{poolCertificate})
	if err != nil {
		t.Fatal(err)
	}

	got, err := reencode(EraConway, "certificates", bareSet)
	if err != nil {
		t.Fatalf("re-encode certificate set: %v", err)
	}
	canonicalCertificate, err := reencode(
		EraConway,
		"certificate",
		poolCertificate,
	)
	if err != nil {
		t.Fatalf("re-encode pool registration certificate: %v", err)
	}
	items, err := cbor.Encode([]cbor.RawMessage{canonicalCertificate})
	if err != nil {
		t.Fatal(err)
	}
	want, err := cbor.Encode(cbor.RawTag{
		Number:  cbor.CborTagSet,
		Content: items,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("re-encoded certificate set = %x, want %x", got, want)
	}
}

func TestConwayProposalProcedureSetsUseTag258(t *testing.T) {
	t.Parallel()
	rewardAccount := make([]byte, 29)
	rewardAccount[0] = 0xe0
	anchorHash := make([]byte, 32)
	proposal, err := cbor.Encode([]any{
		uint64(0),
		cbor.NewByteString(rewardAccount),
		[]any{uint64(common.GovActionTypeInfo)},
		[]any{"", cbor.NewByteString(anchorHash)},
	})
	if err != nil {
		t.Fatal(err)
	}
	bareSet, err := cbor.Encode([]cbor.RawMessage{proposal})
	if err != nil {
		t.Fatal(err)
	}
	canonicalProposal, err := reencode(
		EraConway,
		"proposal-procedure",
		proposal,
	)
	if err != nil {
		t.Fatalf("re-encode proposal procedure: %v", err)
	}
	items, err := cbor.Encode([]cbor.RawMessage{canonicalProposal})
	if err != nil {
		t.Fatal(err)
	}
	want, err := cbor.Encode(
		cbor.RawTag{Number: cbor.CborTagSet, Content: items},
	)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reencode(EraConway, "proposal-procedures", bareSet)
	if err != nil {
		t.Fatalf("re-encode proposal-procedure set: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("re-encoded proposal-procedure set = %x, want %x", got, want)
	}
}

func TestBabbageTransactionOutputUsesLedgerEncoding(t *testing.T) {
	t.Parallel()
	address := make([]byte, 29)
	address[0] = 0x61
	datumHash := make([]byte, 32)
	for _, test := range []struct {
		name          string
		fields        map[uint]any
		want          []any
		wantMapOutput bool
	}{
		{
			name:   "map without datum re-encodes as legacy array",
			fields: map[uint]any{0: cbor.NewByteString(address), 1: uint64(5)},
			want:   []any{cbor.NewByteString(address), uint64(5)},
		},
		{
			name: "datum hash map re-encodes as legacy array",
			fields: map[uint]any{
				0: cbor.NewByteString(address),
				1: uint64(5),
				2: []any{uint64(babbage.DatumOptionTypeHash), cbor.NewByteString(datumHash)},
			},
			want: []any{
				cbor.NewByteString(address),
				uint64(5),
				cbor.NewByteString(datumHash),
			},
		},
		{
			name: "inline datum remains a map",
			fields: map[uint]any{
				0: cbor.NewByteString(address),
				1: uint64(5),
				2: []any{uint64(babbage.DatumOptionTypeData), cbor.Tag{Number: cbor.CborTagCbor, Content: []byte{0x01}}},
			},
			wantMapOutput: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw, err := cbor.Encode(test.fields)
			if err != nil {
				t.Fatal(err)
			}
			got, err := reencode(EraConway, "babbage-transaction-output", raw)
			if err != nil {
				t.Fatalf("re-encode output: %v", err)
			}
			if test.wantMapOutput {
				if len(got) == 0 || got[0]>>5 != 5 {
					t.Fatalf("re-encoded output = %x, want a map", got)
				}
				return
			}
			want, err := cbor.Encode(test.want)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("re-encoded output = %x, want %x", got, want)
			}
		})
	}
}

func TestConwayHardForkActionRejectsOversizedProtocolVersion(t *testing.T) {
	t.Parallel()
	raw, err := cbor.Encode([]any{
		uint8(1),
		nil,
		[]uint64{4, 77_120_077_821_055},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraConway, "gov-action", raw); err == nil {
		t.Fatal("accepted a hard-fork action with a minor version above uint32")
	}
}

func TestReencodeRejectsUndefinedWhereNullIsAllowed(t *testing.T) {
	t.Parallel()
	// A voting procedure may carry a null anchor but never undefined.
	if _, err := reencode(EraConway, "voting-procedure", []byte{0x82, 0x00, 0xf6}); err != nil {
		t.Fatalf("voting procedure with a null anchor rejected: %v", err)
	}
	if _, err := reencode(EraConway, "voting-procedure", []byte{0x82, 0x00, 0xf7}); err == nil {
		t.Fatal("voting procedure with an undefined anchor accepted")
	}
}

func TestReencodeCertificateNulls(t *testing.T) {
	t.Parallel()
	hash := make([]byte, 28)
	stakeVoteRegDeleg := func(coin any) []byte {
		raw, err := cbor.Encode([]any{13, []any{1, hash}, hash, []any{2}, coin})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	regDRep := func(anchor any) []byte {
		raw, err := cbor.Encode([]any{16, []any{0, hash}, 500000000, anchor})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if _, err := reencode(EraConway, "certificate", stakeVoteRegDeleg(2000000)); err != nil {
		t.Fatalf("certificate with a deposit rejected: %v", err)
	}
	if _, err := reencode(EraConway, "certificate", stakeVoteRegDeleg(nil)); err == nil {
		t.Fatal("certificate with a null deposit accepted")
	}
	if _, err := reencode(EraConway, "certificate", regDRep(nil)); err != nil {
		t.Fatalf("DRep registration with a null anchor rejected: %v", err)
	}
}

func testHeaderBody(t *testing.T) []byte {
	t.Helper()
	raw, err := cbor.Encode([]any{
		1, 2, make([]byte, 32), make([]byte, 32), make([]byte, 32),
		[]any{make([]byte, 64), make([]byte, 80)},
		3, make([]byte, 32),
		[]any{make([]byte, 32), 1, 2, make([]byte, 64)},
		[]any{10, 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// indefiniteArray rewrites the definite array head of raw, which holds fewer
// than 24 items, as an indefinite one around the same items.
func indefiniteArray(raw []byte) []byte {
	out := append([]byte{0x9f}, raw[1:]...)
	return append(out, 0xff)
}

func TestReencodeHeaderRequiresDefiniteRecords(t *testing.T) {
	t.Parallel()
	body := testHeaderBody(t)
	header := func(headerBody []byte) []byte {
		raw := []byte{0x82}
		raw = append(raw, headerBody...)
		raw = append(raw, 0x59, 0x01, 0xc0)
		return append(raw, make([]byte, 448)...)
	}
	if _, err := reencode(EraConway, "header-body", body); err != nil {
		t.Fatalf("definite header body rejected: %v", err)
	}
	if _, err := reencode(EraConway, "header", header(body)); err != nil {
		t.Fatalf("definite header rejected: %v", err)
	}
	if _, err := reencode(EraConway, "header-body", indefiniteArray(body)); err == nil {
		t.Fatal("indefinite header body accepted")
	}
	if _, err := reencode(EraConway, "header", header(indefiniteArray(body))); err == nil {
		t.Fatal("header with an indefinite header body accepted")
	}
	outer := indefiniteArray(header(body))
	if _, err := reencode(EraConway, "header", outer); err == nil {
		t.Fatal("indefinite header accepted")
	}
}

// A certificate set is held to the same null rules as a lone certificate.
func TestReencodeCertificatesRejectsNullFields(t *testing.T) {
	t.Parallel()
	hash := make([]byte, 28)
	stakeVoteRegDeleg := func(coin any) []any {
		return []any{13, []any{1, hash}, hash, []any{2}, coin}
	}
	encodeSet := func(certificate []any) []byte {
		raw, err := cbor.Encode(
			cbor.Tag{Number: 258, Content: []any{certificate}},
		)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if _, err := reencode(
		EraConway,
		"certificates",
		encodeSet(stakeVoteRegDeleg(2000000)),
	); err != nil {
		t.Fatalf("certificate set with a deposit rejected: %v", err)
	}
	if _, err := reencode(
		EraConway,
		"certificates",
		encodeSet(stakeVoteRegDeleg(nil)),
	); err == nil {
		t.Fatal("certificate set with a null deposit accepted")
	}
}
