// Copyright 2026 Blink Labs Software

package cborconformance

import (
	"bytes"
	"errors"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/common"
)

func TestReencodeHasDecoderForEveryRule(t *testing.T) {
	t.Parallel()
	for _, era := range []Era{EraConway, EraDijkstra} {
		for _, rule := range era.rules() {
			_, err := reencode(era, rule, []byte{0x00})
			if errors.Is(err, errUnsupportedRule) {
				t.Errorf("%s rule %s has no decoder", era, rule)
			}
		}
	}
}

func TestReencodeReportsUnsupportedRuleBeforeCheckingBytes(t *testing.T) {
	t.Parallel()
	for _, raw := range [][]byte{
		{0xf6},
		{0xf7},
		{0x81, 0xf7},
		{0xff},
		{},
	} {
		for _, era := range []Era{EraConway, EraDijkstra} {
			_, err := reencode(era, "no-such-rule", raw)
			if !errors.Is(err, errUnsupportedRule) {
				t.Errorf(
					"%s sample %x: error %v, want %v",
					era,
					raw,
					err,
					errUnsupportedRule,
				)
			}
		}
	}
}

func TestDijkstraEBAnnouncement(t *testing.T) {
	t.Parallel()
	hash := append([]byte{0x58, 0x20}, make([]byte, 32)...)
	valid := append(append([]byte{0x82}, hash...), 0x1a, 0xff, 0xff, 0xff, 0xff)
	if _, err := reencode(EraDijkstra, "eb-announcement", valid); err != nil {
		t.Fatalf("rejected a valid announcement: %v", err)
	}
	chunked := append(append([]byte{0x82, 0x5f}, hash...), 0xff, 0x00)
	if _, err := reencode(EraDijkstra, "eb-announcement", chunked); err != nil {
		t.Fatalf("rejected an announcement with a chunked hash: %v", err)
	}
	for name, raw := range map[string][]byte{
		"null": {0xf6},
		"size above u32": append(
			append([]byte{0x82}, hash...),
			0x1b, 0, 0, 0, 1, 0, 0, 0, 0,
		),
		"short hash":  {0x82, 0x41, 0x00, 0x00},
		"one element": append([]byte{0x81}, hash...),
	} {
		if _, err := reencode(EraDijkstra, "eb-announcement", raw); err == nil {
			t.Errorf("accepted an invalid announcement: %s", name)
		}
	}
}

func dijkstraHeaderBodyFields(t *testing.T) []cbor.RawMessage {
	t.Helper()
	var fields []cbor.RawMessage
	for _, field := range []any{
		uint64(0),
		uint64(0),
		nil,
		make([]byte, 32),
		make([]byte, 32),
		[]any{make([]byte, 64), make([]byte, 80)},
		uint64(0),
		make([]byte, 32),
		[]any{make([]byte, 32), uint64(0), uint64(0), make([]byte, 64)},
		[]any{uint64(12), uint64(0)},
	} {
		encoded, err := cbor.Encode(field)
		if err != nil {
			t.Fatal(err)
		}
		fields = append(fields, encoded)
	}
	return fields
}

func TestDijkstraHeaderBodyAcceptsLeiosExtension(t *testing.T) {
	t.Parallel()
	praos, err := cbor.Encode(dijkstraHeaderBodyFields(t))
	if err != nil {
		t.Fatal(err)
	}
	leios, err := cbor.Encode(
		append(
			dijkstraHeaderBodyFields(t),
			cbor.RawMessage{0xf4},
			cbor.RawMessage{0xf6},
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	indefinite := append([]byte{0x9f}, leios[1:]...)
	indefinite = append(indefinite, 0xff)
	for name, raw := range map[string][]byte{
		"praos":      praos,
		"leios":      leios,
		"indefinite": indefinite,
	} {
		encoded, err := reencode(EraDijkstra, "header-body", raw)
		if err != nil {
			t.Errorf("%s: rejected a Dijkstra header body: %v", name, err)
			continue
		}
		if !bytes.Equal(encoded, raw) {
			t.Errorf("%s: re-encoding %x, want %x", name, encoded, raw)
		}
	}
	if _, err := reencode(EraConway, "header-body", leios); err == nil {
		t.Fatal("accepted a 12-field header body in Conway")
	}
	eleven, err := cbor.Encode(
		append(dijkstraHeaderBodyFields(t), cbor.RawMessage{0xf4}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraDijkstra, "header-body", eleven); err == nil {
		t.Fatal("accepted an 11-field Dijkstra header body")
	}
}

func TestDijkstraProposalProcedureReencodes(t *testing.T) {
	t.Parallel()
	rewardAccount := append([]byte{0xe0}, make([]byte, 28)...)
	raw, err := cbor.Encode([]any{
		uint64(1),
		rewardAccount,
		[]any{uint64(6)},
		[]any{"https://example.com", make([]byte, 32)},
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := reencode(EraDijkstra, "proposal-procedure", raw)
	if err != nil {
		t.Fatalf("rejected a Dijkstra proposal procedure: %v", err)
	}
	if !bytes.Equal(encoded, raw) {
		t.Fatalf("re-encoding %x, want %x", encoded, raw)
	}
}

func TestDijkstraScriptsAcceptDijkstraForms(t *testing.T) {
	t.Parallel()
	guard, err := cbor.Encode(common.NativeScriptRequireGuard{
		Type: 6,
		Credential: common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: common.CredentialHash{0x01},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraDijkstra, "native-script", guard); err != nil {
		t.Fatalf("rejected a Dijkstra guard native script: %v", err)
	}
	if _, err := reencode(
		EraDijkstra,
		"native-script",
		[]byte{0x81, 0x07},
	); err == nil {
		t.Fatal("accepted native script constructor 7")
	}
	wrappedGuard, err := cbor.Encode([]any{
		common.ScriptRefTypeNativeScript,
		cbor.RawMessage(guard),
	})
	if err != nil {
		t.Fatal(err)
	}
	plutusV4, err := cbor.Encode([]any{
		common.ScriptRefTypePlutusV4,
		[]byte{0x01, 0x02},
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{
		"guard native script": wrappedGuard,
		"Plutus V4":           plutusV4,
	} {
		encoded, err := reencode(EraDijkstra, "script", raw)
		if err != nil {
			t.Errorf("%s: rejected a Dijkstra script: %v", name, err)
			continue
		}
		if !bytes.Equal(encoded, raw) {
			t.Errorf("%s: re-encoding %x, want %x", name, encoded, raw)
		}
	}
	if _, err := reencode(EraConway, "script", plutusV4); err == nil {
		t.Fatal("accepted a Plutus V4 script in Conway")
	}
	plutusV5, err := cbor.Encode([]any{uint(5), []byte{0x01}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reencode(EraDijkstra, "script", plutusV5); err == nil {
		t.Fatal("accepted script type 5 in Dijkstra")
	}
}

func TestDijkstraScriptContainersAcceptDijkstraForms(t *testing.T) {
	t.Parallel()
	guard, err := cbor.Encode(common.NativeScriptRequireGuard{
		Type: 6,
		Credential: common.Credential{
			CredType:   common.CredentialTypeAddrKeyHash,
			Credential: common.CredentialHash{0x01},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	encodeAuxiliaryData := func(fields map[uint]any) []byte {
		encoded, err := cbor.Encode(
			cbor.Tag{Number: cbor.CborTagMap, Content: fields},
		)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	guardArray, err := cbor.Encode([]any{
		map[uint]any{},
		[]cbor.RawMessage{guard},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The auxiliary_scripts rule is a sequence of timelocks, which admit no
	// require-guard script in either era.
	auxiliaryScripts, err := cbor.Encode([]cbor.RawMessage{
		append([]byte{0x82, 0x02, 0x81}, guard...),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, era := range []Era{EraConway, EraDijkstra} {
		if _, err := reencode(era, "auxiliary-scripts", auxiliaryScripts); err == nil {
			t.Errorf("%s accepted a require-guard auxiliary script", era)
		}
	}
	indefiniteKeyHashScripts := append(
		[]byte{0x81, 0x82, 0x00, 0x5f, 0x58, 0x1c},
		make([]byte, 28)...,
	)
	indefiniteKeyHashScripts = append(indefiniteKeyHashScripts, 0xff)
	// The ledger decodes a key hash as a definite-length byte string in
	// every era, Dijkstra included.
	for _, era := range []Era{EraConway, EraDijkstra} {
		if _, err := reencode(era, "auxiliary-scripts", indefiniteKeyHashScripts); err == nil {
			t.Errorf("%s accepted an indefinite-length key hash", era)
		}
	}
	for _, test := range []struct {
		name string
		rule string
		raw  []byte
	}{
		{name: "Plutus V4 language", rule: "language", raw: []byte{0x03}},
		{
			name: "guard in auxiliary-data array",
			rule: "auxiliary-data-array",
			raw:  guardArray,
		},
		{
			name: "guard in auxiliary-data map",
			rule: "auxiliary-data-map",
			raw: encodeAuxiliaryData(map[uint]any{
				1: []cbor.RawMessage{guard},
			}),
		},
		{
			name: "Plutus V4 in auxiliary-data map",
			rule: "auxiliary-data-map",
			raw: encodeAuxiliaryData(map[uint]any{
				5: [][]byte{{0x01}},
			}),
		},
		{
			name: "Plutus V4 in auxiliary-data",
			rule: "auxiliary-data",
			raw: encodeAuxiliaryData(map[uint]any{
				5: [][]byte{{0x01}},
			}),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if _, err := reencode(EraDijkstra, test.rule, test.raw); err != nil {
				t.Fatalf("rejected in Dijkstra: %v", err)
			}
			if _, err := reencode(EraConway, test.rule, test.raw); err == nil {
				t.Fatal("accepted in Conway")
			}
		})
	}
}

// From protocol version 12 as before it, the reference decodeString and
// decodeBytes read only the definite-length form.
func TestTextRulesRejectIndefiniteStrings(t *testing.T) {
	t.Parallel()
	chunked := []byte{0x7f, 0x61, 0x61, 0x61, 0x62, 0xff}
	for _, rule := range []string{"dns-name", "url"} {
		for _, era := range []Era{EraConway, EraDijkstra} {
			if _, err := reencode(era, rule, chunked); err == nil {
				t.Errorf("%s: %s accepted an indefinite text string", rule, era)
			}
		}
	}
}

func TestByteRulesRejectIndefiniteStrings(t *testing.T) {
	t.Parallel()
	for rule, bounds := range map[string][2]int{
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
	} {
		// The shortest valid value, split into two chunks when it has bytes.
		value := bytes.Repeat([]byte{0x01}, bounds[0])
		chunked := []byte{0x5f}
		for _, chunk := range [][]byte{value[:len(value)/2], value[len(value)/2:]} {
			head, err := cbor.Encode(chunk)
			if err != nil {
				t.Fatal(err)
			}
			chunked = append(chunked, head...)
		}
		chunked = append(chunked, 0xff)
		for _, era := range []Era{EraConway, EraDijkstra} {
			if _, err := reencode(era, rule, chunked); err == nil {
				t.Errorf("%s: %s accepted an indefinite byte string", rule, era)
			}
		}
	}
}

// Strings inside these rules are definite-only in every era.
func TestRulesRejectIndefiniteStringsInside(t *testing.T) {
	t.Parallel()
	join := func(parts ...[]byte) []byte {
		return bytes.Join(parts, nil)
	}
	zeros := func(n int) []byte {
		return make([]byte, n)
	}
	// A one-asset multiasset whose asset name is a chunked byte string.
	chunkedAssetName := join(
		[]byte{0xa1, 0x58, 0x1c},
		zeros(28),
		[]byte{0xa1, 0x5f, 0x41, 0x61, 0xff, 0x01},
	)
	for _, test := range []struct {
		rule string
		raw  []byte
	}{
		{
			// An enterprise address as one 29-byte chunk.
			rule: "address",
			raw: join(
				[]byte{0x5f, 0x58, 0x1d, 0x61},
				zeros(28),
				[]byte{0xff},
			),
		},
		{rule: "mint", raw: chunkedAssetName},
		{rule: "multiasset-positive-coin", raw: chunkedAssetName},
		{
			rule: "data",
			raw:  []byte{0xd8, 0x18, 0x5f, 0x42, 0x9f, 0xff, 0xff},
		},
		{
			rule: "pool-metadata",
			raw: join(
				[]byte{0x82, 0x61, 0x61, 0x5f, 0x58, 0x20},
				zeros(32),
				[]byte{0xff},
			),
		},
		{
			rule: "operational-cert",
			raw: join(
				[]byte{0x84, 0x5f, 0x58, 0x20},
				zeros(32),
				[]byte{0xff, 0x00, 0x00, 0x58, 0x40},
				zeros(64),
			),
		},
		{
			rule: "constitution",
			raw: join(
				[]byte{0x82, 0x82, 0x61, 0x61, 0x58, 0x20},
				zeros(32),
				[]byte{0x5f, 0x58, 0x1c},
				zeros(28),
				[]byte{0xff},
			),
		},
	} {
		t.Run(test.rule, func(t *testing.T) {
			t.Parallel()
			for _, era := range []Era{EraConway, EraDijkstra} {
				if _, err := reencode(era, test.rule, test.raw); err == nil {
					t.Errorf("accepted in %s", era)
				}
			}
		})
	}
}

// wideRational is the tag-30 rational (2^64)/(2^65). Reduced it is 1/2, which
// the earlier eras accept; Dijkstra bounds the raw numerator and denominator
// to Word64, which a bignum is not.
func wideRational() []byte {
	numerator := append([]byte{0xc2, 0x49, 0x01}, make([]byte, 8)...)
	denominator := append([]byte{0xc2, 0x49, 0x02}, make([]byte, 8)...)
	raw := append([]byte{0xd8, 0x1e, 0x82}, numerator...)
	return append(raw, denominator...)
}

// rationalArray encodes count rationals, the first being first and the rest
// rest.
func rationalArray(count int, first, rest []byte) []byte {
	raw := []byte{0x80 | byte(count)}
	raw = append(raw, first...)
	for range count - 1 {
		raw = append(raw, rest...)
	}
	return raw
}

func TestDijkstraRationalsBoundRawComponentsToWord64(t *testing.T) {
	t.Parallel()
	wide := wideRational()
	narrow := []byte{0xd8, 0x1e, 0x82, 0x01, 0x02}
	for name, test := range map[string]struct {
		rule        string
		wide, valid []byte
	}{
		"unit-interval":        {"unit-interval", wide, narrow},
		"nonnegative-interval": {"nonnegative-interval", wide, narrow},
		"ex-unit-prices": {
			"ex-unit-prices",
			append([]byte{0x82}, append(append([]byte{}, wide...), narrow...)...),
			append([]byte{0x82}, append(append([]byte{}, narrow...), narrow...)...),
		},
		"drep-voting-thresholds": {
			"drep-voting-thresholds",
			rationalArray(10, wide, narrow),
			rationalArray(10, narrow, narrow),
		},
		"pool-voting-thresholds": {
			"pool-voting-thresholds",
			rationalArray(5, wide, narrow),
			rationalArray(5, narrow, narrow),
		},
	} {
		if _, err := reencode(EraDijkstra, test.rule, test.valid); err != nil {
			t.Errorf("%s: rejected a Word64 rational: %v", name, err)
		}
		if _, err := reencode(EraConway, test.rule, test.wide); err != nil {
			t.Errorf("%s: Conway rejected a reducible rational: %v", name, err)
		}
		if _, err := reencode(EraDijkstra, test.rule, test.wide); err == nil {
			t.Errorf("%s: Dijkstra accepted a numerator wider than Word64", name)
		}
	}
}

func TestDijkstraRejectsEmptyMultiAssetMap(t *testing.T) {
	t.Parallel()
	// A post-Alonzo array output: [address, [coin, {}]].
	outputWithEmptyAssets := append([]byte{0x82, 0x58, 0x1d, 0x61},
		append(make([]byte, 28), 0x82, 0x00, 0xa0)...)
	for name, test := range map[string]struct {
		rule string
		raw  []byte
	}{
		"multiasset-positive-coin": {"multiasset-positive-coin", []byte{0xa0}},
		"value":                    {"value", []byte{0x82, 0x00, 0xa0}},
		"babbage-transaction-output": {
			"babbage-transaction-output", outputWithEmptyAssets,
		},
		"transaction-output": {"transaction-output", outputWithEmptyAssets},
	} {
		if _, err := reencode(EraConway, test.rule, test.raw); err != nil {
			t.Errorf("%s: Conway rejected an empty multiasset map: %v", name, err)
		}
		if _, err := reencode(EraDijkstra, test.rule, test.raw); err == nil {
			t.Errorf("%s: Dijkstra accepted an empty multiasset map", name)
		}
	}
}

func TestDijkstraBootstrapWitnessChainCodeIs32Bytes(t *testing.T) {
	t.Parallel()
	witness := func(chainCode int) []byte {
		raw := []byte{0x84, 0x58, 0x20}
		raw = append(raw, make([]byte, 32)...)
		raw = append(raw, 0x58, 0x40)
		raw = append(raw, make([]byte, 64)...)
		raw = append(raw, 0x58, byte(chainCode))
		raw = append(raw, make([]byte, chainCode)...)
		return append(raw, 0x40)
	}
	if _, err := reencode(EraDijkstra, "bootstrap-witness", witness(32)); err != nil {
		t.Errorf("rejected a 32-byte chain code: %v", err)
	}
	if _, err := reencode(EraConway, "bootstrap-witness", witness(33)); err != nil {
		t.Errorf("Conway rejected a 33-byte chain code: %v", err)
	}
	if _, err := reencode(EraDijkstra, "bootstrap-witness", witness(33)); err == nil {
		t.Error("Dijkstra accepted a 33-byte chain code")
	}
}

// TestDijkstraRecordsAcceptIndefiniteArrays covers the records the Dijkstra
// reference reads with decodeRecordNamed, which accepts an indefinite-length
// array from protocol version 12. Conway reads them with Coders' RecD, which
// refuses one.
func TestDijkstraRecordsAcceptIndefiniteArrays(t *testing.T) {
	t.Parallel()
	join := func(parts ...[]byte) []byte {
		return bytes.Join(parts, nil)
	}
	zeros := func(n int) []byte {
		return make([]byte, n)
	}
	rational := []byte{0xd8, 0x1e, 0x82, 0x01, 0x02}
	anchorDef := join([]byte{0x82, 0x61, 0x61, 0x58, 0x20}, zeros(32))
	for _, test := range []struct {
		rule string
		raw  []byte
		want []byte
	}{
		{
			rule: "anchor",
			raw: join(
				[]byte{0x9f, 0x61, 0x61, 0x58, 0x20},
				zeros(32),
				[]byte{0xff},
			),
			want: anchorDef,
		},
		{
			rule: "gov-action-id",
			raw:  join([]byte{0x9f, 0x58, 0x20}, zeros(32), []byte{0x00, 0xff}),
			want: join([]byte{0x82, 0x58, 0x20}, zeros(32), []byte{0x00}),
		},
		{
			rule: "ex-units",
			raw:  []byte{0x9f, 0x01, 0x02, 0xff},
			want: []byte{0x82, 0x01, 0x02},
		},
		{
			rule: "ex-unit-prices",
			raw:  join([]byte{0x9f}, rational, rational, []byte{0xff}),
			want: join([]byte{0x82}, rational, rational),
		},
		{
			rule: "voting-procedure",
			raw:  []byte{0x9f, 0x01, 0xf6, 0xff},
			want: []byte{0x82, 0x01, 0xf6},
		},
		{
			rule: "value",
			raw: join(
				[]byte{0x9f, 0x01, 0xa1, 0x58, 0x1c},
				zeros(28),
				[]byte{0xa1, 0x41, 0x61, 0x01, 0xff},
			),
			want: join(
				[]byte{0x82, 0x01, 0xa1, 0x58, 0x1c},
				zeros(28),
				[]byte{0xa1, 0x41, 0x61, 0x01},
			),
		},
	} {
		t.Run(test.rule, func(t *testing.T) {
			t.Parallel()
			encoded, err := reencode(EraDijkstra, test.rule, test.raw)
			if err != nil {
				t.Fatalf("rejected in Dijkstra: %v", err)
			}
			if !bytes.Equal(encoded, test.want) {
				t.Errorf("re-encoding %x, want %x", encoded, test.want)
			}
			if _, err := reencode(EraConway, test.rule, test.raw); err == nil {
				t.Fatal("accepted in Conway")
			}
		})
	}
	// The length still has to match: an anchor with one field is refused.
	if _, err := reencode(
		EraDijkstra,
		"anchor",
		[]byte{0x9f, 0x61, 0x61, 0xff},
	); err == nil {
		t.Fatal("accepted an indefinite anchor with one field")
	}
}

// TestDijkstraCredentialRulesAcceptIndefiniteArrays pins that every rule
// resolving to a credential record reads an indefinite-length array in
// Dijkstra. The shared credential decoder accepts it in either form, so these
// rules need no entry in dijkstraRecordRules.
func TestDijkstraCredentialRulesAcceptIndefiniteArrays(t *testing.T) {
	t.Parallel()
	hash := make([]byte, 28)
	indefinite := append(append([]byte{0x9f, 0x01, 0x58, 0x1c}, hash...), 0xff)
	want := append([]byte{0x82, 0x01, 0x58, 0x1c}, hash...)
	for _, rule := range []string{
		"credential",
		"stake-credential",
		"drep-credential",
		"committee-cold-credential",
		"committee-hot-credential",
	} {
		t.Run(rule, func(t *testing.T) {
			t.Parallel()
			encoded, err := reencode(EraDijkstra, rule, indefinite)
			if err != nil {
				t.Fatalf("rejected in Dijkstra: %v", err)
			}
			if !bytes.Equal(encoded, want) {
				t.Errorf("re-encoding %x, want %x", encoded, want)
			}
		})
	}
}
