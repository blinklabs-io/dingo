//go:build linux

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

package benchci

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	"github.com/blinklabs-io/gouroboros/ledger/common"
)

// ReferenceObservation retains the reference runtime's own fields and timestamp.
// Source and Generation come from the attested process, never the log's host
// label. The UTC timestamp does not establish a monotonic duration or qualify
// an interprocess join. Fields includes unrecognized diagnostic payload fields.
type ReferenceObservation struct {
	Source       string                     `json:"source"`
	Generation   uint64                     `json:"generation"`
	Sequence     uint64                     `json:"sequence"`
	Namespace    string                     `json:"namespace"`
	UTC          time.Time                  `json:"utc"`
	Thread       string                     `json:"thread"`
	Fields       map[string]json.RawMessage `json:"fields"`
	Transactions []ReferenceTransactionRef  `json:"transactions"`
	ForgeContext *ReferenceForgeContext     `json:"forge_context,omitempty"`
	WireTxIDs    *[]ReferenceWireTxID       `json:"wire_tx_ids,omitempty"`
	Deviations   []ReferenceDeviation       `json:"deviations,omitempty"`
}

// ReferenceDeviation retains a native counter inconsistency. A derived
// population must reconcile it with actual membership/verdicts, never clamp it.
type ReferenceDeviation struct {
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

// ReferenceForgeContext normalizes the specification and native formatter
// without changing the retained fields. The native tipBlockNo argument is the
// forge context's next block number, despite its formatter label.
type ReferenceForgeContext struct {
	Slot        uint64          `json:"slot,string"`
	BlockNumber uint64          `json:"block_number,string"`
	Previous    *ReferencePoint `json:"previous"`
	Format      string          `json:"format"`
}

type referenceField struct {
	key, kind string
	required  bool
}

var referenceFields = map[string][]referenceField{
	"Resources": {
		{"CentiCpu", "uint", true},
		{"Threads", "uint", true},
		{"RSS", "uint", true},
		{"FsRd", "uint", false},
		{"FsWr", "uint", false},
		{"NetRd", "uint", false},
		{"NetWr", "uint", false},
		{"Alloc", "uint", false},
		{"Live", "uint", false},
		{"Heap", "uint", false},
		{"CentiBlkIO", "uint", false},
		{"CentiMut", "uint", false},
		{"CentiGC", "uint", false},
		{"GcsMajor", "uint", false},
		{"GcsMinor", "uint", false},
	},
	"Forge.Loop.StartLeadershipCheck": {{"slot", "uint", true}},
	"Forge.Loop.BlockContext": {
		{"slot", "uint", true},
		{"blockNo", "uint", true},
		{"prev", "point", false},
	},
	"Forge.Loop.LedgerState":   {{"slot", "uint", true}},
	"Forge.Loop.LedgerView":    {{"slot", "uint", true}},
	"Forge.Loop.NodeIsLeader":  {{"slot", "uint", true}},
	"Forge.Loop.NodeNotLeader": {{"slot", "uint", true}},
	"Forge.Loop.ForgeTickedLedgerState": {
		{"slot", "uint", true},
		{"prev", "nativepoint", false},
	},
	"Forge.Loop.ForgingMempoolSnapshot": {
		{"slot", "uint", true},
		{"prev", "nativepoint", false},
		{"mempoolHash", "forge_parent", false},
		{"mempoolSlot", "uint", false},
	},
	"Forge.Loop.ForgedBlock": {
		{"slot", "uint", true},
		{"block", "hash", true},
		{"blockNo", "uint", true},
		{"blockPrev", "forge_parent", true},
	},
	"Forge.Loop.AdoptedBlock": {
		{"slot", "uint", true},
		{"blockHash", "hash", true},
		{"blockSize", "uint", true},
	},
	"ChainSync.Client.DownloadedHeader": {
		{"block", "hash", true},
		{"blockNo", "uint", true},
		{"slot", "uint", true},
		{"peer", "peer", false},
	},
	"BlockFetch.Client.SendFetchRequest": {
		{"head", "chainhash", true},
		{"length", "positive", true},
		{"peer", "peer", false},
	},
	"BlockFetch.Client.CompletedBlockFetch": {
		{"block", "hash", true},
		{"size", "uint", false},
		{"delay", "number", false},
		{"peer", "peer", false},
	},
	"ChainSync.ServerHeader.Update": {
		{"addBlock", "point", false},
		{"rollBackTo", "server_rollback_point", false},
		{"blockingRead", "bool", true},
		{"risingEdge", "true", false},
		{"peer", "peer", false},
	},
	"BlockFetch.Server.SendBlock": {
		{"block", "chainhash", true},
		{"peer", "peer", false},
	},
	"ChainDB.AddBlockEvent.AddedToCurrentChain": {{"newtip", "point", true}},
	"ChainDB.AddBlockEvent.SwitchedToAFork":     {{"newtip", "point", true}},
	"ChainDB.LedgerEvent.Snapshot.TookSnapshot": {
		{"enclosedTime", "edge", true},
		{"tip", "snapshot_point", false},
	},
	"LedgerMetrics": {
		{"slot", "uint", true},
		{"utxoSize", "uint", true},
		{"chainDensity", "number", true},
		{"delegMapSize", "uint", false},
	},
	"TxSubmission.TxInbound.Collected": {
		{"count", "uint", true},
		{"peer", "peer", true},
	},
	"TxSubmission.TxInbound.Processed": {
		{"accepted", "uint", true},
		{"rejected", "uint", false},
		{"peer", "peer", true},
	},
	"Mempool.AddedTx": {
		{"mempoolSize", "pool", true},
		{"tx", "tx", false},
	},
	"Mempool.RemoveTxs": {
		{"mempoolSize", "pool", true},
		{"txs", "txs", false},
	},
	"Mempool.RejectedTx": {
		{"mempoolSize", "pool", false},
		{"tx", "tx", false},
	},
}

var referenceAuxFields = map[string][]referenceField{
	"Forge.Loop.SlotIsImmutable": {
		{"slot", "uint", true},
		{"tip", "nativepoint", true},
		{"tipBlockNo", "uint", true},
	},
	"Forge.Loop.BlockFromFuture": {
		{"current slot", "uint", true},
		{"tip", "uint", true},
	},
	"Forge.Loop.NoLedgerState": {{"slot", "uint", true}},
	"Forge.Loop.NoLedgerView":  {{"slot", "uint", true}},
	"Forge.Loop.ForgeStateUpdateError": {
		{"slot", "uint", true},
		{"reason", "object", true},
	},
	"Forge.Loop.NodeCannotForge": {
		{"slot", "uint", true},
		{"reason", "object", true},
	},
	"Forge.Loop.DidntAdoptBlock": {{"slot", "uint", true}},
	"Forge.Loop.ForgedInvalidBlock": {
		{"slot", "uint", true},
		{"reason", "object", true},
	},
	"Forge.Loop.AdoptionThreadDied": {
		{"slot", "uint", true},
		{"blockHash", "hash", true},
		{"blockSize", "uint", true},
	},
	"TxSubmission.TxInbound.AddedToMempool": {
		{"count", "uint", true},
		{"dt", "number", true},
		{"peer", "peer", true},
	},
	"TxSubmission.TxInbound.RejectedFromMempool": {
		{"count", "uint", true},
		{"dt", "number", true},
		{"peer", "peer", true},
	},
	"TxSubmission.TxInbound.RequestTxs": {
		{"count", "uint", true},
		{"peer", "peer", true},
	},
	"TxSubmission.TxInbound.Terminated": {{"peer", "peer", true}},
}

// DecodeReferenceObservation validates the 25 reference observable assignments
// and explicit transaction-membership/terminal adjuncts, preserving optional
// absence. Unrelated namespaces return nil. This is
// source decoding, not acceptance or reconstruction of missing batch membership.
func DecodeReferenceObservation(
	source string,
	generation, sequence uint64,
	raw []byte,
) (*ReferenceObservation, error) {
	var envelope struct {
		Namespace *string         `json:"ns"`
		At        *string         `json:"at"`
		Thread    *string         `json:"thread"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, err
	}
	if envelope.Namespace == nil {
		return nil, nil
	}
	definition, known := referenceFields[*envelope.Namespace]
	if !known {
		definition, known = referenceAuxFields[*envelope.Namespace]
	}
	if !known {
		return nil, nil
	}
	if source == "" || generation == 0 || sequence == 0 || envelope.At == nil ||
		envelope.Thread == nil ||
		*envelope.Thread == "" {
		return nil, errors.New(
			"reference observable lacks process, timestamp or thread identity",
		)
	}
	at, err := time.Parse(time.RFC3339Nano, *envelope.At)
	if err != nil || at.IsZero() || !strings.HasSuffix(*envelope.At, "Z") {
		return nil, errors.New("reference observable lacks a UTC timestamp")
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(envelope.Data, &fields); err != nil ||
		fields == nil {
		return nil, errors.New("reference observable lacks an object payload")
	}
	var forgeContext *ReferenceForgeContext
	if *envelope.Namespace == "Forge.Loop.BlockContext" {
		var err error
		forgeContext, err = referenceForgeContext(fields)
		if err != nil {
			return nil, err
		}
		definition = nil
	}
	var deviations []ReferenceDeviation
	var nativeKind string
	if raw, exists := fields["kind"]; exists {
		if err := json.Unmarshal(raw, &nativeKind); err != nil {
			return nil, errors.New("reference native kind is not a string")
		}
	}
	for _, f := range definition {
		if *envelope.Namespace == "TxSubmission.TxInbound.Processed" &&
			f.key == "rejected" &&
			nativeKind == "TraceTxSubmissionProcessed" {
			f.kind = "native_rejected"
		}
		value, present := fields[f.key]
		if !present {
			if f.required {
				return nil, fmt.Errorf(
					"reference %s lacks %s",
					*envelope.Namespace,
					f.key,
				)
			}
			continue
		}
		if err := validateReferenceValue(value, f.kind); err != nil {
			return nil, fmt.Errorf(
				"reference %s.%s: %w",
				*envelope.Namespace,
				f.key,
				err,
			)
		}
		if f.kind == "native_rejected" &&
			strings.HasPrefix(string(value), "-") {
			deviations = append(
				deviations,
				ReferenceDeviation{
					Field:  "rejected",
					Reason: "native received-minus-accepted count is negative; actual submitted verdict membership is required",
				},
			)
		}
	}
	if *envelope.Namespace == "ChainSync.ServerHeader.Update" {
		_, forward := fields["addBlock"]
		_, rollback := fields["rollBackTo"]
		if forward == rollback {
			return nil, errors.New(
				"reference chain update lacks one unambiguous direction",
			)
		}
	}
	var wireTxIDs *[]ReferenceWireTxID
	if _, isAux := referenceAuxFields[*envelope.Namespace]; isAux ||
		*envelope.Namespace == "TxSubmission.TxInbound.Collected" {
		if raw, present := fields["txIds"]; present {
			ids, err := ParseReferenceWireTxIDs(raw)
			if err != nil {
				return nil, err
			}
			wireTxIDs = &ids
			if rawCount, exists := fields["count"]; exists {
				var count uint64
				if err := json.Unmarshal(rawCount, &count); err != nil {
					return nil, err
				}
				if count != uint64(len(ids)) {
					deviations = append(
						deviations,
						ReferenceDeviation{
							Field:  "count",
							Reason: "native count differs from its actual full transaction membership",
						},
					)
				}
			}
		}
	}
	transactions, err := referenceTransactions(*envelope.Namespace, fields)
	if err != nil {
		return nil, err
	}
	return &ReferenceObservation{
		Source:       source,
		Generation:   generation,
		Sequence:     sequence,
		Namespace:    *envelope.Namespace,
		UTC:          at,
		Thread:       *envelope.Thread,
		Fields:       fields,
		Transactions: transactions,
		ForgeContext: forgeContext,
		WireTxIDs:    wireTxIDs,
		Deviations:   deviations,
	}, nil
}

func referenceForgeContext(
	fields map[string]json.RawMessage,
) (*ReferenceForgeContext, error) {
	r := &ReferenceForgeContext{Format: "observable_spec"}
	slot, number, previous := "slot", "blockNo", "prev"
	_, nativeSlot := fields["current slot"]
	_, nativeNumber := fields["tipBlockNo"]
	if nativeSlot || nativeNumber {
		r.Format = "native_trace_block_context"
		slot, number, previous = "current slot", "tipBlockNo", "tip"
		for _, key := range []string{"slot", "blockNo", "prev"} {
			if _, exists := fields[key]; exists {
				return nil, errors.New(
					"mixed native and specification forge context fields",
				)
			}
		}
		if _, exists := fields[previous]; !exists {
			return nil, errors.New(
				"native forge context lacks its previous point",
			)
		}
	}
	for key, target := range map[string]*uint64{slot: &r.Slot, number: &r.BlockNumber} {
		if err := validateReferenceValue(fields[key], "uint"); err != nil {
			return nil, fmt.Errorf("reference block context %s: %w", key, err)
		}
		if err := json.Unmarshal(fields[key], target); err != nil {
			return nil, err
		}
	}
	if raw, exists := fields[previous]; exists {
		if err := validateReferenceValue(raw, "nativepoint"); err != nil {
			return nil, err
		}
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return nil, err
		}
		point, err := ParseReferenceTracePoint(text)
		if err != nil {
			return nil, err
		}
		r.Previous = &point
	}
	return r, nil
}

func referenceObject(
	raw json.RawMessage,
	required ...string,
) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("reference value is not an object")
	}
	for _, key := range required {
		if len(fields[key]) == 0 || bytes.Equal(fields[key], []byte("null")) {
			return nil, fmt.Errorf("reference object lacks %s", key)
		}
	}
	return fields, nil
}

func referenceHash(hash string) bool {
	decoded, err := hex.DecodeString(hash)
	return err == nil && len(decoded) == 32 &&
		hex.EncodeToString(decoded) == hash
}

// ReferencePoint keeps origin distinct from a zero-slot block. Parsing a full
// point never substitutes a shortened hash or treats slot distance as length.
type ReferencePoint struct {
	Genesis bool   `json:"genesis"`
	Hash    string `json:"hash"`
	Slot    uint64 `json:"slot"`
}

// ParseReferencePoint parses the reference runtime's full point spelling.
func ParseReferencePoint(text string) (ReferencePoint, error) {
	if text == "genesis" {
		return ReferencePoint{Genesis: true}, nil
	}
	hash, slot, ok := strings.Cut(text, "@")
	if !ok || !referenceHash(hash) {
		return ReferencePoint{}, errors.New("invalid full reference point")
	}
	number, err := strconv.ParseUint(slot, 10, 64)
	if err != nil || strconv.FormatUint(number, 10) != slot {
		return ReferencePoint{}, errors.New("invalid reference point slot")
	}
	return ReferencePoint{Hash: hash, Slot: number}, nil
}

// ParseReferenceSnapshotPoint decodes the pinned snapshot formatter's RealPoint
// constructor or the observable contract's point spelling. A real slot-zero
// block retains its hash and cannot become origin.
func ParseReferenceSnapshotPoint(text string) (ReferencePoint, error) {
	if rest, native := strings.CutPrefix(text, "RealPoint (SlotNo "); native {
		slot, hash, ok := strings.Cut(rest, ") ")
		number, err := strconv.ParseUint(slot, 10, 64)
		if !ok || err != nil || strconv.FormatUint(number, 10) != slot ||
			!referenceHash(hash) {
			return ReferencePoint{}, errors.New(
				"invalid native snapshot RealPoint",
			)
		}
		return ReferencePoint{Hash: hash, Slot: number}, nil
	}
	return ParseReferencePoint(text)
}

func validateReferenceValue(raw json.RawMessage, kind string) error {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return errors.New("null reference value")
	}
	switch kind {
	case "snapshot_point":
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		_, err := ParseReferenceSnapshotPoint(value)
		return err
	case "object":
		_, err := referenceObject(raw)
		return err
	case "native_rejected":
		text := string(raw)
		if strings.HasPrefix(text, "-") {
			value, err := strconv.ParseInt(text, 10, 64)
			if err != nil || value >= 0 {
				return errors.New("invalid signed native rejected count")
			}
		} else {
			return validateReferenceValue(raw, "uint")
		}
	case "uint", "positive":
		var value uint64
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		if kind == "positive" && value == 0 {
			return errors.New("reference count must be positive")
		}
	case "number":
		var value float64
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		if value < 0 || math.IsInf(value, 0) || math.IsNaN(value) {
			return errors.New("invalid reference numeric value")
		}
	case "nativepoint", "server_rollback_point", "forge_parent":
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		if kind == "forge_parent" {
			_, err := ParseReferenceForgeParent(value)
			return err
		}
		_, err := ParseReferenceTracePoint(value)
		return err
	case "hash", "chainhash", "point":
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		if kind == "point" {
			_, err := ParseReferencePoint(value)
			return err
		}
		if !referenceHash(value) &&
			(kind != "chainhash" || value != "genesis") {
			return errors.New("invalid full reference hash")
		}
	case "bool", "true":
		var value bool
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		if kind == "true" && !value {
			return errors.New("reference rising edge must be true")
		}
	case "peer":
		fields, err := referenceObject(raw, "connectionId")
		if err != nil {
			return err
		}
		var connection string
		if err = json.Unmarshal(fields["connectionId"], &connection); err != nil {
			return err
		}
		endpoints := strings.Fields(connection)
		if len(endpoints) != 2 {
			return errors.New("reference peer lacks both connection endpoints")
		}
		for _, endpoint := range endpoints {
			host, port, err := net.SplitHostPort(endpoint)
			if err != nil || host == "" {
				return errors.New("invalid reference connection endpoint")
			}
			n, err := strconv.ParseUint(port, 10, 16)
			if err != nil || n == 0 {
				return errors.New("invalid reference connection port")
			}
		}
	case "edge":
		fields, err := referenceObject(raw, "edge")
		if err != nil {
			return err
		}
		var label string
		if json.Unmarshal(fields["edge"], &label) == nil {
			if label != "Starting" {
				return errors.New("unknown reference snapshot edge")
			}
		} else {
			return validateReferenceValue(fields["edge"], "number")
		}
	case "pool":
		fields, err := referenceObject(raw, "numTxs", "bytes")
		if err != nil {
			return err
		}
		for _, key := range []string{"numTxs", "bytes"} {
			if err = validateReferenceValue(fields[key], "uint"); err != nil {
				return err
			}
		}
	case "tx":
		_, err := ParseReferenceTransactionRef(raw)
		return err
	case "txs":
		var rows []json.RawMessage
		if err := json.Unmarshal(raw, &rows); err != nil {
			return err
		}
		for _, row := range rows {
			fields, err := referenceObject(row, "tx")
			if err != nil {
				return err
			}
			if err = validateReferenceValue(fields["tx"], "tx"); err != nil {
				return err
			}
		}
	default:
		return errors.New("unknown reference field type")
	}
	return nil
}

// ParseReferenceTracePoint decodes the native trace formatter's origin
// spelling and full points, without changing the retained log.
func ParseReferenceTracePoint(text string) (ReferencePoint, error) {
	if text == "genesis (origin)" {
		return ReferencePoint{Genesis: true}, nil
	}
	return ParseReferencePoint(text)
}

// ReferenceChainHash distinguishes an explicit genesis parent from a block hash.
type ReferenceChainHash struct {
	Genesis bool   `json:"genesis"`
	Hash    string `json:"hash"`
}

// ParseReferenceForgeParent decodes the forge formatter's explicit GenesisHash
// constructor and the canonical chain-hash spelling. Missing hashes are errors.
func ParseReferenceForgeParent(text string) (ReferenceChainHash, error) {
	if text == "GenesisHash" || text == "genesis" {
		return ReferenceChainHash{Genesis: true}, nil
	}
	if !referenceHash(text) {
		return ReferenceChainHash{}, errors.New(
			"invalid full reference forge parent",
		)
	}
	return ReferenceChainHash{Hash: text}, nil
}

// ReferenceTransactionRef retains abbreviated native IDs as diagnostics. FullID
// is populated only from a full reported ID or the actual transaction CBOR;
// prefix matching against another transaction population is never sufficient.
type ReferenceTransactionRef struct {
	NativeID       string  `json:"native_id"`
	FullID         *string `json:"full_id"`
	CBORBytes      *uint64 `json:"cbor_bytes"`
	IdentitySource string  `json:"identity_source"`
	Unavailable    string  `json:"unavailable"`
}

// ParseReferenceTransactionRef recovers an identity from the formatter's actual
// CBOR when its txid is abbreviated. It checks agreement with the reported ID.
// Byron uses its canonical transaction ID, distinct from its annotated wire ID.
func ParseReferenceTransactionRef(
	raw json.RawMessage,
) (ReferenceTransactionRef, error) {
	var result ReferenceTransactionRef
	fields, err := referenceObject(raw, "txid")
	if err != nil {
		return result, err
	}
	if err = json.Unmarshal(fields["txid"], &result.NativeID); err != nil {
		return result, err
	}
	decoded, err := hex.DecodeString(result.NativeID)
	if err != nil || (len(decoded) != 4 && len(decoded) != 32) ||
		hex.EncodeToString(decoded) != result.NativeID {
		return result, errors.New("invalid native reference transaction ID")
	}
	if len(decoded) == 32 {
		id := result.NativeID
		result.FullID = &id
		result.IdentitySource = "reported_full"
	}
	encoded, present := fields["tx"]
	if !present {
		if result.FullID == nil {
			result.Unavailable = "reference transaction ID is abbreviated and CBOR is absent"
		}
		return result, nil
	}
	var text *string
	if err = json.Unmarshal(encoded, &text); err != nil || text == nil {
		return result, errors.New("invalid reference transaction CBOR text")
	}
	data, err := hex.DecodeString(*text)
	if err != nil || len(data) == 0 || hex.EncodeToString(data) != *text {
		return result, errors.New("invalid reference transaction CBOR hex")
	}
	id, origin, err := transactionCBORIdentity(data)
	if err != nil {
		return result, err
	}
	result.IdentitySource = origin
	if len(decoded) == 32 && id != result.NativeID ||
		len(decoded) == 4 && id[:8] != result.NativeID {
		return result, errors.New(
			"reference transaction ID disagrees with its actual CBOR",
		)
	}
	count := uint64(len(data))
	result.FullID = &id
	result.CBORBytes = &count
	return result, nil
}

func transactionCBORIdentity(data []byte) (string, string, error) {
	var parts []cbor.RawMessage
	if _, err := cbor.DecodeExact(data, &parts); err != nil {
		return "", "", err
	}
	if len(parts) < 2 || len(parts[0]) == 0 {
		return "", "", errors.New("invalid reference transaction structure")
	}
	var id, identitySource string
	switch parts[0][0] >> 5 {
	case 5:
		if len(parts) != 3 && len(parts) != 4 {
			return "", "", errors.New(
				"invalid Shelley-family reference transaction structure",
			)
		}
		id = common.Blake2b256Hash(parts[0]).String()
		identitySource = "transaction_body_cbor"
	case 4:
		if len(parts) != 2 {
			return "", "", errors.New(
				"invalid Byron reference transaction structure",
			)
		}
		transaction, err := byron.NewByronTransactionFromCbor(data)
		if err != nil {
			return "", "", err
		}
		id = transaction.Hash().String()
		identitySource = "byron_canonical_body"
	default:
		return "", "", errors.New("unknown reference transaction body shape")
	}
	return id, identitySource, nil
}

func referenceTransactions(
	namespace string,
	fields map[string]json.RawMessage,
) ([]ReferenceTransactionRef, error) {
	var refs []ReferenceTransactionRef
	appendRef := func(raw json.RawMessage) error {
		ref, err := ParseReferenceTransactionRef(raw)
		if err != nil {
			return err
		}
		refs = append(refs, ref)
		return nil
	}
	switch namespace {
	case "Mempool.AddedTx", "Mempool.RejectedTx":
		if raw, ok := fields["tx"]; ok {
			if err := appendRef(raw); err != nil {
				return nil, err
			}
		}
	case "Mempool.RemoveTxs":
		if raw, ok := fields["txs"]; ok {
			var rows []map[string]json.RawMessage
			if err := json.Unmarshal(raw, &rows); err != nil {
				return nil, err
			}
			for _, row := range rows {
				if err := appendRef(row["tx"]); err != nil {
					return nil, err
				}
			}
		}
	}
	return refs, nil
}
