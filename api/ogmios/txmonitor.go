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
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/internal/safedecode"
)

// MempoolMonitor supplies the mempool snapshots the transaction monitoring
// methods serve.
type MempoolMonitor interface {
	// MempoolSnapshot returns the mempool's current contents.
	MempoolSnapshot(ctx context.Context) (MempoolSnapshot, error)
	// AwaitMempoolChange blocks until the mempool's contents or slot differ
	// from held, then returns the new snapshot.
	AwaitMempoolChange(
		ctx context.Context,
		held MempoolSnapshot,
	) (MempoolSnapshot, error)
}

// MempoolSnapshot is the mempool's contents at one moment.
type MempoolSnapshot struct {
	// Slot is the slot the transactions were validated for: the slot after
	// the ledger tip, or 0 at the origin.
	Slot uint64
	// CapacityBytes is the mempool's capacity in bytes.
	CapacityBytes uint64
	// Transactions are the pending transactions in mempool order.
	Transactions []MempoolTransaction
}

// MempoolTransaction is one pending transaction in a snapshot.
type MempoolTransaction struct {
	// ID is the transaction ID, hex encoded.
	ID string
	// Type is the gouroboros transaction type.
	Type uint
	// CBOR is the transaction as submitted.
	CBOR []byte
}

const (
	txMonitorProtocol = "txMonitor"

	// codeMustAcquireMempoolFirst answers a request on a connection that
	// holds no mempool snapshot.
	codeMustAcquireMempoolFirst = 4000
)

var errMempoolMonitorUnavailable = errors.New("mempool unavailable")

func mustAcquireMempoolFirst() *rpcError {
	return &rpcError{
		Code:    codeMustAcquireMempoolFirst,
		Message: "You must acquire a mempool snapshot prior to accessing it.",
	}
}

// txMonitor is one connection's transaction monitoring state. Its connection
// calls it from one goroutine at a time.
type txMonitor struct {
	source MempoolMonitor

	held     *MempoolSnapshot
	ids      map[string]struct{}
	position int
}

func (m *txMonitor) register(
	methods map[string]rpcMethod,
	protocols map[string]string,
) {
	for name, method := range map[string]rpcMethod{
		"acquireMempool":  m.acquireMempool,
		"nextTransaction": m.nextTransaction,
		"hasTransaction":  m.hasTransaction,
		"sizeOfMempool":   m.sizeOfMempool,
		"releaseMempool":  m.releaseMempool,
	} {
		methods[name] = method
		protocols[name] = txMonitorProtocol
	}
}

// release drops the held snapshot when the connection ends.
func (m *txMonitor) release() {
	m.held = nil
	m.ids = nil
}

// acquireMempool takes a snapshot. While one is held, it waits for the
// mempool to change first, as LocalTxMonitor's await-acquire does.
func (m *txMonitor) acquireMempool(
	ctx context.Context,
	_ json.RawMessage,
) (any, *rpcError) {
	if m.source == nil {
		return nil, internalError(errMempoolMonitorUnavailable)
	}
	var (
		snapshot MempoolSnapshot
		err      error
	)
	if m.held == nil {
		snapshot, err = m.source.MempoolSnapshot(ctx)
	} else {
		snapshot, err = m.source.AwaitMempoolChange(ctx, *m.held)
	}
	if err != nil {
		return nil, internalError(err)
	}
	ids := make(map[string]struct{}, len(snapshot.Transactions))
	for _, tx := range snapshot.Transactions {
		ids[tx.ID] = struct{}{}
	}
	m.held, m.ids, m.position = &snapshot, ids, 0
	return map[string]any{"acquired": "mempool", "slot": snapshot.Slot}, nil
}

func (m *txMonitor) nextTransaction(
	_ context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	allFields, fault := decodeNextTransactionParams(raw)
	if fault != nil {
		return nil, fault
	}
	if m.held == nil {
		return nil, mustAcquireMempoolFirst()
	}
	if m.position >= len(m.held.Transactions) {
		return map[string]any{"transaction": nil}, nil
	}
	pending := m.held.Transactions[m.position]
	if !allFields {
		m.position++
		return map[string]any{
			"transaction": map[string]any{"id": pending.ID},
		}, nil
	}
	tx, err := safedecode.Transaction(pending.Type, pending.CBOR)
	if err != nil {
		return nil, internalError(
			fmt.Errorf("decode mempool transaction %s: %w", pending.ID, err),
		)
	}
	encoded, err := encodeTransaction(tx)
	if err != nil {
		return nil, internalError(
			fmt.Errorf("encode mempool transaction %s: %w", pending.ID, err),
		)
	}
	m.position++
	return map[string]any{"transaction": encoded}, nil
}

func (m *txMonitor) hasTransaction(
	_ context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	id, fault := decodeHasTransactionParams(raw)
	if fault != nil {
		return nil, fault
	}
	if m.held == nil {
		return nil, mustAcquireMempoolFirst()
	}
	_, has := m.ids[id]
	return has, nil
}

func (m *txMonitor) sizeOfMempool(
	context.Context,
	json.RawMessage,
) (any, *rpcError) {
	if m.held == nil {
		return nil, mustAcquireMempoolFirst()
	}
	var size uint64
	for _, tx := range m.held.Transactions {
		size += uint64(len(tx.CBOR))
	}
	// Ogmios reports each measure as a Word32.
	count := uint64(len(m.held.Transactions))
	for _, measure := range []uint64{m.held.CapacityBytes, size, count} {
		if measure > math.MaxUint32 {
			return nil, internalError(fmt.Errorf(
				"mempool measure %d exceeds the protocol's 32-bit range",
				measure,
			))
		}
	}
	return map[string]any{
		"maxCapacity":  map[string]any{"bytes": m.held.CapacityBytes},
		"currentSize":  map[string]any{"bytes": size},
		"transactions": map[string]any{"count": count},
	}, nil
}

func (m *txMonitor) releaseMempool(
	context.Context,
	json.RawMessage,
) (any, *rpcError) {
	if m.held == nil {
		return nil, mustAcquireMempoolFirst()
	}
	m.release()
	return map[string]any{"released": "mempool"}, nil
}

// Ogmios answers parameters its decoders reject as an unmatched message:
// an Invalid Request carrying the decoder's message and naming no method.
func paramsRejected(detail string) *rpcError {
	fault := invalidRequest(detail)
	fault.unmatched = true
	return fault
}

// decodeNextTransactionParams reports whether the request asks for whole
// transactions rather than IDs. Ogmios requires the params object even though
// its one field is optional.
func decodeNextTransactionParams(raw json.RawMessage) (bool, *rpcError) {
	params, fault := paramsObject(raw)
	if fault != nil {
		return false, fault
	}
	value, ok := params["fields"]
	if !ok || string(value) == "null" {
		return false, nil
	}
	var fields string
	if json.Unmarshal(value, &fields) != nil {
		return false, paramsRejected(
			"parsing NextTransactionFields failed, " +
				"expected String, but encountered " + jsonKind(value),
		)
	}
	if fields != "all" {
		return false, paramsRejected(
			"Invalid argument to 'fields'. Expected 'all'",
		)
	}
	return true, nil
}

// decodeHasTransactionParams returns the transaction ID a hasTransaction
// request names, in the mempool's lower-case hex form.
func decodeHasTransactionParams(raw json.RawMessage) (string, *rpcError) {
	params, fault := paramsObject(raw)
	if fault != nil {
		return "", fault
	}
	value, ok := params["id"]
	if !ok || string(value) == "null" {
		return "", paramsRejected(`field "id" not found`)
	}
	var text string
	if json.Unmarshal(value, &text) != nil {
		return "", paramsRejected(
			"parsing hash failed, expected String, but " +
				"encountered " + jsonKind(value),
		)
	}
	id, err := hex.DecodeString(text)
	if err != nil {
		return "", paramsRejected(
			"Hashes are expected in hex encoding",
		)
	}
	if len(id) != 32 {
		return "", paramsRejected(
			"Hash is the wrong length",
		)
	}
	return hex.EncodeToString(id), nil
}

func paramsObject(raw json.RawMessage) (map[string]json.RawMessage, *rpcError) {
	if len(raw) == 0 {
		return nil, paramsRejected(`field "params" not found`)
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return nil, paramsRejected(
			"Error in $.params: parsing KeyMap failed, expected Object, " +
				"but encountered " + jsonKind(raw),
		)
	}
	return params, nil
}

// jsonKind names a JSON value's type as Aeson's parse failures do.
func jsonKind(raw json.RawMessage) string {
	var value any
	_ = json.Unmarshal(raw, &value)
	switch value.(type) {
	case map[string]any:
		return "Object"
	case []any:
		return "Array"
	case string:
		return "String"
	case float64:
		return "Number"
	case bool:
		return "Boolean"
	default:
		return "Null"
	}
}
