// Copyright 2024 Blink Labs Software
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

package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

const (
	// ChainsyncEventBufferSize bounds headers admitted by protocol callbacks
	// but not yet reflected in the chain header queue. Keep it aligned with
	// the peer request window so one network pipeline can drain without a
	// round trip while EventBus backpressure stops further admission.
	ChainsyncEventBufferSize = ochainsync.DefaultPipelineLimit

	BlockfetchEventType event.EventType = "ledger.blockfetch"
	// BlockEventType carries a BlockEvent for a block added to or removed from
	// the primary chain. The ledger republishes it from the chain-update
	// stream, so an Apply marks the block joining the chain, not the ledger
	// having applied it.
	BlockEventType                      event.EventType = "ledger.block"
	ChainsyncEventType                  event.EventType = "ledger.chainsync"
	ChainsyncAwaitReplyEventType        event.EventType = "ledger.chainsync_await_reply"
	ConnectionClosedEventType           event.EventType = "ledger.conn_closed"
	ConnectionRecycleRequestedEventType event.EventType = "ledger.connection_recycle_requested"
	LedgerErrorEventType                event.EventType = "ledger.error"
	PoolStateRestoredEventType          event.EventType = event.PoolStateRestoredEventType
	TransactionEventType                event.EventType = "ledger.tx"
	UtxoEventType                       event.EventType = "ledger.utxo"
)

// BlockAction is the direction a block moved on the primary chain: added
// (Apply) or removed (Undo). It does not mean the ledger has applied the block.
type BlockAction string

const (
	BlockActionApply BlockAction = "Apply"
	BlockActionUndo  BlockAction = "Undo"
)

// BlockEvent describes a block added to or removed from the primary chain.
// It can be published before the ledger applies the block.
type BlockEvent struct {
	Action BlockAction
	Block  models.Block
	Point  ocommon.Point
}

// BlockfetchEvent represents either a Block or BatchDone blockfetch event. We use
// a single event type for both to make synchronization easier.
type BlockfetchEvent struct {
	ConnectionId ouroboros.ConnectionId // Connection ID associated with event
	Block        ledger.Block
	RawBlock     []byte        // Original block CBOR used to invalidate rejected decode-cache entries
	Point        ocommon.Point // Chain point for block
	Type         uint          // Block type ID
	BatchDone    bool          // Set to true for a BatchDone event
	// RequestId identifies the RequestRange call this event belongs to, from
	// gouroboros' CallbackContext.RequestId (numbered from 1 in send order,
	// per connection). A BatchDone event releases the ledger's in-flight
	// entry for this request rather than the connection's oldest one, since
	// pipelining keeps more than one request outstanding per connection.
	// Zero means unnumbered and falls back to the oldest entry.
	RequestId uint64
	// RangeErr carries a BatchDone event's terminal outcome. gouroboros'
	// RangeDoneFunc reports every pipelined request's resolution -- success,
	// NoBlocks, or any transport/protocol failure -- exactly once through this
	// same callback, so a BatchDone event is no longer necessarily a success.
	// nil means the range completed successfully.
	RangeErr error
}

// ChainsyncEvent represents either a RollForward or RollBackward chainsync event.
// We use a single event type for both to make synchronization easier.
type ChainsyncEvent struct {
	ConnectionId ouroboros.ConnectionId // Connection ID associated with event
	BlockHeader  ledger.BlockHeader
	// HeaderCryptoVerificationGeneration identifies the immutable ledger
	// context in which the exact BlockHeader passed the chain-selection crypto
	// verifier. Zero means no reusable verdict.
	HeaderCryptoVerificationGeneration uint64
	// ArrivalTime is recorded immediately when the ChainSync callback receives
	// a roll-forward header. It lets ledger admission judge the peer's clock at
	// arrival even if event delivery or header processing is delayed.
	ArrivalTime time.Time
	// ForecastHorizonWait is called once after admission establishes that this
	// connected header must wait for ledger progress.
	ForecastHorizonWait func()
	Point               ocommon.Point  // Chain point for roll forward/backward
	Tip                 ochainsync.Tip // Upstream chain tip
	// SyncTarget is the event-paired, policy-approved target eligible for
	// publication only after this header is admitted.
	SyncTarget        ochainsync.Tip
	SyncTargetTrusted bool
	// PeerTipUpdate is promoted into selector-visible state only after the
	// ledger admits BlockHeader. A nil value is used by locally-built events.
	PeerTipUpdate *chainselection.PeerTipUpdateEvent
	// PeerTipAdmission reports definite admission or rejection synchronously
	// to the ingress owner. It is not called while the header is buffered for a
	// connection switch; the callback travels with that buffered event.
	PeerTipAdmission func(admitted bool)
	// InvalidatePeerHeaderHistory removes this point and its dependent suffix
	// from the ingress owner's observed-header ancestry.
	InvalidatePeerHeaderHistory func()
	// historyReplay identifies a buffered event whose history was
	// recorded before it was detached from the replay queue. It is
	// unexported so that it is set and read only through Replay and
	// IsReplay, which any package under ledger/ can call. Code outside
	// ledger/ cannot import this package, and the importers of ledger
	// see the same fields as before the type moved here.
	historyReplay bool
	BlockNumber   uint64
	Type          uint // Block or header type ID
	Rollback      bool // Set to true for a Rollback event
	// SessionReopened marks an in-place re-intersect of a live connection. It
	// carries no header or point: the connection's next rollback opens a new
	// session, as on a fresh connection, so a rollback to a point our chain
	// already holds moves only the peer's cursor.
	SessionReopened bool
}

// Replay returns a copy of evt marked as a buffered header whose peer
// history was recorded before the event was detached from the replay queue.
func Replay(evt ChainsyncEvent) ChainsyncEvent {
	evt.historyReplay = true

	return evt
}

// IsReplay reports whether evt was marked by Replay.
func IsReplay(evt ChainsyncEvent) bool {
	return evt.historyReplay
}

// AwaitReplyEvent is emitted when a chainsync peer explicitly reports
// it has no additional headers to send right now.
type AwaitReplyEvent struct {
	ConnectionId ouroboros.ConnectionId
}

// LedgerErrorEvent represents an error that occurred during ledger processing.
type LedgerErrorEvent struct {
	Error     error         // The actual error that occurred
	Operation string        // The operation that failed (e.g., "block_header", "rollback")
	Point     ocommon.Point // Chain point where the error occurred, if applicable
}

// PoolRestoredEvent is emitted after pool state is restored during a rollback.
// Subscribers (like peer providers) can use this to invalidate cached pool data.
type PoolRestoredEvent struct {
	Slot uint64 // The slot to which pool state was restored
}

// TransactionEvent is emitted after a transaction Apply commits durably, or
// before an applied transaction is rolled back. Check the Rollback field to
// determine direction.
type TransactionEvent struct {
	Transaction ledger.Transaction
	Point       ocommon.Point
	BlockNumber uint64
	TxIndex     uint32
	Rollback    bool
}

// UtxoChangeCause names what changed the live UTxO set.
type UtxoChangeCause string

const (
	// UtxoChangeTransaction is a transaction applied by a block, valid or
	// not: an invalid transaction spends its collateral and creates its
	// collateral return.
	UtxoChangeTransaction UtxoChangeCause = "transaction"
	// UtxoChangeGenesis creates the genesis outputs.
	UtxoChangeGenesis UtxoChangeCause = "genesis"
	// UtxoChangeAvvmRemoval removes the AVVM outputs at the Allegra boundary.
	UtxoChangeAvvmRemoval UtxoChangeCause = "avvm_removal"
	// UtxoChangeRollback reverts every change after Point.
	UtxoChangeRollback UtxoChangeCause = "rollback"
)

// UtxoOutput is an output and its CBOR.
type UtxoOutput struct {
	Ref  models.UtxoId
	Cbor []byte
}

// UtxoEvent is one change to the live UTxO set, published on the ordered
// ledger.utxo lane after the change commits. Applying every event in order,
// adding Added and removing Removed, reproduces the live set without reading
// the store: a rollback's event carries the outputs it restores.
type UtxoEvent struct {
	// Point is where the change happens. For a rollback it is the point
	// rolled back to. Its hash may be empty for genesis and the AVVM
	// removal.
	Point ocommon.Point
	Cause UtxoChangeCause
	// TxIndex is the transaction's index in its block, for
	// UtxoChangeTransaction.
	TxIndex uint32
	// Added are outputs that become live.
	Added []UtxoOutput
	// Removed are outputs that stop being live.
	Removed []models.UtxoId
	// EffectiveSlot is the context slot of a Leios closure transaction whose
	// outputs and spends take effect before Point.Slot, or zero.
	EffectiveSlot uint64
}

// ConnClosedEvent is emitted by the node layer when a connection closes.
// Ledger subscribes to this ledger-owned event type instead of connmanager directly,
// so ledger/ does not need to import connmanager/.
type ConnClosedEvent struct {
	ConnectionId ouroboros.ConnectionId
	Error        error
}

// RecycleEvent is emitted by the ledger when a peer
// connection must be replaced. Node wiring translates this to a connmanager
// recycle request, keeping ledger/ free of connmanager/ imports.
type RecycleEvent struct {
	ConnectionId ouroboros.ConnectionId
	Reason       string
}

// SyncStateEventType carries a SyncStateEvent. The node publishes it, from the
// ledger's tip and the chain selector's Genesis mode, when the node moves
// between catching up to the chain tip and following it.
const SyncStateEventType event.EventType = "ledger.sync_state"

// SyncState is whether the node has caught up to the chain tip.
type SyncState uint8

const (
	// SyncStateSyncing means the node is still catching up to the chain tip.
	SyncStateSyncing SyncState = iota + 1
	// SyncStateCaughtUp means the node follows the chain tip.
	SyncStateCaughtUp
)

// SyncStateEvent reports a change of SyncState.
type SyncStateEvent struct {
	Previous SyncState
	Current  SyncState
	// TipSlot is the slot of the ledger tip when the state changed.
	TipSlot uint64
	// SlotsBehind is how far the ledger tip is behind the wall-clock slot.
	SlotsBehind uint64
}

// ProtocolParamsEventType carries a ProtocolParamsEvent. The node publishes it
// after an epoch transition that changed the protocol parameters in force.
const ProtocolParamsEventType event.EventType = "ledger.protocol_params"

// ProtocolParamsEvent reports the protocol parameters in force from Epoch.
type ProtocolParamsEvent struct {
	Epoch  uint64
	Params lcommon.ProtocolParameters
}

// ProtocolParamsJSON renders params as JSON in their era's own shape, so every
// parameter of that era is present. The utxorpc form is not used: it drops
// parameters some eras have, such as Shelley's MinUtxoValue, Decentralization
// and ExtraEntropy.
func ProtocolParamsJSON(params lcommon.ProtocolParameters) (out []byte, err error) {
	if params == nil {
		return nil, errors.New("no protocol parameters")
	}
	// A rational whose value was never set makes encoding/json panic rather
	// than return an error.
	defer func() {
		if r := recover(); r != nil {
			out, err = nil, fmt.Errorf("encode protocol parameters: %v", r)
		}
	}()
	return json.Marshal(params)
}
