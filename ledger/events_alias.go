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

package ledger

import (
	"github.com/blinklabs-io/dingo/ledger/internal/events"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// Constants that ledger forwards from ledger/internal/events/event.go and
// ledger/internal/events/utxo_event_split.go.
const (
	// ChainsyncEventBufferSize forwards events.ChainsyncEventBufferSize.
	ChainsyncEventBufferSize = events.ChainsyncEventBufferSize

	// BlockfetchEventType forwards events.BlockfetchEventType.
	BlockfetchEventType = events.BlockfetchEventType

	// BlockEventType forwards events.BlockEventType.
	BlockEventType = events.BlockEventType

	// ChainsyncEventType forwards events.ChainsyncEventType.
	ChainsyncEventType = events.ChainsyncEventType

	// ChainsyncAwaitReplyEventType forwards events.ChainsyncAwaitReplyEventType.
	ChainsyncAwaitReplyEventType = events.ChainsyncAwaitReplyEventType

	// ConnectionClosedEventType forwards events.ConnectionClosedEventType.
	ConnectionClosedEventType = events.ConnectionClosedEventType

	// ConnectionRecycleRequestedEventType forwards events.ConnectionRecycleRequestedEventType.
	ConnectionRecycleRequestedEventType = events.ConnectionRecycleRequestedEventType

	// LedgerErrorEventType forwards events.LedgerErrorEventType.
	LedgerErrorEventType = events.LedgerErrorEventType

	// PoolStateRestoredEventType forwards events.PoolStateRestoredEventType.
	PoolStateRestoredEventType = events.PoolStateRestoredEventType

	// TransactionEventType forwards events.TransactionEventType.
	TransactionEventType = events.TransactionEventType

	// UtxoEventType forwards events.UtxoEventType.
	UtxoEventType = events.UtxoEventType

	// BlockActionApply forwards events.BlockActionApply.
	BlockActionApply = events.BlockActionApply

	// BlockActionUndo forwards events.BlockActionUndo.
	BlockActionUndo = events.BlockActionUndo

	// UtxoChangeTransaction forwards events.UtxoChangeTransaction.
	UtxoChangeTransaction = events.UtxoChangeTransaction

	// UtxoChangeGenesis forwards events.UtxoChangeGenesis.
	UtxoChangeGenesis = events.UtxoChangeGenesis

	// UtxoChangeAvvmRemoval forwards events.UtxoChangeAvvmRemoval.
	UtxoChangeAvvmRemoval = events.UtxoChangeAvvmRemoval

	// UtxoChangeRollback forwards events.UtxoChangeRollback.
	UtxoChangeRollback = events.UtxoChangeRollback

	// SyncStateEventType forwards events.SyncStateEventType.
	SyncStateEventType = events.SyncStateEventType

	// SyncStateSyncing forwards events.SyncStateSyncing.
	SyncStateSyncing = events.SyncStateSyncing

	// SyncStateCaughtUp forwards events.SyncStateCaughtUp.
	SyncStateCaughtUp = events.SyncStateCaughtUp

	// ProtocolParamsEventType forwards events.ProtocolParamsEventType.
	ProtocolParamsEventType = events.ProtocolParamsEventType

	// MaxUtxoEventEntries forwards events.MaxUtxoEventEntries.
	MaxUtxoEventEntries = events.MaxUtxoEventEntries

	// MaxUtxoEventBytes forwards events.MaxUtxoEventBytes.
	MaxUtxoEventBytes = events.MaxUtxoEventBytes
)

// BlockAction is an alias for events.BlockAction.
type BlockAction = events.BlockAction

// BlockEvent is an alias for events.BlockEvent.
type BlockEvent = events.BlockEvent

// BlockfetchEvent is an alias for events.BlockfetchEvent.
type BlockfetchEvent = events.BlockfetchEvent

// ChainsyncEvent is an alias for events.ChainsyncEvent.
type ChainsyncEvent = events.ChainsyncEvent

// ChainsyncAwaitReplyEvent is an alias for events.AwaitReplyEvent.
type ChainsyncAwaitReplyEvent = events.AwaitReplyEvent

// LedgerErrorEvent is an alias for events.LedgerErrorEvent.
type LedgerErrorEvent = events.LedgerErrorEvent

// PoolStateRestoredEvent is an alias for events.PoolRestoredEvent.
type PoolStateRestoredEvent = events.PoolRestoredEvent

// TransactionEvent is an alias for events.TransactionEvent.
type TransactionEvent = events.TransactionEvent

// UtxoChangeCause is an alias for events.UtxoChangeCause.
type UtxoChangeCause = events.UtxoChangeCause

// UtxoOutput is an alias for events.UtxoOutput.
type UtxoOutput = events.UtxoOutput

// UtxoEvent is an alias for events.UtxoEvent.
type UtxoEvent = events.UtxoEvent

// ConnectionClosedEvent is an alias for events.ConnClosedEvent.
type ConnectionClosedEvent = events.ConnClosedEvent

// ConnectionRecycleRequestedEvent is an alias for events.RecycleEvent.
type ConnectionRecycleRequestedEvent = events.RecycleEvent

// SyncState is an alias for events.SyncState.
type SyncState = events.SyncState

// SyncStateEvent is an alias for events.SyncStateEvent.
type SyncStateEvent = events.SyncStateEvent

// ProtocolParamsEvent is an alias for events.ProtocolParamsEvent.
type ProtocolParamsEvent = events.ProtocolParamsEvent

// ProtocolParamsJSON forwards events.ProtocolParamsJSON.
func ProtocolParamsJSON(params lcommon.ProtocolParameters) (out []byte, err error) {
	return events.ProtocolParamsJSON(params)
}

// UtxoEventCost forwards events.UtxoEventCost.
func UtxoEventCost(evt UtxoEvent) (entries int, bytes int) {
	return events.UtxoEventCost(evt)
}

// splitUtxoEvent forwards events.Split.
func splitUtxoEvent(evt UtxoEvent) []UtxoEvent {
	return events.Split(evt)
}
