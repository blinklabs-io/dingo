package ledger

import (
	"github.com/blinklabs-io/dingo/ledger/internal/events"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// Forwarders for event.go.

// ChainsyncEventBufferSize forwards events.ChainsyncEventBufferSize.
const ChainsyncEventBufferSize = events.ChainsyncEventBufferSize

// BlockfetchEventType forwards events.BlockfetchEventType.
const BlockfetchEventType = events.BlockfetchEventType

// BlockEventType forwards events.BlockEventType.
const BlockEventType = events.BlockEventType

// ChainsyncEventType forwards events.ChainsyncEventType.
const ChainsyncEventType = events.ChainsyncEventType

// ChainsyncAwaitReplyEventType forwards events.ChainsyncAwaitReplyEventType.
const ChainsyncAwaitReplyEventType = events.ChainsyncAwaitReplyEventType

// ConnectionClosedEventType forwards events.ConnectionClosedEventType.
const ConnectionClosedEventType = events.ConnectionClosedEventType

// ConnectionRecycleRequestedEventType forwards events.ConnectionRecycleRequestedEventType.
const ConnectionRecycleRequestedEventType = events.ConnectionRecycleRequestedEventType

// LedgerErrorEventType forwards events.LedgerErrorEventType.
const LedgerErrorEventType = events.LedgerErrorEventType

// PoolStateRestoredEventType forwards events.PoolStateRestoredEventType.
const PoolStateRestoredEventType = events.PoolStateRestoredEventType

// TransactionEventType forwards events.TransactionEventType.
const TransactionEventType = events.TransactionEventType

// UtxoEventType forwards events.UtxoEventType.
const UtxoEventType = events.UtxoEventType

// BlockAction is an alias for events.BlockAction.
type BlockAction = events.BlockAction

// BlockActionApply forwards events.BlockActionApply.
const BlockActionApply = events.BlockActionApply

// BlockActionUndo forwards events.BlockActionUndo.
const BlockActionUndo = events.BlockActionUndo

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

// UtxoChangeTransaction forwards events.UtxoChangeTransaction.
const UtxoChangeTransaction = events.UtxoChangeTransaction

// UtxoChangeGenesis forwards events.UtxoChangeGenesis.
const UtxoChangeGenesis = events.UtxoChangeGenesis

// UtxoChangeAvvmRemoval forwards events.UtxoChangeAvvmRemoval.
const UtxoChangeAvvmRemoval = events.UtxoChangeAvvmRemoval

// UtxoChangeRollback forwards events.UtxoChangeRollback.
const UtxoChangeRollback = events.UtxoChangeRollback

// UtxoOutput is an alias for events.UtxoOutput.
type UtxoOutput = events.UtxoOutput

// UtxoEvent is an alias for events.UtxoEvent.
type UtxoEvent = events.UtxoEvent

// ConnectionClosedEvent is an alias for events.ConnClosedEvent.
type ConnectionClosedEvent = events.ConnClosedEvent

// ConnectionRecycleRequestedEvent is an alias for events.RecycleEvent.
type ConnectionRecycleRequestedEvent = events.RecycleEvent

// SyncStateEventType forwards events.SyncStateEventType.
const SyncStateEventType = events.SyncStateEventType

// SyncState is an alias for events.SyncState.
type SyncState = events.SyncState

// SyncStateSyncing forwards events.SyncStateSyncing.
const SyncStateSyncing = events.SyncStateSyncing

// SyncStateCaughtUp forwards events.SyncStateCaughtUp.
const SyncStateCaughtUp = events.SyncStateCaughtUp

// SyncStateEvent is an alias for events.SyncStateEvent.
type SyncStateEvent = events.SyncStateEvent

// ProtocolParamsEventType forwards events.ProtocolParamsEventType.
const ProtocolParamsEventType = events.ProtocolParamsEventType

// ProtocolParamsEvent is an alias for events.ProtocolParamsEvent.
type ProtocolParamsEvent = events.ProtocolParamsEvent

// ProtocolParamsJSON forwards events.ProtocolParamsJSON.
func ProtocolParamsJSON(params lcommon.ProtocolParameters) (out []byte, err error) {
	return events.ProtocolParamsJSON(params)
}

// Forwarders for utxo_event_split.go.

// MaxUtxoEventEntries forwards events.MaxUtxoEventEntries.
const MaxUtxoEventEntries = events.MaxUtxoEventEntries

// MaxUtxoEventBytes forwards events.MaxUtxoEventBytes.
const MaxUtxoEventBytes = events.MaxUtxoEventBytes

// UtxoEventCost forwards events.UtxoEventCost.
func UtxoEventCost(evt UtxoEvent) (entries int, bytes int) {
	return events.UtxoEventCost(evt)
}

// splitUtxoEvent forwards events.Split.
func splitUtxoEvent(evt UtxoEvent) []UtxoEvent {
	return events.Split(evt)
}
