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

package tracing

import (
	"context"
	"encoding/hex"
	"strconv"
	"time"
	"weak"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ProtocolSession identifies the actual callback owner across restarts and
// reused connection addresses without retaining its buffers after shutdown.
func ProtocolSession(ctx context.Context) uint64 {
	bc := state.Load()
	if bc == nil || !bc.cfg.Complete {
		return 0
	}
	owner := protocol.CallbackOwner(ctx)
	if owner == nil {
		bc.incomplete.Add(1)
		return 0
	}
	key := weak.Make(owner)
	if id, ok := bc.sessions.Load(key); ok {
		return id.(uint64)
	}
	id := bc.nextSession.Add(1)
	if id == 0 {
		bc.incomplete.Add(1)
		return 0
	}
	actual, _ := bc.sessions.LoadOrStore(key, id)
	if id%256 == 0 {
		bc.sessions.Range(func(k, _ any) bool {
			if k.(weak.Pointer[protocol.Protocol]).Value() == nil {
				bc.sessions.Delete(k)
			}
			return true
		})
	}
	return actual.(uint64)
}

// MarkIncomplete records an observation that could not be captured faithfully.
func MarkIncomplete() {
	if bc := state.Load(); bc != nil && bc.cfg.Complete {
		bc.incomplete.Add(1)
	}
}

// NextOperation identifies a native operation within this observation source.
// Zero means complete observations are disabled or the identity space exhausted.
func NextOperation() uint64 {
	bc := state.Load()
	if bc == nil || !bc.cfg.Complete {
		return 0
	}
	id := bc.nextOperation.Add(1)
	if id == 0 {
		bc.incomplete.Add(1)
	}
	return id
}

// Observe records a native fact at its captured boundary. Callers construct
// attributes outside component locks and guard hot paths with Complete.
func Observe(
	ctx context.Context,
	name string,
	at time.Time,
	attrs ...attribute.KeyValue,
) {
	if !Complete() {
		return
	}
	_, span := StartAt(ctx, name, at, attrs...)
	span.End(trace.WithTimestamp(at))
}

func incompleteObservations() uint64 {
	if bc := state.Load(); bc != nil && bc.cfg.Complete {
		return bc.incomplete.Load()
	}
	return 0
}

// Unsigned preserves the complete uint64 domain as a decimal attribute.
func Unsigned(key string, value uint64) attribute.KeyValue {
	return attribute.String(key, strconv.FormatUint(value, 10))
}

// ObserveHeader records an instantaneous native boundary with full ancestry.
// Callers guard attribute construction with Complete on hot paths.
func ObserveHeader(
	ctx context.Context,
	name string,
	header lcommon.BlockHeader,
	at time.Time,
	attrs ...attribute.KeyValue,
) {
	if !Complete() {
		return
	}
	_, span := StartHeader(
		ctx,
		StageApply,
		name,
		header,
		trace.WithTimestamp(at),
	)
	span.SetAttributes(
		attribute.String(
			"block.parent",
			hex.EncodeToString(header.PrevHash().Bytes()),
		),
		Unsigned("block.slot", header.SlotNumber()),
		Unsigned("block.number", header.BlockNumber()),
	)
	span.SetAttributes(attrs...)
	span.End(trace.WithTimestamp(at))
}
