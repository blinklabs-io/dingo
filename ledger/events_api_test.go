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
	"reflect"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
)

// TestChainsyncEventExportedSurface pins the API of ChainsyncEvent to what
// importers of ledger could use before the type moved. A new exported field
// lets any producer set state that only ledger may set, such as the flag that
// marks a replayed header.
func TestChainsyncEventExportedSurface(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeFor[ChainsyncEvent]()
	var got []string
	for f := range typ.Fields() {
		if f.IsExported() {
			got = append(got, f.Name)
		}
	}
	slices.Sort(got)

	want := []string{
		"ArrivalTime",
		"BlockHeader",
		"BlockNumber",
		"ConnectionId",
		"ForecastHorizonWait",
		"HeaderCryptoVerificationGeneration",
		"InvalidatePeerHeaderHistory",
		"PeerTipAdmission",
		"PeerTipUpdate",
		"Point",
		"Rollback",
		"SessionReopened",
		"SyncTarget",
		"SyncTargetTrusted",
		"Tip",
		"Type",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("exported fields of ChainsyncEvent = %v, want %v", got, want)
	}
	if n := typ.NumMethod() + reflect.PointerTo(typ).NumMethod(); n != 0 {
		t.Fatalf("ChainsyncEvent has %d exported methods, want 0", n)
	}
}

// TestSplitUtxoEventForwardsToSplit checks the forwarder that the genesis
// path in chainsync.go calls: an event over the entry bound comes back as
// bounded parts that keep every output.
func TestSplitUtxoEventForwardsToSplit(t *testing.T) {
	t.Parallel()

	evt := UtxoEvent{Cause: UtxoChangeGenesis}
	for i := range MaxUtxoEventEntries + 1 {
		evt.Added = append(evt.Added, UtxoOutput{
			Ref: models.UtxoId{Hash: []byte{byte(i), byte(i >> 8)}, Idx: 0},
		})
	}

	parts := splitUtxoEvent(evt)

	if len(parts) < 2 {
		t.Fatalf("got %d parts, want the event cut into at least 2", len(parts))
	}
	total := 0
	for _, part := range parts {
		entries, _ := UtxoEventCost(part)
		if entries > MaxUtxoEventEntries {
			t.Fatalf("part has %d entries, bound is %d", entries, MaxUtxoEventEntries)
		}
		if part.Cause != UtxoChangeGenesis {
			t.Fatalf("part cause = %v, want genesis", part.Cause)
		}
		total += len(part.Added)
	}
	if total != len(evt.Added) {
		t.Fatalf("parts hold %d outputs, want %d", total, len(evt.Added))
	}
}
