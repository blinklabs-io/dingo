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
