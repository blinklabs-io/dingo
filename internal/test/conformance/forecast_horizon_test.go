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

package conformance

import "testing"

func TestSlotToTimeForecastHorizonIsExclusive(t *testing.T) {
	t.Parallel()
	const horizon = 432000
	provider := NewDingoStateProvider(nil)
	provider.SetForecastHorizon(horizon)

	for _, tc := range []struct {
		name    string
		slot    uint64
		wantErr bool
	}{
		{"one slot before the horizon", horizon - 1, false},
		{"at the horizon", horizon, true},
		{"past the horizon", horizon + 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := provider.SlotToTime(tc.slot)
			if (err != nil) != tc.wantErr {
				t.Fatalf(
					"SlotToTime(%d) error = %v, want error: %t",
					tc.slot,
					err,
					tc.wantErr,
				)
			}
		})
	}
}

func TestSlotToTimeWithoutForecastHorizonConvertsAnySlot(t *testing.T) {
	t.Parallel()
	provider := NewDingoStateProvider(nil)
	if _, err := provider.SlotToTime(1 << 40); err != nil {
		t.Fatalf("SlotToTime without a horizon: %v", err)
	}
}
