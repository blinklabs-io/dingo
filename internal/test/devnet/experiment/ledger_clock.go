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

package experiment

// LedgerClockWire preserves lossless CBOR encodings of the decoded NtC clock
// replies collected under one acquired point. These are re-encoded replies,
// not a claim to retain the original protocol packet framing or CBOR layout.
// Relative era times use picoseconds; slot lengths use milliseconds.
type LedgerClockWire struct {
	SystemStartCBOR []byte `json:"system_start_cbor"`
	EraHistoryCBOR  []byte `json:"era_history_cbor"`
}
