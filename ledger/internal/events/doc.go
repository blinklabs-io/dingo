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

// Package events declares the event types that ledger publishes and
// consumes, and the splitting of a UTxO event into bounded parts.
//
// Only code under ledger/ can import this package, because it is internal to
// ledger. It imports nothing from ledger, so any package under ledger/ can
// use an event type without an import cycle.
//
// Package ledger re-exports every name it had before the types moved here, as
// aliases, constants and forwarding functions, and importers elsewhere use
// those names. The replay mark on ChainsyncEvent is unexported and is set and
// read only through Replay and IsReplay. Any package under ledger/ can call
// them; code outside ledger/ cannot import this package, and reaches
// ChainsyncEvent only through ledger's alias, which has no field or method
// for the mark.
package events
