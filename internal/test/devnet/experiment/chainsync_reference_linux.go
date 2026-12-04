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

import (
	"time"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
)

// ChainSyncReferencePlan binds the standalone tracer to the two managed
// reference-node roles without adding it to the eligible node population.
type ChainSyncReferencePlan struct {
	Tracer        ProcessSpec `json:"tracer"`
	ChainDBServer string      `json:"chaindb_server"`
	Explorer      string      `json:"explorer"`
}

// ChainSyncReferenceReadiness binds the open managed roles to the exact
// prepared prefixes before the measurement boundary.
type ChainSyncReferenceReadiness struct {
	ChainDBServer mithrilidentity.Prefix `json:"chaindb_server"`
	Explorer      mithrilidentity.Prefix `json:"explorer"`
}

// ChainSyncReferenceMeasurement retains the exact selected-chain target and
// the positive observed duration independently of the profile watchdog.
type ChainSyncReferenceMeasurement struct {
	Target     mithrilidentity.Point `json:"target"`
	ObservedAt time.Time             `json:"observed_at"`
	DurationNS int64                 `json:"duration_ns"`
}
