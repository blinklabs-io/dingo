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
	"errors"
	"math"
	"time"
)

// HostClockPair brackets one CLOCK_REALTIME read with CLOCK_MONOTONIC reads.
// It establishes a local clock relationship, independently of UTC accuracy.
type HostClockPair struct {
	BeforeNS int64     `json:"before_monotonic_ns,string"`
	WallUTC  time.Time `json:"wall_utc"`
	AfterNS  int64     `json:"after_monotonic_ns,string"`
	Error    string    `json:"error,omitempty"`
}

// OffsetBounds returns wall-minus-monotonic bounds in nanoseconds. Unsupported
// timestamp ranges and failed or reversed reads cannot qualify a clock join.
func (p HostClockPair) OffsetBounds() (int64, int64, error) {
	wall := p.WallUTC.UnixNano()
	if p.Error != "" || p.WallUTC.IsZero() || !time.Unix(0, wall).Equal(p.WallUTC) ||
		p.BeforeNS < 0 ||
		p.AfterNS < p.BeforeNS ||
		wall < math.MinInt64+p.AfterNS {
		return 0, 0, errors.New("invalid paired host clock observation")
	}
	return wall - p.AfterNS, wall - p.BeforeNS, nil
}
