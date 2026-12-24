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
	"fmt"
	"math"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// ReadHostClockPair records actual syscall bounds without adjusting any clock.
func ReadHostClockPair() HostClockPair {
	var before, wall, after unix.Timespec
	err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &before)
	err = errors.Join(err, unix.ClockGettime(unix.CLOCK_REALTIME, &wall))
	err = errors.Join(err, unix.ClockGettime(unix.CLOCK_MONOTONIC, &after))
	pair := HostClockPair{Error: errorText(err)}
	for _, ts := range []unix.Timespec{before, wall, after} {
		if ts.Sec < 0 || int64(ts.Sec) > (math.MaxInt64-999999999)/1000000000 ||
			ts.Nsec < 0 ||
			ts.Nsec >= 1000000000 {
			pair.Error = errorText(
				errors.Join(
					err,
					errors.New("host clock exceeds nanosecond range"),
				),
			)
			return pair
		}
	}
	pair.BeforeNS, pair.AfterNS = before.Nano(), after.Nano()
	pair.WallUTC = time.Unix(int64(wall.Sec), int64(wall.Nsec)).UTC()
	if _, _, e := pair.OffsetBounds(); e != nil {
		pair.Error = errorText(errors.Join(err, e))
	}
	return pair
}

// RecordHostClock captures the controller's clock domain before or after the
// measured processes. The daemon identity belongs to the attached controller.
func (p *Process) RecordHostClock(phase string, j *Journal) error {
	if p.Spec.Name != "benchmark-collector" ||
		(phase != "start" && phase != "final") {
		return errors.New(
			"host clock capture requires the declared collector and boundary",
		)
	}
	if p.Identity.PID != os.Getpid() {
		return errors.New(
			"host clock must be captured by the calling collector",
		)
	}
	if err := p.Alive(); err != nil {
		return err
	}
	pair := ReadHostClockPair()
	err := j.Append(
		p.Spec.Name,
		p.Spec.Generation,
		"host.clock."+phase,
		time.Time{},
		map[string]any{"identity": p.Identity, "clock": pair},
	)
	if pair.Error != "" {
		err = errors.Join(err, fmt.Errorf("host clock capture: %s", pair.Error))
	}
	return errors.Join(err, p.Alive())
}
