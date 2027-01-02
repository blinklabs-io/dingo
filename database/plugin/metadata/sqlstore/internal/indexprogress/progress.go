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

// Package indexprogress logs the progress of index builds, which can run for
// hours on a large table and would otherwise be indistinguishable from a
// stalled process.
package indexprogress

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// heartbeatInterval is how often a running build reports that it is running.
const heartbeatInterval = time.Minute

// Index names one index build and its place in the set being built.
type Index struct {
	Name     string
	Table    string
	Position int
	Total    int
}

// Build runs build, logging when it starts, periodically while it runs and,
// if it succeeds, how long it took. The heartbeat stops before the completion
// is logged.
func Build(
	ctx context.Context,
	logger *slog.Logger,
	index Index,
	build func() error,
) error {
	return buildWithHeartbeat(ctx, logger, heartbeatInterval, index, build)
}

func buildWithHeartbeat(
	ctx context.Context,
	logger *slog.Logger,
	interval time.Duration,
	index Index,
	build func() error,
) error {
	logger = logger.With(
		"index", index.Name,
		"table", index.Table,
		"position", index.Position,
		"total", index.Total,
	)
	logger.Info("building index")
	started := time.Now()
	stop := make(chan struct{})
	var heartbeat sync.WaitGroup
	heartbeat.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				logger.Info(
					"index build still running",
					"elapsed", time.Since(started),
				)
			}
		}
	})
	// Stop the heartbeat before reporting completion, and on every return, so
	// no heartbeat is logged after the build has finished.
	stopHeartbeat := sync.OnceFunc(func() {
		close(stop)
		heartbeat.Wait()
	})
	defer stopHeartbeat()
	err := build()
	stopHeartbeat()
	if err != nil {
		return err
	}
	logger.Info("built index", "duration", time.Since(started))
	return nil
}
