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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package mcp

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"

	"github.com/stretchr/testify/require"
)

// probeConnector reports the context the pool connects with.
type probeConnector struct {
	connecting chan context.Context
}

func (c *probeConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c.connecting <- ctx
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *probeConnector) Driver() driver.Driver { return nil }

// The first connection is bounded by the caller's context alone, so a slow
// open cannot fail on an internal deadline.
func TestPingOpenedUsesOnlyCallerContext(t *testing.T) {
	t.Parallel()
	connector := &probeConnector{
		connecting: make(chan context.Context, 1),
	}
	db := sql.OpenDB(connector)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- pingOpened(ctx, db) }()

	connectCtx := <-connector.connecting
	_, hasDeadline := connectCtx.Deadline()
	require.False(t, hasDeadline, "ping imposed its own deadline")

	cancel()
	err := <-result
	require.ErrorContains(t, err, "open read-only SQLite")
	require.ErrorIs(t, err, context.Canceled)
	// The failed pool is closed. The caller's context is already cancelled, so
	// a pool left open would report cancellation instead of closure, and the
	// probe connector is never asked to block.
	require.ErrorContains(t, db.PingContext(ctx), "database is closed")
}
