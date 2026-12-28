// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package handshake establishes connections before callers assume ownership.
package handshake

import (
	"context"
	"errors"
	"net"

	ouroboros "github.com/blinklabs-io/gouroboros"
)

// Dial transfers ownership only after construction succeeds. The failed
// socket is closed before one optional retry; callers control protocol startup.
func Dial(
	ctx context.Context,
	dial func(context.Context) (net.Conn, error),
	options []ouroboros.ConnectionOptionFunc,
	retryOptions func(error) []ouroboros.ConnectionOptionFunc,
) (*ouroboros.Connection, net.Conn, error) {
	attemptOptions := options
	var previous error
	for attempt := 0; ; attempt++ {
		if cause := context.Cause(ctx); cause != nil {
			return nil, nil, errors.Join(previous, cause)
		}
		raw, err := dial(ctx)
		if err != nil {
			return nil, nil, errors.Join(previous, err, context.Cause(ctx))
		}
		if raw == nil {
			return nil, nil, errors.Join(
				previous,
				errors.New("dialer returned no connection"),
			)
		}
		interrupted := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(interrupted)
			_ = raw.Close()
		})
		opts := append([]ouroboros.ConnectionOptionFunc{
			ouroboros.WithConnection(raw),
		}, attemptOptions...)
		conn, err := ouroboros.NewConnection(opts...)
		if !stop() {
			<-interrupted
		}
		if cause := context.Cause(ctx); cause != nil {
			err = errors.Join(err, cause)
			if conn != nil {
				err = errors.Join(err, conn.Close(context.WithoutCancel(ctx)))
			}
		}
		if err == nil {
			return conn, raw, nil
		}
		err = errors.Join(err, raw.Close())
		if attempt != 0 || retryOptions == nil || context.Cause(ctx) != nil {
			return nil, nil, errors.Join(previous, err)
		}
		extra := retryOptions(err)
		if len(extra) == 0 {
			return nil, nil, err
		}
		previous = err
		attemptOptions = append(
			append([]ouroboros.ConnectionOptionFunc{}, options...),
			extra...)
	}
}
