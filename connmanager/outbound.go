// Copyright 2024 Blink Labs Software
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

package connmanager

import (
	"context"
	"fmt"
	"net"
	"slices"
	"time"

	connhandshake "github.com/blinklabs-io/dingo/internal/handshake"
	ouroboros "github.com/blinklabs-io/gouroboros"
)

func (c *ConnectionManager) CreateOutboundConn(
	ctx context.Context,
	address string,
) (*ouroboros.Connection, error) {
	var clientAddr net.Addr
	dialer := net.Dialer{
		Timeout: 10 * time.Second,
	}
	if c.config.OutboundSourcePort > 0 {
		// Setup connection to use our listening port as the source port
		// This is required for peer sharing to be useful
		clientAddr, _ = net.ResolveTCPAddr(
			"tcp",
			fmt.Sprintf(":%d", c.config.OutboundSourcePort),
		)
		dialer.LocalAddr = clientAddr
		dialer.Control = socketControl
	}
	c.config.Logger.Debug(
		"establishing TCP connection to: "+address,
		"role", "client",
	)
	dial := func(ctx context.Context) (net.Conn, error) {
		var raw net.Conn
		var err error
		if c.config.OutboundDialer != nil {
			raw, err = c.config.OutboundDialer(ctx, address)
		} else {
			raw, err = dialer.DialContext(ctx, "tcp", address)
		}
		if err != nil {
			return nil, err
		}
		// Source-port reuse needs RST on close so the next attempt can reuse
		// the same four-tuple rather than waiting for TIME_WAIT.
		if c.config.OutboundSourcePort > 0 {
			if lingerErr := enableTCPLingerZero(raw); lingerErr != nil {
				c.config.Logger.Warn(
					"outbound: failed to enable SO_LINGER 0 on dialed connection",
					"role",
					"client",
					"address",
					address,
					"error",
					lingerErr,
				)
			}
		}
		return withSocketDeadlines(raw), nil
	}
	connOpts := append([]ouroboros.ConnectionOptionFunc{
		ouroboros.WithLogger(c.config.Logger),
	}, c.outboundConnOptList()...)
	connOpts = append(connOpts, ouroboros.WithDelayMuxerStart(true))
	var retryOptions func(error) []ouroboros.ConnectionOptionFunc
	if c.config.OutboundConnRetryOpts != nil {
		retryOptions = func(err error) []ouroboros.ConnectionOptionFunc {
			extra := c.config.OutboundConnRetryOpts(err)
			if len(extra) == 0 {
				return nil
			}
			// Every attempt keeps protocol callbacks behind registration.
			return append(
				slices.Clone(extra),
				ouroboros.WithDelayMuxerStart(true),
			)
		}
	}
	c.config.Logger.Debug(
		"establishing ouroboros protocol to "+address, "role", "client",
	)
	oConn, tmpConn, err := connhandshake.Dial(ctx, dial, connOpts, retryOptions)
	if err != nil {
		return nil, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, joinCloseErr(ctxErr, OuroborosCloser{Conn: oConn})
	}
	c.config.Logger.Info(
		"connected ouroboros to "+address,
		"role", "client",
	)
	c.config.Logger.Debug(
		"peer address mapping: address: "+address,
		"role", "client",
		"connection_id", oConn.Id().String(),
	)
	peerAddr := address
	if tmpConn.RemoteAddr() != nil {
		peerAddr = tmpConn.RemoteAddr().String()
	}
	c.config.Logger.Debug(
		"outbound connection established",
		"target_address", address,
		"resolved_address", peerAddr,
		"connection_id", oConn.Id().String(),
	)
	if !c.AddConnection(oConn, false, peerAddr) {
		rejectErr := fmt.Errorf(
			"connection rejected (shutdown or collision): %s",
			address,
		)
		return nil, joinCloseErr(rejectErr, OuroborosCloser{Conn: oConn})
	}
	c.startMuxer(oConn)
	return oConn, nil
}
