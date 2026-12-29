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
	"errors"
	"fmt"
	"net"
	"time"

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
	var tmpConn net.Conn
	var err error
	if c.config.OutboundDialer != nil {
		tmpConn, err = c.config.OutboundDialer(ctx, address)
	} else {
		tmpConn, err = dialer.DialContext(ctx, "tcp", address)
	}
	if err != nil {
		return nil, err
	}
	// When source-port reuse is in use, force RST on close so the
	// 4-tuple does not get stuck in TIME_WAIT and block a subsequent
	// dial to the same peer with EADDRNOTAVAIL.
	if c.config.OutboundSourcePort > 0 {
		if lingerErr := enableTCPLingerZero(tmpConn); lingerErr != nil {
			c.config.Logger.Warn(
				"outbound: failed to enable SO_LINGER 0 on dialed connection",
				"role", "client",
				"address", address,
				"error", lingerErr,
			)
		}
	}
	tmpConn = withSocketDeadlines(tmpConn)
	// Build connection options
	connOpts := make(
		[]ouroboros.ConnectionOptionFunc,
		0,
		3+len(c.outboundConnOptList()),
	)
	connOpts = append(connOpts,
		ouroboros.WithConnection(tmpConn),
		ouroboros.WithLogger(c.config.Logger),
	)
	connOpts = append(
		connOpts,
		c.outboundConnOptList()...,
	)
	// Protocol callbacks must not run until their connection has an owner.
	connOpts = append(connOpts, ouroboros.WithDelayMuxerStart(true))
	// Setup Ouroboros connection
	c.config.Logger.Debug(
		"establishing ouroboros protocol to "+address,
		"role", "client",
	)
	// NewConnection runs the handshake without a context, so closing the
	// socket is the only way to interrupt it when ctx is cancelled.
	stopOnCancel := context.AfterFunc(ctx, func() {
		_ = tmpConn.Close()
	})
	oConn, err := ouroboros.NewConnection(
		connOpts...,
	)
	stopOnCancel()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = errors.Join(ctxErr, err)
		}
		return nil, joinCloseErr(err, tmpConn)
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
