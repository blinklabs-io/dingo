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

package ouroboros

import (
	ouroboros "github.com/blinklabs-io/gouroboros"
)

// RemoteFollowsChain reports whether the remote on connId runs an active
// chain-sync server session against this node, that is, follows this node's
// chain over that connection.
//
// A session is active from the moment this node has answered the remote's
// first MsgRequestNext on the connection until the remote ends it with
// MsgDone or the connection closes. A remote that has only sent
// MsgFindIntersect is not following yet, and one that sent MsgDone no longer
// is, although its connection stays open. Session state is used rather than
// the time of the last request, because a remote parked on MsgAwaitReply at
// the tip sends nothing until the next block, which can take minutes.
func (o *Ouroboros) RemoteFollowsChain(connId ouroboros.ConnectionId) bool {
	if o == nil {
		return false
	}
	v, ok := o.chainsyncServerSessions.Load(connId)
	if !ok {
		return false
	}
	s, ok := v.(*chainsyncServerSession)
	if !ok || s == nil || s.stop == nil {
		return false
	}
	return !isClosed(s.stop) && !isClosed(s.connDone)
}

// chainsyncServerSession is the chain-sync server protocol instance that
// answered a remote's RequestNext on one connection.
type chainsyncServerSession struct {
	// stop closes when the instance stops, as when the remote sends MsgDone.
	stop <-chan struct{}
	// connDone closes when the connection that owns the instance begins
	// shutdown. It is nil when the instance has no owning connection.
	connDone <-chan any
}

// recordChainsyncServerSession records that the server instance with the
// given stop channel answered a RequestNext on connId.
func (o *Ouroboros) recordChainsyncServerSession(
	connId ouroboros.ConnectionId,
	stop <-chan struct{},
	connDone <-chan any,
) {
	if v, ok := o.chainsyncServerSessions.Load(connId); ok {
		if s, ok := v.(*chainsyncServerSession); ok && s.stop == stop &&
			s.connDone == connDone {
			return
		}
	}
	o.chainsyncServerSessions.Store(connId, &chainsyncServerSession{
		stop:     stop,
		connDone: connDone,
	})
}

// forgetChainsyncServerSession removes the session record of a closed
// connection. The close event is delivered asynchronously, and a peer that
// reuses its listening port can open a replacement connection with the same
// ConnectionId before the event is handled, so a record whose connection is
// still open belongs to that replacement and is kept.
func (o *Ouroboros) forgetChainsyncServerSession(connId ouroboros.ConnectionId) {
	v, ok := o.chainsyncServerSessions.Load(connId)
	if !ok {
		return
	}
	if s, ok := v.(*chainsyncServerSession); ok && s != nil &&
		s.connDone != nil && !isClosed(s.connDone) {
		return
	}
	o.chainsyncServerSessions.CompareAndDelete(connId, v)
}

// isClosed reports whether ch is closed. A nil channel is never closed.
func isClosed[T any](ch <-chan T) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// RemoteSendsTxs reports whether the remote on connId runs an active
// tx-submission session toward this node: the remote has sent MsgInit and this
// node's pull loop for that connection is still running. The session lasts
// until the connection closes or either side ends the protocol. It does not
// mean the remote has transactions to send, only that it is the source this
// node pulls from.
func (o *Ouroboros) RemoteSendsTxs(connId ouroboros.ConnectionId) bool {
	if o == nil {
		return false
	}
	_, ok := o.txsubmissionServerSessions.Load(connId)
	return ok
}

// beginTxsubmissionServerSession records that a tx-submission server pull
// loop runs for connId and returns the function that ends the record.
//
// A remote that sends MsgDone and then MsgInit on the same connection starts
// a new loop before the old one has returned, so each loop owns its record
// through a unique token and ends only that record.
func (o *Ouroboros) beginTxsubmissionServerSession(
	connId ouroboros.ConnectionId,
) func() {
	// A non-zero-size allocation: pointers to distinct zero-size values may
	// compare equal.
	token := new(byte)
	o.txsubmissionServerSessions.Store(connId, token)
	return func() { o.txsubmissionServerSessions.CompareAndDelete(connId, token) }
}
