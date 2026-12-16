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
	stop, ok := v.(<-chan struct{})
	if !ok || stop == nil {
		return false
	}
	select {
	case <-stop:
		return false
	default:
		return true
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
