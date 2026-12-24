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

// Package dmq implements CIP-0137's Decentralized Message Queue: the generic
// message pool shared by every DMQ topic instance, and the Stack that serves
// it to local producers and consumers over a Unix socket alongside the Cardano
// stack. The pool itself holds no opinion about authentication, KES/opcert
// validation, network wiring, or peer selection.
//
// The wire types -- Message, MessagePayload, and OperationalCertificate, along
// with their CBOR encode/decode and message-ID computation -- already exist
// upstream as github.com/blinklabs-io/gouroboros/protocol/common's
// DmqMessage, DmqMessagePayload, and OperationalCertificate. This package
// reuses them rather than redefining CIP-0137's CDDL a second time.
//
// # MessageMempool
//
// MessageMempool de-duplicates messages by their 32-byte message ID, retains
// admitted messages in arrival order behind a size bound, and expires them
// once their CIP-0137 expiresAt timestamp passes. A background goroutine
// sweeps expired messages on a fixed interval; Start launches it and Stop
// tears it down.
//
// # Per-peer diffusion cursor
//
// Each connected peer gets its own FIFO cursor over the arrival-ordered
// message log, obtained by calling NextForPeer with that peer's identifier.
// A peer new to the pool starts at the beginning of the retained log; each
// call advances that peer's cursor past the message it returns. This mirrors
// CIP-0137's per-peer outstanding-message-ids queue for the node-to-node
// message-submission mini-protocol (protocol 11). The pool does not run that
// protocol's blocking/non-blocking request state machine; PeerConn does.
//
// # Size limits and backpressure
//
// Config.Capacity and Config.MaxMessages bound the pool's total CBOR-encoded
// size and message count. Add rejects a message that would exceed either
// bound with ErrFull, and rejects an already-expired message with ErrExpired,
// so callers can apply their own backpressure or reply with a CIP-0137 reject
// reason without the pool growing unbounded between TTL sweeps.
//
// # Local submission and notification
//
// A Stack owns one topic instance: a MessageMempool, a connection manager of
// its own, and a Unix socket speaking the DMQ node-to-client handshake under
// the topic's network magic. Each connection carries both local mini-protocols.
//
// # Peers
//
// A Stack built with StackConfig.Peers also accepts and dials node-to-node
// peers: it listens on PeerConfig.ListenAddrs, and a manager dials the peers
// of PeerConfig.Topology and of the ledger, within MinPeers and MaxPeers, with
// backoff for a peer that fails. Inbound connections do not count toward
// MinPeers and stop short of the room kept for dialed peers (MinPeers, or the
// local roots' valency if larger), so a flood of them cannot take it. Ledger peers are untrusted and are dialed only
// through netguard. Several names for one server count as one peer: a dialed
// connection that reaches a remote address the manager already holds is
// closed. See PeerConfig.
//
// Local message submission validates a message in order -- already expired,
// an operational certificate whose KES window has ended by the current period
// (only when StackConfig.CurrentKESPeriod is set), expiry beyond the
// configured message TTL, CIP-0137 authentication -- and then admits it to
// the pool. It replies accept, or rejects with the current CIP-0137 reason:
// expired, invalid (with the validation error), alreadyReceived for a
// duplicate ID, or other (with the error) when the current KES period cannot
// be resolved or the pool is full.
//
// # Node-to-node exchange
//
// Stack.AttachPeer runs CIP-0137's node-to-node message submission, versions 2
// and 3 as dmq-node encodes them, over a connection the caller supplies. A
// version 2 peer gets each pool's messages paced; a version 3 peer does not.
// Both sides can
// serve and pull: the serving side announces pooled message IDs and sizes from a
// per-peer cursor and returns bodies on request, and the pulling side, which is
// the connection's initiator, fetches the IDs it lacks and admits them through
// the same checks a local submission gets, including the size limits CIP-0137
// fixes. Each reply is authenticated at one current slot, judging each message
// on its own: one too close to its pool's others, or whose operational
// certificate counter went backwards, is dropped, and any other invalid
// message ends the connection with none of the reply admitted. The connection also
// runs keep-alive on dmq-node's mini-protocol number 12.
// internal/test/dmqinterop runs it against a real dmq-node.
//
// Local message notification gives each connection its own cursor over the
// pool, so every consumer receives each unexpired message once. A feeder
// goroutine moves messages from the cursor into the connection's notification
// queue and holds back any message the queue refuses, so a slow consumer
// delays messages but loses none except those that expire before delivery. Blocking and non-blocking requests are answered by the
// gouroboros notification server.
package dmq
