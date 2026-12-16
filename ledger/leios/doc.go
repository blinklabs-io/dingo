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

// Package leios implements the Dijkstra top-N voting committee,
// stake-quorum vote tallying, and endorser-block certificate construction
// and validation.
//
// Voting committees are computed deterministically from the mark stake
// snapshot. Pools are ordered by stake descending, with pool key hash
// ascending as the tie-breaker, and the first LeiosCommitteeSize pools are
// selected. Registered zero-stake pools remain candidates and can occupy a
// seat when the configured size exceeds the number of positive-stake pools.
// Voter IDs follow the selected order.
//
// Votes carry a BLS12-381 MinSig signature (48-byte signatures in G1,
// 96-byte public keys in G2). Normal votes sign the slot and endorser-block
// hash; Musashi prototype votes sign the bare hash bytes of the ranking block
// that announced the endorser block. Collected votes meet quorum when their
// combined stake is at least the QuorumStakeThreshold protocol parameter
// (tau) times total active stake. Quorum produces a certificate of the
// signers bitfield plus one aggregated BLS signature.
//
// A network whose genesis selects post-quantum votes uses FN-DSA-512
// signatures as CIP-0206 objects instead. They do not aggregate, so a
// certificate carries the signers bitfield and the list of the signers' vote
// signatures, and each is verified against its voter's registered key. Seats
// are persistent, so a vote needs no eligibility proof. See pq.go.
//
// A manager retains the newest election it emitted a local vote in, its
// announcing ranking-block hash and voted seats. This bounded signing
// history survives rollback and TTL cleanup: the manager never emits a
// competing announcement in that election or returns to an earlier one.
// Multiple configured keys may still vote for distinct seats of the same
// announcement.
//
// Committees are recomputed from persisted stake snapshots; collected votes
// live in a TTL-bounded memory store. A configured LocalVoteSafetyStore
// additionally reserves a durable floor before local signing. Its history
// belongs to a network genesis and BLS credential and survives rollback and
// manager
// reconstruction; persistence failure prevents local signing when configured.
// Node composition configures a store; nil is the in-memory test seam.
package leios
