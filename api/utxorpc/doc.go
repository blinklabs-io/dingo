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

// Package utxorpc implements Dingo's UTxO RPC server, serving the
// utxorpc.v1alpha and utxorpc.v1beta gRPC APIs defined by the UTxO RPC spec.
//
// The Utxorpc type is a gRPC server that translates incoming requests
// into queries against the ledger and mempool packages and streams
// results back to clients. It is started when
// DINGO_PLUGINS_API_UTXORPC_CONFIG_PORT is non-zero, in either storage mode.
// An "api" node answers query requests from its IndexerDB; a "core" node
// answers UTxO and inline datum reads from the ledger's live UTxO set and
// refuses transaction reads (ErrQueryNeedsAPIStorage).
//
// # API versions
//
// Methods present in both versions are implemented once, on the v1alpha
// messages. The v1beta services reuse them and encode every response as the
// matching v1beta message (see betaCodec), because the two cardano schemas are
// not wire-compatible. ReadState exists only in v1beta and is implemented on
// the v1beta messages directly.
// The v1beta-only fields Tx.votes, WitnessSet.redeemers and
// WitnessSet.bootstrap_witnesses, and TxOutput.original_cbor, are read from
// the ledger objects the response is built from; original_cbor is the stored
// output encoding, never a re-encoding. Because a v1beta response carries
// stored bytes twice, MaxResponseBytes charges them twice for v1beta.
//
// # FollowTip
//
// FollowTip opens with a reset to the point it follows from, then sends an
// apply per block, as cardano-node does. A rollback is an undo per orphaned
// block, newest first, each carrying the block as its apply did, then the
// applies of the new chain. The orphaned blocks are read back as WatchTx reads
// them, so a rollback deeper than the security parameter, or one whose blocks
// are no longer retained, cannot be undone: it is then a single reset to the
// rollback point, with no undo before it. A rollback below the stream's start,
// or to the client's current position, is also a reset, since there is no
// block the client holds to undo.
//
// # Plutus data
//
// Every method that returns parsed Plutus data (datums, redeemer payloads)
// encodes a constructor in the CBOR tag form: Constr.Tag is 121-127 for
// constructors 0-6 and 1280-1400 for 7-127, and a larger constructor is Tag
// 102 with the index in AnyConstructor. ReadData and EvalTx use the same
// converter as ReadUtxos, so one datum has one encoding in every method.
//
// # EvalTx
//
// EvalTx evaluates every redeemer, as cardano-node does, and a failure is
// reported against the redeemer that failed: the v1beta EvalError carries its
// purpose and index, and the v1alpha message names it. A redeemer that points
// to no script purpose fails on its own, as does one whose purpose a native
// script governs, which has no Plutus script to run. A redeemer whose script
// context cannot be built fails with that translation error and no execution
// units;
// the other redeemers still evaluate and keep their units. That includes the
// PlutusV1 and PlutusV2 rules SubmitTx applies to the whole transaction: a
// PlutusV1 context cannot carry an inline datum on any input, reference input
// or output, and neither language can carry a treasury donation, the current
// treasury value, votes, proposals or Conway-only certificates. When any redeemer
// fails the report still carries a fee and total execution units, as
// cardano-node's does: the total sums the succeeded redeemers, and the fee is
// the minimum fee of the transaction with each succeeded redeemer's evaluated
// units written into it and each failed redeemer keeping the units it was
// submitted with. A failure no redeemer caused, such as an unresolvable input,
// is one error with no purpose, fee or execution units.
//
// The report also carries the messages each redeemer's script traced, a
// failed script's included, in (purpose, index) order and then in emission
// order; a v1beta trace carries its redeemer's purpose and index. When
// MaxResponseBytes is set, the traces are the longest ordered prefix whose
// encoding in the report fits within it; otherwise every trace is returned.
//
// # Field masks
//
// A request's field_mask prunes the response with standard FieldMask
// semantics; an empty mask returns the full response. Paths use proto field
// names, and the JSON (lowerCamel) spelling is accepted as well. Only a
// path's last element may be a repeated field. A path that names no field is
// InvalidArgument rather than ignored. Each method applies the mask to the
// data it returns, never to the cursors and stream position a client needs
// to continue:
//
//   - ReadParams, ReadGenesis, ReadEraSummary, ReadTx and ReadState: the
//     whole response.
//   - FetchBlock and DumpHistory: each block (AnyChainBlock), so
//     "native_bytes" returns only the stored block bytes; DumpHistory's
//     next_token is never masked.
//   - ReadUtxos and SearchUtxos: each AnyUtxoData; ReadData: each
//     AnyChainDatum. ledger_tip and SearchUtxos' next_token are never masked.
//   - FollowTip: the block of each apply or undo; WatchTx: the transaction of
//     each apply or undo; WatchMempool: each TxInMempool. Reset, idle and tip
//     are never masked.
//
// v1beta paths resolve against the v1beta messages, so a v1beta-only field
// such as TxOutput.original_cbor can be selected there; v1alpha rejects it.
// Response limits are charged before the mask is applied.
//
// # Predicate evaluation
//
// SearchUtxos uses UtxoPredicate filters over live UTxOs. Exact addresses are
// compared by complete output address bytes, while payment/delegation parts
// are credential-scoped. A Byron address has neither part (CIP-19), so only
// its exact address matches it, in every method, although the IndexerDB's
// payment index keys a Byron output by its address root. Enterprise and
// pointer addresses carry no stake credential, so a delegation part never
// matches them, even one of all zeros. A nil SearchUtxos
// predicate scans all addresses. A
// lone match becomes the query's address and asset fields. In any
// AssetPattern an empty policy id matches every policy and an empty asset
// name every name, so an empty pattern matches any native asset; it never
// matches an output or transaction that holds, moves or mints no native
// asset. On a node with an IndexerDB such a pattern still bounds the read: a
// name alone reads the holdings of the assets with that name under any
// policy, and an empty pattern reads live outputs in ledger order and stops
// once the page is full, so a full page does not wait on every holder. A core
// node's live UTxO set has no asset index and checks each output it reads. A predicate with
// not, all_of or any_of reads the outputs of the addresses it can match, held
// to the assets it can match, through the same address and asset lookups, or
// every live output when a not leaves nothing to narrow by, and evaluates the
// whole predicate on each one with the TxPredicate rules below. An all_of
// child bounds the whole predicate. An any_of is bounded by address only when
// every branch that can match is bounded by address, and by asset only when
// every such branch is bounded by asset, so an any_of mixing an address-only
// branch with an asset-only branch reads every live output. A not bounds
// nothing; an asset pattern bounds by asset whether or not it names a policy.
// TxPredicate evaluation for
// transaction streams uses composite operators (not / all_of / any_of)
// around leaf predicates (address, policy, certificate, consumes,
// produces, …). That path is stricter: evalTxPredicateOutcome returns
// predNoMatch for a nil converted TxPredicate node.
//
// Input-side patterns (consumes, and the inputs has_address and moves_asset
// read) resolve each input whether or not it has been spent: from outputs of
// the same block (WatchTx), then outputs of mempool transactions, then the
// ledger, which rebuilds a spent output from its producing transaction, then
// the IndexerDB, which keeps spent outputs. So WatchTx replay and chained
// transactions see their inputs. A ledger bootstrapped from a Mithril
// snapshot has no producing transaction from before the snapshot, so such an
// output resolves only on a node with an IndexerDB that has reached it. When
// WatchTx rebuilds the Undo messages of a rollback from the rolled-back blocks, the
// outputs of every earlier block in that range also resolve, because the
// rolled-back ledger no longer holds them. An input none of
// them resolves, such as one whose producing block body has expired, cannot
// match: the pattern still matches through another input or output, and is
// unevaluable only when nothing else matches it.
//
// has_address reads its outputs and collateral return, and the outputs its
// regular and collateral inputs resolve to; like cardano-node, it leaves out
// reference inputs, which the transaction reads but does not spend.
// moves_asset and consumes read only what the transaction
// spends, and moves_asset also what it creates: the regular inputs and outputs
// of a valid transaction, the collateral inputs and collateral return of a
// phase-2 invalid one. An asset held only by a reference input is not moved.
//
// # Authentication
//
// This server does not authenticate clients. Authentication, rate
// limiting, and TLS termination are expected to be handled by a
// reverse proxy or API gateway in front of the node. Do not add auth
// middleware here — keep the node itself transport-neutral.
package utxorpc
