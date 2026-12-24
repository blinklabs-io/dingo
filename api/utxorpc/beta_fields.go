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

package utxorpc

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"connectrpc.com/connect"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	"google.golang.org/protobuf/proto"
)

// storedBytesCharge is what a response retaining n stored CBOR bytes is
// charged against MaxResponseBytes. A v1beta response carries those bytes
// twice: decoded, and verbatim as original_cbor (a block's original_cbor
// fields are slices of the block, so twice the block bounds them).
func (v wireVersion) storedBytesCharge(n int) int {
	if v == wireV1Beta {
		return 2 * n
	}
	return n
}

// storedBytesLimit is the stored-CBOR bound a storage read must apply for a
// response limit, the inverse of storedBytesCharge. An unlimited bound (zero
// or less, or math.MaxInt64) stays unlimited.
func (v wireVersion) storedBytesLimit(limit int64) int64 {
	if v != wireV1Beta || limit <= 0 || limit == math.MaxInt64 {
		return limit
	}
	return max(limit/2, 1)
}

// cardanoTx converts tx to the v1alpha Tx. For a v1beta service it also
// attaches the fields only v1beta defines, read from the ledger transaction.
func (v wireVersion) cardanoTx(tx lcommon.Transaction) (*cardano.Tx, error) {
	ret, err := tx.Utxorpc()
	if err != nil {
		return nil, err
	}
	canonicalizeTxAssets(ret)
	if v == wireV1Beta {
		if err := attachBetaTxFields(ret, tx); err != nil {
			return nil, fmt.Errorf("v1beta transaction fields: %w", err)
		}
	}
	return ret, nil
}

// cardanoBlock is cardanoTx for a block.
func (v wireVersion) cardanoBlock(
	block lcommon.Block,
) (*cardano.Block, error) {
	ret, err := block.Utxorpc()
	if err != nil {
		return nil, err
	}
	canonicalizeBlockAssets(ret)
	// gouroboros converts no Byron block or transaction: the message comes
	// back empty although the ledger block holds transactions, so v1alpha
	// answers with an empty block and v1beta has nothing to attach to.
	if v == wireV1Beta && len(ret.GetBody().GetTx()) > 0 {
		txs := block.Transactions()
		if len(txs) != len(ret.GetBody().GetTx()) {
			return nil, errors.New(
				"v1beta block fields: transaction count mismatch",
			)
		}
		for i, tx := range txs {
			if err := attachBetaTxFields(ret.GetBody().GetTx()[i], tx); err != nil {
				return nil, fmt.Errorf("v1beta transaction fields: %w", err)
			}
		}
	}
	return ret, nil
}

// cardanoOutput is cardanoTx for a transaction output.
func (v wireVersion) cardanoOutput(
	out lcommon.TransactionOutput,
) (*cardano.TxOutput, error) {
	ret, err := out.Utxorpc()
	if err != nil {
		return nil, err
	}
	canonicalizeOutputAssets(ret)
	if v == wireV1Beta {
		if err := attachBetaOutputFields(ret, out); err != nil {
			return nil, fmt.Errorf("v1beta output fields: %w", err)
		}
	}
	return ret, nil
}

// addUnknown appends the wire encoding of beta to the unknown fields of dst.
// beta must only set fields that dst's message type lacks. The v1alpha message
// then carries them to betaCodec, which decodes them into the v1beta message.
// They count towards proto.Size, so response byte budgets include them.
func addUnknown(dst proto.Message, beta proto.Message) error {
	raw, err := proto.Marshal(beta)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return nil
	}
	ref := dst.ProtoReflect()
	ref.SetUnknown(append(ref.GetUnknown(), raw...))
	return nil
}

// attachBetaOutputFields sets TxOutput.original_cbor to the output's bytes as
// decoded, never a re-encoding.
func attachBetaOutputFields(
	dst *cardano.TxOutput,
	src lcommon.TransactionOutput,
) error {
	if dst == nil || src == nil {
		return nil
	}
	return addUnknown(dst, &betacardano.TxOutput{OriginalCbor: src.Cbor()})
}

func attachBetaTxFields(dst *cardano.Tx, src lcommon.Transaction) error {
	if dst == nil {
		return errors.New("transaction converted to nil")
	}
	if proto.Size(dst) == 0 {
		// An era gouroboros does not convert (Byron): the v1alpha response
		// is an empty transaction, and v1beta sends the same.
		return nil
	}
	outputs := src.Outputs()
	if len(outputs) != len(dst.GetOutputs()) {
		return errors.New("output count mismatch")
	}
	for i, out := range outputs {
		if err := attachBetaOutputFields(dst.GetOutputs()[i], out); err != nil {
			return err
		}
	}
	if ret := src.CollateralReturn(); ret != nil &&
		dst.GetCollateral().GetCollateralReturn() != nil {
		if err := attachBetaOutputFields(
			dst.GetCollateral().GetCollateralReturn(),
			ret,
		); err != nil {
			return err
		}
	}
	votes, err := betaVotes(src.VotingProcedures())
	if err != nil {
		return err
	}
	if err := addUnknown(dst, &betacardano.Tx{Votes: votes}); err != nil {
		return err
	}
	witnesses := src.Witnesses()
	if witnesses == nil {
		return nil
	}
	redeemers, err := betaRedeemers(witnesses.Redeemers())
	if err != nil {
		return err
	}
	var bootstrap []*betacardano.BootstrapWitness
	for _, w := range witnesses.Bootstrap() {
		bootstrap = append(bootstrap, &betacardano.BootstrapWitness{
			Vkey:       w.PublicKey,
			Signature:  w.Signature,
			ChainCode:  w.ChainCode,
			Attributes: w.Attributes,
		})
	}
	if len(redeemers) == 0 && len(bootstrap) == 0 {
		return nil
	}
	if dst.GetWitnesses() == nil {
		dst.Witnesses = &cardano.WitnessSet{}
	}
	return addUnknown(dst.GetWitnesses(), &betacardano.WitnessSet{
		Redeemers:          redeemers,
		BootstrapWitnesses: bootstrap,
	})
}

// betaRedeemerPurpose maps a redeemer tag to its v1beta purpose. The schema
// has no purpose for guarding redeemers (Dijkstra), and UNSPECIFIED would make
// a valid guarding redeemer indistinguishable from an unset tag, so a tag
// without a purpose is an Unimplemented error rather than an ambiguous value.
func betaRedeemerPurpose(
	tag lcommon.RedeemerTag,
) (betacardano.RedeemerPurpose, error) {
	switch tag {
	case lcommon.RedeemerTagSpend:
		return betacardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND, nil
	case lcommon.RedeemerTagMint:
		return betacardano.RedeemerPurpose_REDEEMER_PURPOSE_MINT, nil
	case lcommon.RedeemerTagCert:
		return betacardano.RedeemerPurpose_REDEEMER_PURPOSE_CERT, nil
	case lcommon.RedeemerTagReward:
		return betacardano.RedeemerPurpose_REDEEMER_PURPOSE_REWARD, nil
	case lcommon.RedeemerTagVoting:
		return betacardano.RedeemerPurpose_REDEEMER_PURPOSE_VOTE, nil
	case lcommon.RedeemerTagProposing:
		return betacardano.RedeemerPurpose_REDEEMER_PURPOSE_PROPOSE, nil
	case lcommon.RedeemerTagGuarding:
	}
	return betacardano.RedeemerPurpose_REDEEMER_PURPOSE_UNSPECIFIED,
		connect.NewError(
			connect.CodeUnimplemented,
			fmt.Errorf(
				"redeemer tag %d has no UTxO RPC v1beta purpose",
				tag,
			),
		)
}

// betaRedeemers lists every witness-set redeemer, ordered by purpose then
// index, with the redeemer data as on-chain in original_cbor.
func betaRedeemers(
	redeemers lcommon.TransactionWitnessRedeemers,
) ([]*betacardano.Redeemer, error) {
	if redeemers == nil {
		return nil, nil
	}
	var ret []*betacardano.Redeemer
	for key, value := range redeemers.Iter() {
		if value.ExUnits.Memory < 0 || value.ExUnits.Steps < 0 {
			return nil, errors.New("redeemer execution units are negative")
		}
		payload, err := lcommon.PlutusDataToUtxorpc(value.Data.Data)
		if err != nil {
			return nil, fmt.Errorf("redeemer payload: %w", err)
		}
		purpose, err := betaRedeemerPurpose(key.Tag)
		if err != nil {
			return nil, err
		}
		betaPayload := &betacardano.PlutusData{}
		if err := convertAlphaToBeta(
			payload.ProtoReflect(),
			betaPayload.ProtoReflect(),
		); err != nil {
			return nil, fmt.Errorf("redeemer payload: %w", err)
		}
		ret = append(ret, &betacardano.Redeemer{
			Purpose: purpose,
			Payload: betaPayload,
			Index:   key.Index,
			ExUnits: &betacardano.ExUnits{
				Memory: uint64(value.ExUnits.Memory),
				Steps:  uint64(value.ExUnits.Steps),
			},
			OriginalCbor: value.Data.Cbor(),
		})
	}
	slices.SortStableFunc(ret, func(a, b *betacardano.Redeemer) int {
		return cmp.Or(
			cmp.Compare(a.GetPurpose(), b.GetPurpose()),
			cmp.Compare(a.GetIndex(), b.GetIndex()),
		)
	})
	return ret, nil
}

func betaVote(vote uint8) (betacardano.Vote, error) {
	switch vote {
	case lcommon.GovVoteNo:
		return betacardano.Vote_VOTE_NO, nil
	case lcommon.GovVoteYes:
		return betacardano.Vote_VOTE_YES, nil
	case lcommon.GovVoteAbstain:
		return betacardano.Vote_VOTE_ABSTAIN, nil
	}
	return betacardano.Vote_VOTE_UNSPECIFIED, fmt.Errorf(
		"unknown vote %d",
		vote,
	)
}

// betaVotes lists the votes of a transaction, ordered by voter then by
// governance action so the response does not depend on map iteration order.
func betaVotes(
	procedures lcommon.VotingProcedures,
) ([]*betacardano.VoterVotes, error) {
	voters := make([]*lcommon.Voter, 0, len(procedures))
	for voter := range procedures {
		voters = append(voters, voter)
	}
	slices.SortFunc(voters, func(a, b *lcommon.Voter) int {
		return cmp.Or(
			cmp.Compare(a.Type, b.Type),
			bytes.Compare(a.Hash[:], b.Hash[:]),
		)
	})
	ret := make([]*betacardano.VoterVotes, 0, len(voters))
	for _, voter := range voters {
		entry := &betacardano.VoterVotes{}
		hash := bytes.Clone(voter.Hash[:])
		switch voter.Type {
		case lcommon.VoterTypeConstitutionalCommitteeHotKeyHash:
			entry.Voter = &betacardano.VoterVotes_ConstitutionalCommittee{
				ConstitutionalCommittee: betaKeyCredential(hash),
			}
		case lcommon.VoterTypeConstitutionalCommitteeHotScriptHash:
			entry.Voter = &betacardano.VoterVotes_ConstitutionalCommittee{
				ConstitutionalCommittee: betaScriptCredential(hash),
			}
		case lcommon.VoterTypeDRepKeyHash:
			entry.Voter = &betacardano.VoterVotes_Drep{
				Drep: betaKeyCredential(hash),
			}
		case lcommon.VoterTypeDRepScriptHash:
			entry.Voter = &betacardano.VoterVotes_Drep{
				Drep: betaScriptCredential(hash),
			}
		case lcommon.VoterTypeStakingPoolKeyHash:
			entry.Voter = &betacardano.VoterVotes_Spo{Spo: hash}
		default:
			return nil, fmt.Errorf("unknown voter type %d", voter.Type)
		}
		actions := procedures[voter]
		ids := make([]*lcommon.GovActionId, 0, len(actions))
		for id := range actions {
			ids = append(ids, id)
		}
		slices.SortFunc(ids, func(a, b *lcommon.GovActionId) int {
			return cmp.Or(
				bytes.Compare(a.TransactionId[:], b.TransactionId[:]),
				cmp.Compare(a.GovActionIdx, b.GovActionIdx),
			)
		})
		for _, id := range ids {
			procedure := actions[id]
			vote, err := betaVote(procedure.Vote)
			if err != nil {
				return nil, err
			}
			item := &betacardano.VotingProcedure{
				GovActionId: &betacardano.GovernanceActionId{
					TransactionId:         bytes.Clone(id.TransactionId[:]),
					GovernanceActionIndex: id.GovActionIdx,
				},
				Vote: vote,
			}
			if procedure.Anchor != nil {
				item.Anchor = &betacardano.Anchor{
					Url:         procedure.Anchor.Url,
					ContentHash: bytes.Clone(procedure.Anchor.DataHash[:]),
				}
			}
			entry.Votes = append(entry.Votes, item)
		}
		ret = append(ret, entry)
	}
	return ret, nil
}

func betaKeyCredential(hash []byte) *betacardano.StakeCredential {
	return &betacardano.StakeCredential{
		StakeCredential: &betacardano.StakeCredential_AddrKeyHash{
			AddrKeyHash: hash,
		},
	}
}

func betaScriptCredential(hash []byte) *betacardano.StakeCredential {
	return &betacardano.StakeCredential{
		StakeCredential: &betacardano.StakeCredential_ScriptHash{
			ScriptHash: hash,
		},
	}
}
