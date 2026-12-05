//go:build linux && devnet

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

package devnet

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/dingo/internal/benchci"
	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"google.golang.org/protobuf/encoding/protojson"
)

type trialTransactions struct {
	state experiment.TransactionAccounting
	plan  NetworkExperiment
}

func (t *trialTransactions) referenceAdmissions(
	artifacts map[string]experiment.RawArtifact,
) error {
	for _, node := range t.plan.Nodes {
		if node.ReferenceTxConfiguration == nil {
			continue
		}
		if node.Mode != "managed" {
			return errors.New(
				"reference admission accounting requires a sealed managed source",
			)
		}
		if err := node.ReferenceTxConfiguration.Validate(node.Process); err != nil {
			return err
		}
		name := fmt.Sprintf(
			"%s.%d.stdout.raw.gz",
			node.Process.Name,
			node.Process.Generation,
		)
		artifact, ok := artifacts[node.Process.Name]
		if !ok || artifact.Artifact != name || artifact.Compression != "gzip" ||
			!artifact.Complete ||
			artifact.Error != "" ||
			artifact.Bytes < 0 ||
			artifact.StoredBytes <= 0 {
			return errors.New(
				"reference admission source lacks its finalized stdout manifest",
			)
		}
		file, err := os.Open(filepath.Join(t.plan.ArtifactDirectory, name))
		if err != nil {
			return err
		}
		info, err := file.Stat()
		if err != nil {
			return errors.Join(err, file.Close())
		}
		if !info.Mode().IsRegular() || info.Size() != artifact.StoredBytes {
			return errors.Join(
				errors.New(
					"reference admission stored source length or type differs",
				),
				file.Close(),
			)
		}
		stored := admissionArtifactHash{Hash: sha256.New()}
		original := admissionArtifactHash{Hash: sha256.New()}
		stream, err := gzip.NewReader(io.TeeReader(file, &stored))
		if err != nil {
			return errors.Join(err, file.Close())
		}
		facts, readErr := benchci.ReadReferenceAdmissionFactsV1(
			io.TeeReader(stream, &original),
			node.Process.Name+".stdout",
			node.Process.Generation,
		)
		if err = errors.Join(readErr, stream.Close(), file.Close()); err != nil {
			return err
		}
		if stored.bytes != artifact.StoredBytes ||
			original.bytes != artifact.Bytes ||
			hex.EncodeToString(stored.Sum(nil)) != artifact.StoredSHA256 ||
			hex.EncodeToString(original.Sum(nil)) != artifact.SHA256 {
			return errors.New(
				"reference admission stdout differs from finalized source manifest",
			)
		}
		for _, fact := range facts {
			if err = t.state.Admission(node.Process.Name, fact); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *trialTransactions) header(e ChainObservation) error {
	if e.Header != nil {
		h := e.Header
		return t.state.Header(
			e.Node,
			experiment.HeaderFact{
				Hash:   hex.EncodeToString(h.Hash),
				Parent: hex.EncodeToString(h.PrevHash),
				Slot:   h.Slot,
				Number: h.BlockNumber,
			},
		)
	}
	if e.Point != nil {
		return t.state.Rewind(
			e.Node,
			hex.EncodeToString(e.Point.Hash),
			e.Point.Slot,
		)
	}
	return nil
}

func (t *trialTransactions) body(b FetchedBody) error {
	return t.state.Body(
		b.Node,
		hex.EncodeToString(b.Header.Hash),
		b.Transactions,
	)
}

func (t *trialTransactions) native(node string, raw []byte) error {
	facts, err := experiment.NativeAdmissions(raw)
	if err != nil {
		return err
	}
	for _, v := range facts {
		if err = t.state.Admission(node, v); err != nil {
			return err
		}
	}
	return nil
}

func (t *trialTransactions) peer(
	r experiment.PeerRecord,
	_ json.RawMessage,
) error {
	if r.Kind != "tx_ids_requested" && r.Kind != "txs_requested" {
		return nil
	}
	var role *experiment.PeerRole
	for _, candidate := range t.plan.Peer.Roles {
		if candidate.ID == r.Role {
			role = &candidate
			break
		}
	}
	if role == nil || r.Sequence == 0 {
		return errors.New(
			"transaction event lacks a declared peer role/sequence",
		)
	}
	if r.Count != uint64(len(r.TransactionRefs)) {
		return errors.New("transaction event lost its full wire membership")
	}
	for i, ref := range r.TransactionRefs {
		if r.Kind == "tx_ids_requested" {
			era := ref.Era
			source := fmt.Sprintf(
				"%s/%d/%s",
				t.plan.Peer.Process.Name,
				t.plan.Peer.Process.Generation,
				r.Role,
			)
			if err := t.state.Offer(role.Target, experiment.OfferIdentity{Source: source, RecordID: fmt.Sprintf("publication:%d", r.Sequence), Index: uint64(i), Hash: ref.Hash, Era: &era, At: r.At}); err != nil {
				return err
			}
		} else {
			if err := t.state.Pull(role.Target, ref.Hash); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *trialTransactions) generator(e experiment.GeneratorEvent) error {
	p := t.plan.Generator
	targets := make([]string, len(p.Destinations))
	for i, destination := range p.Destinations {
		targets[i] = destination.Target
	}
	for i, hash := range e.IDs {
		switch e.Kind {
		case "SubmissionClientReplyTxIds":
			offer := experiment.OfferIdentity{Source: fmt.Sprintf("%s/%d/%s", p.Process.Name, p.Process.Generation, e.Thread), RecordID: fmt.Sprintf("frame:%d", e.Frame.Offset), Index: uint64(i), Hash: hash, At: e.At}
			if len(targets) > 1 {
				if err := t.state.CandidateOffer(targets, offer); err != nil {
					return err
				}
				continue
			}
			if err := t.state.Offer(p.Target, offer); err != nil {
				return err
			}
		case "TraceBenchTxSubServReq":
			if len(targets) > 1 {
				continue
			}
			if err := t.state.Pull(p.Target, hash); err != nil {
				return err
			}
		}
	}
	return nil
}

func appliedLedgerTip(conn *ouroboros.Connection) (ChainPoint, uint64, error) {
	if conn.LocalStateQuery() == nil || conn.LocalStateQuery().Client == nil {
		return ChainPoint{}, 0, errors.New("local state query is unavailable")
	}
	client := conn.LocalStateQuery().Client
	if err := client.AcquireVolatileTip(); err != nil {
		return ChainPoint{}, 0, err
	}
	point, pointErr := client.GetChainPoint()
	number, numberErr := client.GetChainBlockNo()
	err := errors.Join(pointErr, numberErr, client.Release())
	if err != nil {
		return ChainPoint{}, 0, err
	}
	if point != nil && point.Slot == 0 && len(point.Hash) == 0 && number == 0 {
		return ChainPoint{}, 0, nil
	}
	if point == nil || len(point.Hash) != 32 || number < 0 {
		return ChainPoint{}, 0, errors.New("invalid applied ledger tip")
	}
	return ChainPoint{Slot: point.Slot, Hash: point.Hash}, uint64(number), nil
}

type recordedStake struct {
	Fraction string `json:"fraction"`
	VRFHash  string `json:"vrf_hash"`
}

type recordedLedgerSnapshot struct {
	ProtocolParameters json.RawMessage          `json:"protocol_parameters"`
	StakeDistribution  map[string]recordedStake `json:"stake_distribution"`
	UTxOEntries        map[string]string        `json:"utxo_entries"`
}

func recordLedgerSnapshot(s *nodeparity.Snapshot) (json.RawMessage, error) {
	if s == nil || s.ProtocolParams == nil {
		return nil, errors.New("missing ledger snapshot or protocol parameters")
	}
	parameters, err := protojson.Marshal(s.ProtocolParams)
	if err != nil {
		return nil, err
	}
	out := recordedLedgerSnapshot{
		ProtocolParameters: parameters,
		StakeDistribution: make(
			map[string]recordedStake,
			len(s.StakeDistribution),
		),
		UTxOEntries: s.UTxOEntries,
	}
	for id, stake := range s.StakeDistribution {
		if stake.StakeFraction == nil {
			return nil, errors.New(
				"ledger snapshot has no exact stake fraction",
			)
		}
		out.StakeDistribution[id.String()] = recordedStake{
			Fraction: stake.StakeFraction.RatString(),
			VRFHash:  stake.VrfHash.String(),
		}
	}
	return json.Marshal(out)
}

// OutcomePopulationActualGeneratorOffers selects the exact verified generator
// announcement cohort instead of a statically declared transaction count.
const OutcomePopulationActualGeneratorOffers = "actual-generator-offers"

// OutcomeExpectation partitions the distinct workload cohort at each node.
// ConfirmedValid counts successful effects, excluding collateral-only inclusion.
type OutcomeExpectation struct {
	Population     string `json:"population,omitempty"`
	Confirmed      uint64 `json:"confirmed"`
	ConfirmedValid uint64 `json:"confirmed_valid"`
	Rejected       uint64 `json:"rejected"`
	Outstanding    uint64 `json:"outstanding"`
}

func verifyExpectedOutcomes(
	rows []experiment.TransactionOutcome,
	want OutcomeExpectation,
) error {
	var got OutcomeExpectation
	for _, row := range rows {
		switch row.State {
		case "confirmed":
			got.Confirmed++
			for _, inclusion := range row.Inclusions {
				if inclusion.Stable && inclusion.Applied &&
					inclusion.DeclaredValid {
					got.ConfirmedValid++
					break
				}
			}
		case "rejected":
			got.Rejected++
		case "outstanding":
			got.Outstanding++
		default:
			return errors.New("unknown workload outcome")
		}
	}
	if got != want {
		return fmt.Errorf(
			"actual partition %+v differs from declared %+v",
			got,
			want,
		)
	}
	return nil
}

// classifyActualGeneratorOutcomes joins the generator's exact announced
// identities to one node's stable outcome rows. Terminal submission failures
// invalidate the cohort; the runner separately decides which stable ledger
// partition states are allowed.
func classifyActualGeneratorOutcomes(
	rows []experiment.TransactionOutcome,
	offerIDs []string,
	unattributed []experiment.AdmissionFact,
) (OutcomeExpectation, error) {
	result := OutcomeExpectation{
		Population: OutcomePopulationActualGeneratorOffers,
	}
	if len(offerIDs) == 0 {
		return result, errors.New(
			"actual generator outcome cohort has no announced identities",
		)
	}
	expected := make(map[string]bool, len(offerIDs))
	for i, id := range offerIDs {
		if raw, err := hex.DecodeString(id); err != nil || len(raw) != 32 ||
			hex.EncodeToString(raw) != id {
			return result, errors.New(
				"actual generator outcome cohort has a noncanonical identity",
			)
		}
		if i > 0 && offerIDs[i-1] >= id {
			return result, errors.New(
				"actual generator outcome cohort is not sorted and unique",
			)
		}
		expected[id] = true
	}
	if len(unattributed) != 0 {
		return result, errors.New(
			"actual generator outcomes contain unattributed admissions",
		)
	}
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		if raw, err := hex.DecodeString(row.Hash); err != nil || len(raw) != 32 ||
			hex.EncodeToString(raw) != row.Hash {
			return result, errors.New(
				"actual generator outcome row has a noncanonical identity",
			)
		}
		if seen[row.Hash] {
			return result, errors.New(
				"actual generator outcomes contain a duplicate identity",
			)
		}
		seen[row.Hash] = true
		if !expected[row.Hash] {
			return result, errors.New(
				"actual generator outcomes contain an undeclared identity",
			)
		}
		for _, admission := range row.Admissions {
			switch admission.Outcome {
			case "admitted", "duplicate", "already_applied":
			case "invalid", "capacity", "rejected", "transient",
				"infrastructure", "cancelled":
				return result, fmt.Errorf(
					"actual generator outcome %s has terminal admission failure %s",
					row.Hash,
					admission.Outcome,
				)
			default:
				return result, fmt.Errorf(
					"actual generator outcome %s has unknown admission outcome %q",
					row.Hash,
					admission.Outcome,
				)
			}
		}
		switch row.State {
		case "confirmed":
			valid := false
			for _, inclusion := range row.Inclusions {
				if inclusion.Stable && inclusion.Applied &&
					inclusion.DeclaredValid {
					valid = true
					break
				}
			}
			if !valid {
				return result, errors.New(
					"actual generator confirmed outcome lacks a stable applied valid inclusion",
				)
			}
			result.Confirmed++
			result.ConfirmedValid++
		case "rejected":
			result.Rejected++
		case "outstanding":
			result.Outstanding++
		default:
			return result, errors.New("unknown actual generator outcome")
		}
	}
	if len(seen) != len(expected) {
		return result, errors.New(
			"actual generator outcomes do not cover every announced identity",
		)
	}
	return result, nil
}

type admissionArtifactHash struct {
	hash.Hash
	bytes int64
}

func (h *admissionArtifactHash) Write(data []byte) (int, error) {
	n, err := h.Hash.Write(data)
	h.bytes += int64(n)
	return n, err
}
