//go:build linux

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

package benchci

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
)

// SelectedChainEvent retains an external NtC protocol observation. Receipt is
// an upper bound on node selection, not its native publication timestamp.
// The source journal retains the original decoded block's CBOR.
type SelectedChainEvent struct {
	JournalSequence uint64                         `json:"journal_sequence"`
	SourceSequence  uint64                         `json:"source_sequence"`
	ElapsedNS       int64                          `json:"elapsed_ns"`
	Session         uint64                         `json:"session"`
	Kind            string                         `json:"kind"`
	UTC             time.Time                      `json:"utc"`
	Header          *experiment.RecordedBodyHeader `json:"header"`
	Point           *ReferencePoint                `json:"point"`
	BodySHA256      string                         `json:"body_sha256"`
	BodyBytes       int                            `json:"body_bytes"`
	InitialBacklog  bool                           `json:"initial_backlog"`
}

// SelectedChainRecording contains the follower's complete observed path and
// rollback history. A follower can coalesce internal selection transitions;
// this history must not be relabeled as every internal chain-selection event.
type SelectedChainRecording struct {
	Events             []SelectedChainEvent `json:"events"`
	FirstAwaitSequence *uint64              `json:"first_await_sequence"`
	FinalCanonical     []ReferencePoint     `json:"final_canonical"`
	Sessions           uint64               `json:"sessions"`
	RollForwards       uint64               `json:"roll_forwards"`
	RollBackwards      uint64               `json:"roll_backwards"`
}

type selectedChainReducer struct {
	result  SelectedChainRecording
	active  bool
	atTip   bool
	session uint64
	path    []ReferencePoint
}

type selectedChainBlockEvidence struct {
	Header experiment.RecordedBodyHeader `json:"header"`
	Type   uint                          `json:"block_type"`
	CBOR   []byte                        `json:"block_cbor"`
}

func decodeSelectedChainBlockEvidence(
	raw json.RawMessage,
) (selectedChainBlockEvidence, error) {
	var data selectedChainBlockEvidence
	if err := requiredResourceFields(
		raw,
		"header",
		"tip",
		"block_type",
		"block_cbor",
	); err != nil {
		return data, err
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return data, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return data, err
	}
	if err := requiredResourceFields(
		fields["header"],
		"slot",
		"block",
		"era",
		"hash",
		"prevHash",
		"bodySize",
	); err != nil {
		return data, err
	}
	block, err := gledger.NewBlockFromCbor(data.Type, data.CBOR)
	if err != nil {
		return data, err
	}
	actual := experiment.RecordedBodyHeader{
		Slot:     block.SlotNumber(),
		Number:   block.BlockNumber(),
		Era:      block.Era().Name,
		Hash:     block.Hash().Bytes(),
		Parent:   block.PrevHash().Bytes(),
		BodySize: block.BlockBodySize(),
	}
	if !reflect.DeepEqual(actual, data.Header) {
		return data, errors.New(
			"selected-chain header differs from its original full block CBOR",
		)
	}
	if len(actual.Hash) != sha256.Size || len(actual.Parent) != sha256.Size {
		return data, errors.New(
			"selected-chain block lacks full identity or ancestry",
		)
	}
	data.Header = actual
	return data, nil
}

func (r *selectedChainReducer) observe(row experiment.Record) error {
	if row.Session == 0 || row.Occurrence.IsZero() {
		return errors.New("selected-chain observation lacks its session or callback time")
	}
	if row.Kind == "chain.connect_attempt" {
		if r.active || row.Session != r.session+1 {
			return errors.New("selected-chain session overlaps or skips an incarnation")
		}
		r.session = row.Session
		r.active = true
		r.atTip = false
		r.result.Sessions++
	} else if !r.active || row.Session != r.session {
		return errors.New("selected-chain event has no active protocol incarnation")
	}
	event := SelectedChainEvent{
		JournalSequence: row.Sequence,
		SourceSequence:  row.SourceSequence,
		ElapsedNS:       row.ElapsedNS,
		Session:         row.Session,
		Kind:            row.Kind,
		UTC:             row.Occurrence,
		InitialBacklog:  !r.atTip,
	}
	rewind := func(point ReferencePoint) error {
		if point.Genesis {
			r.path = nil
			return nil
		}
		for i, p := range r.path {
			if p == point {
				r.path = r.path[:i+1]
				return nil
			}
		}
		return errors.New(
			"selected-chain intersection or rollback lacks its full observed ancestor",
		)
	}
	switch row.Kind {
	case "chain.connect_attempt", "chain.connected":
	case "chain.disconnect":
		r.active = false
	case "chain.await_reply":
		r.atTip = true
		if r.result.FirstAwaitSequence == nil {
			seq := row.Sequence
			r.result.FirstAwaitSequence = &seq
		}
	case "chain.intersect", "chain.roll_backward":
		if err := requiredResourceFields(row.Data, "point", "tip"); err != nil {
			return err
		}
		var data struct {
			Point struct {
				Slot uint64 `json:"slot"`
				Hash []byte `json:"hash"`
			} `json:"point"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return err
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(row.Data, &fields); err != nil {
			return err
		}
		var pointFields map[string]json.RawMessage
		if err := json.Unmarshal(fields["point"], &pointFields); err != nil {
			return err
		}
		if err := requiredResourceFields(fields["point"], "slot"); err != nil {
			return err
		}
		if _, ok := pointFields["hash"]; !ok {
			return errors.New("selected-chain point omits its explicit hash or origin")
		}
		point := ReferencePoint{Slot: data.Point.Slot, Hash: hex.EncodeToString(data.Point.Hash)}
		if len(data.Point.Hash) == 0 && point.Slot == 0 {
			point.Genesis = true
		} else if len(data.Point.Hash) != 32 {
			return errors.New("selected-chain rollback lacks a full point")
		}
		if err := rewind(point); err != nil {
			return err
		}
		event.Point = &point
		if row.Kind == "chain.roll_backward" {
			r.result.RollBackwards++
		}
	case "chain.roll_forward":
		data, err := decodeSelectedChainBlockEvidence(row.Data)
		if err != nil {
			return err
		}
		actual := data.Header
		if len(r.path) == 0 {
			if !bytes.Equal(actual.Parent, make([]byte, 32)) {
				return errors.New("selected-chain first block does not extend the observed origin")
			}
		} else {
			previous := r.path[len(r.path)-1]
			if hex.EncodeToString(actual.Parent) != previous.Hash || actual.Slot < previous.Slot {
				return errors.New("selected-chain forward does not extend its observed full-hash path")
			}
		}
		point := ReferencePoint{Hash: hex.EncodeToString(actual.Hash), Slot: actual.Slot}
		r.path = append(r.path, point)
		digest := sha256.Sum256(data.CBOR)
		event.Header = &actual
		event.Point = &point
		event.BodySHA256 = hex.EncodeToString(digest[:])
		event.BodyBytes = len(data.CBOR)
		r.result.RollForwards++
	default:
		return errors.New("unknown selected-chain protocol observation")
	}
	r.result.Events = append(r.result.Events, event)
	return nil
}

func (r *selectedChainReducer) finish() (*SelectedChainRecording, error) {
	if r.active || r.session == 0 || r.result.FirstAwaitSequence == nil {
		return nil, errors.New(
			"selected-chain observation lacks a caught-up initial session or final disconnect",
		)
	}
	r.result.FinalCanonical = append([]ReferencePoint(nil), r.path...)
	return &r.result, nil
}
