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
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ReadReferenceAdmissionFactsV1 replays a sealed, uncompressed native stream.
// The caller must verify its source finalizer and attested V1 configuration.
// Each identity retains the original verdict frame and member ordinal; a
// processed residual or a received body alone never supplies a verdict.
func ReadReferenceAdmissionFactsV1(
	in io.Reader,
	source string,
	generation uint64,
) ([]experiment.AdmissionFact, error) {
	if source == "" || generation == 0 {
		return nil, errors.New("reference admission replay lacks source identity")
	}
	var rows []ReferenceObservation
	err := experiment.CaptureStream(
		in,
		io.Discard,
		experiment.NewJournal(io.Discard),
		source,
		generation,
		func(record experiment.JSONRecord) error {
			if record.Frame.Offset < 0 {
				return errors.New("reference admission frame has a negative offset")
			}
			row, err := DecodeReferenceObservation(
				source,
				generation,
				uint64(record.Frame.Offset)+1,
				record.Raw,
			)
			if err != nil {
				return err
			}
			if row != nil && strings.HasPrefix(row.Namespace, "TxSubmission.TxInbound.") {
				rows = append(rows, *row)
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	analysis, err := ReduceReferenceAdmissionsV1(rows)
	if err != nil {
		return nil, err
	}
	if !analysis.Totals.Complete {
		return nil, errors.New(
			"reference admission replay has incomplete native verdict boundaries",
		)
	}
	var facts []experiment.AdmissionFact
	for _, session := range analysis.Sessions {
		for _, batch := range session.Batches {
			for _, verdict := range []struct {
				row     *ReferenceObservation
				ids     []ReferenceWireTxID
				outcome string
			}{
				{batch.Added, batch.Accepted, "admitted"},
				{batch.Rejected, batch.NotAccepted, "rejected"},
			} {
				for index, id := range verdict.ids {
					facts = append(facts, experiment.AdmissionFact{
						Source: fmt.Sprintf(
							"%s/%d/%s/frame:%d",
							session.Source,
							session.Generation,
							session.Thread,
							verdict.row.Sequence,
						),
						Submission: uint64(index) + 1,
						Hash:       id.Hash,
						Outcome:    verdict.outcome,
					})
				}
			}
		}
	}
	return facts, nil
}
