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

package blockfrost

import (
	"encoding/json"
	"errors"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// submitAPIError is cardano-submit-api's aeson encoding of a tagged sum:
// fields in key order, which Blockfrost returns verbatim as the message of a
// rejected submission.
type submitAPIError struct {
	Contents any    `json:"contents"`
	Tag      string `json:"tag"`
}

type submitAPIValidationError struct {
	Era   string   `json:"era"`
	Error []string `json:"error"`
	Kind  string   `json:"kind"`
}

// submitAPIShelleyEras is how many Shelley-based eras cardano-submit-api
// tries to deserialise a submission in; a body none of them reads reports
// one failure per era.
const submitAPIShelleyEras = 6

// mustMarshalSubmitAPIError encodes one of the fixed messages below, built
// once at package initialisation from strings alone.
func mustMarshalSubmitAPIError(e submitAPIError) string {
	out, err := json.Marshal(e)
	if err != nil {
		panic(err)
	}
	return string(out)
}

// notACBORListMessage returns cardano-submit-api's read error for a body
// whose first item is not a CBOR array, and false for any other body. Every
// era's transaction decoder fails on that first byte with the same cborg
// message, so the text is fixed; a failure deeper in an array carries
// decoder offsets and wording Dingo does not reproduce.
func notACBORListMessage(body []byte) (string, bool) {
	if len(body) == 0 {
		return "", false
	}
	majorType := body[0] >> 5
	additional := body[0] & 0x1f
	// Additional information 28-30 is reserved, so cborg fails on the
	// encoding itself before it reaches the list check.
	if majorType == 4 || (additional >= 28 && additional <= 30) {
		return "", false
	}
	return notACBORListReadError, true
}

var notACBORListReadError = func() string {
	failures := make([]string, submitAPIShelleyEras)
	for i := range failures {
		failures[i] = `DecoderErrorDeserialiseFailure "Shelley Tx" ` +
			`(DeserialiseFailure 0 "expected list len or indef")`
	}
	return mustMarshalSubmitAPIError(submitAPIError{
		Tag: "TxSubmitFail",
		Contents: submitAPIError{
			Tag:      "TxCmdTxReadError",
			Contents: failures,
		},
	})
}()

// allInputsSpentMessage is cardano-node's Conway MEMPOOL rejection, which
// runs before the ledger rules and so is the only failure reported.
var allInputsSpentMessage = mustMarshalSubmitAPIError(submitAPIError{
	Tag: "TxSubmitFail",
	Contents: submitAPIError{
		Tag: "TxCmdTxSubmitValidationError",
		Contents: submitAPIError{
			Tag: "TxValidationErrorInCardanoMode",
			Contents: submitAPIValidationError{
				Era: "ShelleyBasedEraConway",
				Error: []string{
					`ConwayMempoolFailure "All inputs are spent. ` +
						`Transaction has probably already been included"`,
				},
				Kind: "ShelleyTxValidationError",
			},
		},
	},
})

// allSpendInputsMissing reports whether a rejection is the Conway mempool's
// all-inputs-spent case: validated in Conway, with none of the transaction's
// spending inputs in the UTxO set. Collateral and reference inputs do not
// count, as in the reference rule.
func allSpendInputsMissing(tx lcommon.Transaction, err error) bool {
	var era interface{ SubmissionEra() uint }
	if !errors.As(err, &era) || era.SubmissionEra() != conway.EraIdConway {
		return false
	}
	badInputs, ok := errors.AsType[shelley.BadInputsUtxoError](err)
	if !ok {
		return false
	}
	inputs := tx.Inputs()
	if len(inputs) == 0 {
		return false
	}
	missing := make(map[string]struct{}, len(badInputs.Inputs))
	for _, input := range badInputs.Inputs {
		missing[input.String()] = struct{}{}
	}
	for _, input := range inputs {
		if _, ok := missing[input.String()]; !ok {
			return false
		}
	}
	return true
}
