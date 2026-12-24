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

package forging

import "fmt"

// forgePanicPhaseTxValidation is the phase label under which a panic from
// re-validating one pooled transaction is logged and counted.
const forgePanicPhaseTxValidation = "tx_validation"

// guardTxValidation runs validate, the re-validation of the transaction
// txHash, and turns a panic into an error, so that the caller drops that one
// transaction and keeps building. Without it the panic unwinds the whole
// selection, and every slot is lost while the transaction stays pooled.
//
// report, when non-nil, is called from the deferred frame, where the stack
// still shows where the panic began.
//
// completed, not recover's result, decides whether validate panicked: recover
// returns nil for panic(nil) under GODEBUG=panicnil=1.
func guardTxValidation(
	txHash string,
	report func(recovered any),
	validate func() error,
) (err error) {
	completed := false
	defer func() {
		if completed {
			return
		}
		recovered := fmt.Sprintf("transaction %s: %v", txHash, recover())
		if report != nil {
			report(recovered)
		}
		err = fmt.Errorf("transaction validation panicked: %s", recovered)
	}()

	err = validate()
	completed = true

	return err
}
