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

package epochengine

import (
	"fmt"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
)

// FoldBlockEtaV folds one block's VRF output into the evolving nonce. Byron
// blocks carry no Praos VRF contribution and return folded=false.
func FoldBlockEtaV(
	cfg *cardano.CardanoNodeConfig,
	eraByID func(uint) (*eras.EraDesc, bool),
	evolvingNonce []byte,
	block models.Block,
) (newNonce []byte, folded bool, err error) {
	if block.Type == byron.BlockTypeByronEbb ||
		block.Type == byron.BlockTypeByronMain {
		return evolvingNonce, false, nil
	}
	parsedBlock, err := block.Decode()
	if err != nil {
		return nil, false, fmt.Errorf(
			"decode block at slot %d: %w", block.Slot, err,
		)
	}
	eraID := uint(parsedBlock.Era().Id)
	era, ok := eraByID(eraID)
	if !ok || era == nil {
		return nil, false, fmt.Errorf(
			"fold etaV at slot %d block %x: unknown era ID %d",
			block.Slot, block.Hash, eraID,
		)
	}
	if era.CalculateEtaVFunc == nil {
		return nil, false, fmt.Errorf(
			"fold etaV at slot %d block %x: era ID %d (%s) has no etaV calculator",
			block.Slot, block.Hash, eraID, era.Name,
		)
	}
	newNonce, err = era.CalculateEtaVFunc(cfg, evolvingNonce, parsedBlock)
	if err != nil {
		return nil, false, fmt.Errorf(
			"calculate etaV at slot %d: %w", block.Slot, err,
		)
	}
	return newNonce, true, nil
}
