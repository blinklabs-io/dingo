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

package chainselection

// Chain selection shares its VRF and header-view types with consensus/praos.
// Use consensus/praos directly for the underlying primitives.

import (
	"github.com/blinklabs-io/dingo/consensus/praos"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// VRFOutputSize is re-exported from consensus/praos.
const VRFOutputSize = praos.VRFOutputSize

// PraosTiebreakerFlavor and its constants are type-aliased from
// consensus/praos so that chainselection.PraosTiebreakerFlavor and
// praos.PraosTiebreakerFlavor are the same type.
type PraosTiebreakerFlavor = praos.PraosTiebreakerFlavor

const (
	PraosTiebreakerUnknown      = praos.PraosTiebreakerUnknown
	PraosTiebreakerUnrestricted = praos.PraosTiebreakerUnrestricted
	PraosTiebreakerRestricted   = praos.PraosTiebreakerRestricted
)

// PraosTiebreakerConfig is aliased from consensus/praos.
type PraosTiebreakerConfig = praos.PraosTiebreakerConfig

// PraosTiebreakerView is aliased from consensus/praos.
type PraosTiebreakerView = praos.PraosTiebreakerView

// PraosTiebreakerConfigUnknown delegates to consensus/praos.
func PraosTiebreakerConfigUnknown() PraosTiebreakerConfig {
	return praos.PraosTiebreakerConfigUnknown()
}

// PraosTiebreakerViewFromTip delegates to consensus/praos.
func PraosTiebreakerViewFromTip(
	tip ochainsync.Tip,
	vrfOutput []byte,
	config PraosTiebreakerConfig,
) PraosTiebreakerView {
	return praos.PraosTiebreakerViewFromTip(tip, vrfOutput, config)
}

func cloneBytes(src []byte) []byte {
	if src == nil {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func clonePraosTiebreakerView(
	src PraosTiebreakerView,
) PraosTiebreakerView {
	src.Issuer = cloneBytes(src.Issuer)
	src.TieBreakVRF = cloneBytes(src.TieBreakVRF)
	return src
}
