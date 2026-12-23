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

import (
	"slices"

	"github.com/blinklabs-io/gouroboros/cbor"
)

type txCBORView []byte

func (v *txCBORView) UnmarshalCBOR(data []byte) error {
	*v = slices.Clip(data)
	return nil
}

func decodeTxCBORParts(data []byte) ([4]txCBORView, int, error) {
	count, _, indefinite := cbor.ArrayInfo(data)
	if !indefinite {
		switch count {
		case 2:
			var decoded [2]txCBORView
			_, err := cbor.Decode(data, &decoded)
			var parts [4]txCBORView
			copy(parts[:], decoded[:])
			return parts, count, err
		case 3:
			var decoded [3]txCBORView
			_, err := cbor.Decode(data, &decoded)
			var parts [4]txCBORView
			copy(parts[:], decoded[:])
			return parts, count, err
		case 4:
			var parts [4]txCBORView
			_, err := cbor.Decode(data, &parts)
			return parts, count, err
		}
	}
	var parts []txCBORView
	_, err := cbor.Decode(data, &parts)
	var result [4]txCBORView
	copy(result[:], parts)
	return result, len(parts), err
}

func encodeFourRawCBORParts(a, b, c, d []byte) []byte {
	// The decoder has already checked each part. A fixed array head and
	// the original component bytes preserve their wire representations.
	out := make([]byte, 1, 1+len(a)+len(b)+len(c)+len(d))
	out[0] = 0x84
	out = append(out, a...)
	out = append(out, b...)
	out = append(out, c...)
	return append(out, d...)
}
