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

package ouroboros

import (
	"testing"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/require"
)

func TestChainsyncConnOptsSizeIngressForPostQuantum(t *testing.T) {
	t.Parallel()
	for name, postQuantum := range map[string]bool{
		"post-quantum": true,
		"classical":    false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o := &Ouroboros{config: OuroborosConfig{PostQuantum: postQuantum}}
			cfg, err := ochainsync.NewConfig(
				o.chainsyncServerConnOpts(t.Context(), nil, false)...,
			)
			require.NoError(t, err)
			require.Equal(t, postQuantum, cfg.PostQuantum)
		})
	}
}
