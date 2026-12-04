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

package dingo

import (
	"fmt"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/plugin"
)

func (n *Node) startOgmiosAPI() (bool, error) {
	const capability = plugin.CapabilityAPIOgmios
	selection, port, err := n.apiPluginSelection(capability)
	if err != nil {
		return false, err
	}
	if !n.apiProviderEnabled(capability, selection, port) {
		return false, nil
	}
	if err := plugin.ResolveProvider(
		n.ctx, n.pluginHost, capability, selection.Provider, selection.Config,
		ogmios.ProviderDependencies{
			Host:               n.config.bindAddr,
			Logger:             n.config.logger,
			CORSAllowedOrigins: n.config.corsAllowedOrigins,
			Listen:             n.config.apiListenerFactory,
		},
	); err != nil {
		return false, fmt.Errorf("start ogmios API: %w", err)
	}
	return true, nil
}
