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

package plugins

import (
	"log/slog"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/plugin/pluginstore"
)

// ResolveInstalled returns selection with its launch settings taken from the
// plugin lock, or from a file:// path when development plugins are enabled.
// It fails when a locked plugin's files no longer match the lock, so a node
// never starts a plugin it has not verified. Selections for providers the
// lock does not name are returned unchanged.
func ResolveInstalled(
	store config.PluginStoreConfig,
	selection plugin.Selection,
	logger *slog.Logger,
) (plugin.Selection, error) {
	resolver := pluginstore.Resolver{
		Store:    pluginstore.Store{Dir: store.DirOrDefault()},
		LockPath: store.LockPath(),
		AllowDev: store.AllowDev,
	}
	resolved, res, err := resolver.Apply(selection)
	if err != nil {
		return selection, err
	}
	if logger != nil {
		switch {
		case res.Dev:
			logger.Warn(
				"running a development plugin with no signature verification",
				"plugin", res.Name,
			)
		case res.Locked:
			logger.Info(
				"starting locked plugin",
				"plugin", res.Name, "digest", res.Digest,
			)
		}
	}
	return resolved, nil
}
