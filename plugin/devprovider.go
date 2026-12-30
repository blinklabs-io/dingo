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

package plugin

import (
	"net/url"
	"path/filepath"
	"strings"
)

// DevProviderScheme prefixes a provider that runs a local executable, as in
// file:///path/to/dingo-plugin-name.
const DevProviderScheme = "file://"

// DevProviderName returns the plugin name of a file:// provider: the
// executable's base name without the dingo-plugin- prefix or an .exe suffix.
// It reports false for a provider that is not a file:// URL.
func DevProviderName(provider string) (string, bool) {
	raw, ok := strings.CutPrefix(provider, DevProviderScheme)
	if !ok {
		return "", false
	}
	path, err := url.PathUnescape(raw)
	if err != nil {
		return "", false
	}
	name := strings.TrimSuffix(
		strings.TrimPrefix(filepath.Base(path), "dingo-plugin-"), ".exe",
	)
	return name, true
}
