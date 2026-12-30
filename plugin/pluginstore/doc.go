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

// Package pluginstore distributes external plugins as signed OCI artifacts.
//
// A release of a plugin is an OCI image index whose entries are one artifact
// manifest per platform, each with a single tar.gz layer holding the plugin
// executable and its manifest.json. The index carries a Sigstore bundle as an
// OCI referrer. Install resolves a reference to the index digest, accepts it
// only when a bundle for that digest was signed by a trusted identity, and
// unpacks the platform's layer to <dir>/<name>/<digest>/.
//
// plugins.lock is the trust anchor at run time. It pins each plugin name to
// the index digest, the SHA-256 of the installed executable and manifest, and
// the permissions the operator granted. Resolve refuses to produce a launch
// command unless the files on disk still match the lock.
package pluginstore
