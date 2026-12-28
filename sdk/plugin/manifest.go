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
	"encoding/json"
	"runtime/debug"

	"github.com/blinklabs-io/dingo/sdk/plugin/internal/pluginrpc"
)

// Permissions are the privileges a plugin holds beyond its own data
// directory. A plugin declares the most it needs in its manifest; the operator
// can grant less but never more.
type Permissions struct {
	// FilesystemRead and FilesystemWrite are paths outside the data directory.
	FilesystemRead  []string
	FilesystemWrite []string
	// NetworkConnect and NetworkListen are host:port addresses.
	NetworkConnect []string
	NetworkListen  []string
	// Exec lists executables the plugin may run.
	Exec []string
	// MaxMemoryBytes and MaxOpenFiles are resource ceilings; zero is no limit.
	MaxMemoryBytes uint64
	MaxOpenFiles   uint32
}

// Config is what the node hands a plugin once it has validated the plugin's
// configuration against Manifest.ConfigSchema.
type Config struct {
	// Settings is the resolved configuration as a JSON document. Values the
	// operator sourced from files or variables are already substituted.
	Settings json.RawMessage
	// Granted is the manifest's permissions narrowed by the operator.
	Granted Permissions
}

func (p Permissions) proto() *pluginrpc.Permissions {
	return &pluginrpc.Permissions{
		FilesystemRead:  p.FilesystemRead,
		FilesystemWrite: p.FilesystemWrite,
		NetworkConnect:  p.NetworkConnect,
		NetworkListen:   p.NetworkListen,
		Exec:            p.Exec,
		MaxMemoryBytes:  p.MaxMemoryBytes,
		MaxOpenFiles:    p.MaxOpenFiles,
	}
}

func permissionsFromProto(p *pluginrpc.Permissions) Permissions {
	return Permissions{
		FilesystemRead:  p.GetFilesystemRead(),
		FilesystemWrite: p.GetFilesystemWrite(),
		NetworkConnect:  p.GetNetworkConnect(),
		NetworkListen:   p.GetNetworkListen(),
		Exec:            p.GetExec(),
		MaxMemoryBytes:  p.GetMaxMemoryBytes(),
		MaxOpenFiles:    p.GetMaxOpenFiles(),
	}
}

// sdkVersion is the version of this module in the plugin's build, or "devel"
// when it is built from a workspace.
func sdkVersion() string {
	info, ok := debug.ReadBuildInfo()
	if ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/blinklabs-io/dingo/sdk" {
				return dep.Version
			}
		}
	}
	return "devel"
}

func (m Manifest) proto() *pluginrpc.Manifest {
	return &pluginrpc.Manifest{
		Name:                 m.Name,
		Version:              m.Version,
		SdkVersion:           sdkVersion(),
		RequiredHostServices: m.RequiredHostServices,
		Permissions:          m.Permissions.proto(),
		StorageTier:          m.StorageTier,
		StorageFeatures:      m.StorageFeatures,
		ConfigSchema:         m.ConfigSchema,
		Platforms:            m.Platforms,
	}
}
