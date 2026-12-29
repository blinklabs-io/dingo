// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package ntnprofile selects compatible node-to-node version-data encodings.
package ntnprofile

import (
	"errors"
	"maps"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol"
	protocolhandshake "github.com/blinklabs-io/gouroboros/protocol/handshake"
)

type NodeToNodeProfile struct {
	NetworkMagic uint32
	FullDuplex   bool
	PeerSharing  bool
	LegacyV16    bool
}

func (p NodeToNodeProfile) VersionMap() protocol.ProtocolVersionMap {
	mode := protocol.DiffusionModeInitiatorOnly
	if p.FullDuplex {
		mode = protocol.DiffusionModeInitiatorAndResponder
	}
	versions := protocol.GetProtocolVersionMap(
		protocol.ProtocolModeNodeToNode,
		p.NetworkMagic,
		mode,
		p.PeerSharing,
		false,
	)
	if p.LegacyV16 {
		sharing := uint(protocol.PeerSharingModeNoPeerSharing)
		if p.PeerSharing {
			sharing = protocol.PeerSharingModePeerSharingPublic
		}
		versions[16] = protocol.VersionDataNtN16andUp{
			CborNetworkMagic:                       p.NetworkMagic,
			CborInitiatorAndResponderDiffusionMode: mode,
			CborPeerSharing:                        sharing,
		}
	}
	return versions
}

func (p NodeToNodeProfile) Option() ouroboros.ConnectionOptionFunc {
	return ouroboros.WithProtocolVersionMap(p.VersionMap())
}

// RetryOptions changes only the deployed four/five-field V16 representation.
// Every version and capability stays advertised, and refusals of magic or
// supported versions cannot select this alternate encoding.
func (p NodeToNodeProfile) RetryOptions(
	err error,
) []ouroboros.ConnectionOptionFunc {
	var decode *protocolhandshake.DecodeError
	if !errors.As(err, &decode) || decode.Version != 16 {
		return nil
	}
	versions := p.VersionMap()
	alternate := maps.Clone(versions)
	switch data := versions[16].(type) {
	case protocol.VersionDataNtN13andUp:
		alternate[16] = protocol.VersionDataNtN16andUp{
			CborNetworkMagic:                       data.NetworkMagic(),
			CborInitiatorAndResponderDiffusionMode: data.DiffusionMode(),
			CborPeerSharing:                        data.CborPeerSharing,
			CborQuery:                              data.Query(),
		}
	case protocol.VersionDataNtN16andUp:
		if data.CborPerasSupport {
			return nil
		}
		alternate[16] = protocol.VersionDataNtN13andUp{
			VersionDataNtN11to12: protocol.VersionDataNtN11to12{
				CborNetworkMagic:                       data.NetworkMagic(),
				CborInitiatorAndResponderDiffusionMode: data.DiffusionMode(),
				CborPeerSharing:                        data.CborPeerSharing,
				CborQuery:                              data.Query(),
			},
		}
	default:
		return nil
	}
	return []ouroboros.ConnectionOptionFunc{
		ouroboros.WithProtocolVersionMap(alternate),
	}
}
