//go:build linux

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

package benchci

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ReferenceHeaderNotice retains the DownloadedHeader trace after protocol
// decoding and idle/bucket bookkeeping, before consensus roll-forward checks.
// RawCallback bounds callback entry between its serving peer's send call and
// this later trace. LogHost alone is not labeled as raw callback entry.
type ReferenceHeaderNotice struct {
	Observation ReferenceObservation          `json:"observation"`
	Point       ReferencePoint                `json:"point"`
	LogHost     *HostMembership               `json:"log_host"`
	RawCallback *HostMembership               `json:"raw_callback_bounds"`
	NativeSend  *experiment.NativeObservation `json:"native_send"`
	NativeNode  string                        `json:"native_node"`
	Unavailable string                        `json:"unavailable"`
}

type headerNoticeGroup struct {
	client, server string
	indices        []int
}
type nativeHeaderGroup struct {
	node, client, server string
	rows                 []experiment.NativeObservation
	points               []ReferencePoint
}

// ReduceReferenceHeaderNotices matches complete, uniquely identified protocol
// incarnations by their entire full-point FIFO. Reused addresses, retries and
// indistinguishable streams cannot select an arbitrary peer incarnation.
func ReduceReferenceHeaderNotices(
	reference NodeResources,
	nodes []NodeResources,
	model *HostClockModel,
	window *HostWindow,
) ([]ReferenceHeaderNotice, error) {
	var rows []ReferenceHeaderNotice
	local := map[string]*headerNoticeGroup{}
	seen := map[string]bool{}
	remote := map[string]*nativeHeaderGroup{}
	for _, o := range reference.Reference {
		if o.Namespace != "ChainSync.Client.DownloadedHeader" {
			continue
		}
		row := ReferenceHeaderNotice{Observation: o}
		id := fmt.Sprintf("%s/%d/%d", o.Source, o.Generation, o.Sequence)
		if seen[id] {
			return nil, errors.New("duplicate reference header-notice identity")
		}
		seen[id] = true
		if o.Source != reference.Name || o.Generation == 0 || o.Sequence == 0 ||
			o.UTC.IsZero() {
			return nil, errors.New(
				"header notice lacks its attested reference source",
			)
		}
		if err := json.Unmarshal(o.Fields["block"], &row.Point.Hash); err != nil ||
			!referenceHash(row.Point.Hash) {
			return nil, errors.New("header notice lacks a full hash")
		}
		if err := json.Unmarshal(o.Fields["slot"], &row.Point.Slot); err != nil {
			return nil, err
		}
		index := len(rows)
		client, server, err := referenceFetchPeer(o)
		if err != nil || o.Thread == "" {
			row.Unavailable = "header notice lacks both peer endpoints or its thread incarnation"
		} else {
			key := fmt.Sprintf("%s/%d/%s/%s/%s", o.Source, o.Generation, o.Thread, client, server)
			g := local[key]
			if g == nil {
				g = &headerNoticeGroup{client: client, server: server}
				local[key] = g
			}
			g.indices = append(g.indices, index)
		}
		if model != nil && window != nil &&
			reference.Identity.BootID == model.BootID &&
			reference.Identity.TimeNamespace == model.TimeNamespace {
			at, err := model.Occurrence(o.UTC, o.UTC, *window)
			if err == nil {
				row.LogHost = &at
			} else {
				row.Unavailable = err.Error()
			}
		}
		rows = append(rows, row)
	}
	for _, node := range nodes {
		if node.NativeBlocks == nil || node.Implementation != "dingo" ||
			node.Identity.NetworkNamespace == "" ||
			node.Identity.NetworkNamespace != reference.Identity.NetworkNamespace ||
			node.Identity.BootID != reference.Identity.BootID ||
			node.Identity.TimeNamespace != reference.Identity.TimeNamespace {
			continue
		}
		for _, block := range node.NativeBlocks.Blocks {
			for _, stage := range block.Stages {
				o := stage.Observation
				if o.Name != "block.header.send_call" {
					continue
				}
				if o.Source == "" || o.Source != block.Source ||
					o.Sequence == 0 {
					return nil, errors.New(
						"native header send lacks its exporter identity",
					)
				}
				point, err := nativeRangePoint(o.Attributes, "point")
				if err != nil || point.Hash != block.Hash || point.Genesis {
					return nil, errors.New(
						"native header send point differs from its full block identity",
					)
				}
				var connection string
				if err := nativeValue(o.Attributes, "peer.connection_id", &connection); err != nil {
					return nil, err
				}
				ends := strings.Split(connection, "<->")
				if len(ends) != 2 {
					return nil, errors.New(
						"native header send lacks both endpoints",
					)
				}
				server, err := fetchEndpoint(ends[0])
				if err != nil {
					return nil, err
				}
				client, err := fetchEndpoint(ends[1])
				if err != nil {
					return nil, err
				}
				session, err := nativeUnsignedValue(
					o.Attributes,
					"protocol.session",
				)
				if err != nil || session == 0 {
					return nil, errors.New(
						"native header send lacks its protocol incarnation",
					)
				}
				key := fmt.Sprintf(
					"%s/%s/%d/%s/%s",
					node.Name,
					o.Source,
					session,
					client,
					server,
				)
				g := remote[key]
				if g == nil {
					g = &nativeHeaderGroup{
						node:   node.Name,
						client: client,
						server: server,
					}
					remote[key] = g
				}
				g.rows = append(g.rows, o)
			}
		}
	}
	for _, g := range remote {
		slices.SortFunc(g.rows, func(a, b experiment.NativeObservation) int {
			if a.Sequence < b.Sequence {
				return -1
			}
			if a.Sequence > b.Sequence {
				return 1
			}
			return 0
		})
		for i, o := range g.rows {
			if i > 0 && o.Sequence == g.rows[i-1].Sequence {
				return nil, errors.New("duplicate native header-send sequence")
			}
			point, err := nativeRangePoint(o.Attributes, "point")
			if err != nil || point.Genesis {
				return nil, errors.New(
					"native forward header lacks a full non-origin point",
				)
			}
			g.points = append(g.points, point)
		}
	}
	if rows == nil {
		return rows, nil
	}
	candidates := map[string][]string{}
	users := map[string]int{}
	for key, g := range local {
		for peerKey, peer := range remote {
			if g.client != peer.client || g.server != peer.server ||
				len(g.indices) != len(peer.rows) {
				continue
			}
			matched := true
			for i, index := range g.indices {
				if rows[index].Point != peer.points[i] {
					matched = false
					break
				}
				if rows[index].LogHost != nil && model != nil && window != nil {
					sent, err := model.Occurrence(
						peer.rows[i].StartUTC,
						peer.rows[i].StartUTC,
						*window,
					)
					if err == nil {
						if _, err := BoundHostDuration(sent, *rows[index].LogHost); err != nil {
							matched = false
							break
						}
					}
				}
			}
			if matched {
				candidates[key] = append(candidates[key], peerKey)
				users[peerKey]++
			}
		}
	}
	for key, g := range local {
		peers := candidates[key]
		if len(peers) != 1 || users[peers[0]] != 1 {
			for _, index := range g.indices {
				rows[index].Unavailable = "header notices lack a unique complete peer-incarnation FIFO"
			}
			continue
		}
		peer := remote[peers[0]]
		if peer == nil {
			return nil, errors.New(
				"matched header incarnation lacks its native peer group",
			)
		}
		for i, index := range g.indices {
			row := &rows[index]
			send := peer.rows[i]
			row.NativeSend = &send
			row.NativeNode = peer.node
			if row.LogHost == nil || model == nil || window == nil {
				row.Unavailable = "paired reference host clock was not qualified"
				continue
			}
			sent, err := model.Occurrence(send.StartUTC, send.StartUTC, *window)
			if err != nil {
				row.Unavailable = err.Error()
				continue
			}
			if _, err := BoundHostDuration(sent, *row.LogHost); err != nil {
				return nil, err
			}
			raw := HostMembership{
				EarliestNS: sent.EarliestNS,
				LatestNS:   row.LogHost.LatestNS,
			}
			raw.Location = classifyHostInterval(raw, *window)
			row.RawCallback = &raw
			row.Unavailable = ""
		}
	}
	return rows, nil
}
