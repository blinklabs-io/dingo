//go:build linux && devnet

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

package devnet

import (
	"context"
	"errors"
	"path/filepath"
	"slices"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

func runReferenceChainSyncTracerNodes(
	ctx context.Context,
	tracerPlan referenceChainSyncTracerPlan,
	nodePlan referenceChainSyncNodePlan,
	journal *experiment.Journal,
) (referenceTracerArtifact, referenceNodeLifecycleArtifact, error) {
	var nodes referenceNodeLifecycleArtifact
	if tracerPlan.Profile != nodePlan.Profile ||
		tracerPlan.ArtifactDirectory != nodePlan.ArtifactDirectory ||
		tracerPlan.WorkingDirectory != filepath.Join(
			nodePlan.ArtifactDirectory, "tracer",
		) || !tracerPlan.RequireNodeBindings ||
		!slices.Equal(
			tracerPlan.ExpectedLogDirectories,
			[]string{referenceNodeServerName, referenceNodeExplorerName},
		) {
		return referenceTracerArtifact{}, nodes, errors.New(
			"reference tracer and nodes do not describe the same exact profile roles",
		)
	}
	nodeResults := make(chan referenceNodeLifecycleArtifact, 1)
	tracer, err := runReferenceChainSyncTracer(
		ctx,
		tracerPlan,
		journal,
		func(nodesCtx context.Context, connection referenceChainSyncTracerConnection) ([]referenceTracerNodeBinding, error) {
			artifact, nodeErr := runReferenceChainSyncNodes(
				nodesCtx, nodePlan, connection, journal,
			)
			nodeResults <- artifact
			bindings := []referenceTracerNodeBinding{
				{
					Name: referenceNodeServerName, Identity: artifact.ChainDBServer.Process,
					Generation: nodePlan.ChainDBServer.Generation,
				},
				{
					Name: referenceNodeExplorerName, Identity: artifact.Explorer.Process,
					Generation: nodePlan.Explorer.Generation,
				},
			}
			return bindings, nodeErr
		},
	)
	select {
	case nodes = <-nodeResults:
	default:
	}
	return tracer, nodes, err
}
