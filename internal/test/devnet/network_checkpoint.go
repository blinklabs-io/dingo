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
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	ouroboros "github.com/blinklabs-io/gouroboros"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

func awaitAppliedMinimum(
	ctx context.Context,
	conn *ouroboros.Connection,
	minimum uint64,
) (ChainPoint, uint64, error) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		point, number, err := appliedLedgerTip(conn)
		if err != nil {
			return ChainPoint{}, 0, err
		}
		if number >= minimum {
			return point, number, nil
		}
		select {
		case <-ctx.Done():
			return ChainPoint{}, 0, context.Cause(ctx)
		case <-ticker.C:
		}
	}
}

// Corpus post-state checks include the declared final workload point, even if
// outcome finality uses an earlier point with the required descendant depth.
func verifyCorpusCheckpoints(
	ctx context.Context,
	p NetworkExperiment,
	j *experiment.Journal,
) error {
	var reference ExperimentNode
	for _, n := range p.Nodes {
		if n.Endpoint.IsReference {
			reference = n
			break
		}
	}
	query := func(n ExperimentNode, point pcommon.Point) (*nodeparity.Snapshot, error) {
		conn, err := nodeparity.Dial(ctx, n.NtC, p.NetworkMagic)
		if err != nil {
			return nil, err
		}
		snapshot, queryErr := nodeparity.QuerySnapshot(conn, &point)
		err = errors.Join(queryErr, conn.Close(context.WithoutCancel(ctx)))
		if err != nil {
			return nil, err
		}
		raw, err := recordLedgerSnapshot(snapshot)
		if err != nil {
			return nil, err
		}
		if err = j.Append(n.Process.Name, n.Process.Generation, "ledger.corpus_checkpoint", time.Now(), map[string]any{"point": point, "snapshot": raw}); err != nil {
			return nil, err
		}
		return snapshot, nil
	}
	for _, n := range p.Nodes {
		if !n.Eligible || n.RequiredPoint == nil {
			continue
		}
		hash, err := hex.DecodeString(n.RequiredPoint.Hash)
		if err != nil {
			return err
		}
		point := pcommon.NewPoint(n.RequiredPoint.Slot, hash)
		oracle, err := query(reference, point)
		if err != nil {
			return err
		}
		if n.Process.Name == reference.Process.Name {
			continue
		}
		got, err := query(n, point)
		if err != nil {
			return err
		}
		if diff := nodeparity.DiffSnapshots(got, oracle); !diff.Empty() {
			return fmt.Errorf(
				"%s corpus post-state differs from reference: %v",
				n.Process.Name,
				diff.Lines(),
			)
		}
	}
	return nil
}

func verifyInitialState(
	ctx context.Context,
	p NetworkExperiment,
	header ObservedHeader,
	j *experiment.Journal,
) error {
	point := pcommon.NewPoint(header.Slot, header.Hash)
	var oracle *nodeparity.Snapshot
	snapshots := make(map[string]*nodeparity.Snapshot)
	for _, n := range p.Nodes {
		if !n.Eligible && !n.Endpoint.IsReference {
			continue
		}
		conn, err := nodeparity.Dial(ctx, n.NtC, p.NetworkMagic)
		if err != nil {
			return err
		}
		_, _, waitErr := awaitAppliedMinimum(ctx, conn, header.BlockNumber)
		var snapshot *nodeparity.Snapshot
		if waitErr == nil {
			snapshot, err = nodeparity.QuerySnapshot(conn, &point)
		}
		err = errors.Join(waitErr, err, conn.Close(context.WithoutCancel(ctx)))
		if err != nil {
			return err
		}
		raw, err := recordLedgerSnapshot(snapshot)
		if err != nil {
			return err
		}
		if err = j.Append(n.Process.Name, n.Process.Generation, "ledger.initial_state", time.Now(), map[string]any{"point": point, "entries": len(snapshot.UTxOEntries), "minimum_entries": p.MinimumInitialUTxOEntries, "snapshot": raw}); err != nil {
			return err
		}
		if uint64(len(snapshot.UTxOEntries)) < p.MinimumInitialUTxOEntries {
			return fmt.Errorf(
				"%s did not reach declared initial UTxO cardinality",
				n.Process.Name,
			)
		}
		snapshots[n.Process.Name] = snapshot
		if n.Endpoint.IsReference {
			oracle = snapshot
		}
	}
	if oracle == nil {
		return errors.New("initial state lacks independent reference")
	}
	for name, snapshot := range snapshots {
		if diff := nodeparity.DiffSnapshots(snapshot, oracle); !diff.Empty() {
			return fmt.Errorf(
				"%s initial ledger differs from reference: %v",
				name,
				diff.Lines(),
			)
		}
	}
	return nil
}
