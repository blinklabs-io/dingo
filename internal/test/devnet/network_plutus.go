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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/internal/nodeparity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit/submitconnect"
	"google.golang.org/protobuf/encoding/protojson"
)

// PlutusInput identifies the exact signed transaction supplied to both evaluators.
type PlutusInput struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Type   uint   `json:"type"`
}

// PlutusCheck compares phase-2 evaluation through the existing Dingo RPC and
// independent reference CLI. A frozen preparation point keeps the resolved
// inputs, scripts, collateral, models and era history common to both calls.
// Full transaction and block validity are checked separately by network replay.
type PlutusCheck struct {
	CachePolicy  string                 `json:"cache_policy"`
	Iterations   int                    `json:"iterations"`
	ID           string                 `json:"id"`
	Dingo        string                 `json:"dingo"`
	Reference    string                 `json:"reference"`
	RPC          string                 `json:"rpc"`
	Point        experiment.HeaderFact  `json:"point"`
	SystemStart  string                 `json:"system_start"`
	CLI          experiment.ProcessSpec `json:"cli"`
	Transactions []PlutusInput          `json:"transactions"`
}

type referenceBudget struct {
	ScriptHash string `json:"scriptHash"`
	Units      struct {
		Memory *uint64 `json:"memory"`
		Steps  *uint64 `json:"steps"`
	} `json:"executionUnits"`
	Lovelace json.RawMessage `json:"lovelaceCost"`
}

func (p PlutusCheck) validate(nodes []ExperimentNode) error {
	if p.CachePolicy != "retained-process-ordered" || p.Iterations <= 0 {
		return errors.New(
			"component evaluation requires explicit retained-process cache treatment and iteration count",
		)
	}
	if p.ID == "" || strings.ContainsAny(p.ID, "/\\\x00") ||
		len(p.Point.Hash) != 64 ||
		p.Point.Number == 0 ||
		len(p.Transactions) == 0 ||
		len(p.CLI.Arguments) != 0 {
		return errors.New("incomplete frozen Plutus check")
	}
	if _, err := time.Parse(time.RFC3339, p.SystemStart); err != nil {
		return err
	}
	u, err := url.Parse(p.RPC)
	if err != nil || u.Scheme != "http" || u.User != nil ||
		u.Hostname() == "" ||
		u.RawQuery != "" ||
		u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") {
		return errors.New(
			"evaluation RPC requires the declared local plaintext endpoint",
		)
	}
	foundDingo, foundReference := false, false
	for _, n := range nodes {
		if n.Process.Name == p.Dingo {
			foundDingo = n.Endpoint.IsDingo && n.Mode == "managed"
		}
		if n.Process.Name == p.Reference {
			foundReference = n.Endpoint.IsReference && n.Mode == "managed"
		}
	}
	if !foundDingo || !foundReference {
		return errors.New(
			"phase-2 checks require independently managed Dingo and reference nodes",
		)
	}
	for _, tx := range p.Transactions {
		if !filepath.IsAbs(tx.Path) || len(tx.SHA256) != 64 ||
			tx.Type != gledger.TxTypeConway {
			return errors.New(
				"phase-2 checks require checksummed Conway transaction artifacts",
			)
		}
	}
	return nil
}

func runOracleCommand(
	ctx context.Context,
	spec experiment.ProcessSpec,
	name, directory string,
	args []string,
	output string,
	j *experiment.Journal,
) (payload []byte, resultErr error) {
	spec.Name = name
	spec.Arguments = args
	spec.InputFiles = maps.Clone(spec.InputFiles)
	if spec.InputFiles == nil {
		spec.InputFiles = make(map[string]string)
	}
	for i, arg := range args {
		switch arg {
		case "--tx-file",
			"--utxo-file",
			"--era-history-file",
			"--protocol-params-file":
			if i+1 == len(args) {
				return nil, errors.New("missing oracle input path")
			}
			digest, err := experiment.FileSHA256(args[i+1])
			if err != nil {
				return nil, err
			}
			spec.InputFiles[args[i+1]] = digest
		}
	}
	child, err := experiment.StartCommand(spec, directory, j, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			10*time.Second,
		)
		defer cancel()
		resultErr = errors.Join(resultErr, child.Stop(cleanup))
	}()
	if err = child.Wait(ctx); err != nil {
		return nil, err
	}
	payload, err = os.ReadFile(output)
	if err != nil {
		return nil, err
	}
	digest, err := experiment.FileSHA256(output)
	if err != nil {
		return nil, err
	}
	err = j.Append(
		name,
		spec.Generation,
		"oracle.output",
		time.Now(),
		map[string]any{
			"artifact": filepath.Base(output),
			"bytes":    len(payload),
			"sha256":   digest,
		},
	)
	return payload, err
}

var errFrozenPointPending = errors.New(
	"applied ledger has not reached the frozen point",
)

func verifyFrozenPoint(
	ctx context.Context,
	n ExperimentNode,
	magic uint32,
	want experiment.HeaderFact,
) error {
	conn, err := nodeparity.Dial(ctx, n.NtC, magic)
	if err != nil {
		return err
	}
	got, number, queryErr := appliedLedgerTip(conn)
	err = errors.Join(queryErr, conn.Close(context.WithoutCancel(ctx)))
	if err != nil {
		return err
	}
	if got.Slot != want.Slot || hex.EncodeToString(got.Hash) != want.Hash ||
		number != want.Number {
		mismatch := fmt.Errorf(
			"%s has not retained the declared frozen evaluation point: got slot=%d number=%d hash=%x, want slot=%d number=%d hash=%s",
			n.Process.Name,
			got.Slot,
			number,
			got.Hash,
			want.Slot,
			want.Number,
			want.Hash,
		)
		if number < want.Number && got.Slot <= want.Slot {
			return errors.Join(errFrozenPointPending, mismatch)
		}
		return mismatch
	}
	return nil
}

func compareReferenceBudgets(reference []byte, got *cardano.TxEval) error {
	var expected []referenceBudget
	if err := json.Unmarshal(reference, &expected); err != nil {
		return err
	}
	if got == nil || len(got.GetErrors()) != 0 || len(expected) == 0 ||
		len(expected) != len(got.GetRedeemers()) {
		return errors.New(
			"independent phase-2 verdict or redeemer population mismatch",
		)
	}
	redeemers := append([]*cardano.Redeemer(nil), got.GetRedeemers()...)
	for _, r := range redeemers {
		if r == nil || r.GetExUnits() == nil ||
			r.GetPurpose() == cardano.RedeemerPurpose_REDEEMER_PURPOSE_UNSPECIFIED {
			return errors.New("missing Dingo redeemer identity or budget")
		}
	}
	// The CLI emits Map ScriptWitnessIndex entries in ledger purpose/index order.
	sort.Slice(redeemers, func(i, k int) bool {
		if redeemers[i].GetPurpose() != redeemers[k].GetPurpose() {
			return redeemers[i].GetPurpose() < redeemers[k].GetPurpose()
		}
		return redeemers[i].GetIndex() < redeemers[k].GetIndex()
	})
	var memory, steps uint64
	for i, want := range expected {
		hash, err := hex.DecodeString(want.ScriptHash)
		cost, validCost := new(big.Int).SetString(string(want.Lovelace), 10)
		if err != nil || len(hash) != 28 || !validCost || cost.Sign() < 0 ||
			want.Units.Memory == nil ||
			want.Units.Steps == nil {
			return errors.New(
				"reference budget lacks its script identity or cost",
			)
		}
		r := redeemers[i]
		if i > 0 && r.GetPurpose() == redeemers[i-1].GetPurpose() &&
			r.GetIndex() == redeemers[i-1].GetIndex() {
			return errors.New("duplicate Dingo redeemer identity")
		}
		if r.GetExUnits().GetMemory() != *want.Units.Memory ||
			r.GetExUnits().GetSteps() != *want.Units.Steps {
			return fmt.Errorf(
				"independent execution budget differs for %s:%d",
				r.GetPurpose(),
				r.GetIndex(),
			)
		}
		if ^uint64(0)-memory < *want.Units.Memory ||
			^uint64(0)-steps < *want.Units.Steps {
			return errors.New("reference execution budget sum overflow")
		}
		memory += *want.Units.Memory
		steps += *want.Units.Steps
	}
	if got.GetExUnits() == nil || got.GetExUnits().GetMemory() != memory ||
		got.GetExUnits().GetSteps() != steps {
		return errors.New(
			"node total execution budget differs from the reference redeemer sum",
		)
	}
	return nil
}

func runPlutusCheck(
	ctx context.Context,
	p NetworkExperiment,
	check PlutusCheck,
	nodes []*experiment.Process,
	j *experiment.Journal,
) error {
	var dingo, reference ExperimentNode
	for _, n := range p.Nodes {
		if n.Process.Name == check.Dingo {
			dingo = n
		}
		if n.Process.Name == check.Reference {
			reference = n
		}
	}
	u, err := url.Parse(check.RPC)
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if n.Spec.Name == check.Dingo {
			if err = n.VerifyEndpoint(u.Host); err != nil {
				return err
			}
		}
	}
	for _, n := range []ExperimentNode{dingo, reference} {
		ticker := time.NewTicker(20 * time.Millisecond)
		for {
			err = verifyFrozenPoint(ctx, n, p.NetworkMagic, check.Point)
			if err == nil {
				break
			}
			if !errors.Is(err, errFrozenPointPending) {
				ticker.Stop()
				return err
			}
			select {
			case <-ctx.Done():
				ticker.Stop()
				return errors.Join(context.Cause(ctx), err)
			case <-ticker.C:
			}
		}
		ticker.Stop()
	}
	before := make(map[string]*nodeparity.Snapshot)
	for _, node := range []ExperimentNode{dingo, reference} {
		snapshot, err := captureEvaluationState(
			ctx,
			p.NetworkMagic,
			node,
			check.Point,
			j,
			"component.state.before",
		)
		if err != nil {
			return err
		}
		before[node.Process.Name] = snapshot
	}
	if diff := nodeparity.DiffSnapshots(before[dingo.Process.Name], before[reference.Process.Name]); !diff.Empty() {
		return fmt.Errorf(
			"component input state differs from reference: %v",
			diff.Lines(),
		)
	}
	if err = j.Append(check.Dingo, dingo.Process.Generation, "component.prepared", time.Now(), map[string]any{"id": check.ID, "operation": "existing-evaltx-rpc", "cache_policy": check.CachePolicy, "iterations": check.Iterations, "process_state": "fresh-per-trial", "host_cache": "uncontrolled", "point": check.Point}); err != nil {
		return err
	}
	query := func(command string, extra ...string) ([]byte, error) {
		output := filepath.Join(
			p.ArtifactDirectory,
			check.ID+"-"+command+".json",
		)
		args := make([]string, 0, 8+len(extra))
		args = append(
			args,
			"query",
			command,
			"--socket-path",
			reference.NtC,
			"--testnet-magic",
			strconv.FormatUint(uint64(p.NetworkMagic), 10),
			"--out-file",
			output,
		)
		args = append(args, extra...)
		return runOracleCommand(
			ctx,
			check.CLI,
			check.ID+"-"+command,
			p.ArtifactDirectory,
			args,
			output,
			j,
		)
	}
	if _, err = query("era-history"); err != nil {
		return err
	}
	if _, err = query("protocol-parameters"); err != nil {
		return err
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{Protocols: protocols}
	defer transport.CloseIdleConnections()
	client := submitconnect.NewSubmitServiceClient(
		&http.Client{Transport: transport},
		check.RPC,
		connect.WithGRPC(),
	)
	for i, input := range check.Transactions {
		digest, err := experiment.FileSHA256(input.Path)
		if err != nil {
			return err
		}
		if digest != input.SHA256 {
			return errors.New("evaluation transaction checksum mismatch")
		}
		raw, err := os.ReadFile(input.Path)
		if err != nil {
			return err
		}
		tx, err := gledger.NewTransactionFromCbor(input.Type, raw)
		if err != nil {
			return err
		}
		refs := make(map[string]bool)
		for _, set := range [][]lcommon.TransactionInput{tx.Inputs(), tx.ReferenceInputs(), tx.Collateral()} {
			for _, in := range set {
				refs[fmt.Sprintf("%s#%d", in.Id().String(), in.Index())] = true
			}
		}
		ordered := make([]string, 0, len(refs))
		for id := range refs {
			ordered = append(ordered, id)
		}
		sort.Strings(ordered)
		utxo := filepath.Join(
			p.ArtifactDirectory,
			fmt.Sprintf("%s-%d-utxo.json", check.ID, i),
		)
		args := []string{
			"query",
			"utxo",
			"--socket-path",
			reference.NtC,
			"--testnet-magic",
			strconv.FormatUint(uint64(p.NetworkMagic), 10),
			"--out-file",
			utxo,
		}
		for _, id := range ordered {
			args = append(args, "--tx-in", id)
		}
		if _, err = runOracleCommand(ctx, check.CLI, fmt.Sprintf("%s-%d-inputs", check.ID, i), p.ArtifactDirectory, args, utxo, j); err != nil {
			return err
		}
		envelope, err := json.Marshal(
			map[string]string{
				"type":        "Tx ConwayEra",
				"description": "",
				"cborHex":     hex.EncodeToString(raw),
			},
		)
		if err != nil {
			return err
		}
		txfile := filepath.Join(
			p.ArtifactDirectory,
			fmt.Sprintf("%s-%d-tx.json", check.ID, i),
		)
		if err = os.WriteFile(txfile, envelope, 0o600); err != nil {
			return err
		}
		costs := filepath.Join(
			p.ArtifactDirectory,
			fmt.Sprintf("%s-%d-costs.json", check.ID, i),
		)
		args = []string{
			"latest",
			"transaction",
			"calculate-plutus-script-cost",
			"offline",
			"--start-time-utc",
			check.SystemStart,
			"--era-history-file",
			filepath.Join(p.ArtifactDirectory, check.ID+"-era-history.json"),
			"--utxo-file",
			utxo,
			"--protocol-params-file",
			filepath.Join(
				p.ArtifactDirectory,
				check.ID+"-protocol-parameters.json",
			),
			"--tx-file",
			txfile,
			"--out-file",
			costs,
		}
		oracle, err := runOracleCommand(
			ctx,
			check.CLI,
			fmt.Sprintf("%s-%d-reference", check.ID, i),
			p.ArtifactDirectory,
			args,
			costs,
			j,
		)
		if err != nil {
			return err
		}
		for iteration := 0; iteration < check.Iterations; iteration++ {
			begin := time.Now()
			result, err := client.EvalTx(
				ctx,
				connect.NewRequest(
					&submit.EvalTxRequest{
						Tx: &submit.AnyChainTx{
							Type: &submit.AnyChainTx_Raw{Raw: raw},
						},
					},
				),
			)
			elapsed := time.Since(begin).Nanoseconds()
			if err != nil {
				return err
			}
			got := result.Msg.GetReport().GetCardano()
			if err = compareReferenceBudgets(oracle, got); err != nil {
				return err
			}
			native, err := protojson.Marshal(result.Msg)
			if err != nil {
				return err
			}
			if err = j.Append(check.Dingo, dingo.Process.Generation, "plutus.independent_evaluation", time.Now(), map[string]any{"iteration": iteration, "cache_policy": check.CachePolicy, "point": check.Point, "transaction_hash": tx.Hash().String(), "transaction_sha256": digest, "rpc_roundtrip_ns": elapsed, "reference": json.RawMessage(oracle), "dingo": json.RawMessage(native)}); err != nil {
				return err
			}
		}
	}
	for _, n := range []ExperimentNode{dingo, reference} {
		if err = verifyFrozenPoint(ctx, n, p.NetworkMagic, check.Point); err != nil {
			return err
		}
		after, err := captureEvaluationState(
			ctx,
			p.NetworkMagic,
			n,
			check.Point,
			j,
			"component.state.after",
		)
		if err != nil {
			return err
		}
		if diff := nodeparity.DiffSnapshots(after, before[n.Process.Name]); !diff.Empty() {
			return fmt.Errorf(
				"read-only component evaluation changed ledger state for %s: %v",
				n.Process.Name,
				diff.Lines(),
			)
		}
	}
	return nil
}

func captureEvaluationState(
	ctx context.Context,
	magic uint32,
	node ExperimentNode,
	header experiment.HeaderFact,
	j *experiment.Journal,
	kind string,
) (*nodeparity.Snapshot, error) {
	hash, err := hex.DecodeString(header.Hash)
	if err != nil {
		return nil, err
	}
	point := pcommon.NewPoint(header.Slot, hash)
	conn, err := nodeparity.Dial(ctx, node.NtC, magic)
	if err != nil {
		return nil, err
	}
	snapshot, queryErr := nodeparity.QuerySnapshot(conn, &point)
	if err = errors.Join(queryErr, conn.Close(context.WithoutCancel(ctx))); err != nil {
		return nil, err
	}
	raw, err := recordLedgerSnapshot(snapshot)
	if err != nil {
		return nil, err
	}
	if err = j.Append(node.Process.Name, node.Process.Generation, kind, time.Now(), map[string]any{"point": header, "snapshot": raw}); err != nil {
		return nil, err
	}
	return snapshot, nil
}
