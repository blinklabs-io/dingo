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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/mithril"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type fakeReferenceChainDBPrefixCopier struct{}

func (fakeReferenceChainDBPrefixCopier) CopyVerifiedPrefix(
	ctx context.Context,
	destination string,
	prefix *mithril.CertifiedImmutablePrefix,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Mkdir(destination, 0o700); err != nil {
		return err
	}
	immutable := filepath.Join(destination, "immutable")
	if err := os.Mkdir(immutable, 0o700); err != nil {
		return err
	}
	for name, digest := range prefix.Digests {
		data := []byte(name)
		observed := fmt.Sprintf("%x", sha256Bytes(data))
		if observed != digest {
			return fmt.Errorf("invalid test digest for %s", name)
		}
		if err := os.WriteFile(filepath.Join(immutable, name), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func sha256Bytes(data []byte) [32]byte {
	return sha256.Sum256(data)
}

func referenceChainDBRole(
	t *testing.T,
	profile string,
	role string,
) experiment.IOProfileChainSyncRole {
	t.Helper()
	for _, entry := range experiment.IOProfileCatalog() {
		if entry.Name != profile || entry.ChainSyncReference == nil {
			continue
		}
		if role == experiment.IOProfileChainSyncRoleChainDBServer {
			return entry.ChainSyncReference.ChainDBServer
		}
		return entry.ChainSyncReference.Explorer
	}
	t.Fatalf("missing ChainSync role %s/%s", profile, role)
	return experiment.IOProfileChainSyncRole{}
}

func referenceChainDBPrefix(
	role experiment.IOProfileChainSyncRole,
) *mithril.CertifiedImmutablePrefix {
	hash, _ := hex.DecodeString(role.CertifiedPrefix.Tip.Hash)
	digests := make(map[string]string, 3)
	for _, extension := range []string{"chunk", "primary", "secondary"} {
		name := fmt.Sprintf("%05d.%s", role.MainnetChunk, extension)
		digests[name] = fmt.Sprintf("%x", sha256Bytes([]byte(name)))
	}
	return &mithril.CertifiedImmutablePrefix{
		Artifact: mithril.SelectedArtifact{
			Backend: role.CertifiedPrefix.Artifact.Backend,
			Network: role.CertifiedPrefix.Artifact.Network,
			Digest:  role.CertifiedPrefix.Artifact.Digest,
			Beacon: mithril.Beacon{
				Epoch: role.CertifiedPrefix.Artifact.Epoch,
				ImmutableFileNumber: role.CertifiedPrefix.Artifact.
					LastImmutable,
			},
			CertificateHash: role.CertifiedPrefix.Artifact.CertificateHash,
		},
		MerkleRoot:    role.CertifiedPrefix.MerkleRoot,
		LastImmutable: role.CertifiedPrefix.LastImmutable,
		Tip:           ocommon.NewPoint(role.CertifiedPrefix.Tip.Slot, hash),
		Digests:       digests,
	}
}

func writeReferenceChainDBInput(
	t *testing.T,
	directory string,
	name string,
	data []byte,
) referenceChainDBFile {
	t.Helper()
	path := filepath.Join(directory, name)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	return referenceChainDBFile{Path: path, SHA256: digest}
}

func writeReferenceChainDBAnalyzer(
	t *testing.T,
	directory string,
	target uint64,
	terminal uint64,
	precedent *uint64,
	mode string,
) referenceChainDBFile {
	t.Helper()
	precedentCheck := ""
	if precedent != nil {
		precedentCheck = fmt.Sprintf(
			`[ "$from" = %q ] || exit 91`,
			strconv.FormatUint(*precedent, 10),
		)
	}
	prepareBody := fmt.Sprintf(
		`: > "$db/ledger/%d_db-analyser"
: > "$db/ledger/%d_db-analyser"`,
		target,
		terminal,
	)
	validationBody := ":"
	switch mode {
	case "prepare-failure":
		prepareBody = "exit 92"
	case "missing-snapshot":
		prepareBody = ":"
	case "malformed-marker":
		prepareBody += `
printf wrong > "$db/protocolMagicId"`
	case "malformed-config":
		prepareBody += `
printf '{}' > "$config"`
	case "validation-failure":
		validationBody = "exit 93"
	case "success":
	default:
		t.Fatalf("unknown analyzer mode %q", mode)
	}
	script := fmt.Sprintf(`#!/bin/sh
set -eu
db=
store=
config=
from=
while [ "$#" -gt 0 ]; do
  case "$1" in
    --db) db=$2; shift 2 ;;
    --store-ledger) store=$2; shift 2 ;;
    --config) config=$2; shift 2 ;;
    --analyse-from) from=$2; shift 2 ;;
    --configByron|--configShelley|--configAlonzo) [ -f "$2" ] || exit 90; shift 2 ;;
    *) shift ;;
  esac
done
[ -n "$db" ] || exit 89
if [ -n "$store" ]; then
  [ "$store" = %q ] || exit 88
  [ -f "$config" ] || exit 87
  %s
  %s
else
  %s
fi
`, strconv.FormatUint(target, 10), precedentCheck, prepareBody, validationBody)
	path := filepath.Join(directory, "db-analyser")
	require.NoError(t, os.WriteFile(path, []byte(script), 0o700))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	return referenceChainDBFile{Path: path, SHA256: digest}
}

func referenceChainDBTestPlan(
	t *testing.T,
	profile string,
	roleName string,
	mode string,
	withPrecedent bool,
) (referenceChainDBPlan, *mithril.CertifiedImmutablePrefix) {
	t.Helper()
	root := t.TempDir()
	artifact := filepath.Join(root, "artifacts")
	require.NoError(t, os.Mkdir(artifact, 0o700))
	role := referenceChainDBRole(t, profile, roleName)
	var precedent *referenceChainDBPrecedent
	var precedentSlot *uint64
	if withPrecedent {
		slot := role.LedgerSnapshotSlot - 1
		precedentSlot = &slot
		input := writeReferenceChainDBInput(
			t,
			root,
			"precedent.snapshot",
			[]byte("precedent"),
		)
		precedent = &referenceChainDBPrecedent{
			Slot: slot, referenceChainDBFile: input,
		}
	}
	return referenceChainDBPlan{
		Role:              role,
		Destination:       filepath.Join(artifact, "chaindb"),
		ArtifactDirectory: artifact,
		WorkingDirectory:  root,
		Executable: writeReferenceChainDBAnalyzer(
			t,
			root,
			role.LedgerSnapshotSlot,
			role.CertifiedPrefix.Tip.Slot,
			precedentSlot,
			mode,
		),
		Generation: 1,
		Genesis: referenceChainDBGenesis{
			Byron: writeReferenceChainDBInput(
				t, root, "byron.json", []byte(`{"era":"byron"}`),
			),
			Shelley: writeReferenceChainDBInput(
				t, root, "shelley.json", []byte(`{"era":"shelley"}`),
			),
			Alonzo: writeReferenceChainDBInput(
				t, root, "alonzo.json", []byte(`{"era":"alonzo"}`),
			),
			Conway: writeReferenceChainDBInput(
				t, root, "conway.json", []byte(`{"era":"conway"}`),
			),
		},
		Precedent: precedent,
	}, referenceChainDBPrefix(role)
}

func runReferenceChainDBPreparation(
	t *testing.T,
	plan referenceChainDBPlan,
	prefix *mithril.CertifiedImmutablePrefix,
) (referenceChainDBResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	return prepareReferenceChainDBRole(
		ctx,
		plan,
		fakeReferenceChainDBPrefixCopier{},
		prefix,
		experiment.NewJournal(io.Discard),
	)
}

func TestReferenceChainDBCommandContracts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		profile  string
		role     string
		chunk    uint64
		snapshot uint64
		tip      uint64
	}{
		{
			"chainsync-early-byron",
			experiment.IOProfileChainSyncRoleExplorer,
			0,
			0,
			21_599,
		},
		{
			"chainsync-early-byron",
			experiment.IOProfileChainSyncRoleChainDBServer,
			10,
			237_599,
			237_599,
		},
		{
			"chainsync-early-alonzo",
			experiment.IOProfileChainSyncRoleExplorer,
			1_799,
			37_173_650,
			38_879_990,
		},
		{
			"chainsync-early-alonzo",
			experiment.IOProfileChainSyncRoleChainDBServer,
			1_800,
			38_901_589,
			38_901_589,
		},
	}
	for _, test := range tests {
		t.Run(test.profile+"/"+test.role, func(t *testing.T) {
			t.Parallel()
			plan, _ := referenceChainDBTestPlan(
				t,
				test.profile,
				test.role,
				"success",
				false,
			)
			require.Equal(t, test.chunk, plan.Role.MainnetChunk)
			require.Equal(t, test.snapshot, plan.Role.LedgerSnapshotSlot)
			require.Equal(t, test.tip, plan.Role.CertifiedPrefix.Tip.Slot)
			configPath := filepath.Join(
				plan.Destination,
				"ledger",
				strconv.FormatUint(test.snapshot, 10)+".config",
			)
			require.Equal(t, []string{
				"--db", plan.Destination,
				"--store-ledger", strconv.FormatUint(test.snapshot, 10),
				"cardano", "--config", configPath,
			}, referenceChainDBPrepareArguments(plan, configPath))
			require.Equal(t, []string{
				"--db", plan.Destination,
				"--only-immutable-db",
				"--analyse-from", strconv.FormatUint(test.snapshot, 10),
				"cardano",
				"--configByron", plan.Genesis.Byron.Path,
				"--configShelley", plan.Genesis.Shelley.Path,
				"--configAlonzo", plan.Genesis.Alonzo.Path,
			}, referenceChainDBValidationArguments(plan))
			config, err := referenceChainDBAnalyzerConfigData(plan)
			require.NoError(t, err)
			require.JSONEq(t, fmt.Sprintf(`{
  "AlonzoGenesisFile": %q,
  "ByronGenesisFile": %q,
  "ShelleyGenesisFile": %q,
  "ConwayGenesisFile": %q,
  "ShelleyGenesisHash": %q,
  "RequiresNetworkMagic": "RequiresNoMagic"
}`,
				plan.Genesis.Alonzo.Path,
				plan.Genesis.Byron.Path,
				plan.Genesis.Shelley.Path,
				plan.Genesis.Conway.Path,
				referenceChainDBShelleyGenesisHash,
			), string(config))
			info, err := referenceChainDBSnapshotInfoData(plan)
			require.NoError(t, err)
			require.JSONEq(t, fmt.Sprintf(`{
  "snapshotSlot": %d,
  "finalChunkNo": %q,
  "shelleyGenesisHash": %q
}`,
				test.snapshot,
				fmt.Sprintf("%05d", test.chunk),
				referenceChainDBShelleyGenesisHash,
			), string(info))
		})
	}
}

func TestPrepareReferenceChainDBRole(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		profile       string
		role          string
		withPrecedent bool
	}{
		{
			name: "Byron origin snapshot", profile: "chainsync-early-byron",
			role: experiment.IOProfileChainSyncRoleExplorer,
		},
		{
			name: "Alonzo precedent", profile: "chainsync-early-alonzo",
			role:          experiment.IOProfileChainSyncRoleChainDBServer,
			withPrecedent: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			plan, prefix := referenceChainDBTestPlan(
				t,
				test.profile,
				test.role,
				"success",
				test.withPrecedent,
			)
			result, err := runReferenceChainDBPreparation(t, plan, prefix)
			require.NoError(t, err)
			require.NoError(t, validateReferenceChainDB(plan, prefix, result))
			require.Equal(t, map[uint64]string{
				plan.Role.LedgerSnapshotSlot: fmt.Sprintf(
					"%x",
					sha256Bytes(nil),
				),
				plan.Role.CertifiedPrefix.Tip.Slot: fmt.Sprintf(
					"%x",
					sha256Bytes(nil),
				),
			}, result.SnapshotSHA256)
			marker, err := os.ReadFile(
				filepath.Join(plan.Destination, "protocolMagicId"),
			)
			require.NoError(t, err)
			require.Equal(t, []byte("764824073"), marker)
			clean, err := os.ReadFile(filepath.Join(plan.Destination, "clean"))
			require.NoError(t, err)
			require.Empty(t, clean)
		})
	}
}

func TestPrepareReferenceChainDBRoleFailsClosed(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		mutate func(*testing.T, *referenceChainDBPlan)
		want   string
	}{
		"changed executable": {
			mutate: func(t *testing.T, plan *referenceChainDBPlan) {
				require.NoError(t, os.WriteFile(
					plan.Executable.Path,
					[]byte("changed"),
					0o700,
				))
			},
			want: "executable digest mismatch",
		},
		"changed genesis": {
			mutate: func(t *testing.T, plan *referenceChainDBPlan) {
				require.NoError(t, os.WriteFile(
					plan.Genesis.Byron.Path,
					[]byte("changed"),
					0o600,
				))
			},
			want: "Byron genesis digest mismatch",
		},
		"changed precedent": {
			mutate: func(t *testing.T, plan *referenceChainDBPlan) {
				require.NoError(t, os.WriteFile(
					plan.Precedent.Path,
					[]byte("changed"),
					0o600,
				))
			},
			want: "precedent snapshot digest mismatch",
		},
		"nonempty destination": {
			mutate: func(t *testing.T, plan *referenceChainDBPlan) {
				require.NoError(t, os.Mkdir(plan.Destination, 0o700))
				require.NoError(t, os.WriteFile(
					filepath.Join(plan.Destination, "owned"),
					[]byte("keep"),
					0o600,
				))
			},
			want: "destination is not empty",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan, prefix := referenceChainDBTestPlan(
				t,
				"chainsync-early-alonzo",
				experiment.IOProfileChainSyncRoleChainDBServer,
				"success",
				true,
			)
			test.mutate(t, &plan)
			_, err := runReferenceChainDBPreparation(t, plan, prefix)
			require.ErrorContains(t, err, test.want)
			if name == "nonempty destination" {
				require.FileExists(
					t,
					filepath.Join(plan.Destination, "owned"),
				)
			} else {
				require.NoDirExists(t, plan.Destination)
			}
		})
	}

	for mode, want := range map[string]string{
		"prepare-failure":    "preparing reference ChainDB ledger: exit status 92",
		"missing-snapshot":   "omitted a required retained snapshot",
		"malformed-marker":   "file differs from its exact bytes",
		"malformed-config":   "checking reference ChainDB analyzer configuration",
		"validation-failure": "validating reference ChainDB ledger: exit status 93",
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			plan, prefix := referenceChainDBTestPlan(
				t,
				"chainsync-early-byron",
				experiment.IOProfileChainSyncRoleExplorer,
				mode,
				false,
			)
			_, err := runReferenceChainDBPreparation(t, plan, prefix)
			require.ErrorContains(t, err, want)
			require.NoDirExists(t, plan.Destination)
		})
	}
}

func TestValidateReferenceChainDBRejectsChangedOutput(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*testing.T, referenceChainDBPlan){
		"extra snapshot": func(t *testing.T, plan referenceChainDBPlan) {
			require.NoError(t, os.WriteFile(
				filepath.Join(plan.Destination, "ledger", "1"),
				[]byte("extra"),
				0o600,
			))
		},
		"malformed marker": func(t *testing.T, plan referenceChainDBPlan) {
			require.NoError(t, os.WriteFile(
				filepath.Join(plan.Destination, "protocolMagicId"),
				[]byte("1"),
				0o600,
			))
		},
		"changed snapshot info": func(t *testing.T, plan referenceChainDBPlan) {
			require.NoError(t, os.WriteFile(
				filepath.Join(plan.Destination, "snapshot-info.json"),
				[]byte("{}"),
				0o600,
			))
		},
		"changed immutable": func(t *testing.T, plan referenceChainDBPlan) {
			entries, err := os.ReadDir(
				filepath.Join(plan.Destination, "immutable"),
			)
			require.NoError(t, err)
			require.NotEmpty(t, entries)
			require.NoError(t, os.WriteFile(
				filepath.Join(plan.Destination, "immutable", entries[0].Name()),
				[]byte("changed"),
				0o600,
			))
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan, prefix := referenceChainDBTestPlan(
				t,
				"chainsync-early-byron",
				experiment.IOProfileChainSyncRoleExplorer,
				"success",
				false,
			)
			result, err := runReferenceChainDBPreparation(t, plan, prefix)
			require.NoError(t, err)
			mutate(t, plan)
			require.Error(t, validateReferenceChainDB(plan, prefix, result))
		})
	}
}

func TestReferenceChainDBPrecedentArguments(t *testing.T) {
	t.Parallel()
	plan, _ := referenceChainDBTestPlan(
		t,
		"chainsync-early-alonzo",
		experiment.IOProfileChainSyncRoleChainDBServer,
		"success",
		true,
	)
	config := filepath.Join(
		plan.Destination,
		"ledger",
		strconv.FormatUint(plan.Role.LedgerSnapshotSlot, 10)+".config",
	)
	arguments := referenceChainDBPrepareArguments(plan, config)
	require.Equal(t, []string{
		"--only-immutable-db",
		"--analyse-from",
		strconv.FormatUint(plan.Precedent.Slot, 10),
	}, arguments[len(arguments)-3:])
	configData, err := referenceChainDBAnalyzerConfigData(plan)
	require.NoError(t, err)
	inputs := referenceChainDBPrepareInputs(plan, config, configData)
	require.NotContains(t, inputs, plan.Precedent.Path)
	require.Equal(
		t,
		plan.Precedent.SHA256,
		inputs[referenceChainDBPrecedentPath(plan)],
	)
}

func TestValidateReferenceChainDBPlanRejectsUnknownCoordinates(t *testing.T) {
	t.Parallel()
	plan, prefix := referenceChainDBTestPlan(
		t,
		"chainsync-early-byron",
		experiment.IOProfileChainSyncRoleExplorer,
		"success",
		false,
	)
	plan.Role.LedgerSnapshotSlot++
	require.Error(t, validateReferenceChainDBPlan(plan, prefix))
}

func TestReferenceChainDBExactBytes(t *testing.T) {
	t.Parallel()
	plan, _ := referenceChainDBTestPlan(
		t,
		"chainsync-early-byron",
		experiment.IOProfileChainSyncRoleExplorer,
		"success",
		false,
	)
	data, err := referenceChainDBSnapshotInfoData(plan)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(string(data), "\n"))
	require.Contains(t, string(data), `"finalChunkNo": "00000"`)
}
