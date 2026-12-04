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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/mithril"
)

const (
	referenceChainDBNetworkMagic       = "764824073"
	referenceChainDBShelleyGenesisHash = "1a3be38bcbb7911969283716ad7aa550250226b76a61fc51cc9a9a35d9276d81"
)

type referenceChainDBFile struct {
	Path   string
	SHA256 string
}

type referenceChainDBGenesis struct {
	Byron   referenceChainDBFile
	Shelley referenceChainDBFile
	Alonzo  referenceChainDBFile
	Conway  referenceChainDBFile
}

type referenceChainDBPrecedent struct {
	Slot uint64
	referenceChainDBFile
}

type referenceChainDBPlan struct {
	Role              experiment.IOProfileChainSyncRole
	Destination       string
	ArtifactDirectory string
	WorkingDirectory  string
	Executable        referenceChainDBFile
	Environment       []string
	Generation        uint64
	Genesis           referenceChainDBGenesis
	Precedent         *referenceChainDBPrecedent
}

type referenceChainDBResult struct {
	Destination      string
	SnapshotSHA256   map[uint64]string
	SnapshotInfoData []byte
}

type referenceChainDBPrefixCopier interface {
	CopyVerifiedPrefix(
		context.Context,
		string,
		*mithril.CertifiedImmutablePrefix,
	) error
}

type referenceChainDBAnalyzerConfig struct {
	AlonzoGenesisFile    string `json:"AlonzoGenesisFile"`
	ByronGenesisFile     string `json:"ByronGenesisFile"`
	ShelleyGenesisFile   string `json:"ShelleyGenesisFile"`
	ConwayGenesisFile    string `json:"ConwayGenesisFile"`
	ShelleyGenesisHash   string `json:"ShelleyGenesisHash"`
	RequiresNetworkMagic string `json:"RequiresNetworkMagic"`
}

type referenceChainDBSnapshotInfo struct {
	SnapshotSlot       uint64 `json:"snapshotSlot"`
	FinalChunkNo       string `json:"finalChunkNo"`
	ShelleyGenesisHash string `json:"shelleyGenesisHash"`
}

func validateReferenceChainDBPlan(
	plan referenceChainDBPlan,
	prefix *mithril.CertifiedImmutablePrefix,
) error {
	if prefix == nil || prefix.Identity() != plan.Role.CertifiedPrefix {
		return errors.New(
			"reference ChainDB prefix differs from its pinned role",
		)
	}
	if !knownReferenceChainDBRole(plan.Role) {
		return errors.New(
			"reference ChainDB role is not a pinned IO profile role",
		)
	}
	if !filepath.IsAbs(plan.Destination) ||
		!filepath.IsAbs(plan.ArtifactDirectory) ||
		!filepath.IsAbs(plan.WorkingDirectory) ||
		!filepath.IsAbs(plan.Executable.Path) || plan.Generation == 0 ||
		len(plan.Environment) != 0 {
		return errors.New("incomplete reference ChainDB process declaration")
	}
	artifactRoot, err := normalizeChainSyncStatePath(plan.ArtifactDirectory)
	if err != nil {
		return err
	}
	destination, err := normalizeChainSyncStatePath(plan.Destination)
	if err != nil {
		return err
	}
	if !chainSyncPathContains(artifactRoot, destination, false) {
		return errors.New(
			"reference ChainDB destination is outside its artifact directory",
		)
	}
	for _, directory := range []string{
		plan.ArtifactDirectory,
		plan.WorkingDirectory,
	} {
		info, statErr := os.Stat(directory)
		if statErr != nil || !info.IsDir() {
			return errors.Join(
				errors.New("reference ChainDB directory is unavailable"),
				statErr,
			)
		}
	}
	if err = validateReferenceChainDBDestination(plan.Destination); err != nil {
		return err
	}
	inputPaths := make(map[string]bool)
	for name, input := range referenceChainDBDeclaredInputs(plan) {
		if !filepath.IsAbs(input.Path) || len(input.SHA256) != 64 {
			return fmt.Errorf("incomplete reference ChainDB %s identity", name)
		}
		cleanPath := filepath.Clean(input.Path)
		if inputPaths[cleanPath] {
			return errors.New(
				"reference ChainDB inputs must have distinct paths",
			)
		}
		inputPaths[cleanPath] = true
		if _, err = hex.DecodeString(input.SHA256); err != nil {
			return fmt.Errorf(
				"invalid reference ChainDB %s digest: %w",
				name,
				err,
			)
		}
		observed, hashErr := experiment.FileSHA256(input.Path)
		if hashErr != nil {
			return fmt.Errorf("hashing reference ChainDB %s: %w", name, hashErr)
		}
		if observed != input.SHA256 {
			return fmt.Errorf("reference ChainDB %s digest mismatch", name)
		}
	}
	if plan.Precedent != nil &&
		(plan.Precedent.Slot >= plan.Role.LedgerSnapshotSlot ||
			plan.Precedent.Slot >= plan.Role.CertifiedPrefix.Tip.Slot) {
		return errors.New(
			"reference ChainDB precedent is not before the requested snapshot",
		)
	}
	return nil
}

func knownReferenceChainDBRole(role experiment.IOProfileChainSyncRole) bool {
	for _, entry := range experiment.IOProfileCatalog() {
		if entry.ChainSyncReference == nil {
			continue
		}
		if role == entry.ChainSyncReference.ChainDBServer ||
			role == entry.ChainSyncReference.Explorer {
			return true
		}
	}
	return false
}

func referenceChainDBDeclaredInputs(
	plan referenceChainDBPlan,
) map[string]referenceChainDBFile {
	result := map[string]referenceChainDBFile{
		"executable":      plan.Executable,
		"Byron genesis":   plan.Genesis.Byron,
		"Shelley genesis": plan.Genesis.Shelley,
		"Alonzo genesis":  plan.Genesis.Alonzo,
		"Conway genesis":  plan.Genesis.Conway,
	}
	if plan.Precedent != nil {
		result["precedent snapshot"] = plan.Precedent.referenceChainDBFile
	}
	return result
}

func validateReferenceChainDBDestination(destination string) error {
	info, err := os.Lstat(destination)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return errors.New(
			"reference ChainDB destination is not an absent or empty directory",
		)
	}
	entries, err := os.ReadDir(destination)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return errors.New("reference ChainDB destination is not empty")
	}
	return nil
}

func prepareReferenceChainDBRole(
	ctx context.Context,
	plan referenceChainDBPlan,
	materialized referenceChainDBPrefixCopier,
	prefix *mithril.CertifiedImmutablePrefix,
	journal *experiment.Journal,
) (result referenceChainDBResult, retErr error) {
	if ctx == nil || journal == nil || materialized == nil {
		return result, errors.New("incomplete reference ChainDB preparation")
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return result, errors.New(
			"reference ChainDB preparation requires a declared deadline",
		)
	}
	if err := validateReferenceChainDBPlan(plan, prefix); err != nil {
		return result, err
	}
	if err := materialized.CopyVerifiedPrefix(
		ctx,
		plan.Destination,
		prefix,
	); err != nil {
		return result, fmt.Errorf("copying reference ChainDB prefix: %w", err)
	}
	destinationInfo, err := os.Lstat(plan.Destination)
	if err != nil {
		return result, err
	}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(
				retErr,
				removeOwnedReferenceChainDB(plan.Destination, destinationInfo),
			)
		}
	}()

	configPath, configData, err := writeReferenceChainDBScaffold(plan)
	if err != nil {
		return result, err
	}
	prepareInputs := referenceChainDBPrepareInputs(plan, configPath, configData)
	prepareArgs := referenceChainDBPrepareArguments(plan, configPath)
	if err = runCheckedDBAnalyser(
		ctx,
		plan,
		"prepare",
		prepareArgs,
		prepareInputs,
		journal,
	); err != nil {
		return result, fmt.Errorf("preparing reference ChainDB ledger: %w", err)
	}
	if err = requireExactFile(configPath, configData); err != nil {
		return result, fmt.Errorf(
			"checking reference ChainDB analyzer configuration: %w",
			err,
		)
	}
	snapshotDigests, err := retainReferenceChainDBSnapshots(plan)
	if err != nil {
		return result, err
	}
	snapshotInfo, err := referenceChainDBSnapshotInfoData(plan)
	if err != nil {
		return result, err
	}
	if err = writeExclusiveFile(
		filepath.Join(plan.Destination, "snapshot-info.json"),
		snapshotInfo,
		0o600,
	); err != nil {
		return result, err
	}

	result = referenceChainDBResult{
		Destination:      plan.Destination,
		SnapshotSHA256:   snapshotDigests,
		SnapshotInfoData: snapshotInfo,
	}
	if err = validateReferenceChainDB(plan, prefix, result); err != nil {
		return result, err
	}
	validationInputs := referenceChainDBProcessInputs(plan)
	for slot, digest := range snapshotDigests {
		validationInputs[filepath.Join(
			plan.Destination,
			"ledger",
			strconv.FormatUint(slot, 10),
		)] = digest
	}
	for _, name := range []string{
		"protocolMagicId",
		"clean",
		"snapshot-info.json",
	} {
		path := filepath.Join(plan.Destination, name)
		digest, digestErr := experiment.FileSHA256(path)
		if digestErr != nil {
			return result, digestErr
		}
		validationInputs[path] = digest
	}
	if err = runCheckedDBAnalyser(
		ctx,
		plan,
		"validate",
		referenceChainDBValidationArguments(plan),
		validationInputs,
		journal,
	); err != nil {
		return result, fmt.Errorf(
			"validating reference ChainDB ledger: %w",
			err,
		)
	}
	if err = validateReferenceChainDB(plan, prefix, result); err != nil {
		return result, err
	}
	return result, nil
}

func writeReferenceChainDBScaffold(
	plan referenceChainDBPlan,
) (string, []byte, error) {
	if err := writeExclusiveFile(
		filepath.Join(plan.Destination, "protocolMagicId"),
		[]byte(referenceChainDBNetworkMagic),
		0o600,
	); err != nil {
		return "", nil, err
	}
	if err := writeExclusiveFile(
		filepath.Join(plan.Destination, "clean"),
		nil,
		0o600,
	); err != nil {
		return "", nil, err
	}
	ledger := filepath.Join(plan.Destination, "ledger")
	if err := os.Mkdir(ledger, 0o700); err != nil {
		return "", nil, err
	}
	configData, err := referenceChainDBAnalyzerConfigData(plan)
	if err != nil {
		return "", nil, err
	}
	configPath := filepath.Join(
		ledger,
		strconv.FormatUint(plan.Role.LedgerSnapshotSlot, 10)+".config",
	)
	if err = writeExclusiveFile(configPath, configData, 0o600); err != nil {
		return "", nil, err
	}
	if plan.Precedent != nil {
		if err = copyAttestedReferenceChainDBFile(
			plan.Precedent.Path,
			referenceChainDBPrecedentPath(plan),
			plan.Precedent.SHA256,
		); err != nil {
			return "", nil, err
		}
	}
	return configPath, configData, nil
}

func referenceChainDBAnalyzerConfigData(
	plan referenceChainDBPlan,
) ([]byte, error) {
	data, err := json.MarshalIndent(referenceChainDBAnalyzerConfig{
		AlonzoGenesisFile:    plan.Genesis.Alonzo.Path,
		ByronGenesisFile:     plan.Genesis.Byron.Path,
		ShelleyGenesisFile:   plan.Genesis.Shelley.Path,
		ConwayGenesisFile:    plan.Genesis.Conway.Path,
		ShelleyGenesisHash:   referenceChainDBShelleyGenesisHash,
		RequiresNetworkMagic: "RequiresNoMagic",
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func referenceChainDBPrepareArguments(
	plan referenceChainDBPlan,
	configPath string,
) []string {
	arguments := []string{
		"--db", plan.Destination,
		"--store-ledger", strconv.FormatUint(plan.Role.LedgerSnapshotSlot, 10),
		"cardano",
		"--config", configPath,
	}
	if plan.Precedent != nil {
		arguments = append(
			arguments,
			"--only-immutable-db",
			"--analyse-from",
			strconv.FormatUint(plan.Precedent.Slot, 10),
		)
	}
	return arguments
}

func referenceChainDBValidationArguments(
	plan referenceChainDBPlan,
) []string {
	return []string{
		"--db", plan.Destination,
		"--only-immutable-db",
		"--analyse-from", strconv.FormatUint(plan.Role.LedgerSnapshotSlot, 10),
		"cardano",
		"--configByron", plan.Genesis.Byron.Path,
		"--configShelley", plan.Genesis.Shelley.Path,
		"--configAlonzo", plan.Genesis.Alonzo.Path,
	}
}

func referenceChainDBProcessInputs(
	plan referenceChainDBPlan,
) map[string]string {
	return map[string]string{
		plan.Genesis.Byron.Path:   plan.Genesis.Byron.SHA256,
		plan.Genesis.Shelley.Path: plan.Genesis.Shelley.SHA256,
		plan.Genesis.Alonzo.Path:  plan.Genesis.Alonzo.SHA256,
		plan.Genesis.Conway.Path:  plan.Genesis.Conway.SHA256,
	}
}

func referenceChainDBPrepareInputs(
	plan referenceChainDBPlan,
	configPath string,
	configData []byte,
) map[string]string {
	result := referenceChainDBProcessInputs(plan)
	configDigest := sha256.Sum256(configData)
	result[configPath] = hex.EncodeToString(configDigest[:])
	if plan.Precedent != nil {
		result[referenceChainDBPrecedentPath(plan)] = plan.Precedent.SHA256
	}
	return result
}

func referenceChainDBPrecedentPath(plan referenceChainDBPlan) string {
	return filepath.Join(
		plan.Destination,
		"ledger",
		strconv.FormatUint(plan.Precedent.Slot, 10)+"_db-analyser",
	)
}

func runCheckedDBAnalyser(
	ctx context.Context,
	plan referenceChainDBPlan,
	phase string,
	arguments []string,
	inputs map[string]string,
	journal *experiment.Journal,
) (retErr error) {
	spec := experiment.ProcessSpec{
		Name:           "reference-chaindb-" + plan.Role.Role + "-" + phase,
		Executable:     plan.Executable.Path,
		SHA256:         plan.Executable.SHA256,
		Arguments:      slices.Clone(arguments),
		Directory:      plan.WorkingDirectory,
		Environment:    slices.Clone(plan.Environment),
		StateDirectory: plan.Destination,
		InputFiles:     maps.Clone(inputs),
		Generation:     plan.Generation,
	}
	child, err := experiment.StartCommand(
		ctx,
		spec,
		plan.ArtifactDirectory,
		journal,
		nil,
	)
	if err != nil {
		return err
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			10*time.Second,
		)
		defer cancel()
		retErr = errors.Join(retErr, child.Stop(stopCtx))
	}()
	return child.Wait(ctx)
}

func retainReferenceChainDBSnapshots(
	plan referenceChainDBPlan,
) (map[uint64]string, error) {
	ledger := filepath.Join(plan.Destination, "ledger")
	entries, err := os.ReadDir(ledger)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), "_db-analyser") {
			continue
		}
		slotText := strings.TrimSuffix(entry.Name(), "_db-analyser")
		if _, err = strconv.ParseUint(slotText, 10, 64); err != nil ||
			entry.Type()&os.ModeSymlink != 0 || !entry.Type().IsRegular() {
			return nil, errors.New(
				"reference ChainDB analyzer produced an invalid snapshot",
			)
		}
		if err = os.Rename(
			filepath.Join(ledger, entry.Name()),
			filepath.Join(ledger, slotText),
		); err != nil {
			return nil, err
		}
	}
	entries, err = os.ReadDir(ledger)
	if err != nil {
		return nil, err
	}
	requested := plan.Role.LedgerSnapshotSlot
	terminal := plan.Role.CertifiedPrefix.Tip.Slot
	retained := map[uint64]bool{requested: true, terminal: true}
	found := make(map[uint64]bool, len(retained))
	for _, entry := range entries {
		path := filepath.Join(ledger, entry.Name())
		if strings.HasSuffix(entry.Name(), ".config") {
			if entry.Name() != strconv.FormatUint(requested, 10)+".config" {
				return nil, errors.New(
					"reference ChainDB ledger contains an unexpected configuration",
				)
			}
			if err = os.Remove(path); err != nil {
				return nil, err
			}
			continue
		}
		slot, parseErr := strconv.ParseUint(entry.Name(), 10, 64)
		if parseErr != nil || entry.Type()&os.ModeSymlink != 0 ||
			!entry.Type().IsRegular() {
			return nil, errors.New(
				"reference ChainDB ledger contains an unexpected analyzer output",
			)
		}
		if !retained[slot] {
			if err = os.Remove(path); err != nil {
				return nil, err
			}
			continue
		}
		found[slot] = true
	}
	if len(found) != len(retained) {
		return nil, errors.New(
			"reference ChainDB analyzer omitted a required retained snapshot",
		)
	}
	digests := make(map[uint64]string, len(retained))
	for slot := range retained {
		digest, digestErr := experiment.FileSHA256(filepath.Join(
			ledger,
			strconv.FormatUint(slot, 10),
		))
		if digestErr != nil {
			return nil, digestErr
		}
		digests[slot] = digest
	}
	return digests, nil
}

func referenceChainDBSnapshotInfoData(
	plan referenceChainDBPlan,
) ([]byte, error) {
	data, err := json.MarshalIndent(referenceChainDBSnapshotInfo{
		SnapshotSlot:       plan.Role.LedgerSnapshotSlot,
		FinalChunkNo:       fmt.Sprintf("%05d", plan.Role.MainnetChunk),
		ShelleyGenesisHash: referenceChainDBShelleyGenesisHash,
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func validateReferenceChainDB(
	plan referenceChainDBPlan,
	prefix *mithril.CertifiedImmutablePrefix,
	result referenceChainDBResult,
) error {
	expectedInfo, err := referenceChainDBSnapshotInfoData(plan)
	if err != nil {
		return err
	}
	if result.Destination != plan.Destination ||
		!slices.Equal(result.SnapshotInfoData, expectedInfo) {
		return errors.New("reference ChainDB result differs from its plan")
	}
	rootEntries, err := os.ReadDir(plan.Destination)
	if err != nil {
		return err
	}
	expectedRoot := map[string]bool{
		"immutable": true, "ledger": true, "protocolMagicId": true,
		"clean": true, "snapshot-info.json": true,
	}
	if len(rootEntries) != len(expectedRoot) {
		return errors.New("reference ChainDB root contains an unexpected entry")
	}
	for _, entry := range rootEntries {
		if !expectedRoot[entry.Name()] || entry.Type()&os.ModeSymlink != 0 {
			return errors.New(
				"reference ChainDB root contains an unexpected entry",
			)
		}
	}
	if err = requireExactFile(
		filepath.Join(plan.Destination, "protocolMagicId"),
		[]byte(referenceChainDBNetworkMagic),
	); err != nil {
		return err
	}
	if err = requireExactFile(
		filepath.Join(plan.Destination, "clean"),
		nil,
	); err != nil {
		return err
	}
	if err = requireExactFile(
		filepath.Join(plan.Destination, "snapshot-info.json"),
		result.SnapshotInfoData,
	); err != nil {
		return err
	}
	if err = validateReferenceChainDBImmutable(plan.Destination, prefix); err != nil {
		return err
	}
	ledgerEntries, err := os.ReadDir(filepath.Join(plan.Destination, "ledger"))
	if err != nil {
		return err
	}
	if len(ledgerEntries) != len(result.SnapshotSHA256) {
		return errors.New(
			"reference ChainDB ledger has extra retained snapshots",
		)
	}
	for _, entry := range ledgerEntries {
		slot, parseErr := strconv.ParseUint(entry.Name(), 10, 64)
		want, ok := result.SnapshotSHA256[slot]
		if parseErr != nil || !ok || entry.Type()&os.ModeSymlink != 0 ||
			!entry.Type().IsRegular() {
			return errors.New(
				"reference ChainDB ledger has an unexpected retained snapshot",
			)
		}
		got, hashErr := experiment.FileSHA256(filepath.Join(
			plan.Destination,
			"ledger",
			entry.Name(),
		))
		if hashErr != nil {
			return hashErr
		}
		if got != want {
			return errors.New("reference ChainDB retained snapshot changed")
		}
	}
	return nil
}

func validateReferenceChainDBImmutable(
	destination string,
	prefix *mithril.CertifiedImmutablePrefix,
) error {
	entries, err := os.ReadDir(filepath.Join(destination, "immutable"))
	if err != nil {
		return err
	}
	if len(entries) != len(prefix.Digests) {
		return errors.New("reference ChainDB immutable prefix is incomplete")
	}
	for _, entry := range entries {
		want, ok := prefix.Digests[entry.Name()]
		if !ok || entry.Type()&os.ModeSymlink != 0 ||
			!entry.Type().IsRegular() {
			return errors.New(
				"reference ChainDB immutable prefix contains an unexpected file",
			)
		}
		got, hashErr := experiment.FileSHA256(filepath.Join(
			destination,
			"immutable",
			entry.Name(),
		))
		if hashErr != nil {
			return hashErr
		}
		if got != want {
			return errors.New(
				"reference ChainDB immutable prefix digest mismatch",
			)
		}
	}
	return nil
}

func writeExclusiveFile(path string, data []byte, mode os.FileMode) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	return errors.Join(writeErr, file.Sync(), file.Close())
}

func requireExactFile(path string, expected []byte) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return errors.New("reference ChainDB file is not regular")
	}
	observed, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !slices.Equal(observed, expected) {
		return errors.New("reference ChainDB file differs from its exact bytes")
	}
	return nil
}

func copyAttestedReferenceChainDBFile(source, destination, want string) error {
	sourceInfo, err := os.Lstat(source)
	if err != nil {
		return err
	}
	if sourceInfo.Mode()&os.ModeSymlink != 0 || !sourceInfo.Mode().IsRegular() {
		return errors.New("reference ChainDB input is not a regular file")
	}
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	openedInfo, err := input.Stat()
	if err != nil || !os.SameFile(sourceInfo, openedInfo) {
		return errors.Join(
			errors.New("reference ChainDB input changed before copy"),
			err,
			input.Close(),
		)
	}
	output, err := os.OpenFile(
		destination,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0o600,
	)
	if err != nil {
		return errors.Join(err, input.Close())
	}
	hash := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(output, hash), input)
	err = errors.Join(copyErr, output.Sync(), output.Close(), input.Close())
	if err != nil {
		_ = os.Remove(destination)
		return err
	}
	if hex.EncodeToString(hash.Sum(nil)) != want {
		return errors.Join(
			errors.New("reference ChainDB copied input digest mismatch"),
			os.Remove(destination),
		)
	}
	return nil
}

func removeOwnedReferenceChainDB(path string, identity os.FileInfo) error {
	current, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.Mode()&os.ModeSymlink != 0 || !os.SameFile(current, identity) {
		return errors.New(
			"refusing to remove a substituted reference ChainDB destination",
		)
	}
	return os.RemoveAll(path)
}
