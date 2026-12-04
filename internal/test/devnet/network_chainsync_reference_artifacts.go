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
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	mithrilidentity "github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"golang.org/x/sys/unix"
)

var referenceArtifactProcessNames = []string{
	"reference-tracer",
	referenceNodeServerName,
	referenceNodeExplorerName,
}

type referenceArtifactLogRecord struct {
	Source         string
	Generation     uint64
	SourceSequence uint64
	File           string
	Line           uint64
	UTC            *time.Time
	Namespace      string
	Severity       string
	Thread         string
	Host           string
	Data           json.RawMessage
	Raw            json.RawMessage
}

type completedReferenceArtifacts struct {
	Profile     string
	Tracer      referenceTracerArtifact
	Nodes       referenceNodeLifecycleArtifact
	Files       uint64
	LogFiles    uint64
	LogRecords  uint64
	LedgerFiles uint64
}

type referenceArtifactProcessStart struct {
	Identity experiment.ProcessIdentity `json:"identity"`
	Spec     experiment.ProcessSpec     `json:"spec"`
	sequence uint64
}

type referenceArtifactProcessStop struct {
	Identity          experiment.ProcessIdentity `json:"identity"`
	Error             string                     `json:"error"`
	ExitedAt          time.Time                  `json:"exited_at"`
	CapturedAt        time.Time                  `json:"captured_at"`
	ExitedElapsedNS   int64                      `json:"exited_elapsed_ns"`
	CapturedElapsedNS int64                      `json:"captured_elapsed_ns"`
	sequence          uint64
	session           uint64
}

type referenceArtifactStreamFinal struct {
	artifact experiment.RawArtifact
	sequence uint64
	session  uint64
}

type referenceArtifactSelectedChain struct {
	data       referenceArtifactSelectedChainData
	record     experiment.Record
	occurrence uint64
}

type referenceArtifactSelectedChainData struct {
	Header    ObservedHeader     `json:"header"`
	Tip       ChainTip           `json:"tip"`
	BlockType uint               `json:"block_type"`
	BlockCBOR []byte             `json:"block_cbor"`
	Endpoint  string             `json:"endpoint"`
	Peer      *ChainPeerIdentity `json:"peer"`
}

type referenceArtifactTargetBoundary struct {
	data   referenceNodeTargetBoundary
	record experiment.Record
}

type referenceArtifactJournal struct {
	starts           map[string]referenceArtifactProcessStart
	stops            map[string]referenceArtifactProcessStop
	streams          map[string]referenceArtifactStreamFinal
	nodes            referenceNodeLifecycleArtifact
	tracer           referenceTracerArtifact
	nodesSequence    uint64
	tracerSequence   uint64
	nodesGeneration  uint64
	tracerGeneration uint64
	selectedChain    []referenceArtifactSelectedChain
	chainOccurrence  uint64
	targetBoundary   referenceArtifactTargetBoundary
}

// readCompletedReferenceArtifacts reduces only a receipt-backed trial. It then
// reopens every managed reference output and verifies its sealed byte identity.
// Log visitor effects remain provisional until the function returns success.
func readCompletedReferenceArtifacts(
	directory string,
	visit func(referenceArtifactLogRecord) error,
) (*completedReferenceArtifacts, error) {
	journal := referenceArtifactJournal{
		starts:  make(map[string]referenceArtifactProcessStart),
		stops:   make(map[string]referenceArtifactProcessStop),
		streams: make(map[string]referenceArtifactStreamFinal),
	}
	if err := experiment.ReadCompletedTrial(
		directory,
		journal.observe,
	); err != nil {
		return nil, err
	}
	rootPath, err := referenceArtifactRoot(directory)
	if err != nil {
		return nil, err
	}
	if err = journal.validate(rootPath); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, err
	}
	verifier := referenceArtifactVerifier{
		path:       rootPath,
		root:       root,
		identities: make(map[[2]uint64]string),
	}
	defer func() { _ = root.Close() }()
	result := &completedReferenceArtifacts{
		Profile: journal.nodes.Profile,
		Tracer:  journal.tracer,
		Nodes:   journal.nodes,
	}
	if err = verifier.verifyStreams(&journal); err != nil {
		return nil, err
	}
	if err = experiment.ReadCompletedStreams(directory, nil); err != nil {
		return nil, err
	}
	if err = verifier.verifyRole(
		referenceNodeServerName,
		journal.nodes.ChainDBServer,
		result,
	); err != nil {
		return nil, err
	}
	if err = verifier.verifyRole(
		referenceNodeExplorerName,
		journal.nodes.Explorer,
		result,
	); err != nil {
		return nil, err
	}
	if err = verifier.verifyTracerLogs(journal.tracer, result, visit); err != nil {
		return nil, err
	}
	result.Files = verifier.files
	return result, nil
}

func (j *referenceArtifactJournal) observe(row experiment.Record) error {
	if row.Source == referenceNodeExplorerName+".selected_chain" {
		switch row.Kind {
		case "chain.intersect", "chain.roll_backward":
			j.chainOccurrence++
		case "chain.roll_forward":
			j.chainOccurrence++
			var data referenceArtifactSelectedChainData
			if err := decodeReferenceArtifact(row.Data, &data); err != nil {
				return err
			}
			if len(data.Header.Hash) != sha256.Size || len(data.BlockCBOR) == 0 ||
				data.Endpoint == "" || data.Peer == nil {
				return errors.New(
					"reference selected-chain target record is incomplete",
				)
			}
			j.selectedChain = append(
				j.selectedChain,
				referenceArtifactSelectedChain{
					data: data, record: row,
					occurrence: j.chainOccurrence,
				},
			)
		case referenceNodeTargetBoundaryKind:
			if j.targetBoundary.record.Sequence != 0 {
				return errors.New(
					"duplicate reference selected-chain target boundary",
				)
			}
			var boundary referenceNodeTargetBoundary
			if err := decodeReferenceArtifact(row.Data, &boundary); err != nil {
				return err
			}
			j.targetBoundary = referenceArtifactTargetBoundary{
				data: boundary, record: row,
			}
		}
	}
	if row.Kind == "process.start" && referenceArtifactProcess(row.Source) {
		if _, exists := j.starts[row.Source]; exists {
			return errors.New("duplicate managed reference process start")
		}
		var start referenceArtifactProcessStart
		if err := decodeReferenceArtifact(row.Data, &start); err != nil {
			return err
		}
		if start.Spec.Name != row.Source ||
			start.Spec.Generation != row.Session {
			return errors.New(
				"managed reference process start has the wrong source or generation",
			)
		}
		start.sequence = row.Sequence
		j.starts[row.Source] = start
		return nil
	}
	if row.Kind == "process.stop" && referenceArtifactProcess(row.Source) {
		if _, exists := j.stops[row.Source]; exists {
			return errors.New("duplicate managed reference process stop")
		}
		var stop referenceArtifactProcessStop
		if err := decodeReferenceArtifact(row.Data, &stop); err != nil {
			return err
		}
		stop.sequence = row.Sequence
		stop.session = row.Session
		j.stops[row.Source] = stop
		return nil
	}
	if row.Kind == "stream.final" {
		process, stream, ok := referenceArtifactStream(row.Source)
		if !ok {
			return nil
		}
		key := process + "." + stream
		if _, exists := j.streams[key]; exists {
			return errors.New("duplicate managed reference stream final")
		}
		var artifact experiment.RawArtifact
		if err := decodeReferenceArtifact(row.Data, &artifact); err != nil {
			return err
		}
		j.streams[key] = referenceArtifactStreamFinal{
			artifact: artifact,
			sequence: row.Sequence,
			session:  row.Session,
		}
		return nil
	}
	switch row.Kind {
	case "reference.nodes.final":
		if j.nodesSequence != 0 {
			return errors.New("duplicate reference node final")
		}
		if row.Source != "reference-nodes" || row.Session == 0 {
			return errors.New(
				"reference node final has the wrong source or generation",
			)
		}
		if err := decodeReferenceArtifact(row.Data, &j.nodes); err != nil {
			return err
		}
		j.nodesSequence = row.Sequence
		j.nodesGeneration = row.Session
	case "reference.tracer.final":
		if j.tracerSequence != 0 {
			return errors.New("duplicate reference tracer final")
		}
		if j.nodesSequence == 0 || row.Source != "reference-tracer" ||
			row.Session == 0 {
			return errors.New(
				"reference tracer final precedes the reference node final",
			)
		}
		if err := decodeReferenceArtifact(row.Data, &j.tracer); err != nil {
			return err
		}
		j.tracerSequence = row.Sequence
		j.tracerGeneration = row.Session
	}
	return nil
}

func (j *referenceArtifactJournal) validate(root string) error {
	if j.nodesSequence == 0 || j.tracerSequence == 0 ||
		j.nodesSequence >= j.tracerSequence || !j.nodes.Complete ||
		j.nodes.Error != "" || !j.tracer.Complete || j.tracer.Error != "" ||
		j.nodes.Profile == "" || j.nodes.Profile != j.tracer.Profile {
		return errors.New(
			"managed reference lifecycle finals are incomplete or reordered",
		)
	}
	roles := map[string]referenceNodeRoleArtifact{
		referenceNodeServerName:   j.nodes.ChainDBServer,
		referenceNodeExplorerName: j.nodes.Explorer,
	}
	for _, name := range referenceArtifactProcessNames {
		start, started := j.starts[name]
		stop, stopped := j.stops[name]
		if !started || !stopped || stop.Error != "" ||
			stop.session != start.Spec.Generation ||
			stop.sequence <= start.sequence ||
			stop.ExitedAt.IsZero() || stop.CapturedAt.Before(stop.ExitedAt) ||
			stop.ExitedElapsedNS < 0 ||
			stop.CapturedElapsedNS < stop.ExitedElapsedNS ||
			!reflect.DeepEqual(start.Identity, stop.Identity) {
			return errors.New(
				"managed reference process lifecycle is incomplete",
			)
		}
		if err := validateReferenceArtifactProcess(root, name, start); err != nil {
			return err
		}
		generation := j.tracerGeneration
		identity := j.tracer.Identity
		finalSequence := j.tracerSequence
		if role, ok := roles[name]; ok {
			generation = j.nodesGeneration
			identity = role.Process
			finalSequence = j.nodesSequence
			if !slices.Equal(role.Arguments, start.Spec.Arguments) ||
				!reflect.DeepEqual(role.InputFiles, start.Spec.InputFiles) ||
				role.Database != start.Spec.StateDirectory {
				return errors.New(
					"reference node final differs from its process declaration",
				)
			}
		}
		if start.Spec.Generation != generation ||
			!reflect.DeepEqual(start.Identity, identity) ||
			stop.sequence >= finalSequence {
			return errors.New(
				"managed reference final has the wrong process generation",
			)
		}
		for _, stream := range []string{"stdout", "stderr"} {
			final, ok := j.streams[name+"."+stream]
			if !ok || final.session != start.Spec.Generation ||
				final.sequence <= start.sequence ||
				final.sequence >= stop.sequence {
				return errors.New(
					"managed reference stream final is incomplete or reordered",
				)
			}
			var declared experiment.RawArtifact
			if name == "reference-tracer" {
				declared = j.tracer.Stdout
				if stream == "stderr" {
					declared = j.tracer.Stderr
				}
			} else {
				declared = roles[name].Stdout
				if stream == "stderr" {
					declared = roles[name].Stderr
				}
			}
			if declared != final.artifact {
				return errors.New(
					"managed reference stream differs from its lifecycle final",
				)
			}
		}
	}
	if j.nodes.ChainDBServer.Role !=
		experiment.IOProfileChainSyncRoleChainDBServer ||
		j.nodes.Explorer.Role != experiment.IOProfileChainSyncRoleExplorer ||
		j.nodes.ChainDBServer.PreparedRole.Role !=
			experiment.IOProfileChainSyncRoleChainDBServer ||
		j.nodes.Explorer.PreparedRole.Role !=
			experiment.IOProfileChainSyncRoleExplorer {
		return errors.New("reference node finals have the wrong semantic roles")
	}
	if err := validateCompletedReferenceFinals(j); err != nil {
		return err
	}
	logs := j.tracer.Logs
	if len(logs) != 2 || logs[0].Name != referenceNodeExplorerName ||
		logs[1].Name != referenceNodeServerName {
		return errors.New(
			"reference tracer log directories are incomplete or reordered",
		)
	}
	for _, log := range logs {
		role := roles[log.Name]
		start := j.starts[log.Name]
		if log.Generation != start.Spec.Generation ||
			!reflect.DeepEqual(log.Node, role.Process) ||
			!reflect.DeepEqual(log.Node, start.Identity) {
			return errors.New(
				"reference tracer log has the wrong node source mapping",
			)
		}
	}
	return nil
}

func validateReferenceArtifactProcess(
	root string,
	name string,
	start referenceArtifactProcessStart,
) error {
	if err := start.Spec.ValidateDeclaration(); err != nil {
		return err
	}
	id := start.Identity
	if id.PID <= 0 || id.Attestation != "running-image" || id.BootID == "" ||
		id.StartTicks == 0 || !filepath.IsAbs(id.Executable) ||
		!referenceArtifactDigest(id.SHA256) || len(id.Arguments) == 0 ||
		!filepath.IsAbs(id.WorkingDirectory) || id.NetworkNamespace == "" ||
		id.TimeNamespace == "" ||
		id.ExecutableDevice == 0 || id.ExecutableInode == 0 ||
		id.SHA256 != start.Spec.SHA256 ||
		!slices.Equal(id.Arguments[1:], start.Spec.Arguments) {
		return errors.New("managed reference process identity is incomplete")
	}
	directory := filepath.Join(root, name)
	if name == "reference-tracer" {
		directory = filepath.Join(root, "tracer")
	}
	if filepath.Clean(start.Spec.Directory) != directory ||
		filepath.Clean(id.WorkingDirectory) != directory ||
		!referenceArtifactWithin(root, start.Spec.Executable) ||
		!referenceArtifactWithin(root, start.Spec.StateDirectory) {
		return errors.New(
			"managed reference process is outside the common trial root",
		)
	}
	for path := range start.Spec.InputFiles {
		if !referenceArtifactWithin(root, path) {
			return errors.New(
				"managed reference process input is outside the common trial root",
			)
		}
	}
	return nil
}

func validateCompletedReferenceFinals(j *referenceArtifactJournal) error {
	reference := referenceChainSyncProfile(j.nodes.Profile)
	if reference == nil || !j.tracer.OwnerTerminated {
		return errors.New("managed reference final success state is incomplete")
	}
	if err := validateCompletedReferenceRole(
		j.nodes.ChainDBServer,
		reference.ChainDBServer,
		false,
		reference.ChainDBServer.CertifiedPrefix.Tip,
		j,
	); err != nil {
		return err
	}
	return validateCompletedReferenceRole(
		j.nodes.Explorer,
		reference.Explorer,
		true,
		reference.ChainDBServer.CertifiedPrefix.Tip,
		j,
	)
}

func validateCompletedReferenceRole(
	role referenceNodeRoleArtifact,
	expected experiment.IOProfileChainSyncRole,
	natural bool,
	target mithrilidentity.Point,
	journal *referenceArtifactJournal,
) error {
	if role.PreparedRole != expected || !role.Ready ||
		role.NaturalTargetTermination != natural || role.OwnerTerminated == natural ||
		role.Configuration.SHA256 != role.InputFiles[role.Configuration.Path] ||
		role.Topology.SHA256 != role.InputFiles[role.Topology.Path] ||
		role.Socket != filepath.Join(
			role.Process.WorkingDirectory,
			"node.socket",
		) {
		return errors.New(
			"reference node role final success state is incomplete",
		)
	}
	preparedSlots := []uint64{
		expected.LedgerSnapshotSlot,
		expected.CertifiedPrefix.Tip.Slot,
	}
	slices.Sort(preparedSlots)
	preparedSlots = slices.Compact(preparedSlots)
	if len(role.PreparedLedgerSnapshots) != len(preparedSlots) {
		return errors.New(
			"reference node role has the wrong prepared ledger snapshot slots",
		)
	}
	for index, artifact := range role.PreparedLedgerSnapshots {
		if artifact.Source != "prepared" ||
			artifact.Slot != preparedSlots[index] {
			return errors.New(
				"reference node role has the wrong prepared ledger snapshot slots",
			)
		}
	}
	if !natural {
		if !role.ExitedAt.IsZero() || role.ExitedMonotonicNS != 0 ||
			!reflect.DeepEqual(role.Target, referenceNodeTargetEvidence{}) {
			return errors.New(
				"reference ChainDB server has explorer completion state",
			)
		}
		return nil
	}
	start := journal.starts[referenceNodeExplorerName]
	stop := journal.stops[referenceNodeExplorerName]
	evidence := role.Target
	if role.ExitedAt.IsZero() || !role.ExitedAt.Equal(stop.ExitedAt) ||
		evidence.Source != "node-to-client" || evidence.Endpoint != role.Socket ||
		evidence.Session == 0 || evidence.Occurrence == 0 ||
		evidence.Point != target || evidence.ObservedAt.IsZero() ||
		evidence.ObservedAt.After(role.ExitedAt) {
		return errors.New(
			"reference explorer final lacks exact target evidence or exact process exit",
		)
	}
	if evidence.ObservedMonotonicNS < 0 || role.ExitedMonotonicNS < 0 ||
		evidence.ObservedMonotonicNS > role.ExitedMonotonicNS {
		return errors.New(
			"reference explorer target evidence has invalid monotonic ordering",
		)
	}
	if evidence.ProcessGeneration != start.Spec.Generation ||
		evidence.PeerCredentials.PID != evidence.Process.PID ||
		!reflect.DeepEqual(evidence.Process, role.Process) ||
		!reflect.DeepEqual(evidence.Process, start.Identity) {
		return errors.New(
			"reference explorer target evidence has the wrong process identity",
		)
	}
	if !validReferenceEvidenceIdentity(evidence.Controller) ||
		evidence.Controller.BootID != evidence.Process.BootID ||
		evidence.Controller.NetworkNamespace != evidence.Process.NetworkNamespace ||
		evidence.Controller.TimeNamespace != evidence.Process.TimeNamespace {
		return errors.New(
			"reference explorer target evidence has the wrong controller identity",
		)
	}
	if _, _, err := evidence.HostClock.OffsetBounds(); err != nil ||
		evidence.Clock.At.IsZero() || evidence.Clock.Error != "" ||
		!evidence.Clock.Synchronized || evidence.Clock.UncertaintyNS < 0 ||
		evidence.Clock.Status&(unix.STA_UNSYNC|unix.STA_CLOCKERR) != 0 ||
		evidence.HostClock.WallUTC.Before(evidence.ObservedAt) ||
		evidence.Clock.At.Before(evidence.HostClock.WallUTC) {
		return errors.Join(
			errors.New(
				"reference explorer target evidence lacks clock qualification",
			),
			err,
		)
	}
	matches := 0
	var targetRecord experiment.Record
	for _, selected := range journal.selectedChain {
		hash := hex.EncodeToString(selected.data.Header.Hash)
		if selected.record.Session != evidence.Session ||
			selected.occurrence != evidence.Occurrence ||
			selected.record.Occurrence != evidence.ObservedAt ||
			selected.data.Header.Slot != evidence.Point.Slot ||
			hash != evidence.Point.Hash ||
			selected.data.Endpoint != evidence.Endpoint ||
			!reflect.DeepEqual(selected.data.Peer.Process, evidence.Process) ||
			selected.data.Peer.Credentials != evidence.PeerCredentials {
			continue
		}
		if selected.record.At.Before(selected.record.Occurrence) ||
			selected.record.ElapsedNS < 0 ||
			selected.record.Sequence >= journal.nodesSequence ||
			selected.record.Sequence >= stop.sequence ||
			selected.record.Occurrence.After(stop.ExitedAt) {
			return errors.New(
				"reference selected-chain target evidence is reordered",
			)
		}
		matches++
		targetRecord = selected.record
	}
	if matches != 1 {
		return errors.New(
			"reference explorer final lacks its exact selected-chain target record",
		)
	}
	boundary := journal.targetBoundary
	if boundary.record.Sequence == 0 ||
		boundary.record.Session != evidence.Session ||
		boundary.record.Occurrence.IsZero() ||
		!boundary.record.Occurrence.Equal(role.ExitedAt) ||
		!boundary.data.ExitedAt.Equal(role.ExitedAt) ||
		boundary.data.ExitedMonotonicNS != role.ExitedMonotonicNS ||
		!reflect.DeepEqual(boundary.data.Evidence, evidence) {
		return errors.New(
			"reference explorer final differs from its selected-chain target boundary",
		)
	}
	if boundary.record.Sequence <= targetRecord.Sequence ||
		boundary.record.Sequence >= stop.sequence ||
		boundary.record.Sequence >= journal.nodesSequence ||
		boundary.record.ElapsedNS < targetRecord.ElapsedNS {
		return errors.New(
			"reference selected-chain target boundary is reordered",
		)
	}
	return nil
}

func validReferenceEvidenceIdentity(identity experiment.ProcessIdentity) bool {
	return identity.PID > 0 && identity.Attestation == "running-image" &&
		identity.BootID != "" && identity.StartTicks > 0 &&
		filepath.IsAbs(identity.Executable) &&
		referenceArtifactDigest(identity.SHA256) && len(identity.Arguments) > 0 &&
		filepath.IsAbs(identity.WorkingDirectory) &&
		identity.NetworkNamespace != "" && identity.TimeNamespace != "" &&
		identity.ExecutableDevice != 0 && identity.ExecutableInode != 0
}

func (v *referenceArtifactVerifier) verifyStreams(
	journal *referenceArtifactJournal,
) error {
	expected := make(map[string]bool, len(journal.streams))
	for _, name := range referenceArtifactProcessNames {
		generation := journal.starts[name].Spec.Generation
		for _, stream := range []string{"stdout", "stderr"} {
			artifact := journal.streams[name+"."+stream].artifact
			want := fmt.Sprintf("%s.%d.%s.raw.gz", name, generation, stream)
			if artifact.Artifact != want || !artifact.Complete ||
				artifact.Error != "" || artifact.Compression != "gzip" ||
				artifact.Bytes < 0 || artifact.StoredBytes <= 0 ||
				!referenceArtifactDigest(artifact.SHA256) ||
				!referenceArtifactDigest(
					artifact.StoredSHA256,
				) || expected[want] {
				return errors.New("invalid managed reference stream artifact")
			}
			expected[want] = true
			if err := v.verifyFile(
				filepath.Join(v.path, want),
				artifact.StoredBytes,
				artifact.StoredSHA256,
			); err != nil {
				return err
			}
		}
	}
	directory, err := v.root.Open(".")
	if err != nil {
		return err
	}
	entries, readErr := directory.ReadDir(-1)
	err = errors.Join(readErr, directory.Close())
	if err != nil {
		return err
	}
	for _, entry := range entries {
		managed := false
		for _, name := range referenceArtifactProcessNames {
			managed = managed || strings.HasPrefix(entry.Name(), name+".")
		}
		if managed && strings.HasSuffix(entry.Name(), ".raw.gz") &&
			!expected[entry.Name()] {
			return errors.New(
				"managed reference stream directory has an extra artifact",
			)
		}
	}
	return nil
}

func (v *referenceArtifactVerifier) verifyRole(
	name string,
	role referenceNodeRoleArtifact,
	result *completedReferenceArtifacts,
) error {
	directory := filepath.Join(v.path, name)
	database := filepath.Join(directory, "db")
	if role.Database != database ||
		role.Process.WorkingDirectory != directory ||
		role.GCStats.Path != filepath.Join(directory, "cardano-node.gcstats") ||
		!referenceArtifactWithin(v.path, role.Configuration.Path) ||
		!referenceArtifactWithin(v.path, role.Topology.Path) {
		return errors.New(
			"reference node artifact is outside its exact role directory",
		)
	}
	if err := v.verifyFile(
		role.GCStats.Path,
		role.GCStats.Bytes,
		role.GCStats.SHA256,
	); err != nil {
		return err
	}
	snapshotInfo, err := referenceChainDBSnapshotInfoData(referenceChainDBPlan{
		Role: role.PreparedRole,
	})
	if err != nil {
		return err
	}
	digest := sha256.Sum256(snapshotInfo)
	expectedSnapshotInfoSHA256 := hex.EncodeToString(digest[:])
	if role.SnapshotInfoSHA256 != expectedSnapshotInfoSHA256 {
		return errors.New(
			"reference node snapshot information differs from its prepared role",
		)
	}
	if err := v.verifyFile(
		filepath.Join(database, "snapshot-info.json"),
		int64(len(snapshotInfo)),
		expectedSnapshotInfoSHA256,
	); err != nil {
		return err
	}
	expected := make(map[string]bool)
	lastSlot := uint64(0)
	for index, group := range [][]referenceNodeLedgerArtifact{
		role.PreparedLedgerSnapshots,
		role.RuntimeLedger,
	} {
		source := "prepared"
		if index == 1 {
			source = "runtime"
		}
		lastSlot = 0
		for itemIndex, artifact := range group {
			path := filepath.Join(
				database,
				"ledger",
				strconv.FormatUint(artifact.Slot, 10),
			)
			if artifact.Source != source || artifact.Path != path ||
				(itemIndex > 0 && artifact.Slot <= lastSlot) || expected[path] {
				return errors.New(
					"reference node ledger artifacts are duplicated or reordered",
				)
			}
			expected[path] = true
			lastSlot = artifact.Slot
			if err := v.verifyFile(
				artifact.Path,
				artifact.Bytes,
				artifact.SHA256,
			); err != nil {
				return err
			}
			result.LedgerFiles++
		}
	}
	if len(role.PreparedLedgerSnapshots) == 0 ||
		(name == referenceNodeExplorerName && len(role.RuntimeLedger) == 0) {
		return errors.New("reference node ledger artifacts are incomplete")
	}
	ledger, err := v.root.Open(
		filepath.ToSlash(filepath.Join(name, "db", "ledger")),
	)
	if err != nil {
		return err
	}
	entries, readErr := ledger.ReadDir(-1)
	err = errors.Join(readErr, ledger.Close())
	if err != nil {
		return err
	}
	if len(entries) != len(expected) {
		return errors.New(
			"reference node ledger has extra or missing artifacts",
		)
	}
	for _, entry := range entries {
		path := filepath.Join(database, "ledger", entry.Name())
		if !expected[path] || entry.Type()&os.ModeSymlink != 0 ||
			!entry.Type().IsRegular() {
			return errors.New(
				"reference node ledger has an unexpected artifact",
			)
		}
	}
	return nil
}

func (v *referenceArtifactVerifier) verifyTracerLogs(
	tracer referenceTracerArtifact,
	result *completedReferenceArtifacts,
	visit func(referenceArtifactLogRecord) error,
) error {
	tracerRoot := filepath.Join(v.path, "tracer")
	directory, err := v.root.Open("tracer")
	if err != nil {
		return err
	}
	entries, readErr := directory.ReadDir(-1)
	err = errors.Join(readErr, directory.Close())
	if err != nil {
		return err
	}
	if len(entries) != len(tracer.Logs) {
		return errors.New(
			"reference tracer root has extra or missing artifacts",
		)
	}
	for index, log := range tracer.Logs {
		if index > 0 && log.Name <= tracer.Logs[index-1].Name {
			return errors.New("reference tracer log directories are reordered")
		}
		found := false
		for _, entry := range entries {
			if entry.Name() == log.Name && entry.IsDir() {
				found = true
				break
			}
		}
		if !found {
			return errors.New("reference tracer log directory is missing")
		}
		if err = v.verifyTracerLogDirectory(
			tracerRoot,
			log,
			result,
			visit,
		); err != nil {
			return err
		}
	}
	return nil
}

func (v *referenceArtifactVerifier) verifyTracerLogDirectory(
	tracerRoot string,
	log referenceTracerLogDirectoryArtifact,
	result *completedReferenceArtifacts,
	visit func(referenceArtifactLogRecord) error,
) error {
	if log.Name == "" || log.Name != filepath.Base(log.Name) ||
		log.Generation == 0 || len(log.Files) == 0 {
		return errors.New("reference tracer log directory final is incomplete")
	}
	relativeDirectory := filepath.ToSlash(filepath.Join("tracer", log.Name))
	directory, err := v.root.Open(relativeDirectory)
	if err != nil {
		return err
	}
	entries, readErr := directory.ReadDir(-1)
	err = errors.Join(readErr, directory.Close())
	if err != nil {
		return err
	}
	if len(entries) != len(log.Files)+1 {
		return errors.New(
			"reference tracer log directory has extra or missing files",
		)
	}
	expected := make(map[string]bool, len(log.Files))
	var sourceSequence uint64
	for index, artifact := range log.Files {
		if !referenceTracerLogName.MatchString(artifact.Path) ||
			(index > 0 && artifact.Path <= log.Files[index-1].Path) ||
			expected[artifact.Path] {
			return errors.New(
				"reference tracer rotations are duplicated or reordered",
			)
		}
		expected[artifact.Path] = true
		path := filepath.Join(tracerRoot, log.Name, artifact.Path)
		records, scanErr := v.verifyLogFile(
			path,
			artifact,
			log.Name,
			log.Generation,
			&sourceSequence,
			visit,
		)
		if scanErr != nil {
			return scanErr
		}
		if records != artifact.Records ||
			(records == 0 && artifact.Path != log.CurrentTarget) {
			return errors.New(
				"reference tracer log record count differs from its final",
			)
		}
		result.LogRecords += records
		result.LogFiles++
	}
	if !expected[log.CurrentTarget] {
		return errors.New(
			"reference tracer current target is not a sealed rotation",
		)
	}
	linkName := filepath.ToSlash(filepath.Join("tracer", log.Name, "node.json"))
	info, err := v.root.Lstat(linkName)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		return errors.Join(
			errors.New("reference tracer current link is missing"),
			err,
		)
	}
	target, err := v.root.Readlink(linkName)
	wantTarget := filepath.Join(tracerRoot, log.Name, log.CurrentTarget)
	if err != nil || target != wantTarget {
		return errors.Join(
			errors.New("reference tracer current link target changed"),
			err,
		)
	}
	linked, err := v.root.Lstat(linkName)
	current, currentErr := v.root.Lstat(filepath.ToSlash(filepath.Join(
		"tracer",
		log.Name,
		log.CurrentTarget,
	)))
	if err != nil || currentErr != nil || !os.SameFile(info, linked) ||
		!current.Mode().IsRegular() {
		return errors.Join(
			errors.New("reference tracer current link or sealed file changed"),
			err,
			currentErr,
		)
	}
	for _, entry := range entries {
		if entry.Name() == "node.json" {
			continue
		}
		if !expected[entry.Name()] || entry.Type()&os.ModeSymlink != 0 ||
			!entry.Type().IsRegular() {
			return errors.New(
				"reference tracer log directory has an unexpected file",
			)
		}
	}
	return nil
}

func (v *referenceArtifactVerifier) verifyLogFile(
	path string,
	artifact referenceTracerLogFileArtifact,
	source string,
	generation uint64,
	sourceSequence *uint64,
	visit func(referenceArtifactLogRecord) error,
) (uint64, error) {
	relative, err := v.relative(path)
	if err != nil {
		return 0, err
	}
	before, err := v.regular(relative, artifact.Bytes)
	if err != nil {
		return 0, err
	}
	file, err := v.root.Open(relative)
	if err != nil {
		return 0, err
	}
	digest := sha256.New()
	scanner := bufio.NewScanner(io.TeeReader(file, digest))
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	var records uint64
	var line uint64
	for scanner.Scan() {
		line++
		raw := append([]byte(nil), scanner.Bytes()...)
		if len(strings.TrimSpace(string(raw))) == 0 {
			continue
		}
		record, err := decodeReferenceArtifactLogRecord(raw, source)
		if err != nil {
			_ = file.Close()
			return 0, err
		}
		records++
		*sourceSequence = *sourceSequence + 1
		record.Source = source
		record.Generation = generation
		record.SourceSequence = *sourceSequence
		record.File = artifact.Path
		record.Line = line
		if visit != nil {
			if err = visit(record); err != nil {
				_ = file.Close()
				return 0, err
			}
		}
	}
	scanErr := scanner.Err()
	after, statErr := file.Stat()
	closeErr := file.Close()
	current, currentErr := v.root.Lstat(relative)
	if err = errors.Join(scanErr, statErr, closeErr, currentErr); err != nil {
		return 0, err
	}
	if after == nil || current == nil {
		return 0, errors.New(
			"reference tracer log metadata is unavailable",
		)
	}
	if !os.SameFile(before, after) || !os.SameFile(after, current) ||
		before.Size() != after.Size() || before.ModTime() != after.ModTime() ||
		hex.EncodeToString(digest.Sum(nil)) != artifact.SHA256 {
		return 0, errors.New(
			"reference tracer log changed after trial completion",
		)
	}
	if err = v.recordIdentity(path, after); err != nil {
		return 0, err
	}
	v.files++
	return records, nil
}

func decodeReferenceArtifactLogRecord(
	raw []byte,
	source string,
) (referenceArtifactLogRecord, error) {
	var result referenceArtifactLogRecord
	if !json.Valid(raw) {
		return result, errors.New(
			"reference tracer log contains malformed JSON",
		)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return result, errors.Join(
			errors.New("reference tracer log record is not an object"),
			err,
		)
	}
	value, exists := fields["at"]
	if !exists {
		return result, errors.New("reference tracer log lacks its source clock")
	}
	var text string
	if err := json.Unmarshal(value, &text); err != nil {
		return result, errors.New(
			"reference tracer source clock is not a string",
		)
	}
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil || at.IsZero() {
		return result, errors.Join(
			errors.New("reference tracer source clock is invalid"),
			err,
		)
	}
	result.UTC = &at
	fieldsToCheck := []struct {
		name   string
		target *string
	}{
		{"ns", &result.Namespace},
		{"sev", &result.Severity},
		{"thread", &result.Thread},
		{"host", &result.Host},
	}
	for _, field := range fieldsToCheck {
		value, exists = fields[field.name]
		if !exists || json.Unmarshal(value, field.target) != nil ||
			*field.target == "" {
			return result, fmt.Errorf(
				"reference tracer %s envelope field is invalid",
				field.name,
			)
		}
	}
	if result.Host != source {
		return result, errors.New(
			"reference tracer log host differs from its exact source role",
		)
	}
	value, exists = fields["data"]
	var data map[string]json.RawMessage
	if !exists || json.Unmarshal(value, &data) != nil || data == nil {
		return result, errors.New(
			"reference tracer data envelope field is invalid",
		)
	}
	result.Data = append(result.Data, value...)
	result.Raw = append(result.Raw, raw...)
	return result, nil
}

type referenceArtifactVerifier struct {
	path       string
	root       *os.Root
	identities map[[2]uint64]string
	files      uint64
}

func (v *referenceArtifactVerifier) verifyFile(
	path string,
	bytes int64,
	digest string,
) error {
	if !referenceArtifactDigest(digest) {
		return errors.New("managed reference artifact lacks a SHA256 digest")
	}
	relative, err := v.relative(path)
	if err != nil {
		return err
	}
	before, err := v.regular(relative, bytes)
	if err != nil {
		return err
	}
	file, err := v.root.Open(relative)
	if err != nil {
		return err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	after, statErr := file.Stat()
	closeErr := file.Close()
	current, currentErr := v.root.Lstat(relative)
	if err = errors.Join(copyErr, statErr, closeErr, currentErr); err != nil {
		return err
	}
	if after == nil || current == nil {
		return errors.New(
			"managed reference artifact metadata is unavailable",
		)
	}
	if !os.SameFile(before, after) || !os.SameFile(after, current) ||
		before.Size() != after.Size() || before.ModTime() != after.ModTime() ||
		hex.EncodeToString(hash.Sum(nil)) != digest {
		return errors.New(
			"managed reference artifact changed after trial completion",
		)
	}
	if err = v.recordIdentity(path, after); err != nil {
		return err
	}
	v.files++
	return nil
}

func (v *referenceArtifactVerifier) relative(path string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return "", errors.New(
			"managed reference artifact path is not absolute and clean",
		)
	}
	relative, err := filepath.Rel(v.path, path)
	if err != nil || relative == "." || relative == ".." ||
		strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return "", errors.Join(
			errors.New(
				"managed reference artifact is outside the common trial root",
			),
			err,
		)
	}
	return filepath.ToSlash(relative), nil
}

func (v *referenceArtifactVerifier) regular(
	relative string,
	bytes int64,
) (os.FileInfo, error) {
	info, err := v.root.Lstat(relative)
	if err != nil || !info.Mode().IsRegular() ||
		info.Mode()&os.ModeSymlink != 0 ||
		(bytes >= 0 && info.Size() != bytes) {
		return nil, errors.Join(
			errors.New(
				"managed reference artifact type or size differs from its final",
			),
			err,
		)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Nlink != 1 {
		return nil, errors.New("managed reference artifact is multiply linked")
	}
	return info, nil
}

func (v *referenceArtifactVerifier) recordIdentity(
	path string,
	info os.FileInfo,
) error {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return errors.New(
			"managed reference artifact lacks filesystem identity",
		)
	}
	key := [2]uint64{uint64(stat.Dev), stat.Ino}
	if previous := v.identities[key]; previous != "" {
		return fmt.Errorf(
			"managed reference artifact identity is duplicated by %s and %s",
			previous,
			path,
		)
	}
	v.identities[key] = path
	return nil
}

func referenceArtifactRoot(directory string) (string, error) {
	root, err := filepath.Abs(directory)
	if err != nil {
		return "", err
	}
	root = filepath.Clean(root)
	info, err := os.Lstat(root)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return "", errors.Join(
			errors.New("reference artifact root is unavailable"),
			err,
		)
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		return "", errors.Join(
			errors.New("reference artifact root has a substituted ancestor"),
			err,
		)
	}
	return root, nil
}

func referenceArtifactWithin(root string, path string) bool {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	relative, err := filepath.Rel(root, path)
	return err == nil && relative != "." && relative != ".." &&
		!strings.HasPrefix(relative, ".."+string(os.PathSeparator))
}

func referenceArtifactDigest(value string) bool {
	if len(value) != sha256.Size*2 || value != strings.ToLower(value) {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

func referenceArtifactProcess(source string) bool {
	return slices.Contains(referenceArtifactProcessNames, source)
}

func referenceArtifactStream(source string) (string, string, bool) {
	for _, stream := range []string{"stdout", "stderr"} {
		process := strings.TrimSuffix(source, "."+stream)
		if process != source && referenceArtifactProcess(process) {
			return process, stream, true
		}
	}
	return "", "", false
}

func decodeReferenceArtifact(raw json.RawMessage, value any) error {
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("managed reference artifact has trailing data")
	}
	return nil
}
