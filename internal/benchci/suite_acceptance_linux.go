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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger"
)

// SuiteConfiguration declares which independent trials actually make one
// performance comparison. Coverage-only catalogue trials need no repetitions.
type SuiteConfiguration struct {
	ID               string            `json:"id"`
	Directories      []string          `json:"directories"`
	InputDirectories map[string]string `json:"input_directories"`
}

// SuiteComparison names the configuration populations to compare. Membership
// does not certify a run; every member is replayed from its sealed sources.
type SuiteComparison struct {
	ID             string               `json:"id"`
	Configurations []SuiteConfiguration `json:"configurations"`
}

// SuiteTrialEvidence retains source identities and coverage established by a
// successful raw replay. A repeated path or copied recording is not a new trial.
type SuiteTrialEvidence struct {
	Directory           string                     `json:"directory"`
	JournalSHA256       string                     `json:"journal_sha256"`
	ProfileSHA256       string                     `json:"profile_sha256"`
	ProcessLifetimes    []string                   `json:"process_lifetimes"`
	BuildSHA256         map[string]string          `json:"build_sha256"`
	InputSHA256         map[string]string          `json:"input_sha256"`
	Observables         map[string]uint64          `json:"observables"`
	Distributions       map[string]uint64          `json:"distributions"`
	Families            map[int]uint64             `json:"families"`
	Catalogue           []string                   `json:"catalogue"`
	MeasurementNS       int64                      `json:"measurement_ns"`
	OfferedTransactions uint64                     `json:"offered_transactions"`
	ObservationEnabled  bool                       `json:"observation_enabled"`
	CollectorCPU        *WholeNodeCPUWindow        `json:"collector_cpu"`
	DeclaredPlan        json.RawMessage            `json:"declared_plan"`
	InitialStates       map[string]json.RawMessage `json:"initial_states"`
	UTC                 UTCWindow                  `json:"utc"`
}

// SuiteAcceptance is fail-closed: missing coverage and insufficient independent
// comparison populations keep Accepted false. Source presence alone is not full
// acceptance, and available source cases do not silently waive quality controls.
type SuiteAcceptance struct {
	Accepted           bool                 `json:"accepted"`
	Trials             []SuiteTrialEvidence `json:"trials"`
	ObservableTrials   map[string][]string  `json:"observable_trials"`
	DistributionTrials map[string][]string  `json:"distribution_trials"`
	FamilyTrials       map[int][]string     `json:"family_trials"`
	CatalogueTrials    map[string][]string  `json:"catalogue_trials"`
	Missing            []string             `json:"missing"`
}

var suiteObservableNames = []string{
	"Resources",
	"Forge.Loop.StartLeadershipCheck",
	"Forge.Loop.BlockContext",
	"Forge.Loop.LedgerState",
	"Forge.Loop.LedgerView",
	"Forge.Loop.NodeIsLeader",
	"Forge.Loop.NodeNotLeader",
	"Forge.Loop.ForgeTickedLedgerState",
	"Forge.Loop.ForgingMempoolSnapshot",
	"Forge.Loop.ForgedBlock",
	"Forge.Loop.AdoptedBlock",
	"ChainSync.Client.DownloadedHeader",
	"BlockFetch.Client.SendFetchRequest",
	"BlockFetch.Client.CompletedBlockFetch",
	"ChainSync.ServerHeader.Update",
	"BlockFetch.Server.SendBlock",
	"ChainDB.AddBlockEvent.AddedToCurrentChain",
	"ChainDB.AddBlockEvent.SwitchedToAFork",
	"ChainDB.LedgerEvent.Snapshot.TookSnapshot",
	"LedgerMetrics",
	"TxSubmission.TxInbound.Collected",
	"TxSubmission.TxInbound.Processed",
	"Mempool.AddedTx",
	"Mempool.RemoveTxs",
	"Mempool.RejectedTx",
}

var suiteResourceMetrics = []string{
	"proc_cpu_cores", "proc_read_bytes_per_second", "proc_write_bytes_per_second", "proc_read_chars_per_second", "proc_write_chars_per_second", "proc_rss_bytes", "proc_os_threads",
	"native_snapshot_durable_duration", "reference_snapshot_closed_files_duration",
	"go_heap_allocated_bytes", "go_heap_inuse_bytes", "go_heap_system_bytes", "go_allocated_bytes_total", "go_gc_count", "go_gc_pause_sum_seconds", "go_last_gc_unix_seconds", "ghc_live_after_major_gc_bytes",
	"monitored_mempool_common_cbor_bytes", "monitored_mempool_transactions", "monitored_mempool_native_capacity_bytes", "monitored_mempool_native_size_bytes",
	"ledger_utxo_entries", "ledger_selected_fragment_density",
}

var suiteCatalogueNames = []string{
	"value_load", "plutus_load", "forge_adopted", "forge_not_leader", "forge_refused",
	"multi_node_diffusion", "catchup_ranges_empty_slots", "fork_rollback",
	"mempool_pressure", "small_storage", "large_storage", "normal_lifecycle",
	"loaded_lifecycle", "local_snapshot", "reference_snapshot", "ledger_runtime",
	"epoch_context", "era_context", "sustained_loaded", "component_replay",
	"bounded_burst", "observer_loss_rejected", "collector_overload_rejected",
}

// ReadSuiteAcceptance reads every distinct recording once, verifies native,
// reference, stream, body and sampler completeness through ReadResourceRecording,
// then derives coverage from the actual per-item results and journal outcomes.
// Loss and overload controls remain explicit gaps until separately verified; a
// failed recording never contributes successful metric coverage.
func ReadSuiteAcceptance(
	coverage []string,
	comparisons []SuiteComparison,
	controls ...SuiteRejectedControl,
) (*SuiteAcceptance, error) {
	paths := slices.Clone(coverage)
	inputRoots := map[string]string{}
	for _, comparison := range comparisons {
		for _, config := range comparison.Configurations {
			paths = append(paths, config.Directories...)
			for directory, root := range config.InputDirectories {
				if previous := inputRoots[directory]; previous != "" &&
					previous != root {
					return nil, errors.New(
						"comparison supplies conflicting attested input roots",
					)
				}
				inputRoots[directory] = root
			}
		}
	}
	slices.Sort(paths)
	paths = slices.Compact(paths)
	result := &SuiteAcceptance{
		ObservableTrials:   map[string][]string{},
		FamilyTrials:       map[int][]string{},
		DistributionTrials: map[string][]string{},
		CatalogueTrials:    map[string][]string{},
	}
	byDirectory := map[string]SuiteTrialEvidence{}
	journals := map[string]string{}
	for _, directory := range paths {
		trial, err := readSuiteTrial(directory, inputRoots[directory])
		if err != nil {
			return nil, fmt.Errorf("suite trial source verification: %w", err)
		}
		if previous, ok := journals[trial.JournalSHA256]; ok &&
			previous != directory {
			return nil, errors.New(
				"suite contains a copied recording under another directory",
			)
		}
		journals[trial.JournalSHA256] = directory
		byDirectory[directory] = trial
		result.Trials = append(result.Trials, trial)
		for name, count := range trial.Observables {
			if count > 0 {
				result.ObservableTrials[name] = append(
					result.ObservableTrials[name],
					trial.JournalSHA256,
				)
			}
		}
		for metric, count := range trial.Distributions {
			if count > 0 {
				result.DistributionTrials[metric] = append(
					result.DistributionTrials[metric],
					trial.JournalSHA256,
				)
			}
		}
		for family, count := range trial.Families {
			if count > 0 {
				result.FamilyTrials[family] = append(
					result.FamilyTrials[family],
					trial.JournalSHA256,
				)
			}
		}
		for _, name := range trial.Catalogue {
			result.CatalogueTrials[name] = append(
				result.CatalogueTrials[name],
				trial.JournalSHA256,
			)
		}
	}
	controlSources := map[string]bool{}
	for _, control := range controls {
		digest, err := VerifySuiteRejectedControl(control)
		if err != nil {
			return nil, err
		}
		if controlSources[digest] {
			return nil, errors.New(
				"suite negative controls repeat a source recording",
			)
		}
		controlSources[digest] = true
		result.CatalogueTrials[control.Kind] = append(
			result.CatalogueTrials[control.Kind],
			digest,
		)
	}
	suiteCoverageGaps(result)

	if len(comparisons) == 0 {
		result.Missing = append(
			result.Missing,
			"comparison:declared_configurations",
		)
	}
	compareIDs := map[string]bool{}
	for _, comparison := range comparisons {
		if comparison.ID == "" || compareIDs[comparison.ID] ||
			len(comparison.Configurations) < 2 {
			return nil, errors.New(
				"comparison requires a distinct identity and at least two configurations",
			)
		}
		compareIDs[comparison.ID] = true
		configIDs := map[string]bool{}
		comparedSources := map[string]bool{}
		comparedProfiles := map[string]bool{}
		for _, config := range comparison.Configurations {
			if config.ID == "" || configIDs[config.ID] {
				return nil, errors.New(
					"comparison configuration identity is missing or repeated",
				)
			}
			configIDs[config.ID] = true
			members := make([]SuiteTrialEvidence, 0, len(config.Directories))
			for _, path := range config.Directories {
				trial := byDirectory[path]
				if comparedSources[trial.JournalSHA256] {
					return nil, errors.New(
						"comparison populations reuse a source recording",
					)
				}
				comparedSources[trial.JournalSHA256] = true
				members = append(members, trial)
			}
			if err := suiteDistinctComparedProfile(comparedProfiles, members); err != nil {
				return nil, err
			}
			if err := verifySuiteRepetitions(members); err != nil {
				result.Missing = append(
					result.Missing,
					"comparison:"+comparison.ID+"/"+config.ID+":"+err.Error(),
				)
			}
		}
	}
	slices.Sort(result.Missing)
	result.Accepted = len(result.Missing) == 0
	return result, nil
}

func verifySuiteRepetitions(trials []SuiteTrialEvidence) error {
	if len(trials) < 10 {
		return errors.New("fewer than ten independent trials")
	}
	profiles := map[string]bool{}
	journals := map[string]bool{}
	lifetimes := map[string]bool{}
	for _, trial := range trials {
		if trial.JournalSHA256 == "" || trial.ProfileSHA256 == "" ||
			journals[trial.JournalSHA256] {
			return errors.New("comparison repeats or lacks a source identity")
		}
		journals[trial.JournalSHA256] = true
		profiles[trial.ProfileSHA256] = true
		if len(trial.ProcessLifetimes) < 2 || trial.CollectorCPU == nil ||
			!trial.CollectorCPU.Window.valid() {
			return errors.New(
				"comparison lacks node lifetimes or measured collector overhead",
			)
		}
		for _, identity := range trial.ProcessLifetimes {
			if lifetimes[identity] {
				return errors.New(
					"independent trials reused a managed process lifetime",
				)
			}
			lifetimes[identity] = true
		}
	}
	if len(profiles) != 1 {
		return errors.New("configuration population mixes measured profiles")
	}
	return nil
}

func readSuiteTrial(
	directory string,
	inputRoot string,
) (SuiteTrialEvidence, error) {
	var trial SuiteTrialEvidence
	recording, err := readResourceRecording(directory, inputRoot)
	if err != nil {
		return trial, err
	}
	trial = SuiteTrialEvidence{
		Directory:     directory,
		DeclaredPlan:  slices.Clone(recording.Plan),
		InitialStates: map[string]json.RawMessage{},
		UTC:           recording.UTCWindow,
		Observables:   map[string]uint64{},
		Families:      map[int]uint64{},
		Distributions: map[string]uint64{},
		BuildSHA256:   map[string]string{},
		InputSHA256:   map[string]string{},
		MeasurementNS: recording.Window.EndNS - recording.Window.StartNS,
	}
	digest, err := experiment.FileSHA256(
		filepath.Join(directory, "execution.jsonl"),
	)
	if err != nil {
		return trial, err
	}
	trial.JournalSHA256 = digest
	var plan struct {
		Workload                string `json:"workload"`
		HostCachePolicy         string `json:"host_cache_policy"`
		NetworkMagic            uint32 `json:"network_magic"`
		MeasurementNS           int64  `json:"measurement_ns"`
		StabilityBlocks         uint64 `json:"stability_blocks"`
		MinimumEpochTransitions uint64 `json:"minimum_epoch_transitions"`
		Nodes                   []struct {
			Process           experiment.ProcessSpec        `json:"process"`
			Mode              string                        `json:"mode"`
			RequireNative     bool                          `json:"require_native"`
			StatePolicy       string                        `json:"state_policy"`
			Eligible          bool                          `json:"eligible"`
			MempoolSampling   *experiment.MempoolSampling   `json:"mempool_sampling"`
			GoRuntimeSampling *experiment.GoRuntimeSampling `json:"go_runtime_sampling"`
			Endpoint          struct {
				Role        string `json:"Role"`
				IsDingo     bool   `json:"IsDingo"`
				IsReference bool   `json:"IsReference"`
			} `json:"endpoint"`
		} `json:"nodes"`
		Generator   *experiment.GeneratorPlan       `json:"generator"`
		Peer        *experiment.PeerPlan            `json:"peer"`
		IOProfile   *experiment.IOProfileResolution `json:"io_profile"`
		Termination *experiment.ChainTermination    `json:"termination"`
	}
	if err = json.Unmarshal(recording.Plan, &plan); err != nil {
		return trial, err
	}
	if plan.HostCachePolicy != "uncontrolled" || len(plan.Nodes) < 2 {
		return trial, errors.New(
			"suite lacks an explicit host-cache policy or node population",
		)
	}
	profileNodes := []any{}
	for _, node := range plan.Nodes {
		if node.Mode != "managed" || node.StatePolicy != "fresh" {
			return trial, errors.New("suite trials require fresh managed state")
		}
		trial.BuildSHA256[node.Process.Name] = node.Process.SHA256
		maps.Copy(trial.InputSHA256, node.Process.InputFiles)
		trial.ObservationEnabled = trial.ObservationEnabled ||
			node.RequireNative
		profileNodes = append(
			profileNodes,
			map[string]any{
				"name":     node.Process.Name,
				"binary":   node.Process.SHA256,
				"eligible": node.Eligible,
				"role":     node.Endpoint.Role,
				"native":   node.RequireNative,
				"state":    node.StatePolicy,
				"environment": suiteEnvironment(
					node.Process.Environment,
					node.Process.Directory,
				),
				"arguments": suiteArguments(
					node.Process.Arguments,
					node.Process.Directory,
				),
				"mempool_sampling": node.MempoolSampling,
				"go_sampling":      node.GoRuntimeSampling,
			},
		)
	}
	if plan.Generator != nil {
		trial.BuildSHA256["generator"] = plan.Generator.Process.SHA256
		maps.Copy(trial.InputSHA256, plan.Generator.Process.InputFiles)
		trial.OfferedTransactions = plan.Generator.DeclaredOffers
	}
	if plan.Peer != nil {
		trial.BuildSHA256["peer"] = plan.Peer.Process.SHA256
		trial.InputSHA256["corpus_manifest"] = plan.Peer.ManifestSHA256
		maps.Copy(trial.InputSHA256, plan.Peer.Process.InputFiles)
	}
	profile := map[string]any{
		"nodes":     profileNodes,
		"workload":  plan.Workload,
		"duration":  plan.MeasurementNS,
		"magic":     plan.NetworkMagic,
		"stability": plan.StabilityBlocks,
		"cache":     plan.HostCachePolicy,
		"epochs":    plan.MinimumEpochTransitions,
	}
	if plan.IOProfile != nil {
		profile["io_profile"] = plan.IOProfile
	}
	if plan.Termination != nil {
		profile["termination"] = plan.Termination
	}
	initial := map[string]uint64{}
	initialEpochs := map[string]uint64{}
	finalEpochs := map[string]uint64{}
	eras := map[string]uint64{}
	offered := map[string]bool{}
	outcomes := map[string][]experiment.TransactionOutcome{}
	actionStarts := map[string]runtimeAction{}
	actionQueues := map[string]uint32{}
	actionDone := map[string]bool{}
	plutusCalls := 0
	peerBurst := false
	var catchupMembers [][]string
	err = experiment.ReadCompletedTrial(
		directory,
		func(row experiment.Record) error {
			switch row.Kind {
			case "ledger.initial_state":
				var d struct {
					Entries  uint64  `json:"entries"`
					Epoch    uint64  `json:"epoch"`
					Era      *uint64 `json:"era"`
					Snapshot struct {
						Parameters json.RawMessage `json:"protocol_parameters"`
					} `json:"snapshot"`
				}
				if e := json.Unmarshal(row.Data, &d); e != nil {
					return e
				}
				trial.InitialStates[row.Source] = slices.Clone(row.Data)
				initial[row.Source] = d.Entries
				profile["parameters_"+row.Source] = d.Snapshot.Parameters
				initialEpochs[row.Source] = d.Epoch
				if d.Era != nil {
					eras[row.Source] = *d.Era
				}
			case "ledger.snapshot":
				var d struct {
					Epoch uint64 `json:"epoch"`
					Era   uint64 `json:"era"`
				}
				if e := json.Unmarshal(row.Data, &d); e != nil {
					return e
				}
				finalEpochs[row.Source] = d.Epoch
			case "transactions.outcomes":
				var d struct {
					Rows []experiment.TransactionOutcome `json:"rows"`
				}
				if e := json.Unmarshal(row.Data, &d); e != nil {
					return e
				}
				outcomes[row.Source] = d.Rows
				for _, v := range d.Rows {
					for _, offer := range v.Cohort {
						offered[offer.Offer.Hash] = true
					}
				}
			case "action.start":
				var d struct {
					Action runtimeAction `json:"action"`
				}
				if e := json.Unmarshal(row.Data, &d); e != nil {
					return e
				}
				actionStarts[d.Action.ID] = d.Action
			case "action.mempool":
				var d struct {
					ID           string `json:"id"`
					Transactions uint32 `json:"transactions"`
				}
				if e := json.Unmarshal(row.Data, &d); e != nil {
					return e
				}
				actionQueues[d.ID] = d.Transactions
			case "action.end":
				var d struct {
					ID       string `json:"id"`
					Complete bool   `json:"complete"`
					Error    string `json:"error"`
				}
				if e := json.Unmarshal(row.Data, &d); e != nil {
					return e
				}
				actionDone[d.ID] = d.Complete && d.Error == ""
			case "plutus.independent_evaluation":
				var d struct {
					Matches   bool            `json:"matches"`
					Error     string          `json:"comparison_error"`
					Reference json.RawMessage `json:"reference"`
					Dingo     json.RawMessage `json:"dingo"`
				}
				if e := json.Unmarshal(row.Data, &d); e != nil {
					return e
				}
				if !d.Matches || d.Error != "" || len(d.Reference) == 0 ||
					len(d.Dingo) == 0 {
					return errors.New(
						"component replay lacks matching independent budgets",
					)
				}
				plutusCalls++
			}
			return nil
		},
	)
	if err != nil {
		return trial, err
	}
	if plan.Peer != nil {
		err = experiment.ReadCompletedStreams(
			directory,
			func(row experiment.Record, frame *experiment.JSONRecord) error {
				if frame == nil || plan.Peer == nil ||
					row.Source != plan.Peer.Process.Name+".stdout" {
					return nil
				}
				var event experiment.PeerRecord
				if err := json.Unmarshal(frame.Raw, &event); err != nil {
					return err
				}
				if event.Kind == "txs_offered" && event.Count > 1 {
					peerBurst = true
				}
				return nil
			},
		)
		if err != nil {
			return trial, err
		}
	}

	if len(offered) > 0 {
		trial.OfferedTransactions = uint64(len(offered))
	}
	profile["initial_entries"] = initial
	if plan.Generator != nil {
		profile["generator_binary"] = plan.Generator.Process.SHA256
		profile["declared_offers"] = plan.Generator.DeclaredOffers
	}
	if inputRoot != "" {
		full, err := suiteBehaviorInputs(recording.Plan, inputRoot)
		if err != nil {
			return trial, err
		}
		profile["attested_behavior_inputs"] = full
		trial.ProfileSHA256, err = suiteComparedProfile(
			profile,
			recording.Collector,
		)
		if err != nil {
			return trial, err
		}
	}
	catalogue := map[string]bool{}
	implementations := map[string]bool{}
	for _, node := range recording.Nodes {
		if !node.Eligible {
			continue
		}
		implementations[node.Implementation] = true
		trial.ProcessLifetimes = append(
			trial.ProcessLifetimes,
			fmt.Sprintf(
				"%s/%d/%d/%s",
				node.Identity.BootID,
				node.Identity.PID,
				node.Identity.StartTicks,
				node.Name,
			),
		)
		for _, request := range node.ReferenceFetchRequests {
			if len(request.RequestedMembers) > 1 {
				hashes := make([]string, 0, len(request.RequestedMembers))
				for _, member := range request.RequestedMembers {
					hashes = append(hashes, member.Hash)
				}
				catchupMembers = append(catchupMembers, hashes)
			}
		}

		for _, o := range node.Reference {
			trial.Observables[o.Namespace]++
		}
		for _, d := range node.ForgeTardinessDistributions {
			if len(d.Samples) > 0 {
				trial.Families[1] += suiteIntervalPopulation(d.Samples)
			}
		}
		for _, g := range node.ForgePhaseDistributions {
			if len(g.Samples) == 0 {
				continue
			}
			name := g.Boundary
			switch {
			case strings.Contains(name, "context"):
				trial.Families[2] += suiteIntervalPopulation(g.Samples)
			case strings.Contains(name, "ledger_state") || strings.Contains(name, "ledger.state"):
				trial.Families[3] += suiteIntervalPopulation(g.Samples)
			case strings.Contains(name, "ledger_view") || strings.Contains(name, "ledger.view"):
				trial.Families[4] += suiteIntervalPopulation(g.Samples)
			case strings.Contains(name, "leader"):
				trial.Families[5] += suiteIntervalPopulation(g.Samples)
			case strings.Contains(name, "tick") || strings.Contains(name, "ledger_advance"):
				trial.Families[6] += suiteIntervalPopulation(g.Samples)
			case strings.Contains(name, "mempool"):
				trial.Families[7] += suiteIntervalPopulation(g.Samples)
			}
			if strings.Contains(name, "signed") {
				trial.Families[8] += suiteIntervalPopulation(g.Samples)
			}
		}
		for _, g := range node.DiffusionDistributions {
			if len(g.Samples) == 0 {
				continue
			}
			if strings.Contains(g.Boundary, "signed_to_") ||
				strings.Contains(g.Boundary, "forged_trace_to_") {
				trial.Families[9] += suiteIntervalPopulation(g.Samples)
			}
			if strings.Contains(g.Boundary, "notice_to_request") {
				trial.Families[11] += suiteIntervalPopulation(g.Samples)
			}
			if strings.Contains(g.Boundary, "to_consumer_decode") ||
				strings.Contains(g.Boundary, "to_protocol_decode") {
				trial.Families[12] += suiteIntervalPopulation(g.Samples)
			}
			if strings.Contains(g.Boundary, "first_decode_to_") ||
				strings.Contains(g.Boundary, "first_protocol_decode_to_") {
				trial.Families[13] += suiteIntervalPopulation(g.Samples)
			}
		}

		for _, s := range node.Snapshots {
			if s.Finalized && s.Outcome == "completed" {
				trial.Families[16]++
				catalogue["local_snapshot"] = true
			}
		}
		for _, s := range node.ReferenceSnapshots {
			if s.Completed {
				trial.Families[16]++
				catalogue["reference_snapshot"] = true
			}
		}

		if node.AdmissionWindow != nil && node.AdmissionWindow.Complete {
			trial.Families[19] += uint64(len(node.AdmissionWindow.Rows))
			if node.AdmissionWindow.NotAcceptedRatioBounds != nil &&
				node.AdmissionWindow.NotAcceptedRatioBounds.Lower != nil && node.AdmissionWindow.NotAcceptedRatioBounds.Upper != nil {
				trial.Families[20]++
			}
			if node.AdmissionWindow.CPUPerProcessed.LowerSeconds != nil &&
				node.AdmissionWindow.CPUPerProcessed.UpperSeconds != nil {
				trial.Families[21]++
			}
		}
		if err := suiteIOProjectionEvidence(
			&trial,
			node.IOTransactionProjection,
		); err != nil {
			return trial, err
		}

		for _, v := range node.LedgerViews {
			if v.RollbackGeneration > 0 {
				catalogue["fork_rollback"] = true
			}
		}
		if node.Forge != nil {
			for outcome, n := range node.Forge.Outcomes {
				if n == 0 {
					continue
				}
				switch outcome {
				case "adopted":
					catalogue["forge_adopted"] = true
				case "not_leader":
					catalogue["forge_not_leader"] = true
				case "refused":
					catalogue["forge_refused"] = true
				}
			}
		}
		if node.ReferenceForge != nil {
			for outcome, n := range node.ReferenceForge.Outcomes {
				if n == 0 {
					continue
				}
				switch outcome {
				case "self_adopted":
					catalogue["forge_adopted"] = true
				case "not_leader":
					catalogue["forge_not_leader"] = true
				case "cannot_forge", "not_adopted":
					catalogue["forge_refused"] = true
				}
			}
		}
		for _, v := range node.MempoolSamples {
			if v.Sample.Count >= 2 {
				catalogue["mempool_pressure"] = true
			}
		}
		if len(node.LedgerViews) > 0 &&
			(len(node.GoRuntime) > 0 || len(node.ReferenceRuntime) > 0) {
			catalogue["ledger_runtime"] = true
		}
		if len(node.ReferencePublications) > 0 {
			for _, p := range node.ReferencePublications {
				if p.Fork {
					catalogue["fork_rollback"] = true
				}
			}
		}
	}
	// The distribution fields are read through JSON so the gate stays separate
	// from individual optional-output type definitions.
	encoded, err := json.Marshal(recording)
	if err != nil {
		return trial, err
	}
	var projection map[string]any
	if err = json.Unmarshal(encoded, &projection); err != nil {
		return trial, err
	}
	suiteNodeDistributions(&trial, projection["nodes"])
	suiteClusterDistributions(&trial, projection)
	if recording.Collector != nil {
		trial.CollectorCPU = recording.Collector.WholeNodeCPU
		trial.BuildSHA256["collector"] = recording.Collector.Identity.SHA256
	}
	if implementations["dingo"] && implementations["reference"] &&
		trial.Families[12] > 0 {
		catalogue["multi_node_diffusion"] = true
	}
	for name, entries := range initial {
		if entries <= 1000 {
			catalogue["small_storage"] = true
		}
		if entries >= 100000 {
			catalogue["large_storage"] = true
		}
		if finalEpochs[name] > initialEpochs[name] {
			catalogue["epoch_context"] = true
		}
	}
	if suiteMatchingEraContext(eras, initialEpochs) {
		catalogue["era_context"] = true
	}
	lifecycle := map[string]map[string]bool{
		"normal_lifecycle": {},
		"loaded_lifecycle": {},
	}
	for id, action := range actionStarts {
		if !actionDone[id] {
			continue
		}
		if _, ok := actionQueues[id]; !ok {
			continue
		}
		kind := "normal_lifecycle"
		if actionQueues[id] > 0 {
			kind = "loaded_lifecycle"
		}
		actions := lifecycle[kind]
		if actions == nil {
			return trial, errors.New(
				"lifecycle coverage lacks its action population",
			)
		}
		actions[action.Kind] = true
	}
	for kind, actions := range lifecycle {
		if actions["snapshot"] && actions["restart"] && actions["restore"] {
			catalogue[kind] = true
		}
	}

	eligible := make(map[string]bool, len(recording.Nodes))
	for _, node := range recording.Nodes {
		eligible[node.Name] = node.Eligible
	}
	validValue, validPlutus := map[string]bool{}, map[string]bool{}
	headers := map[string]experiment.RecordedBodyHeader{}
	err = experiment.ReadCompletedBodies(
		directory,
		func(_ experiment.Record, b experiment.BodyEvidence) error {
			headers[hex.EncodeToString(b.Body.Header.Hash)] = b.Body.Header
			if b.Body.Archive != nil || !eligible[b.Body.Node] {
				return nil
			}
			block, e := ledger.NewBlockFromCbor(b.Body.BlockType, b.CBOR)
			if e != nil {
				return e
			}
			for _, tx := range block.Transactions() {
				valid := false
				for _, v := range b.Body.Transactions {
					if v.Hash == tx.Hash().String() {
						valid = v.DeclaredValid
					}
				}
				if !valid || !offered[tx.Hash().String()] ||
					!suiteConfirmedBodyTransaction(
						b.Body,
						tx.Hash().String(),
						outcomes[b.Body.Node],
					) {
					continue
				}
				scripts := 0
				if tx.Witnesses() != nil && tx.Witnesses().Redeemers() != nil {
					for range tx.Witnesses().Redeemers().Iter() {
						scripts++
					}
				}
				if scripts > 0 {
					validPlutus[tx.Hash().String()] = true
				} else {
					validValue[tx.Hash().String()] = true
				}
			}
			return nil
		},
	)
	if err != nil {
		return trial, err
	}
	if len(validValue) > 0 {
		catalogue["value_load"] = true
	}
	if len(validPlutus) > 0 {
		catalogue["plutus_load"] = true
	}
	if plutusCalls > 0 {
		catalogue["component_replay"] = true
	}
	for _, members := range catchupMembers {
		membership := map[string]bool{}
		for _, hash := range members {
			membership[hash] = true
		}
		for _, hash := range members {
			header, ok := headers[hash]
			if !ok {
				continue
			}
			parentHash := hex.EncodeToString(header.Parent)
			parent, ok := headers[parentHash]
			if ok && membership[parentHash] && header.Slot > parent.Slot+1 &&
				header.Number == parent.Number+1 {
				catalogue["catchup_ranges_empty_slots"] = true
			}
		}
	}

	if peerBurst && plan.Peer != nil {
		catalogue["bounded_burst"] = true
	}
	sustainedOutcomes := len(outcomes) >= 2
	for _, rows := range outcomes {
		confirmed := map[string]bool{}
		for _, outcome := range rows {
			for _, inclusion := range outcome.Inclusions {
				if inclusion.Canonical && inclusion.Applied &&
					inclusion.Stable &&
					inclusion.DeclaredValid {
					confirmed[outcome.Hash] = true
				}
			}
		}
		if len(confirmed) < 1800 {
			sustainedOutcomes = false
		}
	}
	if trial.MeasurementNS >= int64(30*60*1_000_000_000) &&
		trial.OfferedTransactions >= 1800 && sustainedOutcomes &&
		implementations["dingo"] &&
		implementations["reference"] &&
		recording.UTCWindow.Clock.Synchronized {
		catalogue["sustained_loaded"] = true
	}
	for name := range catalogue {
		trial.Catalogue = append(trial.Catalogue, name)
	}
	slices.Sort(trial.Catalogue)
	slices.Sort(trial.ProcessLifetimes)
	return trial, nil
}

func suiteIOProjectionEvidence(
	trial *SuiteTrialEvidence,
	projection *IOTransactionProjection,
) error {
	if projection == nil {
		return nil
	}
	if projection.SourceRevision != experiment.IOProfileSourceRevision ||
		projection.AnalysedSlots == 0 ||
		uint64(len(projection.Slots)) != projection.AnalysedSlots {
		return errors.New("invalid IO transaction projection evidence")
	}
	trial.Distributions["io_collected_transaction_projection"]++
	if projection.Rejected != nil && projection.RejectionRatio != nil {
		trial.Distributions["io_rejected_transaction_projection"]++
	}
	cpu := projection.SampledCPUPerCollected
	if cpu.MillisecondsLower != nil && cpu.MillisecondsUpper != nil &&
		cpu.Unavailable == "" {
		trial.Distributions["io_sampled_cpu_per_collected_projection"]++
	}
	return nil
}

func suiteEnvironment(values []string, root string) []string {
	result := slices.Clone(values)
	for i, value := range result {
		result[i] = strings.ReplaceAll(value, root, "<trial>")
	}
	slices.Sort(result)
	return result
}

func suiteObject(
	value any,
) map[string]any {
	v, _ := value.(map[string]any)
	return v
}
func suiteArray(value any) []any { v, _ := value.([]any); return v }

// SuiteRecordingIdentity verifies the completion receipt and returns the exact
// immutable journal digest used to prevent copied trials inflating repetitions.
func SuiteRecordingIdentity(directory string) (string, error) {
	if err := experiment.ReadCompletedTrial(directory, nil); err != nil {
		return "", err
	}
	return experiment.FileSHA256(filepath.Join(directory, "execution.jsonl"))
}

func suiteArguments(arguments []string, root string) []string {
	result := slices.Clone(arguments)
	for i, arg := range result {
		result[i] = strings.ReplaceAll(arg, root, "<trial>")
	}
	return result
}

func suiteIntervalPopulation(samples any) uint64 {
	raw, err := json.Marshal(samples)
	if err != nil {
		return 0
	}
	var rows []map[string]any
	if err = json.Unmarshal(raw, &rows); err != nil {
		return 0
	}
	var count uint64
	for _, row := range rows {
		if value := suiteObject(row["value"]); value != nil {
			row = value
		}
		member, _ := row["membership"].(string)
		if member == "inside" || member == "boundary" ||
			member == "unqualified" {
			// Coverage needs an observed endpoint. Unknown members remain
			// retained in the original distribution.
			if row["item"] != nil &&
				(row["lower_ns"] != nil || row["upper_ns"] != nil) {
				count++
			}
		}
	}
	return count
}

func suiteScalarPopulation(samples any) uint64 {
	var count uint64
	for _, raw := range suiteArray(samples) {
		row := suiteObject(raw)
		member, _ := row["membership"].(string)
		if member == "inside" && row["lower"] != nil && row["upper"] != nil {
			count++
		}
	}
	return count
}

func suiteCoverageGaps(result *SuiteAcceptance) {
	for _, name := range suiteObservableNames {
		if len(result.ObservableTrials[name]) == 0 {
			result.Missing = append(result.Missing, "observable:"+name)
		}
	}
	for family := 1; family <= 23; family++ {
		if len(result.FamilyTrials[family]) == 0 {
			result.Missing = append(
				result.Missing,
				fmt.Sprintf("metric_family:%d", family),
			)
		}
	}
	for _, metric := range suiteResourceMetrics {
		if len(result.DistributionTrials[metric]) == 0 {
			result.Missing = append(result.Missing, "distribution:"+metric)
		}
	}
	for _, name := range suiteCatalogueNames {
		if len(result.CatalogueTrials[name]) == 0 {
			result.Missing = append(result.Missing, "catalogue:"+name)
		}
	}
}

func suiteMatchingEraContext(eras, epochs map[string]uint64) bool {
	if len(eras) < 2 || len(eras) != len(epochs) {
		return false
	}
	var era uint64
	first := true
	for node, value := range eras {
		if _, ok := epochs[node]; !ok {
			return false
		}
		if value > 7 {
			return false
		}
		if first {
			era = value
			first = false
		} else if value != era {
			return false
		}
	}
	return true
}

func suiteComparedProfile(
	profile map[string]any,
	collector *NodeResources,
) (string, error) {
	if collector == nil || collector.Identity.SHA256 == "" {
		return "", errors.New(
			"comparison lacks attested collector executable identity",
		)
	}
	encoded, err := json.Marshal(
		map[string]any{
			"measured_profile": profile,
			"collector_binary": collector.Identity.SHA256,
		},
	)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func suiteConfirmedBodyTransaction(
	body experiment.RecordedBody,
	hash string,
	outcomes []experiment.TransactionOutcome,
) bool {
	if body.Archive != nil {
		return false
	}
	block := hex.EncodeToString(body.Header.Hash)
	for _, outcome := range outcomes {
		if outcome.Hash != hash || outcome.State != "confirmed" {
			continue
		}
		for _, inclusion := range outcome.Inclusions {
			if inclusion.Header.Hash == block && inclusion.Canonical &&
				inclusion.Applied && inclusion.Stable && inclusion.DeclaredValid {
				return true
			}
		}
	}
	return false
}

func suiteNodeDistributions(trial *SuiteTrialEvidence, nodes any) {
	for _, value := range suiteArray(nodes) {
		n := suiteObject(value)
		eligible, _ := n["eligible"].(bool)
		if !eligible {
			continue
		}
		resource := suiteObject(n["resource_distributions"])
		for _, rawGroup := range suiteArray(resource["groups"]) {
			group := suiteObject(rawGroup)
			metric, _ := group["metric"].(string)
			if strings.Contains(metric, ".snapshot_") {
				continue
			}
			samples := suiteScalarPopulation(group["samples"])
			trial.Distributions[metric] += samples
			switch metric {
			case "proc_cpu_cores",
				"proc_read_bytes_per_second",
				"proc_write_bytes_per_second",
				"proc_rss_bytes",
				"proc_os_threads":
				trial.Families[15] += samples
			case "native_snapshot_durable_duration",
				"reference_snapshot_closed_files_duration":
				trial.Families[17] += samples
			case "go_heap_allocated_bytes", "ghc_live_after_major_gc_bytes":
				trial.Families[18] += samples
			case "monitored_mempool_common_cbor_bytes":
				trial.Families[22] += samples
			case "ledger_utxo_entries", "ledger_selected_fragment_density":
				trial.Families[23] += samples
			}
		}
	}
}

func suiteClusterDistributions(
	trial *SuiteTrialEvidence,
	projection map[string]any,
) {
	for _, group := range suiteArray(
		projection["cluster_first_reception_distributions"],
	) {
		trial.Families[10] += suiteIntervalPopulation(
			suiteObject(group)["samples"],
		)
	}
	for _, group := range suiteArray(
		projection["cluster_publication_distributions"],
	) {
		trial.Families[14] += suiteIntervalPopulation(
			suiteObject(group)["samples"],
		)
	}
}

func suiteDistinctComparedProfile(
	seen map[string]bool,
	members []SuiteTrialEvidence,
) error {
	if len(members) == 0 {
		return nil
	}
	profile := members[0].ProfileSHA256
	if profile == "" {
		return nil
	}
	if seen[profile] {
		return errors.New(
			"comparison configuration identities describe the same measured profile",
		)
	}
	seen[profile] = true
	return nil
}
