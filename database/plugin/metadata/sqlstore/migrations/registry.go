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

package migrations

import (
	"context"
	"database/sql"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// migrationSQL contains immutable, versioned migration resources.
//
//go:embed v*/*/*.sql migration-manifests
var migrationSQL embed.FS

const (
	initialSchemaRelease                                = "v1alpha1"
	leiosKeySchemaRelease                               = "leios-key-registration"
	tokenRegistrySchemaRelease                          = "token-registry-metadata"
	accountBaselineSchemaRelease                        = "account-import-baseline"
	leiosSnapshotKeySchemaRelease                       = "leios-snapshot-keys"
	governanceRatificationHistorySchemaRelease          = "governance-ratification-history"
	accountDepositSchemaRelease                         = "account-import-deposit"
	committeeCredentialTagsSchemaRelease                = "committee-credential-tags"
	committeeTermStartPresenceSchemaRelease             = "committee-term-start-presence"
	rewardSeedFailureSchemaRelease                      = "reward-seed-failure"
	importedPoolBlockCountSchemaRelease                 = "imported-pool-block-count"
	poolDepositHeldSchemaRelease                        = "pool-registration-deposit-held"
	pointerAddressStakeSchemaRelease                    = "pointer-address-stake"
	collateralAssociationSchemaRelease                  = "collateral-transaction-associations"
	rewardStakeVersionRestampSchemaRelease              = "reward-stake-calculation-version-restamp"
	governanceProposalOptionalAnchorSchemaRelease       = "governance-proposal-optional-anchor"
	governanceProposalDroppedSchemaRelease              = "governance-proposal-dropped-epoch"
	rewardSnapshotExcludedStakeSchemaRelease            = "reward-snapshot-excluded-active-stake"
	committeeZeroQuorumSchemaRelease                    = "committee-zero-quorum"
	assetNameHexColumnDropSchemaRelease                 = "asset-name-hex-column-drop"
	alonzoPParamsUnitSchemaRelease                      = "alonzo-pparams-unit-provenance"
	assetAmountFingerprintIndexDropSchemaRelease        = "asset-amount-fingerprint-index-drop"
	governanceVoteHistorySchemaRelease                  = "governance-vote-history"
	rewardAdaPotsImportedFeesSchemaRelease              = "reward-ada-pots-imported-epoch-fees"
	mithrilRewardRepairCoverageSchemaRelease            = "mithril-reward-repair-coverage"
	leiosKeyAgeSchemaRelease                            = "leios-key-registration-effective-epoch"
	leiosImportedKeyAgeSchemaRelease                    = "leios-imported-key-age-unknown"
	leiosKeyRegistrationEpochSchemaRelease              = "leios-key-registration-epoch"
	leiosSnapshotRegistrationEpochBackfillSchemaRelease = "leios-snapshot-registration-epoch-backfill"
	rewardOutputFoldedSchemaRelease                     = "reward-account-output-folded"
	rewardCreditRoundTableSchemaRelease                 = "reward-credit-round-table"
	rewardLeaderDeficitSchemaRelease                    = "reward-pool-leader-deficit"
	drepExpiryHistorySchemaRelease                      = "drep-expiry-history"
	drepDormancyStateSchemaRelease                      = "drep-dormancy-state"
	drepDelegatorStateSchemaRelease                     = "drep-delegator-state"
	poolRegistrationIdentitySchemaRelease               = "pool-registration-identity"
	utxoAddressIdentitySchemaRelease                    = "utxo-address-identity"
	rewardStakeInputCredentialIndexSchemaRelease        = "reward-stake-input-credential-index"
	governanceVoteCastSchemaRelease                     = "governance-vote-cast"
	governanceProposalOrderSchemaRelease                = "governance-proposal-order"
	accountDRepClearSchemaRelease                       = "account-drep-clear-history"
	committeeHotAuthorizationPruneOrderSchemaRelease    = "committee-hot-authorization-prune-order"
	poolRelayTypeSchemaRelease                          = "pool-relay-type"
	scriptIndexSchemaRelease                            = "script-redeemer-reference-index"
	midnightRollbackJournalSchemaRelease                = "midnight-rollback-journal"
	committeeRenewalTermStartSchemaRelease              = "committee-renewal-term-start-repair"
	addressTransactionCredentialKindSchemaRelease       = "address-transaction-credential-kind"
	opCertCounterEncodingSchemaRelease                  = "opcert-counter-unsigned-order"
	utxoSpenderPartialIndexSchemaRelease                = "utxo-spender-partial-indexes"
	leiosKeyLookupIndexSchemaRelease                    = "leios-key-lookup-indexes"
	backfillCheckpointIdentitySchemaRelease             = "backfill-checkpoint-identity"
	utxoStakingPartialIndexSchemaRelease                = "utxo-staking-partial-indexes"
	rewardOutputCredentialPendingIndexSchemaRelease     = "reward-account-output-credential-pending-index"
	boundaryReadPartialIndexesSchemaRelease             = "boundary-read-partial-indexes"
	poolSnapshotVrfKeySchemaRelease                     = "pool-snapshot-vrf-key"
	blockNonceSlotIndexSchemaRelease                    = "block-nonce-slot-leading-index"
	rewardOutputIndexReshapeSchemaRelease               = "reward-account-output-index-reshape"
	metadataLabelSlotIndexSchemaRelease                 = "transaction-metadata-label-slot-index"
	stakeBookkeepingIndexDropSchemaRelease              = "stake-bookkeeping-index-drop"
	datumHashIndexDropSchemaRelease                     = "datum-hash-duplicate-index-drop"
	scriptHashIndexDropSchemaRelease                    = "script-hash-duplicate-index-drop"
	governanceVoteTombstoneSchemaRelease                = "governance-vote-tombstone"
	utxoSpentStakingIndexSchemaRelease                  = "utxo-spent-staking-index"
	utxoTransactionIdentitySchemaRelease                = "utxo-transaction-identity"
	poolRelayIPv6NetworkOrderSchemaRelease              = "pool-relay-ipv6-network-order"
	epochStakesIndexSchemaRelease                       = "reward-stake-input-epoch-registered-index"
	poolRetirementEpochIndexSchemaRelease               = "pool-retirement-epoch-index"
	poolCurrentStateSchemaRelease                       = "pool-current-state"
	ledgerStateDrainSchemaRelease                       = "ledger-state-drain-latch"
	immutableDBSchemaRelease                            = "immutable-db"
	utxoAddressOrderSchemaRelease                       = "utxo-address-order-index"
	utxoCreatedPositionSchemaRelease                    = "utxo-created-position"
	poolLiveStakeSchemaRelease                          = "pool-live-stake"
	rewardJournalCredentialIndexSchemaRelease           = "reward-journal-credential-index"
	assetIdentityHoldingsSchemaRelease                  = "asset-identity-holdings"
	utxoAddressPrefixIndexDropSchemaRelease             = "utxo-address-prefix-index-drop"
	indexerOffsetsSchemaRelease                         = "indexer-cbor-offsets"
	activePayloadIndexSchemaRelease                     = "active-payload-indexes"
	appliedTransactionBlockIdentitySchemaRelease        = "applied-transaction-block-identity"
	utxoEdgeClusteredSchemaRelease                      = "utxo-edge-clustered"
	rewardOutputNaturalKeySchemaRelease                 = "reward-account-output-natural-key"
	assetMintBurnIDsSchemaRelease                       = "asset-mint-burn-ids"
	utxoAddressDictionarySchemaRelease                  = "utxo-address-dictionary"
	blockNonceClusteredSchemaRelease                    = "block-nonce-clustered"
	utxoCredentialDictionarySchemaRelease               = "utxo-credential-dictionary" //nolint:gosec // a migration name, not a credential
	poolOpCertClusteredSchemaRelease                    = "pool-opcert-clustered"
	scriptLockedSupplySchemaRelease                     = "script-locked-supply-aggregate"
	assetHoldingDeletedSlotSchemaRelease                = "asset-holding-deleted-slot"
	drepVotingPowerSchemaRelease                        = "drep-voting-power"
	drepPendingTotalsSchemaRelease                      = "drep-pending-credit"
	poolLiveStakeFundedSchemaRelease                    = "pool-live-stake-funded"
	indexerCborOffsetColumnsSchemaRelease               = "indexer-cbor-offset-columns"
	utxoSpendRowsSchemaRelease                          = "utxo-spend-rows"
	drepExpiringPowerSchemaRelease                      = "drep-expiring-power"
	poolExpiringStakeSchemaRelease                      = "pool-expiring-stake"
	mintedAssetSummarySchemaRelease                     = "minted-asset-summary"
	addressTransactionReferenceOnlySchemaRelease        = "address-transaction-reference-only"
	assetMintBurnEmptyNameSchemaRelease                 = "asset-mint-burn-empty-name"
	redeemerDataSchemaRelease                           = "redeemer-data-hash-index"
	accountDRepDelegationPositionSchemaRelease          = "account-drep-delegation-position"
	rewardOutputPendingRoundPartialSchemaRelease        = "reward-account-output-pending-round-partial-index"
	rewardOutputCredentialUnfoldedSchemaRelease         = "reward-account-output-credential-unfolded-index"
)

const mithrilRewardRepairPendingKey = "mithril_reward_repair_pending"

// alonzoEraID is the pparams.era_id value Alonzo rows carry. A migration is a
// frozen historical artifact, so it holds its own copy rather than importing
// gouroboros' alonzo.EraIdAlonzo: the two must agree, and a future upstream
// renumbering must not silently reclassify rows this backfill already read.
const alonzoEraID = 4

// schemaVersions keeps the released sequential identifiers 1 through 75
// unchanged and registers active-payload-indexes. Later migrations declare
// their name, stable version, and predecessor in a manifest.
type schemaVersion struct {
	Version int64
	Name    string
	Dir     string
	After   int64
}

var schemaVersions = []schemaVersion{
	{Version: 1, Name: initialSchemaRelease, Dir: "v1"},
	{Version: 2, Name: leiosKeySchemaRelease, Dir: "v2"},
	{Version: 3, Name: tokenRegistrySchemaRelease, Dir: "v3"},
	{Version: 4, Name: accountBaselineSchemaRelease, Dir: "v4"},
	{Version: 5, Name: leiosSnapshotKeySchemaRelease, Dir: "v5"},
	{
		Version: 6,
		Name:    governanceRatificationHistorySchemaRelease,
		Dir:     "v6",
	},
	{Version: 7, Name: accountDepositSchemaRelease, Dir: "v7"},
	{Version: 8, Name: committeeCredentialTagsSchemaRelease, Dir: "v8"},
	{
		Version: 9,
		Name:    committeeTermStartPresenceSchemaRelease,
		Dir:     "v9",
	},
	{Version: 10, Name: rewardSeedFailureSchemaRelease, Dir: "v10"},
	{Version: 11, Name: importedPoolBlockCountSchemaRelease, Dir: "v11"},
	{Version: 12, Name: poolDepositHeldSchemaRelease, Dir: "v12"},
	{Version: 13, Name: pointerAddressStakeSchemaRelease, Dir: "v13"},
	{Version: 14, Name: collateralAssociationSchemaRelease, Dir: "v14"},
	{
		Version: 15,
		Name:    rewardStakeVersionRestampSchemaRelease,
		Dir:     "v15",
	},
	{
		Version: 16,
		Name:    governanceProposalOptionalAnchorSchemaRelease,
		Dir:     "v16",
	},
	{
		Version: 17,
		Name:    governanceProposalDroppedSchemaRelease,
		Dir:     "v17",
	},
	{
		Version: 18,
		Name:    rewardSnapshotExcludedStakeSchemaRelease,
		Dir:     "v18",
	},
	{
		Version: 19,
		Name:    assetNameHexColumnDropSchemaRelease,
		Dir:     "v19",
	},
	{
		Version: 20,
		Name:    alonzoPParamsUnitSchemaRelease,
		Dir:     "v20",
	},
	{
		Version: 21,
		Name:    assetAmountFingerprintIndexDropSchemaRelease,
		Dir:     "v21",
	},
	{
		Version: 22,
		Name:    governanceVoteHistorySchemaRelease,
		Dir:     "v22",
	},
	{
		Version: 23,
		Name:    committeeZeroQuorumSchemaRelease,
		Dir:     "v23",
	},
	{
		Version: 24,
		Name:    rewardAdaPotsImportedFeesSchemaRelease,
		Dir:     "v24",
	},
	{
		Version: 25,
		Name:    mithrilRewardRepairCoverageSchemaRelease,
		Dir:     "v25",
	},
	{
		Version: 26,
		Name:    leiosKeyAgeSchemaRelease,
		Dir:     "v26",
	},
	{
		Version: 27,
		Name:    leiosImportedKeyAgeSchemaRelease,
		Dir:     "v27",
	},
	{
		Version: 28,
		Name:    leiosKeyRegistrationEpochSchemaRelease,
		Dir:     "v28",
	},
	{
		Version: 29,
		Name:    leiosSnapshotRegistrationEpochBackfillSchemaRelease,
		Dir:     "v29",
	},
	{
		Version: 30,
		Name:    rewardOutputFoldedSchemaRelease,
		Dir:     "v30",
	},
	{
		Version: 31,
		Name:    rewardCreditRoundTableSchemaRelease,
		Dir:     "v31",
	},
	{
		Version: 32,
		Name:    rewardLeaderDeficitSchemaRelease,
		Dir:     "v32",
	},
	{
		Version: 33,
		Name:    governanceProposalOrderSchemaRelease,
		Dir:     "v33",
	},
	{Version: 34, Name: "leios-transaction-ledger-context", Dir: "v34"},
	{Version: 35, Name: accountDRepClearSchemaRelease, Dir: "v35"},
	{
		Version: 36,
		Name:    committeeHotAuthorizationPruneOrderSchemaRelease,
		Dir:     "v36",
	},
	{Version: 37, Name: drepExpiryHistorySchemaRelease, Dir: "v37"},
	{Version: 38, Name: poolRelayTypeSchemaRelease, Dir: "v38"},
	{Version: 39, Name: midnightRollbackJournalSchemaRelease, Dir: "v39"},
	{Version: 40, Name: drepDormancyStateSchemaRelease, Dir: "v40"},
	{Version: 41, Name: drepDelegatorStateSchemaRelease, Dir: "v41"},
	{Version: 42, Name: utxoAddressIdentitySchemaRelease, Dir: "v42"},
	{Version: 43, Name: poolRegistrationIdentitySchemaRelease, Dir: "v43"},
	{
		Version: 44,
		Name:    committeeRenewalTermStartSchemaRelease,
		Dir:     "v44",
	},
	{Version: 45, Name: scriptIndexSchemaRelease, Dir: "v45"},
	{
		Version: 46,
		Name:    addressTransactionCredentialKindSchemaRelease,
		Dir:     "v46",
	},
	{
		Version: 47,
		Name:    rewardStakeInputCredentialIndexSchemaRelease,
		Dir:     "v47",
	},
	{Version: 48, Name: governanceVoteCastSchemaRelease, Dir: "v48"},
	{Version: 49, Name: opCertCounterEncodingSchemaRelease, Dir: "v49"},
	{Version: 50, Name: utxoSpenderPartialIndexSchemaRelease, Dir: "v50"},
	{Version: 51, Name: leiosKeyLookupIndexSchemaRelease, Dir: "v51"},
	{Version: 52, Name: backfillCheckpointIdentitySchemaRelease, Dir: "v52"},
	{Version: 53, Name: utxoStakingPartialIndexSchemaRelease, Dir: "v53"},
	{
		Version: 54,
		Name:    rewardOutputCredentialPendingIndexSchemaRelease,
		Dir:     "v54",
	},
	{Version: 55, Name: poolSnapshotVrfKeySchemaRelease, Dir: "v55"},
	{Version: 56, Name: blockNonceSlotIndexSchemaRelease, Dir: "v56"},
	{Version: 57, Name: rewardOutputIndexReshapeSchemaRelease, Dir: "v57"},
	{Version: 58, Name: metadataLabelSlotIndexSchemaRelease, Dir: "v58"},
	{Version: 59, Name: stakeBookkeepingIndexDropSchemaRelease, Dir: "v59"},
	{Version: 60, Name: utxoSpentStakingIndexSchemaRelease, Dir: "v60"},
	{Version: 61, Name: utxoTransactionIdentitySchemaRelease, Dir: "v61"},
	{Version: 62, Name: poolRelayIPv6NetworkOrderSchemaRelease, Dir: "v62"},
	{Version: 63, Name: datumHashIndexDropSchemaRelease, Dir: "v63"},
	{Version: 64, Name: epochStakesIndexSchemaRelease, Dir: "v64"},
	{Version: 65, Name: scriptHashIndexDropSchemaRelease, Dir: "v65"},
	{Version: 66, Name: governanceVoteTombstoneSchemaRelease, Dir: "v66"},
	{Version: 67, Name: poolCurrentStateSchemaRelease, Dir: "v67"},
	{Version: 68, Name: poolRetirementEpochIndexSchemaRelease, Dir: "v68"},
	{Version: 69, Name: ledgerStateDrainSchemaRelease, Dir: "v69"},
	{Version: 70, Name: immutableDBSchemaRelease, Dir: "v70"},
	{Version: 71, Name: utxoAddressOrderSchemaRelease, Dir: "v71"},
	{Version: 72, Name: rewardJournalCredentialIndexSchemaRelease, Dir: "v72"},
	{Version: 73, Name: assetIdentityHoldingsSchemaRelease, Dir: "v73"},
	{Version: 74, Name: utxoAddressPrefixIndexDropSchemaRelease, Dir: "v74"},
	{Version: 75, Name: indexerOffsetsSchemaRelease, Dir: "v75"},
	{
		Version: StableVersion(activePayloadIndexSchemaRelease),
		Name:    activePayloadIndexSchemaRelease,
		Dir:     "v76",
		After:   75,
	},
}

func orderedSchemaVersions(versions []schemaVersion) ([]schemaVersion, error) {
	byVersion := make(map[int64]schemaVersion, len(versions))
	seenVersions := make(map[int64]struct{}, len(versions))
	for _, version := range versions {
		if version.Version <= 0 {
			return nil, fmt.Errorf(
				"%w: invalid migration version %d",
				ErrInvalidRegistry,
				version.Version,
			)
		}
		if _, exists := seenVersions[version.Version]; exists {
			return nil, fmt.Errorf(
				"%w: duplicate version %d",
				ErrInvalidRegistry,
				version.Version,
			)
		}
		seenVersions[version.Version] = struct{}{}
		after := version.After
		if version.Version <= lastSequentialVersion {
			after = version.Version - 1
		}
		version.After = after
		byVersion[version.Version] = version
	}

	children := make(map[int64][]schemaVersion, len(versions))
	for _, version := range byVersion {
		if version.After != 0 {
			if _, exists := byVersion[version.After]; !exists {
				return nil, fmt.Errorf(
					"%w: version %d follows unregistered version %d",
					ErrInvalidRegistry,
					version.Version,
					version.After,
				)
			}
		}
		children[version.After] = append(children[version.After], version)
	}
	for parent := range children {
		sort.Slice(children[parent], func(i, j int) bool {
			return children[parent][i].Version < children[parent][j].Version
		})
	}

	roots := children[0]
	if len(roots) != 1 {
		return nil, fmt.Errorf(
			"%w: migration registry must have one initial version, got %d",
			ErrInvalidRegistry,
			len(roots),
		)
	}
	if roots[0].Version != 1 {
		return nil, fmt.Errorf(
			"%w: initial migration must have version 1, got %d",
			ErrInvalidRegistry,
			roots[0].Version,
		)
	}
	ordered := make([]schemaVersion, 0, len(versions))
	ready := append([]schemaVersion(nil), roots...)
	for len(ready) > 0 {
		sort.Slice(ready, func(i, j int) bool {
			return ready[i].Version < ready[j].Version
		})
		version := ready[0]
		ready = ready[1:]
		ordered = append(ordered, version)
		ready = append(ready, children[version.Version]...)
	}
	if len(ordered) != len(versions) {
		return nil, fmt.Errorf(
			"%w: migration predecessors contain a cycle",
			ErrInvalidRegistry,
		)
	}
	return ordered, nil
}

type schemaManifest struct {
	Version int64  `json:"version"`
	Name    string `json:"name"`
	After   int64  `json:"after"`
}

func allSchemaVersions() ([]schemaVersion, error) {
	return schemaVersionsFrom(migrationSQL, schemaVersions)
}

func schemaVersionsFrom(
	resources fs.FS,
	base []schemaVersion,
) ([]schemaVersion, error) {
	versions := append([]schemaVersion(nil), base...)
	manifests, err := fs.Glob(resources, "migration-manifests/*.json")
	if err != nil {
		return nil, fmt.Errorf("list schema migration manifests: %w", err)
	}
	for _, manifestPath := range manifests {
		data, err := fs.ReadFile(resources, manifestPath)
		if err != nil {
			return nil, fmt.Errorf("read migration manifest %s: %w", manifestPath, err)
		}
		var manifest schemaManifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			return nil, fmt.Errorf("parse migration manifest %s: %w", manifestPath, err)
		}
		if manifest.Version <= lastSequentialVersion {
			return nil, fmt.Errorf(
				"%w: migration manifest %s uses reserved version %d",
				ErrInvalidRegistry,
				manifestPath,
				manifest.Version,
			)
		}
		versions = append(versions, schemaVersion{
			Version: manifest.Version,
			Name:    manifest.Name,
			Dir:     fmt.Sprintf("v%d", manifest.Version),
			After:   manifest.After,
		})
	}
	return versions, nil
}

// SQLiteRegistry returns the checked-in SQLite migration registry.
func SQLiteRegistry() ([]Migration, error) {
	return registryForDialect("sqlite")
}

// PostgresRegistry and MySQLRegistry expose the same v1alpha1 schema contract
// with backend-native type and identity syntax. Keeping the migration
// registry shared prevents the three providers from drifting at the schema
// boundary while allowing each engine to execute its own DDL.
func PostgresRegistry() ([]Migration, error) {
	return registryForDialect("postgres")
}

func MySQLRegistry() ([]Migration, error) {
	return registryForDialect("mysql")
}

func registryForDialect(dialect string) ([]Migration, error) {
	registeredVersions, err := allSchemaVersions()
	if err != nil {
		return nil, err
	}
	versions, err := orderedSchemaVersions(registeredVersions)
	if err != nil {
		return nil, err
	}
	loaded := make([]SQL, 0, len(versions))
	// Every CREATE TABLE lives in the initial version, and MySQL's translation
	// reads them to learn which columns are blobs. A later version indexing an
	// existing blob column carries no CREATE TABLE of its own, so it is
	// translated against the schema as a whole rather than against its own
	// statements -- otherwise MySQL would be handed a BLOB key with no prefix
	// length, which it rejects.
	var wholeSchema []string
	for _, version := range versions {
		expand, err := loadSQL(version.Dir + "/sqlite/expand.sql")
		if err != nil {
			return nil, err
		}
		contract, err := loadOptionalSQL(version.Dir + "/sqlite/contract.sql")
		if err != nil {
			return nil, err
		}
		loaded = append(loaded, SQL{Expand: expand, Contract: contract})
		wholeSchema = append(wholeSchema, expand...)
		wholeSchema = append(wholeSchema, contract...)
	}

	ret := make([]Migration, 0, len(versions))
	for index, version := range versions {
		sqlForDialect := loaded[index]
		if dialect != "sqlite" {
			nativeExpand, nativeExpandErr := loadOptionalSQL(
				version.Dir + "/" + dialect + "/expand.sql",
			)
			nativeContract, nativeContractErr := loadOptionalSQL(
				version.Dir + "/" + dialect + "/contract.sql",
			)
			if nativeExpandErr != nil {
				return nil, nativeExpandErr
			}
			if nativeContractErr != nil {
				return nil, nativeContractErr
			}
			// Native SQL replaces only the translated statements; the
			// migration still takes its backfill below.
			if nativeExpand != nil || nativeContract != nil {
				sqlForDialect = SQL{
					Expand:   nativeExpand,
					Contract: nativeContract,
				}
			} else {
				sqlForDialect.Expand = translateSchemaSQLInSchema(
					loaded[index].Expand,
					dialect,
					wholeSchema,
				)
				sqlForDialect.Contract = translateSchemaSQLInSchema(
					loaded[index].Contract,
					dialect,
					wholeSchema,
				)
			}
		}
		migration := Migration{
			Version:          version.Version,
			After:            version.After,
			Name:             version.Name,
			BackfillRevision: "none",
			SQL: map[string]SQL{
				dialect: sqlForDialect,
			},
		}
		if version.Name == committeeTermStartPresenceSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = committeeTermStartBackfill
		}
		if version.Name == addressTransactionCredentialKindSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = addressTransactionCredentialKindBackfill
		}
		// MySQL indexes blob and text columns by prefix, and a prefix index
		// never covers its column, so the pending-credit covering index would
		// cost every reward output write there and save no table fetch.
		if version.Name == rewardOutputCredentialPendingIndexSchemaRelease &&
			dialect == "mysql" {
			migration.SQL[dialect] = SQL{}
		}
		// MySQL has no partial indexes, so its open-span read stays on the
		// credential index.
		if version.Name == boundaryReadPartialIndexesSchemaRelease &&
			dialect == "mysql" {
			migration.SQL[dialect] = SQL{}
		}
		// MySQL has no partial indexes, so it keeps the pending-round index
		// over every reward output.
		if version.Name == rewardOutputPendingRoundPartialSchemaRelease &&
			dialect == "mysql" {
			migration.SQL[dialect] = SQL{}
		}
		// MySQL has no partial indexes. It keeps the one credential index
		// over every reward output and never defers it.
		if version.Name == rewardOutputCredentialUnfoldedSchemaRelease &&
			dialect == "mysql" {
			migration.SQL[dialect] = SQL{}
		}
		// MySQL has no partial indexes and keeps the full indexes its
		// foreign keys require.
		if version.Name == utxoSpenderPartialIndexSchemaRelease &&
			dialect != "mysql" {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoSpenderPartialIndexBackfill
		}
		if version.Name == utxoStakingPartialIndexSchemaRelease &&
			dialect != "mysql" {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoStakingPartialIndexBackfill
		}
		// MySQL replaces the index with a single-column one from its native
		// v60 resource, so only the partial-index engines backfill.
		if version.Name == utxoSpentStakingIndexSchemaRelease &&
			dialect != "mysql" {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoSpentStakingIndexBackfill
		}
		if version.Name == utxoAddressOrderSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoAddressOrderBackfill
		}
		if version.Name == utxoCreatedPositionSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoCreatedPositionBackfill
		}
		if version.Name == poolLiveStakeSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = poolLiveStakeBackfill
			migration.BatchSize = poolLiveStakeBatchPools
		}
		if version.Name == utxoTransactionIdentitySchemaRelease {
			migration.BackfillRevision = "1"
			migration.BatchSize = utxoIdentityBatchSize
			migration.Backfill = utxoTransactionIdentityBackfill(dialect)
		}
		if version.Name == poolRelayIPv6NetworkOrderSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = poolRelayIPv6NetworkOrderBackfill
		}
		if version.Name == poolCurrentStateSchemaRelease {
			migration.BackfillRevision = "1"
			migration.BatchSize = poolCurrentStateBatchPools
			migration.Backfill = poolCurrentStateBackfill
		}
		if version.Name == scriptLockedSupplySchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = scriptLockedSupplyBackfill
		}
		if version.Name == poolDepositHeldSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = poolDepositHeldBackfill
		}
		if version.Name == rewardStakeVersionRestampSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = rewardStakeVersionRestampBackfill
		}
		if version.Name == governanceProposalDroppedSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = governanceProposalDroppedBackfill
		}
		if version.Name == alonzoPParamsUnitSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = alonzoPParamsUnitBackfill
		}
		if version.Name == rewardAdaPotsImportedFeesSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = importedRewardRepairBackfill
		}
		if version.Name == mithrilRewardRepairCoverageSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = mithrilRewardRepairCoverageBackfill
		}
		if version.Name == rewardCreditRoundTableSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = rewardCreditRoundBackfill
		}
		if version.Name == accountDRepClearSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = accountDRepClearBackfill
		}
		if version.Name == committeeRenewalTermStartSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = committeeRenewalTermStartBackfill
		}
		if version.Name == assetIdentityHoldingsSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = assetIdentityHoldingsBackfill(dialect)
			migration.BatchSize = assetIdentityHoldingsBatchSize
		}
		if version.Name == appliedTransactionBlockIdentitySchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = appliedTransactionBlockIdentityBackfill(dialect)
			migration.BatchSize = appliedTransactionBlockIdentityBatchSize
		}
		if version.Name == rewardOutputNaturalKeySchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = rewardOutputNaturalKeyBackfill(dialect)
			migration.BatchSize = rewardOutputNaturalKeyBatchSize
		}
		if version.Name == utxoEdgeClusteredSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoEdgeClusteredBackfill(dialect)
			migration.BatchSize = utxoEdgeClusteredBatchSize
		}
		if version.Name == assetMintBurnIDsSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = assetMintBurnIDsBackfill(dialect)
			migration.BatchSize = assetMintBurnIDsBatchSize
		}
		if version.Name == utxoAddressDictionarySchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoAddressDictionaryBackfill(dialect)
			migration.BatchSize = utxoAddressDictionaryBatchSize
		}
		if version.Name == blockNonceClusteredSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = blockNonceClusteredBackfill(dialect)
			migration.BatchSize = blockNonceClusteredBatchSize
		}
		if version.Name == utxoCredentialDictionarySchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoCredentialDictionaryBackfill(dialect)
			migration.BatchSize = utxoCredentialDictionaryBatchSize
		}
		if version.Name == poolOpCertClusteredSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = poolOpCertClusteredBackfill(dialect)
			migration.BatchSize = poolOpCertClusteredBatchSize
		}
		if version.Name == accountDRepDelegationPositionSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = accountDRepDelegationPositionBackfill
			migration.BatchSize = accountDRepDelegationPositionBatchSize
		}
		if version.Name == assetHoldingDeletedSlotSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = assetHoldingDeletedSlotBackfill(dialect)
			migration.BatchSize = assetHoldingDeletedSlotBatchSize
		}
		if version.Name == drepVotingPowerSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = drepVotingPowerBackfill(dialect)
		}
		if version.Name == drepPendingTotalsSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = drepPendingCreditBackfill(dialect)
		}
		if version.Name == poolLiveStakeFundedSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = poolLiveStakeFundedBackfill
			migration.BatchSize = poolLiveStakeBatchPools
		}
		if version.Name == indexerCborOffsetColumnsSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = indexerCborOffsetBackfill(dialect)
			migration.BatchSize = indexerCborOffsetBatchSize
		}
		if version.Name == utxoSpendRowsSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = utxoSpendRowsBackfill(dialect)
			migration.BatchSize = utxoSpendRowsBatchSize
		}
		if version.Name == drepExpiringPowerSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = drepExpiringPowerBackfill(dialect)
		}
		if version.Name == poolExpiringStakeSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = poolExpiringStakeBackfill
		}
		if version.Name == mintedAssetSummarySchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = mintedAssetSummaryBackfill
			migration.BatchSize = mintedAssetSummaryBatchPolicies
		}
		if version.Name == addressTransactionReferenceOnlySchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = addressTransactionReferenceOnlyBackfill
			migration.BatchSize = addressTransactionReferenceOnlyBatchSize
		}
		if version.Name == assetMintBurnEmptyNameSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = assetMintBurnEmptyNameBackfill
			migration.BatchSize = assetMintBurnEmptyNameBatchSize
		}
		if version.Name == redeemerDataSchemaRelease {
			migration.BackfillRevision = "1"
			migration.Backfill = redeemerDataBackfill(dialect)
			migration.BatchSize = redeemerDataBatchSize
		}
		ret = append(ret, migration)
	}
	if err := validateRegistry(ret, dialect); err != nil {
		return nil, err
	}
	return ret, nil
}

func accountDRepClearBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	if batch.Cursor != "" {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT cbor, added_slot FROM pparams
WHERE era_id = ? ORDER BY added_slot ASC, id ASC`), conway.EraIdConway)
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read Conway protocol parameters: %w",
			err,
		)
	}
	var boundary uint64
	foundBoundary := false
	if err := func() error {
		defer rows.Close()
		for rows.Next() {
			var data []byte
			var addedSlot int64
			if err := rows.Scan(&data, &addedSlot); err != nil {
				return err
			}
			var fields []cbor.RawMessage
			if _, err := cbor.Decode(data, &fields); err != nil {
				return fmt.Errorf(
					"decode Conway protocol parameters at slot %d: %w",
					addedSlot,
					err,
				)
			}
			if len(fields) <= 12 {
				return fmt.Errorf(
					"decode Conway protocol parameters at slot %d: missing protocol version",
					addedSlot,
				)
			}
			var version common.ProtocolParametersProtocolVersion
			if _, err := cbor.Decode(fields[12], &version); err != nil {
				return fmt.Errorf(
					"decode Conway protocol version at slot %d: %w",
					addedSlot,
					err,
				)
			}
			if version.Major == 10 {
				if addedSlot < 0 {
					return fmt.Errorf(
						"negative PV10 boundary slot %d", addedSlot,
					)
				}
				boundary = uint64(addedSlot)
				foundBoundary = true
				break
			}
		}
		return rows.Err()
	}(); err != nil {
		return BatchResult{}, err
	}
	if !foundBoundary {
		return BatchResult{Cursor: "checked", Done: true}, nil
	}

	var rawBoundary string
	err = batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT value FROM sync_state WHERE sync_key = ?`),
		"mithril_ledger_slot").Scan(&rawBoundary)
	if errors.Is(err, sql.ErrNoRows) {
		return BatchResult{}, errors.New(
			"PV10 DRep clear history is unavailable; resync is required",
		)
	}
	if err != nil {
		return BatchResult{}, fmt.Errorf("read Mithril boundary: %w", err)
	}
	mithrilBoundary, err := strconv.ParseUint(rawBoundary, 10, 64)
	if err != nil || mithrilBoundary < boundary {
		return BatchResult{}, errors.New(
			"PV10 DRep clear history is unavailable; resync is required",
		)
	}
	var incomplete int64
	if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
WITH registration_event AS (
    SELECT credential_tag, staking_key, added_slot FROM stake_registration
    UNION ALL SELECT credential_tag, staking_key, added_slot
        FROM stake_registration_delegation
    UNION ALL SELECT credential_tag, staking_key, added_slot
        FROM stake_vote_registration_delegation
    UNION ALL SELECT credential_tag, staking_key, added_slot
        FROM vote_registration_delegation
    UNION ALL SELECT credential_tag, staking_key, added_slot FROM registration
), deregistration_event AS (
    SELECT credential_tag, staking_key, added_slot FROM stake_deregistration
    UNION ALL SELECT credential_tag, staking_key, added_slot FROM deregistration
)
SELECT COUNT(*) FROM account a
WHERE a.created_slot <= ?
  AND NOT EXISTS (
      SELECT 1 FROM account_import_baseline b
      WHERE b.credential_tag = a.credential_tag
        AND b.staking_key = a.staking_key
        AND b.added_slot = ?
  )
  AND (a.active = TRUE OR NOT EXISTS (
      SELECT 1 FROM deregistration_event d
      WHERE d.credential_tag = a.credential_tag
        AND d.staking_key = a.staking_key
        AND d.added_slot <= ?
        AND d.added_slot > COALESCE((
            SELECT MAX(r.added_slot) FROM registration_event r
            WHERE r.credential_tag = a.credential_tag
              AND r.staking_key = a.staking_key
              AND r.added_slot <= ?
        ), -1)
  ))`), mithrilBoundary, mithrilBoundary, mithrilBoundary,
		mithrilBoundary).Scan(&incomplete); err != nil {
		return BatchResult{}, fmt.Errorf(
			"verify Mithril account baseline: %w",
			err,
		)
	}
	if incomplete != 0 {
		return BatchResult{}, fmt.Errorf(
			"mithril account baseline is incomplete for %d credentials; resync is required",
			incomplete,
		)
	}
	return BatchResult{Cursor: "checked", Done: true}, nil
}

// rewardCreditRoundBackfill moves the legacy JSON round list into its indexed
// table before normal readers switch to the table. The list is small in usual
// operation, but the cursor makes the copy resumable if a database already
// accumulated many rounds.
func rewardCreditRoundBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var raw string
	err := batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT value FROM sync_state WHERE sync_key = ?`),
		models.PendingRewardCreditRoundsKey,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return BatchResult{Done: true}, nil
	}
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read legacy reward credit rounds: %w",
			err,
		)
	}
	rounds := make([]models.RewardCreditRound, 0)
	if err := json.Unmarshal([]byte(raw), &rounds); err != nil {
		return BatchResult{}, fmt.Errorf(
			"decode legacy reward credit rounds: %w",
			err,
		)
	}
	if rounds == nil {
		rounds = make([]models.RewardCreditRound, 0)
	}
	start := 0
	if batch.Cursor != "" {
		parsed, err := strconv.Atoi(batch.Cursor)
		if err != nil || parsed < 0 || parsed > len(rounds) {
			return BatchResult{}, fmt.Errorf(
				"invalid reward credit round backfill cursor %q",
				batch.Cursor,
			)
		}
		start = parsed
	}
	end := min(start+batch.Limit, len(rounds))
	for _, round := range rounds[start:end] {
		if round.SnapshotEpoch > uint64(1<<63-1) ||
			round.BoundarySlot > uint64(1<<63-1) {
			return BatchResult{}, fmt.Errorf(
				"legacy reward credit round exceeds SQL integer range: epoch %d slot %d",
				round.SnapshotEpoch,
				round.BoundarySlot,
			)
		}
		if _, err := batch.Tx.ExecContext(
			ctx,
			batch.Rebind(`INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot) VALUES (?, ?)`),
			int64(round.SnapshotEpoch),
			int64(round.BoundarySlot),
		); err != nil {
			return BatchResult{}, fmt.Errorf(
				"copy legacy reward credit round: %w",
				err,
			)
		}
	}
	if end == len(rounds) {
		if _, err := batch.Tx.ExecContext(
			ctx,
			batch.Rebind(`DELETE FROM sync_state WHERE sync_key = ?`),
			models.PendingRewardCreditRoundsKey,
		); err != nil {
			return BatchResult{}, fmt.Errorf(
				"remove legacy reward credit rounds: %w",
				err,
			)
		}
		return BatchResult{
			Cursor: strconv.Itoa(end),
			Rows:   int64(end - start),
			Done:   true,
		}, nil
	}
	return BatchResult{Cursor: strconv.Itoa(end), Rows: int64(end - start)}, nil
}

// importedRewardRepairBackfill marks legacy Mithril databases whose imported
// reward-pot row predates the anchor fee basis. The original anchor ledger
// state is no longer present in metadata, so serving those databases before
// reconciling from a newer certified snapshot would preserve incorrect reward
// balances. The marker is consumed only after a successful in-place Mithril
// catch-up; no database files or chain history are discarded.
func importedRewardRepairBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var rawSlot string
	err := batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT value FROM sync_state WHERE sync_key = ?`),
		"mithril_ledger_slot",
	).Scan(&rawSlot)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && rawSlot == "") {
		return BatchResult{Done: true}, nil
	}
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read Mithril ledger anchor for reward repair: %w", err,
		)
	}
	anchorSlot, err := strconv.ParseUint(rawSlot, 10, 64)
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"parse Mithril ledger anchor %q for reward repair: %w",
			rawSlot, err,
		)
	}
	var needsRepair bool
	if err := batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT EXISTS (
    SELECT 1 FROM reward_ada_pots
    WHERE captured_slot = ? AND imported_epoch_fees IS NULL
)`),
		anchorSlot,
	).Scan(&needsRepair); err != nil {
		return BatchResult{}, fmt.Errorf(
			"check imported reward-pot repair eligibility: %w", err,
		)
	}
	if !needsRepair {
		return BatchResult{Done: true}, nil
	}
	var existing string
	err = batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT value FROM sync_state WHERE sync_key = ?`),
		mithrilRewardRepairPendingKey,
	).Scan(&existing)
	if err == nil {
		if existing != "1" {
			if _, err := batch.Tx.ExecContext(
				ctx,
				batch.Rebind(`UPDATE sync_state SET value = ? WHERE sync_key = ?`),
				"1", mithrilRewardRepairPendingKey,
			); err != nil {
				return BatchResult{}, fmt.Errorf(
					"update Mithril reward repair marker: %w", err,
				)
			}
		}
		return BatchResult{Rows: 1, Done: true}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return BatchResult{}, fmt.Errorf(
			"read Mithril reward repair marker: %w", err,
		)
	}
	if _, err := batch.Tx.ExecContext(
		ctx,
		batch.Rebind(`INSERT INTO sync_state (sync_key, value) VALUES (?, ?)`),
		mithrilRewardRepairPendingKey,
		"1",
	); err != nil {
		return BatchResult{}, fmt.Errorf(
			"set Mithril reward repair marker: %w", err,
		)
	}
	return BatchResult{Rows: 1, Done: true}, nil
}

// mithrilRewardRepairCoverageBackfill catches legacy Mithril databases whose
// anchor reward-pot row was not written by older import paths. Version 24 can
// identify the common case by its row, but a missing row must not make an
// already-imported database look repaired: the anchor itself is durable proof
// that its reward state came from Mithril and needs reconciliation unless the
// imported epoch now carries the fee basis added in version 24.
func mithrilRewardRepairCoverageBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var rawSlot string
	err := batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT value FROM sync_state WHERE sync_key = ?`),
		"mithril_ledger_slot",
	).Scan(&rawSlot)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && rawSlot == "") {
		return BatchResult{Done: true}, nil
	}
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read Mithril ledger anchor for reward repair coverage: %w", err,
		)
	}
	anchorSlot, err := strconv.ParseUint(rawSlot, 10, 64)
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"parse Mithril ledger anchor %q for reward repair coverage: %w",
			rawSlot, err,
		)
	}
	var hasFeeBasis bool
	if err := batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT EXISTS (
    SELECT 1 FROM reward_ada_pots
    WHERE captured_slot = ? AND imported_epoch_fees IS NOT NULL
)`),
		anchorSlot,
	).Scan(&hasFeeBasis); err != nil {
		return BatchResult{}, fmt.Errorf(
			"check Mithril imported fee basis for reward repair: %w", err,
		)
	}
	if hasFeeBasis {
		return BatchResult{Done: true}, nil
	}
	var existing string
	err = batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT value FROM sync_state WHERE sync_key = ?`),
		mithrilRewardRepairPendingKey,
	).Scan(&existing)
	if err == nil {
		if existing != "1" {
			if _, err := batch.Tx.ExecContext(
				ctx,
				batch.Rebind(`UPDATE sync_state SET value = ? WHERE sync_key = ?`),
				"1", mithrilRewardRepairPendingKey,
			); err != nil {
				return BatchResult{}, fmt.Errorf(
					"update Mithril reward repair marker: %w", err,
				)
			}
		}
		return BatchResult{Rows: 1, Done: true}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return BatchResult{}, fmt.Errorf(
			"read Mithril reward repair marker: %w", err,
		)
	}
	if _, err := batch.Tx.ExecContext(
		ctx,
		batch.Rebind(`INSERT INTO sync_state (sync_key, value) VALUES (?, ?)`),
		mithrilRewardRepairPendingKey,
		"1",
	); err != nil {
		return BatchResult{}, fmt.Errorf(
			"set Mithril reward repair marker: %w", err,
		)
	}
	return BatchResult{Rows: 1, Done: true}, nil
}

func alonzoPParamsUnitBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var existing string
	err := batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT value FROM node_settings_gate WHERE name = ?`),
		nodesettings.AlonzoPParamsUnitGateName,
	).Scan(&existing)
	switch {
	case err == nil:
		return BatchResult{Done: true}, nil
	case !errors.Is(err, sql.ErrNoRows):
		return BatchResult{}, fmt.Errorf(
			"read Alonzo protocol-parameter unit marker: %w",
			err,
		)
	}

	var alonzoRows int64
	if err := batch.Tx.QueryRowContext(
		ctx,
		batch.Rebind(`SELECT COUNT(*) FROM pparams WHERE era_id = ?`),
		alonzoEraID,
	).Scan(&alonzoRows); err != nil {
		return BatchResult{}, fmt.Errorf(
			"classify persisted Alonzo protocol parameters: %w",
			err,
		)
	}
	unit := nodesettings.AlonzoPParamsUnitWordV1
	if alonzoRows > 0 {
		unit = nodesettings.AlonzoPParamsUnitLegacyByteV0
	}
	if _, err := batch.Tx.ExecContext(
		ctx,
		batch.Rebind(`INSERT INTO node_settings_gate (
    name, value, recorded_epoch, recorded_slot
) VALUES (?, ?, 0, 0)`),
		nodesettings.AlonzoPParamsUnitGateName,
		unit,
	); err != nil {
		return BatchResult{}, fmt.Errorf(
			"record Alonzo protocol-parameter unit marker: %w",
			err,
		)
	}
	return BatchResult{Rows: 1, Done: true}, nil
}

// governanceProposalDroppedBackfill records every proposal this database
// already expired as also already dropped, stamping the drop at the expiry it
// was refunded at.
//
// Before v17 the epoch tick refunded an expired proposal's deposit in the
// same tick that marked it expired, so on an upgraded database every
// `expired_epoch` row has had its deposit returned. The new drop step selects
// on `dropped_epoch IS NULL`, which without this backfill matches all of
// them and refunds each a second time at the first boundary after the
// upgrade. Stamping dropped_epoch/dropped_slot from expired_epoch/
// expired_slot also keeps rollback consistent, since
// DeleteGovernanceProposalsAfterSlot clears both by the same slot bound.
//
// The proposal ID cursor makes each batch independently resumable, and the
// NOT EXISTS predicate makes replay non-destructive.
func governanceProposalDroppedBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse governance proposal drop backfill cursor: %w",
				err,
			)
		}
		lastID = parsed
	}
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT id, expired_epoch, expired_slot FROM governance_proposal
WHERE id > ? AND expired_epoch IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM governance_proposal_drop
    WHERE governance_proposal_drop.proposal_id = governance_proposal.id
  )
ORDER BY id LIMIT ?`), lastID, batch.Limit)
	if err != nil {
		return BatchResult{}, err
	}
	defer rows.Close()
	type droppedRow struct {
		id    int64
		epoch sql.NullInt64
		slot  sql.NullInt64
	}
	var pending []droppedRow
	for rows.Next() {
		var row droppedRow
		if err := rows.Scan(&row.id, &row.epoch, &row.slot); err != nil {
			return BatchResult{}, err
		}
		pending = append(pending, row)
	}
	if err := rows.Err(); err != nil {
		return BatchResult{}, err
	}
	if len(pending) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	for _, row := range pending {
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(`
INSERT INTO governance_proposal_drop (
    proposal_id, dropped_epoch, dropped_slot
) VALUES (?, ?, ?)`), row.id, row.epoch, row.slot); err != nil {
			return BatchResult{}, err
		}
	}
	return BatchResult{
		Cursor: strconv.FormatInt(pending[len(pending)-1].id, 10),
		Rows:   int64(len(pending)),
	}, nil
}

type poolDepositPosition struct {
	slot, blockIndex, certIndex int64
}

type poolDepositRegistration struct {
	id              int64
	position        poolDepositPosition
	historyComplete bool
	held            sql.NullString
	amount          sql.NullString
}

type poolDepositRetirement struct {
	position        poolDepositPosition
	historyComplete bool
	epoch           int64
}

func poolDepositPositionBeforeOrEqual(a, b poolDepositPosition) bool {
	if a.slot != b.slot {
		return a.slot < b.slot
	}
	if a.blockIndex != b.blockIndex {
		return a.blockIndex < b.blockIndex
	}
	return a.certIndex <= b.certIndex
}

// poolRelayIPv6NetworkOrderBackfill swaps the bytes of each 32-bit word of
// every stored IPv6 relay address that was written in the ledger's wire
// order. The migration version, not the bytes, decides which rows are old: the
// runner applies it once per database. Genesis relays are excluded because
// they were parsed from text and already hold network order; a genesis
// registration is the one with no certificate and slot zero.
func poolRelayIPv6NetworkOrderBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse pool relay IPv6 cursor: %w",
				err,
			)
		}
		lastID = parsed
	}
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT r.id, r.ipv6
FROM pool_registration_relay r
JOIN pool_registration p ON p.id = r.pool_registration_id
WHERE r.id > ?
  AND r.ipv6 IS NOT NULL
  AND NOT (p.added_slot = 0 AND COALESCE(p.certificate_id, 0) = 0)
ORDER BY r.id
LIMIT ?`), lastID, batch.Limit)
	if err != nil {
		return BatchResult{}, fmt.Errorf("read pool relay IPv6 rows: %w", err)
	}
	defer rows.Close()
	type relayRow struct {
		id   int64
		ipv6 []byte
	}
	var batchRows []relayRow
	for rows.Next() {
		var row relayRow
		if err := rows.Scan(&row.id, &row.ipv6); err != nil {
			return BatchResult{}, err
		}
		batchRows = append(batchRows, row)
	}
	if err := rows.Err(); err != nil {
		return BatchResult{}, err
	}
	if len(batchRows) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	for _, row := range batchRows {
		if len(row.ipv6) != net.IPv6len {
			continue
		}
		swapped := common.PoolRelayIpv6WireOrder(net.IP(row.ipv6))
		if _, err := batch.Tx.ExecContext(
			ctx,
			batch.Rebind(
				"UPDATE pool_registration_relay SET ipv6 = ? WHERE id = ?",
			),
			[]byte(swapped),
			row.id,
		); err != nil {
			return BatchResult{}, fmt.Errorf(
				"rewrite pool relay %d IPv6: %w",
				row.id,
				err,
			)
		}
	}
	return BatchResult{
		Cursor: strconv.FormatInt(batchRows[len(batchRows)-1].id, 10),
		Rows:   int64(len(batchRows)),
		Done:   len(batchRows) < batch.Limit,
	}, nil
}

// poolDepositHeldBackfill reconstructs psDeposits from the persisted
// registration and retirement history. A registration after a completed reap
// starts a new deposit cycle; all other registrations carry the preceding
// cycle's held amount. The pool ID cursor makes each batch independently
// resumable, and the NULL predicate makes replay non-destructive.
func poolDepositHeldBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse pool deposit backfill cursor: %w",
				err,
			)
		}
		lastID = parsed
	}
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(
		"SELECT id FROM pool WHERE id > ? ORDER BY id LIMIT ?",
	), lastID, batch.Limit)
	if err != nil {
		return BatchResult{}, err
	}
	defer rows.Close()
	var poolIDs []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return BatchResult{}, err
		}
		poolIDs = append(poolIDs, id)
	}
	if err := rows.Err(); err != nil {
		return BatchResult{}, err
	}
	if len(poolIDs) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	for _, poolID := range poolIDs {
		if err := backfillPoolDeposits(ctx, batch, poolID); err != nil {
			return BatchResult{}, err
		}
	}
	return BatchResult{
		Cursor: strconv.FormatInt(poolIDs[len(poolIDs)-1], 10),
		Rows:   int64(len(poolIDs)),
	}, nil
}

func backfillPoolDeposits(
	ctx context.Context,
	batch Batch,
	poolID int64,
) error {
	regs, err := poolDepositRegistrations(ctx, batch, poolID)
	if err != nil {
		return err
	}
	rets, err := poolDepositRetirements(ctx, batch, poolID)
	if err != nil {
		return err
	}
	var previous poolDepositRegistration
	var havePrevious bool
	for _, reg := range regs {
		if reg.held.Valid {
			if _, err := parsePoolDeposit(reg.held.String); err != nil {
				return fmt.Errorf(
					"pool %d registration %d: %w",
					poolID,
					reg.id,
					err,
				)
			}
			previous = reg
			havePrevious = true
			continue
		}
		var held *uint64
		unknownPrevious := false
		if !havePrevious {
			held, err = parsePoolDepositValue(reg.amount)
			unknownPrevious = held == nil
		} else {
			held, err = previousHeld(previous)
		}
		if err != nil {
			return fmt.Errorf(
				"pool %d registration %d: %w",
				poolID,
				reg.id,
				err,
			)
		}
		if havePrevious {
			retirement, found := latestPoolRetirement(rets, reg.position)
			if found &&
				poolDepositPositionBeforeOrEqual(
					previous.position,
					retirement.position,
				) {
				epoch, resolved, epochErr := poolDepositEpochAtSlot(
					ctx,
					batch,
					reg.position.slot,
				)
				if epochErr != nil {
					return epochErr
				}
				if !resolved {
					return fmt.Errorf(
						"resync required: cannot reconstruct pool %d registration %d without epoch history at slot %d",
						poolID,
						reg.id,
						reg.position.slot,
					)
				}
				if epoch >= retirement.epoch {
					held, err = parsePoolDepositValue(reg.amount)
				} else {
					held, err = previousHeld(previous)
				}
			}
		}
		if err != nil {
			return fmt.Errorf(
				"pool %d registration %d: %w",
				poolID,
				reg.id,
				err,
			)
		}
		if held == nil {
			previous = reg
			havePrevious = true
			continue
		}
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(
			"UPDATE pool_registration SET deposit_held = ? WHERE id = ? AND deposit_held IS NULL",
		), strconv.FormatUint(*held, 10), reg.id); err != nil {
			return fmt.Errorf(
				"pool %d registration %d: write held deposit: %w",
				poolID,
				reg.id,
				err,
			)
		}
		if !unknownPrevious {
			reg.held = sql.NullString{
				String: strconv.FormatUint(*held, 10),
				Valid:  true,
			}
		}
		previous = reg
		havePrevious = true
	}
	return nil
}

func poolDepositRegistrations(
	ctx context.Context,
	batch Batch,
	poolID int64,
) ([]poolDepositRegistration, error) {
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT pr.id, pr.added_slot, COALESCE(t.block_index, 0),
       COALESCE(c.cert_index, 0),
       CASE WHEN pr.certificate_id IS NULL OR pr.certificate_id = 0
            OR (c.id IS NOT NULL AND t.id IS NOT NULL) THEN 1 ELSE 0 END,
       pr.deposit_held, pr.deposit_amount
FROM pool_registration pr
LEFT JOIN certs c ON c.id = pr.certificate_id
LEFT JOIN "transaction" t ON t.id = c.transaction_id
WHERE pr.pool_id = ?
ORDER BY pr.added_slot,
         CASE WHEN pr.certificate_id IS NULL OR pr.certificate_id = 0 THEN 1 ELSE 0 END,
         COALESCE(t.block_index, 0), COALESCE(c.cert_index, 0), pr.id`), poolID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ret []poolDepositRegistration
	for rows.Next() {
		var row poolDepositRegistration
		if err := rows.Scan(
			&row.id,
			&row.position.slot,
			&row.position.blockIndex,
			&row.position.certIndex,
			&row.historyComplete,
			&row.held,
			&row.amount,
		); err != nil {
			return nil, err
		}
		if !row.historyComplete {
			return nil, fmt.Errorf(
				"resync required: incomplete certificate history for pool %d registration %d",
				poolID,
				row.id,
			)
		}
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func poolDepositRetirements(
	ctx context.Context,
	batch Batch,
	poolID int64,
) ([]poolDepositRetirement, error) {
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT rt.added_slot, COALESCE(t.block_index, 0), COALESCE(c.cert_index, 0),
       CASE WHEN rt.certificate_id IS NULL OR rt.certificate_id = 0
            OR (c.id IS NOT NULL AND t.id IS NOT NULL) THEN 1 ELSE 0 END,
       rt.epoch
FROM pool_retirement rt
LEFT JOIN certs c ON c.id = rt.certificate_id
LEFT JOIN "transaction" t ON t.id = c.transaction_id
WHERE rt.pool_id = ?
	ORDER BY rt.added_slot, COALESCE(t.block_index, 0),
		CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END,
		COALESCE(c.cert_index, 0)`), poolID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ret []poolDepositRetirement
	for rows.Next() {
		var row poolDepositRetirement
		if err := rows.Scan(
			&row.position.slot,
			&row.position.blockIndex,
			&row.position.certIndex,
			&row.historyComplete,
			&row.epoch,
		); err != nil {
			return nil, err
		}
		if !row.historyComplete {
			return nil, fmt.Errorf(
				"resync required: incomplete certificate history for pool %d retirement at slot %d",
				poolID,
				row.position.slot,
			)
		}
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func latestPoolRetirement(
	retirements []poolDepositRetirement,
	at poolDepositPosition,
) (poolDepositRetirement, bool) {
	var latest poolDepositRetirement
	found := false
	for _, retirement := range retirements {
		if poolDepositPositionBeforeOrEqual(retirement.position, at) {
			latest, found = retirement, true
		}
	}
	return latest, found
}

func poolDepositEpochAtSlot(
	ctx context.Context,
	batch Batch,
	slot int64,
) (int64, bool, error) {
	var epoch, start, length sql.NullInt64
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT epoch_id, start_slot, length_in_slots FROM epoch
WHERE start_slot <= ? ORDER BY start_slot DESC LIMIT 1`), slot).Scan(&epoch, &start, &length)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf(
			"resolve epoch for pool deposit backfill at slot %d: %w",
			slot,
			err,
		)
	}
	if !epoch.Valid || !start.Valid || !length.Valid ||
		slot >= start.Int64+length.Int64 {
		return 0, false, nil
	}
	return epoch.Int64, true, nil
}

func parsePoolDeposit(value string) (uint64, error) {
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid deposit %q: %w", value, err)
	}
	return parsed, nil
}

func parsePoolDepositValue(value sql.NullString) (*uint64, error) {
	if !value.Valid || value.String == "" {
		return nil, nil
	}
	parsed, err := parsePoolDeposit(value.String)
	if err != nil {
		return nil, err
	}
	return &parsed, nil
}

func previousHeld(reg poolDepositRegistration) (*uint64, error) {
	if !reg.held.Valid {
		return parsePoolDepositValue(reg.amount)
	}
	parsed, err := parsePoolDeposit(reg.held.String)
	if err != nil {
		return nil, err
	}
	return &parsed, nil
}

// committeeTermStartBackfill is deliberately data-driven rather than a
// migration SQL statement. The expand phase can therefore be retried after a
// process dies immediately after adding the column; rows are selected by ID
// and each committed batch advances the durable migration cursor.
func committeeTermStartBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse committee backfill cursor: %w",
				err,
			)
		}
		lastID = parsed
	}
	rows, err := batch.Tx.QueryContext(ctx,
		batch.Rebind(
			"SELECT id FROM committee_member WHERE id > ? AND NOT term_start_slot_set ORDER BY id LIMIT ?",
		),
		lastID, batch.Limit,
	)
	if err != nil {
		return BatchResult{}, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return BatchResult{}, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return BatchResult{}, err
	}
	if len(ids) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	for _, id := range ids {
		if _, err := batch.Tx.ExecContext(ctx,
			batch.Rebind(
				"UPDATE committee_member SET term_start_slot_set = TRUE WHERE id = ?",
			),
			id,
		); err != nil {
			return BatchResult{}, err
		}
	}
	return BatchResult{
		Cursor: strconv.FormatInt(ids[len(ids)-1], 10),
		Rows:   int64(len(ids)),
	}, nil
}

type committeeColdCredential struct {
	tag  int64
	hash []byte
}

type committeeTermRow struct {
	id            int64
	termStartSlot int64
	addedSlot     int64
	deletedSlot   sql.NullInt64
	enacted       bool
}

// updateCommitteeActionType is the governance_proposal.action_type the ledger
// writes for an UpdateCommittee action: gouroboros' GovActionTypeUpdateCommittee,
// which is the CIP-1694 gov_action tag 4. It is a copy for the same reason as
// alonzoEraID, and a test pins it to the gouroboros value.
const updateCommitteeActionType = 4

// committeeRenewalTermStartBackfill repairs committee_member rows that an
// UpdateCommittee enactment renewed while it still stamped a fresh
// term_start_slot on continuing members. That stamp hides the member's
// still-valid hot-key authorization, and the row is normally beyond the
// rollback window, so nothing else rewrites it.
//
// SetCommitteeMembers soft-deletes the live row at the new row's added_slot, so
// a row whose added_slot equals its predecessor's deleted_slot replaced a seated
// member in place, and inherits the predecessor's term start when an
// UpdateCommittee was enacted at that slot. Among enactments the shape is
// unambiguous: one action cannot both remove and re-add a credential (Conway
// GOV ConflictingCommitteeUpdate), and NoConfidence and UpdateCommittee both
// delay further enactment, so a removal and a re-election never share a slot.
// A row added after a gap followed a removal and keeps its own term start.
//
// A Mithril import that runs over an existing database writes the same
// replace-in-place shape at the snapshot anchor and deliberately starts a fresh
// term there. Its synthetic committee root has no action CBOR, but an imported
// UpdateCommittee it records as enacted at the anchor does, so the enactment
// check alone cannot exclude it. The term start does: enactment runs at the
// boundary slot and stamped either the proposal's slot or the closing epoch's
// first slot, both earlier, while the import stamps the anchor itself. The
// anchor is the first slot of the snapshot's epoch, so it never exceeds the
// mithril_ledger_slot recorded for the latest import. A row stamped at its own
// added_slot at or below that slot is therefore an import row; above it, or on
// a database that never imported a snapshot, it can only be a renewal that
// migration v8 backfilled to its added_slot.
//
// The cursor is the last credential processed, so each credential's whole
// history is walked in one batch: a chain of renewals must carry the oldest
// term start forward through rows already repaired.
func committeeRenewalTermStartBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	credentials, err := committeeCredentialsAfter(ctx, batch)
	if err != nil {
		return BatchResult{}, err
	}
	if len(credentials) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	imported, err := readMithrilImportMarker(ctx, batch)
	if err != nil {
		return BatchResult{}, err
	}
	var repaired int64
	for _, credential := range credentials {
		count, err := repairCommitteeRenewalTermStart(
			ctx, batch, credential, imported,
		)
		if err != nil {
			return BatchResult{}, err
		}
		repaired += count
	}
	last := credentials[len(credentials)-1]
	return BatchResult{
		Cursor: formatCommitteeCredentialCursor(last),
		Rows:   repaired,
		Done:   len(credentials) < batch.Limit,
	}, nil
}

func committeeCredentialsAfter(
	ctx context.Context,
	batch Batch,
) ([]committeeColdCredential, error) {
	query := `SELECT DISTINCT cold_credential_tag, cold_cred_hash
FROM committee_member`
	args := []any{}
	if batch.Cursor != "" {
		tag, hash, err := parseCommitteeCredentialCursor(batch.Cursor)
		if err != nil {
			return nil, err
		}
		query += `
WHERE cold_credential_tag > ?
   OR (cold_credential_tag = ? AND cold_cred_hash > ?)`
		args = append(args, tag, tag, hash)
	}
	query += `
ORDER BY cold_credential_tag, cold_cred_hash
LIMIT ?`
	args = append(args, batch.Limit)
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("read committee credentials: %w", err)
	}
	defer rows.Close()
	var ret []committeeColdCredential
	for rows.Next() {
		var credential committeeColdCredential
		if err := rows.Scan(&credential.tag, &credential.hash); err != nil {
			return nil, err
		}
		ret = append(ret, credential)
	}
	return ret, rows.Err()
}

func repairCommitteeRenewalTermStart(
	ctx context.Context,
	batch Batch,
	credential committeeColdCredential,
	imported mithrilImportMarker,
) (int64, error) {
	members, err := func() ([]committeeTermRow, error) {
		rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT cm.id, cm.term_start_slot, cm.added_slot, cm.deleted_slot,
    EXISTS (
        SELECT 1 FROM governance_proposal gp
        WHERE gp.enacted_slot = cm.added_slot
          AND gp.action_type = ?
          AND gp.gov_action_cbor IS NOT NULL
    )
FROM committee_member cm
WHERE cm.cold_credential_tag = ? AND cm.cold_cred_hash = ?
ORDER BY cm.added_slot, cm.id`),
			updateCommitteeActionType, credential.tag, credential.hash,
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var ret []committeeTermRow
		for rows.Next() {
			var row committeeTermRow
			if err := rows.Scan(
				&row.id, &row.termStartSlot, &row.addedSlot, &row.deletedSlot,
				&row.enacted,
			); err != nil {
				return nil, err
			}
			ret = append(ret, row)
		}
		return ret, rows.Err()
	}()
	if err != nil {
		return 0, fmt.Errorf("read committee member history: %w", err)
	}
	var repaired int64
	for i := 1; i < len(members); i++ {
		prev := &members[i-1]
		member := &members[i]
		if !member.enacted ||
			!prev.deletedSlot.Valid ||
			prev.deletedSlot.Int64 != member.addedSlot ||
			imported.covers(member) ||
			member.termStartSlot == prev.termStartSlot {
			continue
		}
		member.termStartSlot = prev.termStartSlot
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(`
UPDATE committee_member
SET term_start_slot = ?, term_start_slot_set = TRUE
WHERE id = ?`),
			member.termStartSlot, member.id,
		); err != nil {
			return 0, fmt.Errorf("repair committee member term start: %w", err)
		}
		repaired++
	}
	return repaired, nil
}

// mithrilImportMarker is the mithril_ledger_slot sync state: the ledger slot
// of the latest imported snapshot, when one was imported.
type mithrilImportMarker struct {
	recorded bool
	slot     int64
}

// covers reports whether member has the shape a Mithril import writes: a term
// started at its own added_slot, at or below the imported snapshot.
func (m mithrilImportMarker) covers(member *committeeTermRow) bool {
	return m.recorded &&
		member.addedSlot <= m.slot &&
		member.termStartSlot >= member.addedSlot
}

func readMithrilImportMarker(
	ctx context.Context,
	batch Batch,
) (mithrilImportMarker, error) {
	var raw string
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT value FROM sync_state WHERE sync_key = ?`),
		"mithril_ledger_slot",
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return mithrilImportMarker{}, nil
	}
	if err != nil {
		return mithrilImportMarker{}, fmt.Errorf(
			"read Mithril import marker: %w",
			err,
		)
	}
	slot, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || slot < 0 {
		return mithrilImportMarker{}, fmt.Errorf(
			"parse Mithril import marker %q",
			raw,
		)
	}
	return mithrilImportMarker{recorded: true, slot: slot}, nil
}

func formatCommitteeCredentialCursor(
	credential committeeColdCredential,
) string {
	return strconv.FormatInt(credential.tag, 10) + ":" +
		hex.EncodeToString(credential.hash)
}

func parseCommitteeCredentialCursor(cursor string) (int64, []byte, error) {
	rawTag, rawHash, ok := strings.Cut(cursor, ":")
	if !ok {
		return 0, nil, fmt.Errorf(
			"committee credential cursor %q is malformed",
			cursor,
		)
	}
	tag, err := strconv.ParseInt(rawTag, 10, 64)
	if err != nil {
		return 0, nil, fmt.Errorf(
			"parse committee credential cursor tag: %w",
			err,
		)
	}
	hash, err := hex.DecodeString(rawHash)
	if err != nil {
		return 0, nil, fmt.Errorf(
			"parse committee credential cursor hash: %w",
			err,
		)
	}
	return tag, hash, nil
}

const (
	restampCursorPoolPhase   = "P"
	restampCursorRewardPhase = "R"
)

// Version 2 changed sigma_a only; this migration cannot certify newer SNAP rules.
const rewardSigmaCalculationVersion uint = 2

// rewardStakeVersionRestampBackfill re-stamps snapshot rows a prior
// RewardStakeCalculationVersion bump left behind, in two phases encoded in
// the cursor ("P:<id>" then "R:<id>"), so upgrading in place only forces a
// rebootstrap for the epochs the version bump actually changed.
//
// pool_stake_snapshot's stored values never depended on calculation version
// -- see the TotalActiveStake comment in ledger/snapshot/rotation.go -- so
// every stale row there is re-stamped unconditionally. reward_snapshot's
// mark-type TotalActiveStake did change (a version-1 row understates it for
// any epoch that excluded a pool from reward-input distribution); a stale
// row is only re-stamped when it already agrees with the epoch's
// independently-recorded epoch_summary.total_active_stake, which never
// depended on calculation version either. A row that disagrees is left
// stale on purpose: the node's startup provenance check still fails closed on
// it, because reconstructing the correct value requires replaying that
// epoch's stake distribution, which this offline, row-local backfill cannot
// do.
func rewardStakeVersionRestampBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	phase, lastID, err := parseRestampCursor(batch.Cursor)
	if err != nil {
		return BatchResult{}, err
	}
	if phase == restampCursorPoolPhase {
		lastID, rowCount, done, err := restampPoolStakeSnapshotBatch(
			ctx, batch, lastID,
		)
		if err != nil {
			return BatchResult{}, err
		}
		if !done {
			return BatchResult{
				Cursor: formatRestampCursor(restampCursorPoolPhase, lastID),
				Rows:   rowCount,
			}, nil
		}
		// Pool phase exhausted; hand off to the reward phase from the start.
		return BatchResult{
			Cursor: formatRestampCursor(restampCursorRewardPhase, 0),
			Rows:   rowCount,
		}, nil
	}
	lastID, rowCount, done, err := restampRewardSnapshotBatch(
		ctx, batch, lastID,
	)
	if err != nil {
		return BatchResult{}, err
	}
	return BatchResult{
		Cursor: formatRestampCursor(restampCursorRewardPhase, lastID),
		Rows:   rowCount,
		Done:   done,
	}, nil
}

func addressTransactionCredentialKindBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse address transaction rebuild cursor: %w",
				err,
			)
		}
		lastID = parsed
	}
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT DISTINCT transaction_id
FROM address_transaction
WHERE transaction_id > ?
  AND transaction_id IS NOT NULL
ORDER BY transaction_id
LIMIT ?`), lastID, batch.Limit)
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read address transaction rebuild source: %w",
			err,
		)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return BatchResult{}, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return BatchResult{}, err
	}
	if len(ids) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	for _, id := range ids {
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(
			"INSERT INTO address_transaction_rebuild_source (transaction_id) VALUES (?)",
		), id); err != nil {
			return BatchResult{}, fmt.Errorf(
				"save address transaction rebuild source: %w",
				err,
			)
		}
	}
	return BatchResult{
		Cursor: strconv.FormatInt(ids[len(ids)-1], 10),
		Rows:   int64(len(ids)),
		Done:   len(ids) < batch.Limit,
	}, nil
}

func parseRestampCursor(cursor string) (string, int64, error) {
	if cursor == "" {
		return restampCursorPoolPhase, 0, nil
	}
	phase, idPart, ok := strings.Cut(cursor, ":")
	if !ok {
		return "", 0, fmt.Errorf(
			"parse reward stake version restamp cursor: %q",
			cursor,
		)
	}
	id, err := strconv.ParseInt(idPart, 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf(
			"parse reward stake version restamp cursor: %w",
			err,
		)
	}
	return phase, id, nil
}

func formatRestampCursor(phase string, lastID int64) string {
	return phase + ":" + strconv.FormatInt(lastID, 10)
}

// restampPoolStakeSnapshotBatch re-stamps up to one batch of stale
// pool_stake_snapshot rows. Their stored totals never depended on
// calculation version, so every stale row found is safe to re-stamp.
func restampPoolStakeSnapshotBatch(
	ctx context.Context,
	batch Batch,
	lastID int64,
) (int64, int64, bool, error) {
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(
		"SELECT id FROM pool_stake_snapshot WHERE id > ? AND calculation_version < ? ORDER BY id LIMIT ?",
	), lastID, rewardSigmaCalculationVersion, batch.Limit)
	if err != nil {
		return 0, 0, false, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return 0, 0, false, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return 0, 0, false, err
	}
	if len(ids) == 0 {
		return lastID, 0, true, nil
	}
	for _, id := range ids {
		if _, err := batch.Tx.ExecContext(ctx,
			batch.Rebind(
				"UPDATE pool_stake_snapshot SET calculation_version = ? WHERE id = ?",
			),
			rewardSigmaCalculationVersion, id,
		); err != nil {
			return 0, 0, false, err
		}
	}
	return ids[len(ids)-1], int64(len(ids)), false, nil
}

// restampRewardSnapshotBatch re-stamps up to one batch of stale mark-type
// reward_snapshot rows whose total_active_stake already agrees with the same
// epoch's epoch_summary.total_active_stake -- the value that never depended
// on calculation version. A row that disagrees names an epoch the version
// bump actually changed and is left stale; the node's startup provenance check
// still fails closed on it.
func restampRewardSnapshotBatch(
	ctx context.Context,
	batch Batch,
	lastID int64,
) (int64, int64, bool, error) {
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT reward_snapshot.id, reward_snapshot.total_active_stake,
       epoch_summary.total_active_stake
FROM reward_snapshot
LEFT JOIN epoch_summary ON epoch_summary.epoch = reward_snapshot.epoch
WHERE reward_snapshot.id > ?
  AND reward_snapshot.snapshot_type = 'mark'
  AND reward_snapshot.calculation_version < ?
ORDER BY reward_snapshot.id LIMIT ?`),
		lastID, rewardSigmaCalculationVersion, batch.Limit,
	)
	if err != nil {
		return 0, 0, false, err
	}
	defer rows.Close()
	var (
		seenIDs []int64
		safeIDs []int64
	)
	for rows.Next() {
		var id int64
		var rewardTotal string
		var epochTotal sql.NullString
		if err := rows.Scan(&id, &rewardTotal, &epochTotal); err != nil {
			return 0, 0, false, err
		}
		seenIDs = append(seenIDs, id)
		if epochTotal.Valid && epochTotal.String == rewardTotal {
			safeIDs = append(safeIDs, id)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, false, err
	}
	if len(seenIDs) == 0 {
		return lastID, 0, true, nil
	}
	for _, id := range safeIDs {
		if _, err := batch.Tx.ExecContext(ctx,
			batch.Rebind(
				"UPDATE reward_snapshot SET calculation_version = ? WHERE id = ?",
			),
			rewardSigmaCalculationVersion, id,
		); err != nil {
			return 0, 0, false, err
		}
	}
	return seenIDs[len(seenIDs)-1], int64(len(seenIDs)), false, nil
}

var (
	autoIncrementType = regexp.MustCompile(
		`(?i)integer PRIMARY KEY AUTOINCREMENT`,
	)
	wordType = func(word string) *regexp.Regexp {
		return regexp.MustCompile(`(?i)\b` + word + `\b`)
	}
	mysqlIndexPattern = regexp.MustCompile(
		`(?is)^(CREATE\s+(?:UNIQUE\s+)?INDEX\s+.*?\s+ON\s+` +
			"`?([a-zA-Z0-9_]+)`?" + `\s*)\(([^)]*)\)$`,
	)
	mysqlBlobColumnPattern = regexp.MustCompile(
		"(?i)`([^`]+)`\\s+(?:blob|text)\\b",
	)
	mysqlForeignKeyPattern = regexp.MustCompile(
		"(?i)FOREIGN\\s+KEY\\s*\\(`([^`]+)`\\)\\s+REFERENCES\\s+`([^`]+)`\\s*\\(`([^`]+)`\\)",
	)
	mysqlInlineKeyPattern = regexp.MustCompile(
		`(?is)(PRIMARY\s+KEY|UNIQUE(?:\s+KEY)?)\s*\(([^)]*)\)`,
	)
	withoutRowIDClause      = regexp.MustCompile(`(?i)\s+WITHOUT\s+ROWID\b`)
	mysqlTextDefaultPattern = regexp.MustCompile(
		`(?i)\btext(\s+NOT\s+NULL)?\s+DEFAULT\s+'0'`,
	)
)

// translateSchemaSQLInSchema translates statements for a dialect, deriving
// MySQL's column typing from schemaStatements rather than from the statements
// being translated. The two differ for any migration that alters a table it
// did not create; see registryForDialect.
func translateSchemaSQLInSchema(
	statements []string,
	dialect string,
	schemaStatements []string,
) []string {
	translated := make([]string, len(statements))
	mysqlBlobColumns := make(map[string]map[string]struct{})
	mysqlForeignKeyColumns := make(map[string]map[string]struct{})
	if dialect == "mysql" {
		for _, statement := range schemaStatements {
			if !strings.HasPrefix(strings.ToUpper(statement), "CREATE TABLE") {
				continue
			}
			table := schemaTableName(statement)
			if table == "" {
				continue
			}
			columns := make(map[string]struct{})
			for _, match := range mysqlBlobColumnPattern.FindAllStringSubmatch(statement, -1) {
				columns[match[1]] = struct{}{}
			}
			mysqlBlobColumns[table] = columns
			for _, match := range mysqlForeignKeyPattern.FindAllStringSubmatch(statement, -1) {
				addColumn(mysqlForeignKeyColumns, table, match[1])
				addColumn(mysqlForeignKeyColumns, match[2], match[3])
			}
		}
		for table, columns := range mysqlForeignKeyColumns {
			for column := range columns {
				delete(mysqlBlobColumns[table], column)
			}
		}
	}
	for index, statement := range statements {
		value := statement
		// WITHOUT ROWID is SQLite-only syntax, which PostgreSQL and MySQL
		// reject.
		if dialect != "sqlite" {
			value = withoutRowIDClause.ReplaceAllString(value, "")
		}
		switch dialect {
		case "postgres":
			value = strings.ReplaceAll(value, "`", `"`)
			value = autoIncrementType.ReplaceAllString(
				value,
				"BIGSERIAL PRIMARY KEY",
			)
			// SQLite INTEGER is used for metadata IDs and foreign-key columns.
			// Widen all integer columns so PostgreSQL foreign keys retain matching
			// BIGINT types after the AUTOINCREMENT rewrite above.
			value = wordType("integer").ReplaceAllString(value, "BIGINT")
			value = wordType("blob").ReplaceAllString(value, "BYTEA")
			value = wordType("datetime").ReplaceAllString(value, "TIMESTAMPTZ")
			value = wordType("numeric").ReplaceAllString(value, "BOOLEAN")
			value = strings.ReplaceAll(value, `DEFAULT "0"`, "DEFAULT '0'")
		case "mysql":
			value = autoIncrementType.ReplaceAllString(
				value,
				"BIGINT AUTO_INCREMENT PRIMARY KEY",
			)
			value = wordType("integer").ReplaceAllString(value, "BIGINT")
			value = wordType("numeric").ReplaceAllString(value, "BOOLEAN")
			value = strings.ReplaceAll(value, `DEFAULT "0"`, "DEFAULT '0'")
			value = mysqlTextDefaultPattern.ReplaceAllString(
				value,
				"VARCHAR(255)$1 DEFAULT '0'",
			)
			value = strings.ReplaceAll(
				value,
				"CREATE INDEX IF NOT EXISTS",
				"CREATE INDEX",
			)
			value = strings.ReplaceAll(
				value,
				"CREATE UNIQUE INDEX IF NOT EXISTS",
				"CREATE UNIQUE INDEX",
			)
			value = strings.ReplaceAll(
				value,
				"DROP INDEX IF EXISTS `idx_committee_member_cold_cred_hash`",
				"DROP INDEX `idx_committee_member_cold_cred_hash` ON `committee_member`",
			)
			value = strings.ReplaceAll(
				value,
				"DROP INDEX IF EXISTS `idx_asset_name_hex`",
				"DROP INDEX `idx_asset_name_hex` ON `asset`",
			)
			value = strings.ReplaceAll(
				value,
				"DROP INDEX IF EXISTS `idx_asset_amount`",
				"DROP INDEX `idx_asset_amount` ON `asset`",
			)
			value = strings.ReplaceAll(
				value,
				"DROP INDEX IF EXISTS `hash_slot`",
				"DROP INDEX `hash_slot` ON `block_nonce`",
			)
			value = strings.ReplaceAll(
				value,
				"DROP INDEX IF EXISTS `idx_asset_fingerprint`",
				"DROP INDEX `idx_asset_fingerprint` ON `asset`",
			)
			for index, table := range map[string]string{
				"idx_reward_live_stake_updated_slot":     "reward_live_stake",
				"idx_account_reward_delta_tx_hash":       "account_reward_delta",
				"idx_account_reward_delta_withdrawal":    "account_reward_delta",
				"idx_account_drep":                       "account",
				"idx_datum_hash":                         "datum",
				"idx_script_hash":                        "script",
				"idx_applied_transaction_block_hash":     "applied_transaction",
				"idx_utxo_address_address":               "utxo_address",
				"idx_asset_holding_asset_id":             "asset_holding",
				"idx_addr_tx_payment":                    "address_transaction",
				"idx_reward_stake_input_span_last_first": "reward_stake_input_span",
			} {
				value = strings.ReplaceAll(
					value,
					"DROP INDEX IF EXISTS `"+index+"`",
					"DROP INDEX `"+index+"` ON `"+table+"`",
				)
			}
			if strings.HasPrefix(strings.ToUpper(statement), "CREATE TABLE") {
				for column := range mysqlForeignKeyColumns[schemaTableName(statement)] {
					value = replaceMySQLBlobType(value, column)
				}
			}
			value = translateMySQLInlineKeys(
				value,
				schemaTableName(statement),
				mysqlBlobColumns,
			)
			value = translateMySQLIndexColumns(value, mysqlBlobColumns)
		}
		translated[index] = value
	}
	return translated
}

func addColumn(columns map[string]map[string]struct{}, table, column string) {
	if columns[table] == nil {
		columns[table] = make(map[string]struct{})
	}
	columns[table][column] = struct{}{}
}

func replaceMySQLBlobType(statement, column string) string {
	pattern := regexp.MustCompile(
		"(?i)(`" + regexp.QuoteMeta(column) + "`\\s+)blob\\b",
	)
	return pattern.ReplaceAllString(statement, "${1}VARBINARY(255)")
}

func translateMySQLInlineKeys(
	statement string,
	table string,
	blobColumns map[string]map[string]struct{},
) string {
	return mysqlInlineKeyPattern.ReplaceAllStringFunc(
		statement,
		func(value string) string {
			match := mysqlInlineKeyPattern.FindStringSubmatch(value)
			columns := strings.Split(match[2], ",")
			for index, column := range columns {
				trimmed := strings.TrimSpace(column)
				name := strings.Trim(trimmed, "`")
				if _, ok := blobColumns[table][name]; ok {
					columns[index] = trimmed + "(255)"
				}
			}
			return match[1] + " (" + strings.Join(columns, ",") + ")"
		},
	)
}

func schemaTableName(statement string) string {
	parts := strings.Fields(statement)
	if len(parts) < 6 {
		return ""
	}
	return strings.Trim(parts[5], "`")
}

func translateMySQLIndexColumns(
	statement string,
	blobColumns map[string]map[string]struct{},
) string {
	match := mysqlIndexPattern.FindStringSubmatch(statement)
	if len(match) != 4 {
		return statement
	}
	columns := strings.Split(match[3], ",")
	for index, column := range columns {
		trimmed := strings.TrimSpace(column)
		name := strings.Trim(trimmed, "`")
		if _, ok := blobColumns[match[2]][name]; !ok {
			continue
		}
		columns[index] = trimmed + "(255)"
	}
	return match[1] + "(" + strings.Join(columns, ",") + ")"
}

// loadOptionalSQL loads a migration resource that a version need not ship,
// returning no statements when the file is absent. Only a missing file is
// tolerated: an unreadable or unparseable one is still an error.
//
// Existence is tested with fs.Stat rather than Open so the probe does not open
// a handle the caller then has to remember to close.
func loadOptionalSQL(path string) ([]string, error) {
	if _, err := fs.Stat(migrationSQL, path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read embedded migration %s: %w", path, err)
	}
	return loadSQL(path)
}

func loadSQL(path string) ([]string, error) {
	content, err := migrationSQL.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read embedded migration %s: %w", path, err)
	}
	// The embedded resources carry whatever bytes the working tree held at
	// build time, so a CRLF checkout would otherwise change the checksum
	// recorded in schema_migrations and make a database written by one build
	// report drift against another.
	normalized := strings.ReplaceAll(string(content), "\r\n", "\n")
	statements, err := splitSQL(normalized)
	if err != nil {
		return nil, fmt.Errorf("parse embedded migration %s: %w", path, err)
	}
	return statements, nil
}

// splitSQL is intentionally small and strict. Migration resources may contain
// semicolons in quoted values and comments, but not backend client directives.
func splitSQL(content string) ([]string, error) {
	var (
		statements   []string
		current      []byte
		quote        byte
		lineComment  bool
		blockComment bool
	)
	flush := func() {
		statement := strings.TrimSpace(string(current))
		current = nil
		if statement != "" {
			statements = append(statements, statement)
		}
	}
	for idx := 0; idx < len(content); idx++ {
		character := content[idx]
		if lineComment {
			if character == '\n' {
				lineComment = false
				current = append(current, character)
			}
			continue
		}
		if blockComment {
			if character == '*' && idx+1 < len(content) &&
				content[idx+1] == '/' {
				blockComment = false
				idx++
			}
			continue
		}
		if quote != 0 {
			current = append(current, character)
			if character == quote {
				if idx+1 < len(content) && content[idx+1] == quote {
					current = append(current, content[idx+1])
					idx++
				} else {
					quote = 0
				}
			}
			continue
		}
		if character == '-' && idx+1 < len(content) && content[idx+1] == '-' {
			appendCommentSpace(&current)
			lineComment = true
			idx++
			continue
		}
		if character == '/' && idx+1 < len(content) && content[idx+1] == '*' {
			appendCommentSpace(&current)
			blockComment = true
			idx++
			continue
		}
		switch character {
		case '\'', '"', '`':
			quote = character
			current = append(current, character)
		case ';':
			flush()
		default:
			current = append(current, character)
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("unterminated %q string", quote)
	}
	if blockComment {
		return nil, errors.New("unterminated block comment")
	}
	flush()
	return statements, nil
}

func appendCommentSpace(current *[]byte) {
	if len(*current) == 0 {
		return
	}
	last := (*current)[len(*current)-1]
	if last != ' ' && last != '\n' && last != '\r' && last != '\t' {
		*current = append(*current, ' ')
	}
}

// utxoSpenderColumns are the utxo columns naming the transaction that spent,
// collateralised or referenced an output. Each is NULL on every live row.
var utxoSpenderColumns = []string{
	"spent_at_tx_id",
	"collateral_by_tx_id",
	"referenced_by_tx_id",
}

// utxoSpenderPartialIndexBackfill replaces each spender column's full index
// with one over non-NULL rows only.
//
// Statistics gathered over the full indexes right after a ledger-state import,
// when no output had been spent, recorded each column as a single value
// covering the whole table. The incremental refresh re-analyzes utxo only
// after it grows many times over, so those statistics persisted and steered
// one-hash rollback lookups into full-table scans. A partial index's
// statistics count only rows that carry a value, so they stay selective
// whatever state the table was analyzed in.
//
// While a deferred-index rebuild is pending the indexes are only dropped:
// the rebuild recreates them from the manifest, already partial, and building
// them here would defeat the bulk-load deferral.
func utxoSpenderPartialIndexBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var pending int
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT 1 FROM sync_state WHERE sync_key = ?`),
		deferred.SyncStateKey,
	).Scan(&pending)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return BatchResult{}, fmt.Errorf(
			"read deferred index marker: %w",
			err,
		)
	}
	for _, column := range utxoSpenderColumns {
		name := "idx_utxo_" + column
		if _, err := batch.Tx.ExecContext(
			ctx,
			"DROP INDEX IF EXISTS "+name,
		); err != nil {
			return BatchResult{}, fmt.Errorf("drop %s: %w", name, err)
		}
		if pending != 0 {
			continue
		}
		if _, err := batch.Tx.ExecContext(
			ctx,
			"CREATE INDEX "+name+" ON utxo ("+column+") WHERE "+
				column+" IS NOT NULL",
		); err != nil {
			return BatchResult{}, fmt.Errorf("create %s: %w", name, err)
		}
	}
	return BatchResult{Cursor: batch.Cursor, Done: true}, nil
}

// utxoStakingPartialIndexBackfill excludes outputs without a stake credential
// while keeping the deleted-slot-leading indexes used by rollback and supply
// queries complete. The retained stake index must exist even during bulk load.
func utxoStakingPartialIndexBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var pending int
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT 1 FROM sync_state WHERE sync_key = ?`), deferred.SyncStateKey).Scan(&pending)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return BatchResult{}, fmt.Errorf("read deferred index marker: %w", err)
	}
	indexes := []struct {
		name, columns string
		retained      bool
	}{
		{"idx_utxo_staking_key", "staking_key", false},
		{
			"idx_utxo_staking_deleted_amount",
			"credential_tag, staking_key, deleted_slot, amount",
			true,
		},
	}
	for _, index := range indexes {
		if _, err := batch.Tx.ExecContext(ctx, "DROP INDEX IF EXISTS "+index.name); err != nil {
			return BatchResult{}, fmt.Errorf("drop %s: %w", index.name, err)
		}
		if pending != 0 && !index.retained {
			continue
		}
		if _, err := batch.Tx.ExecContext(ctx, "CREATE INDEX "+index.name+" ON utxo ("+index.columns+") WHERE staking_key IS NOT NULL"); err != nil {
			return BatchResult{}, fmt.Errorf("create %s: %w", index.name, err)
		}
	}
	return BatchResult{Cursor: batch.Cursor, Done: true}, nil
}

// utxoSpentStakingIndexBackfill rebuilds idx_utxo_deleted_staking_amount over
// spent rows only. A full index holds every live output at deleted_slot = 0,
// ordered by credential and amount, so creating and spending an output each
// dirty an unrelated leaf there. Spend slots only rise, so a spend appends at
// the right edge of the partial index, and nothing reads the live region
// through it: live stake and address lookups use the credential-leading
// indexes. The index is not rebuilt while a bulk load has dropped it; the
// deferred rebuild restores it partial from the manifest.
func utxoSpentStakingIndexBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var pending int
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT 1 FROM sync_state WHERE sync_key = ?`), deferred.SyncStateKey).Scan(&pending)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return BatchResult{}, fmt.Errorf("read deferred index marker: %w", err)
	}
	const name = "idx_utxo_deleted_staking_amount"
	if _, err := batch.Tx.ExecContext(
		ctx,
		"DROP INDEX IF EXISTS "+name,
	); err != nil {
		return BatchResult{}, fmt.Errorf("drop %s: %w", name, err)
	}
	if pending != 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	if _, err := batch.Tx.ExecContext(
		ctx,
		"CREATE INDEX "+name+" ON utxo "+
			"(deleted_slot, credential_tag, staking_key, amount) "+
			"WHERE deleted_slot > 0",
	); err != nil {
		return BatchResult{}, fmt.Errorf("create %s: %w", name, err)
	}
	return BatchResult{Cursor: batch.Cursor, Done: true}, nil
}

// utxoAddressOrderBackfill copies each utxo_address row's page position from
// its output and the application row of the producing transaction, in
// utxo_id ranges. The cursor is the last utxo_id covered.
func utxoAddressOrderBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse UTxO address order cursor: %w", err,
			)
		}
		lastID = parsed
	}
	var upper sql.NullInt64
	if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT MAX(utxo_id) FROM (
    SELECT utxo_id FROM utxo_address
    WHERE utxo_id > ? ORDER BY utxo_id LIMIT ?
) AS page`), lastID, batch.Limit).Scan(&upper); err != nil {
		return BatchResult{}, fmt.Errorf(
			"read UTxO address order range: %w", err,
		)
	}
	if !upper.Valid {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	result, err := batch.Tx.ExecContext(ctx, batch.Rebind(`
UPDATE utxo_address SET
    tx_id = (SELECT u.tx_id FROM utxo u WHERE u.id = utxo_address.utxo_id),
    output_idx = (
        SELECT u.output_idx FROM utxo u WHERE u.id = utxo_address.utxo_id
    ),
    slot = (
        SELECT COALESCE(a.slot, u.added_slot)
        FROM utxo u
        LEFT JOIN applied_transaction a ON a.tx_id = u.tx_id
        WHERE u.id = utxo_address.utxo_id
    ),
    block_index = (
        SELECT COALESCE(a.block_index, 0)
        FROM utxo u
        LEFT JOIN applied_transaction a ON a.tx_id = u.tx_id
        WHERE u.id = utxo_address.utxo_id
    )
WHERE utxo_id > ? AND utxo_id <= ?`), lastID, upper.Int64)
	if err != nil {
		return BatchResult{}, fmt.Errorf("fill UTxO address order: %w", err)
	}
	rows, _ := result.RowsAffected()
	return BatchResult{
		Cursor: strconv.FormatInt(upper.Int64, 10),
		Rows:   rows,
	}, nil
}

// utxoCreatedPositionBackfill stamps each existing output with its creation
// position, the producer's application slot and block index or added_slot
// and 0 while the producer is unapplied, in utxo id ranges. The cursor is the
// last utxo id covered.
func utxoCreatedPositionBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse UTxO creation position cursor: %w", err,
			)
		}
		lastID = parsed
	}
	var upper sql.NullInt64
	if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT MAX(id) FROM (
    SELECT id FROM utxo WHERE id > ? ORDER BY id LIMIT ?
) AS page`), lastID, batch.Limit).Scan(&upper); err != nil {
		return BatchResult{}, fmt.Errorf(
			"read UTxO creation position range: %w", err,
		)
	}
	if !upper.Valid {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	result, err := batch.Tx.ExecContext(ctx, batch.Rebind(`
UPDATE utxo SET
    created_slot = COALESCE(
        (SELECT a.slot FROM applied_transaction a WHERE a.tx_id = utxo.tx_id),
        added_slot
    ),
    created_block_index = COALESCE(
        (SELECT a.block_index FROM applied_transaction a
         WHERE a.tx_id = utxo.tx_id),
        0
    )
WHERE id > ? AND id <= ?`), lastID, upper.Int64)
	if err != nil {
		return BatchResult{}, fmt.Errorf("fill UTxO creation position: %w", err)
	}
	rows, _ := result.RowsAffected()
	return BatchResult{
		Cursor: strconv.FormatInt(upper.Int64, 10),
		Rows:   rows,
	}, nil
}
