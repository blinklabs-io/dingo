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

package blockfrost

import (
	"context"
	"encoding/json"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// BlockfrostNode is the interface that the Blockfrost API
// server uses to query the node for blockchain data. This
// decouples the HTTP server from the concrete Node struct
// and enables testing with mock implementations.
type BlockfrostNode interface {
	BlockQueryNode
	AddressQueryNode
	AssetQueryNode
	ScriptQueryNode
	MempoolQueryNode

	// ChainTip returns the current chain tip info.
	ChainTip() (ChainTipInfo, error)

	// LatestBlock returns information about the latest
	// block on the chain.
	LatestBlock(ctx context.Context) (BlockInfo, error)

	// BlockByHashOrNumber returns information about a block
	// identified by a 64-character hex hash or decimal height.
	BlockByHashOrNumber(ctx context.Context, id string) (BlockInfo, error)

	// LatestBlockTxHashes returns the transaction hashes
	// for the latest block.
	LatestBlockTxHashes(ctx context.Context) ([]string, error)

	// CurrentEpoch returns information about the current
	// epoch.
	CurrentEpoch(ctx context.Context) (EpochInfo, error)

	// Epoch returns the requested epoch. It returns ErrEpochNotFound for an
	// epoch the node has not reached.
	Epoch(ctx context.Context, epoch uint64) (EpochInfo, error)

	// EpochsAfter returns the epochs following epoch in ascending order,
	// along with the total number of following epochs.
	EpochsAfter(
		ctx context.Context,
		epoch uint64,
		params PaginationParams,
	) ([]EpochInfo, int, error)

	// EpochsBefore returns the epochs preceding epoch, nearest first, along
	// with the total number of preceding epochs.
	EpochsBefore(
		ctx context.Context,
		epoch uint64,
		params PaginationParams,
	) ([]EpochInfo, int, error)

	// EpochStakes returns the stake distribution active in an epoch, ordered
	// by pool then credential.
	EpochStakes(
		ctx context.Context,
		epoch uint64,
		params PaginationParams,
	) ([]EpochStakeInfo, int, error)

	// EpochPoolStakes returns the stake distribution of one pool active in an
	// epoch.
	EpochPoolStakes(
		ctx context.Context,
		epoch uint64,
		poolID string,
		params PaginationParams,
	) ([]EpochPoolStakeInfo, int, error)

	// EpochBlocks returns the hashes of the blocks minted in an epoch.
	EpochBlocks(
		ctx context.Context,
		epoch uint64,
		params PaginationParams,
	) ([]string, int, error)

	// EpochPoolBlocks returns the hashes of the blocks one pool minted in an
	// epoch.
	EpochPoolBlocks(
		ctx context.Context,
		epoch uint64,
		poolID string,
		params PaginationParams,
	) ([]string, int, error)

	// CurrentProtocolParams returns the current protocol
	// parameters.
	CurrentProtocolParams() (ProtocolParamsInfo, error)

	// EpochProtocolParams returns protocol parameters for a
	// specific epoch.
	EpochProtocolParams(
		ctx context.Context,
		epoch uint64,
	) (ProtocolParamsInfo, error)

	// Network returns current network supply and stake information.
	Network(ctx context.Context) (NetworkInfo, error)

	// NetworkEras returns hard-fork era summaries.
	NetworkEras(ctx context.Context) ([]NetworkEraInfo, error)

	// Genesis returns Shelley genesis configuration values.
	Genesis() (GenesisInfo, error)

	// PoolsExtended returns the current active pools with
	// extended details.
	PoolsExtended(context.Context, PaginationParams) (
		[]PoolExtendedInfo, int, error,
	)

	// PoolsList returns the paginated list of registered (active,
	// non-retired) stake pool IDs, along with the total number of
	// matching results before pagination.
	PoolsList(ctx context.Context, params PaginationParams) ([]string, int, error)

	// Address returns summary information for an address,
	// including balances aggregated across its live UTxOs. The read stops
	// when ctx is cancelled.
	Address(ctx context.Context, address string) (AddressInfo, error)

	// PoolsRetiring returns the paginated list of pools with a
	// pending retirement announcement, along with the total number
	// of matching results before pagination.
	PoolsRetiring(context.Context, PaginationParams) ([]PoolRetiringInfo, int, error)

	// GovernanceProposals returns the paginated proposal list along with the
	// total before pagination.
	GovernanceProposals(
		ctx context.Context,
		params PaginationParams,
	) ([]GovernanceProposalInfo, int, error)

	// GovernanceProposal returns a proposal, or
	// models.ErrGovernanceProposalNotFound.
	GovernanceProposal(
		ctx context.Context,
		ref GovActionRef,
	) (GovernanceProposalDetailInfo, error)

	// GovernanceProposalParameters returns the parameter update of a
	// parameter change proposal. Any other proposal reports
	// models.ErrGovernanceProposalNotFound.
	GovernanceProposalParameters(
		ctx context.Context,
		ref GovActionRef,
	) (GovernanceProposalParametersInfo, error)

	// GovernanceProposalWithdrawals returns the treasury withdrawals of a
	// proposal.
	GovernanceProposalWithdrawals(
		ctx context.Context,
		ref GovActionRef,
		params PaginationParams,
	) ([]GovernanceWithdrawalInfo, int, error)

	// GovernanceProposalVotes returns the votes cast on a proposal. It
	// returns ErrHistoryNotRetained when a vote's casting transaction can no
	// longer be located.
	GovernanceProposalVotes(
		ctx context.Context,
		ref GovActionRef,
		params PaginationParams,
	) ([]GovernanceProposalVoteInfo, int, error)

	// GovernanceProposalMetadata returns the off-chain document behind a
	// proposal's anchor, or models.ErrGovernanceProposalNotFound when it has
	// not been fetched.
	GovernanceProposalMetadata(
		ctx context.Context,
		ref GovActionRef,
	) (GovernanceProposalMetadataInfo, error)

	// DRepDelegators returns the registered delegators of a DRep.
	DRepDelegators(
		ctx context.Context,
		credential DRepCredential,
		params PaginationParams,
	) ([]DRepDelegatorInfo, int, error)

	// DRepMetadata returns the off-chain document behind a DRep's anchor.
	DRepMetadata(
		ctx context.Context,
		credential DRepCredential,
	) (DRepAnchorInfo, error)

	// DRepUpdates returns a DRep's registration, update and deregistration
	// certificates.
	DRepUpdates(
		ctx context.Context,
		credential DRepCredential,
		params PaginationParams,
	) ([]DRepUpdateInfo, int, error)

	// DRepVotes returns the votes a DRep cast. It returns
	// ErrHistoryNotRetained when a vote's casting transaction can no longer
	// be located.
	DRepVotes(
		ctx context.Context,
		credential DRepCredential,
		params PaginationParams,
	) ([]DRepVoteInfo, int, error)

	// PoolVotes returns the votes a pool cast. It returns
	// ErrHistoryNotRetained when a vote's casting transaction can no longer
	// be located.
	PoolVotes(
		ctx context.Context,
		poolID string,
		params PaginationParams,
	) ([]PoolVoteInfo, int, error)

	// GovernanceCommittee returns the constitutional committee.
	GovernanceCommittee(ctx context.Context) (CommitteeInfo, error)

	// CommitteeVotes returns the votes cast by committee members: all of
	// them for a nil credential, those of one hot credential, or, when cold
	// is set, those of every hot credential the cold one authorized. It
	// returns ErrHistoryNotRetained when a vote's casting transaction can no
	// longer be located.
	CommitteeVotes(
		ctx context.Context,
		credential *CommitteeCredentialRef,
		cold bool,
		params PaginationParams,
	) ([]CommitteeVoteInfo, int, error)

	// PoolsRetired returns the paginated list of pools whose retirement has
	// taken effect, along with the total before pagination.
	PoolsRetired(
		ctx context.Context,
		params PaginationParams,
	) ([]PoolRetiringInfo, int, error)

	// PoolHistory returns the per-epoch history of a pool.
	PoolHistory(
		ctx context.Context,
		poolID string,
		params PaginationParams,
	) ([]PoolHistoryInfo, int, error)

	// PoolRelays returns the relays of a pool's latest registration.
	PoolRelays(ctx context.Context, poolID string) ([]PoolRelayInfo, error)

	// PoolDelegators returns the registered delegators of a pool with their
	// live stake.
	PoolDelegators(
		ctx context.Context,
		poolID string,
		params PaginationParams,
	) ([]PoolDelegatorInfo, int, error)

	// PoolBlocks returns the hashes of the blocks a pool minted.
	PoolBlocks(
		ctx context.Context,
		poolID string,
		params PaginationParams,
	) ([]string, int, error)

	// PoolUpdates returns a pool's registration and retirement certificates.
	PoolUpdates(
		ctx context.Context,
		poolID string,
		params PaginationParams,
	) ([]PoolUpdateInfo, int, error)

	// PoolMetadata returns the registered metadata for a pool.
	PoolMetadata(
		ctx context.Context,
		poolID string,
	) (PoolMetadataInfo, error)

	// PoolDetail returns the OpenAPI pool detail object for the requested
	// pool (bech32 or hex ID), computing epoch-sensitive aggregates
	// (blocks_epoch, live/active stake, saturation) as of the current
	// epoch.
	PoolDetail(ctx context.Context, poolID string) (PoolDetailInfo, error)

	// AddressUTXOs returns the paginated current UTxOs for
	// an address along with the total number of matching
	// results before pagination.
	AddressUTXOs(
		ctx context.Context,
		address string,
		params PaginationParams,
	) ([]AddressUTXOInfo, int, error)

	// AddressTransactions returns the paginated transaction
	// history for an address, optionally restricted to an
	// inclusive from/to block-range position, along with the total
	// number of matching results before pagination. An address that
	// was never on chain yields ErrAddressNotFound.
	AddressTransactions(
		ctx context.Context,
		address string,
		params TransactionRangeParams,
	) ([]AddressTransactionInfo, int, error)

	// MetadataTransactions returns the paginated transactions
	// containing the requested metadata label, with JSON values. A
	// label no transaction carries yields ErrMetadataLabelNotFound,
	// here and in MetadataTransactionsCBOR.
	MetadataTransactions(
		ctx context.Context,
		label uint64,
		params PaginationParams,
	) ([]MetadataTransactionJSONInfo, int, error)

	// MetadataTransactionsCBOR returns the paginated transactions
	// containing the requested metadata label, with CBOR values.
	MetadataTransactionsCBOR(
		ctx context.Context,
		label uint64,
		params PaginationParams,
	) ([]MetadataTransactionCBORInfo, int, error)

	// MetadataLabels returns the paginated transaction metadata labels in
	// use with their transaction counts, along with the number of labels.
	MetadataLabels(
		ctx context.Context,
		params PaginationParams,
	) ([]MetadataLabelInfo, int, error)

	// XpubAddress derives the address for an account extended public key,
	// role and index on the node's network.
	XpubAddress(xpub []byte, role uint32, index uint32) (string, error)

	// Transaction returns summary details for a transaction hash.
	Transaction(ctx context.Context, hash []byte) (TransactionInfo, error)

	// TransactionSubmit submits raw signed transaction CBOR to the mempool.
	TransactionSubmit(ctx context.Context, txCbor []byte) (string, error)

	// TransactionEvaluate evaluates script execution units for raw transaction
	// CBOR without submitting the transaction. Inputs found in the
	// additional UTxOs resolve to them before the ledger's UTxO set, except
	// that an entry the ledger also holds is dropped when it agrees with the
	// ledger's output or names no output, so the ledger's own is used; a
	// disagreeing entry is reported as an overlap, and an entry with no
	// output that the ledger lacks returns ErrAdditionalUtxoUnresolved. Shelley
	// through Mary transactions return an *IncompatibleEraError, and Byron
	// transactions return ErrInvalidTransaction.
	TransactionEvaluate(
		ctx context.Context,
		txCbor []byte,
		additional []lcommon.Utxo,
	) (TransactionEvaluationResponse, error)

	// TransactionCBOR returns raw signed transaction CBOR bytes.
	TransactionCBOR(ctx context.Context, hash []byte) ([]byte, error)

	// TransactionMetadata returns transaction metadata labels as JSON values.
	TransactionMetadata(ctx context.Context, hash []byte) ([]TransactionMetadataInfo, error)

	// TransactionMetadataCBOR returns transaction metadata labels as CBOR values.
	TransactionMetadataCBOR(ctx context.Context, hash []byte) ([]TransactionMetadataCBORInfo, error)

	// TransactionUTXOs returns transaction inputs and outputs.
	TransactionUTXOs(ctx context.Context, hash []byte) (TransactionUTXOsInfo, error)

	// TransactionDelegations returns delegation certificates in a transaction.
	TransactionDelegations(ctx context.Context, hash []byte) ([]TransactionDelegationInfo, error)

	// TransactionStakeAddresses returns stake address certificates in a transaction.
	TransactionStakeAddresses(
		ctx context.Context,
		hash []byte,
	) ([]TransactionStakeAddressInfo, error)

	// TransactionWithdrawals returns reward withdrawals in a transaction.
	TransactionWithdrawals(ctx context.Context, hash []byte) ([]TransactionWithdrawalInfo, error)

	// TransactionMIRs returns MIR certificates in a transaction.
	TransactionMIRs(ctx context.Context, hash []byte) ([]TransactionMIRInfo, error)

	// TransactionPoolUpdates returns pool registration certificates in a transaction.
	TransactionPoolUpdates(ctx context.Context, hash []byte) ([]TransactionPoolUpdateInfo, error)

	// TransactionPoolRetires returns pool retirement certificates in a transaction.
	TransactionPoolRetires(ctx context.Context, hash []byte) ([]TransactionPoolRetireInfo, error)

	// TransactionRedeemers returns Plutus redeemers in a transaction.
	TransactionRedeemers(ctx context.Context, hash []byte) ([]TransactionRedeemerInfo, error)

	// TransactionRequiredSigners returns required signing key hashes in a transaction.
	TransactionRequiredSigners(
		ctx context.Context,
		hash []byte,
	) ([]TransactionRequiredSignerInfo, error)

	// Asset returns native asset information for a
	// concatenated hex asset ID ({policy_id}{asset_name}).
	Asset(
		ctx context.Context,
		policyID string,
		assetName []byte,
	) (AssetInfo, error)

	// AssetAddresses returns paginated addresses currently holding the given
	// asset, along with the total holder count before pagination.
	AssetAddresses(
		ctx context.Context,
		policyID string,
		assetName []byte,
		params PaginationParams,
	) ([]AssetHolderInfo, int, error)

	// DRep returns governance DRep information for a parsed
	// DRep credential.
	DRep(context.Context, DRepCredential) (DRepInfo, error)

	// DReps returns the paginated DRep list along with the total
	// number of matching results before pagination.
	DReps(context.Context, DRepListParams) ([]DRepListItemInfo, int, error)

	// Account returns stake-account information for the
	// requested stake address.
	Account(context.Context, string) (AccountInfo, error)

	// AccountAssociatedAddresses returns payment addresses
	// associated with the requested stake address.
	AccountAssociatedAddresses(context.Context,
		string,
		PaginationParams,
	) ([]AccountAssociatedAddressInfo, int, error)

	// AccountStakeHistory returns the stake an account held in each retained
	// epoch distribution. It returns ErrHistoryNotRetained when the account's
	// history predates the oldest retained distribution and none remains.
	AccountStakeHistory(context.Context,
		string,
		PaginationParams,
	) ([]AccountStakeHistoryInfo, int, error)

	// AccountMIRs returns the Move Instantaneous Rewards paid to the
	// requested stake address.
	AccountMIRs(context.Context,
		string,
		PaginationParams,
	) ([]AccountMIRInfo, int, error)

	// AccountAddressAssets returns the native assets held across the
	// addresses of the requested stake address.
	AccountAddressAssets(context.Context,
		string,
		PaginationParams,
	) ([]AddressAmountInfo, int, error)

	// AccountAddressTotal returns the received and sent totals across the
	// addresses of the requested stake address.
	AccountAddressTotal(
		context.Context,
		string,
	) (AccountAddressTotalInfo, error)

	// AccountDelegationHistory returns delegation history
	// rows for the requested stake address.
	AccountDelegationHistory(context.Context,
		string,
		PaginationParams,
	) ([]AccountDelegationHistoryInfo, int, error)

	// AccountRegistrationHistory returns registration
	// history rows for the requested stake address.
	AccountRegistrationHistory(context.Context,
		string,
		PaginationParams,
	) ([]AccountRegistrationHistoryInfo, int, error)

	// AccountRewardHistory returns reward history rows for
	// the requested stake address.
	AccountRewardHistory(context.Context,
		string,
		PaginationParams,
	) ([]AccountRewardHistoryInfo, int, error)

	// AccountUTXOs returns the current UTxOs controlled by the
	// stake credential behind the requested stake address.
	AccountUTXOs(context.Context,
		string,
		PaginationParams,
	) ([]AccountUTXOInfo, int, error)

	// AccountWithdrawals returns withdrawal history rows for
	// the requested stake address.
	AccountWithdrawals(context.Context,
		string,
		PaginationParams,
	) ([]AccountWithdrawalInfo, int, error)

	// AccountTransactions returns transactions associated with
	// addresses controlled by the stake credential behind the
	// requested stake address, optionally filtered by an
	// inclusive from/to block-range position.
	AccountTransactions(context.Context,
		string,
		TransactionRangeParams,
	) ([]AccountTransactionInfo, int, error)
}

// ChainTipInfo holds chain tip data needed by the API.
type ChainTipInfo struct {
	BlockHash   string
	Slot        uint64
	BlockNumber uint64
}

// BlockInfo holds block data needed by the API.
type BlockInfo struct {
	Hash          string
	Slot          uint64
	Epoch         uint64
	EpochSlot     uint64
	Height        uint64
	Time          int64
	Size          uint64
	TxCount       int
	SlotLeader    string
	PreviousBlock string
	Confirmations uint64
	// Output is the total lovelace output of the block's transactions.
	Output string
	// Fees is the total lovelace fees of the block's transactions.
	Fees string
	// BlockVRF is the bech32-encoded (vrf_vk) VRF verification key from the
	// Praos/TPraos header, or nil for Byron/unknown headers.
	BlockVRF *string
	// OPCert is the hex-encoded operational certificate hot vkey, or nil for
	// Byron/unknown headers.
	OPCert *string
	// OPCertCounter is the operational certificate issue counter as a decimal
	// string, or nil for Byron/unknown headers.
	OPCertCounter *string
	// NextBlock is the hash of the block that builds on this one, or nil when
	// this block is the chain tip.
	NextBlock *string
	// IsGenesis marks the pseudo-block db-sync records for the genesis
	// distribution. It has no height, slot, epoch or predecessor, so those
	// fields are reported as null.
	IsGenesis bool
	// IsEpochBoundary marks a Byron epoch boundary block. It occupies no slot
	// and shares its parent's height, so db-sync records neither, and the
	// slot, epoch_slot and height fields are reported as null.
	IsEpochBoundary bool
}

// EpochInfo holds epoch data needed by the API.
type EpochInfo struct {
	Epoch          uint64
	StartTime      int64
	EndTime        int64
	FirstBlockTime int64
	LastBlockTime  int64
	BlockCount     int
	TxCount        int
	// Output is the total lovelace of the outputs created in the epoch.
	Output string
	// Fees is the total lovelace of the fees paid in the epoch.
	Fees string
	// ActiveStake is the lovelace of stake active in the epoch, or nil when
	// the epoch has no captured stake distribution.
	ActiveStake *string
}

// PoolHistoryInfo is one epoch of a pool's history.
type PoolHistoryInfo struct {
	Epoch uint64
	// Blocks is the number of blocks the pool minted in the epoch.
	Blocks int
	// ActiveStake is the pool's active stake in lovelace.
	ActiveStake string
	// ActiveSize is the pool's share of the network's active stake.
	ActiveSize      float64
	DelegatorsCount uint64
	// Rewards is the lovelace the pool's leader and members earned, before
	// it is split between them.
	Rewards string
	// Fees is the operator's cut of Rewards: the fixed cost plus the margin
	// of the remainder, never more than Rewards. When Rewards does not exceed
	// the fixed cost, Fees equals Rewards.
	Fees string
}

// PoolRelayInfo is one relay of a pool registration. Empty strings are
// absent values.
type PoolRelayInfo struct {
	IPv4   string
	IPv6   string
	DNS    string
	DNSSrv string
	Port   int
}

// PoolDelegatorInfo is one delegator of a pool.
type PoolDelegatorInfo struct {
	Address   string
	LiveStake string
}

// PoolUpdateInfo is one registration or retirement certificate of a pool.
type PoolUpdateInfo struct {
	TxHash    string
	CertIndex int
	// Action is "registered" or "deregistered".
	Action string
}

// EpochStakeInfo is one delegator's stake in an epoch's distribution.
type EpochStakeInfo struct {
	StakeAddress string
	PoolID       string
	Amount       string
}

// EpochPoolStakeInfo is one delegator's stake to a pool in an epoch's
// distribution.
type EpochPoolStakeInfo struct {
	StakeAddress string
	Amount       string
}

// ProtocolParamsInfo holds protocol parameter data needed
// by the API.
type ProtocolParamsInfo struct {
	Epoch              uint64
	MinFeeA            int
	MinFeeB            int
	MaxBlockSize       int
	MaxTxSize          int
	MaxBlockHeaderSize int
	KeyDeposit         string
	PoolDeposit        string
	EMax               int
	NOpt               int
	A0                 float64
	Rho                float64
	Tau                float64
	ProtocolMajorVer   int
	ProtocolMinorVer   int
	MinPoolCost        string
	// MinUtxo is minUTxOValue through Mary and the coins-per-UTxO value from
	// Alonzo on, matching Blockfrost's min_utxo.
	MinUtxo               string
	DecentralisationParam float64
	// ExtraEntropy is the extraEntropy nonce as hex, nil when it is neutral
	// or the era has no such parameter.
	ExtraEntropy *string
	// Nonce is the epoch nonce as hex, empty when the node holds none.
	Nonce string
	// Alonzo-era execution, size and collateral parameters. These are nil
	// for pre-Alonzo eras where they do not exist.
	CoinsPerUtxoSize    *string
	PriceMem            *float64
	PriceStep           *float64
	MaxTxExMem          *string
	MaxTxExSteps        *string
	MaxBlockExMem       *string
	MaxBlockExSteps     *string
	MaxValSize          *string
	CollateralPercent   *int
	MaxCollateralInputs *int
	// Conway-era governance and reference-script parameters. These are nil
	// for pre-Conway eras where they do not apply.
	PvtMotionNoConfidence      *float64
	PvtCommitteeNormal         *float64
	PvtCommitteeNoConfidence   *float64
	PvtHardForkInitiation      *float64
	PvtPPSecurityGroup         *float64
	DvtMotionNoConfidence      *float64
	DvtCommitteeNormal         *float64
	DvtCommitteeNoConfidence   *float64
	DvtUpdateToConstitution    *float64
	DvtHardForkInitiation      *float64
	DvtPPNetworkGroup          *float64
	DvtPPEconomicGroup         *float64
	DvtPPTechnicalGroup        *float64
	DvtPPGovGroup              *float64
	DvtTreasuryWithdrawal      *float64
	CommitteeMinSize           *string
	CommitteeMaxTermLength     *string
	GovActionLifetime          *string
	GovActionDeposit           *string
	DRepDeposit                *string
	DRepActivity               *string
	MinFeeRefScriptCostPerByte *float64
	// CostModels holds cost models keyed by Plutus version name, each mapping
	// parameter names to values, matching the Blockfrost cost_models field.
	// nil when the era carries no cost models.
	CostModels *any
	// CostModelsRaw holds cost models keyed by Plutus version name with raw
	// integer arrays, matching the Blockfrost cost_models_raw field. nil
	// when the era carries no cost models.
	CostModelsRaw *any
}

// NetworkInfo holds network supply and stake data needed by the API.
type NetworkInfo struct {
	Supply NetworkSupplyInfo
	Stake  NetworkStakeInfo
}

// NetworkSupplyInfo holds network supply data needed by the API.
type NetworkSupplyInfo struct {
	Max         string
	Total       string
	Circulating string
	Locked      string
	Treasury    string
	Reserves    string
}

// NetworkStakeInfo holds network stake data needed by the API.
type NetworkStakeInfo struct {
	Live   string
	Active string
}

// NetworkEraInfo holds a Blockfrost hard-fork era summary.
type NetworkEraInfo struct {
	Era    string
	Start  NetworkEraBoundInfo
	End    *NetworkEraBoundInfo
	Params NetworkEraParamsInfo
}

// NetworkEraBoundInfo holds an era boundary.
type NetworkEraBoundInfo struct {
	Time  int64
	Slot  uint64
	Epoch uint64
}

// NetworkEraParamsInfo holds era timing parameters.
type NetworkEraParamsInfo struct {
	EpochLength uint64
	SlotLength  uint64
	SafeZone    uint64
}

// GenesisInfo holds Shelley genesis configuration values.
type GenesisInfo struct {
	ActiveSlotsCoefficient float32
	UpdateQuorum           int
	MaxLovelaceSupply      string
	NetworkMagic           int
	EpochLength            int
	SystemStart            int
	SlotsPerKESPeriod      int
	SlotLength             int
	MaxKESEvolutions       int
	SecurityParam          int
}

// PoolRetiringInfo is one entry of the retiring pools list.
type PoolRetiringInfo struct {
	PoolID string
	Epoch  uint64
}

// PoolMetadataInfo holds a pool's registered metadata: the on-chain
// anchor (URL and hash) plus the off-chain document fields when the
// document has been fetched and validated. Error carries the fetch
// failure when the document could not be retrieved or validated.
type PoolMetadataInfo struct {
	PoolID      string
	Hex         string
	URL         *string
	Hash        *string
	Ticker      *string
	Name        *string
	Description *string
	Homepage    *string
	Error       *OffchainFetchErrorInfo
}

// OffchainFetchErrorInfo describes a failed off-chain metadata fetch in
// Blockfrost's error-object form.
type OffchainFetchErrorInfo struct {
	Code    string
	Message string
}

// PoolExtendedInfo holds pool data needed by the /pools/extended endpoint,
// following the Blockfrost OpenAPI 0.1.90 pool_list_extended schema.
// Neither vrf_key nor relays is part of that schema (vrf_key belongs to the
// pool-detail schema instead; see PoolDetailInfo), so this type omits both.
type PoolExtendedInfo struct {
	PoolID         string
	Hex            string
	ActiveStake    string
	LiveStake      string
	BlocksMinted   uint64
	LiveSaturation float64
	DeclaredPledge string
	MarginCost     float64
	FixedCost      string
	Metadata       *PoolExtendedMetadataInfo
}

// PoolExtendedMetadataInfo holds the nullable metadata object nested in
// pool_list_extended: the on-chain anchor (URL/hash) plus the off-chain
// document fields when fetched and validated, or Error when the fetch or
// validation failed. A nil *PoolExtendedMetadataInfo means the pool has no
// registered metadata anchor at all (metadata: null); this mirrors
// PoolMetadataInfo's fields but omits PoolID/Hex, which pool_list_extended
// carries at the parent object level instead of inside metadata.
type PoolExtendedMetadataInfo struct {
	URL         *string
	Hash        *string
	Ticker      *string
	Name        *string
	Description *string
	Homepage    *string
	Error       *OffchainFetchErrorInfo
}

// PoolDetailInfo holds pool data needed by the /pools/{pool_id} endpoint,
// following the Blockfrost OpenAPI 0.1.90 pool schema.
type PoolDetailInfo struct {
	PoolID         string
	Hex            string
	VrfKey         string
	LiveStake      string
	ActiveStake    string
	DeclaredPledge string
	LivePledge     string
	FixedCost      string
	RewardAccount  string
	Owners         []string
	// Registration and Retirement are the transaction hashes of the pool's
	// registration and retirement certificates, oldest first. Certificates
	// with no linked transaction (rows synthesized by a Mithril
	// ledger-state import) are excluded since they have no originating
	// transaction to report.
	Registration   []string
	Retirement     []string
	CalidusKey     *PoolCalidusKeyInfo
	BlocksMinted   uint64
	BlocksEpoch    uint64
	LiveDelegators uint64
	LiveSize       float64
	LiveSaturation float64
	ActiveSize     float64
	MarginCost     float64
}

// PoolCalidusKeyInfo holds a pool's latest valid CIP-0151 Calidus key
// registration (Blockfrost's calidus_key object), read from CIP-0088
// metadata under label 867.
type PoolCalidusKeyInfo struct {
	ID          string
	PubKey      string
	Nonce       uint64
	TxHash      string
	BlockHeight uint64
	BlockTime   int64
	Epoch       uint64
}

// AccountStakeHistoryInfo is the stake an account held in one epoch.
type AccountStakeHistoryInfo struct {
	ActiveEpoch uint64
	Amount      string
	PoolID      string
}

// AccountMIRInfo is one Move Instantaneous Rewards payment to an account.
type AccountMIRInfo struct {
	TxHash string
	Amount string
}

// AccountAddressTotalInfo is the lifetime received and sent totals across
// the addresses of an account. Each sum lists lovelace first.
type AccountAddressTotalInfo struct {
	StakeAddress string
	ReceivedSum  []AddressAmountInfo
	SentSum      []AddressAmountInfo
	TxCount      int
}

// AddressAmountInfo holds amount data needed by address
// UTxO responses.
type AddressAmountInfo struct {
	Unit     string
	Quantity string
}

// AddressInfo holds address summary data needed by the API.
type AddressInfo struct {
	Address      string
	Amount       []AddressAmountInfo
	StakeAddress *string
	Type         string
	Script       bool
}

// AddressUTXOInfo holds address UTxO data needed by the
// API.
type AddressUTXOInfo struct {
	Address string
	TxHash  string
	// TxIndex is the deprecated Blockfrost alias for OutputIndex (the UTxO's
	// index within its producing transaction); it carries the same value.
	TxIndex             uint32
	OutputIndex         uint32
	Amount              []AddressAmountInfo
	Block               string
	DataHash            *string
	InlineDatum         *string
	ReferenceScriptHash *string
}

// AddressTransactionInfo holds address transaction data
// needed by the API.
type AddressTransactionInfo struct {
	TxHash      string
	TxIndex     uint32
	BlockHeight uint64
	BlockTime   int64
}

// MetadataTransactionJSONInfo holds metadata label query
// data for the JSON endpoint.
type MetadataTransactionJSONInfo struct {
	TxHash       string
	JSONMetadata json.RawMessage
}

// MetadataLabelInfo is a transaction metadata label in use and the number of
// transactions carrying it.
type MetadataLabelInfo struct {
	Label uint64
	Count uint64
}

// MetadataTransactionCBORInfo holds metadata label query
// data for the CBOR endpoint.
type MetadataTransactionCBORInfo struct {
	TxHash   string
	Metadata string
}

// TransactionInfo holds transaction summary data needed by the API.
type TransactionInfo struct {
	InvalidBefore      *string
	InvalidHereafter   *string
	OutputAmount       []AddressAmountInfo
	Hash               string
	Block              string
	Deposit            string
	Fees               string
	TreasuryDonation   string
	Slot               uint64
	BlockHeight        uint64
	BlockTime          int64
	Size               int
	Index              uint32
	UtxoCount          int
	WithdrawalCount    int
	MirCertCount       int
	DelegationCount    int
	StakeCertCount     int
	PoolUpdateCount    int
	PoolRetireCount    int
	AssetMintBurnCount int
	RedeemerCount      int
	ValidContract      bool
}

// TransactionMetadataInfo holds a transaction metadata label and JSON value.
type TransactionMetadataInfo struct {
	JSONMetadata json.RawMessage
	Label        string
}

// TransactionMetadataCBORInfo holds a transaction metadata label and CBOR value.
type TransactionMetadataCBORInfo struct {
	CBORMetadata string
	Label        string
}

// TransactionUTXOsInfo holds transaction inputs and outputs.
type TransactionUTXOsInfo struct {
	Hash    string
	Inputs  []TransactionInputInfo
	Outputs []TransactionOutputInfo
}

// TransactionInputInfo holds one transaction input.
type TransactionInputInfo struct {
	ReferenceScriptHash *string
	InlineDatum         *string
	DataHash            *string
	Address             string
	TxHash              string
	Amount              []AddressAmountInfo
	OutputIndex         uint32
	Collateral          bool
	Reference           *bool
}

// TransactionOutputInfo holds one transaction output.
type TransactionOutputInfo struct {
	ReferenceScriptHash *string
	InlineDatum         *string
	DataHash            *string
	ConsumedByTx        *string
	Address             string
	Amount              []AddressAmountInfo
	OutputIndex         uint32
	Collateral          bool
}

// TransactionDelegationInfo holds one delegation certificate.
type TransactionDelegationInfo struct {
	Address     string
	PoolID      string
	Index       int
	CertIndex   int
	ActiveEpoch uint64
}

// TransactionStakeAddressInfo holds one stake registration/deregistration certificate.
type TransactionStakeAddressInfo struct {
	Address      string
	CertIndex    int
	Registration bool
}

// TransactionWithdrawalInfo holds one reward withdrawal.
type TransactionWithdrawalInfo struct {
	Address string
	Amount  string
}

// TransactionMIRInfo holds one MIR target.
type TransactionMIRInfo struct {
	Address   string
	Amount    string
	CertIndex int
	Pot       string
}

// TransactionPoolUpdateInfo holds one pool registration certificate.
type TransactionPoolUpdateInfo struct {
	Metadata      *TransactionPoolMetadataInfo
	Owners        []string
	Relays        []TransactionPoolRelayInfo
	ActiveEpoch   uint64
	CertIndex     int
	FixedCost     string
	MarginCost    float64
	Pledge        string
	PoolID        string
	RewardAccount string
	VrfKey        string
}

// TransactionPoolMetadataInfo holds a pool registration certificate's
// metadata anchor plus the off-chain document fields fetched for that anchor's
// URL and hash. The off-chain fields are nil when no valid document was
// fetched for the anchor.
type TransactionPoolMetadataInfo struct {
	URL         string
	Hash        string
	Ticker      *string
	Name        *string
	Description *string
	Homepage    *string
}

// TransactionPoolRelayInfo holds one pool relay from a pool registration cert.
type TransactionPoolRelayInfo struct {
	DNS    string
	DNSSrv string
	IPv4   string
	IPv6   string
	Port   *int
}

// TransactionPoolRetireInfo holds one pool retirement certificate.
type TransactionPoolRetireInfo struct {
	PoolID        string
	CertIndex     int
	RetiringEpoch uint64
}

// TransactionRedeemerInfo holds one Plutus redeemer.
type TransactionRedeemerInfo struct {
	DatumHash        string
	TxIndex          int
	Purpose          string
	ScriptHash       string
	RedeemerDataHash string
	UnitMem          string
	UnitSteps        string
	Fee              string
}

// TransactionRequiredSignerInfo holds one required signing key hash.
type TransactionRequiredSignerInfo struct {
	WitnessHash string
}

// AssetInfo holds native asset data needed by the API.
type AssetInfo struct {
	OnchainMetadata         *any
	OnchainMetadataStandard *string
	OnchainMetadataExtra    *string
	Metadata                *any
	Asset                   string
	PolicyID                string
	AssetName               string
	Fingerprint             string
	Quantity                string
	InitialMintTxHash       string
	MintOrBurnCount         int
}

// AssetHolderInfo holds address and quantity data for a single asset holder.
type AssetHolderInfo struct {
	Address  string
	Quantity string
}

// DRepCredential holds a parsed governance DRep identifier.
type DRepCredential struct {
	ID                 string
	Hash               []byte
	HasScript          bool
	CredentialTagKnown bool
	// CIP129 is set when the identifier carried the CIP-129 header byte,
	// which responses then echo in hex. A CIP-105 drep_script identifier
	// names the credential kind by its prefix and carries no header.
	CIP129 bool
	// Predefined is set for the special DReps
	// (drep_always_abstain, drep_always_no_confidence), which carry
	// no credential hash. The value is a models.DrepType* constant.
	Predefined *uint64
}

// DRepInfo holds DRep data needed by the governance API,
// following the Blockfrost OpenAPI 0.1.90 drep schema.
type DRepInfo struct {
	DRepID          string
	Hex             string
	Amount          string
	Active          bool
	ActiveEpoch     *uint64
	HasScript       bool
	Retired         bool
	Expired         bool
	LastActiveEpoch *uint64
}

// DRepListParams holds query parameters for the DRep list endpoint.
type DRepListParams struct {
	Pagination    PaginationParams
	OrderByAmount bool
	Retired       *bool
	Expired       *bool
}

// DRepListItemInfo is one entry of the DRep list endpoint. Unlike
// DRepInfo it always uses CIP-129 identifiers and carries the
// resolved anchor metadata.
type DRepListItemInfo struct {
	DRepID          string
	Hex             string
	Amount          string
	HasScript       bool
	Retired         bool
	Expired         bool
	LastActiveEpoch *uint64
	Metadata        *DRepMetadataInfo
}

// DRepMetadataInfo is the resolved CIP-119 anchor document for a DRep.
type DRepMetadataInfo struct {
	URL          string
	Hash         string
	JSONMetadata json.RawMessage
	Bytes        string
}

// AccountInfo holds stake-account data needed by the API.
type AccountInfo struct {
	StakeAddress       string
	Active             bool
	ActiveEpoch        *int64
	ControlledAmount   string
	RewardsSum         string
	WithdrawalsSum     string
	ReservesSum        string
	TreasurySum        string
	WithdrawableAmount string
	PoolID             *string
	DrepID             *string
	Registered         bool
}

// AccountAssociatedAddressInfo holds a payment address
// associated with a stake key.
type AccountAssociatedAddressInfo struct {
	Address string
}

// AccountDelegationHistoryInfo holds a stake-account
// delegation history row.
type AccountDelegationHistoryInfo struct {
	ActiveEpoch int32
	TxHash      string
	Amount      string
	PoolID      string
	TxSlot      int64
	BlockTime   int64
	BlockHeight int64
}

// AccountRegistrationHistoryInfo holds a stake-account
// registration history row.
type AccountRegistrationHistoryInfo struct {
	TxHash string
	Action string
	// Deposit is nil for a deregistration.
	Deposit     *string
	TxSlot      int64
	BlockTime   int64
	BlockHeight int64
}

// AccountRewardHistoryInfo holds a stake-account reward
// history row.
type AccountRewardHistoryInfo struct {
	Epoch  int32
	Amount string
	PoolID string
	// Type is the Blockfrost reward-type enum spelling (leader, member,
	// pool_deposit_refund) mapped from models.RewardAccountOutput.RewardType.
	Type string
}

// AccountUTXOInfo holds a stake-account UTxO row.
type AccountUTXOInfo struct {
	Address string
	TxHash  string
	// TxIndex is the deprecated Blockfrost alias for OutputIndex (the UTxO's
	// index within its producing transaction); it carries the same value.
	TxIndex             uint32
	OutputIndex         uint32
	Amount              []AddressAmountInfo
	Block               string
	DataHash            *string
	InlineDatum         *string
	ReferenceScriptHash *string
}

// AccountWithdrawalInfo holds a stake-account withdrawal
// history row.
type AccountWithdrawalInfo struct {
	TxHash      string
	Amount      string
	TxSlot      int64
	BlockTime   int64
	BlockHeight int64
}

// BlockRangePosition holds a parsed Blockfrost account or address transactions
// from/to query value: a block number and an optional transaction
// index within that block (the "block:index" form).
type BlockRangePosition struct {
	Block uint64
	Index *uint32
}

// TransactionRangeParams holds query parameters for the account and
// address transaction endpoints: standard pagination plus the optional
// inclusive from/to block-range filter.
type TransactionRangeParams struct {
	Pagination PaginationParams
	From       *BlockRangePosition
	To         *BlockRangePosition
}

// AccountTransactionInfo holds a stake-account transaction row: one
// entry per distinct address (sharing the stake credential) involved in
// the transaction.
type AccountTransactionInfo struct {
	Address     string
	TxHash      string
	TxIndex     uint32
	BlockHeight uint64
	BlockTime   int64
}
