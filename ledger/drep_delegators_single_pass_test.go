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

package ledger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

var (
	errAbortDRepDelegatorsTxn = errors.New("abort transaction")
	delegDRepA                = bytes.Repeat([]byte{0xa1}, 28)
	delegDRepB                = bytes.Repeat([]byte{0xb2}, 28)
	delegDRepC                = bytes.Repeat([]byte{0xc3}, 28)
)

func delegAccount(
	n byte,
	drep []byte,
	drepType uint64,
	active bool,
) models.Account {
	return models.Account{
		StakingKey:  bytes.Repeat([]byte{n}, 28),
		Active:      active,
		CreatedSlot: 100,
		Drep:        drep,
		DrepType:    drepType,
		Reward:      types.Uint64(1),
	}
}

// delegatorsOf is the expected delegator list of the DRep: the accounts n,
// each a key credential, in credential order.
func delegatorsOf(ns ...byte) []olocalstatequery.StakeCredential {
	out := make([]olocalstatequery.StakeCredential, 0, len(ns))
	for _, n := range ns {
		out = append(out, olocalstatequery.StakeCredential{
			Tag:   0,
			Bytes: lcommon.NewBlake2b224(bytes.Repeat([]byte{n}, 28)),
		})
	}
	slices.SortFunc(out, func(a, b olocalstatequery.StakeCredential) int {
		return bytes.Compare(a.Bytes[:], b.Bytes[:])
	})
	return out
}

func drepMapKey(typ uint64, drep []byte) string {
	return models.StakeCredentialRef{Tag: uint8(typ), Key: drep}.MapKey()
}

// referenceDRepDelegators groups the delegators of every DRep as the read did
// before it loaded each account once: the active credentials of the set and
// the staged changes, each confirmed with accountView, then those accounts in
// batches.
func referenceDRepDelegators(
	t *testing.T,
	ls *LedgerState,
	txn *database.Txn,
) map[string][]olocalstatequery.StakeCredential {
	t.Helper()
	src, ok := ls.accountListSource(txn)
	require.True(t, ok)
	refs, err := src.ar.ActiveAccountRefs()
	require.NoError(t, err)
	refs, err = src.stagedAccountRefs(refs, refSet(refs))
	require.NoError(t, err)
	var active []models.StakeCredentialRef
	for _, ref := range refs {
		a, err := ls.accountView(src.ar, txn, ref.Tag, ref.Key)
		require.NoError(t, err)
		if a != nil && a.Active {
			active = append(active, ref)
		}
	}
	ret := make(map[string][]olocalstatequery.StakeCredential)
	for start := 0; start < len(active); start += 2 {
		batch := active[start:min(start+2, len(active))]
		for _, ref := range batch {
			a, err := ls.accountView(src.ar, txn, ref.Tag, ref.Key)
			require.NoError(t, err)
			if a == nil || len(a.Drep) == 0 ||
				a.DrepType > models.DrepTypeScriptHash {
				continue
			}
			k := drepMapKey(a.DrepType, a.Drep)
			ret[k] = append(ret[k], olocalstatequery.StakeCredential{
				Tag:   uint64(ref.Tag),
				Bytes: lcommon.NewBlake2b224(ref.Key),
			})
		}
	}
	for _, v := range ret {
		slices.SortFunc(v, func(a, b olocalstatequery.StakeCredential) int {
			return bytes.Compare(a.Bytes[:], b.Bytes[:])
		})
	}
	return ret
}

// delegatorsFixture commits accounts across three blocks, so the set's
// journal can roll back to slot 160.
//
//	slot 150: 1,2 -> A; 3 -> B; 4 -> script C; 5 no DRep; 6 always-abstain;
//	          7 inactive -> A
//	slot 160: 8 -> A; 2 -> B
//	slot 170: 2 -> C; 11 -> A
func delegatorsFixture(t *testing.T) (*LedgerState, *database.Database) {
	t.Helper()
	ls, db := newExpiryRollbackTestLedgerWithEpochs(
		t, false, 0, expiryRollbackSmallEpochCount,
	)
	key := models.DrepTypeAddrKeyHash
	expiryRollbackBlock(t, ls, db, 150, func(txn *database.Txn) error {
		ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
			{Slot: 150, Account: delegAccount(1, delegDRepA, key, true)},
			{Slot: 150, Account: delegAccount(2, delegDRepA, key, true)},
			{Slot: 150, Account: delegAccount(3, delegDRepB, key, true)},
			{Slot: 150, Account: delegAccount(4, delegDRepC, models.DrepTypeScriptHash, true)},
			{Slot: 150, Account: delegAccount(5, nil, 0, true)},
			{Slot: 150, Account: delegAccount(6, nil, models.DrepTypeAlwaysAbstain, true)},
			{Slot: 150, Account: delegAccount(7, delegDRepA, key, false)},
		}})
		return nil
	})
	expiryRollbackBlock(t, ls, db, 160, func(txn *database.Txn) error {
		ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
			{Slot: 160, Account: delegAccount(8, delegDRepA, key, true)},
			{Slot: 160, Account: delegAccount(2, delegDRepB, key, true)},
		}})
		return nil
	})
	expiryRollbackBlock(t, ls, db, 170, func(txn *database.Txn) error {
		ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
			{Slot: 170, Account: delegAccount(2, delegDRepC, key, true)},
			{Slot: 170, Account: delegAccount(11, delegDRepA, key, true)},
		}})
		return nil
	})
	return ls, db
}

func runDelegatorsTxn(
	t *testing.T,
	db *database.Database,
	fn func(txn *database.Txn),
) {
	t.Helper()
	err := db.Transaction(context.Background(), true).
		Do(func(txn *database.Txn) error {
			fn(txn)
			return errAbortDRepDelegatorsTxn
		})
	require.ErrorIs(t, err, errAbortDRepDelegatorsTxn)
}

// The unrestricted DRep read groups the active accounts by their DRep, as the
// accounts stand in the transaction: committed, then staged registrations,
// deregistrations, redelegations and DRep changes, and under a staged
// rollback.
func TestAllDRepDelegatorsOverStagedChanges(t *testing.T) {
	t.Parallel()
	key := models.DrepTypeAddrKeyHash
	ctx := context.Background()

	t.Run("committed only", func(t *testing.T) {
		t.Parallel()
		ls, db := delegatorsFixture(t)
		runDelegatorsTxn(t, db, func(txn *database.Txn) {
			got, err := ls.allDRepDelegators(ctx, txn)
			require.NoError(t, err)
			require.Equal(t, map[string][]olocalstatequery.StakeCredential{
				drepMapKey(key, delegDRepA):                       delegatorsOf(1, 8, 11),
				drepMapKey(key, delegDRepB):                       delegatorsOf(3),
				drepMapKey(models.DrepTypeScriptHash, delegDRepC): delegatorsOf(4),
				drepMapKey(key, delegDRepC):                       delegatorsOf(2),
			}, got)
			require.Equal(t, referenceDRepDelegators(t, ls, txn), got)
		})
	})

	t.Run("staged changes", func(t *testing.T) {
		t.Parallel()
		ls, db := delegatorsFixture(t)
		runDelegatorsTxn(t, db, func(txn *database.Txn) {
			ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				// registration
				{Slot: 200, Account: delegAccount(9, delegDRepA, key, true)},
				// deregistration, still naming its DRep
				{Slot: 200, Account: delegAccount(1, delegDRepA, key, false)},
				// redelegation, twice: the later change decides
				{Slot: 200, Account: delegAccount(3, delegDRepA, key, true)},
				{Slot: 201, Account: delegAccount(3, delegDRepC, key, true)},
				// delegation dropped
				{Slot: 200, Account: delegAccount(11, nil, 0, true)},
				// delegation to a DRep kind with no credential
				{Slot: 200, Account: delegAccount(5, nil, models.DrepTypeAlwaysNoConfidence, true)},
				// reactivated and delegated
				{Slot: 200, Account: delegAccount(7, delegDRepB, key, true)},
				// credential kind changes from key to script
				{Slot: 200, Account: delegAccount(8, delegDRepA, models.DrepTypeScriptHash, true)},
				// an account registered and deregistered in the transaction
				{Slot: 200, Account: delegAccount(12, delegDRepA, key, true)},
				{Slot: 201, Account: delegAccount(12, delegDRepA, key, false)},
			}})
			got, err := ls.allDRepDelegators(ctx, txn)
			require.NoError(t, err)
			require.Equal(t, map[string][]olocalstatequery.StakeCredential{
				drepMapKey(key, delegDRepA):                       delegatorsOf(9),
				drepMapKey(key, delegDRepB):                       delegatorsOf(7),
				drepMapKey(key, delegDRepC):                       delegatorsOf(2, 3),
				drepMapKey(models.DrepTypeScriptHash, delegDRepC): delegatorsOf(4),
				drepMapKey(models.DrepTypeScriptHash, delegDRepA): delegatorsOf(8),
			}, got)
			require.Equal(t, referenceDRepDelegators(t, ls, txn), got)
		})
	})

	t.Run("staged rollback", func(t *testing.T) {
		t.Parallel()
		ls, db := delegatorsFixture(t)
		runDelegatorsTxn(t, db, func(txn *database.Txn) {
			// Staged in the transaction that rolls back, a change survives
			// the rollback although its slot is past the target: a batch
			// applies its rollback before its own changes.
			ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				{Slot: 180, Account: delegAccount(13, delegDRepA, key, true)},
			}})
			hash := make([]byte, 32)
			hash[len(hash)-1] = 160
			ls.stageUtxoSetRollback(txn, ocommon.NewPoint(160, hash))
			require.False(t, ls.utxoSetFailed.Load())
			// Staged after the rollback.
			ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
				{Slot: 161, Account: delegAccount(14, delegDRepB, key, true)},
				{Slot: 161, Account: delegAccount(3, delegDRepB, key, false)},
			}})
			got, err := ls.allDRepDelegators(ctx, txn)
			require.NoError(t, err)
			// The slot 170 block is undone: 2 is back with B, 11 does not
			// exist.
			require.Equal(t, map[string][]olocalstatequery.StakeCredential{
				drepMapKey(key, delegDRepA):                       delegatorsOf(1, 8, 13),
				drepMapKey(key, delegDRepB):                       delegatorsOf(2, 14),
				drepMapKey(models.DrepTypeScriptHash, delegDRepC): delegatorsOf(4),
			}, got)
			require.Equal(t, referenceDRepDelegators(t, ls, txn), got)
		})
	})
}

// The unrestricted DRep read loads each account from the set once, however
// many accounts the set holds.
func TestAllDRepDelegatorsLoadsEachAccountOnce(t *testing.T) {
	t.Parallel()
	ls, db := delegatorsFixture(t)
	set := ls.config.UtxoSet
	counted, loads := CountAccountLoadsForTest(set)
	runDelegatorsTxn(t, db, func(txn *database.Txn) {
		ls.config.UtxoSet = counted
		defer func() { ls.config.UtxoSet = set }()
		got, err := ls.allDRepDelegators(context.Background(), txn)
		require.NoError(t, err)
		require.NotEmpty(t, got)
	})
	// Seven active accounts (1 to 6, 8) plus 11, with 7 inactive.
	require.Equal(t, uint64(8), loads.Load(),
		"each active account is loaded from the set once")
}

// overlayAccountReader answers Account with the committed account and
// AccountAt with that account carrying the slot as its reward, so a read
// shows which of the two answered it and for which slot.
type overlayAccountReader struct {
	AccountReader
	committed map[string]*models.Account
}

func (r *overlayAccountReader) Account(
	tag uint8, key []byte,
) (*models.Account, error) {
	return r.committed[models.NewStakeCredentialRef(tag, key).MapKey()], nil
}

func (r *overlayAccountReader) AccountAt(
	tag uint8, key []byte, slot uint64,
) (*models.Account, error) {
	a := r.committed[models.NewStakeCredentialRef(tag, key).MapKey()]
	if a == nil {
		return nil, nil
	}
	at := *a
	at.Reward = types.Uint64(slot)
	return &at, nil
}

// The overlay answers every account as accountView does for the same staged
// batches: the last surviving staged change, else the set as of the lowest
// staged rollback.
func TestAccountOverlayMatchesAccountView(t *testing.T) {
	t.Parallel()
	acct := func(n byte, slot uint64, reward uint64) models.Account {
		a := delegAccount(n, delegDRepA, models.DrepTypeAddrKeyHash, true)
		a.Reward, a.AddedSlot = types.Uint64(reward), slot
		return a
	}
	change := func(n byte, slot uint64, reward uint64) AccountChange {
		return AccountChange{Slot: slot, Account: acct(n, slot, reward)}
	}
	ls := overlayLedger(
		&utxoSetBatch{accounts: []AccountChange{
			change(1, 150, 1), change(2, 250, 2), change(1, 250, 3),
			change(4, 190, 4),
		}},
		rollbackBatch(200),
		&utxoSetBatch{accounts: []AccountChange{
			change(3, 210, 5), change(4, 215, 6),
		}},
		rollbackBatch(180),
		&utxoSetBatch{accounts: []AccountChange{change(5, 300, 7)}},
	)
	r := &overlayAccountReader{committed: map[string]*models.Account{}}
	for n := byte(1); n <= 6; n++ {
		a := acct(n, 100, 100)
		r.committed[models.NewStakeCredentialRef(0, a.StakingKey).MapKey()] = &a
	}
	ls.utxoSetApplyMu.RLock()
	overlay := ls.newAccountOverlay(nil)
	ls.utxoSetApplyMu.RUnlock()
	require.NotNil(t, overlay.ceiling)
	require.Equal(t, uint64(180), *overlay.ceiling)
	// The rollback to 200 drops the slot 250 changes and the rollback to 180
	// drops everything staged between the two; only the slot 150 change of
	// account 1 and the change after both survive. Every other account is
	// read from the set as of slot 180.
	want := map[byte]uint64{
		1: 1,
		2: 180,
		3: 180,
		4: 180,
		5: 7,
		6: 180,
	}
	for n, reward := range want {
		key := bytes.Repeat([]byte{n}, 28)
		got, err := overlay.get(r, 0, key)
		require.NoError(t, err)
		view, err := ls.accountView(r, nil, 0, key)
		require.NoError(t, err)
		require.Equal(t, view, got, "account %d", n)
		require.Equal(t, types.Uint64(reward), got.Reward, "account %d", n)
	}
}

// countedTxn counts how often a read asks whether its batch is committed,
// which every fold of the staged batches does once per batch.
type countedTxn struct {
	ledgerdb.Txn
	asked *atomic.Int64
}

func (c *countedTxn) IsCommitted() bool {
	c.asked.Add(1)
	return true
}

func (*countedTxn) OnFinish(func()) {}

// fakeActiveAccounts is an account reader of n active accounts.
type fakeActiveAccounts struct {
	AccountReader
	n       int
	onFirst func()
	first   sync.Once
}

func fakeActiveKey(i int) []byte {
	k := make([]byte, 28)
	binary.BigEndian.PutUint64(k[20:], uint64(i))
	return k
}

func (r *fakeActiveAccounts) ActiveAccountRefs() ([]models.StakeCredentialRef, error) {
	refs := make([]models.StakeCredentialRef, r.n)
	for i := range refs {
		refs[i] = models.NewStakeCredentialRef(0, fakeActiveKey(i))
	}
	return refs, nil
}

func (r *fakeActiveAccounts) Account(
	tag uint8, key []byte,
) (*models.Account, error) {
	if r.onFirst != nil {
		r.first.Do(r.onFirst)
	}
	return &models.Account{CredentialTag: tag, StakingKey: key, Active: true}, nil
}

// Listing the active accounts folds the staged batches once per chunk of
// accounts, not once per account.
func TestActiveRefsFoldsStagedBatchesOncePerChunk(t *testing.T) {
	t.Parallel()
	folds := func(accounts int) int64 {
		asked := new(atomic.Int64)
		ls := &LedgerState{utxoSetBatches: map[ledgerdb.Txn]*utxoSetBatch{}}
		for i := range 2 {
			txn := &countedTxn{asked: asked}
			ls.utxoSetBatches[txn] = &utxoSetBatch{
				txn: txn, seq: uint64(i + 1),
				accounts: []AccountChange{
					{Slot: uint64(10 + i), Account: delegAccount(byte(200+i), nil, 0, true)},
				},
			}
		}
		src := accountSource{
			ls: ls, ar: &fakeActiveAccounts{n: accounts},
		}
		refs, err := src.activeRefs()
		require.NoError(t, err)
		require.Len(t, refs, accounts+2)
		return asked.Load()
	}
	// The two staged accounts join the listed ones, so activeAccountChunk-2
	// listed accounts fill one chunk and one more starts a second.
	few := folds(3)
	oneChunk := folds(activeAccountChunk - 2)
	twoChunks := folds(activeAccountChunk - 1)
	require.Positive(t, few, "the fold was not observed")
	require.Equal(t, few, oneChunk,
		"the staged batches are folded once per chunk, not once per account")
	require.Greater(t, twoChunks, oneChunk,
		"a second chunk folds the staged batches again")
}

// A writer waiting for utxoSetApplyMu gets it during a long read, not after
// it: the read lets go of the lock between chunks of accounts.
func TestEachActiveAccountLetsApplierInDuringRead(t *testing.T) {
	t.Parallel()
	ls := &LedgerState{}
	acquired := make(chan struct{})
	n := 2*activeAccountChunk + 5
	r := &fakeActiveAccounts{n: n}
	r.onFirst = func() {
		go func() {
			ls.utxoSetApplyMu.Lock()
			close(acquired)
			ls.utxoSetApplyMu.Unlock()
		}()
		// A pending writer refuses new readers: wait until it is queued.
		for ls.utxoSetApplyMu.TryRLock() {
			ls.utxoSetApplyMu.RUnlock()
			runtime.Gosched()
		}
	}
	src := accountSource{ls: ls, ar: r}
	seen := 0
	err := src.eachActiveAccount(
		func(models.StakeCredentialRef, *models.Account) error {
			seen++
			if seen == n {
				select {
				case <-acquired:
				default:
					t.Error("the applier waited for the whole read")
				}
			}
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, n, seen)
	<-acquired
}
