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

package ouroboros

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/ratewindow"
	"github.com/blinklabs-io/dingo/ledger"
	dingleios "github.com/blinklabs-io/dingo/ledger/leios"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/protocol"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	oleiosnotify "github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
)

// LeiosAnnouncementLedger is the synchronous, read-only ledger boundary used
// when a LeiosNotify peer sends a dangling ranking-block announcement.
// Implementations validate all header crypto before returning only the OCIN
// freshness fact; Ouroboros retains ownership of record and relay policy.
type LeiosAnnouncementLedger interface {
	CurrentSlot() (uint64, error)
	SlotToTime(uint64) (time.Time, error)
	ValidateLeiosAnnouncementHeader(
		gledger.BlockHeader,
	) (ledger.LeiosAnnouncementOCINStaleness, error)
	ValidateLeiosEndorserBlockTransactions(
		context.Context,
		gledger.BlockHeader,
		[]byte,
		[][]byte,
	) error
}

// leiosForgedEBEntry holds an endorser-block offer ready to be announced to
// peers via LeiosNotify.
type leiosForgedEBEntry struct {
	point          *ocommon.Point
	size           uint64
	txOffer        *ocommon.Point
	vote           *lcommon.LeiosPrototypeVote
	excludeConnKey string
	// announcement is the raw Dijkstra ranking-block header sent in the
	// w31 BlockAnnouncement message.
	announcement     []byte
	dependencyHeader []byte
	dependencyPoint  *ocommon.Point
	expiresAt        time.Time
	deliveryError    error
}

func (e leiosForgedEBEntry) isEndorserBlockOffer() bool {
	return e.point != nil || e.txOffer != nil
}

// offeredEndorserBlockSlot returns the slot of the endorser block an offer
// entry names, or nil for any other kind of entry.
func (e leiosForgedEBEntry) offeredEndorserBlockSlot() *uint64 {
	switch {
	case e.txOffer != nil:
		return &e.txOffer.Slot
	case e.point != nil && e.announcement == nil && e.vote == nil:
		return &e.point.Slot
	default:
		return nil
	}
}

// prototype-2026w31 accepts announcements for up to ten minutes, and only
// relays them while they are at most five minutes old. The reference node
// measures these bounds from the announced slot's wall-clock onset. Dingo
// uses the ledger's era-aware slot-time conversion below.
const (
	leiosNotifyMaxAnnouncementAge   = 10 * time.Minute
	leiosNotifyRelayAnnouncementAge = 5 * time.Minute
	leiosAnnouncementClockSkew      = 2 * time.Second
)

type leiosAnnouncement struct {
	// raw preserves the original wire envelope for relaying.
	raw []byte
	// headerRaw is the bare Dijkstra CBOR used by internal header consumers.
	headerRaw []byte
	ebHash    lcommon.Blake2b256
	ebSize    uint64
	slot      uint64
	// electionKey lets pruning rebuild the bounded per-election index.
	electionKey string
}

// leiosAnnouncementValidation is one copy's reservation to validate a header.
// earliest is the earliest reception of any other copy of the same header
// that arrived while this one held the reservation; it is reported only if
// this copy verifies. Guarded by leiosAnnouncementsMu.
type leiosAnnouncementValidation struct {
	earliest time.Time
}

type leiosPendingRelayAnnouncement struct {
	key       string
	raw       []byte
	expiresAt time.Time
}

type leiosDeferredAnnouncement struct {
	raw    []byte
	source string
	done   <-chan any
	// receivedAt is when the header first reached this node. A retry
	// reports this time, not the retry time, once verification succeeds.
	receivedAt time.Time
}

const leiosMaxDeferredAnnouncements = 128

// leiosMaxDeferredAnnouncementsPerSource keeps one connection from holding
// every slot of the shared deferral cap, so other peers' announcements can
// still be retained while the epoch cache catches up.
const leiosMaxDeferredAnnouncementsPerSource = 16

const leiosMaxAnnouncementValidationInFlight = 64

const leiosNotifyMaxVoteVerificationsPerOffer = 64

const (
	leiosInvalidAnnouncementWindow   = time.Minute
	leiosInvalidAnnouncementLimit    = 3
	leiosInvalidAnnouncementMaxPeers = 1024
)

var errLeiosAnnouncementValidationBudget = errors.New(
	"leios announcement validation budget exhausted",
)

// errLeiosAnnouncementInFlight reports that another copy of the same header is
// still being validated or recorded. It is not a fault of the announcement.
var errLeiosAnnouncementInFlight = errors.New(
	"leios announcement is already being validated",
)

var errLeiosAnnouncementLocalState = errors.New(
	"local leios announcement state unavailable",
)

var errLeiosAnnouncementExceedsClockSkew = errors.New(
	"leios announcement exceeds permitted clock skew",
)

const (
	// leiosOfferWindow and leiosOfferMaxPerPeer bound offers per remote
	// host. An honest relay offers each endorser block twice (manifest,
	// then transactions) per slot, far below this. The budget is keyed by
	// remote host, not connection, so reconnecting does not refresh it.
	// At most leiosOfferMaxHosts hosts are tracked per window; further
	// hosts share one overflow budget, so the map stays bounded and
	// untracked hosts cannot starve the tracked ones.
	leiosOfferWindow     = time.Minute
	leiosOfferMaxPerPeer = 128
	leiosOfferMaxHosts   = 4096
	leiosOfferOverflow   = "<overflow>"
)

// leiosOfferBudgetKey returns the identity an offer budget is charged to:
// the remote host, or the full connection string when there is none.
func leiosOfferBudgetKey(connId ouroboros.ConnectionId) string {
	if connId.RemoteAddr != nil {
		if host, _, err := net.SplitHostPort(
			connId.RemoteAddr.String(),
		); err == nil && host != "" {
			return host
		}
	}
	return leiosConnectionIdString(connId)
}

// admitLeiosOffer charges one offer to the host's per-window budget.
// It takes only its own small mutex, never the cache or source locks.
func (o *Ouroboros) admitLeiosOffer(budgetKey string) bool {
	o.leiosOfferBudgetMu.Lock()
	defer o.leiosOfferBudgetMu.Unlock()
	if o.leiosOfferBudget == nil {
		o.leiosOfferBudget = ratewindow.NewFixedWindow(
			leiosOfferWindow,
			leiosOfferMaxPerPeer,
			0,
			leiosOfferMaxHosts,
		)
		// A separate one-key window, so the overflow budget can never be
		// refused by the host-tracking cap.
		o.leiosOfferOverflowBudget = ratewindow.NewFixedWindow(
			leiosOfferWindow,
			leiosOfferMaxPerPeer,
			0,
			0,
		)
	}
	now := time.Now()
	decision := o.leiosOfferBudget.Admit(budgetKey, now)
	if decision == ratewindow.PeerTrackingCapacityExceeded {
		decision = o.leiosOfferOverflowBudget.Admit(leiosOfferOverflow, now)
	}
	return decision == ratewindow.Admitted
}

func (o *Ouroboros) recordInvalidLeiosAnnouncement(
	connectionID string,
	err error,
) error {
	now := time.Now()
	o.leiosInvalidAnnouncementMu.Lock()
	defer o.leiosInvalidAnnouncementMu.Unlock()
	if o.leiosInvalidAnnouncements == nil {
		o.leiosInvalidAnnouncements = ratewindow.NewFixedWindow(
			leiosInvalidAnnouncementWindow,
			0,
			0,
			leiosInvalidAnnouncementMaxPeers,
		)
	}
	count, tracked := o.leiosInvalidAnnouncements.Record(connectionID, now)
	if !tracked {
		return err
	}
	if count >= leiosInvalidAnnouncementLimit {
		return fmt.Errorf(
			"repeated invalid announcements from connection %s: %w",
			connectionID,
			err,
		)
	}
	return nil
}

func validateLeiosNotifyVoteOffer(m *oleiosnotify.MsgVotesOffer) error {
	count := len(m.FullVotes) + len(m.PrototypeVotes)
	if count > leiosNotifyMaxVoteVerificationsPerOffer {
		return fmt.Errorf(
			"leios-notify vote offer contains %d votes, maximum is %d",
			count,
			leiosNotifyMaxVoteVerificationsPerOffer,
		)
	}
	return nil
}

// reserveLeiosAnnouncementValidation reserves the validation of the header
// key, received at receivedAt. A copy of a header that another copy is still
// validating returns errLeiosAnnouncementInFlight; its receivedAt is kept with
// that reservation, so the copy that verifies reports the earlier time. A
// copy of a header already recorded is known, even while the copy that
// recorded it has not reported yet: it verified, so this copy reports its own
// reception.
func (o *Ouroboros) reserveLeiosAnnouncementValidation(
	key string,
	ebHash lcommon.Blake2b256,
	ebSize uint64,
	headerRaw []byte,
	receivedAt time.Time,
) (bool, func(), error) {
	o.leiosAnnouncementsMu.Lock()
	validation, inFlight := o.leiosAnnouncementInFlight[key]
	if previous, exists := o.leiosAnnouncements[key]; exists {
		o.leiosAnnouncementsMu.Unlock()
		if previous.ebHash == ebHash && previous.ebSize == ebSize &&
			bytes.Equal(previous.headerRaw, headerRaw) {
			return true, nil, nil
		}
		return false, nil, errors.New(
			"announcement is inconsistent with a previously observed ranking block",
		)
	}
	if inFlight {
		// The key is the header hash, so this copy is the header being
		// validated.
		if !receivedAt.IsZero() && (validation.earliest.IsZero() ||
			receivedAt.Before(validation.earliest)) {
			validation.earliest = receivedAt
		}
		o.leiosAnnouncementsMu.Unlock()
		return true, nil, errLeiosAnnouncementInFlight
	}
	if len(
		o.leiosAnnouncementInFlight,
	) >= leiosMaxAnnouncementValidationInFlight {
		o.leiosAnnouncementsMu.Unlock()
		return false, nil, errLeiosAnnouncementValidationBudget
	}
	validation = &leiosAnnouncementValidation{}
	o.leiosAnnouncementInFlight[key] = validation
	o.leiosAnnouncementsMu.Unlock()
	return false, func() {
		o.leiosAnnouncementsMu.Lock()
		if o.leiosAnnouncementInFlight[key] == validation {
			delete(o.leiosAnnouncementInFlight, key)
		}
		o.leiosAnnouncementsMu.Unlock()
	}, nil
}

// finishLeiosAnnouncementValidation ends the caller's reservation for the
// header key and returns the earliest of receivedAt and the receptions of the
// copies that arrived while it was held. A copy that arrives after this call
// finds the header recorded and reports its own time, or takes a new
// reservation; no copy falls between the two.
func (o *Ouroboros) finishLeiosAnnouncementValidation(
	key string,
	receivedAt time.Time,
) time.Time {
	o.leiosAnnouncementsMu.Lock()
	defer o.leiosAnnouncementsMu.Unlock()
	if validation, ok := o.leiosAnnouncementInFlight[key]; ok {
		delete(o.leiosAnnouncementInFlight, key)
		if !validation.earliest.IsZero() &&
			(receivedAt.IsZero() || validation.earliest.Before(receivedAt)) {
			receivedAt = validation.earliest
		}
	}
	return receivedAt
}

func leiosAnnouncementMatches(raw []byte, point ocommon.Point) bool {
	header, err := decodeLeiosAnnouncementHeader(raw)
	if err != nil {
		return false
	}
	hash, _, ok := header.LeiosAnnouncement()
	return ok && header.SlotNumber() == point.Slot &&
		slices.Equal(hash.Bytes(), point.Hash)
}

// Wire envelopes can differ while preserving the same signed header.
func leiosAnnouncementIdentity(raw []byte) string {
	if header, err := decodeLeiosAnnouncementHeader(raw); err == nil {
		return string(header.Cbor())
	}
	return string(raw)
}

type leiosDeliveryReservation struct {
	index  int
	retry  bool
	header bool
	// votes lists the votes of a vote delivery in log order, the first at
	// index. The seats are kept here because the log can evict the entries
	// before the send is reported.
	votes []leiosReservedVote
}

// lastIndex returns the logical index of the last entry reserved.
func (r leiosDeliveryReservation) lastIndex() int {
	if len(r.votes) > 0 {
		return r.votes[len(r.votes)-1].index
	}
	return r.index
}

// leiosReservedVote is one vote of a reserved delivery: its logical index, and
// the election slot and committee seat recorded in sentVotes for it.
type leiosReservedVote struct {
	index int
	slot  uint64
	seat  uint64
}

// leiosEvictedDelivery is a reserved delivery whose log entries were evicted.
// The send can still complete, so its announcement is kept to be recorded if
// it does, and its votes to be released if it does not.
type leiosEvictedDelivery struct {
	raw       []byte
	expiresAt time.Time
	votes     []leiosReservedVote
}

type leiosForgedEBLogItem struct {
	index int
	entry leiosForgedEBEntry
}

// leiosForgedEBLog assigns monotonic logical indexes to offers and retains a
// bounded set of entries with per-connection cursors owned by the log itself.
//
// Head entries are pruned whenever every registered connection's cursor
// has advanced past them, so memory scales with the largest per-connection
// backlog rather than total uptime. When no connections are registered, the
// log holds only failed deliveries pinned for retry and announcements that
// are still relayable. A new connection normally registers at the current
// tail, or at the oldest pinned retry, but first reads those retained
// announcements, so it never receives a vote before its announcement.
// Connections are removed via removeConn, which triggers an immediate prune.
//
// The wake channel is closed and replaced on every append so all server
// goroutines waiting for new entries unblock at once.
type leiosForgedEBLog struct {
	mu                sync.Mutex
	items             []leiosForgedEBLogItem
	base              int            // oldest retained logical index
	tail              int            // logical index assigned to the next append
	announcementCount int            // retained ranking-block announcements
	voteCount         int            // retained votes
	cursors           map[string]int // connKey → next logical index to serve
	// owners distinguish connection lifetimes that reuse an address pair.
	owners map[string]*oleiosnotify.Server
	// reservations are entries returned to RequestNext but not yet confirmed
	// sent by the mini-protocol server. retries pin failed reservations until a
	// subsequently connected peer successfully receives them.
	reservations map[string]leiosDeliveryReservation
	// retries counts failed deliveries still owed for each logical entry.
	// retryCursors marks connections consuming one of those retry claims, so a
	// normal successful delivery to another peer cannot erase the failed
	// peer's reconnect retry.
	retries      map[int]int
	retryCursors map[string]int
	wakeCh       chan struct{}
	announced    map[string]map[string]time.Time
	// announcedRbs holds, per connection, the ranking-block hashes of the
	// announcements already sent on it. The reference node disconnects a
	// peer that offers a vote whose ranking block that same peer has not
	// announced to it (ExnLeiosVoteWithoutAnnouncement), so a vote is sent
	// on a connection only when its ranking block is in this set.
	announcedRbs map[string]map[lcommon.Blake2b256]leiosAnnouncedRb
	// sentVotes holds, per connection and election slot, the committee seats
	// whose vote was sent on it. The reference node disconnects a peer that
	// sends a second vote from one seat in one slot, whichever ranking block
	// either names (ExnLeiosRepeatedVote), and the vote manager accepts a
	// seat's vote again once a rollback or header invalidation dropped the
	// first. A slot is forgotten with the last of its announcedRbs, after
	// which no vote for it can be sent on the connection.
	sentVotes map[string]map[uint64]map[uint64]struct{}
	// evictedInFlight holds, per connection, the delivery whose reserved
	// entries were evicted before the send completed. complete records its
	// announcement as announced only if that send succeeds, and releases the
	// seats of its votes only if it fails.
	evictedInFlight map[string]leiosEvictedDelivery
	// backfillUntil marks, for a connection that started reading before its
	// opening position to receive still-relayable announcements, the index
	// it would otherwise have started at. Below it only announcements are
	// sent: votes and offers from before the connection opened are not
	// replayed.
	backfillUntil map[string]int
	// rbHashEncoding selects the chain's ranking-block identity, which is
	// what a vote's AnnouncingRbHash names. Nil uses the default encoding.
	rbHashEncoding func() lcommon.DijkstraHeaderHashEncoding
	// offered holds the endorser-block parts already offered on each
	// connection. A receiver ends the connection on a second offer of the
	// same body or closure, and the same part can be queued again: a peer
	// offering a forged or relayed endorser block back marks it for relay.
	offered map[string]map[leiosOfferedPart]struct{}
}

// leiosAnnouncedRb is a ranking block announced on a connection: its slot, and
// when the announcement's relay deadline passes (zero for none).
type leiosAnnouncedRb struct {
	slot   uint64
	expiry time.Time
}

// leiosOfferedPart identifies the body offer (closure false) or the closure
// offer (closure true) of one endorser block.
type leiosOfferedPart struct {
	slot    uint64
	hash    string
	closure bool
}

// offeredPart returns the part an offer entry offers, and false for any
// other kind of entry.
func (e leiosForgedEBEntry) offeredPart() (leiosOfferedPart, bool) {
	switch {
	case e.txOffer != nil:
		return leiosOfferedPart{
			slot:    e.txOffer.Slot,
			hash:    string(e.txOffer.Hash),
			closure: true,
		}, true
	case e.point != nil && e.announcement == nil && e.vote == nil:
		return leiosOfferedPart{
			slot: e.point.Slot,
			hash: string(e.point.Hash),
		}, true
	default:
		return leiosOfferedPart{}, false
	}
}

func newLeiosForgedEBLog() *leiosForgedEBLog {
	return &leiosForgedEBLog{
		cursors:      make(map[string]int),
		owners:       make(map[string]*oleiosnotify.Server),
		reservations: make(map[string]leiosDeliveryReservation),
		retries:      make(map[int]int),
		retryCursors: make(map[string]int),
		wakeCh:       make(chan struct{}),
		announced:    make(map[string]map[string]time.Time),
		announcedRbs: make(map[string]map[lcommon.Blake2b256]leiosAnnouncedRb),
		sentVotes:    make(map[string]map[uint64]map[uint64]struct{}),
		offered:      make(map[string]map[leiosOfferedPart]struct{}),

		backfillUntil:   make(map[string]int),
		evictedInFlight: make(map[string]leiosEvictedDelivery),
	}
}

// append adds entries as one unit, prunes head entries that all registered
// connections have advanced past (or all unpinned entries when none are
// registered), and signals all server goroutines waiting for new entries to
// wake and retry. Entries passed together are never split by a concurrent
// registerConn, so a connection sees all of them or none.
func (l *leiosForgedEBLog) append(entries ...leiosForgedEBEntry) {
	l.mu.Lock()
	var dependency []byte
	if len(entries) > 1 && len(entries[0].announcement) > 0 {
		dependency = entries[0].announcement
	}
	for _, entry := range entries {
		if len(entry.announcement) > 0 {
			if header, err := decodeLeiosAnnouncementHeader(entry.announcement); err == nil {
				if hash, _, ok := header.LeiosAnnouncement(); ok {
					point := ocommon.NewPoint(header.SlotNumber(), hash.Bytes())
					entry.dependencyPoint = &point
				}
			}
		}
		point := entry.point
		if point == nil {
			point = entry.txOffer
		}
		if point != nil && len(dependency) > 0 &&
			leiosAnnouncementMatches(dependency, *point) {
			entry.dependencyHeader = dependency
			entry.expiresAt = entries[0].expiresAt
		}
		l.pruneLocked()
		switch {
		case entry.isEndorserBlockOffer():
		case entry.vote != nil:
			if l.voteCount >= leiosEBLogMaxVoteEntries {
				l.evictOldestTransientLocked(true)
			}
		case l.announcementCount >= leiosEBLogMaxTransientEntries:
			l.evictOldestTransientLocked(false)
		}
		l.items = append(l.items, leiosForgedEBLogItem{
			index: l.tail,
			entry: entry,
		})
		l.countEntryLocked(entry, 1)
		l.tail++
		// A caught-up origin already has the entry, so do not retain it
		// waiting for that connection to issue another RequestNext. Origins
		// that are behind advance across the exclusion when their preceding
		// delivery is completed.
		if entry.excludeConnKey != "" {
			l.skipExcludedLocked(entry.excludeConnKey)
		}
		l.pruneLocked()
	}
	wake := l.wakeCh
	l.wakeCh = make(chan struct{})
	l.mu.Unlock()
	close(wake)
}

// countEntryLocked adds delta to the count of retained entries of entry's
// kind. Votes and announcements are bounded separately, so a committee's worth
// of votes released at once cannot displace the announcements they depend on.
// Endorser-block offers are recoverable only while their separately bounded
// cache entry remains, so neither may consume their retention budget.
func (l *leiosForgedEBLog) countEntryLocked(
	entry leiosForgedEBEntry,
	delta int,
) {
	switch {
	case entry.isEndorserBlockOffer():
	case entry.vote != nil:
		l.voteCount += delta
	default:
		l.announcementCount += delta
	}
}

// evictOldestTransientLocked removes the oldest vote, or the oldest
// ranking-block announcement, without disturbing any other kind of entry.
// Logical indexes remain stable; lagging cursors skip the resulting gap while
// caught-up cursors still observe the next append.
func (l *leiosForgedEBLog) evictOldestTransientLocked(vote bool) {
	for i, item := range l.items {
		if item.entry.isEndorserBlockOffer() ||
			(item.entry.vote != nil) != vote {
			continue
		}
		l.removeItemLocked(i, item.index)
		return
	}
}

func (l *leiosForgedEBLog) removeItemLocked(offset, index int) {
	evicted := l.items[offset].entry
	l.countEntryLocked(evicted, -1)
	clear(l.items[offset : offset+1])
	l.items = append(l.items[:offset], l.items[offset+1:]...)
	delete(l.retries, index)
	for connKey, reservation := range l.reservations {
		if index < reservation.index || index > reservation.lastIndex() {
			continue
		}
		// A vote delivery stays reserved while any of its votes is retained.
		if _, retained := l.firstRetainedLocked(reservation); retained {
			continue
		}
		delete(l.reservations, connKey)
		raw := evicted.announcement
		if reservation.header {
			raw = evicted.dependencyHeader
		}
		if len(raw) > 0 || len(reservation.votes) > 0 {
			l.evictedInFlight[connKey] = leiosEvictedDelivery{
				raw:       raw,
				expiresAt: evicted.expiresAt,
				votes:     reservation.votes,
			}
		}
	}
	for connKey, retry := range l.retryCursors {
		if retry == index {
			l.advanceRetryCursorLocked(connKey, index+1)
		}
	}
	l.updateBaseLocked()
}

func (l *leiosForgedEBLog) updateBaseLocked() {
	l.base = l.tail
	if len(l.items) > 0 {
		l.base = l.items[0].index
	}
}

func (l *leiosForgedEBLog) itemAtOrAfterLocked(
	index int,
) (leiosForgedEBLogItem, bool) {
	offset := sort.Search(len(l.items), func(i int) bool {
		return l.items[i].index >= index
	})
	if offset < len(l.items) {
		return l.items[offset], true
	}
	return leiosForgedEBLogItem{}, false
}

// retainedLocked reports whether the entry at a logical index is in the log.
func (l *leiosForgedEBLog) retainedLocked(index int) bool {
	item, found := l.itemAtOrAfterLocked(index)
	return found && item.index == index
}

// firstRetainedLocked returns the index of the first reserved entry that is
// still in the log.
func (l *leiosForgedEBLog) firstRetainedLocked(
	reserved leiosDeliveryReservation,
) (int, bool) {
	if len(reserved.votes) == 0 {
		return reserved.index, l.retainedLocked(reserved.index)
	}
	for _, vote := range reserved.votes {
		if l.retainedLocked(vote.index) {
			return vote.index, true
		}
	}
	return 0, false
}

// nextWhileConnected reserves the next unserved entry and returns the wake
// channel when none is available. Cancellation is checked under the cursor
// lock so a closed request cannot recreate a cursor removed by disconnect.
func (l *leiosForgedEBLog) nextWhileConnected(
	connKey string,
	owner *oleiosnotify.Server,
	connectionDone <-chan any,
) (*leiosForgedEBEntry, chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-connectionDone:
		return nil, l.wakeCh
	default:
	}
	if owner != nil {
		if existing := l.owners[connKey]; existing != nil && existing != owner {
			return nil, l.wakeCh
		}
		l.owners[connKey] = owner
	}
	if reserved, ok := l.reservations[connKey]; ok {
		if _, retained := l.firstRetainedLocked(reserved); retained {
			// The peer sends its next RequestNext as soon as it has read a
			// response, which can be before the server reports that send.
			// Wait for complete to commit or release the reservation, or
			// this request would offer the same entry again.
			return nil, l.wakeCh
		}
		delete(l.reservations, connKey)
	}
	if _, exists := l.cursors[connKey]; !exists {
		// New connection: start at the current tail, behind any
		// announcements that are still relayable.
		l.startCursorLocked(connKey, l.tail)
	}
	if l.skipExcludedLocked(connKey) {
		l.pruneLocked()
	}
	now := time.Now()
	for identity, expiry := range l.announced[connKey] {
		if !expiry.IsZero() && !now.Before(expiry) {
			delete(l.announced[connKey], identity)
		}
	}
	l.pruneAnnouncedRbsLocked(connKey, now)
	cursor := l.cursors[connKey]
	for {
		item, found := l.itemAtOrAfterLocked(cursor)
		if !found {
			break
		}
		if !item.entry.expiresAt.IsZero() &&
			!time.Now().Before(item.entry.expiresAt) {
			for i := range l.items {
				if l.items[i].index == item.index {
					l.removeItemLocked(i, item.index)
					break
				}
			}
			continue
		}
		cursor = item.index
		l.cursors[connKey] = cursor
		retryIndex, retry := l.retryCursors[connKey]
		retry = retry && retryIndex == cursor
		header := len(item.entry.dependencyHeader) > 0 &&
			!l.announcedToLocked(connKey, item.entry.dependencyHeader)
		if (len(item.entry.announcement) > 0 &&
			l.announcedToLocked(connKey, item.entry.announcement)) ||
			l.offeredToLocked(connKey, item.entry) ||
			l.voteUnannouncedToLocked(connKey, item.entry) ||
			l.voteSentToLocked(connKey, item.entry) ||
			l.beforeConnectionOpenedLocked(connKey, item) {
			cursor = item.index + 1
			l.cursors[connKey] = cursor
			if retry {
				l.retries[item.index]--
				if l.retries[item.index] <= 0 {
					delete(l.retries, item.index)
				}
				l.advanceRetryCursorLocked(connKey, cursor)
			}
			// An entry this connection originated must not be sent back to
			// it, including one queued behind the entry just skipped.
			l.skipExcludedLocked(connKey)
			cursor = l.cursors[connKey]
			continue
		}
		delete(l.evictedInFlight, connKey)
		reservation := leiosDeliveryReservation{
			index:  cursor,
			retry:  retry,
			header: header,
		}
		if vote, ok := l.reserveVoteLocked(connKey, item); ok {
			reservation.votes = []leiosReservedVote{vote}
		}
		l.reservations[connKey] = reservation
		if (header || len(item.entry.announcement) > 0) &&
			len(l.announced[connKey]) >= leiosEBLogMaxEntries {
			return &leiosForgedEBEntry{
				deliveryError: errors.New(
					"leios notification announcement history limit reached",
				),
			}, l.wakeCh
		}
		if header {
			point := item.entry.point
			if point == nil {
				point = item.entry.txOffer
			}
			return &leiosForgedEBEntry{
				announcement:    item.entry.dependencyHeader,
				dependencyPoint: point,
			}, l.wakeCh
		}
		return &item.entry, l.wakeCh
	}
	l.cursors[connKey] = l.tail
	delete(l.backfillUntil, connKey)
	return nil, l.wakeCh
}

// reserveFollowingVotes adds to connKey's reserved vote the votes that follow
// it in the log and returns them, so a committee's votes do not each cost a
// round trip: a peer disconnects on votes that arrive too long after their
// deadline (ExnLeiosVoteTooLate). Like the reference server
// (NotifyLog.flushVotesNotifyLog), it takes only votes already queued, up to
// the first notification that is not a vote. Votes this connection must not be
// sent are passed over. It also stops at a vote owed to a failed delivery, so
// a retry claim always belongs to the first vote of a delivery.
func (l *leiosForgedEBLog) reserveFollowingVotes(
	connKey string,
	owner *oleiosnotify.Server,
) []lcommon.LeiosPrototypeVote {
	l.mu.Lock()
	defer l.mu.Unlock()
	if owner != nil && l.owners[connKey] != owner {
		return nil
	}
	reserved, ok := l.reservations[connKey]
	if !ok || len(reserved.votes) == 0 {
		return nil
	}
	var votes []lcommon.LeiosPrototypeVote
	now := time.Now()
	next := reserved.lastIndex() + 1
	for len(reserved.votes) < leiosNotifyMaxVotesPerMessage {
		item, found := l.itemAtOrAfterLocked(next)
		if !found || item.entry.vote == nil || l.retries[item.index] > 0 {
			break
		}
		next = item.index + 1
		expired := !item.entry.expiresAt.IsZero() &&
			!now.Before(item.entry.expiresAt)
		if expired || item.entry.excludeConnKey == connKey ||
			l.voteUnannouncedToLocked(connKey, item.entry) ||
			l.voteSentToLocked(connKey, item.entry) {
			continue
		}
		vote, ok := l.reserveVoteLocked(connKey, item)
		if !ok {
			break
		}
		reserved.votes = append(reserved.votes, vote)
		votes = append(votes, *item.entry.vote)
	}
	l.reservations[connKey] = reserved
	return votes
}

// voteUnannouncedToLocked reports whether entry is a vote for a ranking block
// whose announcement has not been sent on connKey. Such a vote is dropped for
// that connection rather than held: the reference node likewise relays only
// votes for announcements it has relayed (NotAnnounced in VoteState.addVote),
// and a held vote could reach the peer past its deadline, which the peer also
// answers with a disconnect (ExnLeiosVoteTooLate).
func (l *leiosForgedEBLog) voteUnannouncedToLocked(
	connKey string,
	entry leiosForgedEBEntry,
) bool {
	if entry.vote == nil {
		return false
	}
	_, announced := l.announcedRbs[connKey][entry.vote.AnnouncingRbHash]
	return !announced
}

// voteSeatLocked returns the election slot and committee seat of a vote entry.
// The vote itself names only its ranking block, so the slot is the one that
// block was announced with on connKey; ok is false for any other entry and for
// a vote whose ranking block was not announced there. Callers must hold l.mu.
func (l *leiosForgedEBLog) voteSeatLocked(
	connKey string,
	entry leiosForgedEBEntry,
) (slot, seat uint64, ok bool) {
	if entry.vote == nil {
		return 0, 0, false
	}
	rb, ok := l.announcedRbs[connKey][entry.vote.AnnouncingRbHash]
	return rb.slot, entry.vote.VoterId, ok
}

// voteSentToLocked reports whether entry is a vote from a seat whose vote in
// the same slot was already sent on connKey.
func (l *leiosForgedEBLog) voteSentToLocked(
	connKey string,
	entry leiosForgedEBEntry,
) bool {
	slot, seat, ok := l.voteSeatLocked(connKey, entry)
	if !ok {
		return false
	}
	_, sent := l.sentVotes[connKey][slot][seat]
	return sent
}

// reserveVoteLocked records the vote of item as sent on connKey and returns its
// reservation; ok is false for any other entry. It is recorded when the vote is
// reserved for sending rather than when the send is confirmed: the log can
// evict the entry in between, and the peer must not be sent the seat's vote
// again if the send then succeeds. forgetVotesLocked undoes it for a send that
// is known not to have happened.
func (l *leiosForgedEBLog) reserveVoteLocked(
	connKey string,
	item leiosForgedEBLogItem,
) (reserved leiosReservedVote, ok bool) {
	slot, seat, ok := l.voteSeatLocked(connKey, item.entry)
	if !ok {
		return leiosReservedVote{}, false
	}
	slots := l.sentVotes[connKey]
	if slots == nil {
		slots = make(map[uint64]map[uint64]struct{})
		l.sentVotes[connKey] = slots
	}
	if slots[slot] == nil {
		slots[slot] = make(map[uint64]struct{})
	}
	slots[slot][seat] = struct{}{}
	return leiosReservedVote{index: item.index, slot: slot, seat: seat}, true
}

// forgetVotesLocked releases the seats of reserved votes that were not sent, so
// a later delivery of the same votes is not taken for a repeat.
func (l *leiosForgedEBLog) forgetVotesLocked(
	connKey string,
	votes []leiosReservedVote,
) {
	for _, vote := range votes {
		delete(l.sentVotes[connKey][vote.slot], vote.seat)
	}
}

// pruneAnnouncedRbsLocked forgets the ranking blocks whose announcement on
// connKey expired, and the seats sent for a slot no announced ranking block is
// left in: a vote for such a slot is no longer sent there.
func (l *leiosForgedEBLog) pruneAnnouncedRbsLocked(
	connKey string,
	now time.Time,
) {
	expired := false
	live := make(map[uint64]struct{}, len(l.sentVotes[connKey]))
	for rbHash, rb := range l.announcedRbs[connKey] {
		if !rb.expiry.IsZero() && !now.Before(rb.expiry) {
			delete(l.announcedRbs[connKey], rbHash)
			expired = true
			continue
		}
		live[rb.slot] = struct{}{}
	}
	if !expired {
		return
	}
	for slot := range l.sentVotes[connKey] {
		if _, ok := live[slot]; !ok {
			delete(l.sentVotes[connKey], slot)
		}
	}
}

// beforeConnectionOpenedLocked reports whether item precedes the position
// connKey opened at and is not an announcement. Only announcements are
// backfilled to a new connection.
func (l *leiosForgedEBLog) beforeConnectionOpenedLocked(
	connKey string,
	item leiosForgedEBLogItem,
) bool {
	until, backfilling := l.backfillUntil[connKey]
	if !backfilling {
		return false
	}
	if item.index >= until {
		delete(l.backfillUntil, connKey)
		return false
	}
	return len(item.entry.announcement) == 0
}

// startCursorLocked places a new connection's cursor at opening, or at the
// oldest retained announcement that is still relayable if that comes first,
// so the connection is sent those announcements before any later vote for
// their ranking blocks. The reference node starts every peer at the head of
// its notification log for the same reason (NotifyLog.notifyLogStart).
// Callers must hold l.mu.
func (l *leiosForgedEBLog) startCursorLocked(connKey string, opening int) {
	cursor := opening
	now := time.Now()
	for _, item := range l.items {
		if item.index >= opening {
			break
		}
		if l.retainedAnnouncementLocked(item, now) {
			cursor = item.index
			break
		}
	}
	l.cursors[connKey] = cursor
	if cursor < opening {
		l.backfillUntil[connKey] = opening
	}
}

// retainedAnnouncementLocked reports whether item is an announcement kept for
// connections that open later: one with a relay deadline that has not passed.
// An announcement without a deadline is not kept past the cursors reading it.
func (l *leiosForgedEBLog) retainedAnnouncementLocked(
	item leiosForgedEBLogItem,
	now time.Time,
) bool {
	return len(item.entry.announcement) > 0 &&
		!item.entry.expiresAt.IsZero() &&
		now.Before(item.entry.expiresAt)
}

// complete commits a reserved cursor only after the LeiosNotify server has
// successfully sent its response. A failed send leaves the cursor in place
// and pins the entry for a reconnect to retry.
func (l *leiosForgedEBLog) complete(
	connKey string,
	owner *oleiosnotify.Server,
	delivered bool,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if owner != nil && l.owners[connKey] != owner {
		return
	}
	reserved, ok := l.reservations[connKey]
	if !ok {
		if evicted, found := l.evictedInFlight[connKey]; found {
			delete(l.evictedInFlight, connKey)
			switch {
			case !delivered:
				l.forgetVotesLocked(connKey, evicted.votes)
			case len(evicted.raw) > 0:
				l.rememberAnnouncementLocked(
					connKey,
					evicted.raw,
					evicted.expiresAt,
				)
			}
		}
		return
	}
	delete(l.reservations, connKey)
	defer l.wakeLocked()
	if delivered {
		if item, found := l.itemAtOrAfterLocked(reserved.index); found &&
			item.index == reserved.index {
			if reserved.header {
				l.rememberAnnouncementLocked(
					connKey,
					item.entry.dependencyHeader,
					item.entry.expiresAt,
				)
				return
			}
			if len(item.entry.announcement) > 0 {
				l.rememberAnnouncementLocked(
					connKey,
					item.entry.announcement,
					item.entry.expiresAt,
				)
			}
			l.rememberOfferLocked(connKey, item.entry)
		}
		if last := reserved.lastIndex(); l.cursors[connKey] <= last {
			l.cursors[connKey] = last + 1
		}
		if reserved.retry {
			l.retries[reserved.index]--
			if l.retries[reserved.index] <= 0 {
				delete(l.retries, reserved.index)
			}
			l.advanceRetryCursorLocked(
				connKey,
				l.cursors[connKey],
			)
		}
		l.skipExcludedLocked(connKey)
	} else {
		l.forgetVotesLocked(connKey, reserved.votes)
		if index, owed := l.oweRetryLocked(reserved); owed {
			l.retryCursors[connKey] = index
		}
	}
	l.pruneLocked()
}

// oweRetryLocked pins the first retained entry of a delivery that was not sent
// and returns its index. The pin also retains the votes after it, so a peer
// that connects at the retry is sent the whole delivery. An entry the log
// already evicted is not pinned: it cannot be sent, and its index would hold
// back pruning for good.
func (l *leiosForgedEBLog) oweRetryLocked(
	reserved leiosDeliveryReservation,
) (int, bool) {
	index, retained := l.firstRetainedLocked(reserved)
	if !retained {
		return 0, false
	}
	if !reserved.retry || index != reserved.index {
		l.retries[index]++
	}
	return index, true
}

func (l *leiosForgedEBLog) announcedToLocked(connKey string, raw []byte) bool {
	_, present := l.announced[connKey][leiosAnnouncementIdentity(raw)]
	return present
}

func (l *leiosForgedEBLog) offeredToLocked(
	connKey string,
	entry leiosForgedEBEntry,
) bool {
	part, ok := entry.offeredPart()
	if !ok {
		return false
	}
	_, present := l.offered[connKey][part]
	return present
}

// rememberOfferLocked records a delivered offer for connKey. Past
// leiosEBLogMaxEntries the lowest slots are forgotten first: an offer expires
// with its announcement long before its record is forgotten.
func (l *leiosForgedEBLog) rememberOfferLocked(
	connKey string,
	entry leiosForgedEBEntry,
) {
	part, ok := entry.offeredPart()
	if !ok {
		return
	}
	parts := l.offered[connKey]
	if parts == nil {
		parts = make(map[leiosOfferedPart]struct{})
		l.offered[connKey] = parts
	}
	parts[part] = struct{}{}
	for len(parts) > leiosEBLogMaxEntries {
		var oldest leiosOfferedPart
		first := true
		for candidate := range parts {
			if first || candidate.slot < oldest.slot {
				oldest, first = candidate, false
			}
		}
		delete(parts, oldest)
	}
}

func (l *leiosForgedEBLog) rememberAnnouncementLocked(
	connKey string,
	raw []byte,
	expiry time.Time,
) {
	if l.announced[connKey] == nil {
		l.announced[connKey] = make(map[string]time.Time)
	}
	l.announced[connKey][leiosAnnouncementIdentity(raw)] = expiry
	header, err := decodeLeiosAnnouncementHeader(raw)
	if err != nil {
		return
	}
	encoding := lcommon.DijkstraHeaderHashBodyAndSignature
	if l.rbHashEncoding != nil {
		encoding = l.rbHashEncoding()
	}
	if l.announcedRbs[connKey] == nil {
		l.announcedRbs[connKey] = make(map[lcommon.Blake2b256]leiosAnnouncedRb)
	}
	rbHash := dijkstraHeaderWithHashEncoding(header, encoding).Hash()
	l.announcedRbs[connKey][rbHash] = leiosAnnouncedRb{
		slot:   header.SlotNumber(),
		expiry: expiry,
	}
}

// ownsReservation reports whether connKey's reserved entry may still be sent:
// it was not evicted, and is not a vote that expired since it was reserved.
func (l *leiosForgedEBLog) ownsReservation(
	connKey string,
	owner *oleiosnotify.Server,
) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	reserved, ok := l.reservations[connKey]
	if !ok || (owner != nil && l.owners[connKey] != owner) {
		return false
	}
	if len(reserved.votes) == 0 {
		return true
	}
	item, found := l.itemAtOrAfterLocked(reserved.index)
	return found && item.index == reserved.index &&
		(item.entry.expiresAt.IsZero() ||
			time.Now().Before(item.entry.expiresAt))
}

// discardReservation gives up a delivery that was not sent and will not be. A
// queued offer must not announce data that has since left the cache and blob
// store. A delivery whose entries were evicted before the send releases the
// seats of its votes.
func (l *leiosForgedEBLog) discardReservation(
	connKey string,
	owner *oleiosnotify.Server,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if owner != nil && l.owners[connKey] != owner {
		return
	}
	if reserved, ok := l.reservations[connKey]; ok {
		delete(l.reservations, connKey)
		l.forgetVotesLocked(connKey, reserved.votes)
		l.cursors[connKey] = reserved.index + 1
		delete(l.retries, reserved.index)
		l.advanceRetryCursorLocked(connKey, reserved.index+1)
		l.pruneLocked()
		l.wakeLocked()
	} else if evicted, ok := l.evictedInFlight[connKey]; ok {
		delete(l.evictedInFlight, connKey)
		l.forgetVotesLocked(connKey, evicted.votes)
	}
}

// wakeLocked releases every request parked on the current wake channel so it
// re-checks the log. Callers must hold l.mu.
func (l *leiosForgedEBLog) wakeLocked() {
	wake := l.wakeCh
	l.wakeCh = make(chan struct{})
	close(wake)
}

// skipExcludedLocked advances connKey across consecutive entries that it
// originated. It never creates a delivery reservation or retry claim: these
// entries have already crossed this connection in the opposite direction.
// Callers must hold l.mu. When a reservation exists, its entry precedes the
// excluded cursor position and remains untouched.
func (l *leiosForgedEBLog) skipExcludedLocked(connKey string) bool {
	cursor, exists := l.cursors[connKey]
	if !exists {
		return false
	}
	advanced := false
	for {
		item, found := l.itemAtOrAfterLocked(cursor)
		if !found {
			cursor = l.tail
			break
		}
		cursor = item.index
		if item.entry.excludeConnKey != connKey {
			break
		}
		cursor = item.index + 1
		advanced = true
	}
	if advanced {
		l.cursors[connKey] = cursor
		if retry, ok := l.retryCursors[connKey]; ok && retry < cursor {
			// The skipped retry is still owed globally, but this connection
			// cannot satisfy it because it originated the entry. Move only
			// this connection's claim to its next eligible retry.
			l.advanceRetryCursorLocked(connKey, cursor)
		}
	}
	return advanced
}

// advanceRetryCursorLocked moves connKey's retry claim to the oldest pending
// retry at or after cursor. A reconnect may need to discharge several failed
// entries from the same stream; retaining the claim makes each such delivery
// decrement its corresponding retry count.
// Callers must hold l.mu.
func (l *leiosForgedEBLog) advanceRetryCursorLocked(
	connKey string,
	cursor int,
) {
	delete(l.retryCursors, connKey)
	if nextRetry, found := l.nextRetryLocked(connKey, cursor); found {
		l.retryCursors[connKey] = nextRetry
	}
}

// nextRetryLocked returns the oldest failed delivery at or after cursor that
// connKey is eligible to receive. A connection cannot discharge a retry for
// an entry it originally supplied.
// Callers must hold l.mu.
func (l *leiosForgedEBLog) nextRetryLocked(
	connKey string,
	cursor int,
) (int, bool) {
	nextRetry := l.tail
	found := false
	for retry := range l.retries {
		item, retained := l.itemAtOrAfterLocked(retry)
		if retry >= cursor && retry < nextRetry && retained &&
			item.index == retry && item.entry.excludeConnKey != connKey {
			nextRetry = retry
			found = true
		}
	}
	return nextRetry, found
}

func (l *leiosForgedEBLog) removeConnOwned(
	connKey string,
	owner *oleiosnotify.Server,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if owner != nil && l.owners[connKey] == owner {
		l.removeConnLocked(connKey)
	}
}

func (l *leiosForgedEBLog) removeConnLocked(connKey string) {
	if reserved, ok := l.reservations[connKey]; ok {
		l.oweRetryLocked(reserved)
		delete(l.reservations, connKey)
	}
	delete(l.cursors, connKey)
	delete(l.announced, connKey)
	delete(l.announcedRbs, connKey)
	delete(l.sentVotes, connKey)
	delete(l.evictedInFlight, connKey)
	delete(l.backfillUntil, connKey)
	delete(l.offered, connKey)
	delete(l.owners, connKey)
	delete(l.retryCursors, connKey)
	l.pruneLocked()
}

// registerConn pre-registers connKey at the current tail, or at the oldest
// failed delivery, so entries appended between connection open and the peer's
// first RequestNext are not pruned before the cursor is established. It is a
// preserves the cursor for the same owner. It also wakes parked requests so a
// replacement can observe the ownership change. A replacement releases the
// old owner's reservation into the retry queue before registering its cursor.
func (l *leiosForgedEBLog) registerConn(
	connKey string,
	owner *oleiosnotify.Server,
	isCurrent func() bool,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// Validate manager ownership under the cursor lock. This is the only path
	// that takes the connection-manager lock while holding l.mu; close callbacks
	// invoke this code after releasing the manager lock, preserving the order.
	if isCurrent != nil && !isCurrent() {
		return
	}
	if existing := l.owners[connKey]; existing != nil && existing != owner {
		l.removeConnLocked(connKey)
	}
	if _, exists := l.cursors[connKey]; !exists {
		opening := l.tail
		if retry, found := l.nextRetryLocked(connKey, l.base); found {
			opening = retry
		}
		l.startCursorLocked(connKey, opening)
		if l.retries[opening] > 0 {
			l.retryCursors[connKey] = opening
		}
	}
	if owner != nil {
		// Registration identifies the current connection lifetime. A delayed
		// close callback for an older lifetime is owner-guarded below.
		l.owners[connKey] = owner
	}
	wake := l.wakeCh
	l.wakeCh = make(chan struct{})
	close(wake)
}

const (
	// leiosEBLogMaxTransientEntries bounds ranking-block announcements
	// retained for a slow peer.
	leiosEBLogMaxTransientEntries = 64
	// leiosEBLogMaxVoteEntries bounds votes retained for a slow peer. The
	// votes held for a window are released together when it opens (see
	// ledger/leios), so the bound has to fit whole committees: it is three
	// rounds of 600 seats, and under 1 MiB, as the entries are shared by all
	// peers.
	leiosEBLogMaxVoteEntries = 2048
	// Each cached endorser block can produce a manifest and transaction offer.
	// Keeping that complete bounded horizon prevents transient traffic from
	// displacing a historical offer while its bodies remain serveable.
	leiosEBLogMaxEntries = 2*leiosEndorserBlockCacheMaxEntries +
		leiosEBLogMaxTransientEntries

	// leiosNotifyMaxVotesPerMessage is the most votes sent in one message. The
	// reference codec rejects more (maxLeiosVotesPerMessage).
	leiosNotifyMaxVotesPerMessage = 16

	// leiosNotifyRelayVoteAge is how long after it was queued a vote is still
	// sent. A peer that starts reading late, or takes over a failed delivery,
	// would otherwise be sent votes so old that it disconnects: the reference
	// node does so for a vote more than a minute past its deadline
	// (voteLateGrace, ExnLeiosVoteTooLate). Half of that leaves room for
	// transmission. A vote queued late in its window is sent for less long:
	// see enqueueLeiosPrototypeVote.
	leiosNotifyRelayVoteAge = 30 * time.Second
)

// pruneLocked drops head entries whose logical index falls below every
// registered connection's cursor and every failed-delivery retry. When no
// connections or retries remain, the entire log is pruned. If the log still
// holds more than leiosEBLogMaxEntries offers and announcements after
// cursor-based pruning, entries older than the endorser-block cache's complete
// offer horizon are evicted and lagging cursors are advanced to the new base.
// Votes do not count toward that size; append bounds them.
// Callers must hold l.mu.
func (l *leiosForgedEBLog) pruneLocked() {
	if len(l.items) == 0 {
		l.base = l.tail
		l.announcementCount = 0
		l.voteCount = 0
		return
	}
	// Start at the tail: if no cursors constrain it, prune the full log.
	minCursor := l.tail
	for _, c := range l.cursors {
		if c < minCursor {
			minCursor = c
		}
	}
	for retry := range l.retries {
		if retry < minCursor {
			minCursor = retry
		}
	}
	prunable := 0
	for prunable < len(l.items) && l.items[prunable].index < minCursor {
		prunable++
	}
	// Size cap: if the log still holds more than leiosEBLogMaxEntries offers
	// and announcements after cursor-based pruning, evict the excess, and the
	// votes among it, from the head. Any cursor that falls behind the new base
	// (e.g. a pre-registered idle peer) is advanced to the new base so it does
	// not pin future entries.
	capped := false
	excess := 0
	if len(l.items)-prunable > leiosEBLogMaxEntries {
		excess = -leiosEBLogMaxEntries
		for _, item := range l.items[prunable:] {
			if item.entry.vote == nil {
				excess++
			}
		}
	}
	if excess > 0 {
		capped = true
		for ; excess > 0; prunable++ {
			if l.items[prunable].entry.vote == nil {
				excess--
			}
		}
		newBase := l.tail
		if prunable < len(l.items) {
			newBase = l.items[prunable].index
		}
		for k, c := range l.cursors {
			if c < newBase {
				l.cursors[k] = newBase
			}
		}
	}
	if prunable <= 0 {
		return
	}
	// Announcements that are still relayable stay for connections that open
	// later (see startCursorLocked), unless the size cap is evicting. They
	// count against the transient cap, so they stay bounded.
	var kept []leiosForgedEBLogItem
	if !capped {
		now := time.Now()
		for _, item := range l.items[:prunable] {
			if l.retainedAnnouncementLocked(item, now) {
				kept = append(kept, item)
			}
		}
	}
	if len(kept) == prunable {
		return
	}
	for _, item := range l.items[:prunable] {
		l.countEntryLocked(item.entry, -1)
	}
	l.announcementCount += len(kept)
	// Zero pruned slots so the GC can reclaim the point.Hash []byte
	// backing arrays before the backing slice is eventually reallocated.
	remaining := l.items[prunable:]
	clear(l.items[:prunable])
	if len(kept) > 0 {
		l.items = append(kept, remaining...)
	} else {
		l.items = remaining
	}
	l.updateBaseLocked()
	for retry := range l.retries {
		if retry < l.base {
			delete(l.retries, retry)
		}
	}
	for connKey, retry := range l.retryCursors {
		if retry < l.base {
			delete(l.retryCursors, connKey)
		}
	}
}

// BroadcastEndorserBlock stores a locally-forged EB and notifies waiting
// LeiosNotify server goroutines so they can announce its manifest and
// transactions to peers. txBodies are the referenced transactions' raw CBOR
// in manifest order; they are stored in the endorser block's tx cache so the EB
// can be served over leios-fetch. It satisfies forging.EndorserBlockBroadcaster.
func (o *Ouroboros) BroadcastEndorserBlock(
	slot uint64,
	hash []byte,
	data []byte,
	txBodies [][]byte,
) error {
	point := ocommon.Point{Slot: slot, Hash: hash}
	// Forged bodies are already block_transactions, the form fetched EB
	// transactions are cached in once leios-fetch has removed its tag-24
	// wrapper.
	var txsRaw []cbor.RawMessage
	if len(txBodies) > 0 {
		txsRaw = make([]cbor.RawMessage, 0, len(txBodies))
		for _, body := range txBodies {
			txsRaw = append(txsRaw, cbor.RawMessage(slices.Clone(body)))
		}
	}
	// Locally forged: dingo chose this slot itself, so the binding is
	// authoritative without waiting for the announcement it queues next.
	if err := o.storeLeiosEndorserBlock(
		point,
		data,
		txsRaw,
		leiosStoreAuthoritative,
	); err != nil {
		return fmt.Errorf("store forged endorser block: %w", err)
	}
	o.queueForgedEndorserBlockOffers(point, uint64(len(data)))
	return nil
}

// leiosMaxPendingForgedOffers bounds the forged endorser blocks held for
// their announcement. A forger has at most one per slot, and one whose ranking
// block is never announced (self-validation or adoption failed) is never
// offered, so only a few recent ones are worth keeping.
const leiosMaxPendingForgedOffers = 8

// leiosPendingForgedOffer is a forged endorser block awaiting its announcing
// header.
type leiosPendingForgedOffer struct {
	point ocommon.Point
	size  uint64
}

// queueForgedEndorserBlockOffers offers a locally forged endorser block over
// LeiosNotify once the header announcing it has been queued.
//
// A peer may offer only an endorser block it has itself announced: the
// reference node disconnects a peer whose block or closure offer names an
// endorser block that peer never announced to it
// (ExnLeiosBlockOfferWithoutAnnouncement and
// ExnLeiosClosureOfferWithoutAnnouncement in ouroboros-consensus
// LeiosDemoLogic). The forger stores the endorser block before the ranking
// block announcing it is built, self-validated and adopted, and the
// announcement is queued only after adoption, so offering at store time put
// both offers ahead of the announcement on every connection.
func (o *Ouroboros) queueForgedEndorserBlockOffers(
	point ocommon.Point,
	size uint64,
) {
	var expiry time.Time
	if !isNilInterface(o.leiosAnnouncementLedger) {
		start, err := o.leiosAnnouncementLedger.SlotToTime(point.Slot)
		if err != nil {
			return
		}
		expiry = start.Add(leiosNotifyRelayAnnouncementAge)
	}
	o.leiosAnnouncementsMu.Lock()
	defer o.leiosAnnouncementsMu.Unlock()
	if o.leiosAnnouncementBindsSlotLocked(point.Hash, point.Slot) {
		entries := endorserBlockOfferEntries(point, size)
		raw := o.leiosAnnouncementWireLocked(point.Hash, point.Slot)
		for i := range entries {
			entries[i].dependencyHeader = raw
			entries[i].expiresAt = expiry
		}
		o.leiosEBLog.append(entries...)
		return
	}
	if o.leiosPendingForgedOffers == nil {
		o.leiosPendingForgedOffers = make(map[string]leiosPendingForgedOffer)
	}
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosPendingForgedOffers[key] = leiosPendingForgedOffer{
		point: ocommon.Point{
			Slot: point.Slot,
			Hash: slices.Clone(point.Hash),
		},
		size: size,
	}
	for len(o.leiosPendingForgedOffers) > leiosMaxPendingForgedOffers {
		oldestKey := ""
		var oldestSlot uint64
		for key, pending := range o.leiosPendingForgedOffers {
			if oldestKey == "" || pending.point.Slot < oldestSlot {
				oldestKey, oldestSlot = key, pending.point.Slot
			}
		}
		delete(o.leiosPendingForgedOffers, oldestKey)
	}
}

// takeForgedEndorserBlockOffersLocked removes and returns the offers of a
// forged endorser block whose announcement is about to be queued. The caller
// must hold leiosAnnouncementsMu.
func (o *Ouroboros) takeForgedEndorserBlockOffersLocked(
	slot uint64,
	ebHash []byte,
) []leiosForgedEBEntry {
	key := leiosBlockKey(slot, ebHash)
	pending, ok := o.leiosPendingForgedOffers[key]
	if !ok {
		return nil
	}
	delete(o.leiosPendingForgedOffers, key)
	return endorserBlockOfferEntries(pending.point, pending.size)
}

// endorserBlockOfferEntries returns the block offer and the closure offer for
// an announced endorser block.
func endorserBlockOfferEntries(
	point ocommon.Point,
	size uint64,
) []leiosForgedEBEntry {
	blockPoint := ocommon.Point{
		Slot: point.Slot,
		Hash: slices.Clone(point.Hash),
	}
	txPoint := ocommon.Point{Slot: point.Slot, Hash: slices.Clone(point.Hash)}
	return []leiosForgedEBEntry{
		{point: &blockPoint, size: size},
		{txOffer: &txPoint},
	}
}

func (o *Ouroboros) leiosnotifyServerConnOpts() []oleiosnotify.LeiosNotifyOptionFunc {
	return []oleiosnotify.LeiosNotifyOptionFunc{
		oleiosnotify.WithRequestNextFunc(
			o.instrumentLeiosnotifyRequestNext(o.leiosnotifyServerRequestNext),
		),
		oleiosnotify.WithResponseSentFunc(o.leiosnotifyServerResponseSent),
	}
}

func (o *Ouroboros) leiosnotifyServerResponseSent(
	ctx oleiosnotify.CallbackContext,
	_ protocol.Message,
	err error,
) {
	o.leiosEBLog.complete(
		leiosConnectionIdString(ctx.ConnectionId),
		ctx.Server,
		err == nil,
	)
}

func (o *Ouroboros) leiosnotifyClientConnOpts() []oleiosnotify.LeiosNotifyOptionFunc {
	return []oleiosnotify.LeiosNotifyOptionFunc{
		oleiosnotify.WithNotificationFunc(
			o.instrumentLeiosnotifyNotification(
				o.leiosnotifyClientNotification,
			),
		),
		// LeiosNotify's state machine permits one RequestNext while the server
		// has agency. Sending another before its response stops the notification
		// loop, so keep exactly one idle request outstanding.
		oleiosnotify.WithPipelineLimit(1),
		// Disable the Busy-state timeout. LeiosNotify is a push-based
		// notification protocol where the server only sends when it has
		// something to announce. Idle waits of arbitrary length are
		// normal and should not kill the connection.
		oleiosnotify.WithTimeout(time.Duration(0)),
	}
}

func (o *Ouroboros) fetchLeiosTxOffer(
	ctx context.Context,
	client leiosTxOfferRequester,
	connKey string,
	point ocommon.Point,
) bool {
	deadline, _ := ctx.Deadline()
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	if (!ok || !data.slotVerified) && !o.leiosElectionObserved(point) {
		o.logLeiosOfferWithoutElection(connKey, point)
		return false
	}
	if !ok {
		// Manifest not cached yet (txs offered before/without a block
		// offer): fetch the manifest first to learn the tx count.
		reqCtx, cancel := leiosFetchRequestContext(
			ctx,
			time.Time{},
		)
		resp, err := client.BlockRequest(reqCtx, point)
		cancel()
		if err != nil {
			o.config.Logger.Debug(
				"leios EB manifest fetch failed on txs offer",
				"error", err,
				"connection_id", connKey,
				"slot", point.Slot,
			)
			return false
		}
		respBlock, ok := resp.(*leiosfetch.MsgBlock)
		if !ok {
			return false
		}
		//nolint:contextcheck // Validation and persistence GC are node-owned and must outlive this peer request.
		if err := o.storeLeiosEndorserBlock(
			point,
			respBlock.BlockRaw,
			nil,
			leiosStorePeerOffered,
		); err != nil {
			o.config.Logger.Debug(
				"failed to store leios EB manifest on txs offer",
				"error", err,
				"connection_id", connKey,
				"slot", point.Slot,
			)
			return false
		}
		if data, ok = o.lookupLeiosEndorserBlock(point.Slot, point.Hash); !ok {
			return false
		}
	}
	if data.txCount == 0 || data.completeTxCache() {
		//nolint:contextcheck // Persistence GC is node-owned and must outlive this peer request.
		if err := o.ensureLeiosEndorserBlockDurable(data); err != nil {
			o.config.Logger.Debug(
				"failed to persist cached leios EB on txs offer",
				"error", err,
				"connection_id", connKey,
				"slot", point.Slot,
			)
			return false
		}
		return true
	}
	txs, err := o.fetchLeiosEbTxsBatchedUntil(
		ctx, client, point, data.txCount, data.blockRaw, deadline,
	)
	if err != nil {
		// The transactions gathered by this attempt are retained
		// against the cached endorser block, so a later offer of the
		// same block completes it instead of starting over. Log what
		// survived to make that progress visible across attempts.
		retained := 0
		if cached, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash); ok {
			retained = cached.partialTxCount()
		}
		o.config.Logger.Debug(
			"leios EB transaction fetch failed",
			"error", err,
			"connection_id", connKey,
			"slot", point.Slot,
			"hash", hex.EncodeToString(point.Hash),
			"fetched", len(txs),
			"retained", retained,
			"tx_count", data.txCount,
		)
		return false
	}
	if err := validateLeiosEndorserBlockTxs(data.blockRaw, txs); err != nil {
		o.config.Logger.Debug(
			"leios EB transaction references mismatch",
			"error", err,
			"connection_id", connKey,
			"slot", point.Slot,
		)
		return false
	}
	//nolint:contextcheck // Validation and persistence GC are node-owned and must outlive this peer request.
	if err := o.storeLeiosEndorserBlock(
		point,
		data.blockRaw,
		txs,
		leiosStorePeerOffered,
	); err != nil {
		o.config.Logger.Debug(
			"failed to store leios EB transactions",
			"error", err,
			"connection_id", connKey,
			"slot", point.Slot,
		)
		return false
	}
	o.config.Logger.Info(
		fmt.Sprintf(
			"fetched EB txs %d.%x %d/%d",
			point.Slot,
			point.Hash,
			len(txs),
			data.txCount,
		),
		"component", "network",
		"protocol", "leios-fetch",
		"role", "client",
		"connection_id", connKey,
	)
	return true
}

func newLeiosTxFetchCandidate(
	connId ouroboros.ConnectionId,
	connKey string,
	guard *leiosFetchGuard,
	client leiosTxOfferRequester,
	point ocommon.Point,
	done <-chan any,
) *leiosTxFetchCandidate {
	ctx, cancel := context.WithCancel(context.Background())
	if done != nil {
		go func() {
			select {
			case <-done:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	return &leiosTxFetchCandidate{
		connId: connId, connKey: connKey, guard: guard,
		client: client, point: point, done: done, ctx: ctx, cancel: cancel,
	}
}

func (c *leiosTxFetchCandidate) canceled() bool {
	if c.ctx.Err() != nil {
		return true
	}
	if c.done == nil {
		return false
	}
	select {
	case <-c.done:
		c.cancel()
		return true
	default:
		return false
	}
}

func (o *Ouroboros) dispatchLeiosTxOfferFetch(
	guard *leiosFetchGuard,
	client leiosTxOfferRequester,
	connId ouroboros.ConnectionId,
	connKey string,
	point ocommon.Point,
	done <-chan any,
) {
	candidate := newLeiosTxFetchCandidate(
		connId, connKey, guard, client, point, done,
	)
	key := leiosBlockKey(point.Slot, point.Hash)
	o.leiosTxFetchClaimsMu.Lock()
	if o.leiosTxFetchClaims == nil {
		o.leiosTxFetchClaims = make(map[string]*leiosTxFetchClaim)
	}
	claim := o.leiosTxFetchClaims[key]
	if claim == nil {
		claim = &leiosTxFetchClaim{owner: candidate}
		o.leiosTxFetchClaims[key] = claim
		o.startLeiosTxFetchAttempt(candidate)
		o.leiosTxFetchClaimsMu.Unlock()
		o.watchLeiosTxFetchCandidate(key, candidate)
		o.launchLeiosTxFetchOwner(key, candidate)
		return
	}
	if claim.owner.connId == connId {
		o.leiosTxFetchClaimsMu.Unlock()
		candidate.cancel()
		o.releaseLeiosFetch(guard)
		return
	}
	for _, waiter := range claim.waiters {
		if waiter.connId == connId {
			o.leiosTxFetchClaimsMu.Unlock()
			candidate.cancel()
			o.releaseLeiosFetch(guard)
			return
		}
	}
	claim.waiters = append(claim.waiters, candidate)
	o.leiosTxFetchClaimsMu.Unlock()
	o.watchLeiosTxFetchCandidate(key, candidate)
}

func (o *Ouroboros) watchLeiosTxFetchCandidate(
	key string,
	candidate *leiosTxFetchCandidate,
) {
	go func() {
		<-candidate.ctx.Done()
		if candidate.state.CompareAndSwap(
			leiosTxFetchQueued,
			leiosTxFetchCanceled,
		) || candidate.state.CompareAndSwap(
			leiosTxFetchRunning,
			leiosTxFetchCanceled,
		) {
			o.cancelLeiosTxFetchCandidate(key, candidate)
		}
	}()
}

func (o *Ouroboros) startLeiosTxFetchAttempt(
	candidate *leiosTxFetchCandidate,
) {
	candidate.attemptCtx, candidate.attemptDone = context.WithTimeout(
		candidate.ctx,
		leiosBackfillPerAttemptTimeout,
	)
	go func() {
		<-candidate.attemptCtx.Done()
		if candidate.state.CompareAndSwap(
			leiosTxFetchQueued,
			leiosTxFetchCanceled,
		) {
			o.cancelLeiosTxFetchCandidate(
				leiosBlockKey(candidate.point.Slot, candidate.point.Hash),
				candidate,
			)
		}
	}()
}

func (o *Ouroboros) launchLeiosTxFetchOwner(
	key string,
	candidate *leiosTxFetchCandidate,
) {
	if candidate.canceled() {
		o.finishLeiosTxFetch(key, candidate, false)
		candidate.cancel()
		o.releaseLeiosFetch(candidate.guard)
		return
	}
	o.dispatchLeiosFetchReserved(candidate.guard, func() {
		defer candidate.attemptDone()
		defer candidate.cancel()
		if !candidate.state.CompareAndSwap(
			leiosTxFetchQueued,
			leiosTxFetchRunning,
		) {
			return
		}
		if !o.leiosTxFetchOwnerActive(key, candidate) {
			return
		}
		success := o.fetchLeiosTxOffer(
			candidate.attemptCtx,
			candidate.client,
			candidate.connKey,
			candidate.point,
		)
		if success {
			o.markLeiosEndorserBlockRelayOffer(candidate.point)
		}
		o.finishLeiosTxFetch(key, candidate, success)
	})
}

func (o *Ouroboros) leiosTxFetchOwnerActive(
	key string,
	candidate *leiosTxFetchCandidate,
) bool {
	o.leiosTxFetchClaimsMu.Lock()
	defer o.leiosTxFetchClaimsMu.Unlock()
	claim := o.leiosTxFetchClaims[key]
	return claim != nil && claim.owner == candidate &&
		candidate.attemptCtx.Err() == nil
}

func (o *Ouroboros) finishLeiosTxFetch(
	key string,
	owner *leiosTxFetchCandidate,
	success bool,
) {
	var next *leiosTxFetchCandidate
	var release []*leiosTxFetchCandidate
	o.leiosTxFetchClaimsMu.Lock()
	claim := o.leiosTxFetchClaims[key]
	if claim == nil || claim.owner != owner {
		o.leiosTxFetchClaimsMu.Unlock()
		return
	}
	if success {
		delete(o.leiosTxFetchClaims, key)
		release = claim.waiters
	} else {
		next, release = nextLeiosTxFetchOwner(claim)
		if next == nil {
			delete(o.leiosTxFetchClaims, key)
		} else {
			claim.owner = next
			o.startLeiosTxFetchAttempt(next)
		}
	}
	o.leiosTxFetchClaimsMu.Unlock()
	for _, waiter := range release {
		waiter.cancel()
		o.releaseLeiosFetch(waiter.guard)
	}
	if next != nil {
		o.launchLeiosTxFetchOwner(key, next)
	}
}

func (o *Ouroboros) cancelLeiosTxFetchCandidate(
	key string,
	candidate *leiosTxFetchCandidate,
) {
	var next *leiosTxFetchCandidate
	var release []*leiosTxFetchCandidate
	o.leiosTxFetchClaimsMu.Lock()
	claim := o.leiosTxFetchClaims[key]
	if claim != nil && claim.owner == candidate {
		next, release = nextLeiosTxFetchOwner(claim)
		if next == nil {
			delete(o.leiosTxFetchClaims, key)
		} else {
			claim.owner = next
			o.startLeiosTxFetchAttempt(next)
		}
	} else if claim != nil {
		for idx, waiter := range claim.waiters {
			if waiter == candidate {
				claim.waiters = append(
					claim.waiters[:idx], claim.waiters[idx+1:]...,
				)
				release = append(release, candidate)
				break
			}
		}
	}
	o.leiosTxFetchClaimsMu.Unlock()
	for _, waiter := range release {
		waiter.cancel()
		o.releaseLeiosFetch(waiter.guard)
	}
	if next != nil {
		o.launchLeiosTxFetchOwner(key, next)
	}
}

func nextLeiosTxFetchOwner(
	claim *leiosTxFetchClaim,
) (*leiosTxFetchCandidate, []*leiosTxFetchCandidate) {
	var release []*leiosTxFetchCandidate
	for len(claim.waiters) > 0 {
		next := claim.waiters[0]
		claim.waiters = claim.waiters[1:]
		if !next.canceled() {
			return next, release
		}
		release = append(release, next)
	}
	return nil, release
}

func (o *Ouroboros) cancelLeiosTxFetchWaiters(
	connId ouroboros.ConnectionId,
) {
	o.leiosTxFetchClaimsMu.Lock()
	var candidates []*leiosTxFetchCandidate
	for _, claim := range o.leiosTxFetchClaims {
		if claim.owner.connId == connId {
			claim.owner.cancel()
		}
		for _, waiter := range claim.waiters {
			if waiter.connId == connId {
				candidates = append(candidates, waiter)
			}
		}
	}
	o.leiosTxFetchClaimsMu.Unlock()
	for _, candidate := range candidates {
		candidate.cancel()
	}
}

func (o *Ouroboros) leiosnotifyClientStart(
	connId ouroboros.ConnectionId,
) error {
	if o.config.LeiosFollowsChain && !o.leiosLedgerActive() {
		return nil
	}
	return o.startLeiosnotify(connId)
}

// startLeiosnotify starts leios-notify on connId once, if the peer speaks it.
func (o *Ouroboros) startLeiosnotify(connId ouroboros.ConnectionId) error {
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		return fmt.Errorf(
			"failed to lookup connection ID: %s",
			leiosConnectionIdString(connId),
		)
	}
	if conn.LeiosNotify() == nil || !o.leiosPeerSpeaks(conn) {
		// Peer does not support LeiosNotify; skip cursor registration.
		return nil
	}
	o.leiosNotifyStartedMu.Lock()
	defer o.leiosNotifyStartedMu.Unlock()
	if o.leiosNotifyStarted[connId] == conn {
		return nil
	}
	connKey := leiosConnectionIdString(connId)
	// Pre-register the server-side cursor now that we know the peer
	// supports LeiosNotify. This ensures EBs forged between here and
	// the peer's first RequestNext are not pruned.
	o.leiosEBLog.registerConn(connKey, conn.LeiosNotify().Server, func() bool {
		return o.connManager.GetConnectionById(connId) == conn
	})
	if err := conn.LeiosNotify().Client.Sync(); err != nil {
		o.leiosEBLog.removeConnOwned(connKey, conn.LeiosNotify().Server)
		return err
	}
	if o.leiosNotifyStarted == nil {
		o.leiosNotifyStarted = make(
			map[ouroboros.ConnectionId]*ouroboros.Connection,
		)
	}
	o.leiosNotifyStarted[connId] = conn
	o.leiosV16Peers.noteStart(connId, time.Now())
	return nil
}

// forgetLeiosNotifyStarted drops the record of a closed connection, keeping
// that of a replacement which reused its id.
func (o *Ouroboros) forgetLeiosNotifyStarted(connId ouroboros.ConnectionId) {
	o.leiosNotifyStartedMu.Lock()
	defer o.leiosNotifyStartedMu.Unlock()
	started := o.leiosNotifyStarted[connId]
	if o.connManager == nil ||
		o.connManager.GetConnectionById(connId) != started {
		delete(o.leiosNotifyStarted, connId)
	}
}

func leiosConnectionIdString(connId ouroboros.ConnectionId) string {
	if connId.LocalAddr == nil || connId.RemoteAddr == nil {
		return "<unknown>"
	}
	return connId.String()
}

func (o *Ouroboros) instrumentLeiosnotifyNotification(
	fn func(oleiosnotify.CallbackContext, protocol.Message) error,
) func(oleiosnotify.CallbackContext, protocol.Message) error {
	return func(ctx oleiosnotify.CallbackContext, msg protocol.Message) error {
		start := time.Now()
		err := fn(ctx, msg)
		o.recordProtocolMessage("leiosnotify", err, time.Since(start))
		return err
	}
}

func (o *Ouroboros) instrumentLeiosnotifyRequestNext(
	fn func(oleiosnotify.CallbackContext) (protocol.Message, error),
) func(oleiosnotify.CallbackContext) (protocol.Message, error) {
	return func(ctx oleiosnotify.CallbackContext) (protocol.Message, error) {
		start := time.Now()
		msg, err := fn(ctx)
		o.recordProtocolMessage("leiosnotify", err, time.Since(start))
		return msg, err
	}
}

// leiosTipPrefetchMaxLagSlots is how far behind the wall-clock head the applied
// ledger may be before dingo stops prefetching endorser blocks offered over
// leios-notify. Notify offers describe endorser blocks at the live head; while
// the ledger is replaying a deep backlog those blocks would expire from the
// endorser-block cache (10 minute TTL, ~600 slots at 1s slots) long before the
// ledger reaches them, and prefetching them only starves the chain-driven
// historical backfill for the relay's few connections. While behind, the ledger
// fetches the endorser block each ranking block references by point as it
// applies the chain, matching the prototype's ranking-block-driven fetch.
const leiosTipPrefetchMaxLagSlots = 600

// leiosTipPrefetchEnabled reports whether the node is caught up enough that
// prefetching a head endorser block offered over leios-notify is worthwhile (it
// will be applied before it expires from the cache). It is false during a deep
// catch-up so all fetch capacity serves the historical backfill.
func (o *Ouroboros) leiosTipPrefetchEnabled() bool {
	if o.ledgerState == nil {
		return true
	}
	return o.ledgerState.SlotsBehindHead() <= leiosTipPrefetchMaxLagSlots
}

func (o *Ouroboros) handleInvalidLeiosAnnouncement(
	connectionID string,
	err error,
) error {
	if errors.Is(err, errLeiosAnnouncementExceedsClockSkew) {
		o.config.Logger.Warn(
			"disconnecting leios peer after far-future announcement",
			"component", "network",
			"protocol", "leios-notify",
			"connection_id", connectionID,
			"error", err,
		)
		return err
	}
	if errors.Is(err, errLeiosAnnouncementValidationBudget) {
		o.config.Logger.Debug(
			"dropping leios announcement while validation budget is full",
			"component", "network",
			"protocol", "leios-notify",
			"connection_id", connectionID,
		)
		return nil
	}
	if ledger.IsHeaderVerificationDeferred(err) ||
		errors.Is(err, errLeiosAnnouncementLocalState) {
		o.config.Logger.Debug(
			"dropping leios announcement while local validation state is unavailable",
			"component",
			"network",
			"protocol",
			"leios-notify",
			"connection_id",
			connectionID,
			"error",
			err,
		)
		return nil
	}
	if penaltyErr := o.recordInvalidLeiosAnnouncement(connectionID, err); penaltyErr != nil {
		return penaltyErr
	}
	o.config.Logger.Debug(
		"suppressing invalid leios announcement",
		"component", "network",
		"protocol", "leios-notify",
		"connection_id", connectionID,
		"error", err,
	)
	return nil
}

// leiosOfferedPointPlausible reports whether a peer-offered endorser-block
// point may be recorded. It needs no shared lock: the hash must be a
// Blake2b-256 digest and, when the ledger can convert slots to time, the
// slot must fall inside the window an announcement for it would be accepted
// in (not in the future, not older than the cache TTL), and the remote host
// must be within its per-window offer budget. Offers outside it
// are dropped without touching the endorser-block cache or the backfill
// source table, so a peer cannot churn those structures, or evict sources
// recorded for real points, with arbitrary points. Dropping is not
// penalized: clock skew makes edge-of-window offers legitimate. Offers that
// checkLeiosPeerOffer rejects never reach it: they end the connection.
func (o *Ouroboros) leiosOfferedPointPlausible(
	point ocommon.Point,
	budgetKey string,
) bool {
	reason := ""
	switch {
	case !o.admitLeiosOffer(budgetKey):
		reason = "host offer budget exceeded"
	case len(point.Hash) != lcommon.Blake2b256Size:
		reason = "invalid hash length"
	case o.leiosBehindImmutableTip(point.Slot):
		reason = "behind the immutable tip"
	case !isNilInterface(o.leiosAnnouncementLedger):
		start, err := o.leiosAnnouncementLedger.SlotToTime(point.Slot)
		switch {
		case err != nil:
			reason = "slot time unavailable"
		case time.Until(start) > leiosAnnouncementClockSkew:
			reason = "slot in the future"
		case time.Since(start) > leiosEndorserBlockCacheTTL:
			reason = "slot too old"
		}
	}
	if reason == "" {
		return true
	}
	o.config.Logger.Debug(
		"dropping leios offer for implausible point",
		"component", "network",
		"protocol", "leios-notify",
		"budget_key", budgetKey,
		"slot", point.Slot,
		"reason", reason,
	)
	return false
}

func (o *Ouroboros) logInvalidLeiosOffer(
	connectionID string,
	point ocommon.Point,
	err error,
) {
	o.config.Logger.Warn(
		"disconnecting leios peer after invalid offer",
		"component", "network",
		"protocol", "leios-notify",
		"connection_id", connectionID,
		"slot", point.Slot,
		"error", err,
	)
}

func (o *Ouroboros) logLeiosOfferWithoutElection(
	connectionID string,
	point ocommon.Point,
) {
	o.config.Logger.Debug(
		"not fetching leios endorser block offered without an observed election",
		"component", "network",
		"protocol", "leios-notify",
		"connection_id", connectionID,
		"slot", point.Slot,
	)
}

// leiosElectionObserved reports whether an endorser block at point is
// justified for fetching: its announcing header was verified, or a selected
// chain header announcing it is being validated.
// A peer's offer only identifies who can serve a point and never satisfies
// this check.
func (o *Ouroboros) leiosElectionObserved(point ocommon.Point) bool {
	o.leiosAnnouncementsMu.Lock()
	observed := o.leiosAnnouncementBindsSlotLocked(point.Hash, point.Slot)
	o.leiosAnnouncementsMu.Unlock()
	if observed {
		return true
	}
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	_, observed = o.leiosSelectedHeaders[leiosBlockKey(point.Slot, point.Hash)]
	return observed
}

// leiosBehindImmutableTip reports whether an unsolicited offer or announcement
// names a slot the node has already settled: no later ranking block can certify
// an endorser block announced there, so storing it would only feed the
// collector. Endorser blocks the ledger needs for a chain-certified ranking
// block are fetched by point through FetchEndorserBlockByPoint, which does not
// pass through here.
func (o *Ouroboros) leiosBehindImmutableTip(slot uint64) bool {
	db := o.leiosDatabase()
	if db == nil {
		return false
	}
	bound, ok := o.leiosRetentionBound(db)
	return ok && slot < bound
}

func (o *Ouroboros) leiosnotifyClientNotification(
	ctx oleiosnotify.CallbackContext,
	msg protocol.Message,
) error {
	return o.handleLeiosNotifyMessage(ctx, msg, false)
}

// handleLeiosNotifyMessage handles one leios-notify message. replay is true
// when an offer remembered before its election was observed is re-submitted:
// it was already screened and counted against its host's offer budget when it
// first arrived.
func (o *Ouroboros) handleLeiosNotifyMessage(
	ctx oleiosnotify.CallbackContext,
	msg protocol.Message,
	replay bool,
) error {
	receivedAt := time.Now()
	conn := o.connManager.GetConnectionById(ctx.ConnectionId)
	connId := leiosConnectionIdString(ctx.ConnectionId)
	if conn == nil {
		return fmt.Errorf("failed to lookup connection ID: %s", connId)
	}
	switch m := msg.(type) {
	case *oleiosnotify.MsgBlockAnnouncement:
		// w31 carries the full ranking-block header. Suppress isolated invalid
		// announcements, but disconnect a peer that repeats them within a
		// bounded window.
		if err := o.acceptLeiosAnnouncementInternalAt(
			m.BlockHeaderRaw,
			connId,
			true,
			ctx.ConnectionDoneChan,
			receivedAt,
		); err != nil {
			return o.handleInvalidLeiosAnnouncement(connId, err)
		}
		return nil
	case *oleiosnotify.MsgBlockOffer:
		// A replayed offer was checked when it first arrived. Checking comes
		// before every screen and every commit below, so no path can act on
		// an offer this peer was not entitled to make.
		if !replay {
			if err := o.checkLeiosPeerOffer(
				connId, ctx.ConnectionDoneChan, m.Point, m.Size, false,
			); err != nil {
				o.logInvalidLeiosOffer(connId, m.Point, err)
				return err
			}
		}
		// Validate the peer-supplied point before it can touch the shared
		// cache or its lock.
		if !replay {
			if !o.leiosOfferedPointPlausible(
				m.Point,
				leiosOfferBudgetKey(ctx.ConnectionId),
			) {
				return nil
			}
			o.markLeiosEndorserBlockRelayOfferFrom(m.Point, connId)
		}
		// While the ledger is deeply behind the head, do not prefetch this
		// head endorser block: it would expire before the ledger reaches it and
		// would starve the chain-driven historical backfill for connections. The
		// ledger fetches the endorser blocks it needs by point as it catches up.
		if !o.leiosTipPrefetchEnabled() {
			return nil
		}
		// An offer only identifies a serving peer. Fetching needs an election
		// this node observed; a certified endorser block is fetched by point
		// from the ledger's apply path instead.
		if !o.leiosElectionObserved(m.Point) {
			o.logLeiosOfferWithoutElection(connId, m.Point)
			o.rememberLeiosOffer(ctx, m, m.Point, false)
			return nil
		}
		if conn.LeiosFetch() == nil || conn.LeiosFetch().Client == nil {
			return errors.New("leios-fetch client unavailable")
		}
		client := conn.LeiosFetch().Client
		point := m.Point
		declaredSize := m.Size
		// The relay offers each endorser block on every connection. The
		// manifest is content-addressed, so once any peer's copy of this
		// exact (slot, hash) occurrence is cached a refetch returns identical
		// bytes: skip it instead of spending a fetch slot and the manifest's
		// bandwidth once per connected peer. Mirrors the same guard on the
		// txs offer below. The lookup is keyed by point, not hash alone: the
		// same hash can be a live, independently required occurrence at
		// another slot at the same time, and that other
		// occurrence being cached must not suppress fetching this one.
		if cachedData, ok := o.lookupLeiosEndorserBlock(
			point.Slot, point.Hash,
		); ok {
			if !o.leiosEndorserBlockNeedsWrite(cachedData) {
				return nil
			}
			// The manifest is held but its write failed: retry the write
			// instead of fetching it again.
			return o.dispatchLeiosDurabilityRetry(
				ctx.ConnectionId, connId, point,
			)
		}
		// Reject an offer that already declares more than the cache's
		// per-entry byte budget instead of spending a fetch on a body
		// storeLeiosEndorserBlock would reject anyway.
		if declaredSize > leiosEndorserBlockCacheMaxEntryBytes {
			o.config.Logger.Debug(
				"rejecting leios EB offer exceeding max entry size",
				"component", "network",
				"protocol", "leios-notify",
				"connection_id", connId,
				"slot", point.Slot,
				"declared_size", declaredSize,
				"max_size", leiosEndorserBlockCacheMaxEntryBytes,
			)
			return nil
		}
		// Fetch the manifest off the handler so a slow fetch cannot head-of-line
		// block later offers on this connection. The transactions arrive as a
		// separate notify offer (MsgBlockTxsOffer): the prototype diffuses an
		// endorser block's manifest and its transactions as two distinct offers,
		// and fetching the transactions before the txs-offer arrives makes the
		// relay reset the connection, so tx-body fetch is driven from the
		// txs-offer below. Failures are best-effort: a transient manifest fetch
		// error must not tear down the shared connection.
		manifestKey := leiosBlockKey(point.Slot, point.Hash)
		guard, admitted := o.reserveLeiosFetch(ctx.ConnectionId)
		if guard == nil {
			return errors.New("missing leios fetch guard")
		}
		if !admitted {
			return nil
		}
		claim := &leiosManifestFetchClaim{done: make(chan struct{})}
		if _, loaded := o.leiosManifestFetchInProgress.LoadOrStore(
			manifestKey, claim,
		); loaded {
			o.releaseLeiosFetch(guard)
			return nil
		}
		o.dispatchLeiosFetchReserved(guard, func() {
			defer o.finishLeiosManifestFetch(manifestKey, claim)
			// A transaction offer or historical backfill may have populated
			// this occurrence while this work waited for its connection guard.
			if _, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash); ok {
				return
			}
			reqCtx, cancel := leiosFetchRequestContext(
				context.Background(),
				time.Time{},
			)
			blockRaw, err := fetchAndValidateLeiosEbManifest(
				reqCtx,
				client,
				point,
				declaredSize,
			)
			cancel()
			if err != nil {
				o.config.Logger.Debug(
					"leios EB manifest fetch failed",
					"error", err,
					"connection_id", connId,
					"slot", point.Slot,
				)
				return
			}
			if err := o.storeLeiosEndorserBlock(
				point,
				blockRaw,
				nil,
				leiosStorePeerOffered,
			); err != nil {
				o.config.Logger.Debug(
					"failed to store leios EB manifest",
					"error", err,
					"connection_id", connId,
					"slot", point.Slot,
				)
				return
			}
			txCount := 0
			if data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash); ok {
				txCount = data.txCount
			}
			o.config.Logger.Info(
				fmt.Sprintf(
					"fetched EB manifest %d.%x size %d txs %d",
					point.Slot,
					point.Hash,
					len(blockRaw),
					txCount,
				),
				"component", "network",
				"protocol", "leios-fetch",
				"role", "client",
				"connection_id", connId,
			)
			o.recordLeiosBackfillSource(
				point,
				ctx.ConnectionId,
				ctx.Client,
			)
		})
	case *oleiosnotify.MsgBlockTxsOffer:
		if !replay {
			if err := o.checkLeiosPeerOffer(
				connId, ctx.ConnectionDoneChan, m.Point, 0, true,
			); err != nil {
				o.logInvalidLeiosOffer(connId, m.Point, err)
				return err
			}
		}
		// Validate the peer-supplied point before it can touch the shared
		// cache, the backfill-source table, or their locks.
		if !replay {
			if !o.leiosOfferedPointPlausible(
				m.Point,
				leiosOfferBudgetKey(ctx.ConnectionId),
			) {
				return nil
			}
			o.markLeiosEndorserBlockRelayOfferFrom(m.Point, connId)
		}
		o.recordLeiosBackfillSource(
			m.Point,
			ctx.ConnectionId,
			ctx.Client,
		)
		// The peer is offering the transactions for this endorser block. Fetch
		// them over leios-fetch (off the handler, serialized per connection, and
		// deduped across connections) so the EB becomes complete and its outputs
		// can be applied to the ledger. Best-effort and gated
		// (EnableLeiosTxFetch): a failure must not tear down the shared
		// connection.
		if !o.config.EnableLeiosTxFetch {
			return nil
		}
		// See MsgBlockOffer above: skip head-block prefetch while deeply behind.
		if !o.leiosTipPrefetchEnabled() {
			return nil
		}
		if conn.LeiosFetch() == nil || conn.LeiosFetch().Client == nil {
			return nil
		}
		client := conn.LeiosFetch().Client
		point := m.Point
		// Common case: a repeated offer for an EB already fully fetched (or
		// empty) at this offer's point. Skip without spawning a fetch. The
		// lookup is keyed by point, not hash alone, for the same reason as
		// MsgBlockOffer above: a different, unrelated occurrence of this hash
		// being complete must not satisfy this offer's point. An entry whose
		// write failed is not skipped: the dispatched fetch retries it without
		// requesting the bodies again.
		data, cached := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		if cached && (data.txCount == 0 || data.completeTxCache()) &&
			!o.leiosEndorserBlockNeedsWrite(data) {
			return nil
		}
		if (!cached || !data.slotVerified) && !o.leiosElectionObserved(point) {
			o.logLeiosOfferWithoutElection(connId, point)
			o.rememberLeiosOffer(ctx, m, point, true)
			return nil
		}
		// The relay offers each EB on every connection; claim it so it is
		// fetched once. The claim is keyed by slot and hash, not hash alone, so
		// an in-flight fetch for one occurrence of a hash does not suppress a
		// legitimate offer of the same content-addressed hash recurring at a
		// different slot. Reserve the local fetch slot before publishing the
		// cross-connection claim, so a full connection cannot transiently hide
		// this occurrence from a healthy peer.
		hashKey := leiosBlockKey(point.Slot, point.Hash)
		guard, admitted := o.reserveLeiosFetch(ctx.ConnectionId)
		if guard == nil {
			return errors.New("missing leios fetch guard")
		}
		if !admitted {
			launch := func() {
				o.dispatchLeiosTxOfferFetch(
					guard, client, ctx.ConnectionId, connId, point,
					ctx.ConnectionDoneChan,
				)
			}
			if replay {
				// The offer's backfill source is recorded above, so a replay
				// dropped by a full queue still leaves this peer to the
				// chain-driven fetch.
				return guard.deferLeiosFetchWaiting(
					hashKey, ctx.ConnectionDoneChan, launch, false,
				)
			}
			return guard.deferLeiosFetch(
				hashKey, ctx.ConnectionDoneChan, launch,
			)
		}
		o.dispatchLeiosTxOfferFetch(
			guard, client, ctx.ConnectionId, connId, point,
			ctx.ConnectionDoneChan,
		)
	case *oleiosnotify.MsgVotesOffer:
		// The Leios prototype diffuses full votes inline over leios-notify
		// (rather than the standalone leios-votes protocol). Feed them to the
		// vote manager, which validates each vote (structure, window, committee
		// membership, dedup, BLS) and builds an endorser-block certificate on
		// quorum. (m.Votes carries vote IDs offered by non-prototype peers and
		// is fetched separately; only pushed FullVotes are handled here.)
		if o.leiosVotes == nil {
			return nil
		}
		if err := validateLeiosNotifyVoteOffer(m); err != nil {
			return err
		}
		for _, vote := range m.FullVotes {
			if err := o.leiosVotes.HandleLegacyVote(connId, vote); err != nil {
				if errors.Is(err, dingleios.ErrPeerMisbehavior) {
					return err
				}
				o.config.Logger.Debug(
					"failed to handle pushed leios vote",
					"component", "network",
					"protocol", "leios-notify",
					"connection_id", connId,
					"slot", vote.SlotNo,
					"voter_id", vote.VoterId,
					"error", err,
				)
			}
		}
		for _, vote := range m.PrototypeVotes {
			if err := o.leiosVotes.HandlePrototypeVote(connId, vote); err != nil {
				if errors.Is(err, dingleios.ErrPeerMisbehavior) {
					return err
				}
				o.config.Logger.Debug(
					"failed to handle pushed prototype leios vote",
					"component", "network",
					"protocol", "leios-notify",
					"connection_id", connId,
					"announcing_rb_hash", vote.AnnouncingRbHash.String(),
					"voter_id", vote.VoterId,
					"error", err,
				)
			}
		}
	}
	return nil
}

// leiosBlockRequester is the subset of the leios-fetch client used to fetch an
// endorser block's manifest in response to a MsgBlockOffer. It mirrors
// leiosBlockTxsRequester below so fetchAndValidateLeiosEbManifest can be
// unit-tested without a live connection.
type leiosBlockRequester interface {
	BlockRequest(
		ctx context.Context,
		point ocommon.Point,
	) (protocol.Message, error)
}

// fetchAndValidateLeiosEbManifest fetches the endorser-block manifest offered
// by a MsgBlockOffer and binds the fetched body to the offer's declared size
// before the caller stores it. A peer that offers one size and serves another
// is a fetch/serving mismatch, not a cacheable result, so it is rejected here
// rather than admitted under a byte budget the offer misrepresented.
func fetchAndValidateLeiosEbManifest(
	ctx context.Context,
	client leiosBlockRequester,
	point ocommon.Point,
	declaredSize uint64,
) ([]byte, error) {
	resp, err := client.BlockRequest(ctx, point)
	if err != nil {
		return nil, fmt.Errorf("leios-fetch block request: %w", err)
	}
	respBlock, ok := resp.(*leiosfetch.MsgBlock)
	if !ok {
		return nil, fmt.Errorf(
			"unexpected leios-fetch Block response type: %T",
			resp,
		)
	}
	if actualSize := uint64(len(respBlock.BlockRaw)); actualSize != declaredSize {
		return nil, fmt.Errorf(
			"leios EB manifest size mismatch with offer: declared %d, got %d",
			declaredSize,
			actualSize,
		)
	}
	return respBlock.BlockRaw, nil
}

// leiosBlockTxsRequester is the subset of the leios-fetch client used to fetch
// endorser-block transactions. It is an interface so the re-request logic below
// can be unit-tested without a live connection.
type leiosBlockTxsRequester interface {
	BlockTxsRequest(
		ctx context.Context,
		point ocommon.Point,
		bitmaps map[uint16]uint64,
	) (protocol.Message, error)
}

const (
	leiosTxFetchWindowSize = 64
	leiosTxFetchMaxWindows = 1 << 16
	// leiosTxFetchWindowsPerRequest bounds how many 64-tx windows of
	// still-missing transactions are requested in a single BlockTxsRequest.
	// The leios-fetch state machine is strict request/response (no protocol
	// pipelining), so overlapping round-trips means asking for more per
	// request: the request bitmap carries several windows at once and the
	// relay serves up to its per-message cap, cutting the round-trips a large
	// endorser block needs from O(txCount/64) toward O(txCount/cap). It stays
	// bounded rather than requesting the whole block, because the prototype
	// relay resets the connection when asked for everything at once.
	leiosTxFetchWindowsPerRequest = 8
)

// leiosTxFetchTailPoll is how often the fetch re-requests an endorser block's
// still-missing tail while stalled, within OuroborosConfig.LeiosTxFetchTailBudget.
// It is a re-check cadence, not a protocol parameter.
const leiosTxFetchTailPoll = 300 * time.Millisecond

// leiosFetchMaxInflightPerConn bounds how many leios-fetch operations may be
// queued or running on a single connection. The per-connection mutex
// serializes them (the client is strict request/response), so this caps the
// goroutines a burst of offers can spawn. Transaction offers that arrive at
// the bound are coalesced until admitted.
const leiosFetchMaxInflightPerConn = 4

// leiosFetchMaxPendingPerConn bounds transaction offers retained while all
// fetch admission slots are occupied. A connection applies backpressure at
// this bound until queued work advances or the connection closes.
const leiosFetchMaxPendingPerConn = leiosEndorserBlockCacheMaxEntries

type leiosPendingFetch struct {
	done <-chan any
	fn   func()
}

const (
	leiosTxFetchQueued uint32 = iota
	leiosTxFetchRunning
	leiosTxFetchCanceled
)

type leiosTxFetchCandidate struct {
	connId      ouroboros.ConnectionId
	connKey     string
	guard       *leiosFetchGuard
	client      leiosTxOfferRequester
	point       ocommon.Point
	done        <-chan any
	ctx         context.Context
	cancel      context.CancelFunc
	attemptCtx  context.Context
	attemptDone context.CancelFunc
	state       atomic.Uint32
}

type leiosTxFetchClaim struct {
	owner   *leiosTxFetchCandidate
	waiters []*leiosTxFetchCandidate
}

type leiosTxOfferRequester interface {
	leiosBlockRequester
	leiosBlockTxsRequester
}

// leiosFetchGuard serializes leios-fetch client operations on one connection
// and bounds how many are outstanding.
type leiosFetchGuard struct {
	mu             sync.Mutex
	inflight       atomic.Int32
	pendingMu      sync.Mutex
	pending        map[string]leiosPendingFetch
	pendingOrder   []string
	pendingChanged chan struct{}
	pendingDone    chan struct{}
	pendingStop    sync.Once
	closed         bool
	// cooledUntilNano is a unix-nano deadline before which the backfill
	// connection selector should skip this connection after a failed or
	// timed-out fetch, so it prefers healthy connections instead of repeatedly
	// retrying a stalled or flaky one.
	cooledUntilNano atomic.Int64
	// consecutiveFailures counts back-to-back failed/timed-out backfill
	// fetches on this connection with no intervening success. It escalates the
	// cooldown (see markFetchFailed) so a connection that repeatedly returns
	// wrong (hash-mismatching) or unservable/stalling responses is
	// deprioritized for progressively longer; markFetchOK resets it.
	consecutiveFailures atomic.Int32
	// lastOKNano is the unix-nano time of this connection's most recent
	// successful backfill fetch, used for positive peer affinity: the backfill
	// connection selector prefers a connection that recently served an endorser
	// block over never-tried ones (see recentlySucceeded). markFetchOK sets it;
	// markFetchFailed clears it so a now-flaky connection loses the preference.
	lastOKNano atomic.Int64
	// protocolDead records that this connection's leios-fetch mini-protocol can
	// no longer complete a request for the rest of the connection's life. The
	// gouroboros client's request slot stays busy-and-abandoned once a request's
	// context expires before the peer answers, and only the late response (or
	// protocol shutdown) can drain it, so every later request on the same bearer
	// returns ErrRequestSlotAbandoned after its grace period. A cooldown cannot
	// repair that -- the connection has to be replaced -- so a dead connection is
	// ordered last and recycled.
	protocolDead atomic.Bool
	// recycleRequested records that a recycle has already been published for this
	// connection, so a burst of failing fetches raises one request rather than one
	// per fetch.
	recycleRequested    atomic.Bool
	recycleEventPending atomic.Bool
	// abandonedWaitReleased, when non-nil, runs after an abandoned lockUntil
	// wait's helper has taken mu and released it again. A test sets it before
	// the wait starts, because no other event shows that the helper is done
	// with mu: sync.Mutex lets a TryLock barge in ahead of a queued Lock.
	abandonedWaitReleased func()
}

// markProtocolDead records that this connection's leios-fetch protocol can no
// longer complete a request. It returns true the first time it is called for a
// connection, so the caller publishes exactly one recycle request.
func (g *leiosFetchGuard) markProtocolDead() bool {
	g.protocolDead.Store(true)
	return g.recycleRequested.CompareAndSwap(false, true)
}

func (g *leiosFetchGuard) takeRecycleEvent() bool {
	return g.recycleEventPending.CompareAndSwap(true, false)
}

// isProtocolDead reports whether this connection's leios-fetch protocol has
// been diagnosed as unable to complete any further request.
func (g *leiosFetchGuard) isProtocolDead() bool {
	return g.protocolDead.Load()
}

// markFetchFailed puts this connection on a cooldown after a failed or
// timed-out backfill fetch. Consecutive failures on the same connection
// escalate the cooldown exponentially from base, capped at
// leiosBackfillConnCooldownMax, so a connection that repeatedly returns wrong
// (hash-mismatching) or unservable/stalling responses is deprioritized for
// progressively longer and the backfill prefers other connections/backends.
// The cooldown only reorders connection preference -- FetchEndorserBlockByPoint
// still falls back to cooled connections when none are healthy -- so a
// persistently-bad connection is deprioritized but never permanently starved.
func (g *leiosFetchGuard) markFetchFailed(now time.Time, base time.Duration) {
	// A fresh failure drops the positive-affinity preference so a connection
	// that just started failing is no longer treated as recently-proven.
	g.lastOKNano.Store(0)
	n := g.consecutiveFailures.Add(1)
	d := base
	if n > 1 {
		shift := min(n-1, leiosBackfillConnCooldownMaxShift)
		d = base << uint(shift)
	}
	// Guard against overflow (d <= 0) and clamp to the cap.
	if d <= 0 || d > leiosBackfillConnCooldownMax {
		d = leiosBackfillConnCooldownMax
	}
	g.cooledUntilNano.Store(now.Add(d).UnixNano())
}

// markFetchOK clears any cooldown, resets the failure escalation, and records
// the success time (for positive peer affinity) after a successful fetch on this
// connection.
func (g *leiosFetchGuard) markFetchOK() {
	g.consecutiveFailures.Store(0)
	g.cooledUntilNano.Store(0)
	g.lastOKNano.Store(time.Now().UnixNano())
}

// recentlySucceeded reports whether this connection served a backfill fetch
// within window as of now. The backfill connection selector uses it for
// positive peer affinity, preferring a recently-proven connection over
// never-tried ones. A window <= 0 treats any past success as recent.
func (g *leiosFetchGuard) recentlySucceeded(
	now time.Time,
	window time.Duration,
) bool {
	last := g.lastOKNano.Load()
	if last <= 0 {
		return false
	}
	if window <= 0 {
		return true
	}
	return now.UnixNano()-last < int64(window)
}

// inCooldown reports whether this connection is still cooling down from a
// recent failed fetch as of now.
func (g *leiosFetchGuard) inCooldown(now time.Time) bool {
	until := g.cooledUntilNano.Load()
	return until > 0 && now.UnixNano() < until
}

func (o *Ouroboros) leiosFetchGuardFor(
	connId ouroboros.ConnectionId,
) *leiosFetchGuard {
	g, _ := o.leiosFetchGuards.LoadOrStore(connId, &leiosFetchGuard{})
	guard := g.(*leiosFetchGuard)
	if guard == nil {
		panic("nil leios fetch guard")
	}
	return guard
}

// reserveLeiosFetch reserves one per-connection fetch slot without publishing
// any cross-connection work claim. Callers that publish such a claim must
// reserve first, then release the slot if another caller already owns it.
func (o *Ouroboros) reserveLeiosFetch(
	connId ouroboros.ConnectionId,
) (*leiosFetchGuard, bool) {
	g := o.leiosFetchGuardFor(connId)
	g.pendingMu.Lock()
	defer g.pendingMu.Unlock()
	if g.closed {
		return g, false
	}
	for {
		current := g.inflight.Load()
		if current >= leiosFetchMaxInflightPerConn {
			return g, false
		}
		if g.inflight.CompareAndSwap(current, current+1) {
			return g, true
		}
	}
}

func (g *leiosFetchGuard) deferLeiosFetch(
	key string,
	done <-chan any,
	fn func(),
) error {
	return g.deferLeiosFetchWaiting(key, done, fn, true)
}

// deferLeiosFetchWaiting implements deferLeiosFetch. With wait false it drops
// fn instead of waiting for room in a full queue: a caller other than this
// connection's own notify handler, such as an offer replay inside the
// announcement or chain-validation path, must not be held by this
// connection's backlog.
func (g *leiosFetchGuard) deferLeiosFetchWaiting(
	key string,
	done <-chan any,
	fn func(),
	wait bool,
) error {
	for {
		g.pendingMu.Lock()
		if g.closed || connectionDone(done) {
			g.pendingMu.Unlock()
			return nil
		}
		if _, ok := g.pending[key]; ok {
			g.pendingMu.Unlock()
			return nil
		}
		// Admission may have opened between reserveLeiosFetch returning and
		// this lock acquisition. Claim it here so the offer cannot become
		// stranded in an otherwise idle pending queue.
		if g.inflight.Load() < leiosFetchMaxInflightPerConn {
			g.inflight.Add(1)
			g.pendingMu.Unlock()
			fn()
			return nil
		}
		if len(g.pending) < leiosFetchMaxPendingPerConn {
			if g.pending == nil {
				g.pending = make(map[string]leiosPendingFetch)
			}
			g.pending[key] = leiosPendingFetch{done: done, fn: fn}
			g.pendingOrder = append(g.pendingOrder, key)
			if done != nil && g.pendingDone == nil {
				g.pendingDone = make(chan struct{})
				go func() {
					select {
					case <-done:
						g.cancelPendingLeiosFetches()
					case <-g.pendingDone:
					}
				}()
			}
			g.pendingMu.Unlock()
			return nil
		}
		if !wait {
			g.pendingMu.Unlock()
			return nil
		}
		if g.pendingChanged == nil {
			g.pendingChanged = make(chan struct{})
		}
		changed := g.pendingChanged
		g.pendingMu.Unlock()
		select {
		case <-changed:
		case <-done:
			return nil
		}
	}
}

func connectionDone(done <-chan any) bool {
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (g *leiosFetchGuard) cancelPendingLeiosFetches() {
	g.pendingMu.Lock()
	g.closed = true
	g.pending = nil
	g.pendingOrder = nil
	g.signalPendingChangedLocked()
	g.pendingStop.Do(func() {
		if g.pendingDone != nil {
			close(g.pendingDone)
		}
	})
	g.pendingMu.Unlock()
}

func (g *leiosFetchGuard) signalPendingChangedLocked() {
	if g.pendingChanged != nil {
		close(g.pendingChanged)
		g.pendingChanged = nil
	}
}

func (o *Ouroboros) releaseLeiosFetch(g *leiosFetchGuard) {
	var next func()
	g.pendingMu.Lock()
	g.inflight.Add(-1)
	for len(g.pendingOrder) > 0 && !g.closed {
		key := g.pendingOrder[0]
		g.pendingOrder = g.pendingOrder[1:]
		pending, ok := g.pending[key]
		if !ok {
			continue
		}
		delete(g.pending, key)
		g.signalPendingChangedLocked()
		if connectionDone(pending.done) {
			continue
		}
		g.inflight.Add(1)
		next = pending.fn
		break
	}
	g.pendingMu.Unlock()
	if next != nil {
		next()
	}
}

// dispatchLeiosFetchReserved starts work for a slot already reserved by
// reserveLeiosFetch. It never performs a second admission check.
func (o *Ouroboros) dispatchLeiosFetchReserved(g *leiosFetchGuard, fn func()) {
	go func() {
		defer o.releaseLeiosFetch(g)
		g.mu.Lock()
		defer g.mu.Unlock()
		fn()
	}()
}

// leiosTxFetchMaxRoundsPerWindow bounds how many BlockTxsRequest rounds are
// spent completing a single window, so a relay that never serves a particular
// transaction cannot loop forever. A response that serves no new transaction
// already aborts the window (the progress==0 guard below), so this cap only
// bounds slow-but-steady progress: a relay that dribbles a single new
// transaction per round needs one round per transaction, so the cap is the
// window size. A lower cap would abort fetches that were still making valid
// partial progress and leave the endorser block permanently incomplete.
const leiosTxFetchMaxRoundsPerWindow = leiosTxFetchWindowSize

// fetchLeiosEbTxsBatchedUntil fetches all txCount transactions of an endorser
// block in bounded batches. When deadline is non-zero the fetch abandons the attempt
// and returns the contiguous prefix fetched so far (with a deadline error) once
// it elapses, instead of continuing to re-request from a slow-but-alive relay
// that keeps dribbling transactions yet never promptly completes. The check is
// between request rounds — each individual round is bounded by the request context from
// leiosFetchRequestContext, not by a protocol state timeout (leios-fetch
// deliberately has none for Block/BlockTxs) — so an attempt overshoots the
// deadline by at most one round;
// this lets the by-point backfill fail over to another connection rather than
// parking the whole ledger apply loop on one peer. A zero deadline
// disables the bound, preserving the tip-path behavior.
func (o *Ouroboros) fetchLeiosEbTxsBatchedUntil(
	ctx context.Context,
	client leiosBlockTxsRequester,
	point ocommon.Point,
	txCount int,
	manifestRaw []byte,
	deadline time.Time,
) ([]cbor.RawMessage, error) {
	return o.fetchLeiosEbTxsBatchedUntilWithClock(
		ctx,
		client,
		point,
		txCount,
		manifestRaw,
		deadline,
		time.Now,
	)
}

func (o *Ouroboros) fetchLeiosEbTxsBatchedUntilWithClock(
	ctx context.Context,
	client leiosBlockTxsRequester,
	point ocommon.Point,
	txCount int,
	manifestRaw []byte,
	deadline time.Time,
	now func() time.Time,
) ([]cbor.RawMessage, error) {
	var validate func(int, cbor.RawMessage) error
	var references []lcommon.LeiosTransactionReference
	if len(manifestRaw) > 0 {
		var err error
		validate, references, err = leiosEndorserBlockTxValidator(
			manifestRaw,
			txCount,
		)
		if err != nil {
			return nil, err
		}
	}
	return o.fetchLeiosEbTxsBatchedUntilWithValidator(
		ctx,
		client,
		point,
		txCount,
		deadline,
		now,
		references,
		validate,
	)
}

func (o *Ouroboros) fetchLeiosEbTxsBatchedUntilWithValidator(
	ctx context.Context, //nolint:contextcheck // literal-nil fallback
	client leiosBlockTxsRequester,
	point ocommon.Point,
	txCount int,
	deadline time.Time,
	now func() time.Time,
	references []lcommon.LeiosTransactionReference,
	validate func(int, cbor.RawMessage) error,
) ([]cbor.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if client == nil {
		return nil, errors.New("leios-fetch client unavailable")
	}
	if txCount <= 0 {
		return nil, nil
	}
	numWindows := (txCount-1)/leiosTxFetchWindowSize + 1
	if numWindows > leiosTxFetchMaxWindows {
		return nil, fmt.Errorf(
			"leios-fetch tx count %d requires %d bitmap windows, max %d",
			txCount,
			numWindows,
			leiosTxFetchMaxWindows,
		)
	}
	result := make([]cbor.RawMessage, txCount)
	// Resume from whatever this endorser block already holds. The relay
	// diffuses transactions over several seconds, so a fetch near the live tip
	// often ends before the block is whole; the prefix it gathered is retained
	// against the cached block (below) and seeded back here, so a re-offer
	// requests only the still-missing tail instead of re-fetching transactions
	// dingo already has.
	o.seedLeiosPartialTxs(point.Slot, point.Hash, result, validate)
	// Retain whatever this attempt ends up holding, so an attempt that stops
	// short (tail budget, per-attempt deadline, protocol error) leaves the
	// connection free while its progress survives for the next offer. A
	// completing attempt's caller stores the whole set, which clears this.
	defer func() {
		o.retainLeiosPartialTxs(point.Slot, point.Hash, result, validate)
	}()
	// The no-progress guard below guarantees termination (each non-final round
	// places at least one new transaction, and there are txCount of them); this
	// is an absolute backstop against a relay that dribbles already-held txs.
	maxRounds := numWindows * leiosTxFetchMaxRoundsPerWindow
	// tailStall marks when the fetch first stalled (a round served no new
	// transactions). The relay diffuses an endorser block's transactions over
	// several seconds, so the last (partial) window may not be served yet;
	// rather than abort on the first miss, re-request it until the tail-retry
	// budget elapses. Reset on any progress.
	var tailStall time.Time
	for round := 0; ; round++ {
		needed := leiosNeededBitmap(
			result,
			txCount,
			leiosTxFetchWindowsPerRequest,
		)
		if len(references) > 0 {
			var err error
			needed, err = leiosBoundFetchReply(needed, references)
			if err != nil {
				return leiosCollectTxs(result), err
			}
		}
		if len(needed) == 0 {
			break // every transaction fetched
		}
		if err := ctx.Err(); err != nil {
			got := leiosCollectTxs(result)
			return got, fmt.Errorf(
				"leios-fetch attempt cancelled after %d/%d transactions: %w",
				len(got),
				txCount,
				err,
			)
		}
		if !deadline.IsZero() && now().After(deadline) {
			got := leiosCollectTxs(result)
			return got, fmt.Errorf(
				"leios-fetch attempt deadline exceeded after %d/%d transactions",
				len(got),
				txCount,
			)
		}
		if round >= maxRounds {
			return leiosCollectTxs(result), fmt.Errorf(
				"leios-fetch could not complete %d transactions after %d rounds",
				txCount,
				round,
			)
		}
		reqCtx, cancel := leiosFetchRequestContext(ctx, deadline)
		resp, err := client.BlockTxsRequest(reqCtx, point, needed)
		cancel()
		if err != nil {
			return leiosCollectTxs(result), err
		}
		respTxs, ok := resp.(*leiosfetch.MsgBlockTxs)
		if !ok {
			return leiosCollectTxs(result), fmt.Errorf(
				"unexpected leios-fetch BlockTxs response type %T", resp,
			)
		}
		// The reply carries no bitmap: its transactions answer the requested
		// bitmap in ascending index order.
		served := leiosBitmapTxIndices(needed)
		if len(served) != len(respTxs.TxsRaw) {
			return leiosCollectTxs(result), fmt.Errorf(
				"leios-fetch response has %d transactions, requested %d",
				len(respTxs.TxsRaw),
				len(served),
			)
		}
		progress := 0
		for k, raw := range respTxs.TxsRaw {
			idx := served[k]
			if idx >= 0 && idx < txCount && result[idx] == nil {
				if validate != nil {
					if err := validate(idx, raw); err != nil {
						return leiosCollectTxs(result), fmt.Errorf(
							"validate fetched transaction: %w",
							err,
						)
					}
				}
				result[idx] = slices.Clone(raw)
				progress++
			}
		}
		if progress == 0 {
			// No new transactions this round. With no tail-retry budget (e.g.
			// unit tests) abort immediately, preserving prior behavior.
			// Otherwise keep re-requesting the still-diffusing tail until the
			// budget elapses.
			if o.config.LeiosTxFetchTailBudget <= 0 {
				return leiosCollectTxs(result), errors.New(
					"leios-fetch served no new transactions",
				)
			}
			if tailStall.IsZero() {
				tailStall = now()
			} else if now().Sub(tailStall) >= o.config.LeiosTxFetchTailBudget {
				return leiosCollectTxs(result), errors.New(
					"leios-fetch served no new transactions within tail budget",
				)
			}
			timer := time.NewTimer(leiosTxFetchTailPoll)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}
			continue
		}
		tailStall = time.Time{}
	}
	return leiosCollectTxs(result), nil
}

// leiosNeededBitmap returns the still-missing transaction indices grouped into
// up to maxWindows lowest-indexed 64-tx windows, as a leios-fetch request
// bitmap. Selecting the lowest windows first keeps the fetched prefix
// contiguous (so leiosCollectTxs yields the longest usable run as the fetch
// progresses).
func leiosNeededBitmap(
	result []cbor.RawMessage,
	txCount, maxWindows int,
) map[uint16]uint64 {
	numWindows := (txCount-1)/leiosTxFetchWindowSize + 1
	bitmap := make(map[uint16]uint64)
	for w := 0; w < numWindows && len(bitmap) < maxWindows; w++ {
		if mask := leiosWindowNeededMask(result, w, txCount); mask != 0 {
			bitmap[uint16(w)] = mask // #nosec G115 -- w < numWindows <= 1<<16
		}
	}
	return bitmap
}

// Manifest sizes cover the block_transaction bytes, but the reply wraps each
// transaction in tag 24 and a byte string. Reserve the largest CBOR headers
// so the selected prefix fits the protocol ingress limit even at size boundaries.
func leiosBoundFetchReply(
	needed map[uint16]uint64,
	references []lcommon.LeiosTransactionReference,
) (map[uint16]uint64, error) {
	const envelopeBytes = 16
	const transactionWrapperBytes = 11
	remaining := uint64(leiosfetch.MaxBlockTxsMessageBytes - envelopeBytes)
	selected := make(map[uint16]uint64)
	for _, index := range leiosBitmapTxIndices(needed) {
		if index >= len(references) {
			return nil, fmt.Errorf(
				"leios-fetch transaction index %d exceeds manifest",
				index,
			)
		}
		cost := uint64(
			references[index].TransactionSize,
		) + transactionWrapperBytes
		if cost > remaining {
			if len(selected) == 0 {
				return nil, fmt.Errorf(
					"leios-fetch transaction %d cannot fit the reply byte limit",
					index,
				)
			}
			break
		}
		remaining -= cost
		window := uint16(
			index / leiosTxFetchWindowSize,
		) // #nosec G115 -- index came from a uint16 bitmap window
		selected[window] |= uint64(1) << uint(63-index%leiosTxFetchWindowSize)
	}
	return selected, nil
}

// leiosWindowNeededMask returns the bitmap of transaction indices in 64-tx
// window w that are within txCount and not yet present in result.
//
// The bitmap is numbered MSB-first: the transaction at window offset 0 is bit
// 63, offset 1 is bit 62, ..., offset 63 is bit 0. This matches the IOG Leios
// relay (the big-endian reading of CIP-0164's per-chunk 8-octet bitmap). An
// LSB-first mask only round-trips for full (all-64-bit) windows; for a partial
// window of k<64 txs it made the relay serve just max(0, 2k-64) of them (the
// relay read the high bits), so a final window of <=32 txs was never served
// and from-genesis catch-up stalled mid-epoch.
func leiosWindowNeededMask(result []cbor.RawMessage, w, txCount int) uint64 {
	var mask uint64
	base := w * 64
	for off := 0; off < 64 && base+off < txCount; off++ {
		if result[base+off] == nil {
			mask |= 1 << uint(63-off)
		}
	}
	return mask
}

// leiosBitmapTxIndices returns the transaction indices of all set bits across
// the bitmap windows, in ascending index order. Bits are numbered MSB-first to
// match leiosWindowNeededMask: bit 63 is window offset 0, bit 0 is offset 63.
func leiosBitmapTxIndices(bitmaps map[uint16]uint64) []int {
	windows := make([]uint16, 0, len(bitmaps))
	for w := range bitmaps {
		windows = append(windows, w)
	}
	slices.Sort(windows)
	var idx []int
	for _, w := range windows {
		mask := bitmaps[w]
		// Iterate high bit to low so the decoded indices come out ascending,
		// matching the relay serving transactions in ascending index order.
		for bit := 63; bit >= 0; bit-- {
			if mask&(1<<uint(bit)) != 0 {
				idx = append(idx, int(w)*64+(63-bit))
			}
		}
	}
	return idx
}

// leiosCollectTxs returns the contiguous run of fetched transactions from the
// start. A gap (a still-missing transaction) ends the run: endorser blocks are
// only usable when complete and their transactions are positional, so a prefix
// keeps the indices aligned.
func leiosCollectTxs(result []cbor.RawMessage) []cbor.RawMessage {
	out := make([]cbor.RawMessage, 0, len(result))
	for _, r := range result {
		if r == nil {
			break
		}
		out = append(out, r)
	}
	return out
}

// leiosForgedEBOffer builds the LeiosNotify offer for a queued log entry: a
// votes-offer for a locally emitted vote, or a block offer for a forged or
// relayed endorser block. Both go through the gouroboros constructors so the
// message MessageType (and, for a block offer, the EB size) are set. A bare
// struct literal would leave MessageType at its zero value, which the leios-
// notify state machine rejects when the server has agency in the Busy state,
// so the EB would never be offered, fetched, voted on, or certified.
func leiosForgedEBOffer(entry *leiosForgedEBEntry) protocol.Message {
	switch {
	case entry.txOffer != nil:
		return oleiosnotify.NewMsgBlockTxsOffer(*entry.txOffer)
	case entry.announcement != nil:
		return oleiosnotify.NewMsgBlockAnnouncement(
			uint(gdijkstra.EraIdDijkstra),
			cbor.RawMessage(entry.announcement),
		)
	case entry.vote != nil:
		return oleiosnotify.NewMsgVotesOfferPrototype(
			[]lcommon.LeiosPrototypeVote{*entry.vote},
		)
	case entry.point != nil:
		return oleiosnotify.NewMsgBlockOffer(*entry.point, entry.size)
	default:
		return nil
	}
}

// acceptLeiosAnnouncement validates and records one w31 announcement, then
// queues it for diffusion to all connected LeiosNotify peers when it is within
// the w31 relay-age bound. The raw header is retained so the relay preserves
// the producer's signed bytes.
func (o *Ouroboros) acceptLeiosAnnouncement(raw []byte, source string) error {
	return o.acceptLeiosAnnouncementInternal(raw, source, true, nil)
}

func (o *Ouroboros) acceptLeiosAnnouncementInternal(
	raw []byte,
	source string,
	deferVerification bool,
	done <-chan any,
) error {
	return o.acceptLeiosAnnouncementInternalAt(
		raw, source, deferVerification, done, time.Now(),
	)
}

func (o *Ouroboros) acceptLeiosAnnouncementInternalAt(
	raw []byte,
	source string,
	deferVerification bool,
	done <-chan any,
	receivedAt time.Time,
) error {
	err := o.acceptLeiosAnnouncementAt(
		raw, source, deferVerification, done, receivedAt,
	)
	if errors.Is(err, errLeiosAnnouncementInFlight) {
		return nil
	}
	return err
}

// acceptLeiosAnnouncementAt is acceptLeiosAnnouncementInternal with the time
// the header reached this node. receivedAt is reported to the vote manager
// only after the header's cryptography verifies; a deferred header carries
// its first reception time through every retry.
func (o *Ouroboros) acceptLeiosAnnouncementAt(
	raw []byte,
	source string,
	deferVerification bool,
	done <-chan any,
	receivedAt time.Time,
) error {
	if isNilInterface(o.leiosAnnouncementLedger) {
		return fmt.Errorf(
			"%w: cannot accept leios announcement without announcement ledger",
			errLeiosAnnouncementLocalState,
		)
	}
	// raw is the header bytes a LeiosNotify peer put on the wire, decoded on
	// the connection's own goroutine with no recover above it. This is also
	// the first statement to touch peer data here -- no lock is held and
	// nothing shared has been mutated -- so a contained decode panic leaves
	// no half-updated state behind and simply drops the announcement.
	header, err := decodeLeiosAnnouncementHeader(raw)
	if err != nil {
		if cbor.ValidateExact(raw) == nil {
			o.config.Logger.Debug(
				"dropping unsupported opaque leios announcement",
				"component", "network",
				"protocol", "leios-notify",
				"connection_id", source,
				"bytes", len(raw),
			)
			return nil
		}
		return fmt.Errorf("decode ranking-block header: %w", err)
	}
	// Only relay uses the original wire bytes. Duplicate detection and
	// semantic validation use the bare Dijkstra header preserved by
	// DecodeStoreCbor, so era-wrapped and bare encodings of one header agree.
	headerRaw := header.Cbor()
	if len(headerRaw) == 0 {
		return errors.New("decoded ranking-block header has no preserved CBOR")
	}
	ebHash, ebSize, ok := header.LeiosAnnouncement()
	if !ok {
		return errors.New(
			"ranking-block header has no valid endorser-block announcement",
		)
	}
	// The peer's own announcement is what lets its offers for this endorser
	// block through. It counts unless the message itself was found invalid: a
	// header this node could not judge for a local reason (budget, missing
	// ledger state, deferred verification) must not turn the peer's next offer
	// into a disconnect.
	announced := func() {
		o.recordLeiosPeerAnnouncement(
			source, done, header.SlotNumber(), ebHash.Bytes(),
		)
	}
	// A peer announcing behind the immutable tip is unsolicited: anything the
	// ledger needs is fetched by point, and a retry of a local announcement
	// never passes deferVerification.
	if deferVerification && o.leiosBehindImmutableTip(header.SlotNumber()) {
		o.config.Logger.Debug(
			"dropping leios announcement behind the immutable tip",
			"component", "network",
			"protocol", "leios-notify",
			"connection_id", source,
			"slot", header.SlotNumber(),
		)
		return nil
	}
	announcementStart, timeErr := o.leiosAnnouncementLedger.SlotToTime(
		header.SlotNumber(),
	)
	if timeErr != nil {
		announced()
		return fmt.Errorf(
			"%w: read announcement slot time: %w",
			errLeiosAnnouncementLocalState,
			timeErr,
		)
	}
	arrival := receivedAt
	if arrival.IsZero() {
		arrival = time.Now()
	}
	earlyBy := announcementStart.Sub(arrival)
	if earlyBy > leiosAnnouncementClockSkew {
		return fmt.Errorf(
			"%w: slot %d arrived %s before onset (maximum %s)",
			errLeiosAnnouncementExceedsClockSkew,
			header.SlotNumber(),
			earlyBy,
			leiosAnnouncementClockSkew,
		)
	}
	// The onset wait runs before the reservation and the duplicate shortcuts,
	// so a copy that another connection is already validating, or that is
	// already recorded, cannot be authorized ahead of the slot's onset.
	if wait := time.Until(announcementStart); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		if !awaitLeiosAnnouncementOnset(timer.C, done) {
			return fmt.Errorf(
				"%w: connection closed before announcement slot %d onset",
				errLeiosAnnouncementLocalState,
				header.SlotNumber(),
			)
		}
	}
	announcementKey := string(header.Hash().Bytes())
	alreadyKnown, releaseValidation, err := o.reserveLeiosAnnouncementValidation(
		announcementKey,
		ebHash,
		ebSize,
		headerRaw,
		receivedAt,
	)
	if err != nil {
		if alreadyKnown ||
			errors.Is(err, errLeiosAnnouncementValidationBudget) {
			announced()
		}
		return err
	}
	if alreadyKnown {
		announced()
		// The header verified and this copy has the same bytes, so its
		// reception is authenticated. It can be earlier than the time the
		// verified copy reported; the vote manager keeps the earliest time,
		// across the chain discarding the header too
		// (ObserveAnnouncementArrival).
		o.observeLeiosAnnouncementArrival(header, ebHash, receivedAt)
		return nil
	}
	defer releaseValidation()
	age := time.Since(announcementStart)
	if age > leiosNotifyMaxAnnouncementAge {
		return fmt.Errorf("announcement is stale by %s", age)
	}
	staleness, err := o.leiosAnnouncementLedger.ValidateLeiosAnnouncementHeader(
		header,
	)
	if err != nil {
		if ledger.IsHeaderVerificationDeferred(err) {
			announced()
			// Copies that joined this reservation keep their reception with
			// the deferred entry, which a retry reports once it verifies.
			earliest := o.finishLeiosAnnouncementValidation(
				announcementKey, receivedAt,
			)
			if deferVerification {
				o.deferLeiosAnnouncement(header, raw, source, done, earliest)
			} else {
				o.lowerDeferredLeiosReception(header, source, earliest)
			}
		}
		return fmt.Errorf("validate ranking-block header: %w", err)
	}
	if staleness == ledger.LeiosAnnouncementStaleOCIN {
		announced()
		o.config.Logger.Debug(
			"ignoring leios announcement with stale opcert counter",
			"component", "network",
			"protocol", "leios-notify",
			"connection_id", source,
			"slot", header.SlotNumber(),
		)
		return nil
	}
	// Drop announcements that can no longer affect the acceptance window
	// before adding this one. This is deliberately done for local and peer
	// announcements alike; otherwise a long-lived node retains every RB
	// header it has ever seen.
	o.pruneLeiosAnnouncements()
	o.config.Logger.Debug(
		"accepted leios announcement",
		"component", "network",
		"protocol", "leios-notify",
		"connection_id", source,
		"slot", header.SlotNumber(),
		"lateness", age,
	)
	if age > leiosNotifyRelayAnnouncementAge {
		// The announcement is still valid for the receiver, but the w31
		// relay bound prevents an old message from propagating indefinitely.
		err = o.recordLeiosAnnouncement(
			raw,
			headerRaw,
			ebHash,
			ebSize,
			header,
			source,
			false,
		)
	} else {
		err = o.recordLeiosAnnouncement(
			raw,
			headerRaw,
			ebHash,
			ebSize,
			header,
			source,
			true,
		)
	}
	if err == nil {
		announced()
		o.observeLeiosAnnouncementArrival(
			header,
			ebHash,
			o.finishLeiosAnnouncementValidation(
				announcementKey,
				o.earliestDeferredLeiosReception(header, receivedAt),
			),
		)
	}
	return err
}

// awaitLeiosAnnouncementOnset blocks until onset fires and reports true, or
// until done closes and reports false. A nil done is never cancelled. The
// connection is checked again after onset fires: when both are ready the
// select may take either, and an announcement must not be validated and
// recorded for a connection that has closed.
func awaitLeiosAnnouncementOnset(
	onset <-chan time.Time,
	done <-chan any,
) bool {
	select {
	case <-onset:
	case <-done:
		return false
	}
	select {
	case <-done:
		return false
	default:
		return true
	}
}

// observeLeiosAnnouncementArrival tells the vote manager when an accepted
// announcement's ranking-block header reached this node, so the CIP-164
// L_hdr check is timed from that arrival rather than from the later chainsync
// admission of the same header. It must only be called once
// ValidateLeiosAnnouncementHeader has verified the header's cryptography and
// classified its op-cert counter as fresh: that is the same authentication
// the chain requires before a header can arm a vote (chain.AddBlockHeader).
// The vote manager never arms a vote from this call.
func (o *Ouroboros) observeLeiosAnnouncementArrival(
	header *gdijkstra.DijkstraBlockHeader,
	ebHash lcommon.Blake2b256,
	receivedAt time.Time,
) {
	if o.leiosVotes == nil {
		return
	}
	o.leiosVotes.ObserveAnnouncementArrival(
		header.SlotNumber(),
		lcommon.NewBlake2b256(header.Hash().Bytes()),
		ebHash,
		receivedAt,
	)
}

func (o *Ouroboros) deferLeiosAnnouncement(
	header *gdijkstra.DijkstraBlockHeader,
	raw []byte,
	source string,
	done <-chan any,
	receivedAt time.Time,
) {
	key := fmt.Sprintf("%s:%x", source, header.Hash().Bytes())
	o.leiosDeferredMu.Lock()
	defer o.leiosDeferredMu.Unlock()
	if leiosAnnouncementSourceClosed(done) {
		return
	}
	maps.DeleteFunc(
		o.leiosDeferredAnnouncements,
		func(_ string, entry leiosDeferredAnnouncement) bool {
			return leiosAnnouncementSourceClosed(entry.done)
		},
	)
	if o.lowerDeferredLeiosReceptionLocked(key, receivedAt) {
		return
	}
	if len(o.leiosDeferredAnnouncements) >= leiosMaxDeferredAnnouncements {
		return
	}
	fromSource := 0
	for _, announcement := range o.leiosDeferredAnnouncements {
		if announcement.source == source {
			fromSource++
		}
	}
	if fromSource >= leiosMaxDeferredAnnouncementsPerSource {
		return
	}
	o.leiosDeferredAnnouncements[key] = leiosDeferredAnnouncement{
		raw: append([]byte(nil), raw...), source: source, done: done,
		receivedAt: receivedAt,
	}
}

// lowerDeferredLeiosReception lowers the reception time of source's deferred
// copy of header to receivedAt, when that copy is still deferred and was
// received later. It never creates an entry.
func (o *Ouroboros) lowerDeferredLeiosReception(
	header *gdijkstra.DijkstraBlockHeader,
	source string,
	receivedAt time.Time,
) {
	key := fmt.Sprintf("%s:%x", source, header.Hash().Bytes())
	o.leiosDeferredMu.Lock()
	defer o.leiosDeferredMu.Unlock()
	o.lowerDeferredLeiosReceptionLocked(key, receivedAt)
}

// lowerDeferredLeiosReceptionLocked reports whether the deferred entry key
// exists, and lowers its reception time to receivedAt when that is earlier.
// The caller holds leiosDeferredMu.
func (o *Ouroboros) lowerDeferredLeiosReceptionLocked(
	key string,
	receivedAt time.Time,
) bool {
	entry, exists := o.leiosDeferredAnnouncements[key]
	if !exists {
		return false
	}
	if !receivedAt.IsZero() && (entry.receivedAt.IsZero() ||
		receivedAt.Before(entry.receivedAt)) {
		entry.receivedAt = receivedAt
		o.leiosDeferredAnnouncements[key] = entry
	}
	return true
}

// earliestDeferredLeiosReception returns the earliest time this header was
// received: receivedAt, or the stamp of any still-deferred copy of the same
// header (same hash, so the same bytes). It is called only once the header
// has verified, so an unverified copy's stamp is never reported on its own.
func (o *Ouroboros) earliestDeferredLeiosReception(
	header *gdijkstra.DijkstraBlockHeader,
	receivedAt time.Time,
) time.Time {
	suffix := fmt.Sprintf(":%x", header.Hash().Bytes())
	o.leiosDeferredMu.Lock()
	defer o.leiosDeferredMu.Unlock()
	for key, entry := range o.leiosDeferredAnnouncements {
		if strings.HasSuffix(key, suffix) &&
			!entry.receivedAt.IsZero() &&
			entry.receivedAt.Before(receivedAt) {
			receivedAt = entry.receivedAt
		}
	}
	return receivedAt
}

func leiosAnnouncementSourceClosed(done <-chan any) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// dropDeferredLeiosAnnouncements releases the deferral slots held by a
// connection that has closed, so they cannot outlive it and crowd out the
// announcements of later connections.
func (o *Ouroboros) dropDeferredLeiosAnnouncements(source string) {
	o.leiosDeferredMu.Lock()
	defer o.leiosDeferredMu.Unlock()
	maps.DeleteFunc(
		o.leiosDeferredAnnouncements,
		func(_ string, announcement leiosDeferredAnnouncement) bool {
			return announcement.source == source &&
				(announcement.done == nil || leiosAnnouncementSourceClosed(announcement.done))
		},
	)
}

// retryDeferredLeiosAnnouncements retries headers after ledger activity has
// had an opportunity to populate the epoch cache. Deferred headers are never
// relayed before this validation succeeds.
func (o *Ouroboros) retryDeferredLeiosAnnouncements() {
	o.leiosDeferredMu.Lock()
	pending := make(
		map[string]leiosDeferredAnnouncement,
		len(o.leiosDeferredAnnouncements),
	)
	maps.Copy(pending, o.leiosDeferredAnnouncements)
	o.leiosDeferredMu.Unlock()
	for key, announcement := range pending {
		if leiosAnnouncementSourceClosed(announcement.done) {
			o.dropDeferredLeiosAnnouncements(announcement.source)
			continue
		}
		err := o.acceptLeiosAnnouncementAt(
			announcement.raw,
			announcement.source,
			false,
			announcement.done,
			announcement.receivedAt,
		)
		if errors.Is(err, errLeiosAnnouncementInFlight) {
			// Another copy of this header is being validated. It reports the
			// earliest deferred stamp when it verifies, and this entry must
			// be retried if it does not.
			continue
		}
		if err == nil || !ledger.IsHeaderVerificationDeferred(err) {
			o.leiosDeferredMu.Lock()
			if current, ok := o.leiosDeferredAnnouncements[key]; ok &&
				current.done == announcement.done {
				delete(o.leiosDeferredAnnouncements, key)
			}
			o.leiosDeferredMu.Unlock()
		}
	}
}

func (o *Ouroboros) subscribeLeiosAnnouncementRetries() {
	if !o.config.EnableLeios || o.eventBus == nil {
		return
	}
	retry := func(event.Event) {
		o.retryDeferredLeiosAnnouncements()
		o.retryLeiosEndorserBlockValidations()
	}
	o.subscribeTracked(chain.ChainUpdateEventType, retry)
	o.subscribeTracked(event.EpochTransitionEventType, retry)
	// Losing this notification can strand a closure that preceded admission.
	o.subscribeTrackedLossless(
		event.LeiosVotingRoundChangedEventType, retry,
	)
	// An endorser block validates once its announcing block is the applied
	// ledger tip, which these triggers can precede. The ledger notifies
	// through LedgerStateConfig.LeiosAnnouncementAtTip after that apply
	// commits, and the node routes it to RetryLeiosEndorserBlockValidations.
}

// pruneLeiosAnnouncements bounds announcement deduplication state to the
// same ten-minute window used by acceptLeiosAnnouncement. The size index is
// rebuilt from the retained announcements so an old EB cannot keep its size
// invariant alive after its announcements expire.
func (o *Ouroboros) pruneLeiosAnnouncements() {
	if isNilInterface(o.leiosAnnouncementLedger) {
		return
	}
	now := time.Now()
	o.leiosAnnouncementsMu.Lock()
	defer o.leiosAnnouncementsMu.Unlock()
	for key, announcement := range o.leiosAnnouncements {
		start, err := o.leiosAnnouncementLedger.SlotToTime(announcement.slot)
		if err != nil || now.Sub(start) > leiosNotifyMaxAnnouncementAge {
			delete(o.leiosAnnouncements, key)
		}
	}
	o.leiosMu.Lock()
	for point, pending := range o.leiosRelayPendingAnnouncements {
		kept := pending[:0]
		for _, announcement := range pending {
			if _, valid := o.leiosAnnouncements[announcement.key]; valid {
				kept = append(kept, announcement)
			}
		}
		clear(pending[len(kept):])
		if len(kept) == 0 {
			delete(o.leiosRelayPendingAnnouncements, point)
		} else {
			o.leiosRelayPendingAnnouncements[point] = kept
		}
	}
	o.leiosMu.Unlock()
	o.leiosAnnouncementSizes = make(
		map[string]uint64,
		len(o.leiosAnnouncements),
	)
	o.leiosAnnouncementSlots = make(
		map[string]map[uint64]struct{},
		len(o.leiosAnnouncements),
	)
	o.leiosAnnouncementElections = make(map[string]map[string]struct{})
	for key, announcement := range o.leiosAnnouncements {
		ebKey := string(announcement.ebHash.Bytes())
		o.leiosAnnouncementSizes[ebKey] = announcement.ebSize
		slots := o.leiosAnnouncementSlots[ebKey]
		if slots == nil {
			slots = make(map[uint64]struct{})
			o.leiosAnnouncementSlots[ebKey] = slots
		}
		slots[announcement.slot] = struct{}{}
		election := o.leiosAnnouncementElections[announcement.electionKey]
		if election == nil {
			election = make(map[string]struct{})
			o.leiosAnnouncementElections[announcement.electionKey] = election
		}
		election[key] = struct{}{}
	}
}

// recordLeiosAnnouncement performs the consistency checks shared by local
// announcements and peer announcements, and optionally queues a valid
// announcement for relay. A recorded announcement is authoritative for its
// endorser block's slot, so it also reconciles any endorser block cached before
// it arrived: a relay can store the block before its announcement reaches
// it, so the cached entry routinely carries an as-yet-unverified
// peer-supplied slot.
func (o *Ouroboros) recordLeiosAnnouncement(
	raw []byte,
	headerRaw []byte,
	ebHash lcommon.Blake2b256,
	ebSize uint64,
	header *gdijkstra.DijkstraBlockHeader,
	source string,
	relay bool,
) error {
	// leiosAnnouncementsMu is held across both the record and the
	// reconciliation below, not just the record: bindLeiosEndorserBlockSlot
	// runs at most once per distinct announcement (a re-announcement of an
	// already-recorded header returns nil without re-binding), so if a
	// concurrent storeLeiosEndorserBlock could observe "not yet announced"
	// after this record commits but reconcile before this call reaches it,
	// the resulting entry would never be verified by anything. Holding the
	// lock across both closes that window; storeLeiosEndorserBlock takes the
	// same lock (announcementsMu before leiosMu) across its own check and
	// insertion for the same reason.
	// The persistent lookup runs before the lock: a blob read can be slow and
	// must not stall every other announcement and endorser block store. It
	// also reloads a persisted block into the cache, so the checks under the
	// lock read memory only. A block evicted between the two is re-resolved
	// after the unlock if the header had to wait for it.
	persistedData, persisted := o.lookupLeiosEndorserBlock(
		header.SlotNumber(),
		ebHash.Bytes(),
	)
	o.leiosAnnouncementsMu.Lock()
	var err error
	if data, ok := o.cachedLeiosEndorserBlockManifest(
		header.SlotNumber(),
		ebHash.Bytes(),
	); ok {
		err = validateLeiosEndorserBlockBinding(header, data)
	} else if persisted {
		err = validateLeiosEndorserBlockBinding(header, persistedData)
	}
	if err == nil {
		err = o.recordLeiosAnnouncementLocked(
			raw,
			headerRaw,
			ebHash,
			ebSize,
			header,
			source,
			relay,
		)
	}
	// bindLeiosEndorserBlockSlot's reconciliation runs while
	// leiosAnnouncementsMu is still held, for the atomicity reasons above; its
	// returned publish step runs only after the unlock below, so vote,
	// pipeline, and persistence handlers never run under a mutex shared by
	// every concurrent announcement.
	var publish func()
	if err == nil {
		publish = o.bindCachedLeiosEndorserBlockSlot(
			ebHash.Bytes(),
			header.SlotNumber(),
			headerRaw, raw,
		)
	}
	o.leiosAnnouncementsMu.Unlock()
	if publish != nil {
		publish()
	}
	if err == nil {
		o.replayLeiosPendingOffers(
			ocommon.NewPoint(header.SlotNumber(), ebHash.Bytes()),
		)
	}
	if err == nil && relay && persisted &&
		o.leiosRelayAnnouncementPending(
			header.SlotNumber(),
			ebHash.Bytes(),
			string(header.Hash().Bytes()),
		) {
		// The block was persisted but left the cache before the header was
		// parked; reloading it publishes the parked header.
		o.lookupLeiosEndorserBlock(header.SlotNumber(), ebHash.Bytes())
	}
	return err
}

// cachedLeiosEndorserBlockManifest returns a live cache entry that holds a
// manifest. It never touches the blob store.
func (o *Ouroboros) cachedLeiosEndorserBlockManifest(
	slot uint64,
	hash []byte,
) (*leiosEndorserBlockData, bool) {
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	data := o.leiosEndorserBlocks[leiosBlockKey(slot, hash)]
	if data == nil || data.expired(time.Now()) || !data.hasManifest() {
		return nil, false
	}
	return data, true
}

// leiosRelayAnnouncementPending reports whether the header announcementKey is
// parked waiting for the manifest of (slot, hash).
func (o *Ouroboros) leiosRelayAnnouncementPending(
	slot uint64,
	hash []byte,
	announcementKey string,
) bool {
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	for _, pending := range o.leiosRelayPendingAnnouncements[leiosBlockKey(slot, hash)] {
		if pending.key == announcementKey {
			return true
		}
	}
	return false
}

// recordLeiosAnnouncementLocked is recordLeiosAnnouncement's implementation.
// The caller must hold leiosAnnouncementsMu.
func (o *Ouroboros) recordLeiosAnnouncementLocked(
	raw []byte,
	headerRaw []byte,
	ebHash lcommon.Blake2b256,
	ebSize uint64,
	header *gdijkstra.DijkstraBlockHeader,
	_ string,
	relay bool,
) error {
	key := string(header.Hash().Bytes())
	if o.leiosAnnouncements == nil {
		o.leiosAnnouncements = make(map[string]leiosAnnouncement)
	}
	if o.leiosAnnouncementSizes == nil {
		o.leiosAnnouncementSizes = make(map[string]uint64)
	}
	if o.leiosAnnouncementSlots == nil {
		o.leiosAnnouncementSlots = make(map[string]map[uint64]struct{})
	}
	if o.leiosAnnouncementElections == nil {
		o.leiosAnnouncementElections = make(map[string]map[string]struct{})
	}
	ebKey := string(ebHash.Bytes())
	if previousSize, exists := o.leiosAnnouncementSizes[ebKey]; exists &&
		previousSize != ebSize {
		return errors.New(
			"announcement size is inconsistent with a previously observed endorser block",
		)
	}
	// Unlike ebSize (a property of the content-addressed bytes the hash
	// commits to, so always identical across every legitimate occurrence),
	// the slot is extrinsic: the manifest is content-addressed, so the same
	// hash can be a live, independently required occurrence at more than one
	// slot at once (two elections producing an identical transaction-
	// reference set). There is nothing to reject here -- a second live
	// announcement of the same hash at a different slot is added to the set
	// below rather than compared against a single scalar.
	slot := header.SlotNumber()
	if previous, exists := o.leiosAnnouncements[key]; exists {
		if previous.ebHash != ebHash || previous.ebSize != ebSize ||
			string(previous.headerRaw) != string(headerRaw) {
			return errors.New(
				"announcement is inconsistent with a previously observed ranking block",
			)
		}
		return nil
	}
	// Timing the slot can fail; do it before any admission state changes so a
	// failed record can be retried.
	var deferredExpiry time.Time
	if relay && !isNilInterface(o.leiosAnnouncementLedger) {
		start, err := o.leiosAnnouncementLedger.SlotToTime(slot)
		if err != nil {
			return err
		}
		deferredExpiry = start.Add(leiosNotifyRelayAnnouncementAge)
	}
	issuer := header.IssuerVkey()
	// An election belongs to its slot and issuer, not the relaying peer.
	// Changing connections must not reset its distinct-announcement budget.
	electionKey := fmt.Sprintf("%d:%x", slot, issuer)
	electionAnnouncements := o.leiosAnnouncementElections[electionKey]
	if electionAnnouncements == nil {
		electionAnnouncements = make(map[string]struct{})
		o.leiosAnnouncementElections[electionKey] = electionAnnouncements
	}
	if len(electionAnnouncements) >= 2 {
		return errors.New(
			"announcement is the third distinct message for a previously observed election",
		)
	}
	electionAnnouncements[key] = struct{}{}
	o.leiosAnnouncements[key] = leiosAnnouncement{
		raw:         append([]byte(nil), raw...),
		headerRaw:   append([]byte(nil), headerRaw...),
		ebHash:      ebHash,
		ebSize:      ebSize,
		slot:        slot,
		electionKey: electionKey,
	}
	o.leiosAnnouncementSizes[ebKey] = ebSize
	slots := o.leiosAnnouncementSlots[ebKey]
	if slots == nil {
		slots = make(map[uint64]struct{})
		o.leiosAnnouncementSlots[ebKey] = slots
	}
	slots[slot] = struct{}{}
	if relay {
		if cached, available := o.cachedLeiosEndorserBlockManifest(
			slot,
			ebHash.Bytes(),
		); !available || !o.leiosRelayContentReady(cached) {
			o.leiosMu.Lock()
			if o.leiosRelayPendingAnnouncements == nil {
				o.leiosRelayPendingAnnouncements = make(
					map[string][]leiosPendingRelayAnnouncement,
				)
			}
			pointKey := leiosBlockKey(slot, ebHash.Bytes())
			o.leiosRelayPendingAnnouncements[pointKey] = append(
				o.leiosRelayPendingAnnouncements[pointKey],
				leiosPendingRelayAnnouncement{
					key:       key,
					raw:       o.leiosAnnouncements[key].raw,
					expiresAt: deferredExpiry,
				},
			)
			// A persistent reload can populate the cache while the lookup above
			// misses. Recheck under the cache lock before parking the header.
			if current := o.leiosEndorserBlocks[pointKey]; current != nil &&
				o.leiosRelayContentReady(current) {
				o.publishPendingLeiosRelayAnnouncementsLocked(pointKey)
			}
			o.leiosMu.Unlock()
			return nil
		}
		// A forged endorser block is offered only now, behind the header
		// that announces it, in the same log append so a peer registering
		// concurrently cannot receive the offers without the header.
		offers := o.takeForgedEndorserBlockOffersLocked(slot, ebHash.Bytes())
		entries := make([]leiosForgedEBEntry, 0, 1+len(offers))
		entries = append(
			entries,
			leiosForgedEBEntry{
				announcement: append([]byte(nil), raw...),
				expiresAt:    deferredExpiry,
			},
		)
		entries = append(entries, offers...)
		o.leiosEBLog.append(entries...)
	}
	return nil
}

// leiosAnnouncementBindsSlotLocked reports whether a previously observed,
// still-live ranking-block announcement vouches for ebHash at exactly slot.
// It lets a leios-fetch offer or store be bound to a point its own
// announcement actually vouched for, rather than trusting whatever point the
// offering connection supplies. It is a membership check, not
// a single-scalar comparison, because the manifest is content-addressed: the
// same hash can be a live, independently required occurrence at more than
// one slot at once, so the presence of a *different* live slot for this hash
// says nothing about whether this one is bound. The
// caller must hold leiosAnnouncementsMu: every caller already needs it held
// across a wider check-then-act sequence (storeLeiosEndorserBlock's
// announcement check through its cache insertion; recordLeiosAnnouncement's
// record through its reconciliation), so this has no separate
// lock-acquiring wrapper.
func (o *Ouroboros) leiosAnnouncementBindsSlotLocked(
	ebHash []byte,
	slot uint64,
) bool {
	slots := o.leiosAnnouncementSlots[string(ebHash)]
	if _, ok := slots[slot]; !ok {
		return false
	}
	// leiosAnnouncementSlots is only actively pruned when pruneLeiosAnnouncements
	// runs, and that runs solely as a side effect of a new announcement being
	// accepted -- so an idle node retains a stale binding well past the
	// leiosNotifyMaxAnnouncementAge window this same check enforces
	// elsewhere. Treating an expired binding as still authoritative would
	// reject a later offer or announcement for the same hash as a conflict
	// forever, instead of just leaving it unverified like a hash with no
	// binding at all. Entries recorded without a ledger
	// wired (unit tests) never expire, matching pruneLeiosAnnouncements' own
	// no-op when the ledger is absent.
	if !isNilInterface(o.leiosAnnouncementLedger) {
		start, err := o.leiosAnnouncementLedger.SlotToTime(slot)
		if err != nil || time.Since(start) > leiosNotifyMaxAnnouncementAge {
			return false
		}
	}
	return true
}

// leiosAnnouncementHeaderLocked returns the bare preserved Dijkstra header
// that binds one endorser-block occurrence. The caller holds
// leiosAnnouncementsMu.
func (o *Ouroboros) leiosAnnouncementHeaderLocked(
	ebHash []byte,
	slot uint64,
) []byte {
	for _, announcement := range o.leiosAnnouncements {
		if announcement.slot == slot &&
			slices.Equal(announcement.ebHash.Bytes(), ebHash) {
			return slices.Clone(announcement.headerRaw)
		}
	}
	return nil
}

func (o *Ouroboros) leiosAnnouncementWireLocked(
	hash []byte,
	slot uint64,
) []byte {
	for _, announcement := range o.leiosAnnouncements {
		if announcement.slot == slot &&
			slices.Equal(announcement.ebHash.Bytes(), hash) {
			return slices.Clone(announcement.raw)
		}
	}
	return nil
}

// EnqueueLeiosBlockAnnouncement validates and queues a locally forged
// ranking-block header for LeiosNotify diffusion.
func (o *Ouroboros) EnqueueLeiosBlockAnnouncement(raw []byte) {
	err := o.acceptLeiosAnnouncement(raw, leiosLocalAnnouncementSource)
	if err != nil {
		o.config.Logger.Debug(
			"suppressing local leios announcement",
			"error",
			err,
		)
	}
}

// leiosRelayContentReady reports whether data may be offered downstream: its
// transactions are all present and its content needs no write. A header
// released earlier prompts the receiver to request the closure, so an entry
// that would not survive a restart is held back until a write succeeds.
func (o *Ouroboros) leiosRelayContentReady(
	data *leiosEndorserBlockData,
) bool {
	return data.completeTxCache() && !o.leiosEndorserBlockNeedsWrite(data)
}

// dispatchLeiosDurabilityRetry retries the write of a cached endorser block
// off the offering handler, deduped across connections by the manifest claim.
func (o *Ouroboros) dispatchLeiosDurabilityRetry(
	connectionID ouroboros.ConnectionId,
	connKey string,
	point ocommon.Point,
) error {
	guard, admitted := o.reserveLeiosFetch(connectionID)
	if guard == nil {
		return errors.New("missing leios fetch guard")
	}
	if !admitted {
		return nil
	}
	manifestKey := leiosBlockKey(point.Slot, point.Hash)
	claim := &leiosManifestFetchClaim{done: make(chan struct{})}
	if _, loaded := o.leiosManifestFetchInProgress.LoadOrStore(
		manifestKey, claim,
	); loaded {
		o.releaseLeiosFetch(guard)
		return nil
	}
	o.dispatchLeiosFetchReserved(guard, func() {
		defer o.finishLeiosManifestFetch(manifestKey, claim)
		data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		if !ok {
			return
		}
		//nolint:contextcheck // Persistence is node-owned and must outlive this peer request.
		if err := o.ensureLeiosEndorserBlockDurable(data); err != nil {
			o.config.Logger.Debug(
				"failed to persist cached leios EB on manifest offer",
				"error", err,
				"connection_id", connKey,
				"slot", point.Slot,
			)
		}
	})
	return nil
}

// The caller holds leiosMu, and recordLeiosAnnouncementLocked also holds
// leiosAnnouncementsMu, which is ordered before leiosMu, so this never takes
// that mutex.
func (o *Ouroboros) publishPendingLeiosRelayAnnouncementsLocked(
	key string,
	uncached ...*leiosEndorserBlockData,
) {
	current := o.leiosEndorserBlocks[key]
	if len(uncached) > 0 {
		current = uncached[0]
	}
	if current == nil || !o.leiosRelayContentReady(current) {
		return
	}
	for _, announcement := range o.leiosRelayPendingAnnouncements[key] {
		if !announcement.expiresAt.IsZero() &&
			!time.Now().Before(announcement.expiresAt) {
			continue
		}
		o.leiosEBLog.append(
			leiosForgedEBEntry{
				announcement: announcement.raw,
				expiresAt:    announcement.expiresAt,
			},
		)
	}
	delete(o.leiosRelayPendingAnnouncements, key)
}

func (o *Ouroboros) leiosnotifyServerRequestNext(
	ctx oleiosnotify.CallbackContext,
) (protocol.Message, error) {
	if ctx.Server == nil {
		return nil, nil
	}
	connKey := leiosConnectionIdString(ctx.ConnectionId)
	// Protocol completion waits for this callback to return. The owning
	// connection can close before connmanager publishes it, so observe its
	// independent lifecycle channel.
	done := ctx.ConnectionDoneChan
	protocolDone := ctx.Server.DoneChan()
	defer func() {
		select {
		case <-ctx.ConnectionDoneChan:
			o.RemoveLeiosNotifyConnectionOwner(ctx.ConnectionId, ctx.Server)
		default:
		}
	}()

	// If the connection is already closing, return without touching the
	// cursor map. This prevents re-registering a stale cursor after
	// removeConn has already run (which would block future log pruning).
	select {
	case <-done:
		return nil, nil
	case <-protocolDone:
		return nil, nil
	default:
	}
	o.observeLeiosNotifyConnectionOwner(ctx)

	for {
		entry, wakeCh := o.leiosEBLog.nextWhileConnected(
			connKey,
			ctx.Server,
			ctx.ConnectionDoneChan,
		)
		if entry != nil {
			if entry.deliveryError != nil {
				return nil, entry.deliveryError
			}
			// A peer whose immutable tip is this node's disconnects on an
			// offer below it, so such an offer is dropped rather than sent.
			// The tip never moves back, so it is never retried. An unknown
			// tip drops nothing.
			if offered := entry.offeredEndorserBlockSlot(); offered != nil {
				if immutable, known := o.leiosPeerPruneSlot(); known &&
					*offered < immutable {
					o.leiosEBLog.discardReservation(connKey, ctx.Server)
					continue
				}
			}
			point := entry.dependencyPoint
			if point == nil && len(entry.dependencyHeader) > 0 {
				point = entry.point
				if point == nil {
					point = entry.txOffer
				}
			}
			if point != nil {
				data, available := o.lookupLeiosEndorserBlock(
					point.Slot,
					point.Hash,
				)
				if !available || !data.completeTxCache() {
					o.leiosEBLog.discardReservation(connKey, ctx.Server)
					continue
				}
			}
			select {
			case <-done:
				return nil, nil
			case <-protocolDone:
				return nil, errors.New("leios-notify protocol closed")
			default:
			}
			if !o.leiosEBLog.ownsReservation(connKey, ctx.Server) {
				// The entry was evicted, or expired, before it was sent.
				o.leiosEBLog.discardReservation(connKey, ctx.Server)
				continue
			}
			if entry.vote != nil {
				return oleiosnotify.NewMsgVotesOfferPrototype(append(
					[]lcommon.LeiosPrototypeVote{*entry.vote},
					o.leiosEBLog.reserveFollowingVotes(connKey, ctx.Server)...,
				)), nil
			}
			if msg := leiosForgedEBOffer(entry); msg != nil {
				return msg, nil
			}
		}
		select {
		case <-wakeCh:
			// new EB appended — re-check
		case <-done:
			return nil, nil
		case <-protocolDone:
			return nil, errors.New("leios-notify protocol closed")
		}
	}
}

func (o *Ouroboros) observeLeiosNotifyConnectionOwner(
	ctx oleiosnotify.CallbackContext,
) {
	if ctx.Server == nil || ctx.ConnectionDoneChan == nil {
		return
	}
	o.leiosNotifyObserversMu.Lock()
	if o.leiosNotifyObservers == nil {
		o.leiosNotifyObservers = make(map[*oleiosnotify.Server]struct{})
	}
	if _, exists := o.leiosNotifyObservers[ctx.Server]; exists {
		o.leiosNotifyObserversMu.Unlock()
		return
	}
	o.leiosNotifyObservers[ctx.Server] = struct{}{}
	o.leiosNotifyObserversMu.Unlock()

	go func() {
		select {
		case <-ctx.ConnectionDoneChan:
		case <-ctx.Server.DoneChan():
		}
		o.RemoveLeiosNotifyConnectionOwner(ctx.ConnectionId, ctx.Server)
		o.leiosNotifyObserversMu.Lock()
		delete(o.leiosNotifyObservers, ctx.Server)
		o.leiosNotifyObserversMu.Unlock()
	}()
}

// RemoveLeiosNotifyConnectionOwner removes only the cursor owned by conn.
func (o *Ouroboros) RemoveLeiosNotifyConnectionOwner(
	connId ouroboros.ConnectionId,
	owner *oleiosnotify.Server,
) {
	if o.leiosEBLog != nil {
		o.leiosEBLog.removeConnOwned(leiosConnectionIdString(connId), owner)
	}
}

// EnqueueLeiosPrototypeVote queues a locally emitted vote for diffusion to
// every registered peer over the LeiosNotify stream used by the reference
// implementation. The vote is not sent at or after relayUntil; zero sets no
// such limit.
func (o *Ouroboros) EnqueueLeiosPrototypeVote(
	vote lcommon.LeiosPrototypeVote,
	relayUntil time.Time,
) {
	o.enqueueLeiosPrototypeVote(vote, "", relayUntil)
}

// EnqueueLeiosPrototypeVoteFromPeer queues a newly accepted peer vote for
// diffusion to every registered LeiosNotify peer except the connection that
// supplied it. relayUntil is as for EnqueueLeiosPrototypeVote.
func (o *Ouroboros) EnqueueLeiosPrototypeVoteFromPeer(
	vote lcommon.LeiosPrototypeVote,
	originConnKey string,
	relayUntil time.Time,
) {
	o.enqueueLeiosPrototypeVote(vote, originConnKey, relayUntil)
}

// enqueueLeiosPrototypeVote queues a vote until leiosNotifyRelayVoteAge from
// now or relayUntil, whichever comes first, and drops it if that has passed.
// The queue time alone does not bound a vote that was already late.
func (o *Ouroboros) enqueueLeiosPrototypeVote(
	vote lcommon.LeiosPrototypeVote,
	excludeConnKey string,
	relayUntil time.Time,
) {
	now := time.Now()
	expiresAt := now.Add(leiosNotifyRelayVoteAge)
	if !relayUntil.IsZero() && relayUntil.Before(expiresAt) {
		expiresAt = relayUntil
	}
	if !now.Before(expiresAt) {
		return
	}
	o.leiosVoteEnqueueCount.Add(1)
	copyVote := vote
	copyVote.VoteSignature = slices.Clone(vote.VoteSignature)
	o.leiosEBLog.append(leiosForgedEBEntry{
		vote:           &copyVote,
		excludeConnKey: excludeConnKey,
		expiresAt:      expiresAt,
	})
}

// LeiosVoteEnqueueCount reports how many local or peer-originated votes have
// been enqueued for diffusion. A queue-depth check on the underlying log
// doesn't work for this: with no peer connections registered
// (leiosForgedEBLog.pruneLocked
// treats every entry as immediately prunable when no cursor holds it), an
// entry is pruned again within the same append call that added it. This
// counter is unaffected by that pruning, so it can actually distinguish
// "one call per emitted vote" from "one call per accumulated stale
// EventBus subscription" -- see node_leios_test.go's
// repeated-live-lifecycle-cycle regression.
func (o *Ouroboros) LeiosVoteEnqueueCount() uint64 {
	return o.leiosVoteEnqueueCount.Load()
}
