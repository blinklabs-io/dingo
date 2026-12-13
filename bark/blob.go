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

package bark

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	archivev1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/archive"
	archiveconnect "github.com/blinklabs-io/bark/proto/v1alpha1/archive/archivev1alpha1connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/httpuseragent"
	"github.com/blinklabs-io/dingo/internal/netguard"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// archiveFetchTimeout bounds a single archive round-trip (signed-URL request
// plus the follow-up download). Used by both GetBlock and the iterator's
// per-item expired-history resolution.
const archiveFetchTimeout = 20 * time.Second

// defaultMaxArchiveBlockSize caps archive download responses to guard against
// memory exhaustion from a malicious or misconfigured archive service when no
// protocol-derived limit is available.
// 128 KiB covers the current Cardano max block body size (~90 KiB) plus
// header/CBOR overhead while keeping malicious archive responses small.
const defaultMaxArchiveBlockSize = 128 * 1024

// validateArchiveURL rejects download URLs that could enable SSRF, credential
// leakage, or TLS-downgrade attacks.
func validateArchiveURL(
	rawURL string,
	allowedOrigins map[string]struct{},
) error {
	origin, err := archiveDownloadOrigin(rawURL)
	if err != nil {
		return err
	}
	if _, ok := allowedOrigins[origin]; !ok {
		return fmt.Errorf("URL origin %q is not allowed", origin)
	}
	return nil
}

func archiveDownloadOrigin(rawURL string) (string, error) {
	origin, scheme, err := normalizeArchiveOrigin(rawURL)
	if err != nil {
		return "", err
	}
	if scheme != "https" {
		return "", fmt.Errorf("URL must use HTTPS, got scheme %q", scheme)
	}
	return origin, nil
}

func normalizeArchiveOrigin(rawURL string) (string, string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		// The *url.Error quotes rawURL, which may carry credentials.
		return "", "", errors.New("invalid URL")
	}
	if u.User != nil {
		return "", "", errors.New("URL must not contain embedded credentials")
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		// A schemeless "user:secret@host" entry parses its username as
		// the scheme, so the parsed scheme is not echoed.
		return "", "", errors.New("URL must use HTTP or HTTPS")
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "" {
		return "", "", errors.New("URL must include a host")
	}
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil || portNumber == 0 {
		// With an unescaped '/' in a password the "port" is part of it.
		return "", "", errors.New("URL has invalid port")
	}
	port = strconv.FormatUint(portNumber, 10)
	return u.Scheme + "://" + net.JoinHostPort(host, port), u.Scheme, nil
}

func archiveDownloadOrigins(
	baseURL string,
	allowlist []string,
) (map[string]struct{}, error) {
	origins := map[string]struct{}{}
	base, err := url.Parse(baseURL)
	if err != nil {
		return nil, errors.New("invalid bark base URL")
	}
	base.User = nil
	if base.Scheme == "http" {
		base.Scheme = "https"
	}
	baseOrigin, _, err := normalizeArchiveOrigin(base.String())
	if err != nil {
		return nil, fmt.Errorf("invalid bark base URL: %w", err)
	}
	origins[baseOrigin] = struct{}{}
	for i, value := range allowlist {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if !strings.Contains(value, "://") {
			value = "https://" + value
		}
		origin, err := archiveDownloadOrigin(value)
		if err != nil {
			return nil, archiveOriginEntryError(i, value, err)
		}
		origins[origin] = struct{}{}
	}
	return origins, nil
}

// archiveOriginEntryError names a rejected allowlist entry by position. The
// error is printed when startup fails and the entry may hold credentials, so
// scheme and host are added only when the entry has no '@' and its scheme is
// HTTP(S): without an '@' there is no userinfo for the parser to misplace
// into the host, and a schemeless "user:secret@host" would otherwise parse
// its username as the scheme. Anything else is reported by index and the
// cause, which never echoes the entry.
func archiveOriginEntryError(i int, value string, cause error) error {
	parsed, err := url.Parse(value)
	if err != nil || strings.Contains(value, "@") ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Host == "" {
		return fmt.Errorf(
			"invalid archive download origin at index %d: %w",
			i,
			cause,
		)
	}
	return fmt.Errorf(
		"invalid archive download origin at index %d (%s://%s): %w",
		i,
		parsed.Scheme,
		parsed.Host,
		cause,
	)
}

type archiveDialer struct {
	dial         netguard.DialContextFunc
	lookup       netguard.LookupIPAddrFunc
	allowPrivate bool
}

func (d archiveDialer) DialContext(
	ctx context.Context,
	network string,
	address string,
) (net.Conn, error) {
	if d.allowPrivate {
		return d.dial(ctx, network, address)
	}
	return netguard.DialContext(ctx, network, address, d.dial, d.lookup)
}

func archiveDownloadHTTPClient(
	client *http.Client,
	allowedOrigins map[string]struct{},
	allowPrivate bool,
	dial netguard.DialContextFunc,
	lookup netguard.LookupIPAddrFunc,
) *http.Client {
	secured := barkDestinationHTTPClient(
		client,
		allowPrivate,
		dial,
		lookup,
	)
	previousRedirectPolicy := client.CheckRedirect
	secured.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("bark: too many archive redirects")
		}
		if previousRedirectPolicy != nil {
			if err := previousRedirectPolicy(req, via); err != nil {
				return err
			}
		}
		if err := validateArchiveURL(req.URL.String(), allowedOrigins); err != nil {
			return fmt.Errorf("bark: unsafe archive redirect: %w", err)
		}
		return nil
	}
	return secured
}

func barkServiceHTTPClient(
	client *http.Client,
	baseURL string,
	allowPrivate bool,
	dial netguard.DialContextFunc,
	lookup netguard.LookupIPAddrFunc,
) (*http.Client, error) {
	allowedOrigin, _, err := normalizeArchiveOrigin(baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid bark base URL: %w", err)
	}
	secured := barkDestinationHTTPClient(
		client,
		allowPrivate,
		dial,
		lookup,
	)
	previousRedirectPolicy := client.CheckRedirect
	secured.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("bark: too many service redirects")
		}
		if previousRedirectPolicy != nil {
			if err := previousRedirectPolicy(req, via); err != nil {
				return err
			}
		}
		if req.URL.User != nil {
			return errors.New(
				"bark: unsafe Bark service redirect: URL must not contain embedded credentials",
			)
		}
		origin, _, err := normalizeArchiveOrigin(req.URL.String())
		if err != nil {
			return fmt.Errorf("bark: unsafe Bark service redirect: %w", err)
		}
		if origin != allowedOrigin {
			return fmt.Errorf(
				"bark: unsafe Bark service redirect: origin %q is not configured origin %q",
				origin,
				allowedOrigin,
			)
		}
		return nil
	}
	return secured, nil
}

func barkDestinationHTTPClient(
	client *http.Client,
	allowPrivate bool,
	dial netguard.DialContextFunc,
	lookup netguard.LookupIPAddrFunc,
) *http.Client {
	secured := *client

	baseTransport := client.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}
	transport, ok := baseTransport.(*http.Transport)
	if !ok {
		transport, ok = http.DefaultTransport.(*http.Transport)
		if !ok {
			transport = &http.Transport{}
		}
	}
	securedTransport := transport.Clone()
	if dial == nil {
		dial = (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext
	}
	if lookup == nil {
		lookup = net.DefaultResolver.LookupIPAddr
	}
	// The proxy stays disabled even when private addresses are allowed: a
	// proxy would dial the origin itself, bypassing the dialer entirely.
	securedTransport.Proxy = nil
	securedTransport.DialContext = archiveDialer{
		dial: dial, lookup: lookup, allowPrivate: allowPrivate,
	}.DialContext
	securedTransport.Dial = nil    //nolint:staticcheck
	securedTransport.DialTLS = nil //nolint:staticcheck
	securedTransport.DialTLSContext = nil
	secured.Transport = securedTransport
	return &secured
}

type BlobStoreBarkConfig struct {
	BaseUrl                   string
	HTTPClient                *http.Client
	BlockDownloadAllowedHosts []string
	// BlockDownloadAllowPrivateAddresses permits the Bark service and block
	// downloads to use private, loopback, and other special-use addresses,
	// such as an archive and S3-compatible store on a private network. Origin,
	// HTTPS download, redirect, and proxy restrictions still apply. Defaults
	// to false.
	BlockDownloadAllowPrivateAddresses bool
	// MaxBlockSize reports the largest block, in bytes, an archive download may
	// carry. It is read on every download, so a limit that follows the live
	// protocol parameters stays current. A nil func, or a zero result, selects
	// the default cap.
	MaxBlockSize func() uint64
	// HeaderHashEncoding reports the Dijkstra header identity of the chain, so
	// an archive block is hashed the way the chain identifies it. A nil func
	// selects the current body-and-signature identity.
	HeaderHashEncoding func() lcommon.DijkstraHeaderHashEncoding
	dialContext        netguard.DialContextFunc
	lookupIPAddr       netguard.LookupIPAddrFunc
}

type BlobStoreBark struct {
	config               BlobStoreBarkConfig
	archiveClient        archiveconnect.ArchiveServiceClient
	httpClient           *http.Client
	blockDownloadOrigins map[string]struct{}
	upstream             blob.BlobStore
}

// Unwrap returns the store this one reads through to, so callers that need the
// underlying store can look past the archive layer.
func (b *BlobStoreBark) Unwrap() blob.BlobStore { return b.upstream }

func NewBarkBlobStore(
	config BlobStoreBarkConfig,
	upstream blob.BlobStore,
) (*BlobStoreBark, error) {
	if upstream == nil {
		return nil, errors.New("bark: upstream blob store is required")
	}

	allowedOrigins, err := archiveDownloadOrigins(
		config.BaseUrl,
		config.BlockDownloadAllowedHosts,
	)
	if err != nil {
		return nil, err
	}
	baseHTTPClient := config.HTTPClient
	if baseHTTPClient == nil {
		baseHTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	archiveServiceHTTPClient, err := barkServiceHTTPClient(
		baseHTTPClient,
		config.BaseUrl,
		config.BlockDownloadAllowPrivateAddresses,
		config.dialContext,
		config.lookupIPAddr,
	)
	if err != nil {
		return nil, err
	}
	downloadHTTPClient := archiveDownloadHTTPClient(
		baseHTTPClient,
		allowedOrigins,
		config.BlockDownloadAllowPrivateAddresses,
		config.dialContext,
		config.lookupIPAddr,
	)
	return &BlobStoreBark{
		config: config,
		archiveClient: archiveconnect.NewArchiveServiceClient(
			archiveServiceHTTPClient,
			config.BaseUrl,
			connect.WithReadMaxBytes(archiveClientMaxResponseBody),
		),
		httpClient:           downloadHTTPClient,
		blockDownloadOrigins: allowedOrigins,
		upstream:             upstream,
	}, nil
}

// archiveClientMaxResponseBody bounds each message read from a remote Bark
// archive service, which this node does not control.
const archiveClientMaxResponseBody = 1 << 20

// headerHashEncoding returns the chain's Dijkstra header identity.
func (b *BlobStoreBark) headerHashEncoding() lcommon.DijkstraHeaderHashEncoding {
	if b.config.HeaderHashEncoding != nil {
		return b.config.HeaderHashEncoding()
	}
	return lcommon.DijkstraHeaderHashBodyAndSignature
}

// maxBlockSize returns the largest archive download to accept.
func (b *BlobStoreBark) maxBlockSize() int64 {
	if b.config.MaxBlockSize != nil {
		if limit := b.config.MaxBlockSize(); limit > 0 &&
			limit <= math.MaxInt64-1 {
			return int64(limit)
		}
	}
	return defaultMaxArchiveBlockSize
}

func (b *BlobStoreBark) Close() error {
	return b.upstream.Close()
}

func (b *BlobStoreBark) DiskSize() (int64, error) {
	return b.upstream.DiskSize()
}

func (b *BlobStoreBark) Sync() error {
	return b.upstream.Sync()
}

func (b *BlobStoreBark) NewTransaction(b2 bool) types.Txn {
	return b.upstream.NewTransaction(b2)
}

func (b *BlobStoreBark) Get(txn types.Txn, key []byte) ([]byte, error) {
	return b.upstream.Get(txn, key)
}

type contextBlobGetter interface {
	GetContext(context.Context, types.Txn, []byte) ([]byte, error)
}

type contextLimitedBlobGetter interface {
	GetContextLimited(
		context.Context,
		types.Txn,
		[]byte,
		int64,
	) ([]byte, error)
}

// GetContext forwards a cancellable key read to the wrapped store.
//
//nolint:contextcheck // optional store interface receives caller context
func (b *BlobStoreBark) GetContext(
	ctx context.Context,
	txn types.Txn,
	key []byte,
) ([]byte, error) {
	if getter, ok := b.upstream.(contextBlobGetter); ok {
		return getter.GetContext(ctx, txn, key)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, err := b.upstream.Get(txn, key)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return value, nil
}

// GetContextLimited forwards a cancellable, bounded key read to the wrapped
// store. Bark archive fallback applies only to block bodies, never index or
// metadata keys.
//
//nolint:contextcheck // optional store interface receives caller context
func (b *BlobStoreBark) GetContextLimited(
	ctx context.Context,
	txn types.Txn,
	key []byte,
	maxBytes int64,
) ([]byte, error) {
	if maxBytes < 0 {
		return nil, fmt.Errorf("invalid maximum blob size %d", maxBytes)
	}
	if getter, ok := b.upstream.(contextLimitedBlobGetter); ok {
		return getter.GetContextLimited(ctx, txn, key, maxBytes)
	}
	value, err := b.GetContext(ctx, txn, key)
	if err != nil {
		return nil, err
	}
	if int64(len(value)) > maxBytes {
		return nil, fmt.Errorf(
			"%w of %d bytes", types.ErrBlobTooLarge, maxBytes,
		)
	}
	return value, nil
}

func (b *BlobStoreBark) Set(txn types.Txn, key, val []byte) error {
	return b.upstream.Set(txn, key, val)
}

func (b *BlobStoreBark) Delete(txn types.Txn, key []byte) error {
	return b.upstream.Delete(txn, key)
}

func (b *BlobStoreBark) NewIterator(
	txn types.Txn,
	opts types.BlobIteratorOptions,
) types.BlobIterator {
	return &barkIterator{
		upstream: b.upstream.NewIterator(txn, opts),
		store:    b,
	}
}

// barkIterator wraps an upstream blob iterator so that values returned via
// Item().ValueCopy() transparently resolve expired history from the archive.
// Expiry markers only appear at "bp"+slot+hash keys; values at any other key
// (bi/bh, bp_metadata, …) pass through unchanged, so wrapping is zero-cost
// for non-block-CBOR iterations.
type barkIterator struct {
	upstream types.BlobIterator
	store    *BlobStoreBark
}

func (it *barkIterator) Rewind() { it.upstream.Rewind() }

func (it *barkIterator) Seek(
	prefix []byte,
) {
	it.upstream.Seek(prefix)
}

func (it *barkIterator) Valid() bool { return it.upstream.Valid() }

func (it *barkIterator) ValidForPrefix(
	p []byte,
) bool {
	return it.upstream.ValidForPrefix(p)
}
func (it *barkIterator) Next()  { it.upstream.Next() }
func (it *barkIterator) Close() { it.upstream.Close() }

func (it *barkIterator) Err() error { return it.upstream.Err() }

func (it *barkIterator) Item() types.BlobItem {
	upstreamItem := it.upstream.Item()
	if upstreamItem == nil {
		return nil
	}
	return &barkItem{upstream: upstreamItem, store: it.store}
}

// barkItem wraps an upstream blob item. Key() passes through. ValueCopy()
// catches the typed *types.HistoryExpiredError surfaced by the upstream
// plugin's iterator and resolves the block via the archive using the
// (slot, hash) carried by the error — keeping the wrapper transparent to
// callers without coupling it to any blob-key format.
type barkItem struct {
	upstream types.BlobItem
	store    *BlobStoreBark
}

func (i *barkItem) Key() []byte { return i.upstream.Key() }

func (i *barkItem) ValueCopy(dst []byte) ([]byte, error) {
	val, err := i.upstream.ValueCopy(dst)
	if err == nil {
		return val, nil
	}
	var historyErr *types.HistoryExpiredError
	if !errors.As(err, &historyErr) {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(
		context.Background(), archiveFetchTimeout,
	)
	defer cancel()
	cbor, _, fetchErr := i.store.fetchBlockFromArchive(
		ctx, historyErr.Slot, historyErr.Hash,
	)
	if fetchErr != nil {
		return nil, fmt.Errorf(
			"bark iterator: resolving expired history at slot=%d: %w",
			historyErr.Slot, fetchErr,
		)
	}
	return cbor, nil
}

// RawValueCopy returns the value as stored when the upstream item can, so a
// caller classifying a promoted block reads its marker rather than its body.
// Otherwise, or when the raw read fails, it reads like ValueCopy, which still
// resolves expired history from the archive.
func (i *barkItem) RawValueCopy(dst []byte) ([]byte, error) {
	if raw, ok := i.upstream.(types.RawValueItem); ok {
		if val, err := raw.RawValueCopy(dst); err == nil {
			return val, nil
		}
	}
	return i.ValueCopy(dst)
}

func (b *BlobStoreBark) SetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
	cbor []byte,
	id uint64,
	blockType uint,
	height uint64,
	prevHash []byte,
) error {
	return b.upstream.SetBlock(
		txn, slot, hash, cbor, id, blockType, height, prevHash)
}

func (b *BlobStoreBark) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	// Always consult the upstream first so we can pick up the local
	// BlockMetadata (most importantly the block ID, which the chain
	// iterator's BlockByIndex path depends on). Upstream reports
	// ErrHistoryExpired for locally expired blocks while still returning
	// the metadata it kept around for exactly this purpose. Fall through
	// to the archive on ErrBlobKeyNotFound too: blocks expired before the
	// marker-preserving fix (or never indexed locally, e.g. snapshot bootstrap)
	// have no bp entry, but the archive can still serve them.
	upstreamCbor, upstreamMeta, err := b.upstream.GetBlock(txn, slot, hash)
	if err == nil {
		return upstreamCbor, upstreamMeta, nil
	}
	if !errors.Is(err, types.ErrHistoryExpired) &&
		!errors.Is(err, types.ErrBlobKeyNotFound) {
		return nil, types.BlockMetadata{}, err
	}

	ctx, cancel := context.WithTimeout(
		context.Background(), archiveFetchTimeout,
	)
	defer cancel()
	archiveCbor, archiveMeta, archErr := b.fetchBlockFromArchive(
		ctx,
		slot,
		hash,
	)
	if archErr != nil {
		return nil, types.BlockMetadata{}, archErr
	}
	// Prefer the local metadata for ID (the archive does not know our
	// local block IDs), and fill Type/Height/PrevHash from the archive
	// result when upstream returned a zero metadata struct alongside the
	// expired-history error. Those fields are derived from the decoded,
	// hash-verified block rather than from the archive's own claims.
	merged := upstreamMeta
	if merged.Type == 0 {
		merged.Type = archiveMeta.Type
	}
	if merged.Height == 0 {
		merged.Height = archiveMeta.Height
	}
	if len(merged.PrevHash) == 0 {
		merged.PrevHash = archiveMeta.PrevHash
	}
	return archiveCbor, merged, nil
}

// RemainingTxnEntries forwards the upstream store's transaction budget.
// Transactions come from upstream unchanged, so its bound is the one a
// caller staging a bulk delete has to respect; a wrapper that swallowed the
// question would leave that caller staging without one.
func (b *BlobStoreBark) RemainingTxnEntries(
	txn types.Txn,
	entryBytes int,
) (int, bool) {
	budget, ok := b.upstream.(blob.TxnBudget)
	if !ok {
		return 0, false
	}
	return budget.RemainingTxnEntries(txn, entryBytes)
}

// ReclaimSpace forwards to the upstream store, where the local data lives.
func (b *BlobStoreBark) ReclaimSpace() error {
	if r, ok := b.upstream.(blob.SpaceReclaimer); ok {
		return r.ReclaimSpace()
	}
	return nil
}

// DetectsWriteConflicts forwards the upstream transaction capability.
func (b *BlobStoreBark) DetectsWriteConflicts() bool {
	detector, ok := b.upstream.(blob.WriteConflictDetector)
	return ok && detector.DetectsWriteConflicts()
}

// GetBlockLocal bypasses Bark's archive fallback. Nested wrappers are
// unwrapped through the same optional interface.
func (b *BlobStoreBark) GetBlockLocal(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	if reader, ok := b.upstream.(blob.LocalBlockReader); ok {
		return reader.GetBlockLocal(txn, slot, hash)
	}
	return b.upstream.GetBlock(txn, slot, hash)
}

// archiveReportedMissing reports whether notFound answers the reference
// this node actually asked for. FetchBlock echoes an unresolved reference
// back carrying the identifiers the caller supplied, and this client always
// supplies both slot and hash, so the answer for this request carries both
// too. Anything else describes a different block and is not evidence that
// this one is absent. The hash is compared case-insensitively because the
// field is hex text echoed verbatim.
func archiveReportedMissing(
	notFound []*archivev1alpha1.BlockRef,
	slot uint64,
	hash []byte,
) bool {
	wantHash := hex.EncodeToString(hash)
	for _, ref := range notFound {
		if ref == nil || ref.Slot == nil || ref.Hash == nil {
			continue
		}
		if ref.GetSlot() != slot {
			continue
		}
		if strings.EqualFold(ref.GetHash(), wantHash) {
			return true
		}
	}
	return false
}

// fetchBlockFromArchive resolves a (slot, hash) block via the bark archive
// service: requests a signed URL, downloads the CBOR, and returns it along
// with the metadata carried in the archive response.
func (b *BlobStoreBark) fetchBlockFromArchive(
	ctx context.Context,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	fetchReq := connect.NewRequest(
		&archivev1alpha1.FetchBlockRequest{
			Blocks: []*archivev1alpha1.BlockRef{
				{
					Slot: new(slot),
					Hash: new(hex.EncodeToString(hash)),
				},
			},
		},
	)
	fetchReq.Header().Set("User-Agent", httpuseragent.Default())
	resp, err := b.archiveClient.FetchBlock(ctx, fetchReq)
	if err != nil {
		return nil, types.BlockMetadata{},
			fmt.Errorf(
				"failed getting signed url from bark archive service: %w",
				err,
			)
	}

	blocks := resp.Msg.GetBlocks()
	if len(blocks) != 1 {
		// The archive reports a block it does not hold under not_found and
		// still answers the rest of the batch, so an empty blocks list
		// carrying the not_found entry for this reference is a missing
		// block rather than a broken archive. Report it the way a local
		// blob store reports one.
		//
		// The entry has to be the one that was asked for. A returned block
		// is re-verified against (slot, hash) by verifyArchiveBlock, but
		// nothing re-verifies an absence, so an archive echoing some other
		// reference would otherwise have this node record the requested
		// block as missing on the strength of an answer about a different
		// block.
		if len(blocks) == 0 &&
			archiveReportedMissing(resp.Msg.GetNotFound(), slot, hash) {
			return nil, types.BlockMetadata{},
				fmt.Errorf(
					"bark: archive has no block at slot %d: %w",
					slot,
					types.ErrBlobKeyNotFound,
				)
		}
		return nil, types.BlockMetadata{},
			fmt.Errorf("expected 1 block, got %d", len(blocks))
	}

	block := blocks[0]

	if err := validateArchiveURL(block.GetUrl(), b.blockDownloadOrigins); err != nil {
		return nil, types.BlockMetadata{},
			fmt.Errorf("bark: archive returned unsafe download URL: %w", err)
	}

	blockReq, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		block.GetUrl(),
		nil,
	)
	if err != nil {
		return nil, types.BlockMetadata{},
			fmt.Errorf("failed creating request for bark supplied url: %w", err)
	}
	httpuseragent.Set(blockReq)
	blockResp, err := b.httpClient.Do(blockReq) //nolint:gosec
	if err != nil {
		return nil, types.BlockMetadata{},
			fmt.Errorf(
				"failed downloading block from bark supplied url: %w",
				err,
			)
	}
	if blockResp == nil {
		return nil, types.BlockMetadata{},
			errors.New("bark supplied url returned nil response")
	}
	defer blockResp.Body.Close()

	if blockResp.StatusCode != http.StatusOK {
		return nil, types.BlockMetadata{},
			fmt.Errorf("bark supplied url returned non-ok: %d",
				blockResp.StatusCode)
	}

	limit := b.maxBlockSize()
	blockBody, err := io.ReadAll(io.LimitReader(blockResp.Body, limit+1))
	if err != nil {
		return nil, types.BlockMetadata{},
			fmt.Errorf("failed reading block body: %w", err)
	}
	if int64(len(blockBody)) > limit {
		return nil, types.BlockMetadata{},
			fmt.Errorf("bark: archive response exceeds %d-byte limit", limit)
	}

	archivePrevHash, err := hex.DecodeString(block.GetMeta().GetPrevHash())
	if err != nil {
		return nil, types.BlockMetadata{},
			fmt.Errorf("failed decoding previous hash: %w", err)
	}

	blockType := block.GetMeta().GetType()
	if blockType < 0 {
		return nil, types.BlockMetadata{},
			fmt.Errorf("invalid block type: %d", blockType)
	}

	decoded, err := verifyArchiveBlock(
		uint(blockType), blockBody, slot, hash, b.headerHashEncoding(),
	)
	if err != nil {
		return nil, types.BlockMetadata{}, err
	}
	// The claimed type is the era the bytes were just decoded and hashed under.
	// It is not re-derived from the header: the protocol major a header
	// announces is its producer's hard-fork readiness, which runs ahead of the
	// era at a boundary, so gledger.DetermineBlockType classifies a genuine
	// block there as another era or as none. A claim that does not match the
	// bytes fails decode, the body-hash check, or the hash check in
	// verifyArchiveBlock; a layout-compatible adjacent era decodes the same
	// bytes to the same hash, so the bytes are still the requested block and
	// only the recorded type follows the claim, the residual
	// internal/blockverify.Hash also accepts.
	era := uint(blockType)
	meta, err := archiveBlockMetadata(
		decoded, era, block.GetBlock().GetHeight(), archivePrevHash,
	)
	if err != nil {
		return nil, types.BlockMetadata{}, err
	}

	return blockBody, meta, nil
}

// Errors reported when an archive response fails local verification. They are
// distinct from transport failures on purpose: a transport error is worth
// retrying, whereas these mean the archive served something that is not the
// block that was asked for, and its answers cannot be trusted as chain data.
var (
	// ErrArchiveBlockUndecodable reports an archive response body that does
	// not decode as a block of the type the archive claimed.
	ErrArchiveBlockUndecodable = errors.New(
		"bark: archive block could not be decoded",
	)
	// ErrArchiveBlockHashMismatch reports a decoded block whose computed
	// hash is not the hash that was requested.
	ErrArchiveBlockHashMismatch = errors.New(
		"bark: archive block hash does not match the requested hash",
	)
	// ErrArchiveBlockSlotMismatch reports a decoded block that does not sit
	// at the slot that was requested.
	ErrArchiveBlockSlotMismatch = errors.New(
		"bark: archive block slot does not match the requested slot",
	)
	// ErrArchiveMetadataMismatch reports archive-supplied metadata that
	// contradicts the contents of the verified block it accompanied.
	ErrArchiveMetadataMismatch = errors.New(
		"bark: archive metadata contradicts the block",
	)
)

// verifyArchiveBlock establishes locally that the bytes the archive returned
// really are the block that was requested. Bark chooses both the download URL
// and the response body, so it can only be trusted to store blocks, not to
// identify them: consensus-relevant identity is re-derived here before any
// caller sees the data.
//
// The block type carried in the archive response is a decode hint only. A
// wrong type fails to decode or yields a different block hash, and both are
// rejected below; a layout-compatible adjacent era decodes the same bytes to
// the same hash. Either way it cannot be used to smuggle in substitute bytes. Decoding runs with validation enabled, so a block whose
// header is genuine but whose body was swapped fails the body-hash check.
func verifyArchiveBlock(
	blockType uint,
	body []byte,
	slot uint64,
	hash []byte,
	headerHash lcommon.DijkstraHeaderHashEncoding,
) (gledger.Block, error) {
	decoded, err := models.DecodeBlockCbor(
		blockType, body, models.VerifyConfigForHeaderHash(headerHash),
	)
	if err != nil {
		return nil, fmt.Errorf(
			"%w: slot %d, type %d: %w",
			ErrArchiveBlockUndecodable, slot, blockType, err,
		)
	}
	decodedHash := decoded.Hash()
	if !bytes.Equal(decodedHash[:], hash) {
		return nil, fmt.Errorf(
			"%w: got %x, requested %x",
			ErrArchiveBlockHashMismatch, decodedHash[:], hash,
		)
	}
	if decoded.SlotNumber() != slot {
		return nil, fmt.Errorf(
			"%w: block %x is at slot %d, requested slot %d",
			ErrArchiveBlockSlotMismatch,
			decodedHash[:], decoded.SlotNumber(), slot,
		)
	}
	return decoded, nil
}

// archiveBlockMetadata derives block metadata from the verified block rather
// than from what the archive claimed alongside it, and rejects archive-supplied
// values that contradict the block. The bytes are already hash-verified by this
// point, so a disagreement means the archive is misreporting; failing is more
// useful than silently preferring the decoded value and carrying on.
//
// Zero-valued archive fields are treated as absent rather than as a conflict:
// the archive is not required to populate them.
func archiveBlockMetadata(
	decoded gledger.Block,
	era uint,
	archiveHeight uint64,
	archivePrevHash []byte,
) (types.BlockMetadata, error) {
	height := decoded.BlockNumber()
	if archiveHeight != 0 && archiveHeight != height {
		return types.BlockMetadata{}, fmt.Errorf(
			"%w: reported height %d, block height %d",
			ErrArchiveMetadataMismatch, archiveHeight, height,
		)
	}
	prevHash := decoded.PrevHash()
	if len(archivePrevHash) > 0 && !bytes.Equal(archivePrevHash, prevHash[:]) {
		return types.BlockMetadata{}, fmt.Errorf(
			"%w: reported previous hash %x, block previous hash %x",
			ErrArchiveMetadataMismatch, archivePrevHash, prevHash[:],
		)
	}
	return types.BlockMetadata{
		Type:     era,
		Height:   height,
		PrevHash: prevHash[:],
	}, nil
}

func (b *BlobStoreBark) DeleteBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
	id uint64,
) error {
	return b.upstream.DeleteBlock(txn, slot, hash, id)
}

func (b *BlobStoreBark) TombstoneBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) error {
	return b.upstream.TombstoneBlock(txn, slot, hash)
}

func (b *BlobStoreBark) GetBlockURL(
	ctx context.Context,
	txn types.Txn,
	point ocommon.Point,
) (types.SignedURL, types.BlockMetadata, error) {
	return b.upstream.GetBlockURL(ctx, txn, point)
}

func (b *BlobStoreBark) SetUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
	cbor []byte,
) error {
	return b.upstream.SetUtxo(txn, txId, outputIdx, cbor)
}

func (b *BlobStoreBark) GetUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
) ([]byte, error) {
	return b.upstream.GetUtxo(txn, txId, outputIdx)
}

func (b *BlobStoreBark) DeleteUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
) error {
	return b.upstream.DeleteUtxo(txn, txId, outputIdx)
}

func (b *BlobStoreBark) SetTx(
	txn types.Txn,
	txHash []byte,
	offsetData []byte,
) error {
	return b.upstream.SetTx(txn, txHash, offsetData)
}

func (b *BlobStoreBark) GetTx(txn types.Txn, txHash []byte) ([]byte, error) {
	return b.upstream.GetTx(txn, txHash)
}

func (b *BlobStoreBark) DeleteTx(txn types.Txn, txHash []byte) error {
	return b.upstream.DeleteTx(txn, txHash)
}
