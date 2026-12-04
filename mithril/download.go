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

package mithril

import (
	"archive/tar"
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/internal/httpuseragent"
	"github.com/klauspost/compress/zstd"
)

// DownloadProgress reports download progress to a callback.
type DownloadProgress struct {
	BytesDownloaded int64
	TotalBytes      int64
	Percent         float64
	BytesPerSecond  float64
	// Artifact identifies the artifact whose progress is being reported.
	// It is populated by the bootstrap orchestration layer so concurrent
	// downloads can be distinguished by callers consuming one callback.
	Artifact string
	// SnapshotHash identifies the Mithril snapshot or Cardano database
	// artifact that owns the download.
	SnapshotHash string
	// ArtifactsCompleted and ArtifactsTotal are populated for aggregate
	// progress, such as the v2 immutable archive worker pool.
	ArtifactsCompleted uint64
	ArtifactsTotal     uint64
}

// ProgressFunc is a callback invoked periodically during download
// to report progress.
type ProgressFunc func(DownloadProgress)

// withProgressContext labels progress emitted by a nested download. A
// single BootstrapConfig.OnProgress callback is shared by the v2 ancillary
// and immutable download paths, which may run concurrently.
func withProgressContext(
	onProgress ProgressFunc,
	artifact string,
	snapshotHash string,
) ProgressFunc {
	if onProgress == nil {
		return nil
	}
	return func(p DownloadProgress) {
		p.Artifact = artifact
		p.SnapshotHash = snapshotHash
		onProgress(p)
	}
}

const (
	// DefaultMaxDownloadBytes bounds each compressed archive, including any
	// resumed prefix, when the caller sets no limit. v2 objects have tighter
	// built-in limits.
	DefaultMaxDownloadBytes int64 = 512 << 30

	defaultDownloadIdleTimeout = 2 * time.Minute
	defaultDownloadIdleRetries = 12

	defaultTransientRetryMaxAttempts = 10
	defaultTransientRetryBaseDelay   = 500 * time.Millisecond
	defaultTransientRetryMaxDelay    = 30 * time.Second
)

var (
	// ErrDownloadTooLarge identifies a configured or expected size limit.
	// It is terminal: retrying cannot increase the permitted file size.
	ErrDownloadTooLarge = errors.New("download size limit exceeded")

	errDownloadIdleTimeout = errors.New("download idle timeout")
	// errDownloadTransient is wrapped into errors returned by
	// downloadSnapshotOnce for HTTP 429 and HTTP 5xx responses so that
	// DownloadSnapshot can identify them as retryable.
	errDownloadTransient = errors.New("transient download error")
)

type countingReader struct {
	reader io.Reader
	read   atomic.Int64
}

func (cr *countingReader) Read(p []byte) (int, error) {
	n, err := cr.reader.Read(p)
	cr.read.Add(int64(n))
	return n, err
}

// DownloadConfig holds configuration for downloading a snapshot
// archive.
type DownloadConfig struct {
	// URL is the download URL for the snapshot archive.
	URL string
	// DestDir is the directory where the archive will be saved.
	DestDir string
	// destRoot binds a kept archive download to an already-vetted directory.
	destRoot *os.Root
	// Filename is the name of the downloaded file. If empty, a
	// default name is generated from the snapshot digest.
	Filename string
	// ExpectedSize is the expected file size in bytes. When > 0,
	// the downloaded file size is verified after download. A
	// mismatch returns an error.
	ExpectedSize int64
	// MaxBytes bounds the complete downloaded file, including resumed bytes,
	// even when ExpectedSize or Content-Length is absent. Zero selects
	// DefaultMaxDownloadBytes; negative values are invalid. This is a
	// per-object bound, not an aggregate bootstrap or transfer-byte budget.
	MaxBytes int64
	// Logger is used for logging download progress.
	Logger *slog.Logger
	// OnProgress is called periodically with download progress.
	OnProgress ProgressFunc
	// IdleTimeout is the maximum time to wait for response headers
	// or body bytes before retrying. If zero, a conservative default
	// is used. If negative, idle detection is disabled.
	IdleTimeout time.Duration
	// MaxIdleRetries is the number of consecutive retry attempts
	// after idle timeouts that make no additional download progress.
	// If zero, a conservative default is used.
	MaxIdleRetries int
	// MaxTransientRetries is the maximum number of retry attempts for
	// transient network errors (TLS handshake failures, connection
	// resets, unexpected EOF, HTTP 429, HTTP 5xx). If zero, a
	// conservative default is used. If negative, transient retries
	// are disabled.
	MaxTransientRetries int
	// spaceBudget preserves the bootstrap filesystem's free-space reserve
	// across concurrent artifact downloads. Standalone downloads create one
	// after opening DestDir.
	spaceBudget *downloadSpaceBudget
	// wrapStagingFile, when non-nil, wraps every write to the staging file
	// beneath the free-space budget. Tests use it to inject filesystem
	// write errors such as ENOSPC.
	wrapStagingFile func(io.Writer) io.Writer
	// afterPartialInspect, when non-nil, runs between inspecting the
	// destination and opening it as the resume prefix. Tests use it to
	// change the destination inside that window.
	afterPartialInspect func()
	// HTTPClient, when non-nil, is reused for the download instead of
	// constructing a fresh client per call. Callers that fetch many
	// files (the v2 immutable pool) pass one shared keep-alive client so
	// connections are pooled across files. Unless AllowInsecureHTTP is set,
	// custom transports are cloned and restricted before use. When nil, a
	// per-call client with keep-alives disabled is used.
	HTTPClient *http.Client
	// AllowInsecureHTTP permits URL to use plain HTTP or resolve to a
	// local/private address. By default, Validate rejects either; this is an
	// explicit escape hatch for local development and tests (e.g. against an
	// httptest server) and should not be set in production.
	AllowInsecureHTTP bool
	// idleWatchdogs, when non-nil, replaces the wall-clock watchdog that
	// decides a transfer has gone idle. It is unexported so only this
	// package's own tests can supply one: they need idleness to occur at a
	// chosen point in the byte stream, because a wall-clock bound short
	// enough to keep a test fast is also short enough for a loaded machine
	// to trip on its own, and one that is safely long makes every run wait
	// for it. Production leaves this nil and gets newIdleTimer.
	idleWatchdogs func(time.Duration, func()) idleWatchdog
}

// Validate checks DownloadConfig values before use.
func (cfg DownloadConfig) Validate() error {
	if cfg.MaxBytes < 0 {
		return errors.New("download config MaxBytes must be >= 0")
	}
	if cfg.ExpectedSize > cfg.maxBytes() {
		return fmt.Errorf("%w: expected size %d exceeds maximum %d bytes",
			ErrDownloadTooLarge, cfg.ExpectedSize, cfg.maxBytes())
	}
	if cfg.MaxIdleRetries < 0 {
		return fmt.Errorf(
			"download config MaxIdleRetries must be >= 0, got %d",
			cfg.MaxIdleRetries,
		)
	}
	if cfg.URL != "" {
		if err := requireSecureURL(cfg.URL, "download URL", cfg.AllowInsecureHTTP); err != nil {
			return err
		}
	}
	return nil
}

func (cfg DownloadConfig) maxBytes() int64 {
	if cfg.MaxBytes > 0 {
		return cfg.MaxBytes
	}
	return DefaultMaxDownloadBytes
}

func (cfg DownloadConfig) sizeLimit() int64 {
	limit := cfg.maxBytes()
	if cfg.ExpectedSize > 0 && cfg.ExpectedSize < limit {
		limit = cfg.ExpectedSize
	}
	return limit
}

func (cfg DownloadConfig) sizeLimitError() error {
	if cfg.ExpectedSize > 0 && cfg.ExpectedSize <= cfg.maxBytes() {
		return fmt.Errorf(
			"%w: download response exceeds expected size %d bytes",
			ErrDownloadTooLarge,
			cfg.ExpectedSize,
		)
	}
	return fmt.Errorf("%w: download response exceeds maximum %d bytes",
		ErrDownloadTooLarge, cfg.maxBytes())
}

// idleWatchdog bounds the time a download may spend making no progress.
// A download arms one while it waits for response headers and re-arms one
// around every body read; an armed watchdog that expires cancels the
// download so the retry loop can resume from the bytes already on disk.
// A watchdog is armed by its constructor.
type idleWatchdog interface {
	// Reset abandons any running idle period and starts a new one.
	Reset()
	// Stop abandons any running idle period without starting another. It
	// returns only once a callback that was already firing has returned.
	Stop()
}

// newIdleWatchdog builds the watchdog enforcing this download's idle
// timeout, or nil when idle detection is disabled.
func (cfg DownloadConfig) newIdleWatchdog(onIdle func()) idleWatchdog {
	timeout := cfg.idleTimeout()
	if timeout <= 0 {
		return nil
	}
	if cfg.idleWatchdogs != nil {
		return cfg.idleWatchdogs(timeout, onIdle)
	}
	return newIdleTimer(timeout, onIdle)
}

type idleTimeoutReader struct {
	reader   io.Reader
	watchdog idleWatchdog
}

func newIdleTimeoutReader(
	reader io.Reader,
	watchdog idleWatchdog,
) *idleTimeoutReader {
	return &idleTimeoutReader{
		reader:   reader,
		watchdog: watchdog,
	}
}

func (r *idleTimeoutReader) Read(p []byte) (int, error) {
	if r.watchdog != nil {
		r.watchdog.Reset()
		defer r.watchdog.Stop()
	}
	return r.reader.Read(p)
}

func (r *idleTimeoutReader) Stop() {
	if r.watchdog != nil {
		r.watchdog.Stop()
	}
}

type idleTimer struct {
	timeout time.Duration
	onIdle  func()

	mu      sync.Mutex
	current *idleTimerRun
}

type idleTimerRun struct {
	timer *time.Timer
	done  chan struct{}
	once  sync.Once
}

func newIdleTimer(timeout time.Duration, onIdle func()) *idleTimer {
	if timeout <= 0 {
		return nil
	}
	timer := &idleTimer{
		timeout: timeout,
		onIdle:  onIdle,
	}
	timer.Reset()
	return timer
}

func (t *idleTimer) Reset() {
	if t == nil {
		return
	}
	t.stopCurrent()
	t.mu.Lock()
	t.current = newIdleTimerRun(t.timeout, t.onIdle)
	t.mu.Unlock()
}

func (t *idleTimer) Stop() {
	if t == nil {
		return
	}
	t.stopCurrent()
}

func (t *idleTimer) stopCurrent() {
	t.mu.Lock()
	current := t.current
	t.current = nil
	t.mu.Unlock()
	if current != nil {
		current.stopAndWait()
	}
}

func newIdleTimerRun(timeout time.Duration, onIdle func()) *idleTimerRun {
	run := &idleTimerRun{done: make(chan struct{})}
	run.timer = time.AfterFunc(timeout, func() {
		defer run.closeDone()
		onIdle()
	})
	return run
}

func (r *idleTimerRun) stopAndWait() {
	if r.timer.Stop() {
		r.closeDone()
	}
	<-r.done
}

func (r *idleTimerRun) closeDone() {
	r.once.Do(func() {
		close(r.done)
	})
}

func (cfg DownloadConfig) idleTimeout() time.Duration {
	switch {
	case cfg.IdleTimeout < 0:
		return 0
	case cfg.IdleTimeout > 0:
		return cfg.IdleTimeout
	default:
		return defaultDownloadIdleTimeout
	}
}

func (cfg DownloadConfig) maxIdleRetries() int {
	if cfg.MaxIdleRetries > 0 {
		return cfg.MaxIdleRetries
	}
	return defaultDownloadIdleRetries
}

func (cfg DownloadConfig) maxTransientRetries() int {
	if cfg.MaxTransientRetries < 0 {
		return 0 // disabled
	}
	if cfg.MaxTransientRetries > 0 {
		return cfg.MaxTransientRetries
	}
	return defaultTransientRetryMaxAttempts
}

// isTransientDownloadError reports whether err is a transient network
// or server error that is safe to retry: net.Error timeouts (which
// cover TLS handshake timeouts), unexpected EOF during body read,
// connection reset by peer, and HTTP 429/5xx (wrapped as
// errDownloadTransient by downloadSnapshotOnce).
func isTransientDownloadError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errDownloadTransient) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	// Connection reset by peer — check via the syscall errno so that
	// wrapped errors (url.Error → net.OpError → os.SyscallError → errno)
	// are still detected without relying on string matching.
	var errno syscall.Errno
	return errors.As(err, &errno) && errno == syscall.ECONNRESET
}

// transientRetryDelay returns the backoff duration for the given
// retry attempt (0-indexed). It uses exponential backoff capped at
// defaultTransientRetryMaxDelay with ±25% jitter.
func transientRetryDelay(attempt int) time.Duration {
	shift := min(attempt, 6) // 2^6 * 500ms = 32s, capped at 30s
	d := min(
		defaultTransientRetryBaseDelay*(1<<shift),
		defaultTransientRetryMaxDelay,
	)
	if quarter := d / 4; quarter > 0 {
		// Jitter in [-quarter, +quarter]
		d += time.Duration(
			rand.Int63n(int64(quarter)*2+1), //nolint:gosec
		) - quarter
	}
	return d
}

func downloadIdleTimeoutCause(timeout time.Duration) error {
	return fmt.Errorf(
		"%w after %s without data",
		errDownloadIdleTimeout,
		timeout,
	)
}

// downloadFilename returns the sanitized destination file name (relative
// to DestDir) for cfg.
func downloadFilename(cfg DownloadConfig) string {
	filename := filepath.Base(cfg.Filename)
	if filename == "." || filename == "/" {
		filename = "snapshot.tar.zst"
	}
	return filename
}

func downloadDestinationPath(cfg DownloadConfig) string {
	return filepath.Join(cfg.DestDir, downloadFilename(cfg))
}

// rootFileSize returns the size of filename (relative to root), or 0 if
// it cannot be stat'd.
func rootFileSize(root *os.Root, filename string) int64 {
	fi, err := root.Lstat(filename)
	if err != nil || !fi.Mode().IsRegular() || !downloadFileOwnedByProcess(fi) {
		return 0
	}
	return fi.Size()
}

func newDownloadTransport(allowPrivate bool) *restrictedHTTPTransport {
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.DisableKeepAlives = true
	return newRestrictedHTTPTransport(transport, allowPrivate)
}

// newPooledDownloadTransport returns a transport that keeps connections
// alive and pools them across many sequential downloads sharing one
// http.Client. This amortizes the TCP+TLS handshake over the whole batch
// instead of paying it per file, which matters for the v2 immutable
// download where tens of thousands of small archives are fetched.
//
// maxConns must be >= the number of concurrent download workers; the
// default http.Transport caps idle connections per host at 2, so without
// raising MaxIdleConnsPerHost most workers would close and re-handshake
// their connection after every file and keep-alive would buy nothing.
func newPooledDownloadTransport(
	maxConns int,
	allowPrivate bool,
) *restrictedHTTPTransport {
	if maxConns < 1 {
		maxConns = 1
	}
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{Proxy: http.ProxyFromEnvironment}
	}
	transport.DisableKeepAlives = false
	transport.MaxIdleConns = maxConns * 2
	transport.MaxIdleConnsPerHost = maxConns
	transport.MaxConnsPerHost = maxConns
	transport.IdleConnTimeout = 90 * time.Second
	// The immutable archive pool intentionally uses one HTTP/1.1
	// connection per worker. HTTP/2 multiplexes every worker through the
	// same TLS connection for Google Cloud Storage; after an idle stream
	// timeout, retries can be routed back onto that poisoned connection and
	// stall in lock-step. Keeping pooled downloads on separate HTTP/1.1
	// connections preserves keep-alive without sharing stream fate.
	transport.ForceAttemptHTTP2 = false
	transport.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	tlsConfig := transport.TLSClientConfig
	if tlsConfig == nil {
		tlsConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	} else if cloned := tlsConfig.Clone(); cloned != nil {
		tlsConfig = cloned
	}
	tlsConfig.NextProtos = []string{"http/1.1"}
	transport.TLSClientConfig = tlsConfig
	return newRestrictedHTTPTransport(transport, allowPrivate)
}

// progressWriter wraps an io.Writer to track bytes written and
// report download progress.
type progressWriter struct {
	writer      io.Writer
	total       int64
	written     int64
	startOffset int64
	startTime   time.Time
	onProgress  ProgressFunc
	lastReport  time.Time
}

func (pw *progressWriter) Write(p []byte) (int, error) {
	n, err := pw.writer.Write(p)
	pw.written += int64(n)

	now := time.Now()
	if pw.onProgress != nil &&
		now.Sub(pw.lastReport) >= 500*time.Millisecond {
		elapsed := now.Sub(pw.startTime).Seconds()
		var pct float64
		if pw.total > 0 {
			pct = float64(pw.written) / float64(pw.total) * 100
		}
		var speed float64
		if elapsed > 0 {
			speed = float64(pw.written-pw.startOffset) / elapsed
		}
		pw.onProgress(DownloadProgress{
			BytesDownloaded: pw.written,
			TotalBytes:      pw.total,
			Percent:         pct,
			BytesPerSecond:  speed,
		})
		pw.lastReport = now
	}

	return n, err
}

// parseContentRangeStart extracts the start byte offset from an
// HTTP Content-Range header value. The expected format is
// "bytes START-END/TOTAL" (e.g. "bytes 1024-2047/4096"). Returns
// -1 if the header is empty or malformed.
func parseContentRangeStart(header string) int64 {
	// Content-Range: bytes 1024-2047/4096
	after, found := strings.CutPrefix(header, "bytes ")
	if !found {
		return -1
	}
	dashIdx := strings.IndexByte(after, '-')
	if dashIdx < 1 {
		return -1
	}
	start, err := strconv.ParseInt(after[:dashIdx], 10, 64)
	if err != nil {
		return -1
	}
	return start
}

// parseContentRangeTotal extracts the total file size from an HTTP
// Content-Range header value. It handles both the standard format
// "bytes START-END/TOTAL" and the 416 format "bytes */TOTAL".
// Returns -1 if the header is empty, malformed, or the total is
// "*" (unknown).
func parseContentRangeTotal(header string) int64 {
	// Content-Range: bytes 1024-2047/4096
	// Content-Range: bytes */4096
	after, found := strings.CutPrefix(header, "bytes ")
	if !found {
		return -1
	}
	_, totalStr, found := strings.Cut(after, "/")
	if !found {
		return -1
	}
	if totalStr == "*" || totalStr == "" {
		return -1
	}
	total, err := strconv.ParseInt(totalStr, 10, 64)
	if err != nil {
		return -1
	}
	return total
}

// DownloadSnapshot downloads a snapshot archive from the given URL
// to the specified destination directory. It returns the path to
// the downloaded file.
func DownloadSnapshot(
	ctx context.Context,
	cfg DownloadConfig,
) (string, error) {
	path, root, err := downloadSnapshot(ctx, cfg)
	if root != nil {
		if closeErr := root.Close(); err == nil {
			err = closeErr
		}
	}
	return path, err
}

// downloadSnapshot implements DownloadSnapshot, but returns the still-open
// root anchored to cfg.DestDir instead of closing it before returning. The
// caller is responsible for closing root exactly once, on every return path
// including error, once it is done with it.
//
// A caller that only needs the downloaded path may discard root immediately
// (DownloadSnapshot does exactly that). A caller that goes on to extract or
// remove the downloaded file should do so through root and the filename it
// requested in cfg, not by re-resolving the returned path: this function's
// own directory verification already closed the window where a symlink
// swapped in for cfg.DestDir could redirect its writes, and re-resolving the
// path afterward reopens that same window at the handoff to the next step.
func downloadSnapshot(
	ctx context.Context,
	cfg DownloadConfig,
) (string, *os.Root, error) {
	if err := cfg.Validate(); err != nil {
		return "", nil, err
	}
	if cfg.HTTPClient == nil {
		transport := newDownloadTransport(cfg.AllowInsecureHTTP)
		defer transport.CloseIdleConnections()
		cfg.HTTPClient = &http.Client{
			Timeout:   0, // No timeout for large downloads
			Transport: transport,
		}
	}
	client, err := secureMithrilHTTPClient(
		cfg.HTTPClient,
		cfg.AllowInsecureHTTP,
	)
	if err != nil {
		return "", nil, err
	}
	cfg.HTTPClient = client
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	maxIdleRetries := cfg.maxIdleRetries()
	maxTransientRetries := cfg.maxTransientRetries()

	// Create and open DestDir through a verified handle on its parent,
	// the same guard ExtractArchive/openImmutableRoot apply to their own
	// destinations: a bare os.MkdirAll(cfg.DestDir)+os.OpenRoot(cfg.DestDir)
	// would follow a symlink already sitting at DestDir, or one swapped
	// in for it, since neither call inspects what it's binding to.
	// openExtractRoot creates the leaf if missing and refuses it — and
	// refuses a substitution racing the check — if it resolves to
	// anything but a real directory. Every subsequent directory/file
	// operation in this download then goes through the returned root, so
	// a symlink swapped in afterward cannot redirect them either.
	cleanDestDir := filepath.Clean(cfg.DestDir)
	var root *os.Root
	if cfg.destRoot != nil {
		root, err = cfg.destRoot.OpenRoot(".")
	} else {
		root, err = openDownloadRoot(cleanDestDir)
	}
	if err != nil {
		return "", nil, err
	}
	if cfg.spaceBudget == nil {
		cfg.spaceBudget, err = newDownloadSpaceBudget(cleanDestDir)
		if err != nil {
			_ = root.Close()
			return "", nil, err
		}
	}

	filename := downloadFilename(cfg)
	removeStaleStaging(root, filename, cfg.stagingOrphanAge())
	lastObservedSize := rootFileSize(root, filename)
	consecutiveIdleRetries := 0
	transientRetries := 0
	for attempt := 1; ; attempt++ {
		startSize := rootFileSize(root, filename)
		path, err := downloadSnapshotOnce(ctx, cfg, root)
		if err == nil {
			return path, root, nil
		}
		if ctx.Err() != nil {
			return "", root, err
		}
		currentSize := rootFileSize(root, filename)
		madeProgress := currentSize > startSize ||
			currentSize > lastObservedSize
		// Progress resets both retry counters symmetrically: partial
		// forward progress proves we are not permanently stuck, so the
		// budget for each failure class is restored from scratch.
		if madeProgress {
			lastObservedSize = currentSize
			consecutiveIdleRetries = 0
			transientRetries = 0
		}
		if errors.Is(err, errDownloadIdleTimeout) {
			if !madeProgress {
				consecutiveIdleRetries++
			}
			if consecutiveIdleRetries > maxIdleRetries {
				return "", root, err
			}
			cfg.Logger.Warn(
				"snapshot download stalled, retrying",
				"component", "mithril",
				"attempt", attempt,
				"consecutive_idle_retries", consecutiveIdleRetries,
				"max_idle_retries", maxIdleRetries,
				"idle_timeout", cfg.idleTimeout(),
				"partial_bytes", currentSize,
				"made_progress", madeProgress,
				"error", err,
			)
		} else if isTransientDownloadError(err) {
			// Always increment: the progress-based reset above already
			// zeroes the counter on forward progress, so transientRetries
			// is guaranteed >= 1 here, making transientRetries-1 >= 0 and
			// safe to pass to transientRetryDelay.
			transientRetries++
			if transientRetries > maxTransientRetries {
				return "", root, err
			}
			delay := transientRetryDelay(transientRetries - 1)
			cfg.Logger.Warn(
				"transient download error, retrying",
				"component", "mithril",
				"attempt", attempt,
				"transient_retry", transientRetries,
				"max_transient_retries", maxTransientRetries,
				"backoff", delay,
				"error", err,
			)
			select {
			case <-ctx.Done():
				return "", root, ctx.Err()
			case <-time.After(delay):
			}
		} else {
			return "", root, err
		}
	}
}

// stagingOrphanAge is how long a staging file must have gone unwritten before
// it is treated as abandoned. A live transfer writes at least once per idle
// timeout or it is aborted, so twice that cannot belong to a running download
// of the same entry. With idle detection disabled a live transfer has no such
// bound, so it returns zero and no staging file is treated as abandoned.
func (cfg DownloadConfig) stagingOrphanAge() time.Duration {
	idle := cfg.idleTimeout()
	if idle <= 0 {
		return 0
	}
	return 2 * max(idle, defaultDownloadIdleTimeout)
}

// removeStaleStaging deletes staging files a crashed process left beside the
// cache entry. Their random names are never reused, so they would otherwise
// hold disk space against the free-space reserve indefinitely. Only regular,
// singly linked files owned by this process and older than minAge are
// removed, and nothing is removed when minAge is not positive. It runs once
// per download, not per attempt, so it cannot race the staging file of the
// attempt in progress.
func removeStaleStaging(root *os.Root, filename string, minAge time.Duration) {
	if minAge <= 0 {
		return
	}
	dir, err := root.Open(".")
	if err != nil {
		return
	}
	names, err := dir.Readdirnames(-1)
	_ = dir.Close()
	if err != nil {
		return
	}
	prefix := filename + ".partial-"
	for _, name := range names {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		info, err := root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() ||
			!downloadFileOwnedByProcess(info) ||
			time.Since(info.ModTime()) < minAge {
			continue
		}
		_ = root.Remove(name)
	}
}

// prepareDownloadFile creates the private staging file for one attempt and,
// when the cache entry is a singly linked regular file owned by this process,
// copies it in as the resume prefix. ownedPartial reports that such an entry
// exists, so the caller may remove it when it is proven unusable. A
// non-regular entry, such as a symlink, is refused rather than replaced.
func prepareDownloadFile(
	root *os.Root,
	filename string,
	limit int64,
	limitErr error,
	stagingWriter func(*os.File) io.Writer,
	afterInspect func(),
) (file *os.File, tmpName string, existingSize int64, ownedPartial bool, err error) {
	createStaging := func() (*os.File, string, error) {
		name := filename + ".partial-" + cryptorand.Text()
		f, err := root.OpenFile(
			name,
			os.O_CREATE|os.O_EXCL|os.O_WRONLY|openNoFollowFlag,
			0o640,
		)
		if err != nil {
			return nil, "", fmt.Errorf(
				"creating download staging file: %w",
				err,
			)
		}
		return f, name, nil
	}
	info, err := root.Lstat(filename)
	if errors.Is(err, os.ErrNotExist) {
		file, tmpName, err = createStaging()
		return file, tmpName, 0, false, err
	}
	if err != nil {
		return nil, "", 0, false, fmt.Errorf(
			"inspecting partial download: %w",
			err,
		)
	}
	if !info.Mode().IsRegular() {
		return nil, "", 0, false, fmt.Errorf(
			"download destination %s is not a regular file", filename,
		)
	}
	ownedPartial = downloadFileOwnedByProcess(info)
	if ownedPartial && info.Size() > limit {
		_ = root.Remove(filename)
		return nil, "", 0, false, limitErr
	}
	file, tmpName, err = createStaging()
	if err != nil || !ownedPartial {
		return file, tmpName, 0, false, err
	}
	if afterInspect != nil {
		afterInspect()
	}

	source, err := root.OpenFile(filename, os.O_RDONLY|openNoFollowFlag, 0)
	if err != nil {
		return file, tmpName, 0, false, nil
	}
	defer source.Close()
	// The opened file is the one copied, so the resume policy is re-applied
	// to its own stat: a hard link or size change after Lstat leaves the
	// inode SameFile accepts but no longer the prefix the Lstat approved.
	openedInfo, err := source.Stat()
	if err != nil || !openedInfo.Mode().IsRegular() ||
		!os.SameFile(info, openedInfo) ||
		!downloadFileOwnedByProcess(openedInfo) ||
		openedInfo.Size() != info.Size() {
		return file, tmpName, 0, false, nil
	}
	copied, err := io.Copy(
		stagingWriter(file),
		io.LimitReader(source, limit),
	)
	if err != nil {
		_ = file.Close()
		_ = root.Remove(tmpName)
		if isDownloadSpaceError(err) {
			_ = root.Remove(filename)
		}
		return nil, "", 0, false, fmt.Errorf(
			"copying partial download: %w",
			err,
		)
	}
	// The Range offset is what was staged, not the size observed earlier.
	return file, tmpName, copied, true, nil
}

// isDownloadSpaceError reports a write stopped by the free-space reserve or
// by the filesystem itself; partial data is discarded so the pressure does
// not outlive the failed attempt.
func isDownloadSpaceError(err error) bool {
	return errors.Is(err, errDownloadFreeSpace) ||
		errors.Is(err, syscall.ENOSPC)
}

// stagingWriter returns the writer for the staging file, charged against
// the shared free-space budget.
func (cfg DownloadConfig) stagingWriter(file *os.File) io.Writer {
	var w io.Writer = file
	if cfg.wrapStagingFile != nil {
		w = cfg.wrapStagingFile(w)
	}
	return &downloadSpaceWriter{writer: w, budget: cfg.spaceBudget}
}

func resetDownloadFile(file *os.File) error {
	if err := file.Truncate(0); err != nil {
		return err
	}
	_, err := file.Seek(0, io.SeekStart)
	return err
}

func publishDownloadFile(root *os.Root, tmpName, filename string) error {
	if err := root.Rename(tmpName, filename); err != nil {
		return fmt.Errorf("publishing download: %w", err)
	}
	return nil
}

func downloadSnapshotOnce(
	ctx context.Context,
	cfg DownloadConfig,
	root *os.Root,
) (string, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.URL == "" {
		return "", errors.New("download URL is empty")
	}
	idleTimeout := cfg.idleTimeout()
	downloadCtx, cancelDownload := context.WithCancelCause(ctx)
	defer cancelDownload(nil)

	filename := downloadFilename(cfg)
	destPath := downloadDestinationPath(cfg)

	file, tmpName, existingSize, ownedPartial, err := prepareDownloadFile(
		root,
		filename,
		cfg.sizeLimit(),
		cfg.sizeLimitError(),
		cfg.stagingWriter,
		cfg.afterPartialInspect,
	)
	if err != nil {
		return "", err
	}
	// discardPartial removes a resume prefix proven unusable, so later
	// attempts, mirrors, and restarts do not resume it into the same failure.
	discardPartial := func() {
		if ownedPartial {
			_ = root.Remove(filename)
		}
	}
	published := false
	defer func() {
		if file != nil {
			_ = file.Close()
		}
		if !published {
			_ = root.Remove(tmpName)
		}
	}()

	req, err := http.NewRequestWithContext(
		downloadCtx,
		http.MethodGet,
		cfg.URL,
		nil,
	)
	if err != nil {
		return "", fmt.Errorf("creating download request: %w", err)
	}
	httpuseragent.Set(req)

	// Request resume if we have a partial download
	if existingSize > 0 {
		req.Header.Set(
			"Range",
			fmt.Sprintf("bytes=%d-", existingSize),
		)
	}

	// downloadSnapshot secures the client once before entering its retry loop.
	// The v2 immutable pool's pre-secured transport is shared across calls.
	client := cfg.HTTPClient
	headerTimer := cfg.newIdleWatchdog(func() {
		cancelDownload(downloadIdleTimeoutCause(idleTimeout))
	})
	// Initial, redirect, and dial-time destinations are restricted by the
	// secured client created before the retry loop.
	resp, err := client.Do( //nolint:gosec
		req,
	)
	if headerTimer != nil {
		headerTimer.Stop()
	}
	if err != nil {
		if cause := context.Cause(downloadCtx); errors.Is(
			cause,
			errDownloadIdleTimeout,
		) {
			return "", fmt.Errorf("downloading snapshot: %w", cause)
		}
		return "", fmt.Errorf(
			"downloading snapshot: %w",
			redactLocationError(err, cfg.URL),
		)
	}
	if resp == nil || resp.Body == nil {
		return "", errors.New("nil response from download server")
	}
	defer func() { resp.Body.Close() }()

	var totalSize int64
	restartDownload := func() error {
		_ = resp.Body.Close()
		existingSize = 0
		if err := resetDownloadFile(file); err != nil {
			return fmt.Errorf("resetting download staging file: %w", err)
		}
		restartReq, err := http.NewRequestWithContext(
			downloadCtx,
			http.MethodGet,
			cfg.URL,
			nil,
		)
		if err != nil {
			return fmt.Errorf("creating restart request: %w", err)
		}
		httpuseragent.Set(restartReq)
		headerTimer = cfg.newIdleWatchdog(func() {
			cancelDownload(downloadIdleTimeoutCause(idleTimeout))
		})
		restartResp, err := client.Do( //nolint:gosec // same secured URL without a Range header
			restartReq,
		)
		if headerTimer != nil {
			headerTimer.Stop()
			headerTimer = nil
		}
		if err != nil {
			if cause := context.Cause(downloadCtx); errors.Is(
				cause,
				errDownloadIdleTimeout,
			) {
				return fmt.Errorf("restarting download: %w", cause)
			}
			return fmt.Errorf(
				"restarting download: %w",
				redactLocationError(err, cfg.URL),
			)
		}
		if restartResp == nil || restartResp.Body == nil {
			return errors.New("nil response on download restart")
		}
		if restartResp.StatusCode != http.StatusOK {
			bodyBytes, _ := io.ReadAll(
				io.LimitReader(restartResp.Body, 1024),
			)
			restartResp.Body.Close()
			return redactLocationError(fmt.Errorf(
				"restart download failed with status %d: %s",
				restartResp.StatusCode,
				EscapeText(string(bodyBytes)),
			), cfg.URL)
		}
		resp = restartResp
		if resp.ContentLength > cfg.sizeLimit() {
			return cfg.sizeLimitError()
		}
		if resp.ContentLength > 0 {
			totalSize = resp.ContentLength
		}
		return nil
	}

	switch resp.StatusCode {
	case http.StatusOK:
		// Full download, discard any partial file.
		// ContentLength is -1 when the server omits the header;
		// keep totalSize as 0 so progress reports degrade
		// gracefully instead of showing a negative total.
		existingSize = 0 // reset: not resuming
		if resp.ContentLength > 0 {
			totalSize = resp.ContentLength
		}
		if resp.ContentLength > cfg.sizeLimit() {
			return "", cfg.sizeLimitError()
		}
		if err := resetDownloadFile(file); err != nil {
			return "", fmt.Errorf(
				"resetting download staging file: %w",
				err,
			)
		}
	case http.StatusPartialContent:
		// Validate that the server is resuming from the
		// correct offset. A mismatched Content-Range start
		// byte would corrupt the file if appended blindly.
		rangeStart := parseContentRangeStart(
			resp.Header.Get("Content-Range"),
		)
		if rangeStart < 0 || rangeStart != existingSize {
			reason := "Content-Range mismatch"
			if rangeStart < 0 {
				reason = "Content-Range missing or malformed"
			}
			cfg.Logger.Warn(
				reason+", restarting download",
				"component", "mithril",
				"expected_start", existingSize,
				"actual_start", rangeStart,
			)
			if err := restartDownload(); err != nil {
				return "", err
			}
		} else {
			// Resume supported with matching offset
			if resp.ContentLength > cfg.sizeLimit()-existingSize {
				return "", cfg.sizeLimitError()
			}
			if resp.ContentLength > 0 {
				totalSize = existingSize + resp.ContentLength
			}
			cfg.Logger.Debug(
				"resuming download",
				"component", "mithril",
				"existing_bytes", existingSize,
				"remaining_bytes", resp.ContentLength,
			)
		}
	case http.StatusRequestedRangeNotSatisfiable:
		// The file is already complete — verify size before
		// accepting. Prefer cfg.ExpectedSize, but fall back
		// to the Content-Range total from the 416 response
		// (format: "bytes */TOTAL").
		expectedSize := cfg.ExpectedSize
		if expectedSize <= 0 {
			expectedSize = parseContentRangeTotal(
				resp.Header.Get("Content-Range"),
			)
		}
		if expectedSize > 0 {
			fi, err := file.Stat()
			if err != nil {
				return "", fmt.Errorf(
					"verifying existing download: %w",
					err,
				)
			}
			if fi.Size() != expectedSize {
				discardPartial()
				return "", fmt.Errorf(
					"existing file size mismatch "+
						"(removed): got %d, want %d",
					fi.Size(), expectedSize,
				)
			}
		} else {
			cfg.Logger.Warn(
				"download size unavailable, restarting download",
				"component", "mithril",
				"path", destPath,
			)
			if err := restartDownload(); err != nil {
				return "", err
			}
			break
		}
		cfg.Logger.Debug(
			"download already complete",
			"component", "mithril",
			"path", destPath,
		)
		if err := file.Close(); err != nil {
			file = nil
			return "", fmt.Errorf("closing download file: %w", err)
		}
		file = nil
		if err := publishDownloadFile(root, tmpName, filename); err != nil {
			return "", err
		}
		published = true
		return destPath, nil
	default:
		bodyBytes, _ := io.ReadAll(
			io.LimitReader(resp.Body, 1024),
		)
		if resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode >= http.StatusInternalServerError {
			return "", redactLocationError(fmt.Errorf(
				"%w: download failed with status %d: %s",
				errDownloadTransient,
				resp.StatusCode,
				EscapeText(string(bodyBytes)),
			), cfg.URL)
		}
		return "", redactLocationError(fmt.Errorf(
			"download failed with status %d: %s",
			resp.StatusCode,
			EscapeText(string(bodyBytes)),
		), cfg.URL)
	}
	cfg.Logger.Debug(
		"downloading snapshot",
		"component", "mithril",
		"url", redactLocationURI(cfg.URL),
		"total_bytes", totalSize,
		"destination", destPath,
	)

	pw := &progressWriter{
		writer:      cfg.stagingWriter(file),
		total:       totalSize,
		written:     existingSize,
		startOffset: existingSize,
		startTime:   time.Now(),
		onProgress:  cfg.OnProgress,
	}

	body := newIdleTimeoutReader(
		resp.Body,
		cfg.newIdleWatchdog(func() {
			cancelDownload(downloadIdleTimeoutCause(idleTimeout))
		}),
	)
	// Copy only the remaining file budget, then probe one byte without
	// writing it. Separate probing avoids limit+1 overflow at MaxInt64.
	_, copyErr := io.Copy(
		pw,
		io.LimitReader(body, cfg.sizeLimit()-existingSize),
	)
	if copyErr == nil && pw.written == cfg.sizeLimit() {
		var probe [1]byte
		var n int
		n, copyErr = io.ReadFull(body, probe[:])
		if n > 0 {
			copyErr = cfg.sizeLimitError()
		} else if errors.Is(copyErr, io.EOF) {
			copyErr = nil
		}
	}
	if copyErr != nil {
		body.Stop()
		closeErr := file.Close()
		file = nil
		if errors.Is(copyErr, ErrDownloadTooLarge) ||
			isDownloadSpaceError(copyErr) {
			discardPartial()
			return "", copyErr
		}
		if closeErr != nil {
			return "", fmt.Errorf("closing partial download: %w", closeErr)
		}
		if pw.written > 0 {
			if err := publishDownloadFile(root, tmpName, filename); err != nil {
				return "", err
			}
			published = true
		}
		if cause := context.Cause(downloadCtx); errors.Is(
			cause,
			errDownloadIdleTimeout,
		) {
			return "", fmt.Errorf("writing snapshot data: %w", cause)
		}
		return "", fmt.Errorf("writing snapshot data: %w", copyErr)
	}
	body.Stop()

	if cfg.ExpectedSize > 0 {
		fi, err := file.Stat()
		if err != nil {
			return "", fmt.Errorf("verifying download size: %w", err)
		}
		if fi.Size() != cfg.ExpectedSize {
			return "", fmt.Errorf(
				"download size mismatch: got %d bytes, expected %d bytes",
				fi.Size(), cfg.ExpectedSize,
			)
		}
	}

	// Close the file explicitly so write errors (e.g. ENOSPC
	// during a deferred flush) are not silently ignored.
	if err := file.Close(); err != nil {
		file = nil
		return "", fmt.Errorf("closing download file: %w", err)
	}
	file = nil
	if err := publishDownloadFile(root, tmpName, filename); err != nil {
		return "", err
	}
	published = true

	// Final progress report
	if cfg.OnProgress != nil {
		elapsed := time.Since(pw.startTime).Seconds()
		var speed float64
		if elapsed > 0 {
			speed = float64(pw.written-existingSize) / elapsed
		}
		cfg.OnProgress(DownloadProgress{
			BytesDownloaded: pw.written,
			TotalBytes:      totalSize,
			Percent:         100,
			BytesPerSecond:  speed,
		})
	}

	cfg.Logger.Debug(
		"download complete",
		"component", "mithril",
		"bytes", pw.written,
		"path", destPath,
	)

	// Report the verified size if expected size was provided.
	if cfg.ExpectedSize > 0 {
		fi, err := root.Lstat(filename)
		if err != nil {
			return "", fmt.Errorf(
				"verifying download size: %w", err,
			)
		}
		cfg.Logger.Debug(
			"download size verified",
			"component", "mithril",
			"bytes", fi.Size(),
		)
	}

	return destPath, nil
}

const (
	// Keep decoder allocations bounded independently of klauspost/compress
	// defaults. These limits are intentionally separate from extracted-file
	// limits because a hostile frame can allocate before tar validation runs.
	maxZstdWindowSize    = 512 << 20
	maxZstdDecoderMemory = 256 << 20

	// maxExtractFileSize is the maximum allowed size for a single
	// extracted file (8 GiB). Must be large enough for mainnet
	// ancillary ledger state files (UTxO tables can be multi-GB).
	maxExtractFileSize int64 = 8 << 30

	// maxTotalExtractSize is the maximum cumulative bytes that may
	// be extracted from a single archive (1 TiB). Prevents
	// runaway decompression from filling the disk.
	maxTotalExtractSize int64 = 1 << 40
)

// expansionReader fails once the stream has produced more bytes than the
// compressed input consumed so far can justify. The decoder reads ahead of
// what it has returned, so the compressed count only over-estimates and the
// check cannot refuse a legitimate archive early.
type expansionReader struct {
	reader   io.Reader
	read     *atomic.Int64
	ratio    int64
	floor    int64
	produced int64
}

type extractionEntryCounter struct {
	maxEntries   int
	headers      int
	implicitDirs int
	knownDirs    map[string]struct{}
	sharedBudget *bootstrapExtractionBudget
}

func newExtractionEntryCounter(
	maxEntries int,
	sharedBudget *bootstrapExtractionBudget,
) *extractionEntryCounter {
	return &extractionEntryCounter{
		maxEntries:   maxEntries,
		knownDirs:    make(map[string]struct{}),
		sharedBudget: sharedBudget,
	}
}

func (c *extractionEntryCounter) reserveHeader() error {
	if c.headers >= c.maxEntries {
		return fmt.Errorf(
			"%w: more than %d entries",
			ErrExtractLimitExceeded, c.maxEntries,
		)
	}
	c.headers++
	return nil
}

func (c *extractionEntryCounter) reserveMaterialized(
	name string,
	isDir bool,
) error {
	var parents []string
	for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
		if _, ok := c.knownDirs[parent]; !ok {
			parents = append(parents, parent)
		}
	}
	if c.headers+c.implicitDirs+len(parents) > c.maxEntries {
		return fmt.Errorf(
			"%w: materialized path entries exceed %d",
			ErrExtractLimitExceeded, c.maxEntries,
		)
	}
	if err := c.sharedBudget.reserveEntries(1 + len(parents)); err != nil {
		return err
	}
	for _, parent := range parents {
		c.knownDirs[parent] = struct{}{}
	}
	c.implicitDirs += len(parents)
	if isDir {
		c.knownDirs[name] = struct{}{}
	}
	return nil
}

func (r *expansionReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.produced += int64(n)
	compressed := r.read.Load()
	// Compare the rounded-up required input instead of multiplying the
	// compressed count, which can overflow for large operator limits.
	excess := r.produced - r.floor
	if excess > 0 && (r.ratio <= 0 || (excess-1)/r.ratio+1 > compressed) {
		return n, fmt.Errorf(
			"%w: expanded %d bytes from %d compressed",
			ErrExtractLimitExceeded, r.produced, r.read.Load(),
		)
	}
	return n, err
}

// ExtractArchive extracts a zstd-compressed tar archive to the
// specified destination directory. It returns the path to the
// directory where files were extracted. The context is checked
// between files so that long-running extractions can be cancelled.
//
// By default the destination is exclusive: it must be empty, extraction is
// staged in a private directory, and the result is renamed into place only
// once complete. See WithReplaceDestination and WithMergeIntoDestination for
// the destinations that need other policies.
func ExtractArchive(
	ctx context.Context,
	archivePath string,
	destDir string,
	logger *slog.Logger,
	opts ...ExtractOption,
) (string, error) {
	file, err := os.Open(archivePath)
	if err != nil {
		return "", fmt.Errorf(
			"opening archive: %w",
			err,
		)
	}
	defer file.Close()
	return extractArchiveFile(ctx, file, archivePath, destDir, logger, opts...)
}

// extractArchiveFile extracts from an already-open archive handle instead of
// a bare path. archiveLabel is used for logging only.
//
// A caller that holds a directory handle open across download, extraction,
// and cleanup — to keep all three anchored to the same directory even if its
// name is later replaced — opens the archive through that handle
// (root.Open(filename)) and passes the result here, rather than calling
// ExtractArchive with a path that would be re-resolved by name.
func extractArchiveFile(
	ctx context.Context,
	file *os.File,
	archiveLabel string,
	destDir string,
	logger *slog.Logger,
	opts ...ExtractOption,
) (result string, retErr error) {
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With(
		"archive", archiveLabel,
		"destination", destDir,
	)

	extractCfg := newExtractConfig(opts)
	var workDir *os.Root
	var publish func() error
	var verified map[string]bool
	if extractCfg.verifyImmutable == nil {
		var cleanup func() error
		var err error
		workDir, publish, cleanup, err = prepareExtractDestination(
			destDir, extractCfg,
		)
		if err != nil {
			return "", err
		}
		defer func() {
			retErr = errors.Join(retErr, cleanup())
		}()
	} else {
		verified = make(map[string]bool)
	}

	fileInfo, err := file.Stat()
	if err != nil {
		return "", fmt.Errorf(
			"stating archive: %w",
			err,
		)
	}
	countingFile := &countingReader{reader: file}

	// Bound decoder allocations explicitly. The library default is a protocol
	// maximum rather than an application resource policy, and may change when
	// the dependency is upgraded. The reservation outlives the reader's Close
	// so the memory is accounted until the decoder has been released.
	release, err := extractCfg.decoders.reserve(
		ctx, extractCfg.maxZstdWindowSize, extractCfg.maxZstdMemory,
	)
	if err != nil {
		return "", err
	}
	defer release()
	zr, err := zstd.NewReader(
		countingFile,
		zstd.WithDecoderMaxWindow(extractCfg.maxZstdWindowSize),
		zstd.WithDecoderMaxMemory(extractCfg.maxZstdMemory),
	)
	if err != nil {
		return "", fmt.Errorf(
			"creating zstd reader: %w",
			err,
		)
	}
	defer zr.Close()

	limits := extractCfg.limits
	stream := &archiveStreamReader{
		ctx: ctx,
		reader: &expansionReader{
			reader: zr,
			read:   &countingFile.read,
			ratio:  limits.maxExpansion,
			floor:  limits.expansionFloor,
		},
		budget:   limits.budget,
		maxBytes: archiveStreamLimit(limits.maxTotalBytes, limits.maxEntries),
	}
	tr := tar.NewReader(stream)

	entryCounter := newExtractionEntryCounter(
		limits.maxEntries,
		limits.budget,
	)
	var filesExtracted int
	var totalExtracted int64
	lastProgressLog := time.Time{}
	lastLoggedPercent := -5.0
	for {
		if err := ctx.Err(); err != nil {
			return "", fmt.Errorf(
				"extraction cancelled: %w", err,
			)
		}
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", fmt.Errorf(
				"reading tar header: %w",
				err,
			)
		}
		if err := rejectSparseMember(header); err != nil {
			return "", err
		}

		if err := entryCounter.reserveHeader(); err != nil {
			return "", err
		}

		// Sanitize the path to prevent directory traversal.
		// Use path.Clean (forward-slash) not filepath.Clean,
		// because tar archives always use forward slashes and
		// filepath.Clean converts them to backslashes on Windows.
		name := path.Clean(header.Name)
		if name == "." {
			if header.Typeflag != tar.TypeDir || header.Size != 0 {
				return "", fmt.Errorf(
					"%w: root archive member %q must be an empty directory",
					ErrExtractUnexpectedMember, header.Name,
				)
			}
			continue
		}
		if !validRelPath(name) {
			return "", fmt.Errorf(
				"invalid path in archive: %s",
				header.Name,
			)
		}

		// Refused before anything is created, so a member the consumer never
		// reads cannot land on disk or replace a verified file.
		if limits.allow != nil && !limits.allow(name) {
			return "", fmt.Errorf(
				"%w: %s", ErrExtractUnexpectedMember, header.Name,
			)
		}

		if verified != nil {
			if header.Typeflag == tar.TypeDir && header.Size == 0 &&
				name == "immutable" {
				continue
			}
			if header.Typeflag != tar.TypeReg ||
				header.Size > immutable.ChunkArchiveMaxEntry {
				return "", errImmutableArchiveNeedsExtraction
			}
			if _, ok := limits.digests[name]; !ok || verified[name] {
				return "", fmt.Errorf(
					"%w: %s", ErrExtractUnexpectedMember, header.Name,
				)
			}
			verified[name] = true
		}

		// Entry paths stay relative and are resolved through the
		// extraction root handle, which refuses anything landing outside
		// it. validRelPath above already rejected absolute paths and ".."
		// components, so this is belt and braces rather than the only
		// containment check.
		target := filepath.FromSlash(name)

		switch header.Typeflag {
		case tar.TypeDir:
			if err := entryCounter.reserveMaterialized(name, true); err != nil {
				return "", err
			}
			if err := mkdirExtracted(workDir, target); err != nil {
				return "", fmt.Errorf(
					"creating directory %s: %w",
					target,
					err,
				)
			}
		case tar.TypeReg,
			'\x00': // '\x00' is the legacy regular-file flag (tar.TypeRegA)
			if err := entryCounter.reserveMaterialized(name, false); err != nil {
				return "", err
			}
			// Enforce per-file size limit (header.Size is
			// attacker-controlled, so we check it as a fast
			// reject but also enforce actual bytes below).
			if header.Size > limits.maxMemberBytes {
				return "", fmt.Errorf(
					"%w: file %s size %d exceeds %d",
					ErrExtractLimitExceeded,
					header.Name, header.Size, limits.maxMemberBytes,
				)
			}

			var outFile *os.File
			dst := io.Discard
			if workDir != nil {
				parent := filepath.Dir(target)
				if err := mkdirExtracted(workDir, parent); err != nil {
					return "", fmt.Errorf(
						"creating parent directory %s: %w",
						parent,
						err,
					)
				}
				outFile, err = createExtractedFile(workDir, target)
				if err != nil {
					return "", fmt.Errorf("creating file %s: %w", target, err)
				}
				dst = outFile
			}

			// Bound actual output independently of the declared member size.
			var hasher hash.Hash
			expectedDigest, verifyDigest := limits.digests[name]
			if verifyDigest {
				hasher = sha256.New()
				if outFile == nil {
					dst = hasher
				} else {
					dst = io.MultiWriter(outFile, hasher)
				}
			}
			if limits.budget != nil && outFile != nil {
				dst = &extractionBudgetWriter{
					writer: dst,
					budget: limits.budget,
				}
			}
			written, err := io.Copy(
				dst,
				io.LimitReader(
					tr,
					min(
						limits.maxMemberBytes,
						limits.maxTotalBytes-totalExtracted,
					)+1,
				),
			)
			var closeErr error
			removeFile := func() {}
			if outFile != nil {
				closeErr = outFile.Close()
				removeFile = func() { _ = workDir.Remove(target) }
			}
			if err != nil {
				removeFile()
				return "", fmt.Errorf(
					"extracting file %s: %w",
					target,
					err,
				)
			}
			if closeErr != nil {
				removeFile()
				return "", fmt.Errorf(
					"closing file %s: %w",
					target,
					closeErr,
				)
			}
			if written > limits.maxMemberBytes {
				removeFile()
				return "", fmt.Errorf(
					"%w: file %s decompressed beyond %d",
					ErrExtractLimitExceeded,
					header.Name, limits.maxMemberBytes,
				)
			}
			if hasher != nil {
				observed := hex.EncodeToString(hasher.Sum(nil))
				if observed != expectedDigest {
					removeFile()
					return "", &DigestMismatchError{
						FileName: path.Base(name),
						Expected: expectedDigest,
						Observed: observed,
					}
				}
			}
			// Track actual bytes written (not attacker-controlled
			// header.Size) for cumulative extraction limit.
			totalExtracted += written
			if totalExtracted > limits.maxTotalBytes {
				removeFile()
				return "", fmt.Errorf(
					"%w: expanded size exceeds %d",
					ErrExtractLimitExceeded, limits.maxTotalBytes,
				)
			}
			filesExtracted++
			if fileInfo.Size() > 0 {
				archiveRead := countingFile.read.Load()
				percent := float64(archiveRead) / float64(fileInfo.Size()) * 100
				now := time.Now()
				if lastProgressLog.IsZero() ||
					now.Sub(lastProgressLog) >= 10*time.Second ||
					percent-lastLoggedPercent >= 5.0 {
					logger.Info(
						"extracting archive",
						"component", "mithril",
						"progress",
						fmt.Sprintf("%.1f%%", percent),
						"archive_bytes_read",
						HumanBytes(archiveRead),
						"archive_size",
						HumanBytes(fileInfo.Size()),
						"files_extracted",
						filesExtracted,
					)
					lastProgressLog = now
					lastLoggedPercent = percent
				}
			}
		default:
			// Skip symlinks and other types for security
			continue
		}
	}
	if verified != nil {
		// tar.Reader stops at its end marker, before all zstd data may
		// have been read and its frame checksum checked.
		if _, err := io.Copy(io.Discard, stream); err != nil {
			return "", fmt.Errorf("finishing immutable archive: %w", err)
		}
		for name := range limits.digests {
			if !verified[name] {
				return "", fmt.Errorf("archive lacks %s", name)
			}
		}
		*extractCfg.verifyImmutable = totalExtracted
		return "", nil
	}

	if err := publish(); err != nil {
		return "", err
	}

	logger.Info(
		"extraction complete",
		"component", "mithril",
		"files_extracted", filesExtracted,
		"progress", "100.0%",
		"archive_size", HumanBytes(fileInfo.Size()),
		"destination", destDir,
	)

	return destDir, nil
}

// HumanBytes formats a byte count in a human-readable form.
func HumanBytes(b int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
		gb = 1024 * mb
	)
	switch {
	case b >= gb:
		return fmt.Sprintf("%.1f GB", float64(b)/float64(gb))
	case b >= mb:
		return fmt.Sprintf("%.1f MB", float64(b)/float64(mb))
	case b >= kb:
		return fmt.Sprintf("%.1f KB", float64(b)/float64(kb))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

// validRelPath checks that a path is a valid relative path and does
// not escape the destination directory via ".." components or
// absolute paths. The input should already be filepath.Clean'd.
func validRelPath(p string) bool {
	if p == "" || p == "." ||
		strings.Contains(p, `\`) ||
		strings.HasPrefix(p, "/") {
		return false
	}
	// Reject ".." as any path component (e.g., "..", "foo/..",
	// "../bar"). The substring check for "../" alone misses a
	// trailing ".." without a slash.
	return !slices.Contains(strings.Split(p, "/"), "..")
}

func openDownloadRoot(cleanDestDir string) (*os.Root, error) {
	parent := filepath.Dir(cleanDestDir)
	if err := os.MkdirAll(parent, extractDirMode); err != nil {
		return nil, fmt.Errorf("creating download directory: %w", err)
	}
	parentRoot, err := os.OpenRoot(parent)
	if err != nil {
		return nil, fmt.Errorf("opening download parent: %w", err)
	}
	root, rootErr := openExtractRoot(parentRoot, filepath.Base(cleanDestDir))
	closeErr := parentRoot.Close()
	if rootErr != nil {
		return nil, fmt.Errorf("creating download directory: %w", rootErr)
	}
	if closeErr != nil {
		// root itself opened fine; only closing parentRoot failed. Close
		// it here rather than returning it: a caller that only sees an
		// error return has no reason to expect a handle to clean up, and
		// leaving that expectation implicit is how it gets leaked.
		_ = root.Close()
		return nil, fmt.Errorf("creating download directory: %w", closeErr)
	}
	return root, nil
}
