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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type captureSlogHandler struct {
	records []slog.Record
}

type trackingDownloadBody struct {
	reader bytes.Reader
	read   atomic.Int64
}

type closeFuncBody struct {
	io.Reader
	close func() error
}

func (b *closeFuncBody) Close() error {
	return b.close()
}

func (b *trackingDownloadBody) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.read.Add(int64(n))
	return n, err
}

func (b *trackingDownloadBody) Close() error { return nil }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type contextBlockingBody struct {
	ctx context.Context
}

func (b *contextBlockingBody) Read([]byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (*contextBlockingBody) Close() error { return nil }

func (h *captureSlogHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h *captureSlogHandler) Handle(_ context.Context, r slog.Record) error {
	h.records = append(h.records, r)
	return nil
}

func (h *captureSlogHandler) WithAttrs([]slog.Attr) slog.Handler {
	return h
}

func (h *captureSlogHandler) WithGroup(string) slog.Handler {
	return h
}

// downloadTestSnapshot uses the production download loop and closes the root
// it returns. These tests inspect the resulting archive without extracting it.
func downloadTestSnapshot(ctx context.Context, cfg DownloadConfig) (string, error) {
	path, root, err := downloadSnapshot(ctx, cfg)
	if root != nil {
		if closeErr := root.Close(); err == nil {
			err = closeErr
		}
	}
	return path, err
}

func extractTestArchive(
	ctx context.Context,
	archivePath, destDir string,
	logger *slog.Logger,
	opts ...ExtractOption,
) error {
	file, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer file.Close()
	return extractArchiveFile(ctx, file, archivePath, destDir, logger, opts...)
}

func TestDownloadSnapshot(t *testing.T) {
	t.Parallel()

	content := []byte("fake-snapshot-archive-data-for-testing")

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(content)))
			_, _ = w.Write(content)
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	var progressCalled atomic.Int32

	path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:               server.URL + "/snapshot.tar.zst",
		AllowInsecureHTTP: true,
		DestDir:           destDir,
		Filename:          "test-snapshot.tar.zst",
		OnProgress: func(p DownloadProgress) {
			progressCalled.Add(1)
			// Use assert (not require) because this callback
			// may run outside the main test goroutine in the
			// future; require calls t.FailNow which panics
			// from non-test goroutines.
			assert.GreaterOrEqual(t, p.BytesDownloaded, int64(0))
		},
	})
	require.NoError(t, err)
	require.Equal(
		t,
		filepath.Join(destDir, "test-snapshot.tar.zst"),
		path,
	)

	assert.Greater(
		t,
		int(progressCalled.Load()),
		0,
		"OnProgress should have been called",
	)

	// Verify the file was written correctly
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, content, data)
}

func TestDownloadSnapshotRejectsPrivateDestinationByDefault(t *testing.T) {
	t.Parallel()

	called := false
	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:      "https://127.0.0.1/snapshot.tar.zst",
		DestDir:  t.TempDir(),
		Filename: "snapshot.tar.zst",
		HTTPClient: &http.Client{Transport: roundTripFunc(func(
			*http.Request,
		) (*http.Response, error) {
			called = true
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("archive")),
			}, nil
		})},
	})

	require.ErrorContains(t, err, "not allowed")
	require.False(t, called, "a rejected destination must not be requested")
}

func TestDownloadSnapshotRejectsUnrestrictedCustomClient(t *testing.T) {
	t.Parallel()

	called := false
	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:      "https://artifacts.example/snapshot.tar.zst",
		DestDir:  t.TempDir(),
		Filename: "snapshot.tar.zst",
		HTTPClient: &http.Client{Transport: roundTripFunc(func(
			*http.Request,
		) (*http.Response, error) {
			called = true
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("archive")),
			}, nil
		})},
	})

	require.ErrorContains(
		t,
		err,
		"cannot enforce private-address restrictions",
	)
	require.False(t, called, "an unrestricted transport must not be used")
}

func TestDownloadSnapshotRoutineLogsAtDebug(t *testing.T) {
	t.Parallel()

	content := []byte("snapshot")
	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(content)))
			_, _ = w.Write(content)
		}),
	)
	t.Cleanup(server.Close)

	handler := &captureSlogHandler{}
	logger := slog.New(handler)
	credentialURL := server.URL +
		"/snapshot.tar.zst?X-Amz-Credential=credential&X-Amz-Signature=signature"
	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:               credentialURL,
		AllowInsecureHTTP: true,
		DestDir:           t.TempDir(),
		Filename:          "snapshot.tar.zst",
		ExpectedSize:      int64(len(content)),
		Logger:            logger,
	})
	require.NoError(t, err)

	for _, message := range []string{
		"downloading snapshot",
		"download complete",
		"download size verified",
	} {
		found := false
		for _, record := range handler.records {
			if record.Message != message {
				continue
			}
			assert.Equal(t, slog.LevelDebug, record.Level, message)
			if message == "downloading snapshot" {
				foundURL := false
				record.Attrs(func(attr slog.Attr) bool {
					if attr.Key != "url" {
						return true
					}
					foundURL = true
					assert.Equal(
						t,
						server.URL+"/snapshot.tar.zst",
						attr.Value.String(),
					)
					return true
				})
				require.True(t, foundURL, "download log is missing url")
			}
			found = true
			break
		}
		require.True(t, found, "missing log record %q", message)
	}
}

func TestDownloadSnapshotRedactsCredentialURLFromErrors(t *testing.T) {
	t.Parallel()

	const credentialURL = "https://download.example/" +
		"snapshot.tar.zst?X-Amz-Credential=credential&X-Amz-Signature=signature"
	transportErr := errors.New("transport failure")
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf(
				"request failed for %s: %w",
				req.URL,
				transportErr,
			)
		}),
	}

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:                 credentialURL,
		DestDir:             t.TempDir(),
		Filename:            "snapshot.tar.zst",
		HTTPClient:          client,
		AllowInsecureHTTP:   true,
		MaxTransientRetries: -1,
	})
	require.Error(t, err)
	require.ErrorIs(t, err, transportErr)
	assert.Contains(
		t,
		err.Error(),
		"https://download.example/snapshot.tar.zst",
	)
	for _, secret := range []string{
		"X-Amz-Credential",
		"credential",
		"X-Amz-Signature",
		"signature",
	} {
		assert.NotContains(t, err.Error(), secret)
	}
}

func TestDownloadSnapshotRedactsCredentialURLFromErrorResponse(t *testing.T) {
	t.Parallel()

	const credentialURL = "https://download.example/snapshot.tar.zst?" +
		"X-Amz-Credential=credential&X-Amz-Signature=signature"
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Body: io.NopCloser(strings.NewReader(
					"request rejected: " + req.URL.String(),
				)),
			}, nil
		}),
	}

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:                 credentialURL,
		DestDir:             t.TempDir(),
		Filename:            "snapshot.tar.zst",
		HTTPClient:          client,
		AllowInsecureHTTP:   true,
		MaxTransientRetries: -1,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "https://download.example/snapshot.tar.zst")
	for _, secret := range []string{
		"X-Amz-Credential",
		"credential",
		"X-Amz-Signature",
		"signature",
	} {
		assert.NotContains(t, err.Error(), secret)
	}
}

func TestDownloadSnapshotRedactsMalformedRedirectLocation(t *testing.T) {
	t.Parallel()

	server := httptest.NewTLSServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		w.Header().Set(
			"Location",
			"https://cdn.example/%zz?X-Amz-Signature=redirect-signature",
		)
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(server.Close)

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:                 server.URL + "/snapshot.tar.zst",
		DestDir:             t.TempDir(),
		Filename:            "snapshot.tar.zst",
		HTTPClient:          server.Client(),
		AllowInsecureHTTP:   true,
		MaxTransientRetries: -1,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unparsable location")
	for _, secret := range []string{
		"X-Amz-Signature",
		"redirect-signature",
	} {
		assert.NotContains(t, err.Error(), secret)
	}
}

func TestDownloadSnapshotRejectsRedirectWithUserinfo(t *testing.T) {
	t.Parallel()

	var redirectTarget string
	targetReached := false
	server := httptest.NewTLSServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		if r.URL.Path == "/target" {
			targetReached = true
			assert.Empty(t, r.Header.Get("Authorization"))
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Location", redirectTarget)
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(server.Close)
	redirectTarget = strings.Replace(
		server.URL,
		"https://",
		"https://operator:redirect-secret@",
		1,
	) + "/target"
	httpClient := server.Client()

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:                 server.URL + "/snapshot.tar.zst",
		DestDir:             t.TempDir(),
		Filename:            "snapshot.tar.zst",
		HTTPClient:          httpClient,
		AllowInsecureHTTP:   true,
		MaxTransientRetries: -1,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must not include userinfo")
	assert.NotContains(t, err.Error(), "operator")
	assert.NotContains(t, err.Error(), "redirect-secret")
	assert.False(t, targetReached, "redirect target must not receive Basic Auth")
}

func TestDownloadSnapshotResume(t *testing.T) {
	t.Parallel()

	// Full content: "AAABBB"
	fullContent := []byte("AAABBB")

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rangeHeader := r.Header.Get("Range")
			if rangeHeader == "bytes=3-" {
				w.Header().
					Set("Content-Range", "bytes 3-5/6")
				w.Header().
					Set("Content-Length", "3")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(fullContent[3:]) // "BBB"
			} else {
				w.Header().
					Set("Content-Length", "6")
				_, _ = w.Write(fullContent)
			}
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	destPath := filepath.Join(destDir, "resume-test.tar.zst")

	// Write partial content first
	err := os.WriteFile(destPath, []byte("AAA"), 0o640)
	require.NoError(t, err)

	path, err := downloadTestSnapshot(
		context.Background(),
		DownloadConfig{
			URL:               server.URL + "/snapshot.tar.zst",
			AllowInsecureHTTP: true,
			DestDir:           destDir,
			Filename:          "resume-test.tar.zst",
		},
	)
	require.NoError(t, err)
	require.Equal(t, destPath, path)

	// Verify the full content
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, fullContent, data)
}

func TestDownloadSnapshotIdleTimeoutUsesConfiguredTimer(t *testing.T) {
	t.Parallel()

	var requestCount atomic.Int32
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			requestCount.Add(1)
			return &http.Response{
				StatusCode:    http.StatusOK,
				Status:        "200 OK",
				Header:        http.Header{"Content-Length": []string{"2"}},
				Body:          &contextBlockingBody{ctx: r.Context()},
				ContentLength: 2,
				Request:       r,
			}, nil
		}),
	}

	ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
	defer cancel()
	_, err := downloadTestSnapshot(ctx, DownloadConfig{
		URL:               "https://example.com/snapshot.tar.zst",
		AllowInsecureHTTP: true,
		DestDir:           t.TempDir(),
		Filename:          "configured-idle-timeout.tar.zst",
		IdleTimeout:       20 * time.Millisecond,
		MaxIdleRetries:    1,
		HTTPClient:        client,
	})
	require.ErrorIs(t, err, errDownloadIdleTimeout)
	require.Contains(t, err.Error(), "writing snapshot data")
	require.Equal(t, int32(2), requestCount.Load())
}

func TestDownloadSnapshotIdleRetriesResetAfterProgress(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// The first and third attempts stall immediately. The second
		// writes three bytes before it stalls, so both later retries
		// require progress to have restored the exhausted budget.
		fullContent := []byte("AAABBB")
		var ranges []string
		idleStalls := 0
		client := &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				ranges = append(ranges, r.Header.Get("Range"))
				stalledBody := func(reader io.Reader) io.ReadCloser {
					return &closeFuncBody{
						Reader: reader,
						close: func() error {
							if errors.Is(context.Cause(r.Context()), errDownloadIdleTimeout) {
								idleStalls++
							}
							return nil
						},
					}
				}
				blocked := &contextBlockingBody{ctx: r.Context()}
				response := &http.Response{
					StatusCode:    http.StatusOK,
					Header:        make(http.Header),
					ContentLength: int64(len(fullContent)),
					Request:       r,
				}
				switch len(ranges) {
				case 1:
					response.Body = stalledBody(blocked)
				case 2:
					response.Body = stalledBody(io.MultiReader(
						bytes.NewReader(fullContent[:3]), blocked,
					))
				case 3, 4:
					response.StatusCode = http.StatusPartialContent
					response.Header.Set("Content-Range", "bytes 3-5/6")
					response.ContentLength = 3
					if len(ranges) == 3 {
						response.Body = stalledBody(blocked)
					} else {
						response.Body = io.NopCloser(bytes.NewReader(fullContent[3:]))
					}
				default:
					return nil, fmt.Errorf(
						"unexpected download request for Range %q",
						ranges[len(ranges)-1],
					)
				}
				response.Header.Set("Content-Length", fmt.Sprint(response.ContentLength))
				return response, nil
			}),
		}

		dir := t.TempDir()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		path, err := downloadTestSnapshot(ctx, DownloadConfig{
			URL:               "https://example.com/snapshot.tar.zst",
			AllowInsecureHTTP: true,
			DestDir:           dir,
			Filename:          "idle-progress-reset.tar.zst",
			ExpectedSize:      int64(len(fullContent)),
			IdleTimeout:       time.Second,
			MaxIdleRetries:    1,
			HTTPClient:        client,
		})
		require.NoError(t, err)
		require.Equal(t, filepath.Join(dir, "idle-progress-reset.tar.zst"), path)
		require.Equal(t, 3, idleStalls)
		require.Equal(t, []string{"", "", "bytes=3-", "bytes=3-"}, ranges)

		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, fullContent, data)
	})
}

func TestDownloadSnapshotRejectsNegativeMaxIdleRetries(t *testing.T) {
	t.Parallel()

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:            "http://example.invalid/snapshot.tar.zst",
		DestDir:        t.TempDir(),
		MaxIdleRetries: -1,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "MaxIdleRetries")
}

// TestDownloadSnapshotRejectsPlainHTTPByDefault proves a plain-HTTP
// artifact URL is rejected before any request is attempted
// (DSA-2026-04-24-03): the aggregator-supplied download location is
// untrusted, so the scheme is checked up front rather than relying on a
// redirect policy, which only governs where a redirect may lead.
func TestDownloadSnapshotRejectsPlainHTTPByDefault(t *testing.T) {
	t.Parallel()

	called := false
	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			w.WriteHeader(http.StatusOK)
		}),
	)
	t.Cleanup(server.Close)

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:     server.URL + "/snapshot.tar.zst",
		DestDir: t.TempDir(),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "must use https")
	require.False(
		t,
		called,
		"no request should reach a rejected plain-HTTP URL",
	)
}

// TestDownloadSnapshotAcceptsHTTPSByDefault proves a well-formed HTTPS
// artifact URL passes scheme validation (the connection itself fails
// against the loopback TLS test server's self-signed certificate, which
// is expected — the point is that it isn't rejected for its scheme).
func TestDownloadSnapshotAcceptsHTTPSByDefault(t *testing.T) {
	t.Parallel()

	server := httptest.NewTLSServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)
	t.Cleanup(server.Close)

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:                 server.URL + "/snapshot.tar.zst",
		DestDir:             t.TempDir(),
		MaxTransientRetries: -1,
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "must use https")
}

// armed reports whether an idle period is currently running. Tests assert on
// it so they can read the timer's state at once, instead of waiting out a
// wall-clock interval and inferring the state from what did not happen.
func (t *idleTimer) armed() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.current != nil
}

// TestIdleTimeoutReaderStopsTimerBetweenReads proves the reader disarms its
// watchdog once a read returns, so a consumer that is slow to ask for the
// next chunk is not mistaken for a stalled transfer. The timeout is long and
// never waited on: the assertion reads the timer's armed state, so the test
// neither pays for the interval nor races it.
func TestIdleTimeoutReaderStopsTimerBetweenReads(t *testing.T) {
	t.Parallel()

	var idleCount atomic.Int32
	timer := newIdleTimer(time.Hour, func() {
		idleCount.Add(1)
	})
	reader := newIdleTimeoutReader(bytes.NewReader([]byte("abc")), timer)
	require.True(t, timer.armed(), "constructor should arm the timer")

	buf := make([]byte, 1)
	n, err := reader.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, []byte("a"), buf)

	require.False(
		t,
		timer.armed(),
		"idle timer should be stopped between reads",
	)
	require.Zero(t, idleCount.Load())
}

func TestIdleTimerRunsCallback(t *testing.T) {
	t.Parallel()

	fired := make(chan struct{})
	timer := newIdleTimer(10*time.Millisecond, func() {
		close(fired)
	})
	t.Cleanup(timer.Stop)

	testutil.RequireReceive(
		t,
		fired,
		testutil.AsyncWait,
		"idle timer callback",
	)
}

func TestDownloadSnapshotTransientRetrySucceeds(t *testing.T) {
	t.Parallel()

	content := []byte("ok-after-transient")
	var requestCount atomic.Int32

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if requestCount.Add(1) == 1 {
				http.Error(
					w,
					"temporarily unavailable",
					http.StatusServiceUnavailable,
				)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(content)))
			_, _ = w.Write(content)
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:                 server.URL + "/snapshot.tar.zst",
		AllowInsecureHTTP:   true,
		DestDir:             destDir,
		Filename:            "transient-retry.tar.zst",
		MaxTransientRetries: 2,
	})
	require.NoError(t, err)
	require.Equal(
		t,
		int32(2),
		requestCount.Load(),
		"expected one retry after transient 503",
	)

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, content, data)
}

func TestDownloadSnapshotTransientRetryExhausted(t *testing.T) {
	t.Parallel()

	var requestCount atomic.Int32

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requestCount.Add(1)
			http.Error(w, "rate limited", http.StatusTooManyRequests)
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:                 server.URL + "/snapshot.tar.zst",
		AllowInsecureHTTP:   true,
		DestDir:             destDir,
		MaxTransientRetries: 2,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "429")
	// 1 original attempt + 2 retries = 3 total requests
	require.Equal(
		t,
		int32(3),
		requestCount.Load(),
		"expected 1 attempt + 2 retries",
	)
}

func TestIsTransientDownloadError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		err       error
		transient bool
	}{
		{
			name:      "nil",
			err:       nil,
			transient: false,
		},
		{
			name:      "errDownloadTransient sentinel",
			err:       fmt.Errorf("wrapped: %w", errDownloadTransient),
			transient: true,
		},
		{
			name: "unexpected EOF",
			err: fmt.Errorf(
				"writing snapshot data: %w",
				io.ErrUnexpectedEOF,
			),
			transient: true,
		},
		{
			name: "connection reset",
			err: fmt.Errorf(
				"downloading snapshot: %w",
				syscall.ECONNRESET,
			),
			transient: true,
		},
		{
			name:      "non-transient error",
			err:       fmt.Errorf("download size mismatch: got 1, want 2"),
			transient: false,
		},
		{
			name:      "idle timeout is not transient",
			err:       fmt.Errorf("stalled: %w", errDownloadIdleTimeout),
			transient: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.transient, isTransientDownloadError(tc.err))
		})
	}
}

func TestDownloadSnapshotSizeMismatch(t *testing.T) {
	t.Parallel()

	content := []byte("short-content")

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(content)
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()

	// Wrong expected size should fail
	_, err := downloadTestSnapshot(
		context.Background(),
		DownloadConfig{
			URL:               server.URL + "/snapshot.tar.zst",
			AllowInsecureHTTP: true,
			DestDir:           destDir,
			Filename:          "bad.tar.zst",
			ExpectedSize:      99999,
		},
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "download size mismatch")
}

func TestDownloadSnapshotBoundsResponseRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		body    string
		expect  int64
		wantErr bool
	}{
		{name: "exact boundary", body: "abc", expect: 3},
		{name: "over boundary", body: "abcdefgh", expect: 3, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responseBody := &trackingDownloadBody{}
			responseBody.reader = *bytes.NewReader([]byte(tc.body))
			client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       responseBody,
					Header:     make(http.Header),
				}, nil
			})}
			path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
				URL:                 "https://example.test/snapshot.tar.zst",
				AllowInsecureHTTP:   true,
				DestDir:             t.TempDir(),
				Filename:            "bounded.tar.zst",
				ExpectedSize:        tc.expect,
				HTTPClient:          client,
				MaxTransientRetries: -1,
			})
			if tc.wantErr {
				require.Error(t, err)
				require.ErrorIs(t, err, ErrDownloadTooLarge)
				require.Contains(t, err.Error(), "exceeds expected size")
				require.Empty(t, path)
				require.LessOrEqual(t, responseBody.read.Load(), tc.expect+1)
				return
			}
			require.NoError(t, err)
			data, readErr := os.ReadFile(path)
			require.NoError(t, readErr)
			require.Equal(t, tc.body, string(data))
			require.Equal(t, tc.expect, responseBody.read.Load())
		})
	}
}

func TestDownloadSnapshotMaxExpectedSizeDoesNotOverflow(t *testing.T) {
	t.Parallel()

	body := &trackingDownloadBody{}
	body.reader = *bytes.NewReader([]byte("x"))
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: body, Header: make(http.Header)}, nil
	})}
	path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:               "https://example.test/snapshot.tar.zst",
		AllowInsecureHTTP: true,
		DestDir:           t.TempDir(),
		Filename:          "max.tar.zst",
		ExpectedSize:      math.MaxInt64,
		MaxBytes:          math.MaxInt64,
		HTTPClient:        client,
	})
	require.ErrorContains(t, err, "download size mismatch")
	require.Equal(t, int64(1), body.read.Load())
	require.Empty(t, path)
}

func TestDownloadSnapshotConfiguredByteLimit(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, prefix, body, contentRange string
		status                           int
		contentLength, wantRead          int64
		wantError, removed               bool
	}{
		{name: "below", body: "ab", status: 200, contentLength: -1, wantRead: 2},
		{name: "exact", body: "abc", status: 200, contentLength: -1, wantRead: 3},
		{name: "stream oversized", body: "abcdefgh", status: 200, contentLength: -1, wantRead: 4, wantError: true, removed: true},
		{name: "header oversized", body: "abcdefgh", status: 200, contentLength: 8, wantError: true},
		{name: "resume exact", prefix: "a", body: "bc", status: 206, contentRange: "bytes 1-2/3", contentLength: -1, wantRead: 2},
		{name: "resume oversized", prefix: "a", body: "bcdefgh", status: 206, contentRange: "bytes 1-7/8", contentLength: -1, wantRead: 3, wantError: true, removed: true},
		{name: "resume header oversized", prefix: "a", body: "bcdefgh", status: 206, contentRange: "bytes 1-7/8", contentLength: math.MaxInt64, wantError: true},
		{name: "range ignored", prefix: "ab", body: "abc", status: 200, contentLength: -1, wantRead: 3},
		{name: "range ignored oversized", prefix: "ab", body: "abcdefgh", status: 200, contentLength: -1, wantRead: 4, wantError: true, removed: true},
		{name: "already complete", prefix: "abc", status: 416, contentRange: "bytes */3", contentLength: -1},
		{name: "existing oversized", prefix: "abcd", status: 416, contentRange: "bytes */4", contentLength: -1, wantError: true, removed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dest := filepath.Join(dir, "archive")
			if tc.prefix != "" {
				require.NoError(t, os.WriteFile(dest, []byte(tc.prefix), 0o600))
			}
			body := &trackingDownloadBody{reader: *bytes.NewReader([]byte(tc.body))}
			requests := 0
			cfg := DownloadConfig{
				URL: "https://example.test/archive", AllowInsecureHTTP: true,
				DestDir: dir, Filename: "archive", MaxBytes: 3,
				HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					requests++
					if tc.prefix != "" {
						require.Equal(t, fmt.Sprintf("bytes=%d-", len(tc.prefix)), r.Header.Get("Range"))
					}
					return &http.Response{StatusCode: tc.status, Body: body,
						ContentLength: tc.contentLength, Header: http.Header{"Content-Range": {tc.contentRange}}}, nil
				})},
			}
			path, err := downloadTestSnapshot(context.Background(), cfg)
			require.Equal(t, tc.wantRead, body.read.Load(), "response read must stay within remaining file budget plus one probe byte")
			if tc.wantError {
				require.ErrorIs(t, err, ErrDownloadTooLarge)
				require.Empty(t, path)
				if tc.removed {
					require.NoFileExists(t, dest)
				}
			} else {
				require.NoError(t, err)
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				want := tc.body
				if tc.status != 200 {
					want = tc.prefix + tc.body
				}
				require.Equal(t, want, string(data))
			}
			wantRequests := 1
			if len(tc.prefix) > 3 {
				wantRequests = 0
			}
			require.Equal(t, wantRequests, requests, "size errors must not retry")
		})
	}
}

func TestDownloadSnapshotRestartByteLimit(t *testing.T) {
	t.Parallel()

	for _, advertised := range []bool{false, true} {
		for _, content := range []string{"abc", "abcdefgh"} {
			t.Run(fmt.Sprintf("advertised=%t/length=%d", advertised, len(content)), func(t *testing.T) {
				dir := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(dir, "archive"), []byte("a"), 0o600))
				body := &trackingDownloadBody{reader: *bytes.NewReader([]byte(content))}
				requests := 0
				path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
					URL: "https://example.test/archive", AllowInsecureHTTP: true,
					DestDir: dir, Filename: "archive", MaxBytes: 3,
					HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						requests++
						if requests == 1 {
							return &http.Response{StatusCode: 206, Body: io.NopCloser(strings.NewReader("ignored")), Header: http.Header{"Content-Range": {"bytes 2-3/4"}}}, nil
						}
						require.Empty(t, r.Header.Get("Range"))
						length := int64(-1)
						if advertised {
							length = int64(len(content))
						}
						return &http.Response{StatusCode: 200, Body: body, ContentLength: length, Header: make(http.Header)}, nil
					})},
				})
				require.Equal(t, 2, requests)
				if len(content) > 3 {
					require.ErrorIs(t, err, ErrDownloadTooLarge)
					wantRead := int64(4)
					if advertised {
						wantRead = 0
					}
					require.Equal(t, wantRead, body.read.Load())
				} else {
					require.NoError(t, err)
					data, err := os.ReadFile(path)
					require.NoError(t, err)
					require.Equal(t, content, string(data))
				}
			})
		}
	}
}

func TestDownloadConfigByteLimit(t *testing.T) {
	t.Parallel()

	require.Equal(t, DefaultMaxDownloadBytes, (DownloadConfig{}).sizeLimit())
	require.Error(t, (DownloadConfig{MaxBytes: -1}).Validate())
	require.ErrorIs(t, (DownloadConfig{MaxBytes: 3, ExpectedSize: 4}).Validate(), ErrDownloadTooLarge)
	require.NoError(t, (DownloadConfig{MaxBytes: math.MaxInt64, ExpectedSize: math.MaxInt64}).Validate())
	require.Equal(t, int64(2), (DownloadConfig{MaxBytes: 3, ExpectedSize: 2}).sizeLimit())
}

// TestDownloadSnapshotRejectsPreexistingSymlinkEscape proves the TOCTOU
// fix: a symlink placed at the download destination
// path *before* the download starts, pointing outside DestDir, must
// not be followed. Before routing file creation through os.Root, a
// plain os.OpenFile(destPath, ...) would re-resolve the path through
// the OS and follow such a symlink, writing attacker-controlled data
// outside DestDir.
func TestDownloadSnapshotRejectsPreexistingSymlinkEscape(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("creating symlinks requires elevated privileges on windows")
	}

	content := []byte("attacker-controlled")
	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(content)
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	outsideDir := t.TempDir()
	outsideTarget := filepath.Join(outsideDir, "pwned.txt")

	require.NoError(
		t,
		os.Symlink(outsideTarget, filepath.Join(destDir, "snapshot.tar.zst")),
	)

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:               server.URL + "/snapshot.tar.zst",
		AllowInsecureHTTP: true,
		DestDir:           destDir,
	})
	require.Error(t, err)
	_, statErr := os.Stat(outsideTarget)
	require.True(
		t,
		os.IsNotExist(statErr),
		"download must not write through the symlink outside DestDir",
	)
}

// TestDownloadSnapshotRefusesSymlinkedDestDir proves downloadSnapshot
// refuses to create/open its destination through a pre-existing symlink
// at DestDir itself, as opposed to the file it writes there (the
// preceding test). A bare os.MkdirAll(cfg.DestDir)+os.OpenRoot(cfg.DestDir)
// would silently succeed and write through such a symlink, because
// neither call inspects what it is binding to before using it.
func TestDownloadSnapshotRefusesSymlinkedDestDir(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("data"))
		}),
	)
	t.Cleanup(server.Close)

	parent := t.TempDir()
	outside := t.TempDir()
	destDir := filepath.Join(parent, "dest")
	requireSymlinkSupport(t, outside, destDir)

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:               server.URL + "/snapshot.tar.zst",
		AllowInsecureHTTP: true,
		DestDir:           destDir,
	})
	require.Error(t, err)

	entries, readErr := os.ReadDir(outside)
	require.NoError(t, readErr)
	assert.Empty(
		t, entries,
		"download must not write through the symlinked DestDir",
	)
}

func TestDownloadSnapshotDefaultFilename(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("data"))
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL:               server.URL + "/snapshot.tar.zst",
		AllowInsecureHTTP: true,
		DestDir:           destDir,
		// Filename is empty, should default to "snapshot.tar.zst"
	})
	require.NoError(t, err)
	require.Equal(
		t,
		filepath.Join(destDir, "snapshot.tar.zst"),
		path,
	)
}

func TestParseContentRangeStart(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		header string
		want   int64
	}{
		{
			name:   "valid range",
			header: "bytes 1024-2047/4096",
			want:   1024,
		},
		{
			name:   "start at zero",
			header: "bytes 0-999/1000",
			want:   0,
		},
		{
			name:   "large offset",
			header: "bytes 1073741824-2147483647/3221225472",
			want:   1073741824,
		},
		{
			name:   "unknown total",
			header: "bytes 512-1023/*",
			want:   512,
		},
		{
			name:   "empty header",
			header: "",
			want:   -1,
		},
		{
			name:   "missing bytes prefix",
			header: "1024-2047/4096",
			want:   -1,
		},
		{
			name:   "no dash",
			header: "bytes 1024",
			want:   -1,
		},
		{
			name:   "non-numeric start",
			header: "bytes abc-2047/4096",
			want:   -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseContentRangeStart(tt.header)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestDownloadSnapshotResumeContentRangeMismatch(t *testing.T) {
	t.Parallel()

	// Server returns 206 but with the wrong Content-Range start
	// offset. The downloader should detect this and restart from
	// scratch.
	fullContent := []byte("XXXYYYZZZ")

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rangeHeader := r.Header.Get("Range")
			if rangeHeader != "" {
				// Return 206 with a mismatched start
				// offset (0 instead of requested 3).
				w.Header().Set(
					"Content-Range",
					fmt.Sprintf(
						"bytes 0-%d/%d",
						len(fullContent)-1,
						len(fullContent),
					),
				)
				w.Header().Set(
					"Content-Length",
					fmt.Sprintf("%d", len(fullContent)),
				)
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(fullContent)
				return
			}
			// Full download on retry
			w.Header().Set(
				"Content-Length",
				fmt.Sprintf("%d", len(fullContent)),
			)
			_, _ = w.Write(fullContent)
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	destPath := filepath.Join(destDir, "mismatch-test.tar.zst")

	// Write partial content that does not match what the server
	// returns in Content-Range
	err := os.WriteFile(destPath, []byte("XXX"), 0o640)
	require.NoError(t, err)

	path, err := downloadTestSnapshot(
		context.Background(),
		DownloadConfig{
			URL:               server.URL + "/snapshot.tar.zst",
			AllowInsecureHTTP: true,
			DestDir:           destDir,
			Filename:          "mismatch-test.tar.zst",
		},
	)
	require.NoError(t, err)
	require.Equal(t, destPath, path)

	// The file should contain the full content from the restart,
	// not a corrupted partial+append.
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, fullContent, data)
}

func TestDownloadSnapshotResumeMissingContentRange(t *testing.T) {
	t.Parallel()

	// Server returns 206 without a Content-Range header. The
	// downloader should treat this as a mismatch (since
	// parseContentRangeStart returns -1) and restart from scratch.
	fullContent := []byte("ABCDEFGH")

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rangeHeader := r.Header.Get("Range")
			if rangeHeader != "" {
				// Return 206 without Content-Range header
				w.Header().Set(
					"Content-Length",
					fmt.Sprintf("%d", len(fullContent)),
				)
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(fullContent)
				return
			}
			// Full download on retry
			w.Header().Set(
				"Content-Length",
				fmt.Sprintf("%d", len(fullContent)),
			)
			_, _ = w.Write(fullContent)
		}),
	)
	t.Cleanup(server.Close)

	destDir := t.TempDir()
	destPath := filepath.Join(destDir, "no-range.tar.zst")

	// Write partial content
	err := os.WriteFile(destPath, []byte("ABCD"), 0o640)
	require.NoError(t, err)

	path, err := downloadTestSnapshot(
		context.Background(),
		DownloadConfig{
			URL:               server.URL + "/snapshot.tar.zst",
			AllowInsecureHTTP: true,
			DestDir:           destDir,
			Filename:          "no-range.tar.zst",
		},
	)
	require.NoError(t, err)
	require.Equal(t, destPath, path)

	// Should be the full content from the restarted download
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, fullContent, data)
}

// createTestArchive creates a zstd-compressed tar archive in memory
// containing the specified files.
func createTestArchive(
	t *testing.T,
	files map[string]string,
) []byte {
	t.Helper()
	var buf bytes.Buffer

	zw, err := zstd.NewWriter(&buf)
	require.NoError(t, err)

	tw := tar.NewWriter(zw)

	for name, content := range files {
		hdr := &tar.Header{
			Name: name,
			Mode: 0o640,
			Size: int64(len(content)),
		}
		err := tw.WriteHeader(hdr)
		require.NoError(t, err)
		_, err = tw.Write([]byte(content))
		require.NoError(t, err)
	}

	err = tw.Close()
	require.NoError(t, err)
	err = zw.Close()
	require.NoError(t, err)

	return buf.Bytes()
}

func TestExtractArchiveZstdLimits(t *testing.T) {
	t.Parallel()

	archive := createTestArchive(t, map[string]string{"payload": strings.Repeat("x", 4096)})
	var frame zstd.Header
	require.NoError(t, frame.Decode(archive))
	require.True(t, frame.SingleSegment)
	require.Greater(t, frame.FrameContentSize, uint64(1024))
	require.Less(t, frame.FrameContentSize, uint64(1<<20))
	archivePath := filepath.Join(t.TempDir(), "archive.tar.zst")
	require.NoError(t, os.WriteFile(archivePath, archive, 0o600))
	for _, tc := range []struct {
		name           string
		window, memory uint64
		wantError      bool
	}{
		{name: "valid", window: 1 << 20, memory: 1 << 20},
		{name: "window exceeded", window: 1024, memory: 1 << 20, wantError: true},
		{name: "memory exceeded", window: 1 << 20, memory: 1024, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "extracted")
			err := extractTestArchive(t.Context(), archivePath, dir, nil, func(cfg *extractConfig) {
				cfg.maxZstdWindowSize = tc.window
				cfg.maxZstdMemory = tc.memory
			})
			if tc.wantError {
				// For a single-segment frame, the pinned decoder derives the
				// window from FCS. Both the memory check in framedec.reset
				// and the async window check return ErrDecoderSizeExceeded.
				require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)
				require.NoDirExists(t, dir)
			} else {
				require.NoError(t, err)
				data, err := os.ReadFile(filepath.Join(dir, "payload"))
				require.NoError(t, err)
				require.Equal(t, strings.Repeat("x", 4096), string(data))
			}
		})
	}
}

func TestExtractArchive(t *testing.T) {
	t.Parallel()

	files := map[string]string{
		"immutable/00000.chunk":     "chunk0 data",
		"immutable/00000.primary":   "primary0 data",
		"immutable/00000.secondary": "secondary0 data",
		"immutable/00001.chunk":     "chunk1 data",
	}

	archiveData := createTestArchive(t, files)

	tmpDir := t.TempDir()
	archivePath := filepath.Join(tmpDir, "test.tar.zst")
	err := os.WriteFile(archivePath, archiveData, 0o640)
	require.NoError(t, err)

	extractDir := filepath.Join(tmpDir, "extracted")
	err = extractTestArchive(
		context.Background(),
		archivePath,
		extractDir,
		nil,
	)
	require.NoError(t, err)

	// Verify extracted files
	for name, content := range files {
		data, err := os.ReadFile(
			filepath.Join(extractDir, name),
		)
		require.NoError(t, err)
		require.Equal(t, content, string(data))
	}
}

func TestExtractArchiveDirectoryTraversal(t *testing.T) {
	t.Parallel()

	// Create an archive with a path traversal attempt
	archiveData := createTestArchive(t, map[string]string{
		"../../../etc/passwd": "evil",
	})

	tmpDir := t.TempDir()
	archivePath := filepath.Join(tmpDir, "evil.tar.zst")
	err := os.WriteFile(archivePath, archiveData, 0o640)
	require.NoError(t, err)

	extractDir := filepath.Join(tmpDir, "extracted")
	err = extractTestArchive(context.Background(), archivePath, extractDir, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid path")
}

func TestExtractArchiveWithDirectories(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer

	zw, err := zstd.NewWriter(&buf)
	require.NoError(t, err)

	tw := tar.NewWriter(zw)

	// Add a directory entry
	err = tw.WriteHeader(&tar.Header{
		Name:     "db/",
		Typeflag: tar.TypeDir,
		Mode:     0o750,
	})
	require.NoError(t, err)

	// Add a file in the directory
	content := "file content"
	err = tw.WriteHeader(&tar.Header{
		Name: "db/test.txt",
		Mode: 0o640,
		Size: int64(len(content)),
	})
	require.NoError(t, err)
	_, err = tw.Write([]byte(content))
	require.NoError(t, err)

	err = tw.Close()
	require.NoError(t, err)
	err = zw.Close()
	require.NoError(t, err)

	tmpDir := t.TempDir()
	archivePath := filepath.Join(tmpDir, "dirs.tar.zst")
	err = os.WriteFile(archivePath, buf.Bytes(), 0o640)
	require.NoError(t, err)

	extractDir := filepath.Join(tmpDir, "extracted")
	err = extractTestArchive(context.Background(), archivePath, extractDir, nil)
	require.NoError(t, err)

	data, err := os.ReadFile(
		filepath.Join(extractDir, "db", "test.txt"),
	)
	require.NoError(t, err)
	require.Equal(t, content, string(data))
}

func TestValidRelPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		path  string
		valid bool
	}{
		{"normal file", "immutable/00000.chunk", true},
		{"nested path", "db/immutable/00000.chunk", true},
		{"parent traversal", "../etc/passwd", false},
		{"embedded traversal", "foo/../bar", false},
		{"standalone dotdot", "..", false},
		{"trailing dotdot", "foo/..", false},
		{"absolute path", "/etc/passwd", false},
		{"backslash", `foo\bar`, false},
		{"empty", "", false},
		{"dot", ".", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.valid, validRelPath(tt.path))
		})
	}
}

// TestDownloadSnapshotRangeNotSatisfiableMismatchDiscardsPartial pins that a
// 416 whose total disagrees with the partial removes the partial. Keeping it
// would make every later attempt, mirror, and restart resume the same prefix
// and fail on the same 416.
func TestDownloadSnapshotRangeNotSatisfiableMismatchDiscardsPartial(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dest := filepath.Join(dir, "archive")
	require.NoError(t, os.WriteFile(dest, []byte("ab"), 0o600))
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusRequestedRangeNotSatisfiable,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Header:     http.Header{"Content-Range": {"bytes */3"}},
		}, nil
	})}
	path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL: "https://example.test/archive", AllowInsecureHTTP: true,
		DestDir: dir, Filename: "archive", HTTPClient: client,
		MaxTransientRetries: -1,
	})
	require.ErrorContains(t, err, "existing file size mismatch")
	require.Empty(t, path)
	require.NoFileExists(t, dest)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "staging files must not be left behind")
}

// A server may omit Content-Range from a 416 response when a resume offset
// equals the object's length. Without an expected size, the cached prefix
// cannot be trusted as complete and must be replaced by a fresh download.
func TestDownloadSnapshotRangeNotSatisfiableWithoutSizeRestarts(t *testing.T) {
	t.Parallel()
	cached := []byte("cached archive")
	content := []byte("fresh archive")
	dir := t.TempDir()
	dest := filepath.Join(dir, "archive")
	require.NoError(t, os.WriteFile(dest, cached, 0o600))

	var ranges []string
	cachePreservedOnRestart := false
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		ranges = append(ranges, req.Header.Get("Range"))
		if req.Header.Get("Range") != "" {
			return &http.Response{
				StatusCode: http.StatusRequestedRangeNotSatisfiable,
				Body:       io.NopCloser(strings.NewReader("range rejected")),
				Header:     make(http.Header),
			}, nil
		}
		got, err := os.ReadFile(dest)
		cachePreservedOnRestart = err == nil && bytes.Equal(got, cached)
		return &http.Response{
			StatusCode:    http.StatusOK,
			Body:          io.NopCloser(bytes.NewReader(content)),
			ContentLength: int64(len(content)),
			Header:        make(http.Header),
		}, nil
	})}

	path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL: "https://example.test/archive", AllowInsecureHTTP: true,
		DestDir: dir, Filename: "archive", HTTPClient: client,
		MaxTransientRetries: -1,
	})
	require.NoError(t, err)
	require.Equal(
		t,
		[]string{fmt.Sprintf("bytes=%d-", len(cached)), ""},
		ranges,
	)
	require.True(t, cachePreservedOnRestart)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, content, got)
}

// A failed restart must leave the named cache untouched. The first response
// closes after another writer replaces that name, pinning that the downloader
// never removes a path based on an earlier inode inspection.
func TestDownloadSnapshotFailedRestartPreservesNamedCache(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dest := filepath.Join(dir, "archive")
	replacement := filepath.Join(dir, "replacement")
	require.NoError(t, os.WriteFile(dest, []byte("cached archive"), 0o600))
	require.NoError(t, os.WriteFile(replacement, []byte("replacement"), 0o600))

	var replaceErr error
	var once sync.Once
	requests := 0
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		requests++
		if requests == 1 {
			return &http.Response{
				StatusCode: http.StatusRequestedRangeNotSatisfiable,
				Body: &closeFuncBody{
					Reader: strings.NewReader("range rejected"),
					close: func() error {
						once.Do(func() {
							replaceErr = os.Rename(replacement, dest)
						})
						return replaceErr
					},
				},
				Header: make(http.Header),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Body:       io.NopCloser(strings.NewReader("retry failed")),
			Header:     make(http.Header),
		}, nil
	})}

	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL: "https://example.test/archive", AllowInsecureHTTP: true,
		DestDir: dir, Filename: "archive", HTTPClient: client,
		MaxTransientRetries: -1,
	})
	require.ErrorContains(t, err, "restart download failed with status 500")
	require.NoError(t, replaceErr)
	got, err := os.ReadFile(dest)
	require.NoError(t, err)
	require.Equal(t, []byte("replacement"), got)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "archive", entries[0].Name())
}

func TestDownloadSnapshotCancelledRestartPreservesNamedCache(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dest := filepath.Join(dir, "archive")
	cached := []byte("cached archive")
	require.NoError(t, os.WriteFile(dest, cached, 0o600))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	requests := 0
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests++
		if requests == 1 {
			return &http.Response{
				StatusCode: http.StatusRequestedRangeNotSatisfiable,
				Body: &closeFuncBody{
					Reader: strings.NewReader("range rejected"),
					close: func() error {
						cancel()
						return nil
					},
				},
				Header: make(http.Header),
			}, nil
		}
		return nil, req.Context().Err()
	})}

	_, err := downloadTestSnapshot(ctx, DownloadConfig{
		URL: "https://example.test/archive", AllowInsecureHTTP: true,
		DestDir: dir, Filename: "archive", HTTPClient: client,
		MaxTransientRetries: -1,
	})
	require.ErrorIs(t, err, context.Canceled)
	got, err := os.ReadFile(dest)
	require.NoError(t, err)
	require.Equal(t, cached, got)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "archive", entries[0].Name())
}

// TestDownloadSnapshotFreeSpaceFailureDiscardsPartials pins that a download
// stopped by the free-space reserve leaves neither its staging file nor the
// owned partial it resumed from, so disk pressure does not persist.
func TestDownloadSnapshotFreeSpaceFailureDiscardsPartials(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		prefix          string
		bytesUntilCheck int64
		ranges          []string
	}{
		{name: "fresh body", ranges: []string{""}},
		{name: "resume prefix", prefix: "a"},
		{name: "resumed body", prefix: "a", bytesUntilCheck: 1, ranges: []string{"bytes=1-"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.prefix != "" && runtime.GOOS == "windows" {
				t.Skip("download resume ownership cannot be established on Windows")
			}
			dir := t.TempDir()
			if tc.prefix != "" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "archive"), []byte(tc.prefix), 0o600))
			}
			var ranges []string
			_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
				URL: "https://example.test/archive", AllowInsecureHTTP: true,
				DestDir: dir, Filename: "archive",
				HTTPClient:          rangeServingClient([]byte("abc"), &ranges),
				MaxTransientRetries: -1,
				spaceBudget: &downloadSpaceBudget{
					bytesUntilCheck:  tc.bytesUntilCheck,
					freeSpaceReserve: math.MaxUint64 / 2,
					filesystemPath:   dir,
				},
			})
			require.ErrorIs(t, err, errDownloadFreeSpace)
			require.Equal(t, tc.ranges, ranges)
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

// rangeServingClient serves body, honoring an open-ended Range request with a
// 206, and records every Range header it receives.
func rangeServingClient(body []byte, ranges *[]string) *http.Client {
	return &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rng := req.Header.Get("Range")
		*ranges = append(*ranges, rng)
		var start int
		if _, err := fmt.Sscanf(rng, "bytes=%d-", &start); err == nil &&
			start > 0 && start < len(body) {
			return &http.Response{
				StatusCode:    http.StatusPartialContent,
				Body:          io.NopCloser(bytes.NewReader(body[start:])),
				ContentLength: int64(len(body) - start),
				Header: http.Header{"Content-Range": {fmt.Sprintf(
					"bytes %d-%d/%d", start, len(body)-1, len(body),
				)}},
			}, nil
		}
		return &http.Response{
			StatusCode:    http.StatusOK,
			Body:          io.NopCloser(bytes.NewReader(body)),
			ContentLength: int64(len(body)),
			Header:        make(http.Header),
		}, nil
	})}
}

// TestDownloadSnapshotDoesNotResumeFromHardLink pins that a destination with
// more than one link is never used as a resume prefix: a hard link would let
// another file's contents become the head of the published artifact. The
// download restarts from zero, and publishing replaces only the link.
func TestDownloadSnapshotDoesNotResumeFromHardLink(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	other := filepath.Join(dir, "other")
	require.NoError(t, os.WriteFile(other, []byte("xy"), 0o600))
	if err := os.Link(other, filepath.Join(dir, "archive")); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	var ranges []string
	path, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL: "https://example.test/archive", AllowInsecureHTTP: true,
		DestDir: dir, Filename: "archive",
		HTTPClient:          rangeServingClient([]byte("abc"), &ranges),
		MaxTransientRetries: -1,
	})
	require.NoError(t, err)
	require.Equal(t, []string{""}, ranges, "a hard-linked partial must not be resumed")
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "abc", string(got))
	got, err = os.ReadFile(other)
	require.NoError(t, err)
	require.Equal(t, "xy", string(got), "the other link must be left untouched")
}

// A native filesystem ENOSPC must discard the owned partial for either
// download copy phase, just like the reserve exercised end to end above.
func TestDownloadFilesystemENOSPCDiscardsOwnedPartial(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "archive")
	require.NoError(t, os.WriteFile(path, []byte("a"), 0o600))
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	writeErr := &os.PathError{Op: "write", Path: "staging", Err: syscall.ENOSPC}

	require.True(t, discardDownloadPartialOnSpaceError(root, "archive", false, writeErr))
	require.FileExists(t, path, "an unowned cache entry stays intact")
	require.True(t, discardDownloadPartialOnSpaceError(root, "archive", true, writeErr))
	require.NoFileExists(t, path, "filesystem ENOSPC must discard the owned partial")
}

// TestOpenResumePrefixRechecksOpenedPartial pins that the resume policy is
// applied to the file actually opened, not only to what Lstat saw: a hard
// link or a size change landing between the two must not let the partial be
// resumed, because the opened file is no longer the singly linked prefix the
// inspection approved.
func TestOpenResumePrefixRechecksOpenedPartial(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("download resume ownership cannot be established on Windows")
	}
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, dir string)
	}{
		{name: "hard link added", change: func(t *testing.T, dir string) {
			if err := os.Link(
				filepath.Join(dir, "archive"), filepath.Join(dir, "other"),
			); err != nil {
				t.Skipf("hard links unavailable: %v", err)
			}
		}},
		{name: "partial grew", change: func(t *testing.T, dir string) {
			f, err := os.OpenFile(
				filepath.Join(dir, "archive"), os.O_APPEND|os.O_WRONLY, 0,
			)
			require.NoError(t, err)
			_, err = f.Write([]byte("z"))
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "archive"), []byte("x"), 0o600))
			root, err := os.OpenRoot(dir)
			require.NoError(t, err)
			t.Cleanup(func() { _ = root.Close() })
			inspected, err := root.Lstat("archive")
			require.NoError(t, err)
			require.True(t, downloadFileOwnedByProcess(inspected))

			tc.change(t, dir)
			source := openResumePrefix(root, "archive", inspected)
			if source != nil {
				_ = source.Close()
			}
			require.Nil(t, source, "the changed partial must not be resumed")
		})
	}
}

// TestDownloadSnapshotRemovesStaleStagingFiles pins that staging files left
// by a crashed process are swept before the download starts, while a recent
// one (which may belong to a live transfer) and unrelated entries stay.
func TestDownloadSnapshotRemovesStaleStagingFiles(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("staging ownership cannot be established on windows")
	}
	dir := t.TempDir()
	old := time.Now().Add(-time.Hour)
	for name, aged := range map[string]bool{
		"archive.partial-old":   true,
		"archive.partial-fresh": false,
		"other.partial-old":     true,
	} {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte("x"), 0o600))
		if aged {
			require.NoError(t, os.Chtimes(p, old, old))
		}
	}
	var ranges []string
	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL: "https://example.test/archive", AllowInsecureHTTP: true,
		DestDir: dir, Filename: "archive",
		HTTPClient:          rangeServingClient([]byte("abc"), &ranges),
		MaxTransientRetries: -1,
	})
	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(dir, "archive.partial-old"))
	require.FileExists(t, filepath.Join(dir, "archive.partial-fresh"))
	require.FileExists(t, filepath.Join(dir, "other.partial-old"))
}

// TestDownloadSnapshotKeepsStagingWhenIdleDetectionDisabled pins that no
// staging file is swept when idle detection is disabled: a live transfer may
// then go unwritten indefinitely, so no age proves a file abandoned.
func TestDownloadSnapshotKeepsStagingWhenIdleDetectionDisabled(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("staging ownership cannot be established on windows")
	}
	dir := t.TempDir()
	p := filepath.Join(dir, "archive.partial-stalled")
	require.NoError(t, os.WriteFile(p, []byte("x"), 0o600))
	old := time.Now().Add(-24 * time.Hour)
	require.NoError(t, os.Chtimes(p, old, old))
	var ranges []string
	_, err := downloadTestSnapshot(context.Background(), DownloadConfig{
		URL: "https://example.test/archive", AllowInsecureHTTP: true,
		DestDir: dir, Filename: "archive",
		HTTPClient:          rangeServingClient([]byte("abc"), &ranges),
		IdleTimeout:         -1,
		MaxTransientRetries: -1,
	})
	require.NoError(t, err)
	require.FileExists(t, p)
}
