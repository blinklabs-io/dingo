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

package tlsutil

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
)

// Reloader holds a value loaded from one or more files and loads it again
// when any of them changes on disk, so a rotated certificate, key or CA
// bundle takes effect on the next TLS handshake without a restart.
//
// A file counts as changed when os.Stat reports a different file (a new
// inode, as when a Kubernetes Secret volume swaps its ..data symlink or a
// writer renames a temporary file into place), a different modification
// time, or a different size. A replacement that reuses the freed inode of
// the loaded file, keeps its size and lands within the same tick of the file
// system's timestamp clock looks unchanged; rotations are far enough apart
// that this does not arise.
//
// A load that fails -- a half-written file, or a certificate already
// replaced while its key is not yet -- keeps the last value that loaded,
// logs a warning once for that state of the files, and is tried again only
// once a file changes again.
//
// Get is safe for concurrent use.
type Reloader[T any] struct {
	name   string
	paths  []string
	load   func() (T, error)
	logger *slog.Logger

	mu      sync.Mutex
	current T
	// loaded is the state of the files current was loaded from; failed is
	// the state a load last failed for, nil when the last load succeeded.
	loaded  []os.FileInfo
	failed  []os.FileInfo
	statErr string
}

// NewReloader loads the value once and returns an error if that fails, so a
// missing or invalid file is reported at startup exactly as a one-time load
// would report it. name describes the value in log messages. A nil logger
// selects slog.Default.
func NewReloader[T any](
	name string,
	paths []string,
	load func() (T, error),
	logger *slog.Logger,
) (*Reloader[T], error) {
	if logger == nil {
		logger = slog.Default()
	}
	// The files are examined before they are read, so a change landing
	// between the two is seen as a change by the next Get.
	stamps, statErr := statFiles(paths)
	value, err := load()
	if err != nil {
		return nil, err
	}
	if statErr != nil {
		return nil, statErr
	}
	return &Reloader[T]{
		name:    name,
		paths:   append([]string(nil), paths...),
		load:    load,
		logger:  logger,
		current: value,
		loaded:  stamps,
	}, nil
}

// Get returns the current value, loading it again first when a file changed
// since the last load.
func (r *Reloader[T]) Get() T {
	r.mu.Lock()
	defer r.mu.Unlock()
	stamps, err := statFiles(r.paths)
	if err != nil {
		// A file that is briefly missing mid-swap keeps the last value.
		if msg := err.Error(); msg != r.statErr {
			r.statErr = msg
			r.logger.Warn(
				"cannot check "+r.name+" for changes; keeping the loaded one",
				"error", err,
			)
		}
		return r.current
	}
	r.statErr = ""
	if sameFiles(stamps, r.loaded) ||
		(r.failed != nil && sameFiles(stamps, r.failed)) {
		return r.current
	}
	value, err := r.load()
	if err != nil {
		r.failed = stamps
		r.logger.Warn(
			"failed to reload "+r.name+"; keeping the loaded one",
			"error", err,
		)
		return r.current
	}
	r.current = value
	r.loaded = stamps
	r.failed = nil
	r.logger.Info("reloaded "+r.name, "files", r.paths)
	return r.current
}

func statFiles(paths []string) ([]os.FileInfo, error) {
	ret := make([]os.FileInfo, len(paths))
	for i, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		ret[i] = info
	}
	return ret, nil
}

func sameFiles(a, b []os.FileInfo) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !os.SameFile(a[i], b[i]) ||
			!a[i].ModTime().Equal(b[i].ModTime()) ||
			a[i].Size() != b[i].Size() {
			return false
		}
	}
	return true
}

// NewKeyPairReloader loads the PEM certificate and key at certFile and
// keyFile, and loads them again whenever either changes. The initial load
// returns tls.LoadX509KeyPair's error unchanged, and rejects files with
// trailing non-PEM or unterminated PEM blocks so a partially written chain
// never replaces the last good keypair.
func NewKeyPairReloader(
	certFile, keyFile string,
	logger *slog.Logger,
) (*Reloader[*tls.Certificate], error) {
	return NewReloader(
		"TLS keypair",
		[]string{certFile, keyFile},
		func() (*tls.Certificate, error) {
			certPEM, err := os.ReadFile(certFile)
			if err != nil {
				return nil, err
			}
			keyPEM, err := os.ReadFile(keyFile)
			if err != nil {
				return nil, err
			}
			cert, err := tls.X509KeyPair(certPEM, keyPEM)
			if err != nil {
				return nil, err
			}
			if err := checkNoTrailingPEM(certFile, certPEM); err != nil {
				return nil, err
			}
			if err := checkNoTrailingPEM(keyFile, keyPEM); err != nil {
				return nil, err
			}
			return &cert, nil
		},
		logger,
	)
}

func checkNoTrailingPEM(path string, pemBytes []byte) error {
	for rest := pemBytes; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			if len(bytes.TrimSpace(rest)) > 0 {
				return fmt.Errorf(
					"%s holds trailing or truncated PEM data", path,
				)
			}
			return nil
		}
	}
}

// LoadCertPool reads a PEM bundle of CA certificates. Unlike
// x509.CertPool.AppendCertsFromPEM, which skips a block it cannot parse, it
// fails on any block that is not a parseable certificate: a CA dropped that
// way would fail its peers' handshakes with nothing reported.
func LoadCertPool(path string) (*x509.CertPool, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	count := 0
	for rest := pemBytes; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			if len(bytes.TrimSpace(rest)) > 0 {
				return nil, fmt.Errorf(
					"%s holds trailing or truncated PEM data", path,
				)
			}
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf(
				"%s holds a %q block; only certificates are allowed",
				path, block.Type,
			)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("%s: certificate %d: %w", path, count+1, err)
		}
		pool.AddCert(cert)
		count++
	}
	if count == 0 {
		return nil, fmt.Errorf("%s holds no PEM certificate", path)
	}
	return pool, nil
}

// NewCertPoolReloader loads the CA bundle at path with load (LoadCertPool
// when nil), and loads it again whenever the file changes. A bundle that
// holds both an outgoing and an incoming CA lets peers move from one to the
// other with no restart.
func NewCertPoolReloader(
	name, path string,
	load func(string) (*x509.CertPool, error),
	logger *slog.Logger,
) (*Reloader[*x509.CertPool], error) {
	if load == nil {
		load = LoadCertPool
	}
	return NewReloader(
		name,
		[]string{path},
		func() (*x509.CertPool, error) { return load(path) },
		logger,
	)
}

// ReloadableServerTLS is the reloadable material a TLS server presents and
// verifies.
type ReloadableServerTLS struct {
	// KeyPair is the server certificate and key. It is required.
	KeyPair *Reloader[*tls.Certificate]
	// ClientCAs, when set, verifies client certificates under ClientAuth.
	// When nil, the server asks for no client certificate.
	ClientCAs  *Reloader[*x509.CertPool]
	ClientAuth tls.ClientAuthType
}

// InstallServerTLS makes server present material's current keypair, and
// verify clients against its current CA pool, on every new handshake. It
// applies ServerConfig's version floor and replaces, rather than wraps, any
// callback an earlier call installed, so calling it again for a reused
// server leaves one set of files in effect.
//
// The handshake configuration is a copy of server.TLSConfig taken here;
// later edits to server.TLSConfig do not reach handshakes. Callers serve
// with server.ServeTLS(ln, "", ""), as they did when the keypair was loaded
// once.
func InstallServerTLS(server *http.Server, material ReloadableServerTLS) {
	base := server.TLSConfig
	if base == nil {
		base = &tls.Config{}
	}
	base.GetConfigForClient = nil
	// The startup keypair stays in Certificates, which ServeTLS checks to
	// decide that no certificate files need loading. Handshakes use the
	// config GetConfigForClient returns, never this one: GetCertificate
	// would not do, because crypto/tls skips it for a client that sends no
	// server name (one dialing an IP address) whenever Certificates is set.
	base.Certificates = []tls.Certificate{*material.KeyPair.Get()}
	if material.ClientCAs != nil {
		base.ClientCAs = material.ClientCAs.Get()
		base.ClientAuth = material.ClientAuth
	}
	base = ServerConfig(base)
	template := base.Clone()
	base.GetConfigForClient = func(
		*tls.ClientHelloInfo,
	) (*tls.Config, error) {
		cfg := template.Clone()
		cfg.Certificates = []tls.Certificate{*material.KeyPair.Get()}
		if material.ClientCAs != nil {
			cfg.ClientCAs = material.ClientCAs.Get()
		}
		cfg.NextProtos = serverNextProtos(server, template.NextProtos)
		return cfg, nil
	}
	server.TLSConfig = base
}

// serverNextProtos is the ALPN list for a handshake config returned by
// GetConfigForClient. That config replaces the one ServeTLS built, which is
// where net/http adds "h2" and "http/1.1", so they are added here the same
// way: "h2" when the server registered an HTTP/2 handler (which ServeTLS
// does before it accepts a connection, unless HTTP/2 is disabled) and
// "http/1.1" when the server serves HTTP/1.
func serverNextProtos(server *http.Server, configured []string) []string {
	ret := make([]string, 0, len(configured)+2)
	for _, proto := range configured {
		if proto != "h2" && proto != "http/1.1" {
			ret = append(ret, proto)
		}
	}
	if _, ok := server.TLSNextProto["h2"]; ok {
		ret = append(ret, "h2")
	}
	if p := server.Protocols; p == nil || p.HTTP1() ||
		*p == (http.Protocols{}) {
		ret = append(ret, "http/1.1")
	}
	return ret
}
