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

package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/devnetfaucet"
	"github.com/blinklabs-io/dingo/internal/devnetkeys"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

const (
	devnetGenesisLeadTime = 30 * time.Second
	devnetStateMarker     = ".dingo-devnet-state"
	devnetStateLock       = ".dingo-devnet.lock"
	devnetStateVersion    = "dingo-devnet-state-v1\n"
	devnetSocketName      = "dingo.socket"
	// devnetPipePrefix is the namespace Windows named pipes live in.
	devnetPipePrefix = `\\.\pipe\`
	// devnetSocketStagingReserve covers the "/<random>/s" suffix of the
	// private staging path the listener binds before publishing the socket;
	// that path, not the published one, is the longest the platform sees.
	devnetSocketStagingReserve = 16
)

var errDevnetStateInUse = errors.New("devnet state is already in use")

type devnetSignalCause struct {
	signal os.Signal
}

func (cause devnetSignalCause) Error() string {
	return "received " + cause.signal.String()
}

var devnetOptions struct {
	dataDir       string
	reset         bool
	faucetAddress string
}

type localDevnetConfig struct {
	RunMode                       string `yaml:"runMode"`
	Network                       string `yaml:"network"`
	NetworkMagic                  uint32 `yaml:"networkMagic"`
	BindAddr                      string `yaml:"bindAddr"`
	DatabasePath                  string `yaml:"databasePath"`
	CardanoConfig                 string `yaml:"cardanoConfig"`
	SocketPath                    string `yaml:"socketPath"`
	BlockProducer                 bool   `yaml:"blockProducer"`
	ShelleyVRFKey                 string `yaml:"shelleyVrfKey"`
	ShelleyKESKey                 string `yaml:"shelleyKesKey"`
	ShelleyOperationalCertificate string `yaml:"shelleyOperationalCertificate"`
}

func devnetCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "devnet",
		Short: "Run a single-node Cardano devnet",
		Args:  cobra.NoArgs,
		RunE:  devnetRun,
	}
	cmd.Flags().StringVar(
		&devnetOptions.dataDir,
		"data-dir",
		"",
		"persist devnet state in this directory for reuse between runs",
	)
	cmd.Flags().BoolVar(
		&devnetOptions.reset,
		"reset",
		false,
		"reset the saved devnet chain before starting",
	)
	cmd.Flags().StringVar(
		&devnetOptions.faucetAddress,
		"faucet-address",
		"127.0.0.1:3010",
		"address serving the devnet faucet (empty disables it)",
	)
	return cmd
}

func devnetRun(cmd *cobra.Command, _ []string) (retErr error) {
	persistent := devnetOptions.dataDir != ""
	if devnetOptions.reset && !persistent {
		return errors.New("--reset requires --data-dir")
	}
	runDir, err := devnetRunDirectory(devnetOptions.dataDir)
	if err != nil {
		return err
	}
	if !persistent {
		defer func() {
			if err := os.RemoveAll(runDir); err != nil {
				retErr = errors.Join(
					retErr,
					fmt.Errorf("removing temporary devnet directory: %w", err),
				)
			}
		}()
	}
	startTime := time.Now().
		UTC().
		Add(devnetGenesisLeadTime).
		Truncate(time.Second)
	releaseStateLock, err := prepareLockedDevnetState(
		runDir,
		persistent,
		devnetOptions.reset,
		startTime,
	)
	if err != nil {
		return err
	}
	defer func() {
		if err := releaseStateLock(); err != nil {
			retErr = errors.Join(
				retErr,
				fmt.Errorf("releasing devnet state lock: %w", err),
			)
		}
	}()
	configPath := filepath.Join(runDir, "dingo.yaml")
	socketPath, err := devnetSocketPath(runDir)
	if err != nil {
		return err
	}
	removeSocketDir, err := ensureDevnetSocketDir(socketPath, runDir)
	if err != nil {
		return err
	}
	defer func() {
		if err := removeSocketDir(); err != nil {
			retErr = errors.Join(retErr, err)
		}
	}()

	executable, err := os.Executable()
	if err != nil {
		return fmt.Errorf("locating dingo executable: %w", err)
	}

	signalCtx, cancelSignal := context.WithCancelCause(cmd.Context())
	defer cancelSignal(nil)
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, devnetSignals()...)
	defer signal.Stop(signals)
	go func() {
		select {
		case received := <-signals:
			cancelSignal(devnetSignalCause{signal: received})
		case <-signalCtx.Done():
		}
	}()

	var faucetListener net.Listener
	if devnetOptions.faucetAddress != "" {
		faucetListener, err = net.Listen("tcp", devnetOptions.faucetAddress)
		if err != nil {
			return fmt.Errorf("listening for faucet requests: %w", err)
		}
		faucet, err := devnetfaucet.New(devnetfaucet.Config{
			Backend: devnetfaucet.NewNodeBackend(socketPath),
			KeysDir: filepath.Join(runDir, "cardano", "keys"),
		})
		if err != nil {
			_ = faucetListener.Close()
			return fmt.Errorf("starting devnet faucet: %w", err)
		}
		faucetDone := make(chan error, 1)
		go func() { faucetDone <- faucet.Serve(signalCtx, faucetListener) }()
		defer func() {
			cancelSignal(nil)
			if err := <-faucetDone; err != nil {
				retErr = errors.Join(
					retErr,
					fmt.Errorf("serving devnet faucet: %w", err),
				)
			}
		}()
	}

	child := exec.CommandContext(
		signalCtx,
		executable,
		"--config",
		configPath,
	)
	child.Cancel = func() error {
		if child.Process == nil {
			return nil
		}
		childSignal := os.Signal(os.Interrupt)
		if cause, ok := errors.AsType[devnetSignalCause](
			context.Cause(signalCtx),
		); ok {
			childSignal = cause.signal
		}
		err := signalDevnetChild(child.Process, childSignal)
		if errors.Is(err, os.ErrProcessDone) {
			return nil
		}
		return err
	}
	child.WaitDelay = time.Minute
	prepareDevnetChild(child)
	child.Env = devnetEnvironment()
	child.Stdin = cmd.InOrStdin()
	child.Stdout = cmd.OutOrStdout()
	child.Stderr = cmd.ErrOrStderr()

	dataKind := "Temporary data"
	if persistent {
		dataKind = "Persistent data"
	}
	if _, err := fmt.Fprintf(
		cmd.OutOrStdout(),
		"Starting single-node devnet (network magic 42). Press Ctrl+C to stop.\n%s: %s\nNode socket: %s\n",
		dataKind,
		runDir,
		socketPath,
	); err != nil {
		return fmt.Errorf("writing devnet startup message: %w", err)
	}
	if faucetListener != nil {
		if _, err := fmt.Fprintf(
			cmd.OutOrStdout(),
			"Faucet: http://%s/fund\n",
			faucetListener.Addr(),
		); err != nil {
			return fmt.Errorf("writing devnet startup message: %w", err)
		}
	}
	if globalFlags.debug {
		child.Args = append(child.Args, "--debug")
	}
	if err := child.Run(); err != nil {
		if signalCtx.Err() != nil {
			return nil
		}
		return fmt.Errorf("running devnet node: %w", err)
	}
	return nil
}

// devnetSocketLimit is the longest socket path the platform accepts.
func devnetSocketLimit() int {
	switch runtime.GOOS {
	case "darwin", "freebsd", "openbsd", "netbsd", "dragonfly":
		return 103
	default:
		return 107
	}
}

func devnetSocketDirFits(dir string) bool {
	limit := devnetSocketLimit()
	return len(dir)+1+len(devnetSocketName) <= limit &&
		len(dir)+devnetSocketStagingReserve <= limit
}

// devnetSocketPath places the node socket inside the 0700 run directory.
// When that path is too long for a socket address (macOS temporary
// directories and deep data directories), it falls back to a directory under
// the system temporary directory whose name is derived from the run
// directory, so every run of the same state uses the same path. The
// fallback directory is created 0700 by ensureDevnetSocketDir.
func devnetSocketPath(runDir string) (string, error) {
	if runtime.GOOS == "windows" {
		return devnetPipePath(runDir), nil
	}
	return devnetSocketPathIn(runDir, os.TempDir(), "/tmp")
}

// devnetPipePath names the Windows named pipe the node listens on. Pipe
// names cannot contain path separators or a drive colon, so the name is
// derived from a hash of the run directory: stable across restarts of the
// same state, distinct between state directories.
func devnetPipePath(runDir string) string {
	sum := sha256.Sum256([]byte(runDir))
	return devnetPipePrefix + "dingo-devnet-" + hex.EncodeToString(sum[:8])
}

func devnetSocketPathIn(runDir string, tempDirs ...string) (string, error) {
	if devnetSocketDirFits(runDir) {
		return filepath.Join(runDir, devnetSocketName), nil
	}
	sum := sha256.Sum256([]byte(runDir))
	name := "dingo-devnet-" + hex.EncodeToString(sum[:6])
	for _, tempDir := range tempDirs {
		// A temporary directory that does not exist is passed over, as a
		// TMPDIR naming one would otherwise fail every long state directory.
		if info, err := os.Stat(tempDir); err != nil || !info.IsDir() {
			continue
		}
		dir := filepath.Join(tempDir, name)
		if devnetSocketDirFits(dir) {
			return filepath.Join(dir, devnetSocketName), nil
		}
	}
	return "", fmt.Errorf(
		"devnet node socket path under %q exceeds the %d-byte platform limit and no short temporary directory is available; use a shorter --data-dir",
		runDir,
		devnetSocketLimit(),
	)
}

// ensureDevnetSocketDir prepares the directory of a fallback socket path and
// returns a function that removes it. The name is predictable and lives in a
// shared temporary directory, so an existing entry is only reused when it is
// a real directory owned by this user with mode 0700.
func ensureDevnetSocketDir(socketPath, runDir string) (func() error, error) {
	dir := filepath.Dir(socketPath)
	if dir == runDir || strings.HasPrefix(socketPath, devnetPipePrefix) {
		return func() error { return nil }, nil
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("creating devnet socket directory: %w", err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, fmt.Errorf("checking devnet socket directory: %w", err)
	}
	if !devnetPrivateDirectory(info) {
		return nil, fmt.Errorf(
			"devnet socket directory %q must be a private directory owned by the current user",
			dir,
		)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("restricting devnet socket directory: %w", err)
	}
	return func() error {
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("removing devnet socket directory: %w", err)
		}
		return nil
	}, nil
}

func devnetRunDirectory(dataDir string) (string, error) {
	if dataDir == "" {
		runDir, err := os.MkdirTemp("", "dingo-devnet-")
		if err != nil {
			return "", fmt.Errorf(
				"creating temporary devnet directory: %w",
				err,
			)
		}
		return resolveExistingPrefix(runDir), nil
	}
	runDir, err := filepath.Abs(dataDir)
	if err != nil {
		return "", fmt.Errorf("resolving devnet data directory: %w", err)
	}
	return resolveExistingPrefix(runDir), nil
}

// resolveExistingPrefix resolves symlinks in the longest existing prefix of
// an absolute path and keeps the not-yet-created suffix as is. The state root
// is opened by a component walk that rejects every symlink, so symlinked
// ancestors the operator or the platform legitimately provides (a symlinked
// temporary directory or data parent) must be resolved once up front, while
// anything swapped in after this point is still rejected by the walk.
func resolveExistingPrefix(path string) string {
	existing := path
	tail := ""
	for {
		if _, err := os.Lstat(existing); err == nil {
			break
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			return path
		}
		tail = filepath.Join(filepath.Base(existing), tail)
		existing = parent
	}
	resolved, err := filepath.EvalSymlinks(existing)
	if err != nil {
		return path
	}
	return filepath.Join(resolved, tail)
}

func prepareLockedDevnetState(
	runDir string,
	persistent, reset bool,
	startTime time.Time,
) (func() error, error) {
	root, err := openOrCreateDevnetStateRoot(runDir)
	if err != nil {
		return nil, err
	}
	if persistent {
		if _, err := checkDevnetStateDirectory(root, runDir, reset); err != nil {
			_ = root.Close()
			return nil, err
		}
	}
	if err := devnetkeys.RestrictLocalTestDirectory(root); err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("restricting devnet data directory: %w", err)
	}
	releaseStateLock, err := acquireDevnetStateLock(root, runDir)
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if err := prepareDevnetState(
		root,
		runDir,
		persistent,
		reset,
		startTime,
	); err != nil {
		if releaseErr := releaseStateLock(); releaseErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("releasing devnet state lock: %w", releaseErr),
			)
		}
		err = errors.Join(err, root.Close())
		return nil, err
	}
	return func() error {
		return errors.Join(releaseStateLock(), root.Close())
	}, nil
}

func devnetStatePathComponents(
	runDir string,
) (string, string, []string, error) {
	absRunDir, err := filepath.Abs(runDir)
	if err != nil {
		return "", "", nil, fmt.Errorf(
			"resolving devnet data directory: %w",
			err,
		)
	}
	volumeRoot := filepath.VolumeName(absRunDir) + string(filepath.Separator)
	relRunDir, err := filepath.Rel(volumeRoot, absRunDir)
	if err != nil {
		return "", "", nil, fmt.Errorf(
			"resolving devnet data directory: %w",
			err,
		)
	}
	if relRunDir == "." {
		return absRunDir, volumeRoot, nil, nil
	}
	return absRunDir,
		volumeRoot,
		strings.Split(relRunDir, string(filepath.Separator)),
		nil
}

func openDevnetStateRootMatching(
	runDir string,
	anchored os.FileInfo,
) (*os.Root, error) {
	expected, err := os.Lstat(runDir)
	if err != nil {
		return nil, fmt.Errorf("checking devnet data directory: %w", err)
	}
	if expected.Mode()&os.ModeSymlink != 0 || !expected.IsDir() {
		return nil, fmt.Errorf("devnet data path %q is not a directory", runDir)
	}
	if anchored != nil && !os.SameFile(anchored, expected) {
		return nil, fmt.Errorf(
			"devnet data directory %q changed while it was opened",
			runDir,
		)
	}
	root, err := os.OpenRoot(runDir)
	if err != nil {
		return nil, fmt.Errorf("opening devnet data directory: %w", err)
	}
	opened, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("checking opened devnet data directory: %w", err)
	}
	if !opened.IsDir() || !os.SameFile(expected, opened) {
		_ = root.Close()
		return nil, fmt.Errorf(
			"devnet data directory %q changed while it was opened",
			runDir,
		)
	}
	return root, nil
}

func prepareDevnetState(
	root *os.Root,
	runDir string,
	persistent, reset bool,
	startTime time.Time,
) error {
	if !persistent {
		return initializeDevnetState(root, runDir, startTime)
	}
	hasMarker, err := checkDevnetStateDirectory(root, runDir, reset)
	if err != nil {
		return err
	}
	if !hasMarker {
		if err := createDevnetStateMarker(root); err != nil {
			return err
		}
		if !reset {
			return initializeDevnetState(root, runDir, startTime)
		}
	}
	if reset {
		for _, name := range []string{
			"data",
			"cardano",
			"dingo.yaml",
		} {
			if err := root.RemoveAll(name); err != nil {
				return fmt.Errorf(
					"resetting devnet state at %q: %w",
					filepath.Join(runDir, name),
					err,
				)
			}
		}
		return initializeDevnetState(root, runDir, startTime)
	}
	if err := devnetkeys.InstallLocalTestFaucetInRoot(
		root,
		filepath.Join("cardano", "keys"),
	); err != nil {
		return fmt.Errorf("refreshing local DevNet faucet: %w", err)
	}
	return writeLocalDevnetConfig(
		root,
		"dingo.yaml",
		filepath.Join(runDir, "cardano"),
		filepath.Join(runDir, "data"),
	)
}

func checkDevnetStateDirectory(
	root *os.Root,
	runDir string,
	reset bool,
) (bool, error) {
	markerInfo, err := root.Lstat(devnetStateMarker)
	switch {
	case err == nil:
		if !markerInfo.Mode().IsRegular() {
			return true, fmt.Errorf(
				"%q is not a recognized dingo devnet state directory",
				runDir,
			)
		}
		marker, err := root.ReadFile(devnetStateMarker)
		if err != nil {
			return true, fmt.Errorf("reading devnet state marker: %w", err)
		}
		if string(marker) != devnetStateVersion {
			return true, fmt.Errorf(
				"%q is not a recognized dingo devnet state directory",
				runDir,
			)
		}
		if reset {
			return true, nil
		}
		if err := validateDevnetState(root); err != nil {
			return true, fmt.Errorf(
				"devnet state at %q is incomplete; use --reset to recreate it: %w",
				runDir,
				err,
			)
		}
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		entries, readErr := fs.ReadDir(root.FS(), ".")
		if readErr != nil {
			return false, fmt.Errorf(
				"reading devnet data directory: %w",
				readErr,
			)
		}
		for _, entry := range entries {
			if entry.Name() == devnetStateLock {
				continue
			}
			return false, fmt.Errorf(
				"refusing to initialize non-empty directory %q without a Dingo devnet marker",
				runDir,
			)
		}
		return false, nil
	default:
		return false, fmt.Errorf("reading devnet state marker: %w", err)
	}
}

func createDevnetStateMarker(root *os.Root) error {
	file, err := root.OpenFile(
		devnetStateMarker,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0o600,
	)
	if err != nil {
		return fmt.Errorf("creating Dingo devnet state marker: %w", err)
	}
	if _, err := file.WriteString(devnetStateVersion); err != nil {
		_ = file.Close()
		return fmt.Errorf("writing Dingo devnet state marker: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("closing Dingo devnet state marker: %w", err)
	}
	return nil
}

func validateDevnetState(root *os.Root) error {
	for _, entry := range []struct {
		name  string
		isDir bool
	}{
		{name: "data", isDir: true},
		{name: "cardano", isDir: true},
		{name: filepath.Join("cardano", "config.json")},
		{name: filepath.Join("cardano", "keys", "vrf.skey")},
		{name: filepath.Join("cardano", "keys", "kes.skey")},
		{name: filepath.Join("cardano", "keys", "opcert.cert")},
		{name: "dingo.yaml"},
	} {
		info, err := root.Lstat(entry.name)
		if err != nil {
			return fmt.Errorf("checking %q: %w", entry.name, err)
		}
		if entry.isDir && !info.IsDir() {
			return fmt.Errorf("%q is not a directory", entry.name)
		}
		if !entry.isDir && !info.Mode().IsRegular() {
			return fmt.Errorf("%q is not a regular file", entry.name)
		}
	}
	return nil
}

func initializeDevnetState(
	root *os.Root,
	runDir string,
	startTime time.Time,
) error {
	if err := materializeDevnetConfig(root, "cardano", startTime); err != nil {
		return err
	}
	if err := root.MkdirAll("data", 0o700); err != nil {
		return fmt.Errorf("creating devnet database directory: %w", err)
	}
	return writeLocalDevnetConfig(
		root,
		"dingo.yaml",
		filepath.Join(runDir, "cardano"),
		filepath.Join(runDir, "data"),
	)
}

func materializeDevnetConfig(
	root *os.Root,
	destination string,
	startTime time.Time,
) error {
	devnetFS, err := fs.Sub(cardano.EmbeddedConfigFS, "devnet")
	if err != nil {
		return fmt.Errorf("opening embedded devnet config: %w", err)
	}
	if err := root.MkdirAll(destination, 0o700); err != nil {
		return fmt.Errorf("creating devnet config directory: %w", err)
	}
	if err := fs.WalkDir(devnetFS, ".", func(
		name string,
		entry fs.DirEntry,
		walkErr error,
	) error {
		if walkErr != nil {
			return walkErr
		}
		if name == "." {
			return nil
		}
		path := filepath.Join(destination, filepath.FromSlash(name))
		if entry.IsDir() {
			return root.MkdirAll(path, 0o700)
		}
		data, err := fs.ReadFile(devnetFS, name)
		if err != nil {
			return fmt.Errorf("reading embedded devnet file %q: %w", name, err)
		}
		switch name {
		case "byron-genesis.json":
			data, err = replaceJSONField(data, "startTime", startTime.Unix())
		case "shelley-genesis.json":
			data, err = replaceJSONField(
				data,
				"systemStart",
				startTime.Format(time.RFC3339),
			)
		}
		if err != nil {
			return fmt.Errorf("updating devnet %s: %w", name, err)
		}
		if err := writeDevnetFile(root, path, data, 0o600); err != nil {
			return fmt.Errorf("writing devnet file %q: %w", name, err)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("materializing embedded devnet config: %w", err)
	}
	if err := devnetkeys.InstallLocalTestKeysInRoot(
		root,
		filepath.Join(destination, "keys"),
	); err != nil {
		return fmt.Errorf("materializing local DevNet keys: %w", err)
	}
	return nil
}

func replaceJSONField(data []byte, field string, value any) ([]byte, error) {
	var document map[string]json.RawMessage
	if err := json.Unmarshal(data, &document); err != nil {
		return nil, fmt.Errorf("decoding genesis JSON: %w", err)
	}
	if _, ok := document[field]; !ok {
		return nil, fmt.Errorf("genesis JSON has no %q field", field)
	}
	encodedValue, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("encoding %q: %w", field, err)
	}
	document[field] = encodedValue
	encoded, err := json.MarshalIndent(document, "", "    ")
	if err != nil {
		return nil, fmt.Errorf("encoding genesis JSON: %w", err)
	}
	return append(encoded, '\n'), nil
}

func writeLocalDevnetConfig(
	root *os.Root,
	path, configDir, dataDir string,
) error {
	// dataDir is always <run directory>/data.
	socketPath, err := devnetSocketPath(filepath.Dir(dataDir))
	if err != nil {
		return err
	}
	config := localDevnetConfig{
		RunMode:       "dev",
		Network:       "devnet",
		NetworkMagic:  42,
		BindAddr:      "127.0.0.1",
		DatabasePath:  dataDir,
		CardanoConfig: filepath.Join(configDir, "config.json"),
		SocketPath:    socketPath,
		BlockProducer: true,
		ShelleyVRFKey: filepath.Join(
			configDir,
			"keys",
			"vrf.skey",
		),
		ShelleyKESKey: filepath.Join(
			configDir,
			"keys",
			"kes.skey",
		),
		ShelleyOperationalCertificate: filepath.Join(
			configDir,
			"keys",
			"opcert.cert",
		),
	}
	data, err := yaml.Marshal(config)
	if err != nil {
		return fmt.Errorf("encoding devnet node config: %w", err)
	}
	if err := writeDevnetFile(root, path, data, 0o600); err != nil {
		return fmt.Errorf("writing devnet node config: %w", err)
	}
	return nil
}

func writeDevnetFile(
	root *os.Root,
	path string,
	data []byte,
	perm os.FileMode,
) error {
	tmpPath := filepath.Join(
		filepath.Dir(path),
		"."+filepath.Base(path)+"-"+rand.Text(),
	)
	file, err := root.OpenFile(
		tmpPath,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		perm,
	)
	if err != nil {
		return err
	}
	defer func() {
		if file != nil {
			_ = file.Close()
		}
		_ = root.Remove(tmpPath)
	}()
	if _, err := file.Write(data); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	file = nil
	return root.Rename(tmpPath, path)
}

func devnetEnvironment() []string {
	environment := os.Environ()
	filtered := make([]string, 0, len(environment))
	for _, value := range environment {
		name, _, _ := strings.Cut(value, "=")
		if strings.HasPrefix(name, "CARDANO_") ||
			strings.HasPrefix(name, "DINGO_") {
			continue
		}
		filtered = append(filtered, value)
	}
	return filtered
}
