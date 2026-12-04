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

package experiment

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/blinklabs-io/dingo/internal/startgate"
	"github.com/prometheus/procfs"
	"golang.org/x/sys/unix"
)

// ProcessIdentity distinguishes a process generation even when Linux reuses a
// PID or an executable's pathname is replaced during a trial.
type ProcessIdentity struct {
	PID              int      `json:"pid"`
	Attestation      string   `json:"attestation"`
	BootID           string   `json:"boot_id"`
	StartTicks       uint64   `json:"start_ticks"`
	Executable       string   `json:"executable"`
	SHA256           string   `json:"executable_sha256"`
	Arguments        []string `json:"arguments"`
	WorkingDirectory string   `json:"working_directory"`
	NetworkNamespace string   `json:"network_namespace"`
	TimeNamespace    string   `json:"time_namespace"`
	ExecutableDevice uint64   `json:"executable_device"`
	ExecutableInode  uint64   `json:"executable_inode"`
}

// UnixPeerCredentials identifies the peer of one established Unix stream.
type UnixPeerCredentials struct {
	PID int    `json:"pid"`
	UID uint32 `json:"uid"`
	GID uint32 `json:"gid"`
}

// ReadUnixPeerCredentials reads kernel-attested credentials from the actual
// established Unix stream rather than trusting its pathname.
func ReadUnixPeerCredentials(conn *net.UnixConn) (UnixPeerCredentials, error) {
	if conn == nil {
		return UnixPeerCredentials{}, errors.New("unix peer connection is unavailable")
	}
	raw, err := conn.SyscallConn()
	var credential *unix.Ucred
	if err == nil {
		var credentialErr error
		err = raw.Control(func(fd uintptr) {
			credential, credentialErr = unix.GetsockoptUcred(
				int(fd),
				unix.SOL_SOCKET,
				unix.SO_PEERCRED,
			)
		})
		err = errors.Join(err, credentialErr)
	}
	if err != nil {
		return UnixPeerCredentials{}, err
	}
	if credential == nil || credential.Pid <= 0 {
		return UnixPeerCredentials{}, errors.New("unix peer credentials are unavailable")
	}
	return UnixPeerCredentials{
		PID: int(credential.Pid), UID: credential.Uid, GID: credential.Gid,
	}, nil
}

// InspectProcess reads the running image, not a potentially replaced pathname.
func InspectProcess(pid int) (ProcessIdentity, error) {
	p, err := procfs.NewProc(pid)
	if err != nil {
		return ProcessIdentity{}, err
	}
	before, err := p.Stat()
	if err != nil {
		return ProcessIdentity{}, err
	}
	base := filepath.Join("/proc", strconv.Itoa(pid))
	exe, err := os.Readlink(filepath.Join(base, "exe"))
	if err != nil {
		return ProcessIdentity{}, err
	}
	image, err := os.Open(filepath.Join(base, "exe"))
	if err != nil {
		return ProcessIdentity{}, err
	}
	exeInfo, err := image.Stat()
	if err != nil {
		return ProcessIdentity{}, errors.Join(err, image.Close())
	}
	h := sha256.New()
	_, hashErr := io.Copy(h, image)
	if err = errors.Join(hashErr, image.Close()); err != nil {
		return ProcessIdentity{}, err
	}
	digest := hex.EncodeToString(h.Sum(nil))
	exeStat := exeInfo.Sys().(*syscall.Stat_t)
	args, err := p.CmdLine()
	if err != nil {
		return ProcessIdentity{}, err
	}
	cwd, err := os.Readlink(filepath.Join(base, "cwd"))
	if err != nil {
		return ProcessIdentity{}, err
	}
	netns, err := os.Readlink(filepath.Join(base, "ns/net"))
	if err != nil {
		return ProcessIdentity{}, err
	}
	timens, err := processTimeNamespace(pid)
	if err != nil {
		return ProcessIdentity{}, err
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ProcessIdentity{}, err
	}
	after, err := p.Stat()
	if err != nil {
		return ProcessIdentity{}, err
	}
	if before.Starttime != after.Starttime {
		return ProcessIdentity{}, errors.New(
			"process generation changed during inspection",
		)
	}
	currentInfo, err := os.Stat(filepath.Join(base, "exe"))
	if err != nil {
		return ProcessIdentity{}, err
	}
	current := currentInfo.Sys().(*syscall.Stat_t)
	if current.Dev != exeStat.Dev || current.Ino != exeStat.Ino {
		return ProcessIdentity{}, errors.New(
			"process executable changed during inspection",
		)
	}
	return ProcessIdentity{
		PID:              pid,
		Attestation:      "running-image",
		BootID:           strings.TrimSpace(string(boot)),
		StartTicks:       before.Starttime,
		Executable:       exe,
		SHA256:           digest,
		Arguments:        args,
		WorkingDirectory: cwd,
		NetworkNamespace: netns,
		TimeNamespace:    timens,
		ExecutableDevice: uint64(exeStat.Dev),
		ExecutableInode:  exeStat.Ino,
	}, nil
}

func processTimeNamespace(pid int) (string, error) {
	value, err := os.Readlink(
		filepath.Join("/proc", strconv.Itoa(pid), "ns/time"),
	)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	return value, err
}

// FileSHA256 hashes the actual bytes used for executable/config provenance.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, copyErr := io.Copy(h, f)
	if err = errors.Join(copyErr, f.Close()); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// ProcessSpec names an ordinary executable and its complete argument vector.
// StateDirectory and InputFiles bind the declared state to immutable config
// bytes; the experiment manifest supplies network/genesis identities separately.
// StartGate declares a controller-owned pre-configuration launch barrier and
// is accepted only by StartProcessGated. WaitBeforeReap opts an owned daemon
// into a pidfd WNOWAIT terminal-evidence boundary; attachments and finite
// commands cannot request it.
type ProcessSpec struct {
	Name           string            `json:"name"`
	Executable     string            `json:"executable"`
	SHA256         string            `json:"sha256"`
	Arguments      []string          `json:"arguments"`
	Directory      string            `json:"directory"`
	Environment    []string          `json:"environment,omitempty"`
	StateDirectory string            `json:"state_directory"`
	InputFiles     map[string]string `json:"input_files"`
	Generation     uint64            `json:"generation"`
	StartGate      bool              `json:"start_gate,omitempty"`
	WaitBeforeReap bool              `json:"wait_before_reap,omitempty"`
}

// Process owns only the exact child it started. Attachments have no signaling
// authority. A pidfd prevents a stopped/reaped PID from targeting a successor.
type Process struct {
	Spec         ProcessSpec
	Identity     ProcessIdentity
	journal      *Journal
	cmd          *exec.Cmd
	pidfd        int
	done         chan struct{}
	waitErr      error
	captureWG    sync.WaitGroup
	captureDone  chan struct{}
	readers      []*os.File
	captureMu    sync.Mutex
	captureErr   error
	artifacts    map[string]RawArtifact
	closeOnce    sync.Once
	closeErr     error
	ownerStop    bool
	terminal     chan struct{}
	reap         chan struct{}
	reapOnce     sync.Once
	terminalErr  error
	terminalAt   time.Time
	terminalIO   *os.File
	terminalIOMu sync.Mutex
	directory    string
	exitedAt     time.Time
	capturedAt   time.Time
	startGate    *startgate.Controller
}

// RawArtifact seals one stdout/stderr stream, including ordinary text. A full
// file digest and length make a lost tail detectable beyond individual frames.
type RawArtifact struct {
	Artifact     string `json:"artifact"`
	Bytes        int64  `json:"bytes"`
	SHA256       string `json:"sha256"`
	Complete     bool   `json:"complete"`
	Error        string `json:"error,omitempty"`
	Compression  string `json:"compression"`
	StoredBytes  int64  `json:"stored_bytes"`
	StoredSHA256 string `json:"stored_sha256"`
}

func validSHA256(value string) bool {
	if len(value) != sha256.Size*2 || value != strings.ToLower(value) {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

// ValidateDeclaration checks the portable shape of a process declaration.
// It deliberately does not read the executable or inputs, so recording readers
// can apply the same contract after relocating declared inputs.
func (s ProcessSpec) ValidateDeclaration() error {
	if s.Name == "" || strings.ContainsAny(s.Name, "/\\\x00") ||
		!filepath.IsAbs(s.Executable) ||
		!filepath.IsAbs(s.Directory) ||
		!filepath.IsAbs(s.StateDirectory) ||
		!validSHA256(s.SHA256) ||
		s.Generation == 0 {
		return errors.New("incomplete process specification")
	}
	if slices.ContainsFunc(s.Arguments, startgate.IsArgument) {
		return errors.New(
			"process arguments contain the reserved controller start gate",
		)
	}
	for path, want := range s.InputFiles {
		if !filepath.IsAbs(path) || !validSHA256(want) {
			return errors.New(
				"input identity requires an absolute path and SHA256",
			)
		}
	}
	return nil
}

func (s ProcessSpec) validate() error {
	if err := s.ValidateDeclaration(); err != nil {
		return err
	}
	for path, want := range s.InputFiles {
		got, err := FileSHA256(path)
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("input digest mismatch: %s", path)
		}
	}
	digest, err := FileSHA256(s.Executable)
	if err != nil {
		return err
	}
	if digest != s.SHA256 {
		return errors.New("executable digest mismatch")
	}
	return nil
}

// Validate checks every static process and input identity before a controller
// performs any preparation work. StartProcess repeats the same checks at the
// launch boundary.
func (s ProcessSpec) Validate() error {
	return s.validate()
}

func verifyProcess(s ProcessSpec, id ProcessIdentity) error {
	return verifyProcessArguments(s, id, s.Arguments)
}

func verifyProcessArguments(
	s ProcessSpec,
	id ProcessIdentity,
	wantArguments []string,
) error {
	wantDirectory, err := os.Stat(s.Directory)
	if err != nil {
		return err
	}
	actualDirectory, err := os.Stat(id.WorkingDirectory)
	if err != nil {
		return err
	}
	if id.SHA256 != s.SHA256 || !os.SameFile(wantDirectory, actualDirectory) ||
		len(id.Arguments) == 0 {
		return errors.New(
			"running process identity does not match declared executable, directory and arguments",
		)
	}
	if !slices.Equal(id.Arguments[1:], wantArguments) {
		return errors.New(
			"running process identity does not match declared executable, directory and arguments",
		)
	}
	return nil
}

// StartProcess launches a daemon with private, byte-exact output artifacts.
// The command is never interpreted by a shell. ctx cancellation is handled by
// the owner through Stop so graceful finalization can precede forced cleanup.
func StartProcess(
	ctx context.Context,
	s ProcessSpec,
	directory string,
	j *Journal,
	input *os.File,
	onJSON func(JSONRecord) error,
) (*Process, error) {
	if s.StartGate {
		return nil, errors.New("gated process requires StartProcessGated")
	}
	return startProcess(ctx, s, directory, j, input, onJSON, nil, nil)
}

// StartProcessGated launches a daemon and returns only after the exact child is
// blocked at its pre-configuration gate. ReleaseStartGate is the only path to
// let it continue.
func StartProcessGated(
	ctx context.Context,
	s ProcessSpec,
	directory string,
	j *Journal,
	input *os.File,
	onJSON func(JSONRecord) error,
) (*Process, error) {
	if !s.StartGate {
		return nil, errors.New("gated process specification is not declared")
	}
	gate, err := startgate.NewController()
	if err != nil {
		return nil, err
	}
	p, err := startProcess(ctx, s, directory, j, input, onJSON, nil, gate)
	if err != nil {
		return nil, errors.Join(err, gate.Abort())
	}
	return p, nil
}

// StartCommand executes the exact opened executable for a finite utility. Its
// identity attests the launched file descriptor and initial argv, not a sampled
// live daemon image. Exit before procfs inspection cannot erase its evidence.
func StartCommand(
	ctx context.Context,
	s ProcessSpec,
	directory string,
	j *Journal,
	onJSON func(JSONRecord) error,
) (*Process, error) {
	if s.StartGate || s.WaitBeforeReap {
		return nil, errors.New(
			"gated or pre-reap process cannot run as a finite command",
		)
	}
	image, err := os.Open(s.Executable)
	if err != nil {
		return nil, err
	}
	defer image.Close() //nolint:errcheck
	return startProcess(ctx, s, directory, j, nil, onJSON, image, nil)
}

func startProcess(
	ctx context.Context,
	s ProcessSpec,
	directory string,
	j *Journal,
	input *os.File,
	onJSON func(JSONRecord) error,
	image *os.File,
	gate *startgate.Controller,
) (*Process, error) {
	if _, bounded := ctx.Deadline(); !bounded {
		return nil, errors.New("process startup requires a declared deadline")
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if err := s.validate(); err != nil {
		return nil, err
	}
	p := &Process{
		Spec:        s,
		journal:     j,
		pidfd:       -1,
		done:        make(chan struct{}),
		captureDone: make(chan struct{}),
		terminal:    make(chan struct{}),
		reap:        make(chan struct{}),
		directory:   directory,
		startGate:   gate,
	}
	// The plan selects a checksum-verified executable and literal argv; no shell evaluates either.
	arguments := append([]string(nil), s.Arguments...)
	if gate != nil {
		arguments = append(arguments, gate.Argument())
	}
	//nolint:gosec // G204: the checksummed artifact and literal argv are the experiment inputs.
	cmd := exec.Command(s.Executable, arguments...)
	var commandIdentity ProcessIdentity
	if image != nil {
		info, err := image.Stat()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New(
				"finite command executable is not a regular file",
			)
		}
		h := sha256.New()
		if _, err = io.Copy(h, image); err != nil {
			return nil, err
		}
		digest := hex.EncodeToString(h.Sum(nil))
		if digest != s.SHA256 {
			return nil, errors.New(
				"opened command executable checksum mismatch",
			)
		}
		boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
		if err != nil {
			return nil, err
		}
		stat := info.Sys().(*syscall.Stat_t)
		commandIdentity = ProcessIdentity{
			Attestation:      "opened-executable",
			BootID:           strings.TrimSpace(string(boot)),
			Executable:       s.Executable,
			SHA256:           digest,
			Arguments:        append([]string{s.Executable}, s.Arguments...),
			WorkingDirectory: s.Directory,
			ExecutableDevice: uint64(stat.Dev),
			ExecutableInode:  stat.Ino,
		}
		cmd.Path = "/proc/self/fd/3"
		cmd.ExtraFiles = []*os.File{image}
	} else if gate != nil {
		cmd.ExtraFiles = gate.ChildFiles()
	}
	cmd.Dir = s.Directory
	if input != nil {
		cmd.Stdin = input
	}
	cmd.Env = append([]string{}, s.Environment...)
	p.cmd = cmd
	var reads, writes []*os.File
	var outputs []*os.File
	cleanup := func() {
		for _, f := range append(append(reads, writes...), outputs...) {
			_ = f.Close()
		}
	}
	for _, stream := range []string{"stdout", "stderr"} {
		r, w, err := os.Pipe()
		if err != nil {
			cleanup()
			return nil, err
		}
		reads = append(reads, r)
		writes = append(writes, w)
		f, err := os.OpenFile(
			filepath.Join(
				directory,
				fmt.Sprintf("%s.%d.%s.raw.gz", s.Name, s.Generation, stream),
			),
			os.O_WRONLY|os.O_CREATE|os.O_EXCL,
			0o600,
		)
		if err != nil {
			cleanup()
			return nil, err
		}
		outputs = append(outputs, f)
		if stream == "stdout" {
			cmd.Stdout = w
		} else {
			cmd.Stderr = w
		}
	}
	if err := cmd.Start(); err != nil {
		cleanup()
		if gate != nil {
			err = errors.Join(err, gate.Abort())
		}
		return nil, err
	}
	if gate != nil {
		if err := gate.CloseChildFiles(); err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			cleanup()
			return nil, errors.Join(err, gate.Abort())
		}
	}
	for _, w := range writes {
		_ = w.Close()
	}
	for i, stream := range []string{"stdout", "stderr"} {
		p.captureWG.Add(1)
		go func(i int, stream string) {
			defer p.captureWG.Done()
			var callback func(JSONRecord) error
			if stream == "stdout" {
				callback = onJSON
			}
			rawHash, storedHash := sha256.New(), sha256.New()
			compressed := gzip.NewWriter(io.MultiWriter(outputs[i], storedHash))
			counter := &countWriter{Writer: io.MultiWriter(compressed, rawHash)}
			err := CaptureStream(
				reads[i],
				counter,
				j,
				s.Name+"."+stream,
				s.Generation,
				func(record JSONRecord) error {
					if callback != nil {
						record.Artifact = filepath.Base(outputs[i].Name())
						return callback(record)
					}
					return nil
				},
			)
			// A parser or writer error must not leave the child blocked forever on
			// a full pipe while its owner is attempting to reap it.
			closeErr := reads[i].Close()
			err = errors.Join(
				err,
				closeErr,
				compressed.Close(),
				outputs[i].Sync(),
				outputs[i].Close(),
			)
			artifact := RawArtifact{
				Artifact:     filepath.Base(outputs[i].Name()),
				Compression:  "gzip",
				Bytes:        counter.bytes,
				SHA256:       hex.EncodeToString(rawHash.Sum(nil)),
				StoredSHA256: hex.EncodeToString(storedHash.Sum(nil)),
			}
			info, statErr := os.Stat(outputs[i].Name())
			if statErr == nil {
				artifact.StoredBytes = info.Size()
			}
			err = errors.Join(err, statErr)
			artifact.Complete = err == nil
			artifact.Error = errorText(err)
			err = errors.Join(
				err,
				j.Append(
					s.Name+"."+stream,
					s.Generation,
					"stream.final",
					time.Now(),
					artifact,
				),
			)
			p.captureMu.Lock()
			if p.artifacts == nil {
				p.artifacts = make(map[string]RawArtifact)
			}
			p.artifacts[stream] = artifact
			p.captureErr = errors.Join(p.captureErr, err)
			p.captureMu.Unlock()
		}(i, stream)
	}
	p.readers = reads
	go func() { p.captureWG.Wait(); p.capturedAt = time.Now(); close(p.captureDone) }()
	var fdErr error
	p.pidfd, fdErr = unix.PidfdOpen(cmd.Process.Pid, 0)
	if fdErr != nil {
		if gate != nil {
			fdErr = errors.Join(fdErr, gate.Abort())
		}
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		drainErr := p.drainFailedStartup(ctx)
		return nil, fmt.Errorf(
			"pidfd process ownership is unavailable: %w",
			errors.Join(fdErr, drainErr),
		)
	}
	var id ProcessIdentity
	var err error
	if image == nil {
		id, err = InspectProcess(cmd.Process.Pid)
	} else {
		id = commandIdentity
		id.PID = cmd.Process.Pid
	}
	if err == nil && s.WaitBeforeReap {
		p.terminalIO, err = os.Open(
			filepath.Join("/proc", strconv.Itoa(cmd.Process.Pid), "io"),
		)
	}
	// Reap only after the ownership handle and identity are established. An
	// opted-in daemon first publishes a pidfd WNOWAIT terminal boundary, then
	// remains inspectable until its evidence owner releases cmd.Wait.
	go func() {
		if s.WaitBeforeReap {
			var info unix.Siginfo
			p.terminalErr = unix.Waitid(
				unix.P_PIDFD,
				p.pidfd,
				&info,
				unix.WEXITED|unix.WNOWAIT,
				nil,
			)
			p.terminalAt = time.Now()
			close(p.terminal)
			if p.terminalErr == nil {
				<-p.reap
			}
		}
		p.waitErr = cmd.Wait()
		if s.WaitBeforeReap && p.terminalErr == nil {
			p.exitedAt = p.terminalAt
		} else {
			p.exitedAt = time.Now()
		}
		close(p.done)
	}()
	if err == nil {
		err = verifyProcessArguments(s, id, arguments)
	}
	if err == nil && gate != nil {
		err = gate.AwaitReady(ctx)
	}
	if err == nil {
		p.Identity = id
		err = j.Append(
			s.Name,
			s.Generation,
			"process.start",
			time.Now(),
			map[string]any{"identity": id, "spec": s},
		)
	}
	if err != nil {
		if gate != nil {
			err = errors.Join(err, gate.Abort())
		}
		_ = unix.PidfdSendSignal(p.pidfd, unix.SIGKILL, nil, 0)
		if s.WaitBeforeReap {
			_ = p.ReleaseReap()
		}
		<-p.done
		err = errors.Join(err, p.drainFailedStartup(ctx))
		if p.terminalIO != nil {
			err = errors.Join(err, p.terminalIO.Close())
		}
		_ = unix.Close(p.pidfd)
		return nil, err
	}
	return p, nil
}

func (p *Process) drainFailedStartup(ctx context.Context) error {
	select {
	case <-p.captureDone:
	case <-ctx.Done():
		for _, reader := range p.readers {
			_ = reader.Close()
		}
		<-p.captureDone
		p.captureMu.Lock()
		p.captureErr = errors.Join(p.captureErr, context.Cause(ctx))
		p.captureMu.Unlock()
	}
	p.captureMu.Lock()
	defer p.captureMu.Unlock()
	return p.captureErr
}

type countWriter struct {
	io.Writer
	bytes int64
}

func (w *countWriter) Write(raw []byte) (int, error) {
	n, err := w.Writer.Write(raw)
	w.bytes += int64(n)
	return n, err
}

// AttachProcess verifies a local daemon without acquiring control over it.
func AttachProcess(s ProcessSpec, pid int, j *Journal) (*Process, error) {
	if s.StartGate || s.WaitBeforeReap {
		return nil, errors.New(
			"gated or pre-reap process cannot be attached",
		)
	}
	if err := s.validate(); err != nil {
		return nil, err
	}
	id, err := InspectProcess(pid)
	if err == nil {
		err = verifyProcess(s, id)
	}
	if err != nil {
		return nil, err
	}
	if err = j.Append(s.Name, s.Generation, "process.attach", time.Now(), map[string]any{"identity": id, "spec": s}); err != nil {
		return nil, err
	}
	return &Process{Spec: s, Identity: id, journal: j, pidfd: -1}, nil
}

// ReleaseStartGate records the controller boundary before allowing the child
// to read configuration, state, or networking. A failed boundary leaves the
// child blocked for owner cleanup.
func (p *Process) ReleaseStartGate(recordBoundary func() error) error {
	if p.startGate == nil {
		return errors.New("process has no controller start gate")
	}
	return p.startGate.Release(recordBoundary)
}

// Alive rejects process replacement as well as exit.
func (p *Process) Alive() error {
	if p.Identity.Attestation != "running-image" {
		return errors.New("finite command identity cannot attest a live daemon")
	}
	proc, err := procfs.NewProc(p.Identity.PID)
	if err != nil {
		return err
	}
	stat, err := proc.Stat()
	if err != nil {
		return err
	}
	if stat.Starttime != p.Identity.StartTicks || stat.State == "Z" {
		return errors.New("process exited or generation changed")
	}
	info, err := os.Stat(
		filepath.Join("/proc", strconv.Itoa(p.Identity.PID), "exe"),
	)
	if err != nil {
		return err
	}
	exe := info.Sys().(*syscall.Stat_t)
	if uint64(exe.Dev) != p.Identity.ExecutableDevice ||
		exe.Ino != p.Identity.ExecutableInode {
		return errors.New("process executable changed during trial")
	}
	netns, err := os.Readlink(
		filepath.Join("/proc", strconv.Itoa(p.Identity.PID), "ns/net"),
	)
	if err != nil {
		return err
	}
	if netns != p.Identity.NetworkNamespace {
		return errors.New("process network namespace changed during trial")
	}
	timens, err := processTimeNamespace(p.Identity.PID)
	if err != nil {
		return err
	}
	if timens != p.Identity.TimeNamespace {
		return errors.New("process time namespace changed during trial")
	}
	return nil
}

// AwaitTerminal waits for an opted-in owned process to exit without permitting
// cmd.Wait to reap it. The pidfd WNOWAIT boundary keeps the exact generation's
// terminal procfs counters available until ReleaseReap.
func (p *Process) AwaitTerminal(ctx context.Context) error {
	if p.cmd == nil || !p.Spec.WaitBeforeReap || p.terminal == nil {
		return errors.New("pre-reap terminal boundary is unavailable")
	}
	select {
	case <-p.terminal:
		return p.verifyTerminalGeneration()
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (p *Process) verifyTerminalGeneration() error {
	if p.terminalErr != nil {
		return p.terminalErr
	}
	proc, err := procfs.NewProc(p.Identity.PID)
	if err != nil {
		return err
	}
	stat, err := proc.Stat()
	if err != nil {
		return err
	}
	if stat.Starttime != p.Identity.StartTicks || stat.State != "Z" {
		return errors.New(
			"pre-reap terminal process generation is unavailable",
		)
	}
	return nil
}

// ReleaseReap permits cmd.Wait to reap an opted-in terminal process. It is
// idempotent so both successful evidence finalization and owner cleanup can
// release the same boundary safely.
func (p *Process) ReleaseReap() error {
	if p.cmd == nil || !p.Spec.WaitBeforeReap || p.reap == nil {
		return errors.New("pre-reap terminal boundary is unavailable")
	}
	p.reapOnce.Do(func() { close(p.reap) })
	return nil
}

// VerifyState proves the live daemon holds a file in the declared state tree.
// It runs after readiness, when a database has actually been opened.
func (p *Process) VerifyState() error {
	if err := p.Alive(); err != nil {
		return err
	}
	proc, err := procfs.NewProc(p.Identity.PID)
	if err != nil {
		return err
	}
	targets, err := proc.FileDescriptorTargets()
	if err != nil {
		return err
	}
	root, err := filepath.EvalSymlinks(p.Spec.StateDirectory)
	if err != nil {
		return err
	}
	for _, target := range targets {
		if strings.HasPrefix(target, root+string(os.PathSeparator)) {
			return p.Alive()
		}
	}
	return errors.New("declared state tree is not open in the measured daemon")
}

// VerifyEndpoint ties a local listening socket to this exact process. Network
// identity is additionally verified by the Ouroboros handshake, not by a label.
func (p *Process) VerifyEndpoint(ctx context.Context, address string) error {
	if err := p.Alive(); err != nil {
		return err
	}
	proc, err := procfs.NewProc(p.Identity.PID)
	if err != nil {
		return err
	}
	targets, err := proc.FileDescriptorTargets()
	if err != nil {
		return err
	}
	owned := make(map[uint64]bool)
	for _, target := range targets {
		if socket, ok := strings.CutPrefix(target, "socket:["); ok {
			n, e := strconv.ParseUint(
				strings.TrimSuffix(socket, "]"),
				10,
				64,
			)
			if e != nil {
				return e
			}
			owned[n] = true
		}
	}
	if filepath.IsAbs(address) {
		conn, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(
			ctx,
			"unix",
			address,
		)
		if err != nil {
			return err
		}
		unixConn, ok := conn.(*net.UnixConn)
		if !ok {
			return errors.Join(
				errors.New("endpoint is not a Unix stream"),
				conn.Close(),
			)
		}
		peer, err := ReadUnixPeerCredentials(unixConn)
		err = errors.Join(err, conn.Close())
		if err != nil {
			return err
		}
		if peer.PID != p.Identity.PID {
			return errors.New(
				"unix endpoint peer credentials do not belong to the measured daemon",
			)
		}
		// Secure listeners may bind a temporary path and rename it. Kernel
		// socket path text does not follow that rename; SO_PEERCRED identifies
		// the actual listener reached through the declared pathname instead.
		return errors.Join(
			p.Alive(),
			p.journal.Append(
				p.Spec.Name,
				p.Spec.Generation,
				"process.endpoint_probe",
				time.Now(),
				map[string]any{
					"address": address,
					"kind":    "unix-peer-credentials",
					"pid":     peer.PID,
				},
			),
		)
	} else {
		host, port, e := net.SplitHostPort(address)
		if e != nil {
			return e
		}
		ip := net.ParseIP(host)
		if ip == nil {
			return errors.New("process endpoint identity requires a numeric local IP")
		}
		pn, e := strconv.ParseUint(port, 10, 16)
		if e != nil {
			return e
		}
		for _, table := range []string{"tcp", "tcp6"} {
			path := filepath.Join("/proc", strconv.Itoa(p.Identity.PID), "net", table)
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			matched, err := ownsTCPListener(data, ip, pn, owned)
			if err != nil {
				return err
			}
			if matched {
				return p.Alive()
			}
		}
		return p.verifyAcceptedTCP(ctx, address)
	}
}

func kernelTCPEndpoint(ip net.IP, port int, ipv6 bool) string {
	if ipv6 {
		ip = ip.To16()
	} else {
		ip = ip.To4()
	}
	var encoded strings.Builder
	for i := 0; i < len(ip); i += 4 {
		fmt.Fprintf(&encoded, "%08X", binary.NativeEndian.Uint32(ip[i:i+4]))
	}
	return fmt.Sprintf("%s:%04X", encoded.String(), port)
}

func (p *Process) verifyAcceptedTCP(ctx context.Context, address string) error {
	probe, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(probe, "tcp", address)
	if err != nil {
		return err
	}
	defer conn.Close() //nolint:errcheck
	local, localOK := conn.LocalAddr().(*net.TCPAddr)
	remote, remoteOK := conn.RemoteAddr().(*net.TCPAddr)
	if !localOK || !remoteOK {
		return errors.New("endpoint probe has no TCP tuple")
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		proc, err := procfs.NewProc(p.Identity.PID)
		if err != nil {
			return err
		}
		targets, err := proc.FileDescriptorTargets()
		if err != nil {
			return err
		}
		owned := make(map[string]bool)
		for _, target := range targets {
			if socket, ok := strings.CutPrefix(target, "socket:["); ok {
				owned[strings.TrimSuffix(socket, "]")] = true
			}
		}
		for _, family := range []string{"tcp", "tcp6"} {
			data, err := os.ReadFile(
				filepath.Join(
					"/proc",
					strconv.Itoa(p.Identity.PID),
					"net",
					family,
				),
			)
			if err != nil {
				return err
			}
			serverTuple := kernelTCPEndpoint(
				remote.IP,
				remote.Port,
				family == "tcp6",
			)
			clientTuple := kernelTCPEndpoint(
				local.IP,
				local.Port,
				family == "tcp6",
			)
			for _, line := range strings.Split(string(data), "\n")[1:] {
				fields := strings.Fields(line)
				if len(fields) < 10 || fields[3] != "01" || !owned[fields[9]] ||
					fields[1] != serverTuple ||
					fields[2] != clientTuple {
					continue
				}
				if err := p.Alive(); err != nil {
					return err
				}
				return p.journal.Append(
					p.Spec.Name,
					p.Spec.Generation,
					"process.endpoint_probe",
					time.Now(),
					map[string]any{
						"kind":                "tcp-accepted-socket",
						"endpoint":            address,
						"server_socket_inode": fields[9],
						"identity":            p.Identity,
					},
				)
			}
		}
		select {
		case <-probe.Done():
			return errors.Join(
				context.Cause(probe),
				errors.New(
					"TCP endpoint has no accepted socket owned by the measured daemon",
				),
			)
		case <-ticker.C:
		}
	}
}

// Wait waits for an owned finite command and all its output. It never turns a
// zero generator exit into evidence that setup, offers or node outcomes passed.
func (p *Process) Wait(ctx context.Context) error {
	if p.cmd == nil {
		return errors.New("cannot wait for an attached process")
	}
	for _, completed := range []<-chan struct{}{p.done, p.captureDone} {
		select {
		case <-completed:
			continue
		default:
		}
		select {
		case <-completed:
		case <-ctx.Done():
			select {
			case <-completed:
			default:
				return context.Cause(ctx)
			}
		}
	}
	if ctx.Err() == context.Canceled {
		return context.Cause(ctx)
	}
	if deadline, bounded := ctx.Deadline(); bounded &&
		!p.CompletedBefore(deadline) {
		return context.DeadlineExceeded
	}
	p.captureMu.Lock()
	defer p.captureMu.Unlock()
	return errors.Join(p.waitErr, p.captureErr)
}

// CompletionTime returns when the owned process exited, and false until the
// reaper has published that timestamp.
func (p *Process) CompletionTime() (time.Time, bool) {
	select {
	case <-p.done:
		return p.exitedAt, true
	default:
		return time.Time{}, false
	}
}

// CompletedBefore checks both process exit and pipe drain against the same
// monotonic controller deadline. It establishes a finite generator's window
// membership without treating its UTC log timestamps as a monotonic clock.
func (p *Process) CompletedBefore(deadline time.Time) bool {
	if p.cmd == nil || deadline.IsZero() {
		return false
	}
	select {
	case <-p.done:
	default:
		return false
	}
	select {
	case <-p.captureDone:
	default:
		return false
	}
	return !p.exitedAt.After(deadline) && !p.capturedAt.After(deadline)
}

// Stop drains and reaps an owned daemon, forcing only that generation when its
// caller's shutdown deadline expires. An attachment is never signaled.
func (p *Process) Stop(ctx context.Context) error {
	if p.cmd == nil {
		return errors.New("disruption unsupported for attached processes")
	}
	p.closeOnce.Do(func() {
		defer func() {
			if p.terminalIO != nil {
				p.terminalIOMu.Lock()
				p.closeErr = errors.Join(p.closeErr, p.terminalIO.Close())
				p.terminalIOMu.Unlock()
			}
			p.closeErr = errors.Join(p.closeErr, unix.Close(p.pidfd))
		}()
		terminal := false
		if p.Spec.WaitBeforeReap {
			select {
			case <-p.terminal:
				terminal = p.terminalErr == nil
			default:
			}
		}
		if !terminal {
			err := unix.PidfdSendSignal(p.pidfd, unix.SIGTERM, nil, 0)
			if err != nil && !errors.Is(err, unix.ESRCH) {
				p.closeErr = err
			}
			p.ownerStop = err == nil
		}
		if p.startGate != nil {
			p.closeErr = errors.Join(p.closeErr, p.startGate.Abort())
		}
		if p.Spec.WaitBeforeReap {
			p.closeErr = errors.Join(p.closeErr, p.ReleaseReap())
		}
		select {
		case <-p.done:
		case <-ctx.Done():
			p.closeErr = errors.Join(
				p.closeErr,
				ctx.Err(),
				unix.PidfdSendSignal(p.pidfd, unix.SIGKILL, nil, 0),
			)
			<-p.done
		}
		select {
		case <-p.captureDone:
		case <-ctx.Done():
			p.closeErr = errors.Join(p.closeErr, ctx.Err())
			for _, r := range p.readers {
				_ = r.Close()
			}
			<-p.captureDone
		}
		p.captureMu.Lock()
		p.closeErr = errors.Join(p.closeErr, p.captureErr)
		p.captureMu.Unlock()
		// A daemon that handles SIGTERM exits normally. An unhandled SIGTERM
		// is expected only for a deliberate owner stop, not for Wait.
		var exit *exec.ExitError
		expectedTerm := errors.As(p.waitErr, &exit) &&
			exit.Sys().(syscall.WaitStatus).Signaled() &&
			exit.Sys().(syscall.WaitStatus).Signal() == syscall.SIGTERM
		if p.waitErr != nil && !expectedTerm {
			p.closeErr = errors.Join(p.closeErr, p.waitErr)
		}
		p.closeErr = errors.Join(
			p.closeErr,
			p.journal.Append(
				p.Spec.Name,
				p.Spec.Generation,
				"process.stop",
				time.Now(),
				map[string]any{
					"identity":    p.Identity,
					"error":       errorText(p.closeErr),
					"exited_at":   p.exitedAt.UTC(),
					"captured_at": p.capturedAt.UTC(),
					"exited_elapsed_ns": p.exitedAt.Sub(p.journal.start).
						Nanoseconds(),
					"captured_elapsed_ns": p.capturedAt.Sub(p.journal.start).
						Nanoseconds(),
				},
			),
		)
	})
	return p.closeErr
}

// OwnerStopInitiated reports whether Stop delivered SIGTERM through this
// process generation's pidfd. A process that exited before the signal is not
// attributed to its owner, even when it returned success.
func (p *Process) OwnerStopInitiated() bool {
	return p.ownerStop
}

func errorText(err error) string {
	if err != nil {
		return err.Error()
	}
	return ""
}

// procfs addresses store each 32-bit word in host byte order, including IPv6.
// Only the requested address family is accepted; a wildcard in the other family
// does not prove whether the socket permits dual-stack connections.
func ownsTCPListener(
	data []byte,
	expected net.IP,
	port uint64,
	owned map[uint64]bool,
) (bool, error) {
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) == 0 || !strings.Contains(lines[0], "local_address") {
		return false, errors.New("invalid kernel TCP table header")
	}
	for _, line := range lines[1:] {
		fields := strings.Fields(line)
		if len(fields) < 10 {
			return false, errors.New("incomplete kernel TCP socket row")
		}
		inode, err := strconv.ParseUint(fields[9], 10, 64)
		if err != nil {
			return false, err
		}
		if !owned[inode] || fields[3] != "0A" {
			continue
		}
		address, portText, ok := strings.Cut(fields[1], ":")
		if !ok {
			return false, errors.New("invalid kernel TCP address")
		}
		localPort, err := strconv.ParseUint(portText, 16, 16)
		if err != nil {
			return false, err
		}
		if localPort != port {
			continue
		}
		raw, err := hex.DecodeString(address)
		if err != nil || len(raw) != net.IPv4len && len(raw) != net.IPv6len {
			return false, errors.New("invalid kernel TCP IP encoding")
		}
		if (expected.To4() != nil) != (len(raw) == net.IPv4len) {
			continue
		}
		for i := 0; i < len(raw); i += 4 {
			word := binary.BigEndian.Uint32(raw[i : i+4])
			binary.NativeEndian.PutUint32(raw[i:i+4], word)
		}
		ip := net.IP(raw)
		if ip.Equal(expected) || ip.IsUnspecified() {
			return true, nil
		}
	}
	return false, nil
}

// FinalizedStreamArtifact returns the owned stream manifest only after every
// capture writer has closed and the process's capture completed successfully.
func (p *Process) FinalizedStreamArtifact(stream string) (RawArtifact, error) {
	select {
	case <-p.captureDone:
	default:
		return RawArtifact{}, errors.New("process streams have not finalized")
	}
	p.captureMu.Lock()
	defer p.captureMu.Unlock()
	if p.captureErr != nil {
		return RawArtifact{}, p.captureErr
	}
	artifact, ok := p.artifacts[stream]
	if !ok || !artifact.Complete || artifact.Error != "" {
		return RawArtifact{}, errors.New(
			"process lacks a complete finalized stream",
		)
	}
	return artifact, nil
}
