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

package config

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
	dingoversion "github.com/blinklabs-io/dingo/internal/version"
	"github.com/blinklabs-io/dingo/peergov"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	ouroboros "github.com/blinklabs-io/gouroboros"
)

const (
	minUnprivilegedPort = 1024
	maxPort             = 65535
	// DefaultUnixSocketMode restricts pathname sockets to their owner.
	DefaultUnixSocketMode = "0600"
	// maxKESAgentSignTimeout is exclusive. A sign-mode request blocks the
	// slot-aligned forging loop, so it must finish before the next mainnet
	// slot.
	maxKESAgentSignTimeout = time.Second
	// minLedgerUtxoMemTableSize is the smallest memtable the live UTxO set's
	// Badger store opens with: Badger limits a transaction to 15% of the
	// memtable and refuses a store whose value threshold, 1 MiB, exceeds that,
	// so the memtable must be at least ceil(1 MiB / 0.15) bytes.
	minLedgerUtxoMemTableSize = 6990507
)

// ValidateLedgerUtxoStorageSizes rejects a negative live UTxO set Badger
// size, and a non-zero memtable smaller than the store opens with.
func ValidateLedgerUtxoStorageSizes(
	blockCacheSize, memTableSize int64,
) []error {
	var errs []error
	if blockCacheSize < 0 {
		errs = append(errs, errors.New(
			"ledgerUtxoBlockCacheSize must not be negative",
		))
	}
	if memTableSize < 0 {
		errs = append(errs, errors.New(
			"ledgerUtxoMemTableSize must not be negative",
		))
	} else if memTableSize != 0 && memTableSize < minLedgerUtxoMemTableSize {
		errs = append(errs, fmt.Errorf(
			"ledgerUtxoMemTableSize must be zero or at least %d bytes, got %d",
			minLedgerUtxoMemTableSize, memTableSize,
		))
	}
	return errs
}

// ValidateKESKeySources rejects a block producer that names both a local KES
// signing key file and a KES agent socket: an operator's explicit choice of
// key source should never be silently discarded in favor of the other.
func ValidateKESKeySources(kesKeyPath, kesAgentSocket string) error {
	if kesKeyPath != "" && kesAgentSocket != "" {
		return errors.New(
			"blockProducer cannot set both shelleyKesKey and shelleyKesAgentSocket",
		)
	}
	return nil
}

// validateHostPort checks that addr is host:port with a non-empty host and a
// numeric port in 1-65535.
func validateHostPort(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if host == "" {
		return errors.New("empty host")
	}
	if p, err := strconv.ParseUint(port, 10, 16); err != nil || p == 0 {
		return fmt.Errorf("port %q is not in 1-65535", port)
	}
	return nil
}

// ValidateAdvertiseAddress checks that addr is an IP:port that remote nodes
// can route to. The PeerSharing wire format carries IP literals only, and
// peers drop non-routable addresses, so anything else would never be shared.
func ValidateAdvertiseAddress(addr string) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return errors.New("must be an IP literal and port, as IP:port")
	}
	if ap.Port() == 0 {
		return errors.New("port must be in 1-65535")
	}
	if !peergov.IsRoutableIP(ap.Addr().Unmap().AsSlice()) {
		return errors.New("must be a globally routable address")
	}
	return nil
}

// kesAgentAddressKey returns the listener a remote KES agent address names,
// for spotting two pools that share one: an IP literal in its canonical form,
// any other host lower-cased, and the port as a number, so a zero-padded port
// that validateHostPort accepts, a host typed in another case and the
// different spellings of one IPv6 address all compare equal. An address that
// does not parse returns "", since validateHostPort reports it already.
func kesAgentAddressKey(addr string) string {
	host, port, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil || host == "" {
		return ""
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		return ""
	}
	host = strings.ToLower(host)
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	}
	return net.JoinHostPort(host, strconv.FormatUint(p, 10))
}

// validateRemoteKESAgent checks a pool's remote KES agent configuration: one
// KES source only, sign mode, every address host:port, and a transport that
// can work: the server pin, the server CA and the client certificate are
// optional, but need TLS, so plain TCP takes none of them, and a client
// certificate is set as a pair.
// Without an address, any remote transport option is refused, so a mistyped
// remote configuration cannot fall back to local or Unix-socket signing.
// prefix is prepended to every setting name, so errors name the list entry
// they came from.
func validateRemoteKESAgent(p BlockProducerPool, prefix string) []error {
	field := func(name string) string { return prefix + name }
	var errs []error
	if p.ShelleyKESAgentAddress != "" && len(p.ShelleyKESAgentAddresses) > 0 {
		errs = append(errs, fmt.Errorf(
			"%s and %s are two ways to name the remote agents; set one",
			field("shelleyKesAgentAddress"),
			field("shelleyKesAgentAddresses"),
		))
	}
	addresses := p.RemoteAgentAddresses()
	if len(addresses) == 0 {
		for _, opt := range []struct {
			name string
			set  bool
		}{
			{"shelleyKesAgentPlaintext", p.ShelleyKESAgentPlaintext},
			{"shelleyKesAgentProfile", p.ShelleyKESAgentProfile != ""},
			{
				"shelleyKesAgentClientCertFile",
				p.ShelleyKESAgentClientCertFile != "",
			},
			{
				"shelleyKesAgentClientKeyFile",
				p.ShelleyKESAgentClientKeyFile != "",
			},
			{
				"shelleyKesAgentServerSpkiSha256",
				strings.TrimSpace(p.ShelleyKESAgentServerSPKISHA256) != "",
			},
			{"shelleyKesAgentCaFile", p.ShelleyKESAgentCAFile != ""},
		} {
			if opt.set {
				errs = append(errs, fmt.Errorf(
					"%s requires %s or %s",
					field(opt.name),
					field("shelleyKesAgentAddress"),
					field("shelleyKesAgentAddresses"),
				))
			}
		}
		return errs
	}
	if p.ShelleyKESKey != "" || p.ShelleyKESAgentSocket != "" {
		name := field("shelleyKesAgentAddress")
		if len(p.ShelleyKESAgentAddresses) > 0 {
			name = field("shelleyKesAgentAddresses")
		}
		errs = append(errs, fmt.Errorf(
			"blockProducer cannot set %s together with %s or %s",
			name,
			field("shelleyKesKey"),
			field("shelleyKesAgentSocket"),
		))
	}
	for i, address := range addresses {
		if err := validateHostPort(address); err != nil {
			name := field("shelleyKesAgentAddress")
			if len(p.ShelleyKESAgentAddresses) > 0 {
				name = fmt.Sprintf(
					"%s[%d]",
					field("shelleyKesAgentAddresses"),
					i,
				)
			}
			errs = append(errs, fmt.Errorf(
				"%s %q must be host:port: %w",
				name,
				address,
				err,
			))
		}
	}
	if p.ShelleyKESAgentMode != "" && p.ShelleyKESAgentMode != "sign" {
		errs = append(errs, fmt.Errorf(
			"a remote KES agent supports only %s \"sign\", got %q",
			field("shelleyKesAgentMode"),
			p.ShelleyKESAgentMode,
		))
	}
	clientCert := p.ShelleyKESAgentClientCertFile != "" ||
		p.ShelleyKESAgentClientKeyFile != ""
	if clientCert && (p.ShelleyKESAgentClientCertFile == "" ||
		p.ShelleyKESAgentClientKeyFile == "") {
		errs = append(errs, fmt.Errorf(
			"%s and %s must be set together",
			field("shelleyKesAgentClientCertFile"),
			field("shelleyKesAgentClientKeyFile"),
		))
	}
	pinned := strings.TrimSpace(p.ShelleyKESAgentServerSPKISHA256) != ""
	if p.ShelleyKESAgentPlaintext {
		if pinned || clientCert {
			errs = append(errs, fmt.Errorf(
				"%s and a client certificate need TLS, so %s takes neither",
				field("shelleyKesAgentServerSpkiSha256"),
				field("shelleyKesAgentPlaintext"),
			))
		}
		if p.ShelleyKESAgentCAFile != "" {
			errs = append(errs, fmt.Errorf(
				"%s needs TLS, so %s does not take it",
				field("shelleyKesAgentCaFile"),
				field("shelleyKesAgentPlaintext"),
			))
		}
		return errs
	}
	if pinned {
		if pin, err := hex.DecodeString(
			strings.TrimSpace(p.ShelleyKESAgentServerSPKISHA256),
		); err != nil || len(pin) != sha256.Size {
			errs = append(errs, fmt.Errorf(
				"%s must be %d hex characters",
				field("shelleyKesAgentServerSpkiSha256"),
				2*sha256.Size,
			))
		}
	}
	return errs
}

// validateBlockProducerPool checks one pool's key settings. prefix is empty
// for the top-level settings and "blockProducerPools[i]." for a list entry.
func validateBlockProducerPool(p BlockProducerPool, prefix string) []error {
	var errs []error
	var missing []string
	if p.ShelleyVRFKey == "" {
		missing = append(missing, prefix+"shelleyVrfKey")
	}
	// The KES signing key is only required when it is local. With a KES
	// agent configured, the key lives with the agent instead -- that is the
	// whole point of the agent -- so requiring both made an agent-only
	// configuration impossible to start.
	if p.ShelleyKESKey == "" && p.ShelleyKESAgentSocket == "" &&
		len(p.RemoteAgentAddresses()) == 0 {
		missing = append(missing, prefix+"shelleyKesKey")
	}
	if err := ValidateKESKeySources(
		p.ShelleyKESKey,
		p.ShelleyKESAgentSocket,
	); err != nil {
		if prefix != "" {
			err = fmt.Errorf("%s: %w", strings.TrimSuffix(prefix, "."), err)
		}
		errs = append(errs, err)
	}
	errs = append(errs, validateRemoteKESAgent(p, prefix)...)
	if p.ShelleyKESAgentShared {
		mode := p.ShelleyKESAgentMode
		if mode == "" {
			switch {
			case len(p.RemoteAgentAddresses()) > 0:
				mode = "sign"
			case p.ShelleyKESAgentSocket != "":
				mode = "serve-key"
			}
		}
		if mode != "sign" ||
			(p.ShelleyKESAgentSocket == "" && len(p.RemoteAgentAddresses()) == 0) {
			errs = append(errs, fmt.Errorf(
				"%sshelleyKesAgentShared requires a KES agent in sign mode",
				prefix,
			))
		}
	}
	if p.ShelleyOperationalCertificate == "" {
		missing = append(missing, prefix+"shelleyOperationalCertificate")
	}
	if len(missing) > 0 {
		errs = append(errs, fmt.Errorf(
			"blockProducer enabled but missing required key paths: %v",
			missing,
		))
	}
	return errs
}

// ValidateBarkEventSources checks the nodes this node follows: every source
// needs a unique name and an http or https URL.
func ValidateBarkEventSources(sources []BarkEventSource) []error {
	var errs []error
	seen := make(map[string]struct{}, len(sources))
	for i, src := range sources {
		key := fmt.Sprintf("barkEventSources[%d]", i)
		if src.Name == "" {
			errs = append(errs, fmt.Errorf("%s: name is required", key))
		} else if _, dup := seen[src.Name]; dup {
			errs = append(errs, fmt.Errorf(
				"%s: duplicate name %q", key, src.Name,
			))
		}
		seen[src.Name] = struct{}{}
		u, err := url.Parse(src.URL)
		if err != nil || u.Host == "" ||
			(u.Scheme != "http" && u.Scheme != "https") {
			errs = append(errs, fmt.Errorf(
				"%s: url must be an http or https URL", key,
			))
		}
	}
	return errs
}

// validateBlockProducerPools checks the pools a block producer forges for:
// the top-level key settings, or the blockProducerPools list, never both.
func (c *Config) validateBlockProducerPools() []error {
	if len(c.BlockProducerPools) == 0 {
		return validateBlockProducerPool(c.singlePool(), "")
	}
	var errs []error
	if c.HasSinglePoolKeys() {
		errs = append(errs, errors.New(
			"blockProducerPools replaces shelleyVrfKey, shelleyKesKey, "+
				"shelleyOperationalCertificate, shelleyKesAgentSocket, "+
				"shelleyKesAgentMode, shelleyKesAgentAddress, "+
				"shelleyKesAgentClientCertFile, shelleyKesAgentClientKeyFile, "+
				"shelleyKesAgentServerSpkiSha256, shelleyKesAgentPlaintext and "+
				"shelleyKesAgentProfile and shelleyKesAgentShared; set them in each pool",
		))
	}
	opCerts := make(map[string]int, len(c.BlockProducerPools))
	for i, p := range c.BlockProducerPools {
		prefix := fmt.Sprintf("blockProducerPools[%d].", i)
		errs = append(errs, validateBlockProducerPool(p, prefix)...)
		if p.ShelleyKESAgentMode != "" &&
			p.ShelleyKESAgentMode != "serve-key" &&
			p.ShelleyKESAgentMode != "sign" {
			errs = append(errs, fmt.Errorf(
				"invalid %sshelleyKesAgentMode %q: must be \"serve-key\" or \"sign\"",
				prefix,
				p.ShelleyKESAgentMode,
			))
		}
		if p.ShelleyOperationalCertificate == "" {
			continue
		}
		path := filepath.Clean(p.ShelleyOperationalCertificate)
		if j, dup := opCerts[path]; dup {
			errs = append(errs, fmt.Errorf(
				"blockProducerPools[%d] and blockProducerPools[%d] use the same operational certificate %q",
				j,
				i,
				p.ShelleyOperationalCertificate,
			))
			continue
		}
		opCerts[path] = i
	}
	return append(errs, c.validateSharedKESAgentAddresses()...)
}

// validateSharedKESAgentAddresses checks the pools that reach one remote KES
// agent listener. The agent binds each session to the profile it names, so
// pools that share a listener, through any entry of their address lists,
// must each name a profile, and different ones. A local socket is not
// checked: it serves several pools through its profiles.
func (c *Config) validateSharedKESAgentAddresses() []error {
	var errs []error
	// users maps a listener to the pools that use it, in list order.
	users := make(map[string][]int)
	reported := make(map[[2]int]bool)
	for i, p := range c.BlockProducerPools {
		for _, address := range p.RemoteAgentAddresses() {
			addr := kesAgentAddressKey(address)
			if addr == "" {
				continue
			}
			if slices.Contains(users[addr], i) {
				continue
			}
			for _, j := range users[addr] {
				if reported[[2]int{j, i}] {
					continue
				}
				prev := c.BlockProducerPools[j].ShelleyKESAgentProfile
				switch {
				case prev == "" || p.ShelleyKESAgentProfile == "":
					errs = append(errs, fmt.Errorf(
						"blockProducerPools[%d] and blockProducerPools[%d] use the same shelleyKesAgentAddress %q, "+
							"so each must set shelleyKesAgentProfile to the agent profile it signs for",
						j,
						i,
						address,
					))
				case prev == p.ShelleyKESAgentProfile:
					errs = append(errs, fmt.Errorf(
						"blockProducerPools[%d] and blockProducerPools[%d] use the same shelleyKesAgentAddress %q "+
							"and the same shelleyKesAgentProfile %q; each pool needs its own profile",
						j,
						i,
						address,
						prev,
					))
				default:
					continue
				}
				reported[[2]int{j, i}] = true
			}
			users[addr] = append(users[addr], i)
		}
	}
	return errs
}

func ValidateKESAgentSignTimeout(timeout time.Duration) error {
	if timeout < 0 || timeout >= maxKESAgentSignTimeout {
		return fmt.Errorf(
			"shelleyKesAgentSignTimeout (%s) must be zero (use default) or positive and less than %s",
			timeout,
			maxKESAgentSignTimeout,
		)
	}
	return nil
}

// minKeyWatchInterval keeps the credential file watch from reading the key
// files many times a second.
const minKeyWatchInterval = time.Second

// ValidateKeyWatchInterval accepts zero (watch disabled) or an interval of at
// least a second.
func ValidateKeyWatchInterval(interval time.Duration) error {
	if interval != 0 && interval < minKeyWatchInterval {
		return fmt.Errorf(
			"shelleyKeyWatchInterval (%s) must be zero (disabled) or at least %s",
			interval,
			minKeyWatchInterval,
		)
	}
	return nil
}

// ValidateMithrilPublicBaseURL accepts an absolute HTTP(S) origin.
func ValidateMithrilPublicBaseURL(value string) error {
	u, err := url.Parse(value)
	if err != nil {
		// The *url.Error quotes value: a '/', '?' or '#' in a password
		// ends the authority early, and the password is then reported as
		// an invalid port.
		return errors.New("invalid URL: malformed URL")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return errors.New("must use HTTP or HTTPS")
	}
	if u.Host == "" || u.Hostname() == "" || u.User != nil || u.Opaque != "" ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery ||
		strings.Contains(value, "#") {
		return errors.New(
			"must be an origin without credentials, a path, query, or fragment",
		)
	}
	return nil
}

// AcceptedChainsyncStrategies mirrors the names accepted by
// chainsync.ParseHeaderSyncStrategy. The chainsync tests check parity
// in both directions.
var AcceptedChainsyncStrategies = []string{
	"", "primary", "parallel", "round-robin", "roundrobin", "round_robin",
}

// AcceptedMithrilBackends mirrors mithril.AcceptedBackends plus the
// empty string (which selects the default v2), matching cmd/dingo's
// resolveMithrilBackend. A parity test in cmd/dingo checks both lists.
var AcceptedMithrilBackends = []string{"", "v2"}

// FullPotRewardsStandardNetwork reports whether network/networkMagic identifies
// a predefined non-devnet network where CIP-0163 full-pot rewards must not be
// enabled accidentally. Network magic is checked too, so a custom name cannot
// opt in while still pointing at a public network magic.
func FullPotRewardsStandardNetwork(
	network string,
	networkMagic uint32,
) (string, bool) {
	if network != "" {
		if known, ok := ouroboros.NetworkByName(network); ok &&
			known.Name != ouroboros.NetworkDevnet.Name {
			return known.Name, true
		}
	}
	if networkMagic != 0 {
		if known, ok := ouroboros.NetworkByNetworkMagic(networkMagic); ok &&
			known.Name != ouroboros.NetworkDevnet.Name {
			return known.Name, true
		}
	}
	return "", false
}

// MusashiNetworkIdentityConflict reports whether network/networkMagic mixes the
// experimental Musashi network (the IOG Leios prototype) with a *different*
// predefined network, returning the name of the network it collides with.
//
// The network name selects built-in configuration while network magic selects
// peers during the handshake. A half-matching configuration therefore mixes
// two network identities.
//
// A custom name or an unregistered magic is not a conflict — those are private
// prototype deployments (e.g. a Musashi mirror). Devnet is excluded for the
// same reason it is excluded from FullPotRewardsStandardNetwork: it is a local
// test network, not a production-like profile.
func MusashiNetworkIdentityConflict(
	network string,
	networkMagic uint32,
) (string, bool) {
	nameIsMusashi := network == ouroboros.NetworkCardanoMusashi.Name
	magicIsMusashi := networkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic
	if nameIsMusashi && !magicIsMusashi && networkMagic != 0 {
		if known, ok := ouroboros.NetworkByNetworkMagic(networkMagic); ok &&
			known.Name != ouroboros.NetworkCardanoMusashi.Name &&
			known.Name != ouroboros.NetworkDevnet.Name {
			return known.Name, true
		}
	}
	if magicIsMusashi && !nameIsMusashi && network != "" {
		if known, ok := ouroboros.NetworkByName(network); ok &&
			known.Name != ouroboros.NetworkCardanoMusashi.Name &&
			known.Name != ouroboros.NetworkDevnet.Name {
			return known.Name, true
		}
	}
	return "", false
}

// MusashiPrototypeNetwork reports whether network/networkMagic unambiguously
// identifies the Musashi prototype network: the name "musashi" or the magic
// 164, with no conflicting standard network (see
// MusashiNetworkIdentityConflict). It gates prototype-only protocol behavior
// that a client of a standard network could not decode.
//
// A conflicting identity is deliberately not the prototype network. Startup
// validation rejects those configurations outright, but returning false here
// keeps the behavior off for an embedder that never calls Validate.
func MusashiPrototypeNetwork(network string, networkMagic uint32) bool {
	if _, conflict := MusashiNetworkIdentityConflict(
		network,
		networkMagic,
	); conflict {
		return false
	}
	return network == ouroboros.NetworkCardanoMusashi.Name ||
		networkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic
}

// Validate checks the fully merged configuration (defaults, YAML,
// environment, CLI flags) for invalid values and nonsensical
// combinations. Every problem found is returned, joined into a single
// error, so the operator can fix them all in one pass. It is called
// from cmd/dingo after CLI flags have been applied and ApplyDefaults
// has filled in derived defaults, before any services start;
// LoadConfig alone does not see CLI flag values.
//
// effectiveMode is the run mode the invocation will actually execute.
// For the bare `dingo` process it is c.RunMode, but the one-shot
// subcommands (load, sync, mithril) run a fixed operation regardless of
// the configured runMode, so cmd/dingo passes the mode reflecting what
// the command does. It governs which listeners and sources are required.
func (c *Config) Validate(effectiveMode RunMode) error {
	c.ApplyRunModeOverrides(effectiveMode)
	return c.validate(effectiveMode, minBindablePort())
}

// ParseUnixSocketMode parses an octal pathname-socket mode and rejects modes
// that allow users outside the owner or group to connect.
func ParseUnixSocketMode(value string) (os.FileMode, error) {
	if value == "" {
		value = DefaultUnixSocketMode
	}
	parsed, err := strconv.ParseUint(value, 8, 9)
	if err != nil {
		return 0, fmt.Errorf("must be an octal permission mode: %w", err)
	}
	mode := os.FileMode(parsed)
	if runtime.GOOS != "windows" && mode&0o002 != 0 {
		return 0, errors.New("must not permit writes by other users")
	}
	return mode, nil
}

// minBindablePort returns the lowest TCP port this process may bind;
// configured ports below it are privileged and rejected. Root (euid 0)
// may bind any port, and Windows has no privileged-port restriction
// (os.Geteuid also returns -1 there, which would otherwise misclassify
// every Windows process as unprivileged). On Linux the restriction is
// lifted entirely by CAP_NET_BIND_SERVICE (setcap, systemd
// AmbientCapabilities), and the cutoff is otherwise the kernel's
// net.ipv4.ip_unprivileged_port_start — 1024 by default, 0 inside
// containers under runtimes such as Docker, and possibly any other
// value an operator has set — so the actual sysctl value is used. On
// other Unixes the traditional 1024 cutoff applies.
func minBindablePort() uint {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		return 0
	}
	if runtime.GOOS != "linux" {
		return minUnprivilegedPort
	}
	if hasCapNetBindService() {
		return 0
	}
	if start, err := readProcUint(
		"/proc/sys/net/ipv4/ip_unprivileged_port_start",
	); err == nil && start <= maxPort {
		return uint(start)
	}
	return minUnprivilegedPort
}

// readProcUint reads a procfs file containing a single unsigned
// decimal value.
func readProcUint(path string) (uint64, error) {
	data, err := os.ReadFile(path) //nolint:gosec // fixed procfs paths
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
}

// hasCapNetBindService reports whether the process's effective
// capability set includes CAP_NET_BIND_SERVICE (bit 10), read from the
// CapEff line of /proc/self/status.
func hasCapNetBindService() bool {
	const capNetBindService = 10
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false
	}
	for line := range strings.Lines(string(data)) {
		rest, ok := strings.CutPrefix(line, "CapEff:")
		if !ok {
			continue
		}
		mask, err := strconv.ParseUint(strings.TrimSpace(rest), 16, 64)
		if err != nil {
			return false
		}
		return mask&(1<<capNetBindService) != 0
	}
	return false
}

type apiListenerHosts struct {
	mcp        string
	blockfrost string
	utxorpc    string
}

func effectiveAPIListenerHosts(c *Config) apiListenerHosts {
	hosts := apiListenerHosts{
		mcp:        "127.0.0.1",
		blockfrost: c.BindAddr,
		utxorpc:    "127.0.0.1",
	}
	if host, ok := c.Plugins.API.Mcp.Config["host"].(string); ok {
		hosts.mcp = host
		if host == "" {
			hosts.mcp = c.BindAddr
		}
	}
	if c.Plugins.API.Blockfrost.Provider == "builtin" {
		hosts.blockfrost = "127.0.0.1"
		if host, ok := c.Plugins.API.Blockfrost.Config["host"].(string); ok {
			hosts.blockfrost = host
			if host == "" {
				hosts.blockfrost = c.BindAddr
			}
		}
	}
	if host, ok := c.Plugins.API.Utxorpc.Config["host"].(string); ok {
		hosts.utxorpc = host
		if host == "" {
			hosts.utxorpc = c.BindAddr
		}
	}
	return hosts
}

// validate is the deterministic core of Validate. minBindable is the
// lowest port the process may bind (0 for a privileged process, 1024
// for a typical unprivileged one); it is a parameter so tests do not
// depend on the effective UID or kernel settings of the test runner.
func (c *Config) validate(effectiveMode RunMode, minBindable uint) error {
	var errs []error
	if _, err := ParseUnixSocketMode(c.SocketMode); err != nil {
		errs = append(errs, fmt.Errorf("socketMode %q %w", c.SocketMode, err))
	}
	if _, err := ParseUnixSocketMode(c.DMQ.SocketMode); err != nil {
		errs = append(errs, fmt.Errorf(
			"dmq.socketMode %q %w",
			c.DMQ.SocketMode,
			err,
		))
	}
	if _, err := dingoversion.HeaderProtocolMinor(c.CIP0203Enabled); err != nil {
		errs = append(errs, err)
	}

	if c.AdvertiseAddress != "" {
		if err := ValidateAdvertiseAddress(c.AdvertiseAddress); err != nil {
			errs = append(errs, fmt.Errorf(
				"invalid advertiseAddress %q: %w",
				c.AdvertiseAddress,
				err,
			))
		}
	}

	// Mode enums
	if !c.RunMode.Valid() {
		errs = append(errs, fmt.Errorf(
			"invalid runMode: %q (must be 'serve', 'load', 'dev', or 'leios')",
			c.RunMode,
		))
	}
	if !c.StartEra.Valid() {
		errs = append(errs, fmt.Errorf(
			"invalid startEra: %q (must be empty or 'dijkstra')",
			c.StartEra,
		))
	}
	switch c.StorageMode {
	case "", storageModeCore, storageModeAPI:
	default:
		errs = append(errs, fmt.Errorf(
			"invalid storageMode %q: must be %q or %q",
			c.StorageMode, storageModeCore, storageModeAPI,
		))
	}

	errs = append(errs, c.PluginStore.validate()...)

	if c.LedgerUtxoCheckpointEpochs < 0 {
		errs = append(errs, errors.New(
			"ledgerUtxoCheckpointEpochs must not be negative",
		))
	}
	if c.LedgerUtxoCheckpointKeep < 0 {
		errs = append(errs, errors.New(
			"ledgerUtxoCheckpointKeep must not be negative",
		))
	}
	errs = append(errs, ValidateLedgerUtxoStorageSizes(
		c.LedgerUtxoBlockCacheSize, c.LedgerUtxoMemTableSize,
	)...)

	if c.TxSubmissionMaxPerSecond != nil && *c.TxSubmissionMaxPerSecond < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid txSubmissionMaxPerSecond: %d (must be zero or positive)",
			*c.TxSubmissionMaxPerSecond,
		))
	}

	if c.TrustedNtCIdleTimeout < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid trustedNtCIdleTimeout: %s (must be zero or positive)",
			c.TrustedNtCIdleTimeout,
		))
	}

	for _, pool := range c.TracingAlwaysSamplePools {
		if _, err := ParsePoolKeyHash(pool); err != nil {
			errs = append(errs, fmt.Errorf(
				"invalid tracingAlwaysSamplePools: %w", err,
			))
		}
	}

	if !(c.TracingSampleRatio >= 0 && c.TracingSampleRatio <= 1) {
		errs = append(errs, fmt.Errorf(
			"invalid tracingSampleRatio: %v (must be between 0 and 1)",
			c.TracingSampleRatio,
		))
	}
	if c.TracingComplete &&
		(c.TracingTransportCapacity < 1 || c.TracingTransportCapacity > 1000000) {
		errs = append(
			errs,
			errors.New(
				"invalid tracingTransportCapacity: must be between 1 and 1000000",
			),
		)
	}

	// SQLite without a data directory is a shared-cache in-memory store whose
	// table locks block the ledger's writes while any read transaction is
	// open, which an acquired LocalStateQuery snapshot always holds.
	if c.DatabasePath == "" &&
		(c.Plugins.Storage.Metadata.Provider == "" ||
			c.Plugins.Storage.Metadata.Provider == "sqlite") {
		errs = append(errs, errors.New(
			"databasePath must be set when the metadata provider is sqlite: "+
				"an in-memory SQLite store blocks block production while "+
				"a LocalStateQuery snapshot is held",
		))
	}

	// Load mode requires a source ImmutableDB
	if effectiveMode == RunModeLoad && c.ImmutableDbPath == "" {
		errs = append(errs, errors.New(
			"runMode \"load\" requires immutableDbPath to be set "+
				"(config, DINGO_IMMUTABLE_DB_PATH, or --immutable-db-path)",
		))
	}

	// Ports. Only listeners this invocation actually starts are
	// range-checked, privilege-checked, and checked against each other for
	// collisions: a port configured for a listener that stays inactive
	// cannot bind and so cannot conflict. The active set is derived from
	// the effective run mode plus the storage mode, mirroring the gating in
	// (*dingo.Node).Start and cmd/dingo's node.Run/mithril paths:
	//   - relay: serving modes only (required there);
	//   - private: serving modes only (optional: port 0 disables the TCP
	//     node-to-client listener);
	//   - metrics, debug: serving modes and the Mithril sync operation
	//     (RunModeSync); the read-only Mithril subcommands start neither;
	//   - health: serving modes and the Mithril sync operation
	//     (RunModeSync). The sync bootstrap serves the probe too, reporting
	//     live and not-ready, because the image's HEALTHCHECK runs against
	//     that port for the hours the bootstrap takes and a refused probe
	//     has the container replaced mid-download;
	//   - bark: serving modes only (not storage-gated);
	//   - MCP, UTxORPC: serving modes (not storage-gated);
	//   - Blockfrost, Kupo, Mesh, Midnight: serving modes under API
	//     storage. ApplyRunModeOverrides forces API storage for a serving
	//     dev-mode config before validation; `dingo serve` with runMode "dev"
	//     still runs dev, so the configured mode is consulted alongside the
	//     effective one.
	// The load and read-only Mithril invocations start no listeners, so
	// their ports may be unset (0) and are not checked.
	serving := effectiveMode.RequiresListeners()
	auxListeners := serving || effectiveMode == RunModeSync
	apiListeners := serving &&
		(effectiveMode == RunModeDev || c.RunMode.IsDevMode() ||
			c.StorageMode == storageModeAPI)
	midnightServer := apiListeners && c.Midnight.ServerEnabled
	dmqN2N := serving && c.DMQ.Enabled
	// The peer listener binds one port on each configured address family,
	// so each address contends with the other listeners. With neither set a
	// single wildcard row still range-checks the port.
	var dmqN2NHosts []string
	for _, host := range []string{
		c.DMQ.ListenAddress, c.DMQ.ListenIPv6Address,
	} {
		if host != "" {
			dmqN2NHosts = append(dmqN2NHosts, host)
		}
	}
	if len(dmqN2NHosts) == 0 {
		dmqN2NHosts = []string{""}
	}
	utxorpcPort := APIPluginPort(c.Plugins.API.Utxorpc)
	blockfrostPort := APIPluginPort(c.Plugins.API.Blockfrost)
	kupoPort := APIPluginPort(c.Plugins.API.Kupo)
	meshPort := APIPluginPort(c.Plugins.API.Mesh)
	apiHosts := effectiveAPIListenerHosts(c)
	// Each entry's host is the bind address the listener actually uses
	// at runtime: bindAddr for public listeners, privateBindAddr for the
	// private listener, debugBindAddr for pprof, metricsBindAddr for
	// Prometheus, midnight.host for Midnight, and BarkHost for bark.
	type portSpec struct {
		setting  string
		host     string
		port     uint
		active   bool
		required bool
	}
	dmqPorts := make([]portSpec, 0, len(dmqN2NHosts))
	for _, host := range dmqN2NHosts {
		dmqPorts = append(
			dmqPorts,
			portSpec{"dmq.n2nPort", host, c.DMQ.N2NPort, dmqN2N, false},
		)
	}
	ports := slices.Concat([]portSpec{
		{"port (relay/NtN)", c.BindAddr, c.RelayPort, serving, serving},
		{"privatePort", c.PrivateBindAddr, c.PrivatePort, serving, false},
		{
			"metricsPort",
			c.MetricsBindAddr,
			c.MetricsPort,
			auxListeners,
			false,
		},
		{"debugPort", c.DebugBindAddr, c.DebugPort, auxListeners, false},
		{"healthPort", c.BindAddr, c.HealthPort, auxListeners, false},
		{"barkPort", c.BarkHost, c.BarkPort, serving, false},
		{
			"plugins.api.mcp.config.port",
			apiHosts.mcp,
			APIPluginPort(c.Plugins.API.Mcp),
			serving,
			false,
		},
		{
			"plugins.api.ogmios.config.port",
			c.BindAddr,
			APIPluginPort(c.Plugins.API.Ogmios),
			serving,
			false,
		},
		{
			"plugins.api.utxorpc.config.port",
			apiHosts.utxorpc,
			utxorpcPort,
			serving,
			false,
		},
		{
			"plugins.api.blockfrost.config.port",
			apiHosts.blockfrost,
			blockfrostPort,
			apiListeners,
			false,
		},
		{
			"plugins.api.kupo.config.port",
			c.BindAddr,
			kupoPort,
			apiListeners,
			false,
		},
		{
			"plugins.api.mesh.config.port",
			c.BindAddr,
			meshPort,
			apiListeners,
			false,
		},
		{
			"midnight.port",
			c.Midnight.Host,
			c.Midnight.Port,
			midnightServer,
			midnightServer,
		},
	}, dmqPorts)
	// Two active listeners contending for a port only fails at bind
	// time; catch it here. Zero ports are disabled or OS-assigned, so
	// they don't clash, and a port is only a conflict when the bind
	// addresses overlap: listeners on distinct specific addresses (e.g.
	// 127.0.0.1 and 127.0.0.2) may legally share a port.
	type boundListener struct {
		setting string
		host    string
	}
	seenPorts := make(map[uint][]boundListener, len(ports))
	validated := make(map[string]bool, len(ports))
	for _, p := range ports {
		if !p.active {
			continue
		}
		// A setting listed once per bind address is range-checked once.
		if !validated[p.setting] {
			validated[p.setting] = true
			if err := validatePort(p.setting, p.port, p.required, minBindable); err != nil {
				errs = append(errs, err)
			}
		}
		if p.port == 0 {
			continue
		}
		for _, other := range seenPorts[p.port] {
			// One setting's own addresses (0.0.0.0 and ::) are one listener.
			if other.setting == p.setting ||
				!bindAddrsOverlap(other.host, p.host) {
				continue
			}
			errs = append(errs, fmt.Errorf(
				"port %d is assigned to both %s and %s "+
					"on overlapping bind addresses",
				p.port, other.setting, p.setting,
			))
			break
		}
		seenPorts[p.port] = append(
			seenPorts[p.port],
			boundListener{setting: p.setting, host: p.host},
		)
	}

	// Path traversal guard on the Cardano node config path, matching
	// the network-name guard (INT-03). The path may arrive via env or
	// YAML, so a ".." component could escape an expected config root.
	if err := validatePathNoTraversal("cardanoConfig", c.CardanoConfig); err != nil {
		errs = append(errs, err)
	}

	// TLS cert and key only work as a pair
	if (c.TlsCertFilePath == "") != (c.TlsKeyFilePath == "") {
		errs = append(errs, errors.New(
			"tlsCertFilePath and tlsKeyFilePath must both be set to enable TLS "+
				"(only one is set)",
		))
	}
	// Bark's own key pair overrides the shared one only as a pair.
	if (c.BarkTlsCertFilePath == "") != (c.BarkTlsKeyFilePath == "") {
		errs = append(errs, errors.New(
			"barkTlsCertFilePath and barkTlsKeyFilePath must both be set to "+
				"give Bark its own TLS key pair (only one is set)",
		))
	}

	// The shared api.tls mode enum is checked here so a typo is
	// caught once, with a single clear message, rather than surfacing
	// identically from every API provider that inherits
	// it. Certificate/key presence is deliberately NOT
	// checked here: a provider legitimately may supply only its own
	// certFilePath/keyFilePath while inheriting just `mode: server` from
	// this shared default (see internal/apiconfig.MergeTLS), so
	// completeness can only be judged after node.go merges this default
	// into each provider's own plugins.api.<name>.config.tls --
	// which is where the full pair-completeness check runs, before that
	// provider's listener starts.
	if err := validateAPIMode(
		"api.tls.mode", c.API.TLS.Mode,
		string(apiconfig.TLSModeDisabled), string(apiconfig.TLSModeServer),
	); err != nil {
		errs = append(errs, err)
	}

	if c.BarkArchiveMaxConcurrentFetches < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid barkArchiveMaxConcurrentFetches %d: must not be negative",
			c.BarkArchiveMaxConcurrentFetches,
		))
	}
	if c.BarkArchiveLookupsPerSecond < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid barkArchiveLookupsPerSecond %d: must not be negative",
			c.BarkArchiveLookupsPerSecond,
		))
	}
	if c.BarkArchiveCallerLookupsPerSecond < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid barkArchiveCallerLookupsPerSecond %d: must not be negative",
			c.BarkArchiveCallerLookupsPerSecond,
		))
	}

	for name, v := range map[string]int{
		"barkEventBufferSize":              c.BarkEventBufferSize,
		"barkEventMaxSubscribers":          c.BarkEventMaxSubscribers,
		"barkEventMaxSubscribersPerClient": c.BarkEventMaxSubscribersPerClient,
		"barkMaxRequestBytes":              c.BarkMaxRequestBytes,
	} {
		if v < 0 {
			errs = append(errs, fmt.Errorf(
				"invalid %s %d: must not be negative", name, v,
			))
		}
	}
	errs = append(errs, ValidateBarkEventSources(c.BarkEventSources)...)
	if serving && c.BarkEventEnabled && c.BarkPort == 0 {
		errs = append(
			errs,
			errors.New(
				"barkPort must be non-zero when barkEventEnabled is true",
			),
		)
	}
	if c.BarkEventPublishEnabled && !c.BarkEventEnabled {
		errs = append(
			errs,
			errors.New(
				"barkEventEnabled must be true when barkEventPublishEnabled is true",
			),
		)
	}

	if serving && c.BarkLifecycleEnabled && c.BarkPort == 0 {
		errs = append(
			errs,
			errors.New(
				"barkPort must be non-zero when barkLifecycleEnabled is true",
			),
		)
	}

	// Mempool
	mempoolCapacity, evictionWatermark, rejectionWatermark := c.MempoolSettings()
	if mempoolCapacity < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid plugins.mempool.config.capacity: %d (must not be negative)",
			mempoolCapacity,
		))
	}
	// NaN is checked explicitly: every ordered comparison with NaN is
	// false, so a NaN watermark would slip through the range checks
	// alone and reach mempool threshold arithmetic.
	// EvictionWatermark may be 0 to disable eviction, or a value in (0, 1).
	if math.IsNaN(evictionWatermark) ||
		evictionWatermark < 0 || evictionWatermark >= 1.0 {
		errs = append(errs, fmt.Errorf(
			"invalid plugins.mempool.config.evictionWatermark: %f (must be 0 or in range (0, 1))",
			evictionWatermark,
		))
	}
	if math.IsNaN(rejectionWatermark) ||
		rejectionWatermark <= 0 || rejectionWatermark > 1.0 {
		errs = append(errs, fmt.Errorf(
			"invalid plugins.mempool.config.rejectionWatermark: %f (must be in range (0, 1])",
			rejectionWatermark,
		))
	}
	// Only enforce ordering if eviction is enabled (non-zero).
	if evictionWatermark > 0 && evictionWatermark >= rejectionWatermark {
		errs = append(errs, fmt.Errorf(
			"plugins.mempool.config.evictionWatermark (%f) must be less than rejectionWatermark (%f)",
			evictionWatermark,
			rejectionWatermark,
		))
	}
	if value, ok := c.Plugins.Mempool.Config["revalidationDeltaCap"]; ok {
		revalidationDeltaCap := pluginInt64(value)
		if revalidationDeltaCap <= 0 {
			errs = append(errs, fmt.Errorf(
				"invalid plugins.mempool.config.revalidationDeltaCap: %d (must be positive)",
				revalidationDeltaCap,
			))
		}
	}
	if value, ok := c.Plugins.Mempool.Config["selection"]; ok {
		selection, isString := value.(string)
		if !isString || (selection != MempoolSelectionAdmission &&
			selection != MempoolSelectionFeeDensity) {
			errs = append(errs, fmt.Errorf(
				"invalid plugins.mempool.config.selection: %v (must be %q or %q)",
				value,
				MempoolSelectionAdmission,
				MempoolSelectionFeeDensity,
			))
		}
	}

	if c.TokenRegistry.MaxDecompressedBytes < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid tokenRegistry.maxDecompressedBytes: %d (must not be negative)",
			c.TokenRegistry.MaxDecompressedBytes,
		))
	}
	if c.TokenRegistry.MaxArchiveEntries < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid tokenRegistry.maxArchiveEntries: %d (must not be negative)",
			c.TokenRegistry.MaxArchiveEntries,
		))
	}
	if c.TokenRegistry.MaxAcceptedEntries < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid tokenRegistry.maxAcceptedEntries: %d (must not be negative)",
			c.TokenRegistry.MaxAcceptedEntries,
		))
	}
	if c.TokenRegistry.MaxBatchBytes < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid tokenRegistry.maxBatchBytes: %d (must not be negative)",
			c.TokenRegistry.MaxBatchBytes,
		))
	}
	if c.TokenRegistry.MaxEntryBytes > 0 &&
		c.TokenRegistry.MaxBatchBytes > 0 &&
		c.TokenRegistry.MaxBatchBytes < c.TokenRegistry.MaxEntryBytes {
		errs = append(errs, fmt.Errorf(
			"invalid tokenRegistry.maxBatchBytes: %d (must be at least maxEntryBytes %d)",
			c.TokenRegistry.MaxBatchBytes,
			c.TokenRegistry.MaxEntryBytes,
		))
	}
	if strings.TrimSpace(c.TokenRegistry.TrustedManifestKey) != "" &&
		strings.TrimSpace(c.TokenRegistry.ManifestURL) == "" {
		errs = append(errs, errors.New(
			"tokenRegistry.manifestUrl is required with trustedManifestKey",
		))
	}
	if raw := strings.TrimSpace(c.TokenRegistry.ManifestURL); raw != "" {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
			parsed.User != nil {
			errs = append(errs, errors.New(
				"tokenRegistry.manifestUrl must be an absolute HTTPS URL",
			))
		}
	}
	if raw := strings.TrimSpace(c.TokenRegistry.SourceURL); raw != "" {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
			parsed.User != nil {
			errs = append(errs, errors.New(
				"tokenRegistry.sourceUrl must be an absolute HTTPS URL",
			))
		}
	}
	trustedManifestKey := strings.TrimSpace(
		c.TokenRegistry.TrustedManifestKey,
	)
	if strings.TrimSpace(c.TokenRegistry.ManifestURL) != "" &&
		trustedManifestKey == "" {
		errs = append(errs, errors.New(
			"tokenRegistry.trustedManifestKey is required with manifestUrl",
		))
	}
	if trustedManifestKey != "" {
		decoded, err := hex.DecodeString(trustedManifestKey)
		if err != nil || len(decoded) != ed25519.PublicKeySize {
			errs = append(errs, fmt.Errorf(
				"tokenRegistry.trustedManifestKey must be a %d-byte Ed25519 public key encoded as hexadecimal",
				ed25519.PublicKeySize,
			))
		}
	}

	// Block production needs all three credential paths
	if c.BlockProducer {
		errs = append(errs, c.validateBlockProducerPools()...)
		// Endorser-block production is wired for one pool and one pipeline:
		// a second pool would forge ranking blocks with no Leios support of
		// its own. Musashi forges Leios headers whatever the run mode. Voting
		// is not refused: a vote key file holding several keys votes for
		// every seat they hold, whichever pools the node forges for.
		isMusashi := c.Network == ouroboros.NetworkCardanoMusashi.Name ||
			c.NetworkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic
		if len(c.BlockProducerPools) > 1 &&
			(effectiveMode == RunModeLeios || isMusashi) {
			errs = append(errs, errors.New(
				"blockProducerPools lists more than one pool, which Leios forging does not support",
			))
		}
	}
	if c.ShelleyKESAgentMode != "" &&
		c.ShelleyKESAgentMode != "serve-key" &&
		c.ShelleyKESAgentMode != "sign" {
		errs = append(errs, fmt.Errorf(
			"invalid shelleyKesAgentMode %q: must be \"serve-key\" or \"sign\"",
			c.ShelleyKESAgentMode,
		))
	}
	if err := ValidateKESAgentSignTimeout(
		c.ShelleyKESAgentSignTimeout,
	); err != nil {
		errs = append(errs, err)
	}
	if err := ValidateKeyWatchInterval(c.ShelleyKeyWatchInterval); err != nil {
		errs = append(errs, err)
	}

	// CIP-23 minimum pool margin is basis points; must be within [0, 10000].
	if c.MinPoolMargin > 10_000 {
		errs = append(errs, fmt.Errorf(
			"minPoolMargin (%d) must be in [0, 10000] basis points",
			c.MinPoolMargin,
		))
	}

	// CIP-50 pledge leverage L must be within [1, 10000] when enabled.
	if c.PledgeLeverageEnabled &&
		(c.PledgeLeverage < 1 || c.PledgeLeverage > 10000) {
		errs = append(errs, fmt.Errorf(
			"pledgeLeverage (%d) must be in [1, 10000] when pledgeLeverageEnabled",
			c.PledgeLeverage,
		))
	}

	if c.FullPotRewardsEnabled && !c.UnsafeFullPotRewardsOnStandardNetworks {
		if network, ok := FullPotRewardsStandardNetwork(
			c.Network,
			c.NetworkMagic,
		); ok {
			errs = append(errs, fmt.Errorf(
				"fullPotRewardsEnabled is not permitted on standard network %q "+
					"without unsafeFullPotRewardsOnStandardNetworks",
				network,
			))
		}
	}

	// The network name selects built-in configuration while network magic
	// selects peers during the handshake. Reject a configuration that identifies
	// both Musashi and another predefined network.
	if network, ok := MusashiNetworkIdentityConflict(
		c.Network,
		c.NetworkMagic,
	); ok {
		errs = append(errs, fmt.Errorf(
			"network identity conflict: network %q with networkMagic %d "+
				"identifies both the %q network and the Musashi prototype "+
				"network (name %q, magic %d)",
			c.Network,
			c.NetworkMagic,
			network,
			ouroboros.NetworkCardanoMusashi.Name,
			ouroboros.NetworkCardanoMusashi.NetworkMagic,
		))
	}

	// Network identity
	if c.Network == "" {
		if c.NetworkMagic == 0 {
			errs = append(errs, errors.New(
				"network or networkMagic must be set",
			))
		}
	} else if err := ValidateNetworkName(c.Network); err != nil {
		errs = append(errs, err)
	}

	// Duration strings, parsed downstream at use; fail at startup
	// instead with the setting named
	for _, d := range []struct {
		setting      string
		value        string
		mustPositive bool
	}{
		{"shutdownTimeout", c.ShutdownTimeout, true},
		{"ledgerCatchupTimeout", c.LedgerCatchupTimeout, true},
		{"localStateQueryViewMaxLifetime", c.LocalStateQueryViewMaxLifetime, true},
		{"chainsync.stallTimeout", c.Chainsync.StallTimeout, true},
		// Negative disables Mithril download idle detection
		{"mithril.downloadIdleTimeout", c.Mithril.DownloadIdleTimeout, false},
	} {
		if d.value == "" {
			continue
		}
		parsed, err := time.ParseDuration(d.value)
		if err != nil {
			errs = append(errs, fmt.Errorf(
				"invalid %s %q: %w", d.setting, d.value, err,
			))
			continue
		}
		if d.mustPositive && parsed <= 0 {
			errs = append(errs, fmt.Errorf(
				"invalid %s %q: must be positive", d.setting, d.value,
			))
		}
	}

	// History expiry cadence. ApplyDefaults only fills in an unset
	// (zero) frequency, so a non-positive value here was configured
	// explicitly — reject it rather than let the expiry worker start
	// on a cadence the operator did not choose.
	if c.HistoryExpiry.Frequency <= 0 {
		errs = append(errs, fmt.Errorf(
			"invalid historyExpiry.frequency: %s (must be positive)",
			c.HistoryExpiry.Frequency,
		))
	}

	// ApplyDefaults fills only an unset (zero) frequency, so a negative one
	// was configured; the promoter would otherwise substitute its own.
	if c.ImmutableDB.PromoteFrequency < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid immutableDb.promoteFrequency: %s (must be positive)",
			c.ImmutableDB.PromoteFrequency,
		))
	}
	if c.ImmutableDB.PromoteBatch < 0 ||
		c.ImmutableDB.PromoteBatch > MaxImmutableDBPromoteBatch {
		errs = append(errs, fmt.Errorf(
			"invalid immutableDb.promoteBatch %d (want 0 to %d)",
			c.ImmutableDB.PromoteBatch, MaxImmutableDBPromoteBatch,
		))
	}

	// Chainsync; accepted strategy names come from
	// AcceptedChainsyncStrategies, kept in sync with
	// chainsync.ParseHeaderSyncStrategy by a parity test in cmd/dingo.
	strategy := strings.ToLower(strings.TrimSpace(c.Chainsync.Strategy))
	if !slices.Contains(AcceptedChainsyncStrategies, strategy) {
		errs = append(errs, fmt.Errorf(
			"invalid chainsync.strategy %q (want primary, parallel, or round-robin)",
			c.Chainsync.Strategy,
		))
	}
	if c.Chainsync.MaxClients < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid chainsync.maxClients: %d (must not be negative)",
			c.Chainsync.MaxClients,
		))
	}

	for i, group := range c.GenesisBootstrap.ControlGroups {
		if err := group.Validate(); err != nil {
			errs = append(errs, fmt.Errorf(
				"invalid genesisBootstrap.controlGroups[%d]: %w", i, err,
			))
		}
	}
	// Genesis corroboration is a security gate: a negative value must fail
	// closed rather than silently disabling it (only 0 disables it).
	if c.GenesisBootstrap.CorroborationPeers < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid genesisBootstrap.corroborationPeers: %d "+
				"(must not be negative; 0 disables corroboration)",
			c.GenesisBootstrap.CorroborationPeers,
		))
	}

	// Mithril backend; accepted values come from
	// AcceptedMithrilBackends, kept in sync with cmd/dingo's
	// resolveMithrilBackend by a parity test in cmd/dingo (empty
	// selects v2).
	if c.Mithril.Backend == "v1" {
		errs = append(errs, errors.New(
			"mithril.backend \"v1\" is no longer supported; "+
				"remove the setting or use \"v2\"",
		))
	} else if !slices.Contains(AcceptedMithrilBackends, c.Mithril.Backend) {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.backend %q: must be empty or \"v2\"",
			c.Mithril.Backend,
		))
	}

	if c.Mithril.Server.KeepSnapshots < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.server.keepSnapshots %d (must not be negative; "+
				"0 keeps every snapshot)",
			c.Mithril.Server.KeepSnapshots,
		))
	}
	// The server settings are read only by `dingo mithril serve`; other
	// commands sharing the configuration file never bind its port.
	if effectiveMode == RunModeMithrilServe {
		if c.Mithril.Server.PublicBaseURL != "" {
			if err := ValidateMithrilPublicBaseURL(
				c.Mithril.Server.PublicBaseURL,
			); err != nil {
				errs = append(errs, fmt.Errorf(
					"invalid mithril.server.publicBaseUrl: %w", err,
				))
			}
		}
		if err := validatePort(
			"mithril.server.port", c.Mithril.Server.Port, false, minBindable,
		); err != nil {
			errs = append(errs, err)
		}
		if agg := c.Mithril.Server.Aggregator; agg.Enabled {
			if agg.Epoch < 1 {
				errs = append(errs, errors.New(
					"invalid mithril.server.aggregator.epoch: must be at least 1",
				))
			}
			if agg.K == 0 || agg.M == 0 || agg.K > agg.M {
				errs = append(errs, errors.New(
					"mithril.server.aggregator.k and mithril.server.aggregator.m "+
						"must be positive and k must not exceed m",
				))
			}
			if !(agg.PhiF > 0 && agg.PhiF <= 1) {
				errs = append(errs, fmt.Errorf(
					"invalid mithril.server.aggregator.phiF %v: must be in (0, 1]",
					agg.PhiF,
				))
			}
			if agg.CloseStakeFraction != 0 &&
				!(agg.CloseStakeFraction > 0 && agg.CloseStakeFraction <= 1) {
				errs = append(errs, fmt.Errorf(
					"invalid mithril.server.aggregator.closeStakeFraction %v: "+
						"must be in (0, 1], or 0 for the default 2/3",
					agg.CloseStakeFraction,
				))
			}
			if agg.GenesisSigningKeyFile == "" {
				errs = append(errs, errors.New(
					"mithril.server.aggregator.genesisSigningKeyFile is required "+
						"when the aggregator is enabled",
				))
			}
			if agg.StakeDistributionFile == "" {
				errs = append(errs, errors.New(
					"mithril.server.aggregator.stakeDistributionFile is required "+
						"when the aggregator is enabled",
				))
			}
		}
	}
	// A one-shot sync restores a snapshot regardless of mithril.enabled; a
	// serving node does so only when node-managed Mithril sync is enabled.
	if effectiveMode == RunModeSync ||
		(c.Mithril.Enabled && effectiveMode.RequiresListeners()) {
		if c.HistoryExpiry.Enabled && c.HasIndexerDB() {
			errs = append(errs, errors.New(
				"mithril.enabled with historyExpiry.enabled restores a "+
					"snapshot that keeps only recent blocks, and the "+
					"IndexerDB of storageMode api is derived by replaying "+
					"every block from genesis: disable historyExpiry, or "+
					"use storageMode core",
			))
		}
	}
	if c.Mithril.Enabled && effectiveMode.RequiresListeners() {
		errs = append(errs, c.Mithril.ValidateNodeManaged()...)
	}
	if c.Mithril.DownloadMaxBytes < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.downloadMaxBytes %d: must not be negative",
			c.Mithril.DownloadMaxBytes,
		))
	}
	// Only a serving node runs the signer; one-shot commands sharing the
	// configuration never load its settings.
	if c.Mithril.Signer.Enabled && effectiveMode.RequiresListeners() {
		errs = append(errs, c.validateMithrilSigner()...)
	}

	if c.DelegatorInactivityEnabled &&
		(c.DelegatorInactivity < 1 || c.DelegatorInactivity > 10000) {
		errs = append(errs, fmt.Errorf(
			"delegatorInactivity (%d) must be in [1, 10000] when delegatorInactivityEnabled",
			c.DelegatorInactivity,
		))
	}

	if (c.Midnight.AuthTokenPolicyID == "") !=
		(c.Midnight.AuthTokenAssetName == "") {
		errs = append(errs, errors.New(
			"midnight.authTokenPolicyId and midnight.authTokenAssetName "+
				"must be set together: an asset name alone matches that "+
				"name under any minting policy",
		))
	}
	if c.Midnight.ReflectionEnabled && !c.Midnight.ServerEnabled {
		errs = append(errs, errors.New(
			"midnight.reflectionEnabled requires midnight.serverEnabled",
		))
	}
	if c.DMQ.Enabled {
		if c.DMQ.Topic == "" {
			errs = append(errs, errors.New("dmq.topic must be set"))
		} else if c.DMQ.Topic != "mithril" {
			errs = append(errs, errors.New("dmq.topic must be mithril"))
		}
		switch {
		case c.DMQ.SocketPath == "":
			errs = append(errs, errors.New("dmq.socketPath must be set"))
		case sameFilePath(c.DMQ.SocketPath, c.SocketPath):
			errs = append(errs, errors.New(
				"dmq.socketPath must differ from socketPath",
			))
		}
		errs = append(errs, validateDMQPeers(c.DMQ)...)
		// Both are scaled into int64 quantities: seconds to a Duration and
		// megabytes to bytes.
		const maxMessageTTL = uint64(math.MaxInt64) / uint64(time.Second)
		const maxMempoolSize = uint64(math.MaxInt64 >> 20)
		switch {
		case c.DMQ.MessageTTL == 0:
			errs = append(errs, errors.New(
				"dmq.messageTtl must be positive",
			))
		case uint64(c.DMQ.MessageTTL) > maxMessageTTL:
			errs = append(errs, fmt.Errorf(
				"dmq.messageTtl must be at most %d seconds",
				maxMessageTTL,
			))
		}
		if uint64(c.DMQ.MinPoolMessageInterval) > maxMessageTTL {
			errs = append(errs, fmt.Errorf(
				"dmq.minPoolMessageInterval must be at most %d seconds",
				maxMessageTTL,
			))
		}
		// The pool reads a zero capacity as unbounded.
		switch {
		case c.DMQ.MaxMempoolSize == 0:
			errs = append(errs, errors.New(
				"dmq.maxMempoolSize must be positive",
			))
		case uint64(c.DMQ.MaxMempoolSize) > maxMempoolSize:
			errs = append(errs, fmt.Errorf(
				"dmq.maxMempoolSize must be at most %d megabytes",
				maxMempoolSize,
			))
		}
	}
	if c.DatabaseLifecycle.SnapshotEnabled &&
		c.DatabaseLifecycle.SnapshotDir == "" {
		errs = append(errs, errors.New(
			"databaseLifecycle.snapshotDir is required when databaseLifecycle.snapshotEnabled is true",
		))
	}
	// snapshotDir is only actually live for a run mode that starts the
	// full node (serving): that's the only path wiring up dblifecycle.
	// Manager, whose Start reads SnapshotEnabled and whose Bark-triggered
	// CreateSnapshot/Restore needs barkPort > 0 (matching the
	// barkClientCaFilePath gate above) -- neither ever runs under a
	// one-shot load/sync/mithril/database invocation, even if the same
	// shared config file has snapshotEnabled or Bark turned on for its
	// normal serve deployment. Gating on serving avoids those one-shot
	// commands eagerly creating the directory and probe-writing into it
	// (see checkDirWritable) for a subsystem they never start.
	if serving &&
		(c.DatabaseLifecycle.SnapshotEnabled || c.BarkPort > 0) &&
		c.DatabaseLifecycle.SnapshotDir != "" &&
		!c.snapshotDirWaitsForSwapRecovery() {
		if err := checkDirWritable(c.DatabaseLifecycle.SnapshotDir); err != nil {
			errs = append(errs, fmt.Errorf(
				"databaseLifecycle.snapshotDir %q is not usable: %w (if "+
					"running the official Docker image, a directory outside "+
					"/data/db must be pre-chowned on the host to the "+
					"container's UID:GID, 1000:1000)",
				c.DatabaseLifecycle.SnapshotDir, err,
			))
		}
	}
	if c.DatabaseLifecycle.SnapshotRetention < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid databaseLifecycle.snapshotRetention: %d (must not be negative)",
			c.DatabaseLifecycle.SnapshotRetention,
		))
	}
	if c.DatabaseLifecycle.SnapshotEveryNEpochs < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid databaseLifecycle.snapshotEveryNEpochs: %d (must not be negative)",
			c.DatabaseLifecycle.SnapshotEveryNEpochs,
		))
	}
	if c.DatabaseLifecycle.SnapshotMaxCommitPause < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid databaseLifecycle.snapshotMaxCommitPause: %s (must not be negative)",
			c.DatabaseLifecycle.SnapshotMaxCommitPause,
		))
	}
	if dest := c.DatabaseLifecycle.SnapshotCloudDestination; dest != "" {
		if c.DatabaseLifecycle.SnapshotTrustKeyFile == "" {
			errs = append(errs, errors.New(
				"databaseLifecycle.snapshotTrustKeyFile is required when databaseLifecycle.snapshotCloudDestination is configured",
			))
		}
		u, err := url.Parse(dest)
		if err != nil || u.Scheme == "" || u.Host == "" {
			errs = append(errs, errors.New(
				"invalid databaseLifecycle.snapshotCloudDestination: must be a URI like s3://bucket/prefix or gcs://bucket/prefix",
			))
		} else if !snapshotCloudSchemeSupported(u.Scheme) &&
			u.Scheme != backupProviderName(c.Plugins.Storage.Backup.Provider) {
			errs = append(errs, fmt.Errorf(
				"invalid databaseLifecycle.snapshotCloudDestination: cloud scheme %q is unavailable in this build (configure plugins.storage.backup or build with -tags dingo_extra_plugins for s3/gcs)",
				u.Scheme,
			))
		}
	}
	if prefix := c.DatabaseLifecycle.SnapshotCloudDestinationPrefix; prefix != "" {
		if prefix == "." || prefix == ".." ||
			strings.ContainsAny(prefix, `/\`) {
			errs = append(errs, fmt.Errorf(
				"invalid databaseLifecycle.snapshotCloudDestinationPrefix %q: "+
					"must be one path segment, not '.' or '..', and contain no '/' or '\\'",
				prefix,
			))
		}
	}

	// Koios parity observer: network mirrors the set
	// internal/koiosparity.ValidateNetwork accepts, checked here too so a bad
	// value fails fast at config-validation time instead of only once the
	// node reaches startKoiosParityObserver. The set is duplicated rather
	// than imported to keep internal/config free of the koiosparity
	// dependency graph; a test pins the two together. Empty is valid -- it
	// defers to the node's own configured Network.
	if net := c.KoiosParity.Network; net != "" && net != "preview" &&
		net != "preprod" && net != "mainnet" {
		errs = append(errs, fmt.Errorf(
			"invalid koiosParity.network %q: must be empty, "+
				"\"preview\", \"preprod\", or \"mainnet\"",
			net,
		))
	}
	// ApplyDefaults only fills in an unset (zero) GraceHours, so a negative
	// value here was configured explicitly -- reject it the same way
	// historyExpiry.frequency's equivalent check does, rather than let it
	// silently change the grace-window semantics CompareEpochAggregates/
	// CompareEpochTotals apply.
	if c.KoiosParity.GraceHours < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid koiosParity.graceHours: %d (must not be negative; 0 selects the default of 24)",
			c.KoiosParity.GraceHours,
		))
	}
	if c.KoiosParity.UnavailableRetryLimit < 0 {
		errs = append(errs, fmt.Errorf(
			"invalid koiosParity.unavailableRetryLimit: %d (must not be negative; 0 selects the default of 144)",
			c.KoiosParity.UnavailableRetryLimit,
		))
	}

	return errors.Join(errs...)
}

// validateAPIMode rejects a mode value that is neither unset (inherit/
// default) nor one of the two accepted enum values.
func validateAPIMode(
	setting string,
	mode *string,
	disabled, enabled string,
) error {
	if mode == nil || *mode == "" {
		return nil
	}
	if *mode == disabled || *mode == enabled {
		return nil
	}
	return fmt.Errorf(
		"%s: invalid mode %q (must be %q or %q)",
		setting, *mode, disabled, enabled,
	)
}

// validatePort checks a configured TCP port. Ports are uints, so
// values above 65535 are representable but unbindable; ports below
// minBindable are privileged ports the process may not bind; and 0
// either disables the component (required=false) or is nonsense for a
// mandatory listener (required=true, binding port 0 picks a random
// port).
func validatePort(
	setting string,
	port uint,
	required bool,
	minBindable uint,
) error {
	if port == 0 {
		if required {
			return fmt.Errorf("%s must be set (port 0 is not valid)", setting)
		}
		return nil
	}
	if port > maxPort {
		return fmt.Errorf(
			"invalid %s: %d (must be at most %d)",
			setting, port, maxPort,
		)
	}
	if port < minBindable {
		return fmt.Errorf(
			"invalid %s: %d is a privileged port this process may not "+
				"bind (use %d-%d, or grant the privilege, e.g. root or "+
				"CAP_NET_BIND_SERVICE)",
			setting, port, minBindable, maxPort,
		)
	}
	return nil
}

// bindAddrsOverlap reports whether two listener bind addresses can
// contend for the same port: equivalent addresses always do, and a wildcard
// address overlaps every other address. Addresses are compared in canonical
// form, so two spellings of one IP literal ("::1" and "0:0:0:0:0:0:0:1")
// are recognized as the same listener rather than passing validation and
// failing at bind time. Hostname aliases for the same interface (e.g.
// "localhost" vs "127.0.0.1") are not resolved; those conflicts still
// surface at bind time.
func bindAddrsOverlap(a, b string) bool {
	normA, normB := normalizeBindAddr(a), normalizeBindAddr(b)
	if normA == normB {
		return true
	}
	return isWildcardAddr(normA) || isWildcardAddr(normB)
}

// normalizeBindAddr canonicalizes an IP literal so that equivalent
// spellings compare equal. Brackets are stripped because a bind address may
// be written the way it appears inside a host:port string, and an
// IPv4-mapped IPv6 literal is unmapped because it binds the IPv4 address it
// names. Anything that is not an IP literal -- a hostname, or the empty
// string that means "all interfaces" -- is returned unchanged.
func normalizeBindAddr(addr string) string {
	literal := strings.TrimSuffix(strings.TrimPrefix(addr, "["), "]")
	parsed, err := netip.ParseAddr(literal)
	if err != nil {
		return addr
	}
	return parsed.Unmap().String()
}

// isWildcardAddr reports whether a bind address selects all interfaces. The
// argument is expected in the canonical form normalizeBindAddr produces.
func isWildcardAddr(addr string) bool {
	switch addr {
	case "", "0.0.0.0", "::":
		return true
	default:
		return false
	}
}

// checkDirWritable ensures dir exists (creating it if needed) and that this
// process can actually create files in it, surfacing a clear, actionable
// error at startup instead of a raw filesystem permission error surfacing
// later, deep inside a snapshot attempt. This is the common failure mode
// for a --db-snapshot-dir bind-mounted from a host directory the
// container's non-root user doesn't own (see the Docker image's pinned
// UID:GID note in dingo.yaml.example).
func checkDirWritable(dir string) (err error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory: %w", err)
	}
	dirFile, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open directory for permission check: %w", err)
	}
	if err := restrictSnapshotDirectory(dirFile); err != nil {
		_ = dirFile.Close()
		return fmt.Errorf("restrict directory permissions: %w", err)
	}
	if err := dirFile.Close(); err != nil {
		return fmt.Errorf("close directory after permission check: %w", err)
	}
	probe, err := os.CreateTemp(dir, ".dingo-writable-check-*")
	if err != nil {
		return fmt.Errorf("directory is not writable: %w", err)
	}
	name := probe.Name()
	// Deferred (rather than a plain call after Close) so the probe file is
	// still cleaned up on every path, including one a later change might
	// add between Close and here that returns early.
	defer func() {
		if removeErr := os.Remove(name); removeErr != nil && err == nil {
			err = fmt.Errorf("remove writability probe file: %w", removeErr)
		}
	}()
	return probe.Close()
}

// validatePathNoTraversal rejects paths containing a ".." component.
// Values can arrive via YAML or environment, where a traversal-shaped
// path is more likely an injection than an intent; absolute paths
// express any legitimate target without "..". The original path is
// inspected component-by-component, deliberately without cleaning it
// first: cleaning would erase an inner ".." (e.g.
// "configs/../secret.json"), and the contract is that no ".."
// component appears at all.
func validatePathNoTraversal(setting, path string) error {
	if path == "" {
		return nil
	}
	for part := range strings.SplitSeq(filepath.ToSlash(path), "/") {
		if part == ".." {
			return fmt.Errorf(
				"invalid %s %q: path must not contain \"..\" "+
					"(use an absolute path instead)",
				setting, path,
			)
		}
	}
	return nil
}

// sameFilePath reports whether two paths name the same file, comparing them
// resolved against the working directory and through symbolic links.
func sameFilePath(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	return resolveFilePath(a) == resolveFilePath(b)
}

// resolveFilePath returns path made absolute with symbolic links resolved as
// far as the path exists.
func resolveFilePath(path string) string {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return filepath.Clean(path)
	}
	// A path that does not exist yet still lies below directories that do, so
	// resolve the deepest existing ancestor and re-attach the missing tail.
	// Otherwise a file reached through a symlinked directory compares unequal
	// to the same file named by the directory's real path.
	missing := ""
	current := absolute
	for {
		if resolved, err := filepath.EvalSymlinks(current); err == nil {
			return filepath.Join(resolved, missing)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return filepath.Clean(absolute)
		}
		missing = filepath.Join(filepath.Base(current), missing)
		current = parent
	}
}

// snapshotDirWaitsForSwapRecovery reports whether creating snapshotDir now
// could recreate a database directory that an interrupted live restore swap
// removed. The swap leaves the old database at <databasePath>.pre-restore and
// no databasePath, and recovery rolls back only while databasePath is absent,
// so a snapshotDir inside it must not be created before recovery runs. The
// snapshot code creates the directory itself when it takes a snapshot. The
// suffix is the node package's preRestoreBackupSuffix.
func (c *Config) snapshotDirWaitsForSwapRecovery() bool {
	if !pathInside(c.DatabaseLifecycle.SnapshotDir, c.DatabasePath) {
		return false
	}
	backup := resolveFilePath(c.DatabasePath) + ".pre-restore"
	_, err := os.Lstat(backup)
	return err == nil
}

// pathInside reports whether path is dir or lies under it.
func pathInside(path, dir string) bool {
	if path == "" || dir == "" {
		return false
	}
	rel, err := filepath.Rel(resolveFilePath(dir), resolveFilePath(path))
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// validateDMQTopologyFile checks that a configured DMQ topology file is a
// regular file, so a typo fails at startup instead of when the peer dialer
// first reads it.
func validateDMQTopologyFile(path string) error {
	if path == "" {
		return nil
	}
	if err := validatePathNoTraversal("dmq.topologyFile", path); err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("invalid dmq.topologyFile %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf(
			"invalid dmq.topologyFile %q: not a regular file", path,
		)
	}
	return nil
}

// validateDMQPeers checks the DMQ peer listener and peer-count settings. The
// listener fields are only meaningful when N2NPort is set, so they are left
// unchecked for a local-only stack; the peer counts and topology file bound
// outbound peers too, so they are always checked.
func validateDMQPeers(c DMQConfig) []error {
	var errs []error
	if c.MinPeers > c.MaxPeers {
		errs = append(errs, errors.New(
			"dmq.minPeers must not exceed dmq.maxPeers",
		))
	}
	if err := validateDMQTopologyFile(c.TopologyFile); err != nil {
		errs = append(errs, err)
	}
	if c.N2NPort == 0 {
		return errs
	}
	if c.ListenAddress == "" && c.ListenIPv6Address == "" {
		errs = append(errs, errors.New(
			"dmq.listenAddress or dmq.listenIpv6Address must be set "+
				"when dmq.n2nPort is set",
		))
	}
	if c.ListenAddress != "" {
		if addr, err := netip.ParseAddr(c.ListenAddress); err != nil ||
			!addr.Is4() {
			errs = append(errs, fmt.Errorf(
				"dmq.listenAddress %q must be an IPv4 address",
				c.ListenAddress,
			))
		}
	}
	if c.ListenIPv6Address != "" {
		if addr, err := netip.ParseAddr(c.ListenIPv6Address); err != nil ||
			!addr.Is6() || addr.Is4In6() {
			errs = append(errs, fmt.Errorf(
				"dmq.listenIpv6Address %q must be an IPv6 address",
				c.ListenIPv6Address,
			))
		}
	}
	return errs
}

// validateMithrilSigner checks an enabled Mithril signer: every setting is
// present, the key files exist, the endpoint is well-formed and, when block
// production is also enabled, the signer shares its KES key and operational
// certificate.
func (c *Config) validateMithrilSigner() []error {
	signer := c.Mithril.Signer
	var errs []error
	var missing []string
	for _, setting := range []struct{ name, value string }{
		{"kesKey", signer.KESKey},
		{"operationalCert", signer.OperationalCert},
		{"coldVkey", signer.ColdVKey},
		{"stmKey", signer.STMKey},
	} {
		if setting.value == "" {
			missing = append(missing, setting.name)
		}
	}
	if len(missing) > 0 {
		errs = append(errs, fmt.Errorf(
			"mithril.signer enabled but missing required settings: %v",
			missing,
		))
	}
	for _, setting := range []struct{ name, value string }{
		{"kesKey", signer.KESKey},
		{"operationalCert", signer.OperationalCert},
		{"coldVkey", signer.ColdVKey},
	} {
		if setting.value == "" {
			continue
		}
		info, err := os.Stat(setting.value)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf(
				"invalid mithril.signer.%s: %w", setting.name, err,
			))
		case !info.Mode().IsRegular():
			errs = append(errs, fmt.Errorf(
				"invalid mithril.signer.%s: %q is not a regular file",
				setting.name, setting.value,
			))
		}
	}
	// The signer falls back to the bootstrap aggregator, so that URL meets
	// the signer's rules too when it is the one used.
	setting := "mithril.signer.aggregatorEndpoint"
	endpoint := signer.AggregatorEndpoint
	if endpoint == "" {
		setting = "mithril.aggregatorUrl"
		endpoint = c.Mithril.AggregatorURL
	}
	if endpoint != "" {
		parsed, err := url.Parse(endpoint)
		switch {
		case err != nil || parsed.Hostname() == "":
			errs = append(errs, fmt.Errorf(
				"invalid %s: must be a URL with a host", setting,
			))
		case parsed.User != nil || parsed.ForceQuery || parsed.RawQuery != "" ||
			parsed.Fragment != "" || strings.Contains(endpoint, "#"):
			errs = append(errs, fmt.Errorf(
				"invalid %s: must not include userinfo, query, or fragment",
				setting,
			))
		case parsed.Scheme != "https" &&
			(parsed.Scheme != "http" || !c.Mithril.AllowInsecureHTTP):
			errs = append(errs, fmt.Errorf(
				"invalid %s: must use https unless "+
					"mithril.allowInsecureHttp is set",
				setting,
			))
		}
	}
	// A live restore empties the database directory, so a key kept there is
	// lost, and the STM key cannot be recreated under the same registration.
	for _, setting := range []struct{ name, value string }{
		{"kesKey", signer.KESKey},
		{"operationalCert", signer.OperationalCert},
		{"coldVkey", signer.ColdVKey},
		{"stmKey", signer.STMKey},
	} {
		if pathInside(setting.value, c.DatabasePath) {
			errs = append(errs, fmt.Errorf(
				"mithril.signer.%s must not be inside databasePath: "+
					"a database restore deletes it",
				setting.name,
			))
		}
	}
	// The signer evolves the KES key it shares with the block producer, so it
	// must use the key and certificate of one pool the node forges for. An
	// agent-backed pool keeps its key off disk, so it can never match; a pool
	// missing its paths is reported by the block producer's own validation.
	var producing, matched bool
	for _, pool := range chainProducerPools(c) {
		agent := pool.ShelleyKESAgentSocket != "" ||
			len(pool.RemoteAgentAddresses()) > 0
		if pool.ShelleyOperationalCertificate == "" ||
			(pool.ShelleyKESKey == "" && !agent) {
			continue
		}
		producing = true
		if pool.ShelleyKESKey != "" &&
			sameFilePath(signer.KESKey, pool.ShelleyKESKey) &&
			sameFilePath(
				signer.OperationalCert,
				pool.ShelleyOperationalCertificate,
			) {
			matched = true
		}
	}
	if producing && !matched && signer.KESKey != "" &&
		signer.OperationalCert != "" {
		errs = append(errs, errors.New(
			"mithril.signer.kesKey and mithril.signer.operationalCert must "+
				"be the shelleyKesKey and shelleyOperationalCertificate of "+
				"one block producer pool",
		))
	}
	return errs
}

// Validate reports every problem with the plugin store settings.
func (p PluginStoreConfig) Validate() error {
	return errors.Join(p.validate()...)
}

func (p PluginStoreConfig) validate() []error {
	var errs []error
	for i, id := range p.Trust.Identities {
		if id.Issuer == "" || id.Subject == "" {
			errs = append(errs, fmt.Errorf(
				"pluginStore.trust.identities[%d] needs both issuer and subject", i,
			))
			continue
		}
		if _, err := regexp.Compile(id.Subject); err != nil {
			errs = append(errs, fmt.Errorf(
				"pluginStore.trust.identities[%d].subject is not a valid pattern: %w",
				i, err,
			))
		}
	}
	return errs
}

// backupProviderName is the name a backup provider registers its URI scheme
// under: a file:// development provider takes it from the executable's name.
func backupProviderName(provider string) string {
	if name, ok := hostplugin.DevProviderName(provider); ok {
		return name
	}
	return provider
}

// ValidateNodeManaged checks the settings node-managed Mithril sync reads
// while the node runs.
func (m MithrilConfig) ValidateNodeManaged() []error {
	var errs []error
	if m.BatchChunks < 1 {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.batchChunks %d: must be at least 1",
			m.BatchChunks,
		))
	}
	if m.WindowChunks < m.BatchChunks {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.windowChunks %d: must be at least "+
				"mithril.batchChunks (%d)",
			m.WindowChunks, m.BatchChunks,
		))
	}
	if m.DownloadWorkers < 1 {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.downloadWorkers %d: must be at least 1",
			m.DownloadWorkers,
		))
	}
	if m.CheckInterval <= 0 {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.checkInterval %s: must be positive",
			m.CheckInterval,
		))
	}
	if m.RetryBackoff <= 0 {
		errs = append(errs, fmt.Errorf(
			"invalid mithril.retryBackoff %s: must be positive",
			m.RetryBackoff,
		))
	}
	return errs
}
