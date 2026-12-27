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

package cardano

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAlonzoLovelacePerUtxoWord pins both halves of the contract the
// database.Config construction sites rely on: a site holding only a network
// resolves the real genesis word, and every unavailable shape resolves zero
// rather than a plausible-looking wrong number, since zero is what
// database.Config reads as "not supplied" and answers with a resync instead
// of an in-place repair.
func TestAlonzoLovelacePerUtxoWord(t *testing.T) {
	t.Parallel()

	for _, network := range []string{"preview", "preprod", "mainnet"} {
		if got := AlonzoLovelacePerUtxoWord(nil, "", network); got == 0 {
			t.Errorf("network %q resolved no Alonzo genesis word", network)
		}
	}

	loaded, err := LoadCardanoNodeConfigWithFallback(
		EmbeddedConfigPath("preview"),
		"preview",
		EmbeddedConfigFS,
	)
	if err != nil {
		t.Fatalf("load preview config: %v", err)
	}
	fromConfig := AlonzoLovelacePerUtxoWord(loaded, "", "")
	fromNetwork := AlonzoLovelacePerUtxoWord(nil, "", "preview")
	if fromConfig != fromNetwork {
		t.Errorf(
			"already-loaded config gave %d, loading by network gave %d",
			fromConfig,
			fromNetwork,
		)
	}

	unavailable := []struct {
		name    string
		cfgPath string
		network string
	}{
		{"nothing to load from", "", ""},
		{"unknown network", "", "nosuchnetwork"},
		{
			"path that is neither on disk nor embedded",
			filepath.Join(t.TempDir(), "absent.json"),
			"preview",
		},
	}
	for _, tt := range unavailable {
		if got := AlonzoLovelacePerUtxoWord(nil, tt.cfgPath, tt.network); got != 0 {
			t.Errorf("%s: got %d, want 0", tt.name, got)
		}
	}
}

// conwayGenesisWithGenDelegs returns the Conway test genesis with a top-level
// genDelegs member added, as the cardano-ledger Conway genesis schema permits.
func conwayGenesisWithGenDelegs(t *testing.T, genDelegs string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(testDataDir, "conway-genesis.json"))
	require.NoError(t, err)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &doc))
	doc["genDelegs"] = json.RawMessage(genDelegs)
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	return out
}

func TestConwayGenesisAcceptsGenDelegs(t *testing.T) {
	t.Parallel()
	const populated = `{"3bb57c00a978cd85bb1b3e35135900852e1df4424316cf96569d2892":` +
		`{"delegate":"e70c3720e3356b01c81c74b64f471c24fc0e3fc353ebbaff07026832",` +
		`"vrf":"6bd4866213697d3cb456a9cd8fd84bff98b1449dd7fcb091ad48f77da5a86968"}}`
	for name, genDelegs := range map[string]string{
		"empty":     `{}`,
		"populated": populated,
	} {
		t.Run(name+"/reader", func(t *testing.T) {
			t.Parallel()
			var c CardanoNodeConfig
			err := c.LoadConwayGenesisFromReader(
				bytes.NewReader(conwayGenesisWithGenDelegs(t, genDelegs)),
			)
			require.NoError(t, err)
			require.NotNil(t, c.ConwayGenesis())
		})
		t.Run(name+"/file", func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path := filepath.Join(dir, "conway.json")
			genesis := conwayGenesisWithGenDelegs(t, genDelegs)
			require.NoError(t, os.WriteFile(path, genesis, 0o600))
			c := CardanoNodeConfig{ConwayGenesisFile: path}
			require.NoError(t, c.loadGenesisConfigs())
			require.NotNil(t, c.ConwayGenesis())
		})
	}
}

// TestConwayGenesisAcceptsLegacyCommitteeQuorum covers the Vector Testnet
// committee shape, which carries a legacy "quorum" member beside "threshold".
func TestConwayGenesisAcceptsLegacyCommitteeQuorum(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(testDataDir, "conway-genesis.json"))
	require.NoError(t, err)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &doc))
	doc["committee"] = json.RawMessage(
		`{"members":{},"quorum":0,"threshold":0}`,
	)
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	var c CardanoNodeConfig
	require.NoError(t, c.LoadConwayGenesisFromReader(bytes.NewReader(out)))
	require.NotNil(t, c.ConwayGenesis())
}

func TestConwayGenesisAcceptsUnknownFields(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(testDataDir, "conway-genesis.json"))
	require.NoError(t, err)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &doc))
	doc["notAConwayField"] = json.RawMessage(`1`)
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	var c CardanoNodeConfig
	require.NoError(t, c.LoadConwayGenesisFromReader(bytes.NewReader(out)))

	doc["committee"] = json.RawMessage(
		`{"members":{},"threshold":0,"notACommitteeField":1}`,
	)
	delete(doc, "notAConwayField")
	out, err = json.Marshal(doc)
	require.NoError(t, err)
	require.NoError(t, c.LoadConwayGenesisFromReader(bytes.NewReader(out)))
}

// TestConwayGenesisRejectsQuorumWithoutThreshold pins that the legacy quorum
// member is tolerated only beside threshold. cardano-ledger requires threshold,
// so a committee carrying quorum alone must not decode to a nil threshold.
func TestConwayGenesisRejectsQuorumWithoutThreshold(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(testDataDir, "conway-genesis.json"))
	require.NoError(t, err)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &doc))
	doc["committee"] = json.RawMessage(`{"members":{},"quorum":0.5}`)
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	var c CardanoNodeConfig
	require.Error(t, c.LoadConwayGenesisFromReader(bytes.NewReader(out)))
}

// TestConwayGenesisRejectsQuorumWithNullThreshold pins that a null threshold
// does not count as present: stripping quorum beside it would decode to a nil
// threshold, which cardano-ledger rejects.
func TestConwayGenesisRejectsQuorumWithNullThreshold(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(testDataDir, "conway-genesis.json"))
	require.NoError(t, err)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &doc))
	doc["committee"] = json.RawMessage(
		`{"members":{},"quorum":0.5,"threshold":null}`,
	)
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	var c CardanoNodeConfig
	require.Error(t, c.LoadConwayGenesisFromReader(bytes.NewReader(out)))
}

// TestConwayGenesisRejectsDuplicateMembersWhenNormalizing pins that removing
// genDelegs or quorum does not collapse duplicate members, which would discard
// an earlier occurrence before the strict decoder could reject it.
func TestConwayGenesisRejectsDuplicateMembersWhenNormalizing(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(testDataDir, "conway-genesis.json"))
	require.NoError(t, err)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &doc))
	for name, tc := range map[string]struct {
		committee string
		extra     string
	}{
		// The earlier committee carries an unknown member; collapsing to the
		// later occurrence would hide it from the strict decoder.
		"top-level": {
			committee: `{"members":{},"threshold":0,"notACommitteeField":1}`,
			extra: `,"genDelegs":{}` +
				`,"committee":{"members":{},"threshold":0}`,
		},
		"committee": {
			committee: `{"members":{},"quorum":0,` +
				`"threshold":{"notARational":1},"threshold":0}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := maps.Clone(doc)
			d["committee"] = json.RawMessage(tc.committee)
			out, err := json.Marshal(d)
			require.NoError(t, err)
			out = append(out[:len(out)-1], tc.extra+"}"...)
			var c CardanoNodeConfig
			require.Error(t, c.LoadConwayGenesisFromReader(bytes.NewReader(out)))
		})
	}
}

// TestLoadConwayGenesisFromReaderStopsAfterValue pins that the reader loader
// returns once it has read one complete JSON value, without waiting for EOF.
func TestLoadConwayGenesisFromReaderStopsAfterValue(t *testing.T) {
	t.Parallel()
	genesis := conwayGenesisWithGenDelegs(t, `{}`)
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	go func() { _, _ = pw.Write(genesis) }()
	done := make(chan error, 1)
	go func() {
		var c CardanoNodeConfig
		done <- c.LoadConwayGenesisFromReader(pr)
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("LoadConwayGenesisFromReader blocked waiting for EOF")
	}
}

// The genesis hashes below are chain constants: a node that computes a
// different one for a network joins a different chain. They are pinned here,
// in test source, rather than being read from the network's own config.json,
// because config.json ships in the same commit as the genesis file it
// describes. Editing both together keeps every runtime check green and every
// existing test green while changing the constant, and an anchor that lives
// beside the thing it anchors cannot catch that.
//
// Provenance. The preview, preprod, and mainnet values are the ones published
// upstream at book.play.dev.cardano.org/environments/<network>/config.json,
// checked field by field against the values below. Musashi is published at
// book.play.dev.cardano.org/environments-pre/leios/config.json. Its genesis
// hashes are anchored here independently of the embedded configuration too.
//
// The checkpoints files are Blink Labs artifacts and have no upstream
// equivalent either. Their hashes guard the same property: the checkpoint set
// a node validates against is fixed by these bytes.
//
// Byron is hashed over a canonical re-serialization
// (canonicalizeByronGenesisJSON); every other era is hashed over the file
// bytes with line endings normalized (replaceGenesisLineEndings). Both are
// part of the constant, so both are covered by these values.
type embeddedGenesisHashes struct {
	byron       string
	shelley     string
	alonzo      string
	conway      string
	dijkstra    string
	checkpoints string
}

var pinnedEmbeddedGenesisHashes = map[string]embeddedGenesisHashes{
	"mainnet": {
		byron:       "5f20df933584822601f9e3f8c024eb5eb252fe8cefb24d1317dc3d432e940ebb",
		shelley:     "1a3be38bcbb7911969283716ad7aa550250226b76a61fc51cc9a9a35d9276d81",
		alonzo:      "7e94a15f55d1e82d10f09203fa1d40f8eede58fd8066542cf6566008068ed874",
		conway:      "15a199f895e461ec0ffc6dd4e4028af28a492ab4e806d39cb674c88f7643ef62",
		dijkstra:    "f1d98b8cc0e1f7bbd628c5cb5f7accf8f3c6496027d4d71e5d85374cbdd15ee3",
		checkpoints: "3e6dee5bae7acc6d870187e72674b37c929be8c66e62a552cf6a876b1af31ade",
	},
	"preprod": {
		byron:    "d4b8de7a11d929a323373cbab6c1a9bdc931beffff11db111cf9d57356ee1937",
		shelley:  "162d29c4e1cf6b8a84f2d692e67a3ac6bc7851bc3e6e4afe64d15778bed8bd86",
		alonzo:   "7e94a15f55d1e82d10f09203fa1d40f8eede58fd8066542cf6566008068ed874",
		conway:   "0eb6adaec3fcb1fe286c1b4ae0da2a117eafc3add51e17577d36dd39eddfc3db",
		dijkstra: "f1d98b8cc0e1f7bbd628c5cb5f7accf8f3c6496027d4d71e5d85374cbdd15ee3",
	},
	"preview": {
		byron:       "83de1d7302569ad56cf9139a41e2e11346d4cb4a31c00142557b6ab3fa550761",
		shelley:     "363498d1024f84bb39d3fa9593ce391483cb40d479b87233f868d6e57c3a400d",
		alonzo:      "7e94a15f55d1e82d10f09203fa1d40f8eede58fd8066542cf6566008068ed874",
		conway:      "9cc5084f02e27210eacba47af0872e3dba8946ad9460b6072d793e1d2f3987ef",
		dijkstra:    "f1d98b8cc0e1f7bbd628c5cb5f7accf8f3c6496027d4d71e5d85374cbdd15ee3",
		checkpoints: "bb5056ff1ced9d68dd99720695789664f6bf6f0cb02a4010df09b813e225ac51",
	},
	"dijkstra": {
		byron:    "245e5b28a31c6bc3e8b78f1223294ae09e57b6d2543b51aba7cf9dadff161238",
		shelley:  "b47eb627b52bf9cfe5ffd865658b47b5747a088d150a9c27216de374e836c385",
		alonzo:   "387a7c4880477ce7b128566fa7f9f9ed99ee04476084e9f6332b6d42d907faab",
		conway:   "e18ab8efc363ad170142706723568f1520a57f0dc05354e1d458041da18a3704",
		dijkstra: "ad58e282eff1f48c241faf6319f88ed54843821627a6be69470f05d7904e4601",
	},
	"musashi": {
		byron:    "b94bef7ee06d12bc00d7cd0de3f456dc112d93d3a5446fbe656feef3d320f011",
		shelley:  "58871f6880daafd25c786bb39cf837d44ea7f51947684e8740dc1b6cd94a8fec",
		alonzo:   "a0f11e3609a551b5f6cb8feeeea30cb5b70839ec9dffcd726a5323a1e3f3b12a",
		conway:   "78b7bfd675ae7c9839bc7bd21abd904c4fbbac0dede2cb53eefcdcf280961e6e",
		dijkstra: "9b64ab35e5d86db3b367cb30e95fa8833f9392dd3eecd3039da07d8d3e247b7e",
	},
	"prime-mainnet": {
		byron:   "6b91f3c3d68ebeaa8dede86ba371a56ae60547dec6a8713d1fca6e403caa4605",
		shelley: "4fad52e08057e9cbfe71411719205c14c2e61e4dd4123541d0b6fa92971c89b0",
		alonzo:  "1cd94b66eade0670885744a858accdb2c3249e43e247db2c66b158050ec6a3e4",
		conway:  "01649daebfc1ae5646c6aab2bf07533cdf626fd49e270ac4258be7fe253c3cc1",
	},
	"prime-testnet": {
		byron:   "acd3e7c4cc071ae176fa253e654f0dd4e759892b16e958d8bd3c393f5c6c66d2",
		shelley: "0b67b0cb16e973478888efb1c7f69fca8e80489369afed94624a588e94a94f2b",
		alonzo:  "0f715ff78fcab739c6cb2cc1073eb87d0ffe3514218bfa0337d416f6fbaf7886",
		conway:  "01649daebfc1ae5646c6aab2bf07533cdf626fd49e270ac4258be7fe253c3cc1",
	},
	"vector-mainnet": {
		byron:   "4f0f35eb49562354c5b686e381ff6159d651616e6b83efee2f6d8bcc60d0cded",
		shelley: "2dc036ec7f13994762414806fd83efe6e04086b8b978d0f8093cfa33e5668eea",
		alonzo:  "501e2702bddac606c398acf9733af26857de5c0424f6e421ea524cf7a0c30f99",
		conway:  "94f5a0eaa77b789bdae334137413b4729fa04926410d4394c2c41fd3754cfb73",
	},
	"vector-testnet": {
		byron:   "c0629408cdd5e92063e217cb0ec9c3d663203fd4a62fa4569b8d9adb80d82d9b",
		shelley: "e0cee684c016ea3bb360b48878f48c2cc5961939bca0943be9e5162b186c039c",
		alonzo:  "501e2702bddac606c398acf9733af26857de5c0424f6e421ea524cf7a0c30f99",
		conway:  "08eba59c8a725375761de7d8a690a6a6d3e14c82020b18f6014dacaca7b4445e",
	},
}

// unpinnableEmbeddedNetworks lists embedded networks that deliberately ship no
// genesis hash and cannot be pinned here.
//
// devnet is the only one. `dingo devnet` changes Byron startTime and Shelley
// systemStart in its private runtime copy, so the generated genesis bytes vary
// on a fresh initialization or reset. Its embedded config intentionally omits
// genesis hashes; the static parameter values are guarded by
// TestDevnetGenesisIsUsable and
// TestDevnetCostModelsCoverEveryPricedParameter.
var unpinnableEmbeddedNetworks = map[string]string{
	"devnet": "dingo devnet updates start times in its runtime copy",
}

func (h embeddedGenesisHashes) byEra() map[string]string {
	return map[string]string{
		"byron":       h.byron,
		"shelley":     h.shelley,
		"alonzo":      h.alonzo,
		"conway":      h.conway,
		"dijkstra":    h.dijkstra,
		"checkpoints": h.checkpoints,
	}
}

func computedEmbeddedHashes(c *CardanoNodeConfig) map[string]string {
	return map[string]string{
		"byron":       c.ByronGenesisHash,
		"shelley":     c.ShelleyGenesisHash,
		"alonzo":      c.AlonzoGenesisHash,
		"conway":      c.ConwayGenesisHash,
		"dijkstra":    c.DijkstraGenesisHash,
		"checkpoints": c.CheckpointsFileHash,
	}
}

// TestEmbeddedGenesisHashesMatchPinnedValues loads each shipped network the
// way the node does and checks the hash it computes over the embedded bytes
// against the pinned constant.
//
// Nothing else does this. loadGenesisConfigsFromEmbed compares the computed
// hash against the one in the same directory's config.json, so the two move
// together; TestEmbedFS_AllNetworks loads the configs but asserts
// nothing about the hashes. A change to the embedded bytes accompanied by a
// matching config.json edit therefore changed the chain constant with the
// whole suite green.
func TestEmbeddedGenesisHashesMatchPinnedValues(t *testing.T) {
	t.Parallel()

	for network, pinned := range pinnedEmbeddedGenesisHashes {
		t.Run(network, func(t *testing.T) {
			t.Parallel()

			cfg, err := NewCardanoNodeConfigFromEmbedFS(
				EmbeddedConfigFS,
				EmbeddedConfigPath(network),
			)
			require.NoError(t, err)

			computed := computedEmbeddedHashes(cfg)
			for era, want := range pinned.byEra() {
				assert.Equal(
					t,
					want,
					computed[era],
					"%s %s hash changed; the embedded bytes no longer produce the pinned chain constant",
					network,
					era,
				)
			}
		})
	}
}

// TestEmbeddedNetworksDeclareGenesisHashes checks that every genesis and
// checkpoints file a shipped network references also has a declared hash in
// that network's config file.
//
// validateGenesisHash only compares when the expected hash is non-empty, so a
// file shipped without one is accepted unconditionally at runtime. That gate
// is correct for operator-supplied and generated genesis -- see
// TestValidateGenesisHashEmpty -- but a network Dingo itself embeds has no
// reason to omit the hash, and omitting it removes the runtime check
// entirely.
func TestEmbeddedNetworksDeclareGenesisHashes(t *testing.T) {
	t.Parallel()

	for network := range pinnedEmbeddedGenesisHashes {
		t.Run(network, func(t *testing.T) {
			t.Parallel()

			cfg, err := NewCardanoNodeConfigFromEmbedFS(
				EmbeddedConfigFS,
				EmbeddedConfigPath(network),
			)
			require.NoError(t, err)

			declared := computedEmbeddedHashes(cfg)
			for era, file := range map[string]string{
				"byron":       cfg.ByronGenesisFile,
				"shelley":     cfg.ShelleyGenesisFile,
				"alonzo":      cfg.AlonzoGenesisFile,
				"conway":      cfg.ConwayGenesisFile,
				"dijkstra":    cfg.DijkstraGenesisFile,
				"checkpoints": cfg.CheckpointsFile,
			} {
				if file == "" {
					continue
				}
				assert.NotEmpty(
					t,
					declared[era],
					"%s references %s with no declared hash, so nothing verifies it at runtime",
					network,
					file,
				)
			}
		})
	}
}

// TestEveryEmbeddedNetworkIsPinnedOrExempt makes adding a network to
// EmbeddedConfigFS without pinning its hashes a test failure rather than a
// silent omission.
func TestEveryEmbeddedNetworkIsPinnedOrExempt(t *testing.T) {
	t.Parallel()

	entries, err := EmbeddedConfigFS.ReadDir(".")
	require.NoError(t, err)

	seen := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		seen++
		network := entry.Name()
		_, pinned := pinnedEmbeddedGenesisHashes[network]
		reason, exempt := unpinnableEmbeddedNetworks[network]
		assert.True(
			t,
			pinned || exempt,
			"embedded network %s has no pinned genesis hashes and no recorded exemption",
			network,
		)
		if exempt {
			assert.NotEmpty(
				t,
				reason,
				"exemption for %s must record why it cannot be pinned",
				network,
			)
			assert.False(
				t,
				pinned,
				"%s is both pinned and exempt",
				network,
			)
		}
	}
	require.NotZero(t, seen, "no embedded networks found")
}

// TestEmbeddedGenesisHashIsLineEndingInvariant covers what made a line-ending
// change to a genesis file possible to miss: replaceGenesisLineEndings
// normalizes CRLF before hashing, so a checkout that converted the file would
// still compute the right constant. Nothing tested that, so removing the
// normalization would have reintroduced the exposure silently.
//
// Byron is covered by the same property through a different mechanism:
// canonicalizeByronGenesisJSON re-serializes the parsed document, which
// discards the original whitespace entirely.
//
// Both forms are derived here rather than read from the file as-is. The
// embedded bytes are whatever the working tree holds, and a Windows checkout
// converts text files to CRLF by default, so treating them as the LF form
// would build "\r\r\n" from an already-converted file and compare against a
// hash no platform computes.
func TestEmbeddedGenesisHashIsLineEndingInvariant(t *testing.T) {
	t.Parallel()

	for network, pinned := range pinnedEmbeddedGenesisHashes {
		t.Run(network, func(t *testing.T) {
			t.Parallel()

			configPath := EmbeddedConfigPath(network)
			cfg, err := NewCardanoNodeConfigFromEmbedFS(
				EmbeddedConfigFS,
				configPath,
			)
			require.NoError(t, err)
			f, err := EmbeddedConfigFS.Open(path.Join(
				path.Dir(configPath),
				cfg.ShelleyGenesisFile,
			))
			require.NoError(t, err)
			defer f.Close()
			raw, err := io.ReadAll(f)
			require.NoError(t, err)

			lf := replaceGenesisLineEndings(raw)
			crlf := bytes.ReplaceAll(lf, []byte("\n"), []byte("\r\n"))
			require.NotEqual(t, lf, crlf, "conversion produced no change")

			for name, in := range map[string][]byte{"lf": lf, "crlf": crlf} {
				hash, err := validateGenesisHash(
					"Shelley",
					"",
					replaceGenesisLineEndings(in),
				)
				require.NoError(t, err)
				assert.Equal(
					t,
					pinned.shelley,
					hash,
					"%s shelley genesis hash differs for %s line endings",
					network,
					name,
				)
			}

			byronFile, err := EmbeddedConfigFS.Open(
				path.Join(path.Dir(configPath), cfg.ByronGenesisFile),
			)
			require.NoError(t, err)
			defer byronFile.Close()
			byronRaw, err := io.ReadAll(byronFile)
			require.NoError(t, err)
			byronLF := replaceGenesisLineEndings(byronRaw)
			byronCRLF := bytes.ReplaceAll(
				byronLF,
				[]byte("\n"),
				[]byte("\r\n"),
			)
			for name, in := range map[string][]byte{
				"lf":   byronLF,
				"crlf": byronCRLF,
			} {
				canonical, err := canonicalizeByronGenesisJSON(in)
				require.NoError(t, err)
				assert.Equal(
					t,
					pinned.byron,
					lcommon.Blake2b256Hash(canonical).String(),
					"%s byron genesis hash differs for %s line endings",
					network,
					name,
				)
			}
		})
	}
}

// committedRepoRoot returns the top level of the repository checkout, or skips
// when there is none to read. A module fetched from the proxy has no .git, and
// the property under test is about committed content, so there is nothing to
// assert in that case.
func committedRepoRoot(t *testing.T) string {
	t.Helper()

	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		t.Skipf(
			"cannot read committed bytes: git rev-parse --show-toplevel failed: %v",
			err,
		)
	}
	return strings.TrimSpace(string(out))
}

// committedBytes returns the bytes of repoPath as committed at HEAD. git
// cat-file emits the blob itself, so the result is independent of the
// platform's checkout conversion and of any in-place edit to the working tree.
func committedBytes(t *testing.T, root, repoPath string) []byte {
	t.Helper()

	cmd := exec.Command("git", "-C", root, "cat-file", "blob", "HEAD:"+repoPath)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(
		t,
		err,
		"read committed %s: %s",
		repoPath,
		strings.TrimSpace(stderr.String()),
	)
	return out
}

// TestCommittedGenesisFilesUseLF checks that no genesis or checkpoints file is
// committed with carriage returns.
//
// This reads the blob out of git rather than the working tree on purpose. The
// working tree is a per-platform artifact: git converts text files to CRLF on
// a Windows checkout by default, so a no-carriage-return assertion over the
// embedded bytes asserts a property that platform does not have. What the
// repository can promise is about what is committed, and that is the same
// everywhere.
//
// The hash tests cannot stand in for this. replaceGenesisLineEndings
// normalizes before hashing, so a file committed with CRLF still produces the
// pinned constant and leaves every other test here green. This is the only
// check that fails on it.
func TestCommittedGenesisFilesUseLF(t *testing.T) {
	t.Parallel()

	root := committedRepoRoot(t)
	entries, err := EmbeddedConfigFS.ReadDir(".")
	require.NoError(t, err)

	checked := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		network := entry.Name()
		configPath := EmbeddedConfigPath(network)
		cfg, err := NewCardanoNodeConfigFromEmbedFS(
			EmbeddedConfigFS,
			configPath,
		)
		require.NoError(t, err)
		for _, name := range []string{
			cfg.ByronGenesisFile,
			cfg.ShelleyGenesisFile,
			cfg.AlonzoGenesisFile,
			cfg.ConwayGenesisFile,
			cfg.DijkstraGenesisFile,
			cfg.CheckpointsFile,
		} {
			if name == "" {
				continue
			}
			checked++
			// git addresses blobs with forward slashes on every platform.
			repoPath := "config/cardano/" + path.Join(
				path.Dir(configPath),
				name,
			)
			assert.Zero(
				t,
				bytes.Count(committedBytes(t, root, repoPath), []byte("\r")),
				"%s is committed with carriage returns; genesis files must be committed with LF",
				repoPath,
			)
		}
	}
	require.NotZero(t, checked, "no genesis files found")
}
