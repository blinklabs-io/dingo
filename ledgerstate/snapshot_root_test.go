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

package ledgerstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
)

// requireSymlink creates a symlink, skipping on platforms where an
// unprivileged process cannot.
func requireSymlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("cannot create symlinks unprivileged: %s", err)
		}
		t.Fatalf("unexpected error: %s", err)
	}
}

// writeUTxOHDSnapshot lays out ledger/<slot>/{state,tables} with the given
// contents and returns the tree's root directory.
func writeUTxOHDSnapshot(t *testing.T, slot, state, table string) string {
	t.Helper()
	dir := t.TempDir()
	slotDir := filepath.Join(dir, "ledger", slot)
	if err := os.MkdirAll(slotDir, 0o750); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	for name, content := range map[string]string{
		"state":  state,
		"tables": table,
	} {
		if err := os.WriteFile(
			filepath.Join(slotDir, name), []byte(content), 0o640,
		); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
	}
	return dir
}

func openTree(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

// TestOpenSnapshotAtOrBeforeReturnsOpenFiles pins the ordinary case: discovery
// hands back the state and its UTxO table already open, from one slot
// directory.
func TestOpenSnapshotAtOrBeforeReturnsOpenFiles(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "state bytes", "table bytes")

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()

	for _, tc := range []struct {
		name string
		file *os.File
		want string
	}{
		{"state", files.State, "state bytes"},
		{"table", files.Table, "table bytes"},
	} {
		if tc.file == nil {
			t.Fatalf("%s was not opened", tc.name)
		}
		got, err := io.ReadAll(tc.file)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if string(got) != tc.want {
			t.Fatalf(
				"%s: expected %q, got %q", tc.name, tc.want, string(got),
			)
		}
	}
}

// TestOpenSnapshotAtOrBeforeSurvivesFileSwap covers the window discovery used
// to leave open: it returned a name, and whoever read that name later got
// whatever occupied it by then.
//
// Nothing resolves the name now — the file is opened as it is selected — so a
// replacement dropped in afterwards is not what gets parsed. The swap is
// staged rather than raced because the window is interior to the import.
func TestOpenSnapshotAtOrBeforeSurvivesFileSwap(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "ours", "our table")

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()

	// A writer replaces both files after discovery selected them, in the
	// window before the import reads them.
	slotDir := filepath.Join(dir, "ledger", "100")
	for name, content := range map[string]string{
		"state":  "theirs",
		"tables": "their table",
	} {
		replacement := filepath.Join(slotDir, name+".new")
		if err := os.WriteFile(
			replacement, []byte(content), 0o640,
		); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if runtime.GOOS == "windows" {
			// Windows refuses to replace an open file. That is the platform's
			// equivalent protection: the selected name remains ours, and the
			// writer cannot stage the substitution while discovery holds it.
			if err := os.Rename(
				replacement, filepath.Join(slotDir, name),
			); err == nil {
				t.Fatal("Windows replaced a file held open by discovery")
			}
			if err := os.Remove(replacement); err != nil {
				t.Fatalf("unexpected error removing replacement: %s", err)
			}
			continue
		}
		if err := os.Rename(
			replacement, filepath.Join(slotDir, name),
		); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
	}

	// On POSIX the names now denote the writer's files. On Windows the open
	// handles prevent the replacement, so the original names remain ours.
	byName, err := os.ReadFile(filepath.Join(slotDir, "state"))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if runtime.GOOS == "windows" {
		if string(byName) != "ours" {
			t.Fatalf(
				"open-file sharing must preserve the selected name: got %q",
				byName,
			)
		}
	} else if string(byName) != "theirs" {
		t.Fatal("the substitution must be observable through the name")
	}

	for _, tc := range []struct {
		name string
		file *os.File
		want string
	}{
		{"state", files.State, "ours"},
		{"table", files.Table, "our table"},
	} {
		got, err := io.ReadAll(tc.file)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		if string(got) != tc.want {
			t.Fatalf(
				"%s must come from the file discovery opened: "+
					"expected %q, got %q",
				tc.name, tc.want, string(got),
			)
		}
	}
}

// TestOpenSnapshotAtOrBeforeRefusesSymlinks covers every component of the
// discovered path.
//
// os.Root confines traversal to the root but still follows a symlink whose
// target stays inside it. Extraction never writes a symlink, so one in an
// extracted tree is evidence of tampering, and following it would import a
// ledger state somebody else selected.
func TestOpenSnapshotAtOrBeforeRefusesSymlinks(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		build func(t *testing.T) string
	}{
		{
			name: "symlinked ledger directory",
			build: func(t *testing.T) string {
				dir := writeUTxOHDSnapshot(t, "100", "theirs", "theirs")
				moved := filepath.Join(dir, "real")
				if err := os.Rename(
					filepath.Join(dir, "ledger"), moved,
				); err != nil {
					t.Fatalf("unexpected error: %s", err)
				}
				requireSymlink(t, "real", filepath.Join(dir, "ledger"))
				return dir
			},
		},
		{
			name: "symlinked slot directory",
			build: func(t *testing.T) string {
				dir := writeUTxOHDSnapshot(t, "100", "theirs", "theirs")
				ledger := filepath.Join(dir, "ledger")
				if err := os.Rename(
					filepath.Join(ledger, "100"),
					filepath.Join(ledger, "real"),
				); err != nil {
					t.Fatalf("unexpected error: %s", err)
				}
				requireSymlink(t, "real", filepath.Join(ledger, "100"))
				return dir
			},
		},
		{
			name: "symlinked state file",
			build: func(t *testing.T) string {
				dir := writeUTxOHDSnapshot(t, "100", "theirs", "theirs")
				slotDir := filepath.Join(dir, "ledger", "100")
				if err := os.Rename(
					filepath.Join(slotDir, "state"),
					filepath.Join(slotDir, "real"),
				); err != nil {
					t.Fatalf("unexpected error: %s", err)
				}
				requireSymlink(t, "real", filepath.Join(slotDir, "state"))
				return dir
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := tc.build(t)
			files, err := OpenSnapshotAtOrBefore(
				openTree(t, dir), ^uint64(0),
			)
			if err == nil {
				files.Close()
				t.Fatal("expected a symlinked component to be refused")
			}
		})
	}
}

// TestOpenSnapshotAtOrBeforeRefusesSymlinkedTable keeps the UTxO table on the
// same footing as the state: a snapshot whose table is planted is refused
// outright rather than imported without its UTxO set.
func TestOpenSnapshotAtOrBeforeRefusesSymlinkedTable(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "ours", "theirs")
	slotDir := filepath.Join(dir, "ledger", "100")
	if err := os.Rename(
		filepath.Join(slotDir, "tables"),
		filepath.Join(slotDir, "real"),
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	requireSymlink(t, "real", filepath.Join(slotDir, "tables"))

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err == nil {
		files.Close()
		t.Fatal("expected a symlinked UTxO table to be refused")
	}
	if !errors.Is(err, ErrUnsafeSnapshotPath) {
		t.Fatalf("expected ErrUnsafeSnapshotPath, got %v", err)
	}
}

// TestOpenSnapshotAtOrBeforeHonoursMaxSlot pins that the trust boundary still
// applies: a ledger state above the certified immutable tip is not selected.
func TestOpenSnapshotAtOrBeforeHonoursMaxSlot(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "older state", "older table")
	for path, content := range map[string]string{
		"200/state":  "bounded state",
		"200/tables": "bounded table",
		"200.lstate": "legacy tie",
		"300/state":  "newest state",
		"300/tables": "newest table",
	} {
		path = filepath.Join(dir, "ledger", path)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o640); err != nil {
			t.Fatal(err)
		}
	}

	root := openTree(t, dir)
	bounded, err := OpenSnapshotAtOrBefore(root, 250)
	if err != nil {
		t.Fatal(err)
	}
	defer bounded.Close()
	assertSnapshotContents(t, bounded, "bounded state", "bounded table")

	newest, slot, err := OpenNewestSnapshot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer newest.Close()
	if slot != 300 {
		t.Fatalf("expected slot 300, got %d", slot)
	}
	assertSnapshotContents(t, newest, "newest state", "newest table")
}

func assertSnapshotContents(
	t *testing.T,
	files *SnapshotFiles,
	state, table string,
) {
	t.Helper()
	if files.State == nil || files.Table == nil {
		t.Fatal("expected matching state and table files")
	}
	got, err := ReadSnapshotFile(files.State)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != state {
		t.Fatalf("expected state %q, got %q", state, got)
	}
	got, err = io.ReadAll(files.Table)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != table {
		t.Fatalf("expected table %q, got %q", table, got)
	}
}

func TestOpenNewestSnapshotSkipsCompanionFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ledgerDir := filepath.Join(dir, "ledger")
	if err := os.Mkdir(ledgerDir, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"100_snapshot", "101.checksum", "102.lock", "103.tmp", "state",
	} {
		if err := os.WriteFile(
			filepath.Join(ledgerDir, name), []byte(name), 0o640,
		); err != nil {
			t.Fatal(err)
		}
	}

	files, slot, err := OpenNewestSnapshot(openTree(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	data, err := ReadSnapshotFile(files.State)
	if err != nil {
		t.Fatal(err)
	}
	if slot != 100 || string(data) != "100_snapshot" || files.Table != nil {
		t.Fatalf(
			"expected only the legacy snapshot at slot 100, got %d %q",
			slot, data,
		)
	}
}

// TestOpenSnapshotAtOrBeforeReadsLegacyTvarTable pins the older UTxO-HD layout,
// where the table is ledger/<slot>/tables/tvar rather than a file at tables.
func TestOpenSnapshotAtOrBeforeReadsLegacyTvarTable(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	tablesDir := filepath.Join(dir, "ledger", "100", "tables")
	if err := os.MkdirAll(tablesDir, 0o750); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	for path, content := range map[string]string{
		filepath.Join(dir, "ledger", "100", "state"): "state bytes",
		filepath.Join(tablesDir, "tvar"):             "tvar bytes",
	} {
		if err := os.WriteFile(path, []byte(content), 0o640); err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
	}

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()
	if files.Table == nil {
		t.Fatal("the legacy tvar table was not opened")
	}
	got, err := io.ReadAll(files.Table)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if string(got) != "tvar bytes" {
		t.Fatalf("expected the tvar table, got %q", string(got))
	}
}

// TestOpenSnapshotAtOrBeforeLegacyStateHasNoTable pins that a snapshot with no
// table at all is not an error: legacy states embed their UTxO set.
func TestOpenSnapshotAtOrBeforeLegacyStateHasNoTable(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ledgerDir := filepath.Join(dir, "ledger")
	if err := os.MkdirAll(ledgerDir, 0o750); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if err := os.WriteFile(
		filepath.Join(ledgerDir, "100.lstate"), []byte("legacy"), 0o640,
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()
	if files.Table != nil {
		t.Fatal("a legacy snapshot must not report a UTxO table")
	}
	got, err := io.ReadAll(files.State)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if string(got) != "legacy" {
		t.Fatalf("expected the legacy state, got %q", string(got))
	}
}

// TestOpenSnapshotAtOrBeforeSkipsStatelessSlotDir pins that a slot directory
// holding no state is not a candidate, and the next one down is used. Opening
// as we select has to keep that behaviour: it is what the old predicate pass
// decided, and a run of incomplete slot directories is ordinary.
func TestOpenSnapshotAtOrBeforeSkipsStatelessSlotDir(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "older", "older table")
	// A newer slot directory that was never finished.
	if err := os.MkdirAll(
		filepath.Join(dir, "ledger", "200"), 0o750,
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()
	got, err := io.ReadAll(files.State)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if string(got) != "older" {
		t.Fatalf("expected the complete older state, got %q", string(got))
	}
}

// TestOpenSnapshotAtOrBeforeRefusesRatherThanFallingBack pins the other half:
// a newest slot directory whose state is planted fails the snapshot instead of
// silently selecting an older one.
//
// Falling back would hand the choice of ledger state to whoever planted it —
// making the newest unusable is then enough to pick which state gets imported,
// which is a decision no attacker should get to make.
func TestOpenSnapshotAtOrBeforeRefusesRatherThanFallingBack(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "older", "older table")
	newer := filepath.Join(dir, "ledger", "200")
	if err := os.MkdirAll(newer, 0o750); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if err := os.WriteFile(
		filepath.Join(newer, "real"), []byte("theirs"), 0o640,
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	requireSymlink(t, "real", filepath.Join(newer, "state"))

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err == nil {
		files.Close()
		t.Fatal(
			"a planted newest state must fail the snapshot, not fall back " +
				"to an older one",
		)
	}
	if !errors.Is(err, ErrUnsafeSnapshotPath) {
		t.Fatalf("expected ErrUnsafeSnapshotPath, got %v", err)
	}
}

// TestOpenSnapshotAtOrBeforeRefusesDanglingNewestState covers the case that
// makes "skip when the state is missing" dangerous.
//
// Opening a dangling symlink fails with ErrNotExist, exactly as opening an
// absent file does. Deciding the slot is not a candidate on that basis would
// let an attacker choose the imported ledger state by pointing the newest one
// at nothing — the fallback does the rest. Whether the entry exists is settled
// by lstat, which describes the link rather than its missing target.
func TestOpenSnapshotAtOrBeforeRefusesDanglingNewestState(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "older", "older table")
	newer := filepath.Join(dir, "ledger", "200")
	if err := os.MkdirAll(newer, 0o750); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	requireSymlink(t, "missing", filepath.Join(newer, "state"))

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err == nil {
		files.Close()
		t.Fatal(
			"a dangling newest state must fail the snapshot, not read as " +
				"absent and fall back to an older slot",
		)
	}
	if errors.Is(err, errNoStateEntry) {
		t.Fatal("a dangling symlink is planted content, not an absent state")
	}
}

// TestOpenSnapshotAtOrBeforeRefusesMalformedNewestTable is the same argument
// one file over: a UTxO-HD slot whose tables directory holds no tvar is
// malformed, and skipping it would again let the newest slot be made unusable
// on purpose.
func TestOpenSnapshotAtOrBeforeRefusesMalformedNewestTable(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "older", "older table")
	newer := filepath.Join(dir, "ledger", "200")
	if err := os.MkdirAll(filepath.Join(newer, "tables"), 0o750); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if err := os.WriteFile(
		filepath.Join(newer, "state"), []byte("newer"), 0o640,
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err == nil {
		files.Close()
		t.Fatal(
			"a newest slot with an empty tables directory must fail the " +
				"snapshot, not fall back to an older slot",
		)
	}
}

// writeDBLedgerSnapshot lays out db/ledger/<slot>/state, the alternate layout
// tried when a top-level ledger/ is absent.
func writeDBLedgerSnapshot(t *testing.T, dir, slot, state string) {
	t.Helper()
	slotDir := filepath.Join(dir, "db", "ledger", slot)
	if err := os.MkdirAll(slotDir, 0o750); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if err := os.WriteFile(
		filepath.Join(slotDir, "state"), []byte(state), 0o640,
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
}

// TestOpenSnapshotAtOrBeforeRefusesUnsafePreferredLayout covers layout
// selection with both layouts present.
//
// ledger/ is preferred over db/ledger/. Moving on from a ledger/ that exists
// but is unusable would let a planted entry choose the layout: an attacker who
// cannot write a convincing ledger/ can make the real one unopenable and have
// their db/ledger/ read instead. Only an absent ledger/ moves on.
func TestOpenSnapshotAtOrBeforeRefusesUnsafePreferredLayout(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		plant   func(t *testing.T, dir string)
		wantErr error
	}{
		{
			name: "symlinked ledger",
			plant: func(t *testing.T, dir string) {
				requireSymlink(t, "db/ledger", filepath.Join(dir, "ledger"))
			},
			wantErr: ErrUnsafeSnapshotPath,
		},
		{
			name: "ledger is a regular file",
			plant: func(t *testing.T, dir string) {
				if err := os.WriteFile(
					filepath.Join(dir, "ledger"), []byte("x"), 0o640,
				); err != nil {
					t.Fatalf("unexpected error: %s", err)
				}
			},
			wantErr: ErrUnsafeSnapshotPath,
		},
		{
			name: "dangling ledger symlink",
			plant: func(t *testing.T, dir string) {
				requireSymlink(t, "missing", filepath.Join(dir, "ledger"))
			},
			wantErr: ErrUnsafeSnapshotPath,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeDBLedgerSnapshot(t, dir, "100", "fallback")
			tc.plant(t, dir)

			files, err := OpenSnapshotAtOrBefore(
				openTree(t, dir), ^uint64(0),
			)
			if err == nil {
				files.Close()
				t.Fatal(
					"an unusable ledger/ must fail the lookup, not hand " +
						"layout selection to whoever planted it",
				)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
		})
	}
}

// TestOpenSnapshotAtOrBeforeUsesDBLedgerWhenLedgerAbsent is the control: the
// fallback layout is still reached when ledger/ genuinely is not there, which
// is what makes the refusals above about planted content rather than about the
// fallback being unreachable.
func TestOpenSnapshotAtOrBeforeUsesDBLedgerWhenLedgerAbsent(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeDBLedgerSnapshot(t, dir, "100", "fallback")

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()
	got, err := io.ReadAll(files.State)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if string(got) != "fallback" {
		t.Fatalf("expected the db/ledger state, got %q", string(got))
	}
}

// TestOpenSnapshotAtOrBeforeRefusesDirectoryState pins that an entry of the
// wrong kind is refused where it is found, rather than opening cleanly and
// failing later somewhere that cannot say why.
func TestOpenSnapshotAtOrBeforeRefusesDirectoryState(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// ledger/100/state as a directory: opens fine, reads as nothing useful.
	if err := os.MkdirAll(
		filepath.Join(dir, "ledger", "100", "state"), 0o750,
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err == nil {
		files.Close()
		t.Fatal("a directory named state must be refused")
	}
	if !errors.Is(err, ErrUnsafeSnapshotPath) {
		t.Fatalf("expected ErrUnsafeSnapshotPath, got %v", err)
	}
}

// TestOpenSnapshotAtOrBeforeRefusesADemotedNewestSlot covers the selection a
// planted entry can force when there is a valid older slot to fall back to.
//
// The refusals elsewhere in this file all use a tree whose only slot is the
// planted one, so ignoring the plant produces an error either way and the test
// passes whether or not the entry was inspected. With a valid older slot
// present, skipping the newest is *silent*: the import succeeds, from a state
// the planter chose by making the real newest one unusable. That is the whole
// thing the fail-closed rule exists to prevent, and it was the one arrangement
// not being tested.
//
// The mechanism is the enumeration, not the selection loop. A numeric entry
// that is not a directory never reached the UTxO-HD candidates, and the loop
// over those ran to completion — succeeding on the older slot — before
// anything else was consulted.
//
// A numeric entry that is a plain *file* is deliberately not here: that is the
// legacy state layout, so slot 200 is selectable rather than demoted, and
// TestOpenSnapshotAtOrBeforePrefersTheNewestAcrossFormats covers it. Refusing
// it would buy nothing anyway — a writer who can put a file at ledger/200 can
// put a directory at ledger/200/state instead.
func TestOpenSnapshotAtOrBeforeRefusesADemotedNewestSlot(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		plant func(t *testing.T, ledger string)
	}{
		{
			// The newest slot directory replaced by a link. ReadDir reports it
			// as a symlink rather than as the directory it points at.
			name: "newest slot is a symlink",
			plant: func(t *testing.T, ledger string) {
				requireSymlink(t, "elsewhere", filepath.Join(ledger, "200"))
			},
		},
		{
			name: "newest slot is a dangling symlink",
			plant: func(t *testing.T, ledger string) {
				requireSymlink(t, "missing", filepath.Join(ledger, "200"))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A valid older slot, so a skipped newest one is not merely a
			// different error — it is a successful import of the wrong state.
			dir := writeUTxOHDSnapshot(t, "100", "older", "older-tables")
			ledger := filepath.Join(dir, "ledger")
			if err := os.MkdirAll(
				filepath.Join(dir, "elsewhere"), 0o750,
			); err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			tc.plant(t, ledger)

			files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
			if err == nil {
				got, _ := io.ReadAll(files.State)
				files.Close()
				t.Fatalf(
					"a demoted newest slot must fail the snapshot, not "+
						"select an older one; imported %q from %s",
					string(got), files.StatePath,
				)
			}
			if !errors.Is(err, ErrUnsafeSnapshotPath) {
				t.Fatalf("expected ErrUnsafeSnapshotPath, got %v", err)
			}
		})
	}
}

// TestOpenSnapshotAtOrBeforePrefersTheNewestAcrossFormats covers a legacy state
// file newer than every UTxO-HD slot directory.
//
// Preferring the UTxO-HD format is a tie-break between layouts, not a licence
// to import an older state than the tree holds. Treating it as the latter is
// what let a planted numeric file demote a real slot directory: the file landed
// among the legacy candidates, which are only consulted once the directories
// have all been tried and one of them has already won.
func TestOpenSnapshotAtOrBeforePrefersTheNewestAcrossFormats(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "100", "older", "older-tables")
	if err := os.WriteFile(
		filepath.Join(dir, "ledger", "200"), []byte("newer"), 0o640,
	); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	files, err := OpenSnapshotAtOrBefore(openTree(t, dir), ^uint64(0))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()
	got, err := io.ReadAll(files.State)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if string(got) != "newer" {
		t.Fatalf(
			"expected the newer legacy state, got %q from %s",
			string(got), files.StatePath,
		)
	}
}

// TestOpenNewestSnapshotFindsAStateAboveAnyTrustBoundary pins the behavior
// OpenSnapshotAtOrBefore deliberately refuses: a tree whose only ledger state
// sits past whatever slot a caller would otherwise trust. A verified Mithril
// ancillary archive ships exactly this shape (see mithril/sync_import.go), and
// OpenNewestSnapshot is how that caller finds it and learns its slot.
func TestOpenNewestSnapshotFindsAStateAboveAnyTrustBoundary(t *testing.T) {
	t.Parallel()

	dir := writeUTxOHDSnapshot(t, "300", "newer than certified", "table")

	files, slot, err := OpenNewestSnapshot(openTree(t, dir))
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	defer files.Close()
	if slot != 300 {
		t.Fatalf("expected slot 300, got %d", slot)
	}
	got, err := io.ReadAll(files.State)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	if string(got) != "newer than certified" {
		t.Fatalf("expected the only state present, got %q", string(got))
	}

	// OpenSnapshotAtOrBefore must keep refusing the same tree at any bound
	// below the state's slot: OpenNewestSnapshot is an additional entry point,
	// not a relaxation of the existing one.
	if _, err := OpenSnapshotAtOrBefore(openTree(t, dir), 299); !errors.Is(
		err, ErrNoUsableLedgerState,
	) {
		t.Fatalf(
			"expected OpenSnapshotAtOrBefore to still refuse slot 300 above maxSlot 299, got %v",
			err,
		)
	}
}

// TestOpenNewestSnapshotFailsOnATreeWithNoLedgerState pins that
// OpenNewestSnapshot is not a blanket fallback: a tree with no ledger
// directory at all (or one holding nothing usable) still reports
// ErrNoUsableLedgerState, exactly like OpenSnapshotAtOrBefore does. This is
// the case a verified ancillary tree being genuinely emptied or interrupted
// must still hit — accepting anything here would be the downgrade the
// verified-tree guard in mithril/sync_import.go exists to prevent.
func TestOpenNewestSnapshotFailsOnATreeWithNoLedgerState(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	files, slot, err := OpenNewestSnapshot(openTree(t, dir))
	if !errors.Is(err, ErrNoUsableLedgerState) {
		t.Fatalf("expected ErrNoUsableLedgerState, got %v", err)
	}
	if files != nil {
		t.Fatalf("expected no files, got %+v", files)
	}
	if slot != 0 {
		t.Fatalf("expected slot 0 on failure, got %d", slot)
	}
}

// TestParseSnapshotBytesParsesWhatTheCallerHolds keeps the buffer the caller
// verified the thing that gets parsed.
//
// A caller checking a signature over a snapshot has to hash something and
// parse something, and those have to be the same bytes. Handing the parser a
// file leaves it to re-read, and the file may have changed in between; handing
// it the buffer removes the question.
func TestParseSnapshotBytesParsesWhatTheCallerHolds(t *testing.T) {
	t.Parallel()

	// A one-element CBOR array: enough structure to reach the snapshot
	// decoder and fail there rather than earlier.
	if _, err := ParseSnapshotBytes([]byte{0x81, 0x00}); err == nil {
		t.Fatal("expected the fixture to reach the decoder and fail")
	}
	if _, err := ParseSnapshotBytes(nil); err == nil {
		t.Fatal("expected empty input to be refused")
	}
}

func TestSnapshotFileReadersRejectOversizedState(t *testing.T) {
	t.Parallel()

	state, err := os.CreateTemp(t.TempDir(), "state")
	if err != nil {
		t.Fatalf("creating state file: %s", err)
	}
	path := state.Name()
	// The readers check the file's size before reading any of its contents.
	if err = state.Truncate(MaxLedgerStateSnapshotBytes + 1); err != nil {
		_ = state.Close()
		t.Fatalf("sizing state file: %s", err)
	}
	if err = state.Close(); err != nil {
		t.Fatalf("closing state file: %s", err)
	}

	for _, tc := range []struct {
		name string
		read func() error
	}{
		{
			name: "read open file",
			read: func() error {
				file, err := os.Open(path)
				if err != nil {
					return err
				}
				defer file.Close()
				_, err = ReadSnapshotFile(file)
				return err
			},
		},
		{
			name: "parse held bytes",
			read: func() error {
				_, err := parseSnapshotBytes([]byte("12345"), 4)
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.read(); !errors.Is(
				err,
				ErrLedgerStateSnapshotTooLarge,
			) {
				t.Fatalf("expected size-limit error, got %v", err)
			}
		})
	}
}

func TestReadSnapshotFileStartsAtBeginning(t *testing.T) {
	t.Parallel()

	want := []byte("ledger state")
	path := filepath.Join(t.TempDir(), "state")
	if err := os.WriteFile(path, want, 0o600); err != nil {
		t.Fatalf("writing state file: %s", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("opening state file: %s", err)
	}
	defer file.Close()
	if _, err := file.Seek(3, io.SeekStart); err != nil {
		t.Fatalf("advancing state file: %s", err)
	}

	got, err := ReadSnapshotFile(file)
	if err != nil {
		t.Fatalf("reading state file: %s", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestReadSnapshotFileRetainsOnlyTheAcceptedBytes(t *testing.T) {
	t.Parallel()

	const limit = int64(8192)
	for _, size := range []int64{4095, 4096, limit - 1, limit} {
		t.Run(strconv.FormatInt(size, 10), func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "state")
			if err := os.WriteFile(path, make([]byte, size), 0o600); err != nil {
				t.Fatalf("writing state file: %s", err)
			}
			file, err := os.Open(path)
			if err != nil {
				t.Fatalf("opening state file: %s", err)
			}
			defer file.Close()

			data, err := readSnapshotFile(file, limit)
			if err != nil {
				t.Fatalf("reading state file: %s", err)
			}
			if len(data) != int(size) || cap(data) != int(size) {
				t.Fatalf(
					"buffer len/cap = %d/%d, want %d/%d",
					len(data), cap(data), size, size,
				)
			}
		})
	}
}

func TestReadSnapshotFileRejectsGrowthAfterStat(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state")
	if err := os.WriteFile(path, []byte("12345"), 0o600); err != nil {
		t.Fatalf("writing state file: %s", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("opening state file: %s", err)
	}
	defer file.Close()

	_, err = readSnapshotFileAtSize(file, 4)
	if !errors.Is(err, errLedgerStateSnapshotChanged) {
		t.Fatalf("expected changed-file error, got %v", err)
	}
}

// TestParseUTxOsFromOpenFileChecksTheMappedBytes covers the one file the
// import cannot read into a buffer first.
//
// The UTxO table is mapped rather than read — it is gigabytes — so the
// state file's "hash the buffer you parse" does not transfer. What does
// transfer is checking the mapping itself: the digest is taken over the same
// mapped bytes the decoder then walks, so there is no second read of the file
// between the check and the parse.
func TestParseUTxOsFromOpenFileChecksTheMappedBytes(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "tables")
	// A one-element outer array holding an empty map: the smallest tvar the
	// decoder accepts.
	payload := []byte{0x81, 0xa0}
	if err := os.WriteFile(path, payload, 0o640); err != nil {
		t.Fatalf("unexpected error: %s", err)
	}
	sum := sha256.Sum256(payload)
	signed := hex.EncodeToString(sum[:])

	open := func(t *testing.T) *os.File {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("unexpected error: %s", err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f
	}

	// Control: the signed table parses, so the refusal below is about the
	// digest and not about the fixture.
	if _, err := parseUTxOsFromOpenFileWithProgress(
		open(t), signed, "", func([]ParsedUTxO) error { return nil }, nil,
	); err != nil {
		t.Fatalf("the signed table must parse: %s", err)
	}

	_, err := parseUTxOsFromOpenFileWithProgress(
		open(t),
		hex.EncodeToString(make([]byte, 32)),
		"",
		func([]ParsedUTxO) error { return nil },
		nil,
	)
	if !errors.Is(err, ErrTableDigestMismatch) {
		t.Fatalf("expected a table digest mismatch, got %v", err)
	}

	// No digest is the unsigned path — v1, and any tree nothing vouched for.
	if _, err := parseUTxOsFromOpenFileWithProgress(
		open(t), "", "", func([]ParsedUTxO) error { return nil }, nil,
	); err != nil {
		t.Fatalf("an unsigned table must still parse: %s", err)
	}
}
