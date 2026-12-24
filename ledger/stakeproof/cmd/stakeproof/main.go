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

// Command stakeproof produces and verifies mainnet stake transitions offline.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/dingo/ledger/stakeproof"
)

const usage = `usage:
  stakeproof compact-link POINT.json BLOCKS END_HASH LINK
  stakeproof compact-verify DIGEST CHECKPOINT END_HASH LINK
  stakeproof compact-follow CONFIG DIGEST CHECKPOINT END_HASH NEXT_CHECKPOINT LINK...
  stakeproof link POINT.json BLOCKS END_HASH LINK
  stakeproof follow BYRON_TIP END_HASH LINK...
  stakeproof checkpoint STATE.json
  stakeproof prove [--zstd] [--headers FILE] [--reuse CHECKPOINT] STATE.json BLOCKS END_HASH PROOF
  stakeproof verify [--headers FILE] CHECKPOINT END_HASH PROOF
  stakeproof distribution ROOT DISTRIBUTION.json
  stakeproof opening ROOT POOL_HEX DISTRIBUTION.json
  stakeproof member ROOT POOL_HEX OPENING.json

Obtain CHECKPOINT, BYRON_TIP and END_HASH independently of the proof provider.
compact-verify calculates one Conway mark. Authenticate DIGEST independently.
compact-follow needs an export-stake --continuous checkpoint and a local
Cardano CONFIG file (or mainnet). Use the resulting next.digest to resume.
follow handles Shelley marks 209 through 211. For Conway links use dingo database follow-stake.
Use - for a JSON input on standard input.
--headers writes separate framed headers on prove and reads them on verify.
--reuse verifies a completed file before skipping generation`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func readJSON(path string, dst any) error {
	return decodeFile(
		path,
		func(dec *json.Decoder) error { return dec.Decode(dst) },
	)
}

func decodeFile(path string, decode func(*json.Decoder) error) error {
	f := os.Stdin
	if path != "-" {
		var err error
		//nolint:gosec // Local paths are supplied by the CLI operator.
		f, err = os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
	}
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := decode(dec); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("trailing JSON input")
	}
	return nil
}

func run(args []string, out io.Writer) error {
	var expected stakeproof.Hash
	var d stakeproof.Distribution
	switch {
	case len(args) >= 7 && args[0] == "compact-follow":
		return followCompact(args[1:], out)
	case len(args) == 5 && (args[0] == "link" || args[0] == "compact-link"):
		return link(args[1:], args[0] == "compact-link")
	case len(args) == 5 && args[0] == "compact-verify":
		var err error
		d, err = verifyCompact(args[1:])
		if err != nil {
			return err
		}
	case len(args) >= 4 && args[0] == "follow":
		return follow(args[1:], out)
	case len(args) == 2 && args[0] == "checkpoint":
		p, err := readProver(args[1])
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, p.Checkpoint())
		return err
	case len(args) > 0 && (args[0] == "prove" || args[0] == "verify"):
		var err error
		d, err = transition(args[0], args[1:])
		if err != nil {
			return err
		}
	case len(args) == 3 && args[0] == "distribution",
		len(args) == 4 && args[0] == "opening":
		if err := expected.UnmarshalText([]byte(args[1])); err != nil {
			return err
		}
		if err := readJSON(args[len(args)-1], &d); err != nil {
			return err
		}
		if err := d.Verify(expected); err != nil {
			return err
		}
		if args[0] == "opening" {
			var pool stakeproof.PoolID
			if err := pool.UnmarshalText([]byte(args[2])); err != nil {
				return err
			}
			proof, err := d.Prove(pool)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(proof)
		}
	case len(args) == 4 && args[0] == "member":
		var pool stakeproof.PoolID
		var p stakeproof.Proof
		if err := expected.UnmarshalText([]byte(args[1])); err != nil {
			return err
		}
		if err := pool.UnmarshalText([]byte(args[2])); err != nil {
			return err
		}
		if err := readJSON(args[3], &p); err != nil {
			return err
		}
		if err := p.Verify(expected, pool); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(p.Entry)
	default:
		return errors.New(usage)
	}
	return json.NewEncoder(out).Encode(d)
}

func transition(
	command string,
	args []string,
) (stakeproof.Distribution, error) {
	var empty stakeproof.Distribution
	var end, checkpoint stakeproof.Hash
	var reuse string
	var compress bool
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	headers := flags.String("headers", "", "detached header file")
	want := 3
	if command == "prove" {
		want = 4
		flags.StringVar(&reuse, "reuse", "", "expected checkpoint")
		flags.BoolVar(&compress, "zstd", false, "compress the artifact")
	}
	if err := flags.Parse(args); err != nil || flags.NArg() != want {
		return empty, errors.New(usage)
	}
	args = flags.Args()
	if err := end.UnmarshalText([]byte(args[want-2])); err != nil {
		return empty, err
	}
	path := args[want-1]
	if command == "verify" {
		if err := checkpoint.UnmarshalText([]byte(args[0])); err != nil {
			return empty, err
		}
		return verify(path, *headers, checkpoint, end)
	}
	if reuse != "" {
		if err := checkpoint.UnmarshalText([]byte(reuse)); err != nil {
			return empty, err
		}
	}
	//nolint:gosec // The local operator selects the artifact path.
	if _, err := os.Lstat(path); err == nil {
		if reuse != "" {
			return verify(path, *headers, checkpoint, end)
		}
		return empty, fmt.Errorf("%s: %w", path, os.ErrExist)
	} else if !errors.Is(err, os.ErrNotExist) {
		return empty, err
	}
	p, err := readProver(args[0])
	if err != nil {
		return empty, err
	}
	if reuse != "" && p.Checkpoint() != checkpoint {
		return empty, errors.New("unexpected checkpoint")
	}
	//nolint:gosec // The local operator selects the block source.
	src, err := os.Open(args[1])
	if err != nil {
		return empty, err
	}
	defer src.Close()
	return publish(
		path,
		*headers,
		func(out, side io.Writer) (stakeproof.Distribution, error) {
			return p.WriteProof(
				src,
				end,
				out,
				stakeproof.Encoding{Zstd: compress, Headers: side},
			)
		},
	)
}

func verify(
	path, headers string,
	checkpoint, end stakeproof.Hash,
) (stakeproof.Distribution, error) {
	proof, err := os.Open(path) //nolint:gosec // Local CLI file.
	if err != nil {
		return stakeproof.Distribution{}, err
	}
	defer proof.Close()
	if headers == "" {
		return stakeproof.VerifyTransition(proof, checkpoint, end)
	}
	h, err := os.Open(headers) //nolint:gosec // Local CLI file.
	if err != nil {
		return stakeproof.Distribution{}, err
	}
	defer h.Close()
	return stakeproof.VerifyWithHeaders(proof, h, checkpoint, end)
}

// Hard-link only complete files. The proof is published last so a reader
// observing it can already open its headers. Link refuses to replace a file
// created concurrently, including a symlink.
func publish(
	path, headers string,
	write func(io.Writer, io.Writer) (stakeproof.Distribution, error),
) (stakeproof.Distribution, error) {
	var empty stakeproof.Distribution
	dst, err := os.CreateTemp(filepath.Dir(path), ".stakeproof-*")
	if err != nil {
		return empty, err
	}
	defer os.Remove(dst.Name())
	var side io.Writer
	var h *os.File
	if headers != "" {
		h, err = os.CreateTemp(filepath.Dir(headers), ".headers-*")
		if err != nil {
			_ = dst.Close()
			return empty, err
		}
		defer os.Remove(h.Name())
		side = h
	}
	d, err := write(dst, side)
	err = errors.Join(err, dst.Close())
	if h != nil {
		err = errors.Join(err, h.Close())
	}
	if err != nil {
		return empty, err
	}
	if h != nil {
		if err := os.Link(h.Name(), headers); err != nil {
			return empty, err
		}
	}
	if err := os.Link(dst.Name(), path); err != nil {
		if h != nil {
			//nolint:gosec // Roll back the new link made by this command.
			_ = os.Remove(headers)
		}
		return empty, err
	}
	return d, nil
}
