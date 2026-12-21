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
	"fmt"
	"io"
	"os"

	"github.com/blinklabs-io/dingo/ledger/stakeproof"
)

const usage = `usage:
  stakeproof checkpoint STATE.json
  stakeproof prove STATE.json BLOCKS END_HASH PROOF
  stakeproof verify CHECKPOINT END_HASH PROOF
  stakeproof distribution ROOT DISTRIBUTION.json
  stakeproof member ROOT POOL_HEX OPENING.json

Obtain CHECKPOINT and END_HASH independently of the proof provider.
Use - for a JSON input on standard input`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func readJSON(path string, dst any) error {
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
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("trailing JSON input")
	}
	return nil
}

func run(args []string, out io.Writer) error {
	var end, expected stakeproof.Hash
	var d stakeproof.Distribution
	switch {
	case len(args) == 2 && args[0] == "checkpoint":
		var b stakeproof.Bootstrap
		if err := readJSON(args[1], &b); err != nil {
			return err
		}
		h, err := b.Checkpoint()
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, h)
		return err
	case len(args) == 5 && args[0] == "prove":
		var b stakeproof.Bootstrap
		if err := readJSON(args[1], &b); err != nil {
			return err
		}
		if err := end.UnmarshalText([]byte(args[3])); err != nil {
			return err
		}
		//nolint:gosec // Local paths are supplied by the CLI operator.
		src, err := os.Open(args[2])
		if err != nil {
			return err
		}
		defer src.Close()
		//nolint:gosec // Local paths are supplied by the CLI operator.
		proof, err := os.OpenFile(
			args[4],
			os.O_CREATE|os.O_EXCL|os.O_WRONLY,
			0o600,
		)
		if err != nil {
			return err
		}
		d, err = stakeproof.Generate(src, &b, end, proof)
		if err = errors.Join(err, proof.Close()); err != nil {
			//nolint:gosec // Local paths are supplied by the CLI operator.
			_ = os.Remove(args[4])
			return err
		}
	case len(args) == 4 && args[0] == "verify":
		if err := expected.UnmarshalText([]byte(args[1])); err != nil {
			return err
		}
		if err := end.UnmarshalText([]byte(args[2])); err != nil {
			return err
		}
		//nolint:gosec // Local paths are supplied by the CLI operator.
		src, err := os.Open(args[3])
		if err != nil {
			return err
		}
		defer src.Close()
		d, err = stakeproof.VerifyTransition(src, expected, end)
		if err != nil {
			return err
		}
	case len(args) == 3 && args[0] == "distribution":
		if err := expected.UnmarshalText([]byte(args[1])); err != nil {
			return err
		}
		if err := readJSON(args[2], &d); err != nil {
			return err
		}
		if err := d.Verify(expected); err != nil {
			return err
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
