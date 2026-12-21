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
	"encoding/json"
	"io"
	"os"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/blinklabs-io/dingo/ledger/stakeproof/continuous"
)

func link(args []string, compact bool) error {
	var start stakeproof.CompactReceipt
	var point any = &start.Point
	if compact {
		point = &start
	}
	if err := readJSON(args[0], point); err != nil {
		return err
	}
	var end stakeproof.Hash
	if err := end.UnmarshalText([]byte(args[2])); err != nil {
		return err
	}
	//nolint:gosec // The operator chooses the local block source.
	f, err := os.Open(args[1])
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = publish(
		args[3],
		"",
		func(w, _ io.Writer) (stakeproof.Distribution, error) {
			if compact {
				return stakeproof.Distribution{}, stakeproof.WriteCompactLink(
					context.Background(),
					w,
					f,
					start.CompactPoint,
					end,
				)
			}
			return stakeproof.Distribution{}, stakeproof.WriteLink(
				context.Background(),
				w,
				f,
				start.Point,
				end,
				true,
			)
		},
	)
	return err
}

func follow(args []string, out io.Writer) error {
	var tip, end stakeproof.Hash
	if err := tip.UnmarshalText([]byte(args[0])); err != nil {
		return err
	}
	if err := end.UnmarshalText([]byte(args[1])); err != nil {
		return err
	}
	var links []io.Reader
	for _, path := range args[2:] {
		//nolint:gosec // The operator chooses the proof paths.
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		links = append(links, f)
	}
	chain := stakeproof.NewShelleyChain(tip)
	_, marks, err := chain.Follow(context.Background(), end, links...)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(marks)
}

func verifyCompact(args []string) (stakeproof.Distribution, error) {
	var digest, end stakeproof.Hash
	var empty stakeproof.Distribution
	if err := digest.UnmarshalText([]byte(args[0])); err != nil {
		return empty, err
	}
	if err := end.UnmarshalText([]byte(args[2])); err != nil {
		return empty, err
	}
	//nolint:gosec // Local paths selected by the caller.
	checkpoint, err := os.Open(args[1])
	if err != nil {
		return empty, err
	}
	defer checkpoint.Close()
	//nolint:gosec // Local paths selected by the caller.
	evidence, err := os.Open(args[3])
	if err != nil {
		return empty, err
	}
	defer evidence.Close()
	return stakeproof.VerifyCompact(
		context.Background(),
		checkpoint,
		digest,
		end,
		evidence,
	)
}

func followCompact(args []string, out io.Writer) error {
	var digest, end stakeproof.Hash
	if err := digest.UnmarshalText([]byte(args[1])); err != nil {
		return err
	}
	if err := end.UnmarshalText([]byte(args[3])); err != nil {
		return err
	}
	var cfg *cardano.CardanoNodeConfig
	var err error
	if args[0] == "mainnet" {
		cfg, err = cardano.NewCardanoNodeConfigFromEmbedFS(
			cardano.EmbeddedConfigFS,
			cardano.EmbeddedConfigPath("mainnet"),
		)
	} else {
		cfg, err = cardano.NewCardanoNodeConfigFromFile(args[0])
	}
	if err != nil {
		return err
	}
	checkpoint, err := os.Open(args[2]) //nolint:gosec // Local checkpoint path.
	if err != nil {
		return err
	}
	defer checkpoint.Close()
	var links []io.Reader
	for _, path := range args[5:] {
		f, err := os.Open(path) //nolint:gosec // Local link paths.
		if err != nil {
			return err
		}
		defer f.Close()
		links = append(links, f)
	}
	var result continuous.Result
	_, err = publish(
		args[4],
		"",
		func(dst, _ io.Writer) (stakeproof.Distribution, error) {
			var e error
			result, e = continuous.Verify(
				context.Background(),
				cfg,
				checkpoint,
				digest,
				end,
				dst,
				links...)
			return stakeproof.Distribution{}, e
		},
	)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}
