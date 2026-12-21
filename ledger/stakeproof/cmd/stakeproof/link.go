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

	"github.com/blinklabs-io/dingo/ledger/stakeproof"
)

func link(args []string) error {
	var start stakeproof.Point
	if err := readJSON(args[0], &start); err != nil {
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
			return stakeproof.Distribution{}, stakeproof.WriteLink(
				context.Background(),
				w,
				f,
				start,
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
