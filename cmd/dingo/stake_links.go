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
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/node"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/spf13/cobra"
)

func databaseFollowStakeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "follow-stake POINT.json END_HASH LINK...",
		Short: "Advance a private mainnet ledger copy using authenticated Conway links",
		Long: `Run on a private offline copy of the authenticated starting database.
The point must match that ledger. Authenticate the last boundary hash
independently of the link providers. The command advances the copy in place
and returns all derived mark distributions as JSON. A local failure can
leave a partial replay. Preserve the original until replay succeeds.`,
		Args: cobra.MinimumNArgs(3),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg := config.FromContext(cmd.Context())
			if cfg == nil {
				return errors.New("no config found in context")
			}
			var start stakeproof.Point
			var end stakeproof.Hash
			if err := end.UnmarshalText([]byte(args[1])); err != nil {
				return err
			}
			//nolint:gosec // Local checkpoint metadata.
			raw, err := os.ReadFile(args[0])
			if err != nil {
				return err
			}
			if err := json.Unmarshal(raw, &start); err != nil {
				return err
			}
			var links []io.Reader
			for _, path := range args[2:] {
				f, err := os.Open(path) //nolint:gosec // Local proof paths.
				if err != nil {
					return err
				}
				defer f.Close()
				links = append(links, f)
			}
			logger, _, _ := newLogger(
				cmd.ErrOrStderr(),
				cfg.Logging.Format,
				cfg.Logging.Level,
				globalFlags.debug,
			)
			marks, err := node.FollowStakeLinks(
				cmd.Context(),
				cfg,
				logger,
				start,
				end,
				links...)
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(marks)
		},
	}
}

func databaseExportStakeCommand() *cobra.Command {
	var continuous bool
	cmd := &cobra.Command{
		Use:   "export-stake CHECKPOINT",
		Short: "Export a compact checkpoint for verifying the next Conway mark",
		Long: `Run on an offline copy of a previously authenticated Conway database.
Write a new checkpoint file and print its point and digest as JSON.
Keep the digest independently of the file provider. The checkpoint contains
the live output and account projection plus the frozen reward inputs for
one boundary. With --continuous it also contains the reward rotation,
governance and pool state needed to follow further compact links.
Neither file can be used to start a node.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg := config.FromContext(cmd.Context())
			if cfg == nil {
				return errors.New("no config found in context")
			}
			logger, _, _ := newLogger(
				cmd.ErrOrStderr(),
				cfg.Logging.Format,
				cfg.Logging.Level,
				globalFlags.debug,
			)
			dst, err := os.CreateTemp(filepath.Dir(args[0]), ".stake-export-*")
			if err != nil {
				return err
			}
			defer os.Remove(dst.Name())
			export := node.ExportStakeCheckpoint
			if continuous {
				export = node.ExportStakeContinuation
			}
			receipt, err := export(
				cmd.Context(),
				cfg,
				logger,
				dst,
			)
			if err = errors.Join(err, dst.Close()); err != nil {
				return err
			}
			if err = os.Link(dst.Name(), args[0]); err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(receipt)
		},
	}
	cmd.Flags().
		BoolVar(&continuous, "continuous", false, "Export a checkpoint for continuous Conway stake verification")
	return cmd
}
