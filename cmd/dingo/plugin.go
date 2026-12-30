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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/plugin/pluginstore"
	"github.com/spf13/cobra"
)

func pluginCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "plugin",
		Short: "Install and manage external plugins",
		Long: `Install, list, remove, verify and update external plugins.

Plugins are signed OCI artifacts. An install resolves the reference to a
digest, accepts it only if it was signed by a trusted identity (by default
Blink Labs' release workflow), shows the permissions it requests, and pins
the digest, file hashes and granted permissions in plugins.lock. The node
starts only plugins whose files on disk still match the lock.

The plugin directory, lock file and trust policy come from the pluginStore
configuration section.`,
	}
	cmd.AddCommand(
		pluginInstallCommand(),
		pluginListCommand(),
		pluginRemoveCommand(),
		pluginVerifyCommand(),
		pluginUpdateCommand(),
	)
	return cmd
}

func pluginManager(cmd *cobra.Command, platform string) (*pluginstore.Manager, error) {
	cfg := config.FromContext(cmd.Context())
	if cfg == nil {
		return nil, errors.New("no config found in context")
	}
	store := cfg.PluginStore
	policy := pluginstore.TrustPolicy{TrustedRoot: store.Trust.TrustedRoot}
	for _, id := range store.Trust.Identities {
		policy.Identities = append(policy.Identities, pluginstore.Identity{
			Issuer: id.Issuer, Subject: id.Subject,
		})
	}
	return &pluginstore.Manager{
		Store:    pluginstore.Store{Dir: store.DirOrDefault()},
		LockPath: store.LockPath(),
		Policy:   policy,
		Platform: platform,
	}, nil
}

func pluginInstallCommand() *cobra.Command {
	var yes bool
	var platform string
	cmd := &cobra.Command{
		Use:   "install <reference>",
		Short: "Install a plugin from an OCI registry",
		Example: "  dingo plugin install " +
			"ghcr.io/blinklabs-io/dingo-plugin-<name>:v0.1.0",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mgr, err := pluginManager(cmd, platform)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			in := bufio.NewReader(cmd.InOrStdin())
			c, err := mgr.Prepare(cmd.Context(), args[0])
			if err != nil {
				return fmt.Errorf("install %s: %w", args[0], err)
			}
			printCandidate(out, c)
			ok, err := confirm(cmd, in, yes, "Install and grant these permissions?")
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("install cancelled")
			}
			entry, err := mgr.Install(c, c.Declared())
			if err != nil {
				return err
			}
			fmt.Fprintf(
				out, "Installed %s %s (%s)\nPinned in %s\n",
				c.Manifest.Name, entry.Version, entry.Digest, mgr.LockPath,
			)
			return nil
		},
	}
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "grant the requested permissions without asking")
	cmd.Flags().StringVar(&platform, "platform", "", "os/arch to install (default: this host)")
	return cmd
}

func pluginListCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List installed plugins and whether they match the lock",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			mgr, err := pluginManager(cmd, "")
			if err != nil {
				return err
			}
			items, err := mgr.List()
			if err != nil {
				return err
			}
			if len(items) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "No plugins installed.")
				return nil
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "NAME\tVERSION\tDIGEST\tSTATE")
			for _, it := range items {
				state := string(it.State)
				if it.Detail != "" {
					state += ": " + it.Detail
				}
				fmt.Fprintf(
					tw, "%s\t%s\t%s\t%s\n",
					it.Name, it.Entry.Version, shortDigest(it.Entry.Digest), state,
				)
			}
			return tw.Flush()
		},
	}
}

func pluginRemoveCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "remove <name>",
		Short: "Remove an installed plugin and its lock entry",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mgr, err := pluginManager(cmd, "")
			if err != nil {
				return err
			}
			if err := mgr.Remove(args[0]); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Removed %s\n", args[0])
			return nil
		},
	}
}

func pluginVerifyCommand() *cobra.Command {
	var online bool
	cmd := &cobra.Command{
		Use:   "verify [name]",
		Short: "Check installed plugins against plugins.lock",
		Long: `Check that each plugin's files on disk match plugins.lock, which is what the
node checks at start. With --online, also fetch the locked digest from the
registry, verify its signature, and confirm the installed files are what the
signed release contains. Without a name, every locked plugin is checked.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mgr, err := pluginManager(cmd, "")
			if err != nil {
				return err
			}
			names := args
			if len(names) == 0 {
				lock, err := pluginstore.LoadLock(mgr.LockPath)
				if err != nil {
					return err
				}
				names = lock.Names()
			}
			var failed []error
			for _, name := range names {
				if err := mgr.Verify(cmd.Context(), name, online); err != nil {
					fmt.Fprintf(cmd.OutOrStdout(), "FAIL  %s: %v\n", name, err)
					failed = append(failed, fmt.Errorf("%s: %w", name, err))
					continue
				}
				fmt.Fprintf(cmd.OutOrStdout(), "ok    %s\n", name)
			}
			if len(failed) > 0 {
				return fmt.Errorf("%d plugin(s) failed verification", len(failed))
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&online, "online", false, "also verify the signed release in the registry")
	return cmd
}

func pluginUpdateCommand() *cobra.Command {
	var yes bool
	var to string
	cmd := &cobra.Command{
		Use:   "update [name]",
		Short: "Update plugins to their newest signed release",
		Long: `Update a plugin to the highest vX.Y.Z release in its repository, or to the
release named by --to. The new release must be signed by a trusted identity.
An update that asks for permissions beyond what was granted is shown and needs
approval again. Without a name, every locked plugin is updated.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			mgr, err := pluginManager(cmd, "")
			if err != nil {
				return err
			}
			names := args
			if len(names) == 0 {
				lock, err := pluginstore.LoadLock(mgr.LockPath)
				if err != nil {
					return err
				}
				names = lock.Names()
				if to != "" {
					return errors.New("--to needs a plugin name")
				}
			}
			out := cmd.OutOrStdout()
			// One reader for every prompt: a second reader would lose the
			// answers the first one had already buffered.
			in := bufio.NewReader(cmd.InOrStdin())
			var failed []error
			for _, name := range names {
				if err := updateOne(cmd, in, mgr, name, to, yes); err != nil {
					fmt.Fprintf(out, "FAIL  %s: %v\n", name, err)
					failed = append(failed, err)
				}
			}
			if len(failed) > 0 {
				return fmt.Errorf("%d plugin(s) failed to update", len(failed))
			}
			return nil
		},
	}
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "approve wider permissions without asking")
	cmd.Flags().StringVar(&to, "to", "", "release tag to update to (default: newest vX.Y.Z)")
	return cmd
}

func updateOne(
	cmd *cobra.Command, in *bufio.Reader, mgr *pluginstore.Manager,
	name, tag string, yes bool,
) error {
	out := cmd.OutOrStdout()
	up, err := mgr.CheckUpdate(cmd.Context(), name, tag)
	if err != nil {
		return err
	}
	if !up.Newer {
		fmt.Fprintf(out, "ok    %s is up to date (%s)\n", name, up.Current.Version)
		return nil
	}
	// A release that is not wider is already within the earlier grant, so its
	// own declaration is the grant; reusing the old grant would fail when the
	// release asks for less.
	granted := up.Candidate.Declared()
	if up.Wider {
		fmt.Fprintf(out, "%s %s asks for more than was granted:\n", name, up.Candidate.Manifest.Version)
		printCandidate(out, up.Candidate)
		ok, err := confirm(cmd, in, yes, "Grant these permissions?")
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("update cancelled")
		}
	}
	entry, err := mgr.Install(up.Candidate, granted)
	if err != nil {
		return err
	}
	fmt.Fprintf(
		out, "ok    %s %s -> %s (%s)\n",
		name, up.Current.Version, entry.Version, shortDigest(entry.Digest),
	)
	return nil
}

func printCandidate(out io.Writer, c *pluginstore.Candidate) {
	m := c.Manifest
	fmt.Fprintf(out, "Plugin:       %s %s\n", m.Name, m.Version)
	fmt.Fprintf(out, "Source:       %s\n", c.Repository)
	fmt.Fprintf(out, "Digest:       %s\n", c.Digest)
	fmt.Fprintf(out, "Signed by:    %s\n", c.Signer)
	fmt.Fprintf(out, "Platform:     %s (%d bytes)\n", c.Platform, c.BinarySize())
	caps := make([]string, 0, len(m.Capabilities))
	for _, cp := range m.Capabilities {
		caps = append(caps, cp.Name+"/"+cp.Version)
	}
	fmt.Fprintf(out, "Capabilities: %s\n", orNone(strings.Join(caps, ", ")))
	fmt.Fprintf(out, "Host services: %s\n", orNone(strings.Join(m.HostServices, ", ")))
	fmt.Fprintln(out, "Requested permissions:")
	lines := describePermissions(c.Declared())
	if len(lines) == 0 {
		lines = []string{"none beyond its own data directory"}
	}
	for _, l := range lines {
		fmt.Fprintf(out, "  - %s\n", l)
	}
}

func describePermissions(p plugin.Permissions) []string {
	var out []string
	add := func(label string, items []string) {
		if len(items) > 0 {
			out = append(out, label+": "+strings.Join(slices.Clone(items), ", "))
		}
	}
	add("read files", p.FilesystemRead)
	add("write files", p.FilesystemWrite)
	add("connect to", p.NetworkConnect)
	add("listen on", p.NetworkListen)
	add("run", p.Exec)
	if p.MaxMemoryBytes > 0 {
		out = append(out, fmt.Sprintf("memory limit: %d bytes", p.MaxMemoryBytes))
	}
	if p.MaxOpenFiles > 0 {
		out = append(out, fmt.Sprintf("open files limit: %d", p.MaxOpenFiles))
	}
	return out
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

func shortDigest(d string) string {
	d = strings.TrimPrefix(d, "sha256:")
	if len(d) > 12 {
		return d[:12]
	}
	return d
}

// confirm asks a yes/no question on the command's input. Without --yes and
// without an answer to read, it refuses rather than assume consent.
func confirm(
	cmd *cobra.Command, in *bufio.Reader, yes bool, question string,
) (bool, error) {
	if yes {
		return true, nil
	}
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	fmt.Fprintf(cmd.OutOrStdout(), "%s [y/N] ", question)
	type answer struct {
		line string
		err  error
	}
	read := make(chan answer, 1)
	go func() {
		line, err := in.ReadString('\n')
		read <- answer{line, err}
	}()
	var a answer
	select {
	case a = <-read:
	case <-ctx.Done():
		fmt.Fprintln(cmd.OutOrStdout())
		return false, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	line, err := a.line, a.err
	if err != nil && line == "" {
		fmt.Fprintln(cmd.OutOrStdout())
		return false, errors.New("no confirmation given; rerun with --yes to approve non-interactively")
	}
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "y", "yes":
		return true, nil
	}
	return false, nil
}
