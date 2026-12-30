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
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestConfirmReadsEveryAnswerFromOneReader(t *testing.T) {
	t.Parallel()
	cmd := &cobra.Command{}
	cmd.SetIn(strings.NewReader("yes\nno\nyes\n"))
	cmd.SetOut(&strings.Builder{})
	in := bufio.NewReader(cmd.InOrStdin())

	for i, want := range []bool{true, false, true} {
		got, err := confirm(cmd, in, false, "Proceed?")
		require.NoError(t, err, "prompt %d", i)
		require.Equal(t, want, got, "prompt %d", i)
	}
	_, err := confirm(cmd, in, false, "Proceed?")
	require.ErrorContains(t, err, "no confirmation given")
}

func TestConfirmAbortsWhenTheCommandIsCancelled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmd := &cobra.Command{}
	cmd.SetContext(ctx)
	cmd.SetOut(&strings.Builder{})
	in := bufio.NewReader(strings.NewReader("y\n"))

	ok, err := confirm(cmd, in, false, "Proceed?")
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ok)
}
