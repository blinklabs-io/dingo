//go:build windows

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

package mithril

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

func certifiedPrefixFileOwned(file *os.File, _ os.FileInfo) error {
	if file == nil {
		return errors.New("file handle is unavailable")
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(
		windows.Handle(file.Fd()), &info,
	); err != nil {
		return fmt.Errorf("reading file link count: %w", err)
	}
	if info.NumberOfLinks != 1 {
		return fmt.Errorf("file has %d links", info.NumberOfLinks)
	}
	security, err := windows.GetSecurityInfo(
		windows.Handle(file.Fd()),
		windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION,
	)
	if err != nil {
		return fmt.Errorf("reading file owner: %w", err)
	}
	owner, _, err := security.Owner()
	if err != nil {
		return fmt.Errorf("reading file owner SID: %w", err)
	}
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return fmt.Errorf("reading process owner SID: %w", err)
	}
	if owner == nil || user == nil || user.User.Sid == nil ||
		!owner.Equals(user.User.Sid) {
		return errors.New("file owner does not match process owner")
	}
	return nil
}
