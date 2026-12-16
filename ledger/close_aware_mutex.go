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

package ledger

import "sync"

// closeAwareMutex is a mutex whose wait can end when a channel closes,
// leaving nothing waiting for it. Its zero value is unlocked, as
// sync.Mutex's is.
type closeAwareMutex struct {
	once  sync.Once
	token chan struct{}
}

func (m *closeAwareMutex) init() {
	m.once.Do(func() {
		m.token = make(chan struct{}, 1)
		m.token <- struct{}{}
	})
}

// Lock waits for the mutex.
func (m *closeAwareMutex) Lock() {
	m.init()
	<-m.token
}

// TryLock takes the mutex if it is free and reports whether it did.
func (m *closeAwareMutex) TryLock() bool {
	m.init()
	select {
	case <-m.token:
		return true
	default:
		return false
	}
}

// LockUntil waits for the mutex until done closes, and reports whether it
// took it.
func (m *closeAwareMutex) LockUntil(done <-chan struct{}) bool {
	m.init()
	select {
	case <-m.token:
		return true
	case <-done:
		return false
	}
}

// Unlock releases the mutex. It panics if the mutex is not locked.
func (m *closeAwareMutex) Unlock() {
	m.init()
	select {
	case m.token <- struct{}{}:
	default:
		panic("ledger: unlock of an unlocked closeAwareMutex")
	}
}
