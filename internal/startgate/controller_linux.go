//go:build linux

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

package startgate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
)

// Controller owns both pipe pairs until Start transfers the child ends. It
// retains only the readiness reader and release writer afterward.
type Controller struct {
	mu sync.Mutex

	identity          identity
	readyReader       *os.File
	readyChild        *os.File
	releaseChild      *os.File
	releaseWriter     *os.File
	close             func(*os.File) error
	childClosed       bool
	ready             bool
	boundaryAttempted bool
	released          bool
	aborted           bool
}

// NewController allocates one uniquely identified gate.
func NewController() (*Controller, error) {
	return newController((*os.File).Close)
}

func newController(closeFile func(*os.File) error) (*Controller, error) {
	var nonce [nonceBytes]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	id, err := newIdentity(hex.EncodeToString(nonce[:]))
	if err != nil {
		return nil, err
	}
	readyReader, readyChild, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	releaseChild, releaseWriter, err := os.Pipe()
	if err != nil {
		return nil, errors.Join(
			err,
			readyReader.Close(),
			readyChild.Close(),
		)
	}
	return &Controller{
		identity:      id,
		readyReader:   readyReader,
		readyChild:    readyChild,
		releaseChild:  releaseChild,
		releaseWriter: releaseWriter,
		close:         closeFile,
	}, nil
}

// Argument returns the exact private argument bound to this controller.
func (c *Controller) Argument() string {
	return fmt.Sprintf(
		"%s=%d,%d,%s",
		argument,
		readyFD,
		releaseFD,
		c.identity.nonce,
	)
}

// ChildFiles returns the two descriptors in their required inherited order.
func (c *Controller) ChildFiles() []*os.File {
	c.mu.Lock()
	defer c.mu.Unlock()
	return []*os.File{c.readyChild, c.releaseChild}
}

// CloseChildFiles ends controller ownership after exec.Cmd.Start has copied
// the descriptors into the child.
func (c *Controller) CloseChildFiles() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.childClosed {
		return nil
	}
	c.childClosed = true
	err := errors.Join(
		c.closeOwned(&c.readyChild),
		c.closeOwned(&c.releaseChild),
	)
	return err
}

// AwaitReady proves that the exact child reached the gate before returning.
func (c *Controller) AwaitReady(ctx context.Context) error {
	c.mu.Lock()
	if !c.childClosed || c.ready || c.released || c.aborted {
		c.mu.Unlock()
		return errors.New("controller start gate is not awaiting readiness")
	}
	reader := c.readyReader
	c.mu.Unlock()

	cancelDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.Abort()
		close(cancelDone)
	})
	err := readFileExact(reader, c.identity.ready)
	if !stop() {
		<-cancelDone
	}
	if cause := context.Cause(ctx); cause != nil {
		return errors.Join(cause, c.Abort())
	}
	if err != nil {
		_ = c.Abort()
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.aborted {
		return errors.New("controller start gate was aborted")
	}
	c.ready = true
	return c.closeOwned(&c.readyReader)
}

// Release records the boundary, writes one exact release frame, and closes the
// pipe. The callback can run only once after readiness.
func (c *Controller) Release(recordBoundary func() error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.ready || c.boundaryAttempted || c.released || c.aborted {
		return errors.New("controller start gate cannot be released")
	}
	if recordBoundary == nil {
		return errors.New("controller start gate requires a boundary callback")
	}
	c.boundaryAttempted = true
	if err := recordBoundary(); err != nil {
		return fmt.Errorf("recording controller start-gate boundary: %w", err)
	}
	if err := writeAll(c.releaseWriter, c.identity.release); err != nil {
		c.aborted = true
		return errors.Join(err, c.closeOwned(&c.releaseWriter))
	}
	c.released = true
	return c.closeOwned(&c.releaseWriter)
}

// Abort closes every retained descriptor. A blocked child observes EOF and
// exits; repeated cleanup is harmless.
func (c *Controller) Abort() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.released || c.aborted {
		return nil
	}
	c.aborted = true
	c.childClosed = true
	return errors.Join(
		c.closeOwned(&c.readyReader),
		c.closeOwned(&c.readyChild),
		c.closeOwned(&c.releaseChild),
		c.closeOwned(&c.releaseWriter),
	)
}

func (c *Controller) closeOwned(file **os.File) error {
	if *file == nil {
		return nil
	}
	err := c.close(*file)
	*file = nil
	return err
}
