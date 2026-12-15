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

package kesagent

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestClient_CloseInterruptsBlockedAwaitPushedKey proves Close can interrupt
// a goroutine parked in AwaitPushedKey's unbounded idle-between-pushes read
// -- the state Run's background loop spends nearly all its time in during
// normal serve-key operation -- rather than deadlocking behind it. A
// bounded-timeout select is the failure detector, not the pass condition:
// the test still passes only once both Close and the interrupted
// AwaitPushedKey actually return.
func TestClient_CloseInterruptsBlockedAwaitPushedKey(t *testing.T) {
	t.Parallel()

	ln, sockPath := listenUnix(t)
	helloSent := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeServeKey)
		close(helloSent)
		// Never sends a KeyPush: the client's AwaitPushedKey blocks in its
		// idle wait for one, with no read deadline (ctx below carries none).
		buf := make([]byte, 1)
		_, _ = conn.Read(buf)
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)

	awaitDone := make(chan error, 1)
	go func() {
		_, err := c.AwaitPushedKey(context.Background())
		awaitDone <- err
	}()

	select {
	case <-helloSent:
	case <-time.After(5 * time.Second):
		t.Fatal("fake agent never completed the handshake")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()

	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal(
			"Close did not return: it deadlocked behind AwaitPushedKey's blocked read",
		)
	}

	select {
	case err := <-awaitDone:
		require.Error(
			t,
			err,
			"an interrupted AwaitPushedKey must return an error, not hang or silently succeed",
		)
	case <-time.After(5 * time.Second):
		t.Fatal("AwaitPushedKey did not return after Close")
	}
}

// TestClient_RunRecoversAfterTransientFailures proves Run survives a
// connection that closes before completing the handshake (an agent restart
// or a transient failure) and keeps retrying until a push actually installs,
// rather than giving up after the first failure. It blocks on the installed
// event rather than sleeping, and uses an overall context timeout only as a
// safety net against a genuine hang, not as the pass/fail measurement.
func TestClient_RunRecoversAfterTransientFailures(t *testing.T) {
	t.Parallel()

	skeyData, vkey, opCertCBOR := testKESMaterial(t)
	ln, sockPath := listenUnix(t)

	const failuresBeforeSuccess = 2
	var accepts atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			n := accepts.Add(1)
			if n <= failuresBeforeSuccess {
				_ = conn.Close() // closes before any Hello: a handshake failure
				continue
			}
			sendHello(t, conn, ModeServeKey)
			_ = writeFrame(conn, MaxKeyPushFrameLen, KeyPush{
				Type:       "key_push",
				Period:     0,
				Depth:      kes.CardanoKesDepth,
				KESSignKey: skeyData,
				KESVKey:    vkey,
				OpCert:     opCertCBOR,
			})
			return
		}
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	// The install callback owns the pushed key only for the duration of the
	// call -- Run wipes it on return -- so the assertion is made against a
	// copy taken inside that window, not against the caller's slice
	// afterward.
	installed := make(chan []byte, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	runErr := make(chan error, 1)
	go func() {
		runErr <- c.Run(ctx, func(pk PushedKey) error {
			installed <- append([]byte(nil), pk.KESSKeyData...)
			return errors.New("stop Run after the first successful install")
		})
	}()

	select {
	case installedKey := <-installed:
		require.Equal(t, skeyData, installedKey)
	case <-time.After(10 * time.Second):
		t.Fatal(
			"Run did not recover and install a key after transient failures",
		)
	}
	cancel()
	testutil.RequireReceive(t, runErr, testutil.AsyncWait, "Run must return after cancel")
	require.GreaterOrEqual(t, int(accepts.Load()), failuresBeforeSuccess+1)
}

// TestClient_ConnectBackoffBoundsDialAttempts proves a repeatedly failing
// handshake is throttled rather than hot-looping: an agent that accepts and
// immediately closes (never completing Hello) should receive only a handful
// of connection attempts in a bounded window, not thousands. The assertion
// is a generous upper bound on a count, not a timing measurement -- it gets
// safer under a loaded machine (fewer attempts fit in the window), not
// flakier.
func TestClient_ConnectBackoffBoundsDialAttempts(t *testing.T) {
	t.Parallel()

	ln, sockPath := listenUnix(t)
	var accepts atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			_ = conn.Close()
		}
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		1200*time.Millisecond,
	)
	defer cancel()
	_ = c.Run(ctx, func(PushedKey) error { return nil })

	// minReconnectBackoff=250ms doubling means attempts land at ~0, 250,
	// 750, 1750ms -- roughly 3 attempts fit in a 1200ms window with room to
	// spare; a broken backoff (no throttling at all) would produce orders of
	// magnitude more in the same window.
	require.LessOrEqual(t, int(accepts.Load()), 10)
	require.GreaterOrEqual(t, int(accepts.Load()), 1)
}

// TestClient_StalledFrameBodyDoesNotParkTheSubscriber covers the half of a
// frame read that an idle-tolerant subscriber must still bound. Waiting for a
// length header is legitimately unbounded -- a serve-key agent with nothing to
// say sends nothing -- but once a peer has declared a length, a body that
// never arrives has to end the read. Without the bound the subscription loop
// parks forever on a peer that announces a frame and then stops: no push, no
// reconnect, no log, and a producer that keeps forging on its current key
// until the first rotation it never received expires the operational
// certificate.
//
// The peer here sends a valid Hello, then a well-formed length header for a
// frame it never sends. FrameBodyTimeout is shortened so the assertion is
// about the bound applying at all, not about its production value; the outer
// select is a hang detector an order of magnitude larger, so a regression
// fails this test in seconds instead of hanging CI until the suite timeout.
func TestClient_StalledFrameBodyDoesNotParkTheSubscriber(t *testing.T) {
	t.Parallel()

	const bodyTimeout = 250 * time.Millisecond

	ln, sockPath := listenUnix(t)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeServeKey)
		// A length header for a body that never follows.
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], 512)
		if _, err := conn.Write(hdr[:]); err != nil {
			return
		}
		// Hold the connection open: the peer is stalled, not gone, so a
		// plain EOF cannot be what ends the client's read.
		buf := make([]byte, 1)
		_, _ = conn.Read(buf)
	}()

	c, err := NewClient(Config{
		SocketPath:       sockPath,
		Mode:             ModeServeKey,
		FrameBodyTimeout: bodyTimeout,
	})
	require.NoError(t, err)
	defer c.Close()

	// context.Background, not a timeout: a ctx deadline would bound the read
	// on its own and prove nothing about FrameBodyTimeout.
	done := make(chan error, 1)
	go func() {
		_, awaitErr := c.AwaitPushedKey(context.Background())
		done <- awaitErr
	}()

	select {
	case awaitErr := <-done:
		require.ErrorIs(t, awaitErr, errFrameBodyStalled)
	case <-time.After(30 * bodyTimeout):
		t.Fatal(
			"AwaitPushedKey parked on a declared frame body that never arrived",
		)
	}
}

// TestClient_HeaderWaitIsNotBoundedByFrameBodyTimeout is the control for the
// test above: the bound must apply to a declared body, and must not turn an
// idle subscriber -- an agent holding a connection open with nothing to push
// -- into a reconnect loop. Without this, "bound the read" could be satisfied
// by a deadline on the header too, which would tear down a healthy connection
// every FrameBodyTimeout.
func TestClient_HeaderWaitIsNotBoundedByFrameBodyTimeout(t *testing.T) {
	t.Parallel()

	const bodyTimeout = 100 * time.Millisecond

	ln, sockPath := listenUnix(t)
	pushNow := make(chan struct{})
	skeyData, vkey, opCertCBOR := testKESMaterial(t)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeServeKey)
		<-pushNow
		_ = writeFrame(conn, MaxKeyPushFrameLen, KeyPush{
			Type:       "key_push",
			Period:     0,
			Depth:      kes.CardanoKesDepth,
			KESSignKey: skeyData,
			KESVKey:    vkey,
			OpCert:     opCertCBOR,
		})
		buf := make([]byte, 1)
		_, _ = conn.Read(buf)
	}()

	c, err := NewClient(Config{
		SocketPath:       sockPath,
		Mode:             ModeServeKey,
		FrameBodyTimeout: bodyTimeout,
	})
	require.NoError(t, err)
	defer c.Close()

	done := make(chan error, 1)
	go func() {
		_, awaitErr := c.AwaitPushedKey(context.Background())
		done <- awaitErr
	}()

	// Idle well past FrameBodyTimeout with no header in flight, then push.
	select {
	case awaitErr := <-done:
		t.Fatalf("idle subscriber was torn down before any push: %v", awaitErr)
	case <-time.After(5 * bodyTimeout):
	}
	close(pushNow)

	select {
	case awaitErr := <-done:
		require.NoError(t, awaitErr)
	case <-time.After(10 * time.Second):
		t.Fatal("push after an idle period was never delivered")
	}
}

// TestClient_InstalledKeyMaterialIsWipedAfterInstall pins the ownership window
// for pushed KES signing key material: the install callback may use it for the
// duration of the call and no longer, because Run zeroes the client's copy as
// soon as the callback returns. ledger/forging copies the bytes it keeps, so
// nothing downstream depends on the copy surviving.
//
// The callback retains the slice header rather than a copy, so the assertion
// reads the same backing array the client wiped.
func TestClient_InstalledKeyMaterialIsWipedAfterInstall(t *testing.T) {
	t.Parallel()

	skeyData, vkey, opCertCBOR := testKESMaterial(t)
	ln, sockPath := listenUnix(t)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeServeKey)
		_ = writeFrame(conn, MaxKeyPushFrameLen, KeyPush{
			Type:       "key_push",
			Period:     0,
			Depth:      kes.CardanoKesDepth,
			KESSignKey: skeyData,
			KESVKey:    vkey,
			OpCert:     opCertCBOR,
		})
		buf := make([]byte, 1)
		_, _ = conn.Read(buf)
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	retained := make(chan []byte, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	runErr := make(chan error, 1)
	go func() {
		runErr <- c.Run(ctx, func(pk PushedKey) error {
			// Inside the window the material must be the real key.
			require.Equal(t, skeyData, pk.KESSKeyData)
			retained <- pk.KESSKeyData
			return errors.New("stop after the first install")
		})
	}()

	var installedKey []byte
	select {
	case installedKey = <-retained:
	case <-time.After(10 * time.Second):
		t.Fatal("no key was installed")
	}
	cancel()
	testutil.RequireReceive(t, runErr, testutil.AsyncWait, "Run must return after cancel")

	require.NotEmpty(t, installedKey)
	require.Equal(
		t,
		make([]byte, len(installedKey)),
		installedKey,
		"the client's copy of the pushed KES signing key must be zeroed once the install returns",
	)
}

// TestValidateKeyPushWipesItsInputKeyMaterial pins the same ownership rule one
// level down: validateKeyPush decodes a frame the caller discards and makes an
// evolvable probe copy of the signing key, and neither may outlive the call.
func TestValidateKeyPushWipesItsInputKeyMaterial(t *testing.T) {
	t.Parallel()

	skeyData, vkey, opCertCBOR := testKESMaterial(t)
	push := KeyPush{
		Type:       "key_push",
		Period:     0,
		Depth:      kes.CardanoKesDepth,
		KESSignKey: append([]byte(nil), skeyData...),
		KESVKey:    vkey,
		OpCert:     opCertCBOR,
	}
	retained := push.KESSignKey

	pk, err := validateKeyPush(push)
	require.NoError(t, err)
	require.Equal(t, skeyData, pk.KESSKeyData, "the validated copy survives")
	require.Equal(
		t,
		make([]byte, len(retained)),
		retained,
		"the decoded frame's own copy of the signing key must be zeroed",
	)
}

// TestClient_ServeKeyBackoffSurvivesAReconnect is the defect a Hello-time
// backoff reset produced: an agent whose key pushes the node cannot install
// reconnects successfully every time, so clearing the backoff on a completed
// handshake restarted the throttle at minReconnectBackoff after every
// failure. The reconnect interval then stayed flat for as long as the agent
// kept serving unusable material, which is exactly the case the throttle
// exists for.
//
// Asserted on the backoff itself rather than on an attempt count in a window:
// the difference between a flat and a doubling interval is one attempt over
// the first second, and a count would be measuring the scheduler.
func TestClient_ServeKeyBackoffSurvivesAReconnect(t *testing.T) {
	t.Parallel()

	skeyData, vkey, opCertCBOR := testKESMaterial(t)
	ln, sockPath := listenUnix(t)

	// Every connection gets a valid Hello and one valid push, so nothing the
	// client sees on the wire is a failure: only the install is.
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				sendHello(t, conn, ModeServeKey)
				_ = writeFrame(conn, MaxKeyPushFrameLen, KeyPush{
					Type:       "key_push",
					Period:     0,
					Depth:      kes.CardanoKesDepth,
					KESSignKey: skeyData,
					KESVKey:    vkey,
					OpCert:     opCertCBOR,
				})
				// Hold the connection open so the client's next read is the
				// idle wait, and the only thing that ends it is the client's
				// own invalidation after the failed install.
				_, _ = conn.Read(make([]byte, 1))
			}(conn)
		}
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const failuresWanted = 2
	var failures atomic.Int32
	runErr := make(chan error, 1)
	go func() {
		runErr <- c.Run(ctx, func(PushedKey) error {
			if failures.Add(1) >= failuresWanted {
				cancel()
			}
			return errors.New("install rejected by the node")
		})
	}()

	select {
	case <-runErr:
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not reach the second failed install")
	}
	require.GreaterOrEqual(t, int(failures.Load()), failuresWanted)
	require.Greater(
		t, c.currentBackoff(), minReconnectBackoff,
		"a second failed install must extend the reconnect backoff, "+
			"not restart it at the minimum",
	)
}

// TestClient_SignFailuresAreThrottled covers the sign-mode half of the same
// property. Every Sign failure path tears the connection down, so the next
// call redials; without recording those failures nothing throttled a
// misbehaving sign agent at all, and a forging node retried it at full speed
// on every leader slot.
//
// The success case is asserted in the same test because the two are one
// contract: the backoff has to grow on failure and clear on a verified
// signature, and a reset that never happens is as wrong as one that happens
// too early.
func TestClient_SignFailuresAreThrottled(t *testing.T) {
	t.Parallel()

	skeyData, vkey, _ := testKESMaterial(t)
	ln, sockPath := listenUnix(t)

	// Two connections answered with a signature over the wrong message --
	// well-formed, correctly typed, right period, and cryptographically
	// invalid -- then one answered correctly.
	var served atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				sendHello(t, conn, ModeSign)
				var req SignRequest
				if err := readFrame(conn, MaxSignFrameLen, &req); err != nil {
					return
				}
				message := req.Message
				if served.Add(1) <= 2 {
					message = []byte("not the requested message")
				}
				sk := &kes.SecretKey{
					Depth:  kes.CardanoKesDepth,
					Period: req.Period,
					Data:   append([]byte(nil), skeyData...),
				}
				sig, err := kes.Sign(sk, req.Period, message)
				if err != nil {
					return
				}
				_ = writeFrame(conn, MaxSignFrameLen, SignResponse{
					Type:      "sign_response",
					Period:    req.Period,
					Signature: sig,
				})
			}(conn)
		}
	}()

	c, err := NewClient(Config{
		SocketPath: sockPath,
		Mode:       ModeSign,
		KESVKey:    vkey,
		// Only a failure bound: every exchange here completes or fails on
		// the agent's answer.
		SignTimeout: testutil.AsyncWait,
	})
	require.NoError(t, err)
	defer c.Close()
	// The throttle reads this clock, so the test moves it past each backoff
	// instead of waiting the backoff out.
	var clockMu sync.Mutex
	clock := time.Now()
	c.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return clock
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		clock = clock.Add(d)
	}

	message := []byte("header-bytes")
	_, err = c.Sign(0, message)
	require.Error(t, err)
	first := c.currentBackoff()

	// Until the backoff has passed, a sign is refused without reaching the
	// agent.
	_, err = c.Sign(0, message)
	require.ErrorContains(t, err, "reconnect backoff active")
	require.Equal(t, int32(1), served.Load(), "throttled sign reached the agent")
	require.Equal(t, first, c.currentBackoff(), "a refused sign is not a failure")

	advance(first)
	_, err = c.Sign(0, message)
	require.Error(t, err)
	second := c.currentBackoff()
	require.Greater(
		t, second, first,
		"a second failed sign must extend the reconnect backoff",
	)

	advance(second)
	sig, err := c.Sign(0, message)
	require.NoError(t, err)
	require.True(t, kes.VerifySignedKES(vkey, 0, message, sig))
	c.mu.Lock()
	backoff := c.backoff
	c.mu.Unlock()
	require.Zero(
		t, backoff,
		"a verified signature must clear the backoff its failures accumulated",
	)
}

func TestClient_ServeKeyAwaitPushedKeyValidatesAndReturns(t *testing.T) {
	t.Parallel()

	skeyData, vkey, opCertCBOR := testKESMaterial(t)
	ln, sockPath := listenUnix(t)

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeServeKey)
		_ = writeFrame(conn, MaxKeyPushFrameLen, KeyPush{
			Type:       "key_push",
			Period:     0,
			Depth:      kes.CardanoKesDepth,
			KESSignKey: skeyData,
			KESVKey:    vkey,
			OpCert:     opCertCBOR,
		})
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pk, err := c.AwaitPushedKey(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(0), pk.AbsolutePeriod)
	require.Equal(t, skeyData, pk.KESSKeyData)
	require.Equal(t, vkey, pk.KESVKey)
	require.Equal(t, uint64(0), pk.OpCert.KESPeriod)

	testutil.RequireReceive(t, serverDone, testutil.AsyncWait, "fake agent exit")
}

func TestClient_ServeKeyRejectsCorruptedPush(t *testing.T) {
	t.Parallel()

	skeyData, vkey, opCertCBOR := testKESMaterial(t)
	corrupted := append([]byte(nil), skeyData...)
	corrupted[0] ^= 0xFF
	ln, sockPath := listenUnix(t)

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeServeKey)
		_ = writeFrame(conn, MaxKeyPushFrameLen, KeyPush{
			Type:       "key_push",
			Period:     0,
			Depth:      kes.CardanoKesDepth,
			KESSignKey: corrupted,
			KESVKey:    vkey,
			OpCert:     opCertCBOR,
		})
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.AwaitPushedKey(ctx)
	require.ErrorContains(
		t,
		err,
		"does not match its own pushed verification key",
	)
}

func TestClient_RejectsWrongProtocol(t *testing.T) {
	t.Parallel()

	ln, sockPath := listenUnix(t)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = writeFrame(
			conn,
			MaxHelloFrameLen,
			Hello{Protocol: "not-bursa/1", Mode: ModeServeKey},
		)
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.AwaitPushedKey(ctx)
	require.ErrorIs(t, err, ErrWrongProtocol)
}

func TestClient_RejectsWrongMode(t *testing.T) {
	t.Parallel()

	ln, sockPath := listenUnix(t)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(
			t,
			conn,
			ModeSign,
		) // server reports sign, client wants serve-key
	}()

	c, err := NewClient(Config{SocketPath: sockPath, Mode: ModeServeKey})
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.AwaitPushedKey(ctx)
	require.ErrorIs(t, err, ErrWrongMode)
}

// TestClient_HelloTimeoutBounded proves the initial handshake stops at
// HelloTimeout on an agent that accepts but never sends anything. The fake
// agent holds the connection open until the test releases it after the call
// has returned, so the call cannot have ended because the peer closed.
func TestClient_HelloTimeoutBounded(t *testing.T) {
	t.Parallel()

	ln, sockPath := listenUnix(t)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAgent := func() { releaseOnce.Do(func() { close(release) }) }
	accepted := make(chan struct{})
	agentDone := make(chan struct{})
	go func() {
		defer close(agentDone)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		close(accepted)
		<-release
	}()

	c, err := NewClient(Config{
		SocketPath:   sockPath,
		Mode:         ModeServeKey,
		HelloTimeout: 200 * time.Millisecond,
	})
	require.NoError(t, err)
	defer c.Close()
	defer releaseAgent()

	ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
	defer cancel()

	result := make(chan error, 1)
	go func() {
		_, err := c.AwaitPushedKey(ctx)
		result <- err
	}()
	err = testutil.RequireReceive(
		t,
		result,
		testutil.AsyncWait,
		"AwaitPushedKey must return at HelloTimeout",
	)
	require.Error(t, err)
	require.NoError(t, ctx.Err(), "call must end on HelloTimeout, not the caller context")
	testutil.RequireReceive(t, accepted, testutil.AsyncWait, "agent accept")
	select {
	case <-agentDone:
		t.Fatal("agent closed the connection before the call returned")
	default:
	}
	releaseAgent()
	testutil.RequireReceive(t, agentDone, testutil.AsyncWait, "agent exit")
}

func TestClient_SignHappyPath(t *testing.T) {
	t.Parallel()

	skeyData, vkey, _ := testKESMaterial(t)
	ln, sockPath := listenUnix(t)

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeSign)
		var req SignRequest
		if err := readFrame(conn, MaxSignFrameLen, &req); err != nil {
			return
		}
		sk := &kes.SecretKey{
			Depth:  kes.CardanoKesDepth,
			Period: req.Period, // opcert KESPeriod is 0, so relative == absolute
			Data:   append([]byte(nil), skeyData...),
		}
		sig, err := kes.Sign(sk, req.Period, req.Message)
		if err != nil {
			return
		}
		_ = writeFrame(conn, MaxSignFrameLen, SignResponse{
			Type:      "sign_response",
			Period:    req.Period,
			Signature: sig,
		})
	}()

	c, err := NewClient(Config{
		SocketPath: sockPath,
		Mode:       ModeSign,
		KESVKey:    vkey,
	})
	require.NoError(t, err)
	defer c.Close()

	sig, err := c.Sign(0, []byte("header-bytes"))
	require.NoError(t, err)
	require.True(t, kes.VerifySignedKES(vkey, 0, []byte("header-bytes"), sig))
}

func TestClient_SignRejectsMismatchedResponsePeriod(t *testing.T) {
	t.Parallel()

	_, vkey, _ := testKESMaterial(t)
	ln, sockPath := listenUnix(t)

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeSign)
		var req SignRequest
		if err := readFrame(conn, MaxSignFrameLen, &req); err != nil {
			return
		}
		_ = writeFrame(conn, MaxSignFrameLen, SignResponse{
			Type:      "sign_response",
			Period:    req.Period + 1, // wrong period echoed back
			Signature: make([]byte, kes.CardanoKesSignatureSize),
		})
	}()

	c, err := NewClient(
		Config{SocketPath: sockPath, Mode: ModeSign, KESVKey: vkey},
	)
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Sign(0, []byte("header-bytes"))
	require.ErrorContains(t, err, "does not match requested period")
}

func TestClient_SignRejectsInvalidSignature(t *testing.T) {
	t.Parallel()

	_, vkey, _ := testKESMaterial(t)
	ln, sockPath := listenUnix(t)

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeSign)
		var req SignRequest
		if err := readFrame(conn, MaxSignFrameLen, &req); err != nil {
			return
		}
		garbage := make([]byte, kes.CardanoKesSignatureSize)
		garbage[0] = 0x42
		_ = writeFrame(conn, MaxSignFrameLen, SignResponse{
			Type:      "sign_response",
			Period:    req.Period,
			Signature: garbage,
		})
	}()

	c, err := NewClient(
		Config{SocketPath: sockPath, Mode: ModeSign, KESVKey: vkey},
	)
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Sign(0, []byte("header-bytes"))
	require.ErrorContains(t, err, "failed KES signature verification")
}

func TestClient_SharedSignerAlreadySignedIsNotASignFailure(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name             string
		shared           bool
		refusal          string
		wantSharedMarker bool
		wantFailures     float64
	}{
		{
			name:             "shared signer already signed",
			shared:           true,
			refusal:          "kesagent: a different header was already signed for this slot",
			wantSharedMarker: true,
		},
		{
			name:             "unshared signer already signed",
			refusal:          "kesagent: a different header was already signed for this slot",
			wantSharedMarker: true,
			wantFailures:     1,
		},
		{
			name:         "shared signer other refusal",
			shared:       true,
			refusal:      "kesagent: header slot below the last signed slot refused",
			wantFailures: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, vkey, _ := testKESMaterial(t)
			ln, sockPath := listenUnix(t)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				sendHello(t, conn, ModeSign)
				var req SignRequest
				if err := readFrame(conn, MaxSignFrameLen, &req); err != nil {
					return
				}
				_ = writeFrame(conn, MaxSignFrameLen, SignResponse{
					Type:   "sign_response",
					Period: req.Period,
					Error:  tc.refusal,
				})
			}()

			metrics := NewMetrics(prometheus.NewRegistry())
			client, err := NewClient(Config{
				SocketPath:   sockPath,
				Mode:         ModeSign,
				KESVKey:      vkey,
				SharedSigner: tc.shared,
				Metrics:      metrics,
			})
			require.NoError(t, err)
			defer client.Close()

			_, err = client.Sign(0, []byte("header-bytes"))
			require.ErrorIs(t, err, ErrAgentRefused)
			require.Equal(t, tc.wantSharedMarker,
				isSharedKESSlotAlreadySigned(err))
			require.Equal(t, tc.wantFailures,
				promtestutil.ToFloat64(metrics.signFailures))
			require.Equal(t, tc.wantFailures,
				promtestutil.ToFloat64(metrics.reconnectFailures))
		})
	}
}

// TestClient_SignTimeoutBounded proves a sign-mode round trip stops at
// SignTimeout even when the agent never responds. The fake agent sends its
// hello and never answers: it holds the connection open until the test
// releases it after Sign has returned, so Sign cannot have ended because the
// peer responded or closed; the only remaining way out is its own deadline.
func TestClient_SignTimeoutBounded(t *testing.T) {
	t.Parallel()

	_, vkey, _ := testKESMaterial(t)
	ln, sockPath := listenUnix(t)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAgent := func() { releaseOnce.Do(func() { close(release) }) }
	agentDone := make(chan struct{})
	go func() {
		defer close(agentDone)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeSign)
		<-release
	}()

	c, err := NewClient(Config{
		SocketPath:  sockPath,
		Mode:        ModeSign,
		KESVKey:     vkey,
		SignTimeout: 200 * time.Millisecond,
	})
	require.NoError(t, err)
	defer c.Close()
	defer releaseAgent()

	result := make(chan error, 1)
	go func() {
		_, err := c.Sign(0, []byte("header-bytes"))
		result <- err
	}()
	err = testutil.RequireReceive(
		t,
		result,
		testutil.AsyncWait,
		"Sign must return at SignTimeout while the agent stays silent",
	)
	require.Error(t, err)
	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout(), "Sign ended with %v, not a deadline", err)
	select {
	case <-agentDone:
		t.Fatal("agent closed the connection before Sign returned")
	default:
	}
	releaseAgent()
	testutil.RequireReceive(t, agentDone, testutil.AsyncWait, "agent exit")
}

func TestClientCheckReadyDetectsUnavailableAgentWithoutSigning(t *testing.T) {
	t.Parallel()
	ln, sockPath := listenUnix(t)
	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		sendHello(t, conn, ModeSign)
		var b [1]byte
		_, err = conn.Read(b[:])
		done <- err
	}()
	client, err := NewClient(
		Config{SocketPath: sockPath, Mode: ModeSign, KESVKey: make([]byte, 32)},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.CheckReady())
	select {
	case err := <-done:
		require.ErrorIs(t, err, io.EOF)
	case <-time.After(5 * time.Second):
		t.Fatal("probe connection did not close")
	}
	require.NoError(t, ln.Close())
	require.Error(t, client.CheckReady())
	require.NoError(t, client.Close())
	require.ErrorIs(t, client.CheckReady(), ErrClosed)
}

// TestClient_SignConnectFailureCountsAsSignFailure pins the sign failure
// metric to every failed Sign call. Sign authenticates a fresh connection per
// request, so an unreachable or misbehaving agent fails inside connect rather
// than on the request frame, and those failures must still be counted.
func TestClient_SignConnectFailureCountsAsSignFailure(t *testing.T) {
	t.Parallel()

	_, vkey, _ := testKESMaterial(t)
	ln, sockPath := listenUnix(t)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// Close before the Hello frame so the client's connect fails.
			_ = conn.Close()
		}
	}()

	metrics := NewMetrics(prometheus.NewRegistry())
	c, err := NewClient(Config{
		SocketPath: sockPath,
		Mode:       ModeSign,
		KESVKey:    vkey,
		Metrics:    metrics,
	})
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Sign(0, []byte("header-bytes"))
	require.ErrorContains(t, err, "read hello")
	require.InDelta(t, 1, promtestutil.ToFloat64(metrics.signFailures), 0)

	// The failed connect armed the reconnect backoff, so the next call is
	// refused before dialing; that refusal is a failed sign request too.
	_, err = c.Sign(0, []byte("header-bytes"))
	require.ErrorContains(t, err, "backoff active")
	require.InDelta(t, 2, promtestutil.ToFloat64(metrics.signFailures), 0)
	require.InDelta(t, 0, promtestutil.ToFloat64(metrics.signSuccesses), 0)
}
