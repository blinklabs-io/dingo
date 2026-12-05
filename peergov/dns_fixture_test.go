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

package peergov

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/dns/dnsmessage"
)

var initDNSConfig sync.Once

func testPeerDNSWithClock(t *testing.T, test func(*testing.T)) {
	t.Helper()
	// Go lazily creates a process-wide DNS configuration channel. Its
	// first use needs to run outside every synctest bubble.
	initDNSConfig.Do(func() {
		resolver := net.Resolver{
			PreferGo: true,
			Dial: func(context.Context, string, string) (net.Conn, error) {
				return nil, net.ErrClosed
			},
		}
		_, _ = resolver.LookupIPAddr(t.Context(), "peergov.invalid.")
	})
	synctest.Test(t, test)
}

func setGoResolver(
	t *testing.T,
	dial func(context.Context, string, string) (net.Conn, error),
) {
	t.Helper()
	old := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: dial}
	t.Cleanup(func() { net.DefaultResolver = old })
}

// A pipe is a byte stream, so Go's resolver uses DNS length framing.
func serveDNSResponse(
	stream net.Conn,
	answer func(dnsmessage.Question) (dnsmessage.RCode, []dnsmessage.Resource),
) {
	defer stream.Close()
	var size [2]byte
	if _, err := io.ReadFull(stream, size[:]); err != nil {
		return
	}
	data := make([]byte, binary.BigEndian.Uint16(size[:]))
	if _, err := io.ReadFull(stream, data); err != nil {
		return
	}
	var request dnsmessage.Message
	if err := request.Unpack(data); err != nil || len(request.Questions) != 1 {
		return
	}
	rcode, records := answer(request.Questions[0])
	resp := dnsmessage.Message{
		Header: dnsmessage.Header{
			ID: request.ID, Response: true, Authoritative: true,
			RecursionAvailable: true, RCode: rcode,
		},
		Questions: request.Questions,
		Answers:   records,
	}
	payload, err := resp.Pack()
	if err != nil || len(payload) > math.MaxUint16 {
		return
	}
	binary.BigEndian.PutUint16(size[:], uint16(len(payload)))
	_, _ = stream.Write(append(size[:], payload...))
}

type peerDNSQuestion struct {
	name string
	typ  dnsmessage.Type
}

type peerDNSFixture struct {
	mu               sync.Mutex
	addresses        map[string][]net.IP
	srv              map[string][]*net.SRV
	defaultAddresses []net.IP
	questions        map[peerDNSQuestion]int
}

// usePeerDNS runs Go's own resolver against test records over an in-memory
// transport. Tests using the process-wide net.DefaultResolver run serially.
func usePeerDNS(t *testing.T, addresses ...net.IP) *peerDNSFixture {
	t.Helper()
	return usePeerDNSWithIPv6Delay(t, 0, addresses...)
}

func usePeerDNSWithIPv6Delay(
	t *testing.T,
	ipv6ReplyDelay time.Duration,
	addresses ...net.IP,
) *peerDNSFixture {
	t.Helper()
	f := &peerDNSFixture{
		addresses:        make(map[string][]net.IP),
		srv:              make(map[string][]*net.SRV),
		defaultAddresses: addresses,
		questions:        make(map[peerDNSQuestion]int),
	}
	setGoResolver(t, func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go serveDNSResponse(server, func(q dnsmessage.Question) (
			dnsmessage.RCode, []dnsmessage.Resource,
		) {
			if q.Type == dnsmessage.TypeAAAA && ipv6ReplyDelay > 0 {
				time.Sleep(ipv6ReplyDelay)
			}
			return f.answer(q)
		})
		return client, nil
	})
	return f
}

func dnsOwner(host string) string {
	return strings.TrimSuffix(strings.ToLower(host), ".")
}

func (f *peerDNSFixture) setAddresses(host string, records ...net.IP) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addresses[dnsOwner(host)] = records
}

func (f *peerDNSFixture) count(typ dnsmessage.Type, hosts ...string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(hosts) == 0 {
		total := 0
		for question, count := range f.questions {
			if question.typ == typ {
				total += count
			}
		}
		return total
	}
	total := 0
	for question, count := range f.questions {
		for _, host := range hosts {
			if question.typ == typ && dnsOwner(question.name) == dnsOwner(host) {
				total += count
			}
		}
	}
	return total
}

func (f *peerDNSFixture) answer(q dnsmessage.Question) (
	dnsmessage.RCode, []dnsmessage.Resource,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	owner := dnsOwner(q.Name.String())
	question := peerDNSQuestion{strings.TrimSuffix(q.Name.String(), "."), q.Type}
	f.questions[question]++

	header := dnsmessage.ResourceHeader{Name: q.Name, Class: dnsmessage.ClassINET}
	var records []dnsmessage.Resource
	if q.Type == dnsmessage.TypeSRV {
		srv, ok := f.srv[owner]
		if !ok {
			return dnsmessage.RCodeNameError, nil
		}
		for _, record := range srv {
			records = append(records, dnsmessage.Resource{
				Header: header,
				Body: &dnsmessage.SRVResource{
					Target: dnsmessage.MustNewName(record.Target),
					Port:   record.Port, Priority: record.Priority, Weight: record.Weight,
				},
			})
		}
		return dnsmessage.RCodeSuccess, records
	}

	addresses, ok := f.addresses[owner]
	if !ok {
		addresses = f.defaultAddresses
	}
	if addresses == nil {
		return dnsmessage.RCodeNameError, nil
	}
	for _, ip := range addresses {
		if ipv4 := ip.To4(); ipv4 != nil {
			if q.Type == dnsmessage.TypeA {
				records = append(records, dnsmessage.Resource{
					Header: header, Body: &dnsmessage.AResource{A: [4]byte(ipv4)},
				})
			}
		} else if q.Type == dnsmessage.TypeAAAA {
			records = append(records, dnsmessage.Resource{
				Header: header, Body: &dnsmessage.AAAAResource{AAAA: [16]byte(ip.To16())},
			})
		}
	}
	return dnsmessage.RCodeSuccess, records
}

// blockPeerDNS hangs the resolver's transport until the fixture is cleaned
// up. The outer lookup still has to honor its caller's deadline and cancel.
func blockPeerDNS(t *testing.T) <-chan struct{} {
	t.Helper()
	running := make(chan struct{})
	wait := make(chan struct{})
	var announce sync.Once
	t.Cleanup(func() { close(wait) })
	setGoResolver(t, func(context.Context, string, string) (net.Conn, error) {
		announce.Do(func() { close(running) })
		<-wait
		return nil, context.DeadlineExceeded
	})
	return running
}

func requirePeerDNSDeadline(t *testing.T, resolve func() string, want string) {
	t.Helper()
	started := blockPeerDNS(t)
	result := make(chan string, 1)
	go func() { result <- resolve() }()
	<-started

	time.Sleep(dialDNSResolveTimeout - time.Nanosecond)
	synctest.Wait()
	select {
	case <-result:
		t.Fatal("lookup returned before the deadline")
	default:
	}

	time.Sleep(time.Nanosecond)
	synctest.Wait()
	select {
	case got := <-result:
		require.Equal(t, want, got)
	default:
		t.Fatal("the caller did not stop waiting at its lookup deadline")
	}
}

// Go orders address records according to the host's routing capabilities.
// Configure the governor to keep the other family from the ordered result.
func selectSecondDNSFamily(t *testing.T, pg *PeerGovernor, host string) string {
	t.Helper()
	addresses, err := lookupIPAddr(t.Context(), host)
	require.NoError(t, err)
	require.Len(t, addresses, 2)
	firstV4 := addresses[0].To4() != nil
	secondV4 := addresses[1].To4() != nil
	require.NotEqual(t, firstV4, secondV4)
	cacheDialFamilies(pg, secondV4, !secondV4)
	return net.JoinHostPort(addresses[1].String(), "3001")
}
