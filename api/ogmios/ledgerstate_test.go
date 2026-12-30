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

package ogmios

import (
	"context"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// fakeLedgerState answers for one chain point and records that it was closed.
type fakeLedgerState struct {
	point  ChainPoint
	epoch  uint64
	failed error

	pparams    ProtocolParameters
	pots       TreasuryAndReserves
	nonces     Nonces
	stake      []PoolStake
	rewards    []ProjectedReward
	requests   []ProjectedRewardsRequest
	utxos      []UTxO
	utxoAsks   []UTxORequest
	accounts   RewardAccounts
	accAsks    [][]StakeCredential
	provenance RewardsProvenance

	pools        []StakePool
	poolRequests []StakePoolsRequest
	performances StakePoolsPerformances
	opcerts      map[lcommon.Blake2b224]uint64

	constitution Constitution
	committee    ConstitutionalCommittee
	proposals    []GovernanceProposal
	dreps        DelegateRepresentatives
	drepRequests [][]lcommon.Credential

	mu     sync.Mutex
	closed int
}

func (f *fakeLedgerState) Point(context.Context) (ChainPoint, error) {
	return f.point, nil
}

// BlockHeight is ten blocks per slot, so a test can tell it from the slot.
func (f *fakeLedgerState) BlockHeight(context.Context) (uint64, bool, error) {
	return f.point.Slot * 10, !f.point.Origin, f.failed
}

func (f *fakeLedgerState) StartTime(context.Context) (time.Time, error) {
	return fakeStartTime, f.failed
}

var fakeStartTime = time.Date(2022, time.October, 25, 0, 0, 0, 0, time.UTC)

func (f *fakeLedgerState) Epoch(context.Context) (uint64, error) {
	return f.epoch, f.failed
}

func (f *fakeLedgerState) EraStart(context.Context) (EraBound, error) {
	return EraBound{Picoseconds: big.NewInt(0), Slot: 4, Epoch: 1}, f.failed
}

func (f *fakeLedgerState) EraSummaries(context.Context) ([]EraSummary, error) {
	zone := uint64(129600)
	end := EraBound{
		Picoseconds: big.NewInt(1_500_000_000_000),
		Slot:        4,
		Epoch:       1,
	}
	return []EraSummary{
		{
			Start: EraBound{Picoseconds: big.NewInt(0)},
			End:   &end,
			Parameters: EraParameters{
				EpochLength:            4,
				SlotLengthMilliseconds: 375,
				SafeZone:               &zone,
			},
		},
		{
			Start: end,
			Parameters: EraParameters{
				EpochLength:            432000,
				SlotLengthMilliseconds: 1000,
			},
		},
	}, f.failed
}

func (f *fakeLedgerState) ProtocolParameters(
	context.Context,
) (ProtocolParameters, error) {
	return f.pparams, f.failed
}

func (f *fakeLedgerState) TreasuryAndReserves(
	context.Context,
) (TreasuryAndReserves, error) {
	return f.pots, f.failed
}

func (f *fakeLedgerState) Nonces(context.Context) (Nonces, error) {
	return f.nonces, f.failed
}

func (f *fakeLedgerState) LiveStakeDistribution(
	context.Context,
) ([]PoolStake, error) {
	return f.stake, f.failed
}

func (f *fakeLedgerState) ProjectedRewards(
	_ context.Context,
	request ProjectedRewardsRequest,
) ([]ProjectedReward, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, request)
	return f.rewards, f.failed
}

func (f *fakeLedgerState) UTxO(
	_ context.Context,
	request UTxORequest,
) ([]UTxO, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.utxoAsks = append(f.utxoAsks, request)
	return f.utxos, f.failed
}

func (f *fakeLedgerState) RewardAccounts(
	_ context.Context,
	credentials []StakeCredential,
) (RewardAccounts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accAsks = append(f.accAsks, credentials)
	return f.accounts, f.failed
}

func (f *fakeLedgerState) RewardsProvenance(
	context.Context,
) (RewardsProvenance, error) {
	return f.provenance, f.failed
}

func (f *fakeLedgerState) StakePools(
	_ context.Context,
	request StakePoolsRequest,
) ([]StakePool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.poolRequests = append(f.poolRequests, request)
	return f.pools, f.failed
}

func (f *fakeLedgerState) StakePoolsPerformances(
	context.Context,
) (StakePoolsPerformances, error) {
	return f.performances, f.failed
}

func (f *fakeLedgerState) OperationalCertificates(
	context.Context,
) (map[lcommon.Blake2b224]uint64, error) {
	return f.opcerts, f.failed
}

func (f *fakeLedgerState) Constitution(
	context.Context,
) (Constitution, error) {
	return f.constitution, f.failed
}

func (f *fakeLedgerState) ConstitutionalCommittee(
	context.Context,
) (ConstitutionalCommittee, error) {
	return f.committee, f.failed
}

func (f *fakeLedgerState) GovernanceProposals(
	context.Context,
) ([]GovernanceProposal, error) {
	return f.proposals, f.failed
}

func (f *fakeLedgerState) DelegateRepresentatives(
	_ context.Context,
	credentials []lcommon.Credential,
) (DelegateRepresentatives, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drepRequests = append(f.drepRequests, credentials)
	return f.dreps, f.failed
}

func (f *fakeLedgerState) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
}

func (f *fakeLedgerState) closes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// fakeLedger hands out states: acquired when a point is given, tip otherwise.
type fakeLedger struct {
	mu       sync.Mutex
	acquired []*ChainPoint
	states   []*fakeLedgerState
	fail     error
	tip      ChainPoint
}

func (f *fakeLedger) Acquire(
	_ context.Context,
	point *ChainPoint,
) (LedgerState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquired = append(f.acquired, point)
	if f.fail != nil {
		return nil, f.fail
	}
	state := &fakeLedgerState{point: f.tip, epoch: 5}
	if point != nil {
		state.point = *point
		state.epoch = 9
	}
	f.states = append(f.states, state)
	return state, nil
}

func (f *fakeLedger) state(i int) *fakeLedgerState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.states[i]
}

func newLedgerSession(t *testing.T, source LedgerStateSource) monitorSession {
	t.Helper()
	return monitorSession{
		t, newSessionFactory(&txSubmission{}, nil, nil, source, nil)(),
	}
}

func TestLedgerStateQueriesAnswerFromTheAcquiredPoint(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 99, ID: hashB}}
	s := newLedgerSession(t, source)

	s.requireResult(
		"acquireLedgerState",
		`{"point":{"slot":7,"id":"`+hashA+`"}}`,
		`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
	)
	s.requireResult(
		"queryLedgerState/tip", "", `{"slot":7,"id":"`+hashA+`"}`,
	)
	s.requireResult("queryLedgerState/epoch", "", `9`)
	s.requireResult(
		"queryLedgerState/eraStart", "",
		`{"time":{"seconds":0},"slot":4,"epoch":1}`,
	)
	require.Len(t, source.states, 1, "the queries reused the acquired state")
	require.Zero(t, source.state(0).closes())
}

func TestLedgerStateQueriesWithoutAcquireUseTheTip(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 99, ID: hashB}}
	s := newLedgerSession(t, source)

	s.requireResult(
		"queryLedgerState/tip", "", `{"slot":99,"id":"`+hashB+`"}`,
	)
	s.requireResult("queryLedgerState/epoch", "", `5`)
	require.Len(t, source.states, 2)
	for i, state := range source.states {
		require.Equal(t, 1, state.closes(), "state %d is released", i)
	}
	require.Equal(t, []*ChainPoint{nil, nil}, source.acquired)
}

func TestLedgerStateReleaseAndReacquire(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 99, ID: hashB}}
	s := newLedgerSession(t, source)
	acquire := `{"point":{"slot":7,"id":"` + hashA + `"}}`

	s.requireResult(
		"acquireLedgerState", acquire,
		`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
	)
	s.requireResult(
		"acquireLedgerState", acquire,
		`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
	)
	require.Equal(t, 1, source.state(0).closes(), "re-acquiring releases")

	s.requireResult("releaseLedgerState", "", `{"released":"ledgerState"}`)
	require.Equal(t, 1, source.state(1).closes())
	s.requireResult("releaseLedgerState", "", `{"released":"ledgerState"}`)
	require.Equal(t, 1, source.state(1).closes(), "released once")

	// With nothing held, queries read the tip again.
	s.requireResult("queryLedgerState/epoch", "", `5`)
}

func TestLedgerStateIsReleasedWhenTheSessionEnds(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	session := newSessionFactory(&txSubmission{}, nil, nil, source, nil)()
	s := monitorSession{t, session}
	s.requireResult(
		"acquireLedgerState",
		`{"point":{"slot":7,"id":"`+hashA+`"}}`,
		`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
	)
	session.release()
	require.Equal(t, 1, source.state(0).closes())
}

func TestLedgerStateAcquireFailures(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err  error
		data string
	}{
		"not on chain": {
			ErrLedgerPointNotOnChain, "Target doesn't or no longer exist.",
		},
		"too old": {ErrLedgerStateTooOld, "Target point is too old."},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := &fakeLedger{}
			s := newLedgerSession(t, source)
			s.requireResult(
				"acquireLedgerState",
				`{"point":{"slot":7,"id":"`+hashA+`"}}`,
				`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
			)
			source.fail = tc.err
			s.requireError(
				"acquireLedgerState",
				`{"point":{"slot":8,"id":"`+hashB+`"}}`,
				`{"code":2000,"message":"Failed to acquire requested point.",`+
					`"data":"`+tc.data+`"}`,
			)
			// The failed acquisition released the state it replaced and
			// left none behind.
			require.Equal(t, 1, source.state(0).closes())
			source.fail = nil
			s.requireResult("queryLedgerState/epoch", "", `5`)
		})
	}
}

func TestLedgerStateOtherAcquireFailureIsInternal(t *testing.T) {
	t.Parallel()
	s := newLedgerSession(t, &fakeLedger{fail: context.DeadlineExceeded})
	require.Contains(
		t,
		s.call("acquireLedgerState", `{"point":"origin"}`),
		`"code":-32603`,
	)
}

func TestLedgerStateAcquireParams(t *testing.T) {
	t.Parallel()
	s := newLedgerSession(t, &fakeLedger{})
	for params, message := range map[string]string{
		``:                                 `field \"params\" not found`,
		`{}`:                               `field \"point\" not found`,
		`null`:                             `parsing KeyMap failed, expected Object, but encountered Null`,
		`[]`:                               `parsing KeyMap failed, expected Object, but encountered Array`,
		`{"point":null}`:                   `field \"point\" not found`,
		`{"point":"foo"}`:                  `parsing Point failed, expected Object, but encountered String`,
		`{"point":7}`:                      `parsing Point failed, expected Object, but encountered Number`,
		`{"point":{"slot":1}}`:             `field \"id\" not found`,
		`{"point":{"id":"` + hashA + `"}}`: `field \"slot\" not found`,
		`{"point":{"slot":1,"id":5}}`:      `Error in $.id: parsing Text failed, expected String, but encountered Number`,
		`{"point":{"slot":1,"id":"00"}}`:   `cannot decode given hash digest from base16 text`,
		`{"point":{"slot":"x","id":"` + hashA + `"}}`: `Error in $.slot: parsing Word64 failed, expected Number, but encountered String`,
		`{"point":{"slot":1.5,"id":"` + hashA + `"}}`: `Error in $.slot: parsing Word64 failed, value is either floating or will cause over or underflow 1.5`,
		`{"point":{"slot":"x"}}`:                      `Error in $.slot: parsing Word64 failed, expected Number, but encountered String`,
	} {
		reply := s.call("acquireLedgerState", params)
		require.Contains(t, reply, "-32600", params)
		require.Contains(t, reply, message, params)
		require.NotContains(t, reply, `"method"`, params)
	}
	// The origin is a point.
	require.Contains(
		t, s.call("acquireLedgerState", `{"point":"origin"}`), `"origin"`,
	)
}

// A query takes no params, and Ogmios rejects any that say something.
func TestLedgerStateQueriesTakeNoParams(t *testing.T) {
	t.Parallel()
	s := newLedgerSession(t, &fakeLedger{})
	for _, method := range []string{"tip", "epoch", "eraStart", "eraSummaries"} {
		name := "queryLedgerState/" + method
		for _, params := range []string{"", "null", "{}"} {
			require.Contains(t, s.call(name, params), `"result"`, method+params)
		}
		for params, message := range map[string]string{
			`{"x":1}`: `Error in $.params: empty.`,
			`[]`: `Error in $.params: parsing ` + method +
				` failed, expected Object, but encountered Array.`,
			`5`: `Error in $.params: parsing ` + method +
				` failed, expected Object, but encountered Number.`,
		} {
			reply := s.call(name, params)
			require.Contains(t, reply, `"code":-32600`, method+params)
			require.Contains(t, reply, message, method+params)
			require.NotContains(t, reply, `"method"`, method+params)
		}
	}
}

func TestLedgerStateQueryFailures(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err   error
		fault string
	}{
		"unavailable in the era": {
			ErrLedgerUnavailableInEra,
			`{"code":2002,"message":"Query unavailable in the current ` +
				`era."}`,
		},
		"expired": {
			ErrLedgerStateExpired,
			`{"code":2003,"message":"Cannot perform query from ` +
				`previously acquired point.","data":"Acquired point no ` +
				`longer exist."}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := &failingLedger{err: tc.err}
			s := newLedgerSession(t, source)
			for _, method := range []string{
				"epoch", "eraStart", "eraSummaries",
			} {
				s.requireError("queryLedgerState/"+method, "", tc.fault)
			}
		})
	}
}

// failingLedger hands out states whose queries fail.
type failingLedger struct{ err error }

func (f *failingLedger) Acquire(
	context.Context,
	*ChainPoint,
) (LedgerState, error) {
	return &fakeLedgerState{failed: f.err}, nil
}

func TestLedgerStateWithoutASourceIsInternal(t *testing.T) {
	t.Parallel()
	s := newLedgerSession(t, nil)
	require.Contains(
		t, s.call("acquireLedgerState", `{"point":"origin"}`), `"code":-32603`,
	)
	require.Contains(
		t, s.call("queryLedgerState/epoch", ""), `"code":-32603`,
	)
}

func TestLedgerStateEraSummariesEncoding(t *testing.T) {
	t.Parallel()
	s := newLedgerSession(t, &fakeLedger{})
	s.requireResult("queryLedgerState/eraSummaries", "", `[
		{"start":{"time":{"seconds":0},"slot":0,"epoch":0},
		 "end":{"time":{"seconds":1.5},"slot":4,"epoch":1},
		 "parameters":{"epochLength":4,"slotLength":{"milliseconds":375},
		               "safeZone":129600}},
		{"start":{"time":{"seconds":1.5},"slot":4,"epoch":1},
		 "parameters":{"epochLength":432000,
		               "slotLength":{"milliseconds":1000},"safeZone":null}}
	]`)
}

func TestSecondsOfIsExact(t *testing.T) {
	t.Parallel()
	for picoseconds, expected := range map[string]string{
		"0":                  "0",
		"1000000000000":      "1",
		"86400000000000000":  "86400",
		"1500000000000":      "1.5",
		"1":                  "0.000000000001",
		"20250000000000":     "20.25",
		"100000000000000001": "100000.000000000001",
	} {
		value, ok := new(big.Int).SetString(picoseconds, 10)
		require.True(t, ok)
		require.Equal(t, expected, string(secondsOf(value)), picoseconds)
	}
	require.Equal(t, "0", string(secondsOf(nil)))
}

// Ogmios serves acquireLedgerState and releaseLedgerState over HTTP POST, each
// request on a session of its own, so an acquired state is released with the
// response and the next request reads the tip.
func TestLedgerStateAcquireIsServedOverHTTPOneRequestAtATime(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 99, ID: hashB}}
	transport := &transport{
		newSession: newSessionFactory(&txSubmission{}, nil, nil, source, nil),
	}
	post := func(body string) string {
		request := httptest.NewRequest(
			http.MethodPost, "/", strings.NewReader(body),
		)
		response := httptest.NewRecorder()
		transport.serve(response, request)
		require.Equal(t, http.StatusOK, response.Code, body)
		return response.Body.String()
	}
	require.JSONEq(t,
		`{"jsonrpc":"2.0","method":"acquireLedgerState","result":`+
			`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+
			`"}},"id":1}`,
		post(`{"jsonrpc":"2.0","method":"acquireLedgerState","params":`+
			`{"point":{"slot":7,"id":"`+hashA+`"}},"id":1}`))
	require.Equal(t, 1, source.state(0).closes(), "released with the response")
	require.JSONEq(t,
		`{"jsonrpc":"2.0","method":"releaseLedgerState","result":`+
			`{"released":"ledgerState"},"id":2}`,
		post(`{"jsonrpc":"2.0","method":"releaseLedgerState","id":2}`))
	require.Contains(t,
		post(`{"jsonrpc":"2.0","method":"queryLedgerState/epoch","id":3}`),
		`"result":5`)
}

func acquiredOverWebSocket(
	t *testing.T,
	source *fakeLedger,
) (*Server, *websocket.Conn) {
	t.Helper()
	server, url := startTestServer(
		t, newSessionFactory(&txSubmission{}, nil, nil, source, nil),
	)
	conn := dialWebSocket(t, url)
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"acquireLedgerState","id":1,`+
			`"params":{"point":{"slot":7,"id":"`+hashA+`"}}}`),
	))
	reply := readReply(t, conn)
	require.JSONEq(t, `1`, string(reply["id"]))
	require.Nil(t, reply["error"])
	require.Len(t, source.states, 1)
	return server, conn
}

func TestWebSocketDisconnectReleasesTheAcquiredLedgerState(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	_, conn := acquiredOverWebSocket(t, source)
	require.NoError(t, conn.Close())
	testutil.WaitForCondition(
		t,
		func() bool { return source.state(0).closes() == 1 },
		testutil.AsyncWait,
		"the state of a disconnected client is released",
	)
}

func TestServerStopReleasesTheAcquiredLedgerState(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{}
	server, _ := acquiredOverWebSocket(t, source)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, server.Stop(ctx))
	require.Equal(
		t, 1, source.state(0).closes(), "stopping the server releases it",
	)
}

func TestNetworkQueriesAnswerFromTheAcquiredPoint(t *testing.T) {
	t.Parallel()
	source := &fakeLedger{tip: ChainPoint{Slot: 99, ID: hashB}}
	s := newLedgerSession(t, source)

	s.requireResult(
		"queryNetwork/tip", "", `{"slot":99,"id":"`+hashB+`"}`,
	)
	s.requireResult("queryNetwork/blockHeight", "", `990`)
	s.requireResult(
		"acquireLedgerState",
		`{"point":{"slot":7,"id":"`+hashA+`"}}`,
		`{"acquired":"ledgerState","point":{"slot":7,"id":"`+hashA+`"}}`,
	)
	s.requireResult(
		"queryNetwork/tip", "", `{"slot":7,"id":"`+hashA+`"}`,
	)
	s.requireResult("queryNetwork/blockHeight", "", `70`)
	s.requireResult(
		"queryNetwork/startTime", "", `"2022-10-25T00:00:00Z"`,
	)
}

func TestNetworkQueriesAtTheOrigin(t *testing.T) {
	t.Parallel()
	s := newLedgerSession(t, &fakeLedger{tip: ChainPoint{Origin: true}})

	s.requireResult("queryNetwork/tip", "", `"origin"`)
	s.requireResult("queryNetwork/blockHeight", "", `"origin"`)
}
