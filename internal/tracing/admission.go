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

package tracing

import (
	"context"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type (
	submissionKey        struct{}
	admissionAttemptKey  struct{}
	admissionCallKey     struct{}
	validationVerdictKey struct{}
)

// ValidationVerdict carries the ledger's own semantic/storage distinction
// through an existing validation context without changing its error contract.
type ValidationVerdict struct{ outcome string }

// BeginValidationObservation prepares a serial validation verdict receiver.
func BeginValidationObservation(
	ctx context.Context,
) (context.Context, *ValidationVerdict) {
	if !Complete() {
		return ctx, nil
	}
	v := &ValidationVerdict{}
	return context.WithValue(ctx, validationVerdictKey{}, v), v
}

// Reset starts a new verdict in the same pinned validation session.
func (v *ValidationVerdict) Reset() {
	if v != nil {
		v.outcome = ""
	}
}

// Outcome is unclassified until the validator supplies its own disposition.
func (v *ValidationVerdict) Outcome() string {
	if v == nil || v.outcome == "" {
		return "unclassified"
	}
	return v.outcome
}

// RecordValidationVerdict records whether the actual ledger rule was semantic.
// Callers retain their existing errors and wire representations.
func RecordValidationVerdict(ctx context.Context, semantic bool) {
	v, _ := ctx.Value(validationVerdictKey{}).(*ValidationVerdict)
	if v == nil {
		return
	}
	v.outcome = "infrastructure"
	if semantic {
		v.outcome = "invalid"
	}
}

// AdmissionGroup describes actual transactions handed to admission, rather
// than the peer's offered IDs. Its owner processes submissions serially.
type AdmissionGroup struct {
	id, reply, session         uint64
	connection, protocol       string
	expected, completed, calls int
	hashes                     []string
	counts                     map[string]int
	active                     *AdmissionSubmission
	span                       trace.Span
}

// BeginAdmissionGroup starts native accounting for an actual admission group.
// Reply is zero for direct or local submissions without an NtN reply.
func BeginAdmissionGroup(
	protocol, connection string,
	session, reply uint64,
	hashes []string,
) *AdmissionGroup {
	if !Complete() {
		return nil
	}
	g := &AdmissionGroup{
		id: NextOperation(), reply: reply, session: session,
		connection: connection, protocol: protocol, expected: len(hashes), hashes: slices.Clone(hashes), counts: make(map[string]int),
	}
	_, g.span = Start(context.Background(), "tx.admission.group", g.attrs()...)
	g.span.SetAttributes(
		attribute.StringSlice("admission.group.tx_ids", hashes),
	)
	return g
}

func (g *AdmissionGroup) attrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		Unsigned("admission.group", g.id),
		Unsigned("tx.reply_group", g.reply),
		Unsigned(
			"protocol.session",
			g.session,
		),
		attribute.String("peer.connection_id", g.connection),
		attribute.String("admission.protocol", g.protocol),
	}
}

// Submission identifies one logical submission across admission retries.
func (g *AdmissionGroup) Submission(
	ctx context.Context,
	hash string,
) (context.Context, *AdmissionSubmission) {
	if g == nil {
		return ctx, nil
	}
	if g.active != nil || g.completed >= g.expected {
		MarkIncomplete()
	}
	s := &AdmissionSubmission{
		group:    g,
		id:       NextOperation(),
		position: g.completed,
		hash:     hash,
		started:  time.Now(),
	}
	g.active = s
	return context.WithValue(ctx, submissionKey{}, s), s
}

// Finish accounts for any work abandoned by a disconnect or worker shutdown.
func (g *AdmissionGroup) Finish() {
	if g == nil || g.span == nil {
		return
	}
	if g.active != nil {
		g.active.Finish("cancelled")
	}
	for g.completed < g.expected {
		_, submission := g.Submission(
			context.Background(),
			g.hashes[g.completed],
		)
		submission.Finish("cancelled")
	}
	attrs := []attribute.KeyValue{
		attribute.Int("admission.group.size", g.expected),
		attribute.Int(
			"admission.group.completed",
			g.completed,
		),
		attribute.Int("admission.group.calls", g.calls),
		attribute.StringSlice("admission.group.tx_ids", g.hashes),
	}
	for _, outcome := range admissionOutcomes {
		attrs = append(
			attrs,
			attribute.Int("admission.group."+outcome, g.counts[outcome]),
			attribute.Int("admission.group.terminal."+outcome, g.counts["terminal."+outcome]),
		)
	}
	g.span.SetAttributes(attrs...)
	g.span.End()
	g.span = nil
}

var admissionOutcomes = []string{
	"admitted",
	"duplicate",
	"already_applied",
	"invalid",
	"capacity",
	"transient",
	"infrastructure",
	"cancelled",
	"unclassified",
}

// AdmissionSubmission is owned by one serial admission loop. A successful call
// cannot imply insertion: only the pool's locked decision records that effect.
type AdmissionSubmission struct {
	group              *AdmissionGroup
	id                 uint64
	position           int
	hash               string
	started            time.Time
	calls              int
	last               string
	admitted, finished bool
}

// Finish records a logical terminal outcome. An empty outcome uses the last
// actual pool verdict; a prior insertion survives a later duplicate retry.
func (s *AdmissionSubmission) Finish(outcome string) {
	if s == nil || s.finished {
		return
	}
	s.finished = true
	if outcome == "" {
		outcome = s.last
	}
	terminalStatus := outcome
	if s.admitted {
		outcome = "admitted"
	}
	if outcome == "" {
		outcome = "unclassified"
	}
	if outcome == "unclassified" {
		MarkIncomplete()
	}
	if terminalStatus == "" {
		terminalStatus = outcome
	}
	g := s.group
	if s.position < len(g.hashes) && s.hash != "" {
		g.hashes[s.position] = s.hash
	}
	g.completed++
	g.counts[outcome]++
	g.counts["terminal."+terminalStatus]++
	g.active = nil
	attrs := append(
		g.attrs(),
		Unsigned("admission.submission", s.id),
		attribute.String(
			"tx.hash",
			s.hash,
		),
		attribute.String("admission.outcome", outcome),
		attribute.String("admission.terminal_status", terminalStatus),
		attribute.Int(
			"admission.calls",
			s.calls,
		),
		attribute.Int("admission.retries", max(0, s.calls-1)),
	)
	_, span := StartAt(
		context.Background(),
		"tx.admission.submission",
		s.started,
		attrs...)
	span.End()
}

// AdmissionAttempt records one error-only AddTransaction call. Its fields are
// assigned at pool decisions and serialized only after all pool/session locks.
type AdmissionAttempt struct {
	submission       *AdmissionSubmission
	id, validationID uint64
	validations      int
	started          time.Time
	effect, hash     string
	pool, mutation   uint64
	automatic        bool
	call             *AdmissionCall
}

// AdmissionCall observes a runtime handoff, including failures in a service
// before it reaches the pool. Its pool attempts retain their own identities.
type AdmissionCall struct {
	submission  *AdmissionSubmission
	id          uint64
	started     time.Time
	poolOutcome string
}

// BeginAdmissionCall starts one actual AddTx call in the protocol's retry loop.
func BeginAdmissionCall(ctx context.Context) (context.Context, *AdmissionCall) {
	if !Complete() {
		return ctx, nil
	}
	s, _ := ctx.Value(submissionKey{}).(*AdmissionSubmission)
	if s == nil {
		MarkIncomplete()
		return ctx, nil
	}
	c := &AdmissionCall{submission: s, id: NextOperation(), started: time.Now()}
	s.calls++
	s.group.calls++
	return context.WithValue(ctx, admissionCallKey{}, c), c
}

// Finish records the runtime call result. An empty outcome uses its pool's
// authoritative verdict; a nil return without one remains unclassified.
func (c *AdmissionCall) Finish(outcome string, err error) {
	if c == nil {
		return
	}
	if outcome == "" {
		outcome = c.poolOutcome
	}
	if outcome == "" && err != nil {
		outcome = "infrastructure"
	}
	if outcome == "" {
		outcome = "unclassified"
	}
	if outcome == "unclassified" {
		MarkIncomplete()
	}
	c.submission.last = outcome
	attrs := append(
		c.submission.group.attrs(),
		Unsigned("admission.submission", c.submission.id),
		Unsigned(
			"admission.call",
			c.id,
		),
		attribute.String("tx.hash", c.submission.hash),
		attribute.String("admission.outcome", outcome),
	)
	_, span := StartAt(
		context.Background(),
		"tx.admission.call",
		c.started,
		attrs...)
	span.End()
}

// BeginAdmissionAttempt also accounts for callers outside the network runtime.
func BeginAdmissionAttempt(
	ctx context.Context,
) (context.Context, *AdmissionAttempt) {
	if !Complete() {
		return ctx, nil
	}
	s, _ := ctx.Value(submissionKey{}).(*AdmissionSubmission)
	automatic := s == nil
	if automatic {
		g := BeginAdmissionGroup("direct", "", 0, 0, []string{""})
		if g == nil {
			return ctx, nil
		}
		ctx, s = g.Submission(ctx, "")
	}
	if s == nil {
		MarkIncomplete()
		return ctx, nil
	}
	a := &AdmissionAttempt{
		submission: s,
		id:         NextOperation(),
		hash:       s.hash,
		started:    time.Now(),
		automatic:  automatic,
	}
	a.call, _ = ctx.Value(admissionCallKey{}).(*AdmissionCall)
	if a.call == nil {
		s.calls++
		s.group.calls++
	}
	return context.WithValue(ctx, admissionAttemptKey{}, a), a
}

// SetHash retains the decoded transaction ID even if later validation fails.
func (a *AdmissionAttempt) SetHash(hash string) {
	if a == nil {
		return
	}
	a.hash, a.submission.hash = hash, hash
}

// AdmissionEffect freezes an insertion or duplicate decision under the pool
// lock. It performs no tracing SDK calls or attribute serialization there.
func AdmissionEffect(
	ctx context.Context,
	effect, hash string,
	pool, mutation uint64,
) {
	a, _ := ctx.Value(admissionAttemptKey{}).(*AdmissionAttempt)
	if a == nil {
		return
	}
	a.effect, a.hash, a.pool, a.mutation = effect, hash, pool, mutation
}

// BeginValidationAttempt identifies each reconciliation attempt independently.
func (a *AdmissionAttempt) BeginValidationAttempt() {
	if a == nil {
		return
	}
	a.validationID = NextOperation()
	a.validations++
}

// EndValidationAttempt records a completed pool validation/commit attempt.
func (a *AdmissionAttempt) EndValidationAttempt(at time.Time, outcome string) {
	if a == nil {
		return
	}
	attrs := append(
		a.attrs(),
		Unsigned("admission.validation_attempt", a.validationID),
		attribute.String("admission.outcome", outcome),
	)
	_, span := StartAt(
		context.Background(),
		"tx.admission.validation_attempt",
		at,
		attrs...)
	span.End()
}

func (a *AdmissionAttempt) attrs() []attribute.KeyValue {
	var call uint64
	if a.call != nil {
		call = a.call.id
	}
	attrs := append(
		a.submission.group.attrs(),
		Unsigned("admission.submission", a.submission.id),
		Unsigned("admission.call", call),
		Unsigned(
			"admission.attempt",
			a.id,
		),
		attribute.String("tx.hash", a.hash),
		attribute.String(
			"admission.effect",
			a.effect,
		),
		Unsigned("mempool.id", a.pool),
	)
	if a.mutation != 0 {
		attrs = append(attrs, Unsigned("mempool.mutation.sequence", a.mutation))
	}
	return attrs
}

// Finish records the call status separately from its actual pool effect.
func (a *AdmissionAttempt) Finish(hash, outcome string) {
	if a == nil {
		return
	}
	if hash != "" {
		a.hash = hash
		a.submission.hash = hash
	}
	if outcome == "" {
		outcome = a.effect
	}
	if outcome == "" {
		outcome = "unclassified"
	}
	if outcome == "unclassified" {
		MarkIncomplete()
	}
	a.submission.last = outcome
	if a.call != nil {
		a.call.poolOutcome = outcome
	}
	a.submission.admitted = a.submission.admitted || a.effect == "admitted"
	attrs := append(a.attrs(), attribute.String("admission.outcome", outcome),
		attribute.Int("admission.validation_attempts", a.validations))
	_, span := StartAt(
		context.Background(),
		"tx.admission.attempt",
		a.started,
		attrs...)
	span.End()
	if a.automatic {
		a.submission.Finish("")
		a.submission.group.Finish()
	}
}
