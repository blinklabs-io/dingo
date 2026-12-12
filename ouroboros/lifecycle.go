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

package ouroboros

import (
	"context"
	"sync"

	"github.com/blinklabs-io/dingo/event"
	"github.com/prometheus/client_golang/prometheus"
)

// trackingRegisterer wraps the node's Prometheus registry and remembers every
// collector registered through it, so an Ouroboros can hand all of them back
// on Close.
//
// Tracking rather than keeping named handles for each metric is deliberate:
// collectors get added to this package regularly, and a hand-maintained list
// would silently fall behind. Since a missed collector means promauto panics
// on duplicate registration the next time a live restore rebuilds Ouroboros,
// the bookkeeping has to be automatic to be safe.
//
// A nil inner registerer is supported and makes every method a no-op, matching
// promauto.With(nil) semantics used elsewhere for metrics-disabled builds.
type trackingRegisterer struct {
	inner      prometheus.Registerer
	mu         sync.Mutex
	collectors []prometheus.Collector
}

func newTrackingRegisterer(inner prometheus.Registerer) *trackingRegisterer {
	return &trackingRegisterer{inner: inner}
}

func (r *trackingRegisterer) Register(c prometheus.Collector) error {
	if r == nil || r.inner == nil {
		return nil
	}
	if err := r.inner.Register(c); err != nil {
		return err
	}
	r.mu.Lock()
	r.collectors = append(r.collectors, c)
	r.mu.Unlock()
	return nil
}

func (r *trackingRegisterer) MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		if err := r.Register(c); err != nil {
			panic(err)
		}
	}
}

func (r *trackingRegisterer) Unregister(c prometheus.Collector) bool {
	if r == nil || r.inner == nil {
		return false
	}
	ok := r.inner.Unregister(c)
	r.mu.Lock()
	for i, tracked := range r.collectors {
		if tracked == c {
			r.collectors = append(r.collectors[:i], r.collectors[i+1:]...)
			break
		}
	}
	r.mu.Unlock()
	return ok
}

// unregisterAll hands every tracked collector back to the underlying registry
// and forgets them, leaving the registry able to accept an identically-named
// collector from a replacement Ouroboros.
func (r *trackingRegisterer) unregisterAll() {
	if r == nil || r.inner == nil {
		return
	}
	r.mu.Lock()
	collectors := r.collectors
	r.collectors = nil
	r.mu.Unlock()
	for _, c := range collectors {
		r.inner.Unregister(c)
	}
}

// subscription records one EventBus registration made by this Ouroboros on its
// own behalf, so Close can take it back off a bus that outlives the instance.
type subscription struct {
	eventType event.EventType
	id        event.EventSubscriberId
}

// subscribeTracked subscribes and records the registration for Close.
func (o *Ouroboros) subscribeTracked(
	eventType event.EventType,
	handler event.EventHandlerFunc,
) {
	if o.eventBus == nil {
		return
	}
	id := o.eventBus.SubscribeFunc(eventType, handler)
	o.subscriptionsMu.Lock()
	o.subscriptions = append(
		o.subscriptions,
		subscription{eventType: eventType, id: id},
	)
	o.subscriptionsMu.Unlock()
}

// Recovery notifications must remain subscribed when their handler stalls;
// Close still owns removal and releases blocked publishers.
func (o *Ouroboros) subscribeTrackedLossless(
	eventType event.EventType,
	handler event.EventHandlerFunc,
) {
	if o.eventBus == nil {
		return
	}
	id := o.eventBus.SubscribeFuncWithBufferPolicy(
		eventType,
		event.DefaultSubscriberBuffer,
		event.SubscriberBackpressureBlock,
		handler,
	)
	o.subscriptionsMu.Lock()
	o.subscriptions = append(
		o.subscriptions,
		subscription{eventType: eventType, id: id},
	)
	o.subscriptionsMu.Unlock()
}

// Close releases everything this Ouroboros owns that outlives it: EventBus
// subscriptions, Prometheus collectors, in-flight Leios endorser-block writes
// and the optional persistence GC worker, and the ledger snapshots held by
// acquired LocalStateQuery sessions.
//
// It exists because Ouroboros takes its dependencies at construction and so
// cannot be retained across a live snapshot/restore. That operation discards
// and rebuilds the ledger state, mempool, chainsync state, connection manager
// and peer governor, so it must discard and rebuild Ouroboros too — and the
// EventBus and Prometheus registry it was sharing both survive the cycle.
// Without this, each restore would leave stale handlers permanently attached
// and the replacement's metric registration would panic on duplicates.
//
// Close is idempotent, so node shutdown and an explicit live-restore teardown
// can both call it.
func (o *Ouroboros) Close() error {
	return o.close()
}

func (o *Ouroboros) close() error {
	// The ChainSync Jumping driver's goroutines read the dependencies a
	// live restore closes next.
	o.outboundChainsyncLifecycle.close()

	// The lifecycle lock is held only to refuse later writes, never across
	// the handler wait below: a handler mid-publish registers its write under
	// the read side of this lock, so holding it exclusively while waiting for
	// that handler would deadlock. Registered writes are waited for after the
	// handlers, under the lock again.
	o.leiosPersistLifecycleMu.Lock()
	o.leiosPersistMu.Lock()
	o.leiosPersistClosed = true
	o.leiosPersistMu.Unlock()
	o.leiosPersistLifecycleMu.Unlock()

	o.leiosValidationMu.Lock()
	o.leiosValidationClosed = true
	o.leiosValidationDeferredHeader = nil
	if o.leiosValidationCancel != nil {
		o.leiosValidationCancel()
	}
	o.leiosValidationMu.Unlock()
	o.leiosValidationWG.Wait()
	// Cancel admission-recovery publication before waiting for EventBus
	// handlers. A timer that fired concurrently with Close must not keep
	// shutdown waiting on an ordered-lane enqueue.
	o.stopFutureHeaderResyncs()
	o.stopHeldTipRefresher()
	o.subscriptionsMu.Lock()
	subs := o.subscriptions
	o.subscriptions = nil
	o.subscriptionsMu.Unlock()
	var closeErr error
	if o.eventBus != nil {
		// One deadline covers every handler: a handler stuck in a store
		// write must not hang shutdown. Each unsubscribe still takes effect
		// when the wait is abandoned.
		ctx, cancel := context.WithTimeout(
			context.Background(),
			leiosPersistShutdownDrainTimeout,
		)
		for _, sub := range subs {
			// Wait for the handler, not just unsubscribe: Close is called on
			// the live restore path immediately before the ledger state,
			// mempool and chainsync state this instance holds are closed
			// and replaced. Returning while a handler is still mid-flight
			// would let it touch a closed dependency.
			if err := o.eventBus.UnsubscribeAndWaitContext(
				ctx, sub.eventType, sub.id,
			); err != nil {
				closeErr = ErrLeiosPersistDrainUnconfirmed
			}
		}
		cancel()
	}
	o.leiosPersistLifecycleMu.Lock()
	drained := o.stopLeiosPersistenceWorkers(leiosPersistShutdownDrainTimeout)
	o.leiosPersistLifecycleMu.Unlock()
	if !drained {
		closeErr = ErrLeiosPersistDrainUnconfirmed
	}
	o.closeLocalStateQuerySessions()
	o.registerer.unregisterAll()
	return closeErr
}
