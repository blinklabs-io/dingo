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

package event

import (
	"context"
	"sync"
)

// OrderedQueueSize is the per-event-type buffer behind PublishOrdered. It is
// larger than AsyncQueueSize because an ordered lane is drained by exactly one
// worker rather than by the shared pool, so it has to absorb the same bursts
// with less drain throughput. It is sized to swallow a bulk-sync batch's
// transactions rather than to bound memory tightly. Past this point a
// publisher waits, as it does on a full shared async queue, except through
// PublishOrderedNoWait, which holds the excess in memory.
const OrderedQueueSize = 10000

// orderedLane is one event type's FIFO plus the single worker that drains it.
// One worker is the whole mechanism: the shared async pool cannot preserve
// order because AsyncWorkerPoolSize workers dequeue concurrently and race each
// other into Publish, so two events enqueued in order can be delivered to a
// subscriber in either order.
type orderedLane struct {
	queue chan orderedItem
	// stopCh is the bus stop channel captured when the lane was created.
	// e.stopCh is swapped by a Stop/restart cycle, so the worker must watch
	// the generation it was started under rather than re-reading the field.
	stopCh chan struct{}

	// overflow holds, in order, what PublishOrderedNoWait and AfterOrdered
	// accepted while queue was full. The worker moves it into queue as room
	// appears, and drained is closed when it empties.
	mu       sync.Mutex
	overflow []orderedItem
	drained  chan struct{}
}

type orderedItem struct {
	event Event
	after func()
}

// overflowDrained returns nil when nothing waits in overflow, and otherwise a
// channel that closes when it empties.
func (l *orderedLane) overflowDrained() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.overflow) == 0 {
		return nil
	}
	return l.drained
}

// offer appends item without waiting, and reports whether the queue had no
// room for it.
func (l *orderedLane) offer(item orderedItem) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.overflow) == 0 {
		select {
		case l.queue <- item:
			return false
		default:
		}
		l.drained = make(chan struct{})
	}
	l.overflow = append(l.overflow, item)
	return true
}

func (l *orderedLane) refill() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.overflow) == 0 {
		return
	}
	for len(l.overflow) > 0 {
		select {
		case l.queue <- l.overflow[0]:
			l.overflow[0] = orderedItem{}
			l.overflow = l.overflow[1:]
		default:
			return
		}
	}
	l.overflow = nil
	close(l.drained)
}

// PublishOrdered enqueues an event for asynchronous delivery that preserves
// publisher order. Events published to the same event type are delivered to
// each subscriber in the order they were published, which PublishAsync does
// not promise.
//
// Ordering holds per event type, and only among publishes that are themselves
// ordered: two goroutines publishing concurrently to one type still race to
// enqueue, and nothing is promised across different event types. A single
// producer sequence -- a ledger rollback's transaction undo events followed by
// the next block's transaction events -- is exactly the case this is for.
//
// Like PublishAsync it does not drop for a live subscriber: a full lane makes
// the publisher wait for capacity rather than discarding the event. A stalled
// ordinary subscriber is detached after the delivery timeout, which lets its
// lane make progress for healthy subscribers; a lossless subscription instead
// remains blocked until lifecycle cancellation. Shutdown also releases the
// wait. Returns false when the EventBus is stopped or closed.
//
// Each event type gets its own lane, so a slow subscriber delays only its own
// event type instead of holding up every async event as it would on the shared
// pool.
//
// It returns once the event is enqueued on the lane, not once it has been
// delivered: the lane's worker calls Publish afterwards, on its own schedule.
// A true return means the event was accepted for delivery, and says nothing
// about whether the worker has delivered it yet. Publish, by contrast, hands
// the event to every subscriber before it returns.
//
// A caller that must observe the result of a publish cannot do so by reading
// the subscriber channel non-blockingly -- with a select/default, a len(ch)
// check, or a drain loop that stops at the first empty read. Those report an
// event that is enqueued but not yet delivered as no event at all, which in a
// test turns an assertion into a race against the worker. Publish a barrier
// event through the same lane and block until it comes back instead: the lane
// is a FIFO drained by exactly one worker, so receiving the barrier proves
// every event enqueued before it has already reached the subscriber. Every
// subscriber on that lane receives the barrier too, so give it a Data type
// they skip rather than act on.
//
// See switchBarrier in ouroboros/tests_test.go for the
// pattern, and for why a non-blocking drain is not a wait.
func (e *EventBus) PublishOrdered(eventType EventType, evt Event) bool {
	return e.PublishOrderedContext(context.Background(), eventType, evt)
}

// PublishOrderedContext is PublishOrdered that also abandons the publish when
// ctx is done. An ordinary stalled subscriber is detached after the delivery
// timeout, while a lossless subscriber waits for lifecycle cancellation. A
// caller on a shutdown-critical goroutine -- one something else waits for
// before the EventBus itself stops, such as a LedgerState the node closes while
// keeping the bus running for a live restore -- must pass a context it cancels
// when it needs a shorter bound.
//
// Abandoning is not a drop in the delivery-guarantee sense: the event was
// never accepted, and the false return says so.
func (e *EventBus) PublishOrderedContext(
	ctx context.Context,
	eventType EventType,
	evt Event,
) bool {
	// Check cancellation before accepting anything. Deferring it to the
	// full-lane wait below would let a publish on an already-cancelled
	// context still be enqueued and delivered whenever the lane happens to
	// have room, which is the common case.
	select {
	case <-ctx.Done():
		return false
	default:
	}
	e.stopMu.RLock()
	if e.stopped || e.closed {
		e.stopMu.RUnlock()
		return false
	}
	lane := e.orderedLane(eventType)
	stopCh := lane.stopCh
	// Released before waiting on the lane: shutdown needs stopMu for write,
	// and it is shutdown that releases us.
	e.stopMu.RUnlock()

	// Stay behind what was accepted without waiting.
	for drained := lane.overflowDrained(); drained != nil; {
		select {
		case <-drained:
			drained = lane.overflowDrained()
		case <-stopCh:
			return false
		case <-ctx.Done():
			return false
		}
	}

	select {
	case lane.queue <- orderedItem{event: evt}:
	default:
		// Lane is full: wait for space rather than losing the event.
		if e.metrics != nil {
			e.metrics.asyncEnqueueBlocked.WithLabelValues(string(eventType)).
				Inc()
		}
		select {
		case lane.queue <- orderedItem{event: evt}:
		case <-stopCh:
			return false
		case <-ctx.Done():
			return false
		}
	}

	// shutdown closes stopCh before it marks the bus stopped, so an enqueue
	// can still land in a lane whose worker has already exited. Report that
	// as a failed publish rather than as a delivery that never happens.
	select {
	case <-stopCh:
		return false
	default:
	}
	return true
}

// PublishOrderedNoWait is PublishOrdered for a publisher that must not wait,
// such as one holding a lock. When the lane is full the event is held in
// memory behind it, in order, with no bound: the publisher is not slowed, so
// the backlog grows for as long as publishing outpaces the subscribers.
// Returns false when the EventBus is stopped or closed.
func (e *EventBus) PublishOrderedNoWait(
	eventType EventType,
	evt Event,
) bool {
	return e.offerOrdered(eventType, orderedItem{event: evt})
}

// AfterOrdered runs fn on the event type's lane worker once every event the
// lane accepted before it has completed its delivery attempts. A subscriber
// detached after timing out counts as attempted, so fn is not an
// acknowledgement from every subscriber. It does not wait. The lane delivers
// nothing further until fn returns. fn does not run if the EventBus stops
// first; the false return says it stopped already.
func (e *EventBus) AfterOrdered(eventType EventType, fn func()) bool {
	return e.offerOrdered(eventType, orderedItem{after: fn})
}

func (e *EventBus) offerOrdered(eventType EventType, item orderedItem) bool {
	e.stopMu.RLock()
	defer e.stopMu.RUnlock()
	if e.stopped || e.closed {
		return false
	}
	if e.orderedLane(eventType).offer(item) && e.metrics != nil {
		e.metrics.asyncEnqueueBlocked.WithLabelValues(string(eventType)).Inc()
	}
	return true
}

// orderedLane returns the lane for an event type, creating it and starting its
// worker on first use. The caller must hold stopMu for read and must have
// observed the bus as neither stopped nor closed: that is what makes the
// asyncWg.Add here safe against shutdown's asyncWg.Wait, since shutdown cannot
// take stopMu for write until the caller releases it.
func (e *EventBus) orderedLane(eventType EventType) *orderedLane {
	e.orderedMu.Lock()
	defer e.orderedMu.Unlock()
	if lane, ok := e.orderedLanes[eventType]; ok {
		return lane
	}
	if e.orderedLanes == nil {
		e.orderedLanes = make(map[EventType]*orderedLane)
	}
	lane := &orderedLane{
		queue:  make(chan orderedItem, OrderedQueueSize),
		stopCh: e.stopCh,
	}
	e.orderedLanes[eventType] = lane
	e.asyncWg.Add(1)
	go e.orderedWorker(lane, eventType)
	return lane
}

// orderedWorker drains one lane. There is exactly one per lane, so the order it
// calls Publish in is the order events were enqueued in, and Publish itself
// hands each event to every subscriber before returning.
func (e *EventBus) orderedWorker(lane *orderedLane, eventType EventType) {
	defer e.asyncWg.Done()
	for {
		// Prioritize shutdown before attempting to receive queued work.
		select {
		case <-lane.stopCh:
			return
		default:
		}

		select {
		case <-lane.stopCh:
			return
		case item := <-lane.queue:
			lane.refill()
			// Drop queued work if shutdown began after the dequeue but
			// before Publish ran, so Stop/Close do not deliver buffered
			// events. This matches asyncWorker.
			select {
			case <-lane.stopCh:
				return
			default:
			}
			// A slow in-memory subscriber parks this worker until it
			// drains, which is the backpressure that keeps events from
			// being dropped; shutdown closes stopCh first, releasing any
			// parked delivery.
			if item.after != nil {
				item.after()
				continue
			}
			e.Publish(eventType, item.event)
		}
	}
}

// resetOrderedLanes drops every lane so the next PublishOrdered rebuilds them
// against the current stop channel. Called from shutdown once the previous
// generation's workers have exited.
func (e *EventBus) resetOrderedLanes() {
	e.orderedMu.Lock()
	defer e.orderedMu.Unlock()
	e.orderedLanes = nil
}
