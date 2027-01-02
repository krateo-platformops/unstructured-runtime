package controller

import (
	"time"

	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	"golang.org/x/time/rate"
)

// queueMark is the value in Controller.items: which event the mark stands for, and what is known about it.
//
// items holds one mark per event type and object, so that an event isn't queued while the same one waits.
// Some events are queued without a mark (scheduleObserve). When a pass deleted the mark whoever had set it,
// such a pass took away the mark of the periodic look that was still waiting, and the next resync queued a
// second one. The two then deleted each other's mark for as long as the wait was longer than the resync
// interval: with 2,000 objects most of them stood in the row twice (#201).
//
// EVERY MARK HAS AN EVENT THAT WAITS, IS PARKED OR RUNS. A mark without one would keep the object's periodic
// looks out of the queue until the process restarts, which is worse than a look too many. So a mark and its
// event's place in the queue change together, under marksMu, and whatever drops a queued event without a pass
// has to release its mark or hand it over.
//
// A CHANGE IS NEVER DROPPED BECAUSE OF A MARK. A periodic look is, because the waiting event does the same
// work. A change moves the waiting event to the front (queueChange), or asks for one more pass when the
// event's pass has already read the object.
type queueMark struct {
	event ctrlevent.Event
	// changed: the object was changed while the event waited, or the change queued it.
	changed bool
	// running: the event's pass has begun, so it may have read the object already.
	running bool
	// next is the latest change made while running, the zero Event if there was none. It keeps the time of the
	// change: a Create made for it is compared with the time of the last successful create (createSuperseded).
	next ctrlevent.Event
	wait waitKind
}

// waitKind is why a queued event is held back.
type waitKind int

const (
	noWait waitKind = iota
	// pauseWait follows a failure or a handler's RequeueAfter. It assumes that the object stays as it is, so
	// a change ends it.
	pauseWait
	// limitWait is the rate-limit governor's. It is about the server, so a change does not end it.
	limitWait
)

// A change ends the pause after a failure, but something that rewrites an object without end must not turn
// the pause off. Each object may end pausesEnded pauses in a row, as many as an event has retries by default:
// enough for a person who mends a value step by step. After that it is one every pauseEndedEvery, the longest
// pause of the Krateo controllers, so that changes add at most one try per longest pause.
const (
	pausesEnded     = 5
	pauseEndedEvery = time.Minute
)

func markOf(ev ctrlevent.Event) queueMark { return queueMark{event: ev} }

// mark returns the mark for ev's type and object. Callers hold marksMu.
func (c *Controller) mark(ev ctrlevent.Event) (dig string, m queueMark, ok bool) {
	dig = ctrlevent.DigestForEvent(ev)
	v, ok := c.items.Load(dig)
	if ok {
		m = v.(queueMark)
	}
	return dig, m, ok
}

// claimMark sets ev's mark, unless another event of the same type and object already waits.
func (c *Controller) claimMark(dig string, ev ctrlevent.Event) bool {
	_, loaded := c.items.LoadOrStore(dig, markOf(ev))
	return !loaded
}

// moveMark hands from's mark to to, which takes from's place in the object gate. from never runs.
func (c *Controller) moveMark(from, to ctrlevent.Event) {
	c.marksMu.Lock()
	defer c.marksMu.Unlock()
	if dig, m, ok := c.mark(to); ok && m.event == from {
		m.event = to
		c.items.Store(dig, m)
	}
}

// queueOnce queues ev unless an event of the same type and object waits or runs, and reports whether it did.
func (c *Controller) queueOnce(q priorityqueue.PriorityQueue[any], ev ctrlevent.Event, priority int) bool {
	c.marksMu.Lock()
	defer c.marksMu.Unlock()
	if !c.claimMark(ctrlevent.DigestForEvent(ev), ev) {
		return false
	}
	q.AddWithOpts(priorityqueue.AddOpts{Priority: priority}, ev)
	return true
}

// queueNew queues ev for an object the informer has just begun to hold. An event of the same type that waits or
// runs by then is an earlier object's: its pass may already have found the name free, so it can't stand in for
// this one.
func (c *Controller) queueNew(q priorityqueue.PriorityQueue[any], ev ctrlevent.Event, priority int) {
	c.marksMu.Lock()
	defer c.marksMu.Unlock()
	if !c.claimMark(ctrlevent.DigestForEvent(ev), ev) {
		c.queueChangeLocked(q, ev)
		return
	}
	q.AddWithOpts(priorityqueue.AddOpts{Priority: priority}, ev)
}

// queueChange queues ev for a changed object and returns what it did, for the log. Any number of changes
// makes one pass: the waiting event's, or one more after the pass that runs.
func (c *Controller) queueChange(q priorityqueue.PriorityQueue[any], ev ctrlevent.Event) string {
	c.marksMu.Lock()
	defer c.marksMu.Unlock()
	return c.queueChangeLocked(q, ev)
}

func (c *Controller) queueChangeLocked(q priorityqueue.PriorityQueue[any], ev ctrlevent.Event) string {
	dig, m, ok := c.mark(ev)
	if !ok {
		c.items.Store(dig, queueMark{event: ev, changed: true})
		q.AddWithOpts(priorityqueue.AddOpts{Priority: HighPriority}, ev)
		return "queued"
	}
	if m.running {
		m.next = ev
		c.items.Store(dig, m)
		return "one more pass follows the running one"
	}
	m.changed = true
	done := "the waiting event moves to the front"
	if m.wait != noWait {
		done = "waits out the pause"
	}
	// Forget: the changed object starts with all its retries.
	if m.wait == pauseWait && c.mayEndPause(ev.ObjectRef) && q.TakeDelayed(m.event) {
		q.Forget(m.event)
		m.wait = noWait
		q.AddWithOpts(priorityqueue.AddOpts{Priority: HighPriority}, m.event)
		done = "the pause ends"
	} else {
		// Not in the queue: a worker has just taken it and reads the object next, or it is parked and
		// requeueParked looks at changed.
		q.Raise(m.event, HighPriority)
	}
	c.items.Store(dig, m)
	return done
}

// mayEndPause takes one of the object's pauses to end, if it has one left.
func (c *Controller) mayEndPause(ref objectref.ObjectRef) bool {
	l, _ := c.pauseEnds.LoadOrStore(ref2key(ref), rate.NewLimiter(rate.Every(pauseEndedEvery), pausesEnded))
	return l.(*rate.Limiter).Allow()
}

// beginPass notes that ev's pass begins: a change from now on needs another one. It reports whether the
// pass acts on a change.
func (c *Controller) beginPass(ev ctrlevent.Event) (changed bool) {
	c.marksMu.Lock()
	defer c.marksMu.Unlock()
	dig, m, ok := c.mark(ev)
	if !ok || m.event != ev {
		return false
	}
	m.running, m.wait = true, noWait
	c.items.Store(dig, m)
	return m.changed
}

// requeueParked queues what waited for another pass of its object.
func (c *Controller) requeueParked(p parkedEvent) {
	c.marksMu.Lock()
	defer c.marksMu.Unlock()
	if dig, m, ok := c.mark(p.event); ok && m.event == p.event {
		if m.changed {
			p.priority = HighPriority
		}
		m.wait = noWait
		c.items.Store(dig, m)
	}
	c.queue.AddWithOpts(priorityqueue.AddOpts{Priority: p.priority}, p.event)
}
