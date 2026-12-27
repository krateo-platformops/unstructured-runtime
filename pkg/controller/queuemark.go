package controller

import (
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
)

// queueMark is the value in Controller.items: which queued event the mark stands for.
//
// items holds one mark per event type and object, so that an event isn't queued while the same one waits.
// Some events are queued without a mark (scheduleObserve, a watched annotation). When a pass deleted the
// mark whoever had set it, such a pass took away the mark of the periodic look that was still waiting, and
// the next resync queued a second one. The two then deleted each other's mark for as long as the wait was
// longer than the resync interval: with 2,000 objects most of them stood in the row twice (#201).
//
// EVERY MARK HAS AN EVENT THAT WAITS, IS PARKED OR RUNS. A mark without one would keep the object's periodic
// looks out of the queue until the process restarts, which is worse than a look too many. So whatever drops
// a queued event without a pass has to release its mark or hand it over.
type queueMark struct{ queuedAt int64 }

func markOf(ev ctrlevent.Event) queueMark {
	if ev.QueuedAt.IsZero() {
		return queueMark{}
	}
	return queueMark{queuedAt: ev.QueuedAt.UnixNano()}
}

// releaseMark deletes ev's own mark at the end of its pass. covered says that the mark is another event's,
// which still waits; it stays.
func (c *Controller) releaseMark(dig string, ev ctrlevent.Event) (covered bool) {
	if c.items.CompareAndDelete(dig, markOf(ev)) {
		return false
	}
	_, covered = c.items.Load(dig)
	return covered
}

// claimMark sets ev's mark, unless another event of the same type and object already waits.
func (c *Controller) claimMark(dig string, ev ctrlevent.Event) bool {
	_, loaded := c.items.LoadOrStore(dig, markOf(ev))
	return !loaded
}

// moveMark hands from's mark to to, which takes from's place in the object gate. from never runs.
func (c *Controller) moveMark(from, to ctrlevent.Event) {
	c.items.CompareAndSwap(ctrlevent.DigestForEvent(to), markOf(from), markOf(to))
}
