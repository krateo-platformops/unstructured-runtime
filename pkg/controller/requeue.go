package controller

import (
	"errors"
	"time"
)

// RequeueAfter is what an ExternalClient's Observe returns to say: "I could not complete this pass
// because of a condition that is passing, I have verified that it is passing, run me again after
// about this long, and record nothing about the object meanwhile."
//
// WHAT THE RUNTIME DOES with it, from Observe:
//
//   - writes NO condition: not Ready, not Synced. Both stay exactly as the last pass left them;
//   - records NO event, and counts no observe failure in the metrics;
//   - logs once at Info, with the cause and the delay;
//   - requeues after max(after, MinRecheckAfter), like a handler's RecheckAfter: not rate-limited,
//     and not counted toward NumRequeues, so it never spends the retry budget and never grows the
//     item's backoff (the pass counts as deferred, not failed);
//   - drops a periodic look that arrives while the requeue waits. A change of the object (its spec, a
//     watched annotation) ends the wait, a limited number of times in a row (mayEndPause).
//
// cause is wrapped, so errors.Is and errors.As see it, and it is what the Info line prints.
//
// WHEN TO USE IT. Only for a transient condition the handler has POSITIVELY VERIFIED, by a check
// whose answer is not the error itself. The example it was made for: a chart's `lookup` failed on a
// kind the apiserver does not serve, and a fresh discovery call confirms the kind is not served right
// now (core-provider#797).
//
// THE MISUSE RISK, stated plainly: RequeueAfter turns a failure into silence. Ready and Synced keep
// claiming whatever they claimed before, and nothing is logged above Info, so an error returned this
// way is invisible to every consumer of the object's conditions. It is NOT a way to avoid showing an
// error the handler would rather not show, and NOT a retry for an error whose cause is unknown. A
// condition that does not clear by itself would be requeued forever with nothing on the object
// saying so; a handler that uses this owes its own bound (a deadline after which it returns the
// plain error), because the runtime does not impose one.
//
// ONLY OBSERVE HONOURS IT. Create, Update and Delete (and the Observe the runtime runs to check
// existence for incomplete-create recovery) treat it as the plain error it wraps: the cause is
// returned unchanged, with the usual condition writes, event and backoff. A Delete, in particular,
// must not lose its finalizer handling to a quiet requeue.
func RequeueAfter(cause error, after time.Duration) error {
	if after < MinRecheckAfter {
		after = MinRecheckAfter
	}
	return &requeueAfter{after: after, priority: LowPriority, cause: cause}
}

// IsRequeueAfter reports whether err (or anything it wraps) is a RequeueAfter, and the delay it asks
// for.
func IsRequeueAfter(err error) (time.Duration, bool) {
	var again *requeueAfter
	if errors.As(err, &again) {
		return again.after, true
	}
	return 0, false
}

// isRequeueAfter is IsRequeueAfter without the delay.
func isRequeueAfter(err error) bool {
	_, ok := IsRequeueAfter(err)
	return ok
}

// plainErrorOutsideObserve is what a handler error becomes outside Observe: a RequeueAfter is
// replaced by its cause, so the phase's ordinary failure handling applies. A RequeueAfter with no
// cause has nothing to preserve and becomes a plain error saying so.
func plainErrorOutsideObserve(err error) error {
	var again *requeueAfter
	if !errors.As(err, &again) {
		return err
	}
	if again.cause != nil {
		return again.cause
	}
	return errors.New("RequeueAfter returned outside Observe, where it is not honoured")
}
