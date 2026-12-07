package controller

import (
	plumbingconditions "github.com/krateo-platformops/plumbing/conditions"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// statusOptions are the options of a status.conditions patch, carrying the observedGeneration a
// HANDLER asked to stamp with its verdict (ExternalObservation.ObservedGeneration or
// CreateResult.ObservedGeneration, core-provider#831).
//
// The stamp is passed on only when the conditions being written carry a Ready: observedGeneration
// means "the generation the stored conditions describe", and a reader that trusts Ready once
// observedGeneration == generation would read a stale Ready as that generation's verdict. A handler
// that sets the generation but returns no Ready has not said what it judged, so the stamp is
// dropped rather than written beside whatever Ready was stored. Zero is no stamp.
//
// The handler's ObservedAnnotationsDigest follows the same rule and is passed on under the same
// condition, for the same reason: it describes the Ready beside it.
func (c *Controller) statusOptions(handlerGeneration int64, handlerDigest string, handlerConditions []metav1.Condition) tools.UpdateOptions {
	opts := tools.UpdateOptions{
		Pluralizer:     c.pluralizer,
		DynamicClient:  c.dynamicClient,
		ConditionTypes: typesOf(handlerConditions),
	}
	if hasConditionType(handlerConditions, condition.TypeReady) {
		if handlerGeneration > 0 {
			opts.ObservedGeneration = handlerGeneration
		}
		opts.ObservedAnnotationsDigest = handlerDigest
		opts.WritesReady = true
	}
	return opts
}

// stampedReady returns cond with its own observedGeneration set to gen: the runtime's own verdicts
// stamp the generation they judged on the condition as well as on the status (core-provider#831).
func stampedReady(cond metav1.Condition, gen int64) metav1.Condition {
	cond.ObservedGeneration = gen
	return cond
}

// pausedReady is the Ready condition the pause short-circuit writes, and the generation it stamps
// (0: none), for el as fetched for this pass (core-provider#831).
//
//   - a spec change is pending behind the pause (metadata.generation is ahead of
//     status.observedGeneration), or Ready is already stored as Unknown/ReconcilePaused: Ready is
//     Unknown/ReconcilePaused and status.observedGeneration is stamped to metadata.generation in the
//     same patch;
//   - otherwise Ready=True/ReconcilePaused as before, with no stamp.
//
// THE STORED UNKNOWN IS WHAT KEEPS IT PENDING. The stamp makes the two generations equal, so on the
// next paused pass the generation test no longer sees a pending change; without the stored-Unknown
// arm the second pass would flip Ready back to True and the pause would report a verdict for a spec
// it never applied. It clears only by the annotation being removed, and what clears it is the
// RUNTIME, not the handler (unstructured-runtime#172): the first pass that is not short-circuited by
// the pause retracts a stored Ready whose reason the runtime wrote (retract.go), to
// Ready=Unknown/NotObserved with no observedGeneration stamp and no annotations digest, in the same
// status write as the pass's own conditions. A handler that returns no Ready therefore cannot leave
// Unknown/ReconcilePaused (or True/ReconcilePaused) standing at observedGeneration == generation as
// a settled state while nothing reconciles; a handler that does return a Ready replaces it as before.
func pausedReady(el *unstructured.Unstructured) (metav1.Condition, int64) {
	gen := el.GetGeneration()
	pending := gen > tools.StatusObservedGeneration(el)
	for _, have := range unstructuredtools.GetConditions(el) {
		if have.Type == condition.TypeReady && have.Status == metav1.ConditionUnknown && have.Reason == condition.ReasonReconcilePausedReady {
			pending = true
		}
	}
	if !pending {
		return condition.ReadyPaused(), 0
	}
	return condition.ReadyPausedPending(gen), gen
}

// judgedDigest is the digest of the judged annotations of el (conditions.JudgedAnnotationsDigest). It
// is the one place the runtime computes a stamp, and it takes the object the verdict is decided from:
// callers pass the object they fetched BEFORE the handler ran, never the re-fetched write target.
func judgedDigest(el *unstructured.Unstructured) string {
	return plumbingconditions.JudgedAnnotationsDigest(el.GetAnnotations())
}
