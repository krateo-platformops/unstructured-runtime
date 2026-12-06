package controller

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// RETRACTING A READY THE RUNTIME WROTE (unstructured-runtime#172).
//
// The runtime writes some Ready reasons itself, not the handler: the pause short-circuit
// (Ready=True or Unknown / ReconcilePaused), CreateWithheldByPolicy, CreateNotDeclared and
// UpdateNotDeclared. Nothing used to retract them once their cause was gone. A pass whose handler
// returned no Ready left them in place, so Unknown/ReconcilePaused with observedGeneration ==
// generation stayed after the annotation was removed and a consumer read a settled, deliberate state
// while nothing reconciled.
//
// THE RULE. A pass that is not short-circuited by the pause never leaves a runtime-owned Ready it did
// not itself re-derive: the stored one becomes Ready=Unknown/NotObserved, and the usual contract
// (the handler's Observe sets Ready) takes over.
//
// WHERE IT IS APPLIED. Every status write of a pass goes through patchStatus. A write that sets
// Ready (opts.WritesReady) is the pass's own verdict and is left alone, which is also what keeps a
// pass that re-derives the same reason from writing an intermediate NotObserved: one write, the final
// value, lastTransitionTime kept by condition.Upsert. A write that does NOT set Ready, on an object
// whose stored Ready is runtime-owned, carries the reset in the same patch. A pass that wrote no
// status at all is covered by retractUnwritten, run when the pass ends.
//
// WHAT THE RESET DOES NOT DO. It does not stamp status.observedGeneration (NotObserved is not a
// verdict, and the field is only ever raised), and it writes no digest: it is a write that sets Ready,
// so the tools layer removes status.observedAnnotationsDigest (judged-annotations rule 2d).

// runtimeOwnedReady reports whether c is a Ready condition whose reason only the runtime writes: the
// stored value is the runtime's statement, and a handler that returns no Ready will not replace it.
// Reasons the handler may also write (Creating, Deleting, Available, Unavailable, ZeroEvidence) are
// handler-owned and never match. The create-outcome reasons and ObserveFailed are the runtime's too
// but are deliberately not retracted here: they are re-derived or escalated from the stored value on
// the passes that matter (createoutcome_escalation.go reads it).
func runtimeOwnedReady(c metav1.Condition) bool {
	if c.Type != condition.TypeReady {
		return false
	}
	switch c.Reason {
	case condition.ReasonReconcilePausedReady:
		return c.Status == metav1.ConditionTrue || c.Status == metav1.ConditionUnknown
	case managementpolicy.ReasonCreateWithheld, managementpolicy.ReasonCreateNotDeclared, managementpolicy.ReasonUpdateNotDeclared:
		return true
	}
	return false
}

// retractRuntimeReady resets, in memory on el, a stored runtime-owned Ready to Unknown/NotObserved,
// and a Synced that is still the pause's (False/ReconcilePaused) to Synced=Unknown/NotObserved. It
// reports whether it changed anything. Synced is replaced only here, with the Ready: the write that
// retracts a paused Ready must not leave the paused Synced beside it.
func retractRuntimeReady(el *unstructured.Unstructured) (bool, error) {
	var stale *metav1.Condition
	var syncedPaused bool
	for _, have := range unstructuredtools.GetConditions(el) {
		have := have
		switch {
		case runtimeOwnedReady(have):
			stale = &have
		case have.Type == condition.TypeSynced && have.Status == metav1.ConditionFalse && have.Reason == condition.ReasonReconcilePaused:
			syncedPaused = true
		}
	}
	if stale == nil {
		return false, nil
	}
	conds := []metav1.Condition{condition.ReadyNotObserved(fmt.Sprintf(
		"the runtime has no current verdict for this object: the previous runtime-owned state (%s) ended and nothing has judged it since", stale.Reason))}
	if syncedPaused {
		conds = append(conds, condition.SyncedNotObserved(
			"reconciliation is no longer paused and this pass has not recorded its outcome yet"))
	}
	if err := unstructuredtools.SetConditions(el, conds...); err != nil {
		return false, err
	}
	return true, nil
}

// passWrites records, for one pass, whether any status write was made.
type passWrites struct{ wrote atomic.Bool }

type passStatusWritesKey struct{}

func withStatusWrites(ctx context.Context) (context.Context, *passWrites) {
	w := &passWrites{}
	return context.WithValue(ctx, passStatusWritesKey{}, w), w
}

func statusWritesFrom(ctx context.Context) *passWrites {
	w, _ := ctx.Value(passStatusWritesKey{}).(*passWrites)
	return w
}

// patchStatus is tools.PatchStatusConditions for every status write of a pass that is not
// short-circuited by the pause: it carries the retraction (see the comment above) and records that
// the pass wrote.
func (c *Controller) patchStatus(ctx context.Context, el *unstructured.Unstructured, opts tools.UpdateOptions) (*unstructured.Unstructured, error) {
	if !opts.WritesReady {
		if changed, err := retractRuntimeReady(el); err == nil && changed {
			opts.WritesReady = true
			opts.ObservedAnnotationsDigest = ""
		}
	}
	res, err := tools.PatchStatusConditions(ctx, el, opts)
	if err == nil {
		if w := statusWritesFrom(ctx); w != nil {
			w.wrote.Store(true)
		}
	}
	return res, err
}

// retractUnwritten covers a pass that made no status write at all (a follow-up enqueued with nothing
// to persist, a deferral already recorded, a confirmation that has not converged): the stored
// runtime-owned Ready would otherwise outlive the pause or the policy that justified it. It reads
// the object fresh, because the pass's own copies are not the stored state any more.
func (c *Controller) retractUnwritten(ctx context.Context, ref objectref.ObjectRef, w *passWrites) {
	if w == nil || w.wrote.Load() {
		return
	}
	el, err := c.fetch(ctx, ref, false)
	if err != nil {
		return // gone, or unreadable: there is nothing to retract on an object we cannot read
	}
	changed, err := retractRuntimeReady(el)
	if err != nil || !changed {
		return
	}
	_, _ = c.patchStatus(ctx, el, tools.UpdateOptions{
		Pluralizer:    c.pluralizer,
		DynamicClient: c.dynamicClient,
		WritesReady:   true,
	})
}
