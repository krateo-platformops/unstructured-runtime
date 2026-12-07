package controller

import (
	"context"
	"fmt"
	"slices"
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
// THE RULE. A pass that is not short-circuited by the pause retracts a stored runtime-owned Ready
// ONLY WHEN THIS PASS SHOWS ITS CAUSE IS GONE (causeGone): the stored one becomes
// Ready=Unknown/NotObserved, and the usual contract (the handler's Observe sets Ready) takes over.
// A cause that still holds, or cannot be told, leaves the Ready and its digest untouched.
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

// runtimeOwnedReady reports whether c is a Ready condition whose reason the runtime writes: the
// stored value is a statement about a CAUSE (the pause, the management policy, the declared verbs),
// and a handler that returns no Ready will not replace it. Reasons the handler may also write
// (Creating, Deleting, Available, Unavailable, ZeroEvidence) never match. The create-outcome reasons
// and ObserveFailed are the runtime's too but are deliberately not retracted here: they are
// re-derived or escalated from the stored value on the passes that matter
// (createoutcome_escalation.go reads it).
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

// causeGone reports whether THIS pass shows that the cause behind the stored runtime-owned Ready c is
// gone. A reason means the same whoever wrote it, so a handler-written one follows the same test.
//
//   - ReconcilePaused: the pass is past the pause short-circuit, so the annotation is gone.
//   - CreateNotDeclared / UpdateNotDeclared: the verbs this pass's handler declared (asked once,
//     after the pause, and carried in the context) now include create / update. When asking failed,
//     or the handler gives no verb information, the pass has none (nil) and the cause is UNKNOWN:
//     the Ready is left, because retracting a cause that still holds makes Ready flap
//     terminal -> converging -> terminal with nothing changed.
//   - CreateWithheldByPolicy: the cause is "absent AND create withheld" (worker.go createWithheld),
//     so it is gone when this pass's management decision, the one the pass itself uses
//     (decisionFor), now permits create, OR when this pass observed the resource as existing
//     (observedExists, unstructured-runtime#182: a resource created outside Krateo and observed under
//     an observe-only policy). A pass that did not observe (observedExists false) says nothing.
func causeGone(ctx context.Context, el *unstructured.Unstructured, c metav1.Condition, observedExists bool) bool {
	dec := decisionFor(ctx, el)
	switch c.Reason {
	case condition.ReasonReconcilePausedReady:
		return true
	case managementpolicy.ReasonCreateNotDeclared:
		return dec.Declared != nil && dec.Why(managementpolicy.Create) != managementpolicy.NotDeclared
	case managementpolicy.ReasonUpdateNotDeclared:
		return dec.Declared != nil && dec.Why(managementpolicy.Update) != managementpolicy.NotDeclared
	case managementpolicy.ReasonCreateWithheld:
		return dec.May(managementpolicy.Create) || observedExists
	}
	return false
}

// retractRuntimeReady resets, in memory on el, a stored runtime-owned Ready whose cause is gone (causeGone) to Unknown/NotObserved,
// and a Synced that is still the pause's (False/ReconcilePaused) to Synced=Unknown/NotObserved. It
// reports whether it changed anything. Synced is replaced only here, with the Ready: the write that
// retracts a paused Ready must not leave the paused Synced beside it.
func retractRuntimeReady(ctx context.Context, el *unstructured.Unstructured) (bool, error) {
	types, err := retractRuntimeReadyTypes(ctx, el)
	return len(types) > 0, err
}

// retractRuntimeReadyTypes is retractRuntimeReady returning the condition types it set on el (none
// when it changed nothing), which are the types the write that persists it must apply.
func retractRuntimeReadyTypes(ctx context.Context, el *unstructured.Unstructured) ([]string, error) {
	var stale *metav1.Condition
	var syncedPaused bool
	// What THIS pass's Observe answered, recorded by handleObserve on the pass record (#182).
	observedExists := statusWritesFrom(ctx).observedExists()
	for _, have := range unstructuredtools.GetConditions(el) {
		have := have
		switch {
		case runtimeOwnedReady(have):
			if causeGone(ctx, el, have, observedExists) {
				stale = &have
			}
		case have.Type == condition.TypeSynced && have.Status == metav1.ConditionFalse && have.Reason == condition.ReasonReconcilePaused:
			syncedPaused = true
		}
	}
	if stale == nil {
		return nil, nil
	}
	conds := []metav1.Condition{condition.ReadyNotObserved(fmt.Sprintf(
		"the runtime has no current verdict for this object: the previous runtime-owned state (%s) ended and nothing has judged it since", stale.Reason))}
	if syncedPaused {
		conds = append(conds, condition.SyncedNotObserved(
			"reconciliation is no longer paused and this pass has not recorded its outcome yet"))
	}
	if err := setConditions(el, conds...); err != nil {
		return nil, err
	}
	return typesOf(conds), nil
}

// passWrites records, for one pass, whether any status write was made.
type passWrites struct {
	wrote atomic.Bool
	// exists is set once, by handleObserve, when this pass's Observe answered ResourceExists=true.
	// It stays false for a pass that did not observe or observed the resource absent.
	exists atomic.Bool
}

// observedExists reports whether this pass's Observe found the resource. Safe on a nil record.
func (w *passWrites) observedExists() bool { return w != nil && w.exists.Load() }

// recordObserved records, on the pass record in ctx, that this pass's Observe found the resource.
func recordObserved(ctx context.Context, observation ExternalObservation) {
	if w := statusWritesFrom(ctx); w != nil && observation.ResourceExists {
		w.exists.Store(true)
	}
}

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
		if retracted, err := retractRuntimeReadyTypes(ctx, el); err == nil && len(retracted) > 0 {
			opts.WritesReady = true
			opts.ObservedAnnotationsDigest = ""
			opts.ConditionTypes = appendTypes(opts.ConditionTypes, retracted...)
		}
	}
	// EVERY RUNTIME STATUS WRITE NAMES THE TYPES IT SET (#174). `el` can predate a handler call of
	// this pass, so the types it carries but this write did not set are stale and must not be sent;
	// tools.PatchStatusConditions merges the named ones onto the stored array. A write that names
	// none is a bug in the caller, and is refused rather than sent as "everything".
	if len(opts.ConditionTypes) == 0 {
		return el, fmt.Errorf("status write for %s/%s names no condition types: refusing to send the caller's whole status.conditions", el.GetNamespace(), el.GetName())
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
	retracted, err := retractRuntimeReadyTypes(ctx, el)
	if err != nil || len(retracted) == 0 {
		return
	}
	_, _ = c.patchStatus(ctx, el, tools.UpdateOptions{
		Pluralizer:     c.pluralizer,
		DynamicClient:  c.dynamicClient,
		WritesReady:    true,
		ConditionTypes: retracted,
	})
}

var (
	readySyncedTypes = []string{condition.TypeReady, condition.TypeSynced}
	syncedTypes      = []string{condition.TypeSynced}
)

// typesOf returns the distinct types of conds, in order.
func typesOf(conds []metav1.Condition) []string {
	var out []string
	for _, c := range conds {
		out = appendTypes(out, c.Type)
	}
	return out
}

// appendTypes returns have with each of more that it does not already hold. It never aliases have.
func appendTypes(have []string, more ...string) []string {
	out := append([]string(nil), have...)
	for _, m := range more {
		if !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	return out
}

// syncedAndReady is the types of a write that always sets Synced and sets Ready when ready.
func syncedAndReady(ready bool) []string {
	if ready {
		return readySyncedTypes
	}
	return syncedTypes
}

// withSynced adds Synced to the types opts applies: the create-success writes set the handler's
// conditions and, unless the handler gave one, the runtime's Synced.
func withSynced(opts tools.UpdateOptions) tools.UpdateOptions {
	opts.ConditionTypes = appendTypes(opts.ConditionTypes, condition.TypeSynced)
	return opts
}
