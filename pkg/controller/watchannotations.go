package controller

import (
	"github.com/krateo-platformops/plumbing/conditions"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
)

// DefaultWatchAnnotations is the annotation watch set a controller built by the builder starts with
// (builder.WithWatchAnnotations adds to it). It lives here, beside the UpdateFunc that walks it, so the
// tests drive the real set through the real UpdateFunc instead of a copy of it.
func DefaultWatchAnnotations() ctrlevent.AnnotationEvents {
	w := ctrlevent.NewAnnotationEvents()
	w.Add(ctrlevent.Observe, meta.AnnotationKeyReconciliationPaused, ctrlevent.OnAny, false)
	w.Add(ctrlevent.Create, meta.AnnotationKeyExternalCreatePending, ctrlevent.OnDelete, false)
	// #110 D6 (Diego, 2026-11-18: react at once): an edit of either policy annotation is an
	// annotation-only update, which UpdateFunc ignores unless the annotation is watched (no spec diff),
	// so a new policy used to take effect only at the next resync. Observe on any change applies it
	// now; anything already queued is still checked by the dispatch gate in processItem.
	w.Add(ctrlevent.Observe, meta.AnnotationKeyManagementPolicy, ctrlevent.OnAny, false)
	w.Add(ctrlevent.Observe, meta.AnnotationKeyDeletionPolicy, ctrlevent.OnAny, false)

	// EVERY JUDGED ANNOTATION IS WATCHED (judged-annotations stamp, rule 4). A Ready verdict is stamped
	// with the digest of the judged annotations (status.observedAnnotationsDigest), and a reader treats a
	// stamp that differs from the live digest as "not yet re-judged". An annotation-only edit bumps no
	// generation and queues nothing unless the key is watched, so an unwatched listed key would leave the
	// stamp stale until the next resync. The list is plumbing's, so a key added there is watched here with
	// no change to this file.
	//
	// external-create-pending already carries OnDelete -> Create (above): removing it is how a person
	// clears CreateOutcomeUnanswerable, and the runtime's reaction is an immediate Create. It also needs
	// OnAny -> Observe for every other change. The UpdateFunc returns on the FIRST entry that triggers, so
	// the OnDelete entry above must stay registered first: a delete keeps queuing Create exactly as
	// before, and a set or a changed value (which the OnDelete entry does not match) queues Observe.
	// AddDistinct keeps both; Add would drop the second.
	for _, judged := range conditions.JudgedAnnotations() {
		w.AddDistinct(ctrlevent.Observe, judged.Key, ctrlevent.OnAny)
	}
	return w
}
