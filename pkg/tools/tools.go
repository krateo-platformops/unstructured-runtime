package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	plumbingconditions "github.com/krateo-platformops/plumbing/conditions"
	contextutils "github.com/krateo-platformops/unstructured-runtime/pkg/context"
	"github.com/krateo-platformops/unstructured-runtime/pkg/pluralizer"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

type UpdateOptions struct {
	Pluralizer    pluralizer.PluralizerInterface
	DynamicClient dynamic.Interface

	// ObservedGeneration, when greater than zero, makes PatchStatusConditions write
	// status.observedGeneration IN THE SAME PATCH as status.conditions (core-provider#831). Zero is
	// "no stamp" and is today's behaviour; generations start at 1, so zero cannot be a real value.
	// It never LOWERS the value the object already carries (read from el). It is ignored by every
	// other function in this package, and a patch that writes no conditions writes no stamp either
	// (see the guard in PatchStatusConditions): a stamp must never land without the verdict it
	// belongs to.
	ObservedGeneration int64

	// ObservedAnnotationsDigest, when not empty, makes PatchStatusConditions write
	// status.observedAnnotationsDigest IN THE SAME PATCH as status.conditions, and only when those
	// conditions carry a Ready: the stamp says "the Ready stored by this write was decided with these
	// annotations in view", so a write with no Ready (a Synced-only write) never carries one, whatever
	// the caller passed. Empty is "no stamp" and is today's behaviour.
	//
	// The value is the caller's to get right, and it is NEVER computed here: it must be
	// conditions.JudgedAnnotationsDigest of the annotations of the object the verdict was COMPUTED FROM
	// (with that pass's own annotation writes applied), not of `el`, which several callers re-fetch to
	// have a fresh write target. A digest taken from the write target would stamp a concurrent human
	// edit as judged. It is ignored by every other function in this package.
	ObservedAnnotationsDigest string

	// WritesReady says this write carries a Ready that THIS pass decided (written or deliberately kept
	// by the pass), as opposed to a Synced-only write that merely re-sends the stored conditions.
	// status.observedAnnotationsDigest always describes the LATEST Ready write, so a write with
	// WritesReady and no ObservedAnnotationsDigest REMOVES the field in the same request (a JSON merge
	// patch `null`), instead of leaving a stamp that no longer describes the Ready. Without WritesReady
	// the field is left untouched. Callers that stamp need not set it.
	WritesReady bool

	// ConditionTypes names the condition types THIS write applies (unstructured-runtime#174). Only
	// those types are taken from `el`; they are merged, by type, onto the status.conditions of the
	// object as it is stored NOW, so a type the caller did not name keeps the live value (a handler's
	// own write between the caller's read and this write survives) and a stale copy of it in `el`
	// can never be sent. A named type that `el` does not carry is not written.
	//
	// nil means "every type `el` carries": for a caller that owns the whole array and read `el` as
	// its latest state. The runtime's own status writes always name their types (a patchStatus
	// call without them is an error), because their `el` can predate a handler call.
	ConditionTypes []string
}

// maxStatusConflictRetries bounds the re-read/re-merge loop of PatchStatusConditions.
const maxStatusConflictRetries = 5

// StatusObservedGeneration returns status.observedGeneration of el, or 0 when it is absent or not a
// number.
func StatusObservedGeneration(el *unstructured.Unstructured) int64 {
	if el == nil {
		return 0
	}
	v, found, _ := unstructured.NestedFieldNoCopy(el.Object, "status", "observedGeneration")
	if !found {
		return 0
	}
	switch n := v.(type) {
	case int64:
		return n
	case int32:
		return int64(n)
	case int:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

const (
	ErrNilPluralizer = "pluralizer cannot be nil"
	ErrNilDynamic    = "dynamic client cannot be nil"
)

// Update updates the given unstructured object using the provided dynamic client and pluralizer. It returns the updated object or an error if the update fails.
// In case of error the original object is returned along with the error.
func Update(ctx context.Context, el *unstructured.Unstructured, opts UpdateOptions) (*unstructured.Unstructured, error) {
	if opts.Pluralizer == nil {
		return el, fmt.Errorf(ErrNilPluralizer)
	}
	if opts.DynamicClient == nil {
		return el, fmt.Errorf(ErrNilDynamic)
	}
	gvr, err := opts.Pluralizer.GVKtoGVR(el.GroupVersionKind())
	if err != nil {
		return el, err
	}

	res, err := opts.DynamicClient.Resource(gvr).
		Namespace(el.GetNamespace()).
		Update(ctx, el, metav1.UpdateOptions{
			FieldValidation: "Ignore",
		})
	if err != nil {
		return el, err
	}

	return res, nil
}

// ErrStatusConflict reports that a status write was refused because the object changed since the
// caller read it. The status the caller computed is therefore based on a stale read, and must not
// land. Match it with errors.Is; the apiserver's conflict error is wrapped alongside it, so
// apierrors.IsConflict still matches too.
var ErrStatusConflict = errors.New("status write conflicted with a newer write")

// UpdateStatus writes the status subresource ONCE. It returns the updated object, or `el` and an
// error.
//
// A CONFLICT IS RETURNED AS ErrStatusConflict, NEVER RETRIED WITH THE CALLER'S BODY (core-provider
// #359). It used to retry (#30): on a 409 it re-read the object and put the caller's INTENDED status
// onto it. That is last-writer-wins with a stale writer. The caller computed that status from a read
// the conflict had just proven stale, so re-submitting it replaced whatever the newer write had
// recorded. Measured on a snowplow bench cluster: a concurrent pass that read a composition before
// Create recorded its inventory re-submitted its stale status after the 409, and wiped
// status.managed (57 children).
//
// #30's GOAL STAYS, AT THE RIGHT LAYER. The retry existed because a returned 409 was recorded on the
// object as a ReconcileError, turning a transient race into a visible error (core-provider#258).
// The controller now handles ErrStatusConflict like a deferral: a prompt requeue, with no
// ReconcileError, no failure count, and no maxRetries budget spent. The next pass re-reads the object
// and computes a status that includes the newer write.
func UpdateStatus(ctx context.Context, el *unstructured.Unstructured, opts UpdateOptions) (*unstructured.Unstructured, error) {
	if opts.Pluralizer == nil {
		return el, fmt.Errorf(ErrNilPluralizer)
	}
	if opts.DynamicClient == nil {
		return el, fmt.Errorf(ErrNilDynamic)
	}
	gvr, err := opts.Pluralizer.GVKtoGVR(el.GroupVersionKind())
	if err != nil {
		return el, err
	}

	updated, err := opts.DynamicClient.Resource(gvr).Namespace(el.GetNamespace()).
		UpdateStatus(ctx, el, metav1.UpdateOptions{})
	if err != nil {
		if apierrors.IsConflict(err) {
			return el, fmt.Errorf("%w: %w", ErrStatusConflict, err)
		}
		return el, err
	}
	return updated, nil
}

// PatchStatusConditions writes ONLY `status.conditions`, as a JSON merge patch on the status
// subresource. It is the write the RUNTIME should use; `UpdateStatus` stays for handlers, which own
// whole status stanzas and must keep the ability to REMOVE a status field.
//
// WHY THIS EXISTS (issue #33). The runtime owns exactly one status field: `status.conditions` —
// `worker.go`'s only status mutation is `SetConditions`. Everything else in the stanza (`managed`,
// `managedDigest`, `digest`, `previousManagedCount`, and every blueprint `statusDataTemplate`
// field) belongs to the handler. But every runtime status write did read-stanza -> set-conditions ->
// write-WHOLE-stanza, so a handler write that landed between the fetch and the write was reverted:
// the runtime resent a stanza in which the handler's field simply was not there. There is no
// per-object single-flight to prevent the interleaving — `priorityqueue.go` keys its `locked` set on
// the whole Event struct (EventType and QueuedAt included), so an Observe and a Create for the same
// object are distinct keys and run concurrently on different workers.
//
// A patch body containing only `conditions` CANNOT CARRY THE ABSENCE of a sibling field, so the
// interleaving stops mattering for siblings instead of merely being made less likely by a re-fetch.
//
// THE WRITE IS A MERGE OF ITS OWN TYPES ONTO THE LIVE ARRAY, WITH A RESOURCEVERSION PRECONDITION
// (#174; see the loop below). The retry this comment used to rule out is back, in a form that does
// not have the defect that ruled it out: #30's retry re-applied a whole stanza captured BEFORE the
// other writer, while this one re-reads and re-merges only the types the caller named
// (UpdateOptions.ConditionTypes).
//
// Within `conditions`, JSON merge patch replaces arrays wholesale, which is why the array sent is
// the live one with this write's types merged in rather than the caller's. Server-Side Apply would be the
// textbook fix and is unavailable: the conditions schema plumbing's crdgen emits declares neither
// `x-kubernetes-list-type: map` nor `x-kubernetes-list-map-keys`, so the array is atomic to SSA and
// it would additionally conflict with the handler's field manager.
func PatchStatusConditions(ctx context.Context, el *unstructured.Unstructured, opts UpdateOptions) (*unstructured.Unstructured, error) {
	if opts.Pluralizer == nil {
		return el, fmt.Errorf(ErrNilPluralizer)
	}
	if opts.DynamicClient == nil {
		return el, fmt.Errorf(ErrNilDynamic)
	}
	gvr, err := opts.Pluralizer.GVKtoGVR(el.GroupVersionKind())
	if err != nil {
		return el, err
	}

	// Read the RAW slice rather than going through unstructuredtools.GetConditions, which parses into
	// []metav1.Condition. Raw is both faithful — it sends back exactly what SetConditions wrote — and
	// it sidesteps the parse hazard that makes the guard below necessary in the first place.
	conditions, _, err := unstructured.NestedSlice(el.Object, "status", "conditions")
	if err != nil {
		return el, fmt.Errorf("reading status.conditions to patch: %w", err)
	}
	// The conditions THIS write applies: the named types (all of them when none are named), as `el`
	// carries them.
	mine := selectConditionTypes(conditions, opts.ConditionTypes)

	// THE GUARD. An empty slice must NEVER be patched, because `{"status":{"conditions":null}}` and
	// `{"status":{"conditions":[]}}` both DESTROY the conditions already on the object: in a JSON
	// merge patch an explicit null deletes the key and an array is replaced wholesale.
	//
	// This is not hypothetical. unstructuredtools.GetConditions returns nil for ALL conditions when
	// ANY SINGLE ONE of them has a missing or non-RFC3339 `lastTransitionTime` (documented on that
	// function in pkg/tools/unstructured/unstructured.go). SetConditions is itself read-modify-write
	// over GetConditions, so one malformed timestamp anywhere in the array can reduce what this
	// function is handed to nothing — and a body built from that without this check would wipe the
	// array on the server. Skipping is the only safe answer: a condition set that cannot be computed
	// is not a condition set that should be deleted. `el` is returned unchanged so callers that keep
	// using it (handleDelete clears finalizers off it immediately after) are unaffected.
	//
	// Since #174 the same applies to the set this write applies: it is merged onto the live array, so
	// an empty one cannot empty the result, but there is nothing to write and no reason to read.
	if len(conditions) == 0 || len(mine) == 0 {
		// Logged at Info, not Debug: worker.go always calls SetConditions immediately before this,
		// so an empty slice here means the runtime's conditions silently did not land, and this log
		// line is the only trace of it.
		contextutils.Logger(ctx).Info("Skipping the status.conditions patch: nothing to write",
			"name", el.GetName(), "namespace", el.GetNamespace(), "kind", el.GetKind(),
			"reason", "an empty conditions slice would delete the array on the server")
		return el, nil
	}

	// READ LIVE, MERGE ONLY WHAT THIS WRITE SET, WRITE WITH A PRECONDITION (#174). `el` may have been
	// read before a handler call in the same pass; its other condition types are then stale, and a
	// merge patch replaces the array wholesale. Merging `mine` onto the stored array keeps whatever
	// else is there, and the resourceVersion of that read makes a write that raced another one fail
	// with a Conflict instead of replacing it. On a Conflict the stored array is read again and
	// `mine` merged again (the retry re-applies only this write's own types, never a stanza captured
	// before the other writer, which is what #30's retry did); after maxStatusConflictRetries the
	// error is returned, wrapping ErrStatusConflict. There is no blind-write fallback.
	resource := opts.DynamicClient.Resource(gvr).Namespace(el.GetNamespace())
	var lastConflict error
	for attempt := 0; attempt <= maxStatusConflictRetries; attempt++ {
		live, err := resource.Get(ctx, el.GetName(), metav1.GetOptions{})
		if err != nil {
			return el, err
		}
		liveConds, _, err := unstructured.NestedSlice(live.Object, "status", "conditions")
		if err != nil {
			return el, fmt.Errorf("reading the stored status.conditions to merge onto: %w", err)
		}
		// THE GENERATION GUARD (#184). `mine` is a verdict about the generation `el` carries; it may be
		// applied only onto an object still at that generation, and not onto one a newer pass has
		// already stamped. Otherwise a Ready about N lands over a Ready about N+1 while
		// observedGeneration stays N+1, and a reader that trusts Ready once observedGeneration ==
		// generation reads a false verdict. It runs on EVERY attempt, the first included: a pass that
		// read generation N and finds N+1 live at its very first write is the same hazard (the other
		// pass may already have written its Ready), and refusing costs only one write, because the
		// spec change that moved the generation has queued the pass that judges N+1. Nothing is
		// written; the caller gets ErrStatusConflict and the next pass judges.
		//
		// The same for another object that has taken the name since el was read: the verdict is not about it.
		if a, b := el.GetUID(), live.GetUID(); a != "" && b != "" && a != b {
			return el, fmt.Errorf("%w: the stored object (UID %s) is not the one this write was judged for (UID %s)", ErrStatusConflict, b, a)
		}
		if reason := staleGenerationReason(el, live, opts); reason != "" {
			return el, fmt.Errorf("%w: %s", ErrStatusConflict, reason)
		}
		merged := mergeConditionsByType(liveConds, mine)

		status := map[string]any{"conditions": merged}
		// THE STAMP RIDES THE CONDITIONS (core-provider#831). It is added to the same body, so there is
		// one write and no instant at which observedGeneration is ahead of the verdict it describes; a
		// reader that trusts Ready once observedGeneration == generation would read a false green
		// otherwise. It is only ever RAISED: a smaller or equal value (of the stored object) is left
		// out of the body.
		if opts.ObservedGeneration > StatusObservedGeneration(live) {
			status["observedGeneration"] = opts.ObservedGeneration
		}
		// THE ANNOTATIONS STAMP RIDES THE CONDITIONS TOO, and only beside a Ready (the contract's rule 2b):
		// the guard is here, not only in the callers, so a Synced-only write cannot stamp even by mistake.
		// A Ready written WITHOUT a digest clears the stored one in the same request: the stamp always
		// describes the latest Ready write, and an old stamp beside a newer unstamped Ready would make a
		// reader wait until timeout on a healthy object. The patch type is a JSON merge patch (RFC 7386),
		// where an explicit null deletes the key. A write that is not a Ready write leaves it untouched.
		//
		// THE SIGNAL IS EXPLICIT (WritesReady, set by the call site that set the Ready), never inferred from
		// the body: the array sent carries the stored Ready on every Synced-only or error write, and "the
		// body contains a Ready" would null a valid stamp on each of them. The digest itself is still only
		// written beside a Ready in the body.
		switch {
		case opts.ObservedAnnotationsDigest != "":
			if rawConditionsCarryReady(merged) {
				status[plumbingconditions.StatusFieldObservedAnnotationsDigest] = opts.ObservedAnnotationsDigest
			}
		case opts.WritesReady:
			status[plumbingconditions.StatusFieldObservedAnnotationsDigest] = nil
		}
		patch := map[string]any{"status": status}
		if rv := live.GetResourceVersion(); rv != "" {
			patch["metadata"] = map[string]any{"resourceVersion": rv}
		}
		body, err := json.Marshal(patch)
		if err != nil {
			return el, fmt.Errorf("marshalling the status.conditions patch: %w", err)
		}

		res, err := resource.Patch(ctx, el.GetName(), types.MergePatchType, body, metav1.PatchOptions{}, "status")
		if err == nil {
			return res, nil
		}
		if !apierrors.IsConflict(err) {
			return el, err
		}
		lastConflict = err
	}
	return el, fmt.Errorf("%w: %d attempts: %w", ErrStatusConflict, maxStatusConflictRetries+1, lastConflict)
}

// staleGenerationReason says why `mine`, computed for el, must not be written onto live ("" when it
// may be). The generation a pass judged is el's metadata.generation: every caller hands in the
// object it read (or re-read, for a fresh write target) for the verdict, and an explicit field would
// default to zero at the callers that forget it, which would silently disable the guard. The stamp
// bound is the larger of that generation and opts.ObservedGeneration: a stored stamp beyond it was
// written by a newer judgement. A handler stamp BELOW the stored one (a stale handler value) is not
// a reason to refuse: that write already lands without the stamp (it is never lowered).
func staleGenerationReason(el, live *unstructured.Unstructured, opts UpdateOptions) string {
	judged := el.GetGeneration()
	if g := live.GetGeneration(); g != judged {
		return fmt.Sprintf("the stored object is at generation %d, this write was judged for generation %d", g, judged)
	}
	bound := judged
	if opts.ObservedGeneration > bound {
		bound = opts.ObservedGeneration
	}
	if og := StatusObservedGeneration(live); og > bound {
		return fmt.Sprintf("the stored status.observedGeneration %d is ahead of this write's generation %d", og, bound)
	}
	return ""
}

// selectConditionTypes returns the raw conditions of `conditions` whose type is in want, in their
// order. A nil want selects all of them.
func selectConditionTypes(conditions []any, want []string) []any {
	if want == nil {
		return conditions
	}
	var out []any
	for _, c := range conditions {
		m, ok := c.(map[string]any)
		if !ok {
			continue
		}
		t, _ := m["type"].(string)
		for _, w := range want {
			if t == w {
				out = append(out, c)
				break
			}
		}
	}
	return out
}

// mergeConditionsByType returns live with each condition of mine replacing the live one of its type
// (in place), or appended when live has none. Types of live that mine does not carry are untouched.
func mergeConditionsByType(live, mine []any) []any {
	out := make([]any, len(live), len(live)+len(mine))
	copy(out, live)
	for _, c := range mine {
		cm, _ := c.(map[string]any)
		ct, _ := cm["type"].(string)
		replaced := false
		for i, l := range out {
			if lm, ok := l.(map[string]any); ok && lm["type"] == ct {
				out[i] = c
				replaced = true
				break
			}
		}
		if !replaced {
			out = append(out, c)
		}
	}
	return out
}

// rawConditionsCarryReady reports whether the raw status.conditions slice has a Ready entry.
func rawConditionsCarryReady(conditions []any) bool {
	for _, c := range conditions {
		if m, ok := c.(map[string]any); ok && m["type"] == condition.TypeReady {
			return true
		}
	}
	return false
}

// StatusObservedAnnotationsDigest returns status.observedAnnotationsDigest of el, or "" when it is
// absent or not a string.
func StatusObservedAnnotationsDigest(el *unstructured.Unstructured) string {
	if el == nil {
		return ""
	}
	s, _, _ := unstructured.NestedString(el.Object, "status", plumbingconditions.StatusFieldObservedAnnotationsDigest)
	return s
}
