package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// #190: a Create that RESOLVED (handler Create returned nil), the external resource later removed
// out of band, the object then given a deletionTimestamp while our finalizer is still on it. Observe
// reports ResourceExists=false. Claim: handleObserve enqueues a Create (worker.go:1677, no WasDeleted
// check), processItem drops it (worker.go:1222), and nothing releases the finalizer.
//
// This is NOT the #140 hold (DeletionWaitsOnCreateOutcome): the create outcome is resolved here, so
// the incomplete-create branch (worker.go:871) is never entered; the test asserts that premise.
//
// OUTCOME DEFINITION. The finalizer is "released" when it is gone, OR the handler's Delete was called,
// OR a terminal event was recorded. What the code says is intended: handleDelete (worker.go:2186) calls
// externalClient.Delete unconditionally "there is no Observe-reported-present precondition ... nil
// means EITHER the client deleted it OR it was already absent", then removes our finalizer and records
// "External resource is gone; releasing finalizer". So the intended outcome for a deleting object whose
// resource is absent is: handler Delete (a no-op), finalizer released.

type i190Client struct {
	exists                              bool
	obsErr                              error
	observed, created, updated, deleted int
}

func (c *i190Client) Observe(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	c.observed++
	if c.obsErr != nil {
		return ExternalObservation{}, c.obsErr
	}
	return ExternalObservation{ResourceExists: c.exists, ResourceUpToDate: true}, nil
}
func (c *i190Client) Create(ctx context.Context, mg *unstructured.Unstructured) error {
	c.created++
	c.exists = true // the create lands
	return nil
}
func (c *i190Client) Update(ctx context.Context, mg *unstructured.Unstructured) error {
	c.updated++
	return nil
}
func (c *i190Client) Delete(ctx context.Context, mg *unstructured.Unstructured) error {
	c.deleted++
	c.exists = false
	return nil
}

type i190Harness struct {
	t    *testing.T
	opts Options
	ctrl *Controller
	cl   *i190Client
	ref  objectref.ObjectRef
}

func newI190(t *testing.T, name string) *i190Harness {
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := createTestOptions()
	ctrl, err := New(sid, opts)
	require.NoError(t, err)
	cl := &i190Client{}
	ctrl.externalClient = cl
	obj := createTestUnstructured(name, opts.Namespace)
	obj.SetFinalizers(nil)
	created, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
	return &i190Harness{t: t, opts: opts, ctrl: ctrl, cl: cl, ref: objectref.ObjectRef{
		APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: created.GetName(), Namespace: created.GetNamespace()}}
}

func (h *i190Harness) get() *unstructured.Unstructured {
	cur, err := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace).Get(context.TODO(), h.ref.Name, metav1.GetOptions{})
	require.NoError(h.t, err)
	return cur
}
func (h *i190Harness) finalizerPresent() bool {
	return slices.Contains(h.get().GetFinalizers(), finalizerName)
}
func (h *i190Harness) run(et ctrlevent.EventType) error {
	return h.ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: et, ObjectRef: h.ref})
}

// drain pulls everything queued and returns the event types, in order.
func (h *i190Harness) drain() []ctrlevent.EventType {
	var got []ctrlevent.EventType
	for h.ctrl.queue.Len() > 0 {
		item, _ := h.ctrl.queue.Get()
		ev := item.(ctrlevent.Event)
		got = append(got, ev.EventType)
		h.ctrl.queue.Done(item)
		h.ctrl.queue.Forget(item)
		h.ctrl.items.Delete(ctrlevent.DigestForEvent(ev))
	}
	return got
}

// resolveCreate drives the real create path: Observe(absent) -> follow-up Create -> handler Create nil.
// Control (b).
func (h *i190Harness) resolveCreate() {
	require.NoError(h.t, h.run(ctrlevent.Observe))
	require.Equal(h.t, []ctrlevent.EventType{ctrlevent.Create}, h.drain(), "setup: absent observe must enqueue the Create")
	require.NoError(h.t, h.run(ctrlevent.Create))
	require.Equal(h.t, 1, h.cl.created, "control (b): the handler's Create was called exactly once and returned nil")
	require.True(h.t, h.finalizerPresent(), "setup: our finalizer is on the object")
	ann := h.get().GetAnnotations()
	require.NotEmpty(h.t, ann["krateo.io/external-create-succeeded"], "control (b): the create outcome is RESOLVED (succeeded marker), so this is not the #140 hold")
	require.False(h.t, meta.ExternalCreateIncomplete(h.get()), "control (b): ExternalCreateIncomplete is false (succeeded is not older than pending): the #140 hold's precondition is absent")
}

func (h *i190Harness) markDeleting() {
	cur := h.get()
	now := metav1.Now()
	cur.SetDeletionTimestamp(&now)
	_, err := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace).Update(context.TODO(), cur, metav1.UpdateOptions{})
	require.NoError(h.t, err)
	require.NotNil(h.t, h.get().GetDeletionTimestamp(), "premise: deletionTimestamp set")
	require.True(h.t, h.finalizerPresent(), "premise: finalizer still present")
}

func TestIssue190_ResolvedCreateThenAbsentWhileDeleting(t *testing.T) {
	h := newI190(t, "i190")
	h.resolveCreate()   // control (b)
	h.cl.exists = false // removed out of band
	h.markDeleting()
	before := *h.cl

	const iterations = 10
	released := false
	for i := 1; i <= iterations; i++ {
		o0 := h.cl.observed
		// The Observe the issue says keeps arriving (resync / requeue-after / watch).
		require.NoError(t, h.run(ctrlevent.Observe))
		queued := h.drain()
		createEnqueued := slices.Contains(queued, ctrlevent.Create)
		c0 := h.cl.created
		for _, et := range queued {
			require.NoError(t, h.run(et)) // dispatch them as the worker would
		}
		dropped := createEnqueued && h.cl.created == c0
		t.Logf("iter %2d: observe=+%d queued=%v createEnqueued=%v createDropped=%v handler{obs=%d cre=%d upd=%d del=%d} finalizerPresent=%v",
			i, h.cl.observed-o0, queued, createEnqueued, dropped,
			h.cl.observed, h.cl.created, h.cl.updated, h.cl.deleted, h.finalizerPresent())
		if !h.finalizerPresent() || h.cl.deleted > before.deleted {
			released = true
			break
		}
	}
	require.True(t, released, "#190: after %d passes the deleting object (resolved create, resource absent out of band) still holds "+
		"our finalizer and the handler's Delete was never called (Delete calls: %d); intended outcome per handleDelete: "+
		"Delete called (no-op on absent) and the finalizer released", iterations, h.cl.deleted-before.deleted)
}

// Control (a): the same harness, a deleting object whose resource EXISTS, via the Delete event
// controller.go's UpdateFunc enqueues for a pending delete. Must release.
func TestIssue190_Control_DeletingExistingResourceIsReleased(t *testing.T) {
	h := newI190(t, "i190-ctl-a")
	h.resolveCreate()
	require.True(t, h.cl.exists)
	h.markDeleting()
	require.NoError(t, h.run(ctrlevent.Delete))
	require.Equal(t, 1, h.cl.deleted, "handler Delete called")
	require.False(t, h.finalizerPresent(), "finalizer released")
}

// Control (c): the Delete event also releases when the resource is ABSENT (the intended outcome the
// main test measures against); and an Observe event on a deleting object whose resource EXISTS does
// not release either, so the absent-observe Create is not what distinguishes the Observe path.
func TestIssue190_Control_DeleteEventReleasesAbsent(t *testing.T) {
	h := newI190(t, "i190-ctl-c")
	h.resolveCreate()
	h.cl.exists = false
	h.markDeleting()
	require.NoError(t, h.run(ctrlevent.Delete))
	require.Equal(t, 1, h.cl.deleted)
	require.False(t, h.finalizerPresent())
}

func TestIssue190_Control_ObserveEventOnDeletingExistingDoesNotRelease(t *testing.T) {
	h := newI190(t, "i190-ctl-d")
	h.resolveCreate()
	h.markDeleting() // resource exists
	for i := 0; i < 3; i++ {
		require.NoError(t, h.run(ctrlevent.Observe))
		require.Empty(t, h.drain())
	}
	t.Logf("Observe-only on a deleting object with the resource PRESENT: delete calls=%d finalizerPresent=%v", h.cl.deleted, h.finalizerPresent())
	require.Zero(t, h.cl.deleted)
	require.True(t, h.finalizerPresent())
}

// The #140 gate still holds. A deleting object whose create-pending marker is UNANSWERED is held by
// the gate in processItem, before handleObserve is reached, so the #190 Delete conversion never
// applies to it: no Delete is enqueued or dispatched, the handler's Delete is not called, and the
// finalizer stays. Two ways the marker is unanswered: the existence check errors (the 503 case), and
// the check answers absent while the marker is still inside the recovery grace period.
func TestIssue190_Gate140_UnansweredMarkerOnDeletingObjectStillHolds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		obsErr error
	}{
		{"existence check cannot answer", errors.New("unexpected status: 503")},
		{"absent inside the recovery grace period", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newI190(t, "i190-gate-"+strings.ReplaceAll(tc.name, " ", "-"))
			h.resolveCreate()
			h.cl.exists = false
			// A later create attempt whose outcome was never answered: pending newer than succeeded.
			cur := h.get()
			meta.SetExternalCreatePending(cur, time.Now().Add(time.Second))
			_, err := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace).Update(context.TODO(), cur, metav1.UpdateOptions{})
			require.NoError(t, err)
			require.True(t, meta.ExternalCreateIncomplete(h.get()), "premise: the marker is unanswered")
			h.markDeleting()
			h.cl.obsErr = tc.obsErr

			for i := 0; i < 5; i++ {
				_ = h.run(ctrlevent.Observe)
				queued := h.drain()
				require.NotContains(t, queued, ctrlevent.Delete, "the gate must not hand a marker-pending object a Delete")
				for _, et := range queued {
					_ = h.run(et)
				}
			}
			require.Zero(t, h.cl.deleted, "the handler's Delete must not run while the create outcome is unanswered")
			require.True(t, h.finalizerPresent(), "the finalizer is held")
			require.True(t, meta.ExternalCreateIncomplete(h.get()), "the marker is untouched")
		})
	}
}

// (e) and (f): the other absent-handling branches of handleObserve. Each used to leave a deleting,
// observed-absent object waiting for the next resync's Delete; the single deletion decision ahead of
// them enqueues the Delete.
func TestIssue190_AbsentWhileDeleting_OtherBranches(t *testing.T) {
	for _, tc := range []struct {
		name      string
		policy    string // management policy annotation; empty = none
		postWrite bool
	}{
		{"e create withheld by policy", "observe,update,delete", false},
		{"f post-write confirmation observe", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newI190(t, "i190-"+tc.name[:1])
			h.resolveCreate()
			h.cl.exists = false
			cur := h.get()
			if tc.policy != "" {
				meta.AddAnnotations(cur, map[string]string{meta.AnnotationKeyManagementPolicy: tc.policy})
				_, err := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace).Update(context.TODO(), cur, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			h.markDeleting()
			_ = h.ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: h.ref, PostWrite: tc.postWrite})
			queued := h.drain()
			require.Equal(t, []ctrlevent.EventType{ctrlevent.Delete}, queued, "a deleting object observed absent is dispatched a Delete")
			require.NoError(t, h.run(ctrlevent.Delete))
			require.Equal(t, 1, h.cl.deleted)
			require.False(t, h.finalizerPresent(), "finalizer released")
		})
	}
}
