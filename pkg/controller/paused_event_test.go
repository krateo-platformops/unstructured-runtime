package controller

import (
	"context"
	"testing"

	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// #141: the paused event is a Normal event, which is no longer throttled, so it is recorded on the
// transition into the paused state only, not on every pass over a paused object.

type pausedFixture struct {
	t         *testing.T
	ctrl      *Controller
	opts      Options
	rec       *mockEventRecorder
	throttled *mockEventRecorder
	name      string
}

func newPausedFixture(t *testing.T) *pausedFixture {
	t.Helper()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := createTestOptions()
	rec, throttled := &mockEventRecorder{}, &mockEventRecorder{}
	opts.Recorder, opts.ThrottledRecorder = rec, throttled
	ctrl, err := New(sid, opts)
	require.NoError(t, err)

	obj := createTestUnstructured("paused-event", opts.Namespace)
	obj.SetAnnotations(map[string]string{meta.AnnotationKeyReconciliationPaused: "true"})
	_, err = opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
	return &pausedFixture{t: t, ctrl: ctrl, opts: opts, rec: rec, throttled: throttled, name: obj.GetName()}
}

func (f *pausedFixture) get() *unstructured.Unstructured {
	f.t.Helper()
	u, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Get(context.TODO(), f.name, metav1.GetOptions{})
	require.NoError(f.t, err)
	return u
}

func (f *pausedFixture) update(u *unstructured.Unstructured) {
	f.t.Helper()
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(f.t, err)
}

func (f *pausedFixture) pass() {
	f.t.Helper()
	u := f.get()
	err := f.ctrl.processItem(context.TODO(), ctrlevent.Event{
		EventType: ctrlevent.Observe,
		ObjectRef: objectref.ObjectRef{APIVersion: u.GetAPIVersion(), Kind: u.GetKind(), Name: u.GetName(), Namespace: u.GetNamespace()},
	})
	require.NoError(f.t, err)
}

func (f *pausedFixture) pausedEvents() int {
	n := 0
	for _, e := range f.rec.events {
		if e.Reason == reasonReconciliationPaused {
			n++
		}
	}
	return n
}

func TestPausedEvent_RecordedOnTheTransitionOnly(t *testing.T) {
	f := newPausedFixture(t)

	// (1) first pass over a newly paused object: once, on the plain recorder.
	f.pass()
	require.Equal(t, 1, f.pausedEvents())
	require.Empty(t, f.throttled.events, "a Normal event is not throttled")
	got := unstructuredConds(f.get())
	require.Contains(t, got, condition.ReasonReconcilePaused, "premise: the pass wrote the paused conditions")

	// (2) a second pass over the same object, which now carries them: no event.
	f.pass()
	f.pass()
	require.Equal(t, 1, f.pausedEvents(), "an object already carrying the paused conditions records nothing")

	// (3) unpause (the handler rewrites the conditions), then pause again: recorded again.
	u := f.get()
	u.SetAnnotations(map[string]string{})
	require.NoError(t, setConditions(u, condition.ReconcileSuccess(), condition.Available()))
	f.update(u)
	u = f.get()
	u.SetAnnotations(map[string]string{meta.AnnotationKeyReconciliationPaused: "true"})
	f.update(u)
	f.pass()
	require.Equal(t, 2, f.pausedEvents(), "a new pause is a new transition")
}

// (4) control: a pass over an object that is not paused records no paused event.
func TestPausedEvent_NotPausedRecordsNone(t *testing.T) {
	f := newPausedFixture(t)
	u := f.get()
	u.SetAnnotations(map[string]string{})
	f.update(u)
	f.ctrl.SetExternalClient(&fakeExternalClient{})
	f.pass()
	require.Zero(t, f.pausedEvents())
}

// Only one of the two conditions the pause writes is not "already recorded": Ready is written too
// (core-provider#241), and a half-written state is still a transition.
func TestPausedAlreadyRecorded_NeedsBothConditions(t *testing.T) {
	u := createTestUnstructured("x", "ns")
	require.False(t, pausedAlreadyRecorded(u, condition.ReadyPaused()))
	require.NoError(t, setConditions(u, condition.ReconcilePaused()))
	require.False(t, pausedAlreadyRecorded(u, condition.ReadyPaused()), "Synced alone")
	require.NoError(t, setConditions(u, condition.ReadyPaused()))
	require.True(t, pausedAlreadyRecorded(u, condition.ReadyPaused()))
	require.False(t, pausedAlreadyRecorded(u, condition.ReadyPausedPending(1)), "the pending Ready is a different statement")
}

func unstructuredConds(u *unstructured.Unstructured) []string {
	var out []string
	for _, c := range unstructuredtools.GetConditions(u) {
		out = append(out, c.Reason)
	}
	return out
}
