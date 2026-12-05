package controller

// The judged-annotations contract, rule 4: UR's default watched-annotation set covers every key of
// conditions.JudgedAnnotations(), OnAny -> Observe, so an annotation-only edit (no generation bump, no
// spec change) of any listed key queues a re-judgement. The tests drive the REAL UpdateFunc through the
// informer, with the REAL default set (DefaultWatchAnnotations, the one the builder starts from), over a
// fake client that bumps resourceVersion on every write as the apiserver does (an unchanged
// resourceVersion reads as a resync, which would queue an Observe for any update and prove nothing).

import (
	"context"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/conditions"
	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type watchHarness struct {
	t    *testing.T
	ctrl *Controller
	opts Options
	name string
}

// newWatchHarness starts the controller's informer over one object and drains the Observe the
// informer's AddFunc queues for it, so what is queued afterwards is the UpdateFunc's.
func newWatchHarness(t *testing.T, name string, watch ctrlevent.AnnotationEvents, annotations map[string]string) *watchHarness {
	t.Helper()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := withRealResourceVersions(createTestOptions())
	opts.WatchAnnotations = watch
	ctrl, err := New(sid, opts)
	require.NoError(t, err)

	obj := createTestUnstructured(name, opts.Namespace)
	if annotations != nil {
		obj.SetAnnotations(annotations)
	}
	_, err = opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)

	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go ctrl.informer.Run(stop)

	h := &watchHarness{t: t, ctrl: ctrl, opts: opts, name: name}
	added := h.waitEvents(1)
	require.Len(t, added, 1, "premise: the informer queues one event for the object it lists")
	return h
}

// waitEvents waits up to 3s for at least n queued events, lets stragglers land, then drains the queue.
func (h *watchHarness) waitEvents(n int) []ctrlevent.Event {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for h.ctrl.queue.Len() < n && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	return h.drain()
}

func (h *watchHarness) drain() []ctrlevent.Event {
	time.Sleep(150 * time.Millisecond)
	var out []ctrlevent.Event
	for h.ctrl.queue.Len() > 0 {
		item, shutdown := h.ctrl.queue.Get()
		require.False(h.t, shutdown)
		h.ctrl.queue.Done(item)
		ev, ok := item.(ctrlevent.Event)
		require.True(h.t, ok)
		h.ctrl.items.Delete(ctrlevent.DigestForEvent(ev))
		out = append(out, ev)
	}
	return out
}

// edit applies one annotation-only change: value nil removes the key. Spec and generation are untouched.
func (h *watchHarness) edit(key string, value *string) {
	h.t.Helper()
	res := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace)
	u, err := res.Get(context.TODO(), h.name, metav1.GetOptions{})
	require.NoError(h.t, err)
	a := u.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	if value == nil {
		delete(a, key)
	} else {
		a[key] = *value
	}
	u.SetAnnotations(a)
	_, err = res.Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(h.t, err)
}

func strp(s string) *string { return &s }

// EVERY JUDGED KEY: set, changed and removed each queue exactly one event, an Observe, through the real
// UpdateFunc. The one exception is the removal of external-create-pending, which keeps queuing Create.
func TestWatchSet_EveryJudgedAnnotationQueuesAnEvent(t *testing.T) {
	keys := conditions.JudgedAnnotations()
	require.Len(t, keys, 13, "premise: plumbing v1.129.0 lists 13 judged annotations")
	for _, j := range keys {
		key := j.Key
		t.Run(key, func(t *testing.T) {
			h := newWatchHarness(t, "judged", DefaultWatchAnnotations(), nil)

			h.edit(key, strp("v1"))
			ev := h.waitEvents(1)
			require.Len(t, ev, 1, "setting %s queues one event", key)
			require.Equal(t, ctrlevent.Observe, ev[0].EventType, "setting %s", key)

			h.edit(key, strp("v2"))
			ev = h.waitEvents(1)
			require.Len(t, ev, 1, "changing %s queues one event", key)
			require.Equal(t, ctrlevent.Observe, ev[0].EventType, "changing %s", key)

			h.edit(key, nil)
			ev = h.waitEvents(1)
			require.Len(t, ev, 1, "removing %s queues one event", key)
			want := ctrlevent.Observe
			if key == meta.AnnotationKeyExternalCreatePending {
				want = ctrlevent.Create // PRESERVED: the OnDelete entry wins on a removal, exactly as before
			}
			require.Equal(t, want, ev[0].EventType, "removing %s", key)
		})
	}
}

// CONTROL: an unlisted annotation queues nothing, so the cases above are the watch set's doing and not
// the harness's (every update here has a new resourceVersion and the same spec).
func TestWatchSet_UnlistedAnnotationQueuesNothing(t *testing.T) {
	h := newWatchHarness(t, "unlisted", DefaultWatchAnnotations(), nil)
	for _, key := range []string{
		"example.org/unlisted",
		meta.AnnotationKeyConnectorVerbose,
		meta.AnnotationKeyTraceparent,
		meta.AnnotationKeyExternalCreateNotRequested,
	} {
		require.False(t, conditions.IsJudgedAnnotation(key), "premise: %s is not listed", key)
		h.edit(key, strp("x"))
		h.edit(key, strp("y"))
		h.edit(key, nil)
	}
	require.Empty(t, h.drain(), "annotation-only edits of unlisted keys queue nothing")

	// The same harness does queue a listed key: the instrument fires.
	h.edit(meta.AnnotationKeyManagementPolicy, strp("observe"))
	require.Len(t, h.waitEvents(1), 1)
}

// The external-create-pending double entry: both entries registered, the OnDelete -> Create one FIRST.
// The UpdateFunc returns on the first entry that triggers, so this order is what keeps a removal queuing
// Create.
func TestWatchSet_ExternalCreatePendingKeepsBothEntriesInOrder(t *testing.T) {
	var got []ctrlevent.AnnotationEvent
	for _, e := range DefaultWatchAnnotations() {
		if e.Annotation == meta.AnnotationKeyExternalCreatePending {
			got = append(got, e)
		}
	}
	require.Equal(t, []ctrlevent.AnnotationEvent{
		{EventType: ctrlevent.Create, Annotation: meta.AnnotationKeyExternalCreatePending, OnAction: ctrlevent.OnDelete},
		{EventType: ctrlevent.Observe, Annotation: meta.AnnotationKeyExternalCreatePending, OnAction: ctrlevent.OnAny},
	}, got)
}

// A caller's WithWatchAnnotations-style addition still works beside the judged keys: an extra key is
// watched, and an overwrite of a judged key replaces its entries (the caller's explicit choice).
func TestWatchSet_CallersCanStillAddKeys(t *testing.T) {
	w := DefaultWatchAnnotations()
	w.Add(ctrlevent.Update, "example.org/extra", ctrlevent.OnChange, true)
	h := newWatchHarness(t, "extra", w, map[string]string{"example.org/extra": "a"})
	h.edit("example.org/extra", strp("b"))
	ev := h.waitEvents(1)
	require.Len(t, ev, 1)
	require.Equal(t, ctrlevent.Update, ev[0].EventType)

	h.edit(meta.AnnotationKeyExternalCreatePending, strp("t"))
	require.Equal(t, ctrlevent.Observe, h.waitEvents(1)[0].EventType, "the judged keys are still watched")
}
