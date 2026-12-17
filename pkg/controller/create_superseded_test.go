package controller

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestCreateSuperseded(t *testing.T) {
	base := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name      string
		queuedAt  time.Time
		succeeded time.Time
		want      bool
	}{
		{"success a second after the queueing", base, base.Add(time.Second), true},
		{"success in the same second, queued late in it (marker truncated down)", base.Add(400 * time.Millisecond), base, true},
		{"success a second before the queueing", base.Add(time.Second), base, false},
		{"success long before", base.Add(time.Hour), base, false},
		{"no success recorded", base, time.Time{}, false},
		{"event without a queue time", time.Time{}, base, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, createSuperseded(tc.queuedAt, tc.succeeded))
		})
	}
}

// runCreateEvent runs ONE Create event through processItem for an object carrying the given
// succeeded stamp, and returns how many times the handler's Create and Observe were called.
func runCreateEvent(t *testing.T, succeeded time.Time, queuedAt time.Time) (creates, observes int64) {
	t.Helper()
	obj := createTestUnstructured("superseded", "test-namespace")
	meta.SetExternalCreateSucceeded(obj, succeeded)
	opts := withRealResourceVersions(drainTestOptions([]runtime.Object{obj}, durPtr(-1)))

	var nCreate, nObserve atomic.Int64
	ext := &mockExternalClient{
		observeFunc: func(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
			nObserve.Add(1)
			return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
		},
		createFunc: func(ctx context.Context, mg *unstructured.Unstructured) error {
			nCreate.Add(1)
			return nil
		},
	}
	c := newDrainController(t, opts, ext)
	require.NoError(t, c.processItem(context.Background(), ctrlevent.Event{
		EventType: ctrlevent.Create,
		ObjectRef: objectref.ObjectRef{APIVersion: obj.GetAPIVersion(), Kind: obj.GetKind(), Name: obj.GetName(), Namespace: obj.GetNamespace()},
		QueuedAt:  queuedAt,
	}))
	return nCreate.Load(), nObserve.Load()
}

// A Create queued BEFORE a create succeeded does not call the handler's Create; the pass is an Observe.
func TestCreateEventQueuedBeforeSuccessRunsAsObserve(t *testing.T) {
	now := time.Now()
	creates, observes := runCreateEvent(t, now.Add(-2*time.Second), now.Add(-5*time.Second))
	assert.Zero(t, creates, "the handler's Create was called for a Create superseded by a successful create")
	assert.EqualValues(t, 1, observes, "a superseded Create must run as an Observe")
}

// Control: a Create queued AFTER the latest success (the resource was deleted out of band later) is a
// genuine re-create and reaches the handler's Create.
func TestCreateEventQueuedAfterSuccessStillCreates(t *testing.T) {
	now := time.Now()
	creates, _ := runCreateEvent(t, now.Add(-10*time.Second), now)
	assert.EqualValues(t, 1, creates, "a genuine re-create must reach the handler's Create")
}

// Two annotation-watch triggers for the same object while one is queued: ONE queued event (#191).
func TestAnnotationWatchEnqueueIsDeduplicated(t *testing.T) {
	const annotation = "test.example.org/special-update"
	opts := createTestOptions()
	opts.ResyncInterval = time.Hour
	opts.WatchAnnotations = ctrlevent.NewAnnotationEvents(ctrlevent.AnnotationEvent{
		EventType:  ctrlevent.Update,
		Annotation: annotation,
		OnAction:   ctrlevent.OnAny,
	})
	ctrl := newDrainController(t, opts, &mockExternalClient{})

	stop := make(chan struct{})
	defer close(stop)
	go ctrl.informer.Run(stop)
	require.Eventually(t, ctrl.informer.HasSynced, 5*time.Second, 10*time.Millisecond, "informer never synced")

	r := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace)
	created, err := r.Create(context.TODO(), createTestUnstructured("annot", opts.Namespace), metav1.CreateOptions{})
	require.NoError(t, err)

	setAnnotation := func(v string) *unstructured.Unstructured {
		live, err := r.Get(context.TODO(), "annot", metav1.GetOptions{})
		require.NoError(t, err)
		live.SetAnnotations(map[string]string{annotation: v})
		out, err := r.Update(context.TODO(), live, metav1.UpdateOptions{})
		require.NoError(t, err)
		return out
	}
	setAnnotation("one")
	last := setAnnotation("two")

	// A Delete event is queued by the same informer after the two annotation events, so when its
	// digest is stored both annotation triggers have been handled. Nothing waits on time to pass.
	now := metav1.Now()
	last.SetDeletionTimestamp(&now)
	_, err = r.Update(context.TODO(), last, metav1.UpdateOptions{})
	require.NoError(t, err)
	del := ctrlevent.Event{EventType: ctrlevent.Delete, ObjectRef: objectref.ObjectRef{
		APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: created.GetName(), Namespace: created.GetNamespace()}}
	require.Eventually(t, func() bool { _, ok := ctrl.items.Load(ctrlevent.DigestForEvent(del)); return ok },
		5*time.Second, 10*time.Millisecond, "the sentinel Delete was never queued")

	updates := 0
	for ctrl.queue.Len() > 0 {
		i, _, _ := ctrl.queue.GetWithPriority()
		if e, ok := i.(ctrlevent.Event); ok && e.EventType == ctrlevent.Update {
			updates++
		}
	}
	assert.Equal(t, 1, updates, "two annotation triggers for one object queued %d Update events", updates)
}
