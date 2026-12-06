package controller

// The judged-annotations watch set watches krateo.io/external-create-pending/-succeeded/-failed, keys the
// RUNTIME writes itself on every create attempt. Annotation events are queued unrate-limited, so a
// create that never converges could turn each attempt's marker write into an immediate Observe -> Create,
// bypassing the error backoff. These tests drive the real controller (informer, queue, workers) over a
// handler that never converges and count Create calls over a fixed window, with the previous default
// watch set as the control arm and the new one under test: the new count must not exceed the old.

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

type neverConvergesClient struct {
	fakeExternalClient
	mode    string // "failed", "not-requested", "succeeds"
	creates atomic.Int64
}

func (c *neverConvergesClient) Observe(context.Context, *unstructured.Unstructured) (ExternalObservation, error) {
	return ExternalObservation{ResourceExists: false}, nil
}

func (c *neverConvergesClient) CreateWithResult(context.Context, *unstructured.Unstructured) (CreateResult, error) {
	c.creates.Add(1)
	switch c.mode {
	case "failed":
		return CreateResult{Requested: true}, CreateNotCommitted(errors.New("vendor refused"))
	case "not-requested":
		return CreateResult{Requested: false, Reason: "NoCreateVerbDeclared"}, nil
	}
	return CreateResult{Requested: true}, nil
}

// previousDefaultWatch is the watch set before the judged annotations were added (the control arm).
func previousDefaultWatch() event.AnnotationEvents {
	w := event.NewAnnotationEvents()
	w.Add(event.Observe, meta.AnnotationKeyReconciliationPaused, event.OnAny, false)
	w.Add(event.Create, meta.AnnotationKeyExternalCreatePending, event.OnDelete, false)
	w.Add(event.Observe, meta.AnnotationKeyManagementPolicy, event.OnAny, false)
	w.Add(event.Observe, meta.AnnotationKeyDeletionPolicy, event.OnAny, false)
	return w
}

func countCreates(t *testing.T, mode string, watch event.AnnotationEvents, window time.Duration) int64 {
	obj := createTestUnstructured("loop", "test-namespace")
	opts := withRealResourceVersions(drainTestOptions([]runtime.Object{obj}, durPtr(-1)))
	opts.WatchAnnotations = watch
	// The builder's retry pacing (builder/options.go), not the test default's 5ms base.
	opts.GlobalRateLimiter = workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[any](3*time.Second, 180*time.Second),
		&workqueue.TypedBucketRateLimiter[any]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
	)
	ext := &neverConvergesClient{mode: mode}
	c := newDrainController(t, opts, ext)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, 2) }()
	time.Sleep(window)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return")
	}
	return ext.creates.Load()
}

func TestWatchSet_NeverConvergingCreateDoesNotBypassTheBackoff(t *testing.T) {
	const window = 10 * time.Second
	for _, mode := range []string{"failed", "not-requested", "succeeds"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			before := countCreates(t, mode, previousDefaultWatch(), window)
			after := countCreates(t, mode, DefaultWatchAnnotations(), window)
			t.Logf("%s: %d create calls in %s with the previous watch set, %d with the new one", mode, before, window, after)
			require.GreaterOrEqual(t, before, int64(1), "precondition: the control arm created at least once")
			require.LessOrEqual(t, after, before, "the new watch set must not create more often than the backoff-bounded control")
		})
	}
}

// The runtime's own marker writes queue no annotation event, a person's edit of the same keys still does.
func TestWatchSet_OwnMarkerWritesQueueNothing(t *testing.T) {
	for _, mode := range []string{"failed", "succeeds"} {
		t.Run(mode, func(t *testing.T) {
			h := newWatchHarness(t, "own-marker", DefaultWatchAnnotations(), nil)
			h.ctrl.SetExternalClient(&neverConvergesClient{mode: mode})
			ref := objectref.ObjectRef{APIVersion: "test.example.org/v1", Kind: "Test", Name: "own-marker", Namespace: h.opts.Namespace}
			_ = h.ctrl.handleCreate(context.TODO(), ref)

			u, err := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace).Get(context.TODO(), "own-marker", metav1.GetOptions{})
			require.NoError(t, err)
			require.NotEmpty(t, u.GetAnnotations()[meta.AnnotationKeyExternalCreatePending], "premise: the runtime wrote the pending marker")
			if mode == "failed" {
				require.NotEmpty(t, u.GetAnnotations()[meta.AnnotationKeyExternalCreateFailed], "premise: and the failed marker")
			} else {
				require.NotEmpty(t, u.GetAnnotations()[meta.AnnotationKeyExternalCreateSucceeded], "premise: and the succeeded marker")
			}
			require.Empty(t, h.drain(), "the runtime's own marker writes queue nothing")

			// CONTROLS, same harness: a person's edit and a person's removal still queue.
			h.edit(meta.AnnotationKeyExternalCreatePending, strp("2020-01-01T00:00:00Z"))
			ev := h.waitEvents(1)
			require.Len(t, ev, 1)
			require.Equal(t, ctrlevent.Observe, ev[0].EventType)
			h.edit(meta.AnnotationKeyExternalCreatePending, nil)
			ev = h.waitEvents(1)
			require.Len(t, ev, 1)
			require.Equal(t, ctrlevent.Create, ev[0].EventType, "removal still queues Create")
		})
	}
}

func ownMarkerEntries(c *Controller) int {
	n := 0
	c.ownMarkers.Range(func(_, _ any) bool { n++; return true })
	return n
}

// The record of an object's own markers goes when the informer delivers its delete, and a recreated
// object of the same name does not inherit the old record. Tombstones are pruned too.
func TestWatchSet_OwnMarkerRecordsArePrunedOnDelete(t *testing.T) {
	h := newWatchHarness(t, "prune", DefaultWatchAnnotations(), nil)
	h.ctrl.SetExternalClient(&neverConvergesClient{mode: "succeeds"})
	ref := objectref.ObjectRef{APIVersion: "test.example.org/v1", Kind: "Test", Name: "prune", Namespace: h.opts.Namespace}
	require.NoError(t, h.ctrl.handleCreate(context.TODO(), ref))
	require.Greater(t, ownMarkerEntries(h.ctrl), 0, "premise: the runtime's own marker write was recorded")

	// An object is deleted: the informer's DeleteFunc must drop its records. The object carries a
	// deletion timestamp so the delete is the normal one.
	err := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace).Delete(context.TODO(), "prune", metav1.DeleteOptions{})
	require.NoError(t, err)
	deadline := time.Now().Add(3 * time.Second)
	for ownMarkerEntries(h.ctrl) > 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, 0, ownMarkerEntries(h.ctrl), "no entry for the deleted object remains")
	h.drain()
}

// Entries are keyed by UID: two objects with the same name and different UIDs do not share a record, and
// forgetting one leaves the other.
func TestOwnMarkers_KeyedByUIDAndPrunedPerObject(t *testing.T) {
	c := &Controller{ownMarkers: &sync.Map{}}
	mk := func(uid string) *unstructured.Unstructured {
		o := createTestUnstructured("same-name", "ns")
		o.SetUID(types.UID(uid))
		meta.SetExternalCreatePending(o, time.Now())
		return o
	}
	a, b := mk("uid-a"), mk("uid-b")
	c.noteOwnMarker(a, meta.AnnotationKeyExternalCreatePending)
	require.Equal(t, 1, ownMarkerEntries(c))
	_, hit := c.ownMarkers.Load(markerKey(b, meta.AnnotationKeyExternalCreatePending))
	require.False(t, hit, "a recreated object of the same name does not inherit the record")
	c.noteOwnMarker(b, meta.AnnotationKeyExternalCreatePending)
	require.Equal(t, 2, ownMarkerEntries(c))
	forgetOwnMarkers(c.ownMarkers, a)
	require.Equal(t, 1, ownMarkerEntries(c))
	c.forgetOwnMarker(b, meta.AnnotationKeyExternalCreatePending)
	require.Equal(t, 0, ownMarkerEntries(c))
}

// A tombstone (DeletedFinalStateUnknown) carries the object's last known state: DeleteFunc's recovery
// prunes its records too, and an unusable payload prunes nothing and reports not ok.
func TestOwnMarkers_TombstoneDeleteIsPruned(t *testing.T) {
	c := &Controller{ownMarkers: &sync.Map{}}
	o := createTestUnstructured("tomb", "ns")
	o.SetUID(types.UID("uid-tomb"))
	meta.SetExternalCreatePending(o, time.Now())
	c.noteOwnMarker(o, meta.AnnotationKeyExternalCreatePending)
	other := createTestUnstructured("other", "ns")
	other.SetUID(types.UID("uid-other"))
	meta.SetExternalCreatePending(other, time.Now())
	c.noteOwnMarker(other, meta.AnnotationKeyExternalCreatePending)
	require.Equal(t, 2, ownMarkerEntries(c), "premise")

	got, ok := deletedObject(cache.DeletedFinalStateUnknown{Key: "ns/tomb", Obj: o}, c.ownMarkers, logging.NewNopLogger())
	require.True(t, ok)
	require.Equal(t, "tomb", got.GetName())
	require.Equal(t, 1, ownMarkerEntries(c), "the tombstoned object's record is gone")
	_, hit := c.ownMarkers.Load(markerKey(other, meta.AnnotationKeyExternalCreatePending))
	require.True(t, hit, "control: another object's record stays")

	_, ok = deletedObject(cache.DeletedFinalStateUnknown{Key: "ns/x", Obj: "not an object"}, c.ownMarkers, logging.NewNopLogger())
	require.False(t, ok)
	_, ok = deletedObject(42, c.ownMarkers, logging.NewNopLogger())
	require.False(t, ok)
	require.Equal(t, 1, ownMarkerEntries(c))

	// The plain-object branch prunes as well.
	_, ok = deletedObject(other, c.ownMarkers, logging.NewNopLogger())
	require.True(t, ok)
	require.Equal(t, 0, ownMarkerEntries(c))
}
