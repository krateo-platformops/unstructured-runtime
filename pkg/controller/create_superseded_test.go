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

// REGRESSION GUARD (#191 review): the annotation watch must keep queuing a user's edit of a watched
// annotation while a pass of the same event type for that object is in flight. A digest dedup there
// (released only after processItem returns) that forgot the edit would leave it until the next resync.
func TestWatchedAnnotationEditDuringInFlightObserveRunsAnotherObserve(t *testing.T) {
	obj := createTestUnstructured("inflight", "test-namespace")
	opts := withRealResourceVersions(drainTestOptions([]runtime.Object{obj}, durPtr(-1)))
	opts.WatchAnnotations = DefaultWatchAnnotations()
	opts.ResyncInterval = time.Hour // only the watch can cause a second pass

	started := make(chan struct{})
	release := make(chan struct{})
	var observes atomic.Int64
	ext := &mockExternalClient{
		observeFunc: func(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
			if observes.Add(1) == 1 {
				close(started)
				<-release
			}
			return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
		},
	}
	c := newDrainController(t, opts, ext)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, 1) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return")
		}
	}()

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the first Observe never started")
	}
	// The pass is in flight; a person edits a watched annotation (deletion policy: Observe, OnAny).
	redundantEdit(t, opts, "inflight", func(o *unstructured.Unstructured) {
		meta.AddAnnotations(o, map[string]string{meta.AnnotationKeyDeletionPolicy: "Orphan"})
	})
	// Let the informer deliver the edit while the pass is still in flight: the running pass's mark
	// then says that one more has to follow.
	dig := ctrlevent.DigestForEvent(ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: objectref.ObjectRef{
		APIVersion: obj.GetAPIVersion(), Kind: obj.GetKind(), Name: obj.GetName(), Namespace: obj.GetNamespace()}})
	require.Eventually(t, func() bool {
		v, ok := c.items.Load(dig)
		return ok && v.(queueMark).next != ctrlevent.Event{}
	}, 5*time.Second, 5*time.Millisecond, "the edit made during the in-flight pass was not noted")
	close(release)
	require.Eventually(t, func() bool { return observes.Load() >= 2 }, 5*time.Second, 10*time.Millisecond,
		"no second Observe ran after the in-flight pass: the edit waited for a resync")
}
