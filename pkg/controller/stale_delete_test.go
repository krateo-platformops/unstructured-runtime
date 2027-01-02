package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
)

// Events carry a name, so one can outlive its object. What was decided for one object is done to that one only,
// and each object's own creation and deletion are acted on without waiting for a resync.

// verbClient is hookClient with a hook between the two reads of a pass: the declared verbs are asked after the
// first one and before the dispatch.
type verbClient struct {
	hookClient
	declared func()
}

func (v *verbClient) DeclaredVerbs(context.Context, *unstructured.Unstructured) ([]managementpolicy.Verb, error) {
	if v.declared != nil {
		v.declared()
	}
	return nil, nil
}

type edit func(*unstructured.Unstructured)

func deleting(o *unstructured.Unstructured) {
	o.SetDeletionTimestamp(&metav1.Time{Time: time.Now()})
}
func annotated(k, v string) edit {
	return func(o *unstructured.Unstructured) { meta.AddAnnotations(o, map[string]string{k: v}) }
}

var (
	orphan   = annotated(meta.AnnotationKeyDeletionPolicy, "orphan")
	isPaused = annotated(meta.AnnotationKeyReconciliationPaused, "true")
)

// put makes uid the object of this name, whatever had it before.
func put(t *testing.T, o Options, name, uid string, edits ...edit) {
	t.Helper()
	res := o.Client.Resource(o.GVR).Namespace(o.Namespace)
	_ = res.Delete(context.Background(), name, metav1.DeleteOptions{})
	n := createTestUnstructured(name, o.Namespace)
	n.SetUID(types.UID(uid))
	// The second finalizer is another owner's: the fake server keeps the object readable either way.
	n.SetFinalizers([]string{finalizerName, "test.krateo.io/hold"})
	for _, e := range edits {
		e(n)
	}
	_, err := res.Create(context.Background(), n, metav1.CreateOptions{})
	require.NoError(t, err)
}

func stored(t *testing.T, o Options, name string) *unstructured.Unstructured {
	t.Helper()
	u, err := o.Client.Resource(o.GVR).Namespace(o.Namespace).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	return u
}

func once(f func()) func() {
	done := false
	return func() {
		if !done {
			done = true
			f()
		}
	}
}

// staleFixture has a queued Delete event for gate-obj. deleted holds the UIDs the handler deleted.
func staleFixture(t *testing.T, v *verbClient) (c *Controller, ev ctrlevent.Event, q *trackedQueue, opts Options) {
	c, ev, opts = gateControllerWith(t, nil, v, func(o *Options) {
		o.GlobalRateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[any](time.Millisecond, time.Millisecond)
	})
	t.Cleanup(c.queue.ShutDown)
	q = track(c)
	ev.EventType = ctrlevent.Delete
	ev.QueuedAt = time.Now()
	require.True(t, c.queueOnce(c.queue, ev, HighPriority))
	return c, ev, q, opts
}

func TestStaleDelete_NothingIsDoneToTheNewObject(t *testing.T) {
	type now struct {
		name               string
		edits              []edit
		deletes            int  // how often the new object's external resource is deleted
		released, deleting bool // our finalizer is gone; Ready says Deleting
	}
	for _, n := range []now{
		{name: "living"},
		{name: "living, orphan", edits: []edit{orphan}},
		{name: "living, paused", edits: []edit{isPaused}},
		{name: "being deleted", edits: []edit{deleting}, deletes: 1, released: true, deleting: true},
		{name: "being deleted, orphan", edits: []edit{deleting, orphan}, released: true},
		{name: "being deleted, paused", edits: []edit{deleting, isPaused}},
	} {
		for _, when := range []string{"before the event is taken", "between the two reads of the pass", "while the old one's Delete runs", "while the old one's Delete fails"} {
			t.Run(n.name+" "+when, func(t *testing.T) {
				var deleted []types.UID
				v := &verbClient{}
				c, ev, q, opts := staleFixture(t, v)
				name := ev.ObjectRef.Name
				put(t, opts, name, "old", deleting)
				replace := once(func() { put(t, opts, name, "new", n.edits...) })
				var oldDeletes int
				v.del = func(mg *unstructured.Unstructured) error {
					deleted = append(deleted, mg.GetUID())
					if mg.GetUID() != "old" {
						return nil
					}
					replace()
					if when == "while the old one's Delete fails" {
						return errors.New("refused")
					}
					return nil
				}
				switch when {
				case "before the event is taken":
					replace()
				case "between the two reads of the pass":
					v.declared = replace
				default:
					oldDeletes = 1
				}
				for i := 0; q.count() > 0; i++ {
					require.Less(t, i, 10, "the event runs for ever")
					pass(t, c)
				}
				count := map[types.UID]int{}
				for _, u := range deleted {
					count[u]++
				}
				require.Equal(t, oldDeletes, count["old"], "premise: the old object's Delete")
				require.Equal(t, n.deletes, count["new"], "Delete of the new object")
				o := stored(t, opts, name)
				require.EqualValues(t, "new", o.GetUID())
				require.Equal(t, n.released, !meta.FinalizerExists(o, finalizerName), "finalizers: %v", o.GetFinalizers())
				r := readyCondOf(o)
				require.Equal(t, n.deleting, r != nil && r.Reason == condition.ReasonDeleting, "Ready: %v", r)
				require.Zero(t, marks(c))
			})
		}
	}
}

// A living object is looked at in the pass the event gets: it may be the only event there is.
func TestStaleDelete_RunsAsAnObserve(t *testing.T) {
	for _, uid := range []string{"new", ""} {
		looks := 0
		v := &verbClient{}
		v.observe = func(*unstructured.Unstructured) (ExternalObservation, error) { looks++; return upToDate, nil }
		v.del = func(*unstructured.Unstructured) error { t.Error("deleted"); return nil }
		c, ev, q, opts := staleFixture(t, v)
		put(t, opts, ev.ObjectRef.Name, uid)
		pass(t, c)
		require.Equal(t, 1, looks)
		require.Zero(t, q.count())
	}
}

// What the recovery of an interrupted create learned about the old object is not written to the new one.
func TestStaleDelete_RecoveryLeavesTheNewObjectsMarker(t *testing.T) {
	for _, exists := range []bool{true, false} {
		for _, et := range []ctrlevent.EventType{ctrlevent.Delete, ctrlevent.Create, ctrlevent.Observe} {
			v := &verbClient{}
			c, ev, _, opts := staleFixture(t, v)
			name := ev.ObjectRef.Name
			at := time.Now().Add(-time.Second)
			pending := func(at time.Time) edit {
				return func(o *unstructured.Unstructured) { meta.SetExternalCreatePending(o, at) }
			}
			put(t, opts, name, "old", pending(time.Now().Add(-time.Hour)))
			v.observe = func(*unstructured.Unstructured) (ExternalObservation, error) {
				put(t, opts, name, "new", pending(at))
				return ExternalObservation{ResourceExists: exists}, nil
			}
			ev.EventType = et
			err := c.processItem(context.Background(), ev)
			require.True(t, isRequeueAfter(err), "%s, exists=%v: %v", et, exists, err)
			o := stored(t, opts, name)
			require.True(t, meta.ExternalCreateIncomplete(o), "%s, exists=%v: %v", et, exists, o.GetAnnotations())
			require.Equal(t, at.Unix(), meta.GetExternalCreatePending(o).Unix())
		}
	}
}

// The object is deleted, and its external resource is to stay, while the recovery asks for it: processItem has
// read the policy of a living object by then.
func TestStaleDelete_OrphanedDuringTheRecovery(t *testing.T) {
	v := &verbClient{}
	c, ev, q, opts := staleFixture(t, v)
	name := ev.ObjectRef.Name
	old := func(o *unstructured.Unstructured) { meta.SetExternalCreatePending(o, time.Now().Add(-time.Hour)) }
	put(t, opts, name, "same", old)
	v.observe = func(*unstructured.Unstructured) (ExternalObservation, error) {
		put(t, opts, name, "same", old, deleting, orphan)
		return upToDate, nil
	}
	v.del = func(*unstructured.Unstructured) error { t.Error("deleted"); return nil }
	for i := 0; q.count() > 0; i++ {
		require.Less(t, i, 10)
		pass(t, c)
	}
	require.False(t, meta.FinalizerExists(stored(t, opts, name), finalizerName))
}

// The new object's own deletion is asked for while the old one's Delete event runs or waits. No resync helps.
func TestStaleDelete_TheNewObjectsDeletionIsNotHeldUp(t *testing.T) {
	const name = "again"
	setup := func(t *testing.T, h *hookClient) (*Controller, Options, chan types.UID) {
		deleted := make(chan types.UID, 100)
		h.del = func(mg *unstructured.Unstructured) error {
			deleted <- mg.GetUID()
			if mg.GetUID() == "old" {
				return errors.New("refused")
			}
			return nil
		}
		opts := withRealResourceVersions(createTestOptions())
		opts.ResyncInterval, opts.MaxRetries = time.Hour, 5
		opts.GlobalRateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[any](time.Hour, time.Hour)
		opts.ActionsEvent = ctrlevent.NewDefaultActionsEvent()
		sid, err := shortid.New(1, shortid.DefaultABC, 2342)
		require.NoError(t, err)
		c, err := New(sid, opts)
		require.NoError(t, err)
		c.SetExternalClient(h)
		ctx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); _ = c.Run(ctx, 1) }()
		t.Cleanup(func() { stop(); <-done })
		require.Eventually(t, func() bool { return c.informer.HasSynced() }, 5*time.Second, time.Millisecond)
		time.Sleep(100 * time.Millisecond) // the fake server's watch starts after the list
		return c, opts, deleted
	}
	isDeleted := func(t *testing.T, deleted chan types.UID, want types.UID) {
		t.Helper()
		select {
		case u := <-deleted:
			require.Equal(t, want, u)
		case <-time.After(3 * time.Second):
			t.Fatalf("the deletion of %s waits", want)
		}
	}
	// write changes the object in place, as the informer sees it: one update.
	write := func(t *testing.T, o Options, edits ...edit) {
		t.Helper()
		u := stored(t, o, name)
		for _, e := range edits {
			e(u)
		}
		_, err := o.Client.Resource(o.GVR).Namespace(o.Namespace).Update(context.Background(), u, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	// oldWaits leaves the old object's refused Delete waiting for an hour.
	oldWaits := func(t *testing.T, c *Controller, o Options, deleted chan types.UID) {
		t.Helper()
		put(t, o, name, "old")
		time.Sleep(100 * time.Millisecond)
		write(t, o, deleting)
		isDeleted(t, deleted, "old")
		require.Eventually(t, func() bool { return marks(c) == 1 }, 3*time.Second, time.Millisecond, "premise: the event waits")
	}

	t.Run("while it runs as an Observe", func(t *testing.T) {
		looking, goOn := make(chan struct{}, 10), make(chan struct{})
		h := &hookClient{}
		c, opts, deleted := setup(t, h)
		put(t, opts, name, "new")
		require.Eventually(t, func() bool { return readyOrSynced(stored(t, opts, name)) && marks(c) == 0 }, 3*time.Second, time.Millisecond)
		h.observe = func(*unstructured.Unstructured) (ExternalObservation, error) {
			looking <- struct{}{}
			<-goOn
			return upToDate, nil
		}
		ev := ctrlevent.Event{EventType: ctrlevent.Delete, QueuedAt: time.Now()}
		ev.ObjectRef.APIVersion, ev.ObjectRef.Kind, ev.ObjectRef.Name, ev.ObjectRef.Namespace = "test.example.org/v1", "Test", name, opts.Namespace
		require.True(t, c.queueOnce(c.queue, ev, HighPriority))
		t.Cleanup(func() { closeOnce(goOn) })
		select {
		case <-looking:
		case <-time.After(3 * time.Second):
			t.Fatal("the event is not an Observe")
		}
		write(t, opts, deleting)
		time.Sleep(200 * time.Millisecond) // the informer has told it
		closeOnce(goOn)
		isDeleted(t, deleted, "new")
	})
	t.Run("while it waits after a failure", func(t *testing.T) {
		c, opts, deleted := setup(t, &hookClient{})
		oldWaits(t, c, opts, deleted)
		put(t, opts, name, "new")
		time.Sleep(200 * time.Millisecond)
		require.Empty(t, deleted)
		write(t, opts, deleting)
		isDeleted(t, deleted, "new")
	})
	t.Run("and the informer saw only one update from the old one to the new one", func(t *testing.T) {
		c, opts, deleted := setup(t, &hookClient{})
		oldWaits(t, c, opts, deleted)
		write(t, opts, func(o *unstructured.Unstructured) { o.SetUID("new") }, deleting)
		isDeleted(t, deleted, "new")
	})
}

// An object appears while the look at an earlier one of its name runs and has found the name free, or waits. The
// test takes the place of the informer and the worker, to fix the order.
func TestStaleDelete_AnObjectThatAppearsGetsItsOwnLook(t *testing.T) {
	looks := 0
	h := &hookClient{observe: func(*unstructured.Unstructured) (ExternalObservation, error) { looks++; return upToDate, nil }}
	c, ev, q, opts := changeFixture(t, time.Hour, h)
	res := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace)
	require.NoError(t, res.Delete(context.Background(), ev.ObjectRef.Name, metav1.DeleteOptions{}))
	now := time.Now()
	earlier, own := at(ev, now), at(ev, now.Add(time.Second))

	// It runs.
	require.True(t, c.queueOnce(c.queue, earlier, NormalPriority))
	c.beginPass(earlier)
	require.NoError(t, c.processItem(context.Background(), earlier), "premise: the name is free")
	put(t, opts, ev.ObjectRef.Name, "new")
	c.queueNew(c.queue, own, NormalPriority)
	got, _, _ := c.queue.GetWithPriority()
	c.queue.Done(got)
	c.finishPass(nil, earlier, NormalPriority)
	pass(t, c)
	require.Equal(t, 1, looks)
	require.Zero(t, q.count())
	require.Zero(t, marks(c))

	// It waits for an hour after a failure.
	require.True(t, c.queueOnce(c.queue, earlier, NormalPriority))
	got, _, _ = c.queue.GetWithPriority()
	c.beginPass(earlier)
	c.queue.Done(got)
	c.finishPass(errors.New("refused"), earlier, NormalPriority)
	require.Equal(t, 1, q.count(), "premise: the event waits")
	c.queueNew(c.queue, own, NormalPriority)
	pass(t, c)
	require.Equal(t, 2, looks)
	require.Zero(t, q.count())
}

func closeOnce(c chan struct{}) {
	select {
	case <-c:
	default:
		close(c)
	}
}

func readyOrSynced(o *unstructured.Unstructured) bool { return syncedCondOf(o) != nil }
