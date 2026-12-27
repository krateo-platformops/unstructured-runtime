package controller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// RequeueAfter: an Observe that defers a pass without assessing it. The runtime writes no condition
// and no event, requeues after the delay, and spends no retry budget. Only Observe honours it.

var errTransientCause = errors.New("the kind is not served right now")

// deferringObserve returns RequeueAfter on its first `deferrals` Observes and a converged
// observation afterwards, and records when each Observe ran.
type deferringObserve struct {
	mu        sync.Mutex
	deferrals int
	after     time.Duration
	at        []time.Time
}

func (d *deferringObserve) Observe(context.Context, *unstructured.Unstructured) (ExternalObservation, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.at = append(d.at, time.Now())
	if len(d.at) <= d.deferrals {
		return ExternalObservation{}, RequeueAfter(errTransientCause, d.after)
	}
	return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
}
func (d *deferringObserve) Create(context.Context, *unstructured.Unstructured) error { return nil }
func (d *deferringObserve) Update(context.Context, *unstructured.Unstructured) error { return nil }
func (d *deferringObserve) Delete(context.Context, *unstructured.Unstructured) error { return nil }

func (d *deferringObserve) times() []time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]time.Time(nil), d.at...)
}

type requeueFixture struct {
	ctrl *Controller
	opts Options
	rec  *mockEventRecorder
	thr  *mockEventRecorder
	obj  *unstructured.Unstructured
	item ctrlevent.Event
}

func newRequeueFixture(t *testing.T, name string, maxRetries int) *requeueFixture {
	t.Helper()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := createTestOptions()
	rec, thr := &mockEventRecorder{}, &mockEventRecorder{}
	opts.Recorder, opts.ThrottledRecorder = rec, thr
	opts.MaxRetries = maxRetries
	opts.ResyncInterval = time.Hour
	// A failed pass would come back after 100ms, far before the 1s a RequeueAfter asks for.
	opts.GlobalRateLimiter = defaultLikeLimiter(100 * time.Millisecond)
	ctrl, err := New(sid, opts)
	require.NoError(t, err)

	obj := createTestUnstructured(name, opts.Namespace)
	require.NoError(t, unstructuredtools.SetConditions(obj, condition.Available(), condition.ReconcileSuccess()))
	created, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
	item := ctrlevent.Event{
		EventType: ctrlevent.Observe,
		ObjectRef: objectref.ObjectRef{APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: created.GetName(), Namespace: created.GetNamespace()},
		QueuedAt:  time.Now(),
	}
	return &requeueFixture{ctrl: ctrl, opts: opts, rec: rec, thr: thr, obj: created, item: item}
}

func (f *requeueFixture) conditions(t *testing.T) []metav1.Condition {
	t.Helper()
	cur, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Get(context.TODO(), f.obj.GetName(), metav1.GetOptions{})
	require.NoError(t, err)
	return unstructuredtools.GetConditions(cur)
}

func (f *requeueFixture) eventCount() int {
	f.rec.mu.Lock()
	defer f.rec.mu.Unlock()
	f.thr.mu.Lock()
	defer f.thr.mu.Unlock()
	return len(f.rec.events) + len(f.thr.events)
}

func (f *requeueFixture) run(t *testing.T) {
	t.Helper()
	f.ctrl.items.Store(ctrlevent.DigestForEvent(f.item), markOf(f.item))
	f.ctrl.queue.AddWithOpts(priorityqueue.AddOpts{RateLimited: false, Priority: NormalPriority}, f.item)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.ctrl.runWorker(ctx); close(done) }()
	t.Cleanup(func() { cancel(); f.ctrl.queue.ShutDown(); <-done })
}

// An Observe that defers three times, with a retry budget of ONE: no condition changes, no event,
// each pass comes back about `after` later (not at the 100ms a failure's backoff would give), and the
// budget is untouched. Were it counted as a failure, the item would be dropped after the second pass.
func TestRequeueAfter_ObserveDefersWithoutAssessingOrSpendingTheBudget(t *testing.T) {
	f := newRequeueFixture(t, "requeue-1", 1)
	client := &deferringObserve{deferrals: 3, after: time.Second}
	f.ctrl.SetExternalClient(client)
	before := f.conditions(t)
	require.Len(t, before, 2, "premise: Ready and Synced are seeded, or 'unchanged' proves nothing")

	f.run(t)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && len(client.times()) < 4 {
		time.Sleep(20 * time.Millisecond)
	}
	at := client.times()
	require.GreaterOrEqual(t, len(at), 4, "three deferrals and the pass after them must run; the item was dropped or never requeued")

	for i := 1; i < 4; i++ {
		gap := at[i].Sub(at[i-1])
		require.GreaterOrEqual(t, gap, 900*time.Millisecond, "pass %d came back after %s: that is a failure's backoff, not the delay asked for", i, gap)
		require.Less(t, gap, 3*time.Second, "pass %d came back after %s", i, gap)
	}
	require.Equal(t, 0, f.ctrl.queue.NumRequeues(f.item), "a deferral must not count toward the retry budget")
	require.Equal(t, 0, f.eventCount(), "a deferral records no event")

	// The fourth pass converged and wrote Synced=ReconcileSuccess (unchanged in value); what must
	// hold is that no pass wrote an error or touched Ready.
	for _, c := range f.conditions(t) {
		switch c.Type {
		case condition.TypeReady:
			require.Equal(t, metav1.ConditionTrue, c.Status)
			require.Equal(t, condition.ReasonAvailable, c.Reason)
		case condition.TypeSynced:
			require.Equal(t, condition.ReasonReconcileSuccess, c.Reason)
		}
	}
}

// The pass itself, with nothing after it: the object is byte-for-byte what it was, no event, and the
// error the runtime hands back is a deferral for the metrics and for errors.Is.
func TestRequeueAfter_ObservePassWritesNothing(t *testing.T) {
	f := newRequeueFixture(t, "requeue-2", 5)
	f.ctrl.SetExternalClient(&deferringObserve{deferrals: 100, after: time.Hour})
	before := f.conditions(t)

	err := f.ctrl.handleObserve(context.TODO(), f.item.ObjectRef, false)
	require.Error(t, err)
	require.Equal(t, outcomeDeferred, classifyOutcome(err), "a handler's deferral is counted as deferred, not failed")
	require.ErrorIs(t, err, errTransientCause, "the cause stays reachable through the requeue")
	after, ok := IsRequeueAfter(err)
	require.True(t, ok)
	require.Equal(t, time.Hour, after)

	require.Equal(t, before, f.conditions(t), "no condition may be written: Ready and Synced stay as the last pass left them")
	require.Equal(t, 0, f.eventCount(), "no event may be recorded")
}

func TestRequeueAfter_DelayHasAFloor(t *testing.T) {
	after, ok := IsRequeueAfter(RequeueAfter(errTransientCause, 10*time.Millisecond))
	require.True(t, ok)
	require.Equal(t, MinRecheckAfter, after, "a tiny delay must not become a hot loop")
	_, ok = IsRequeueAfter(errTransientCause)
	require.False(t, ok, "control: a plain error is not a requeue")
}

// CONTROL: the same pass with a plain error is today's behaviour. Without it, the no-write test above
// would pass on a runtime that never writes anything on a failed Observe.
func TestRequeueAfter_ControlAPlainErrorStillWritesAndRecords(t *testing.T) {
	f := newRequeueFixture(t, "requeue-3", 5)
	f.ctrl.SetExternalClient(&fakeExternalClient{ObserveErr: errTransientCause})

	err := f.ctrl.handleObserve(context.TODO(), f.item.ObjectRef, false)
	require.Error(t, err)
	require.Equal(t, outcomeFailure, classifyOutcome(err))

	var synced, ready metav1.Condition
	for _, c := range f.conditions(t) {
		switch c.Type {
		case condition.TypeSynced:
			synced = c
		case condition.TypeReady:
			ready = c
		}
	}
	require.Equal(t, condition.ReasonReconcileError, synced.Reason)
	require.Equal(t, condition.ReasonObserveFailed, ready.Reason)
	require.Greater(t, f.eventCount(), 0, "a failed Observe records an event")
}

// Only Observe honours it. Create, Update and Delete get the cause as a plain error and run their
// ordinary failure handling: the conditions are written, the finalizer stays on a failed Delete, and
// the error handed back is not a requeue.
func TestRequeueAfter_OtherPhasesTreatItAsThePlainErrorItWraps(t *testing.T) {
	deferral := RequeueAfter(errTransientCause, time.Second)

	t.Run("update", func(t *testing.T) {
		f := newRequeueFixture(t, "requeue-update", 5)
		f.ctrl.SetExternalClient(&fakeExternalClient{ObserveExists: true, ObserveUpToDate: false, UpdateErr: deferral})
		err := f.ctrl.handleUpdate(context.TODO(), f.item.ObjectRef)
		require.ErrorIs(t, err, errTransientCause)
		_, isRequeue := IsRequeueAfter(err)
		require.False(t, isRequeue, "Update must not return a requeue")
		require.Equal(t, outcomeFailure, classifyOutcome(err))
		var synced metav1.Condition
		for _, c := range f.conditions(t) {
			if c.Type == condition.TypeSynced {
				synced = c
			}
		}
		require.Equal(t, condition.ReasonReconcileError, synced.Reason, "the failure is recorded as any Update failure")
	})

	t.Run("create", func(t *testing.T) {
		f := newRequeueFixture(t, "requeue-create", 5)
		f.ctrl.SetExternalClient(&fakeExternalClient{CreateErr: deferral})
		err := f.ctrl.handleCreate(context.TODO(), f.item.ObjectRef)
		require.ErrorIs(t, err, errTransientCause)
		_, isRequeue := IsRequeueAfter(err)
		require.False(t, isRequeue, "Create must not return a requeue")
	})

	t.Run("delete", func(t *testing.T) {
		f := newRequeueFixture(t, "requeue-delete", 5)
		f.ctrl.SetExternalClient(&fakeExternalClient{ObserveExists: true, ObserveUpToDate: true, DeleteErr: deferral})
		res := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace)
		cur, err := res.Get(context.TODO(), f.obj.GetName(), metav1.GetOptions{})
		require.NoError(t, err)
		cur.SetFinalizers([]string{finalizerName, "test.krateo.io/hold"})
		now := metav1.Now()
		cur.SetDeletionTimestamp(&now)
		_, err = res.Update(context.TODO(), cur, metav1.UpdateOptions{})
		require.NoError(t, err)

		err = f.ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: ctrlevent.Delete, ObjectRef: f.item.ObjectRef})
		require.ErrorIs(t, err, errTransientCause)
		_, isRequeue := IsRequeueAfter(err)
		require.False(t, isRequeue, "Delete must not return a requeue")
		after, err := res.Get(context.TODO(), f.obj.GetName(), metav1.GetOptions{})
		require.NoError(t, err)
		require.Contains(t, after.GetFinalizers(), finalizerName, "a failed Delete keeps our finalizer")
	})
}
