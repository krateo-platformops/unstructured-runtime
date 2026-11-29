package controller

import (
	"context"
	"errors"
	"sync/atomic"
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

// needsObservedID models rest-dynamic-controller: it implements ExistenceChecker (so the
// recovery's existence check does NOT run Observe), Observe records the resource's identifier, and
// Update refuses client-side until that identifier has been recorded ("unresolved path parameter").
type needsObservedID struct {
	exists, upToDate bool

	observed                         atomic.Bool
	observes, updates, failedUpdates atomic.Int32
	creates, deletes                 atomic.Int32
}

var errUnresolvedID = errors.New("unresolved path parameter(s) [repositoryId] -- the value is absent")

func (n *needsObservedID) Exists(context.Context, *unstructured.Unstructured) (bool, error) {
	return n.exists, nil
}

func (n *needsObservedID) Observe(context.Context, *unstructured.Unstructured) (ExternalObservation, error) {
	n.observes.Add(1)
	n.observed.Store(true)
	return ExternalObservation{ResourceExists: n.exists, ResourceUpToDate: n.upToDate}, nil
}

func (n *needsObservedID) Create(context.Context, *unstructured.Unstructured) error {
	n.creates.Add(1)
	return nil
}

func (n *needsObservedID) Update(context.Context, *unstructured.Unstructured) error {
	n.updates.Add(1)
	if !n.observed.Load() {
		n.failedUpdates.Add(1)
		return errUnresolvedID
	}
	return nil
}

func (n *needsObservedID) Delete(context.Context, *unstructured.Unstructured) error {
	n.deletes.Add(1)
	return nil
}

// recoveredUpdateFixture creates a create-pending object and returns the controller, the handler and
// the Update event a spec change would queue.
func recoveredUpdateFixture(t *testing.T, ext *needsObservedID, pendingAge time.Duration) (*Controller, ctrlevent.Event, Options, string) {
	t.Helper()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := createTestOptions()
	ctrl, err := New(sid, opts)
	require.NoError(t, err)
	t.Cleanup(ctrl.queue.ShutDown)
	ctrl.SetExternalClient(ext)

	obj := createTestUnstructured("recovered-update", opts.Namespace)
	meta.SetExternalCreatePending(obj, time.Now().Add(-pendingAge))
	require.True(t, meta.ExternalCreateIncomplete(obj))
	_, err = opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)

	ev := ctrlevent.Event{
		EventType: ctrlevent.Update,
		ObjectRef: objectref.ObjectRef{APIVersion: obj.GetAPIVersion(), Kind: obj.GetKind(), Name: obj.GetName(), Namespace: obj.GetNamespace()},
	}
	return ctrl, ev, opts, obj.GetName()
}

// #144. A spec change made while create-pending is set is an Update event. The recovery finds the
// resource and records it as created; the Update must then not run in that same pass, before any
// Observe has let the handler record the identifier its Update needs. Observe runs first, finds
// drift, and enqueues the Update follow-up, which then succeeds.
func TestRecoveredUpdate_IsObservedBeforeItIsUpdated(t *testing.T) {
	ext := &needsObservedID{exists: true, upToDate: false}
	ctrl, ev, opts, name := recoveredUpdateFixture(t, ext, time.Minute)

	require.NoError(t, ctrl.processItem(context.TODO(), ev))

	got, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Get(context.TODO(), name, metav1.GetOptions{})
	require.NoError(t, err)
	require.False(t, meta.ExternalCreateIncomplete(got), "the recovery must leave the incomplete state")
	require.Equal(t, int32(1), ext.observes.Load(), "the recovered Update is dispatched as exactly one Observe")
	require.Equal(t, int32(0), ext.updates.Load(), "no Update may run before the Observe (the same pass)")
	require.Equal(t, 1, ctrl.queue.Len(), "the Observe finds drift and enqueues the Update follow-up")

	item, _ := ctrl.queue.Get()
	follow, ok := item.(ctrlevent.Event)
	require.True(t, ok)
	require.Equal(t, ctrlevent.Update, follow.EventType)
	require.True(t, follow.ObservedExisting, "the follow-up is marked as having observed the resource")

	require.NoError(t, ctrl.processItem(context.TODO(), follow), "the Update, after the Observe, succeeds")
	require.Equal(t, int32(1), ext.observes.Load())
	require.Equal(t, int32(1), ext.updates.Load(), "the spec change is applied: exactly one Update")
	require.Equal(t, int32(0), ext.failedUpdates.Load(), "no failed Update calls")
	require.Equal(t, int32(0), ext.creates.Load())
}

// The converted Observe finds NO drift: there is nothing to update, and calling Update would be
// wrong. No Update is the correct outcome, not a lost spec change.
func TestRecoveredUpdate_UpToDateResourceIsNotUpdated(t *testing.T) {
	ext := &needsObservedID{exists: true, upToDate: true}
	ctrl, ev, _, _ := recoveredUpdateFixture(t, ext, time.Minute)

	require.NoError(t, ctrl.processItem(context.TODO(), ev))

	require.Equal(t, int32(1), ext.observes.Load(), "the pass reached the dispatch and observed")
	require.Equal(t, int32(0), ext.updates.Load())
	require.Equal(t, int32(0), ext.failedUpdates.Load())
	require.Equal(t, 0, ctrl.queue.Len(), "no drift, no follow-up")
}

// Control: a recovery that found the resource ABSENT beyond the grace keeps today's dispatch. The
// Update runs in that pass, as an Update, and no Observe runs (the handler's Exists answered the
// recovery's question).
func TestRecoveredUpdate_AbsentBeyondGraceKeepsTodaysDispatch(t *testing.T) {
	ext := &needsObservedID{exists: false}
	ctrl, ev, opts, name := recoveredUpdateFixture(t, ext, 10*time.Minute)

	err := ctrl.processItem(context.TODO(), ev)
	require.ErrorIs(t, err, errUnresolvedID, "unchanged: the Update is dispatched and this handler refuses it")

	got, gerr := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Get(context.TODO(), name, metav1.GetOptions{})
	require.NoError(t, gerr)
	require.False(t, meta.ExternalCreateIncomplete(got), "the pending marker was removed after the grace")
	require.Equal(t, int32(1), ext.updates.Load(), "exactly one Update dispatched")
	require.Equal(t, int32(0), ext.observes.Load(), "no Observe: the recovery's answer came from Exists")
	require.Equal(t, int32(0), ext.creates.Load())
	require.Equal(t, int32(0), ext.deletes.Load())
}
