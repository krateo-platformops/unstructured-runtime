package controller

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// redundantVendor models a POST-with-server-assigned-id vendor: the resource does not exist until a
// Create is requested, every Create is recorded, and Observe answers from that state. Declining makes
// CreateWithResult report Requested=false (a kind whose create verb is not declared yet).
type redundantVendor struct {
	mockExternalClient
	declining atomic.Bool
	exists    atomic.Bool
	creates   atomic.Int64 // calls into the handler's Create
	requested atomic.Int64 // creates that actually reached the vendor
}

func (v *redundantVendor) Observe(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	return ExternalObservation{ResourceExists: v.exists.Load(), ResourceUpToDate: true}, nil
}

func (v *redundantVendor) CreateWithResult(ctx context.Context, mg *unstructured.Unstructured) (CreateResult, error) {
	v.creates.Add(1)
	if v.declining.Load() {
		return CreateResult{Requested: false, Reason: "NoCreateVerbDeclared"}, nil
	}
	v.requested.Add(1)
	v.exists.Store(true)
	return CreateResult{Requested: true}, nil
}

// redundantEdit is the person's write: mutate the live object's annotations in one Update.
func redundantEdit(t *testing.T, opts Options, name string, mutate func(*unstructured.Unstructured)) {
	t.Helper()
	r := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace)
	live, err := r.Get(context.TODO(), name, metav1.GetOptions{})
	require.NoError(t, err)
	mutate(live)
	_, err = r.Update(context.TODO(), live, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func redundantEventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	require.Eventually(t, f, 10*time.Second, 25*time.Millisecond, what)
}

// A declined create is stamped external-create-not-requested; a person removes that marker (leaving the
// older external-create-pending newest, so the create reads as incomplete beyond the recovery grace); the
// recovery finds the resource absent and the create goes ahead. The vendor must see exactly ONE create
// (production, oasgen-provider 1.11.0 on unstructured-runtime v1.43.1: PUT 201, 409, 409).
//
// The control is a second create that IS legitimate: the external resource is then lost and a person
// clears external-create-pending (the documented way to ask for a new create). The same counter must
// read 2, which shows the harness sees a second Create when one is wanted.
func TestRedundantCreateAfterRecovery(t *testing.T) {
	obj := createTestUnstructured("redundant", "test-namespace")
	opts := withRealResourceVersions(drainTestOptions([]runtime.Object{obj}, durPtr(-1)))
	opts.WatchAnnotations = DefaultWatchAnnotations()
	// The removal of not-requested queues nothing by itself; the next resync is what visits the object.
	opts.ResyncInterval = 2 * time.Second

	ext := &redundantVendor{}
	ext.declining.Store(true)
	c := newDrainController(t, opts, ext)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, 2) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return")
		}
	}()

	// 1. The declined create: not-requested stamped, nothing reached the vendor.
	redundantEventually(t, "the declined create was stamped not-requested", func() bool {
		live, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Get(context.TODO(), "redundant", metav1.GetOptions{})
		return err == nil && !meta.GetExternalCreateNotRequested(live).IsZero()
	})
	time.Sleep(500 * time.Millisecond) // let the declined pass's own follow-ups settle
	require.Zero(t, ext.requested.Load(), "precondition: the declined create reached the vendor")
	declined := ext.creates.Load()
	require.GreaterOrEqual(t, declined, int64(1))

	// 2. The vendor now accepts creates. A person removes the not-requested marker, which makes pending
	// the newest marker again; the pending marker is older than the recovery grace (time has passed
	// since the declined pass), so the next pass over the object recovers and creates. The edit also
	// rewrites pending's value, which stands for that elapsed time and is itself a watched change (it
	// queues the Observe here; in production the next resync does).
	ext.declining.Store(false)
	redundantEdit(t, opts, "redundant", func(o *unstructured.Unstructured) {
		meta.SetExternalCreatePending(o, time.Now().Add(-10*time.Minute))
		meta.RemoveAnnotations(o, meta.AnnotationKeyExternalCreateNotRequested)
		require.True(t, meta.ExternalCreateIncomplete(o), "precondition: the object must read as an incomplete create")
	})
	declined = ext.creates.Load()

	redundantEventually(t, "the create reached the vendor", func() bool { return ext.requested.Load() >= 1 })
	time.Sleep(3 * time.Second) // well past the production 1.5 s window, inside the 30 s resync
	// assert, not require: the control below must still run, so a failure here is read against it.
	afterRemoval := ext.requested.Load()
	assert.EqualValues(t, 1, afterRemoval, "creates that reached the vendor after the marker was removed")
	assert.EqualValues(t, declined+1, ext.creates.Load(), "handler Create calls after the marker was removed (want exactly one)")

	// 3. Control: a legitimate second create is seen by the same counter.
	ext.exists.Store(false)
	redundantEdit(t, opts, "redundant", func(o *unstructured.Unstructured) {
		meta.RemoveAnnotations(o, meta.AnnotationKeyExternalCreatePending)
	})
	redundantEventually(t, "control: the legitimate second create was counted", func() bool { return ext.requested.Load() > afterRemoval })
	time.Sleep(time.Second)
	t.Logf("control: creates reaching the vendor: %d after the removal, %d after the legitimate re-request", afterRemoval, ext.requested.Load())
	require.Greater(t, ext.requested.Load(), afterRemoval, "control: the harness must see a create it was asked for")
}
