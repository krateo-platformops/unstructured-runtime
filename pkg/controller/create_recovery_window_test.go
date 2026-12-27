package controller

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// windowClient answers the existence check with a fixed answer or a fixed error and counts what
// acts: Delete and Create.
type windowClient struct {
	err     error
	creates atomic.Int32
	deletes atomic.Int32
}

func (c *windowClient) Exists(context.Context, *unstructured.Unstructured) (bool, error) {
	return false, c.err
}
func (c *windowClient) Observe(context.Context, *unstructured.Unstructured) (ExternalObservation, error) {
	return ExternalObservation{ResourceExists: false}, nil
}
func (c *windowClient) Create(context.Context, *unstructured.Unstructured) error {
	c.creates.Add(1)
	return nil
}
func (c *windowClient) Update(context.Context, *unstructured.Unstructured) error { return nil }
func (c *windowClient) Delete(context.Context, *unstructured.Unstructured) error {
	c.deletes.Add(1)
	return nil
}

// #137 (Diego, 2026-11-29): the confirm-the-negative window is a controller option, and it applies to
// an absent ANSWER only.
func TestCreateRecoveryWindowIsConfigurable(t *testing.T) {
	const min = time.Minute
	for _, tc := range []struct {
		name     string
		window   time.Duration // Options.ExternalCreateRecoveryGracePeriod
		age      time.Duration
		err      error // nil => the check answers absent
		deleting bool
		proceeds bool
	}{
		{name: "30m window, 10m old, deleting: waits", window: 30 * min, age: 10 * min, deleting: true},
		{name: "30m window, 10m old, live: waits", window: 30 * min, age: 10 * min},
		{name: "30m window, 31m old, deleting: Delete runs", window: 30 * min, age: 31 * min, deleting: true, proceeds: true},
		{name: "30m window, 31m old, live: create retried", window: 30 * min, age: 31 * min, proceeds: true},
		{name: "30s window, 1m old, deleting: honoured", window: 30 * time.Second, age: min, deleting: true, proceeds: true},
		{name: "30s window, 1m old, live: honoured", window: 30 * time.Second, age: min, proceeds: true},
		{name: "unset, 1m old: default 2m waits", age: min},
		{name: "unset, 3m old: default 2m proceeds", age: 3 * min, proceeds: true},
		{name: "ExistenceUndetermined at 31m, 30m window, deleting: still waits", window: 30 * min, age: 31 * min, err: ExistenceUndetermined(errors.New("503")), deleting: true},
		{name: "ExistenceUndetermined at 31m, 30m window, live: still waits", window: 30 * min, age: 31 * min, err: ExistenceUndetermined(errors.New("503"))},
		{name: "unmarked error at 31m, 30m window, deleting: still waits", window: 30 * min, age: 31 * min, err: errors.New("boom"), deleting: true},
		{name: "unmarked error at 31m, 30m window, live: still waits", window: 30 * min, age: 31 * min, err: errors.New("boom")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ec := &windowClient{err: tc.err}
			ctrl, evt, opts := gateControllerWith(t, nil, ec, func(o *Options) { o.ExternalCreateRecoveryGracePeriod = tc.window })
			t.Cleanup(ctrl.queue.ShutDown)
			ctrl.runCtx = context.Background()
			res := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace)
			ctx := context.Background()

			u, err := res.Get(ctx, evt.ObjectRef.Name, metav1.GetOptions{})
			require.NoError(t, err)
			u.SetFinalizers([]string{finalizerName})
			meta.SetExternalCreatePending(u, time.Now().Add(-tc.age))
			if tc.deleting {
				now := metav1.Now()
				u.SetDeletionTimestamp(&now)
				evt.EventType = ctrlevent.Delete
			} else {
				evt.EventType = ctrlevent.Create
			}
			_, err = res.Update(ctx, u, metav1.UpdateOptions{})
			require.NoError(t, err)

			ctrl.items.Store(ctrlevent.DigestForEvent(evt), markOf(evt))
			ctrl.queue.AddWithOpts(priorityqueue.AddOpts{}, evt)
			require.True(t, ctrl.processNext(ctx, "test"))

			got, err := res.Get(ctx, evt.ObjectRef.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if !tc.proceeds {
				require.Zero(t, ec.deletes.Load(), "Delete ran inside the window / on an error")
				require.Zero(t, ec.creates.Load(), "Create ran inside the window / on an error")
				require.True(t, meta.ExternalCreateIncomplete(got), "the marker was cleared")
				require.True(t, slices.Contains(got.GetFinalizers(), finalizerName), "the finalizer was released")
				return
			}
			require.False(t, meta.ExternalCreateIncomplete(got), "the marker survived past the window")
			if tc.deleting {
				require.EqualValues(t, 1, ec.deletes.Load())
				require.False(t, slices.Contains(got.GetFinalizers(), finalizerName))
			} else {
				require.Zero(t, ec.deletes.Load())
				require.EqualValues(t, 1, ec.creates.Load(), "the create was not retried once")
			}
		})
	}
}

func TestCreateRecoveryWindowValidation(t *testing.T) {
	for _, tc := range []struct {
		d       time.Duration
		wantErr bool
		want    time.Duration
	}{
		{d: 0, want: externalCreateRecoveryGracePeriod},
		{d: time.Second, want: time.Second},
		{d: 30 * time.Minute, want: 30 * time.Minute},
		{d: maxExternalCreateRecoveryGracePeriod, want: maxExternalCreateRecoveryGracePeriod},
		{d: -time.Second, wantErr: true},
		{d: maxExternalCreateRecoveryGracePeriod + time.Second, wantErr: true},
	} {
		t.Run(tc.d.String(), func(t *testing.T) {
			opts := createTestOptions()
			opts.ExternalCreateRecoveryGracePeriod = tc.d
			err := opts.validate()
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			ctrl, _, _ := gateControllerWith(t, nil, &windowClient{}, func(o *Options) { o.ExternalCreateRecoveryGracePeriod = tc.d })
			require.Equal(t, tc.want, ctrl.createRecoveryGrace)
		})
	}
}
