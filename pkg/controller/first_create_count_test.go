package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
)

// An ordinary first create: no markers, no recovery. Observe finds the resource absent and the
// handler's create is called exactly once, and not again through the resync that follows.
func TestFirstCreateCallsHandlerOnce(t *testing.T) {
	obj := createTestUnstructured("first", "test-namespace")
	opts := withRealResourceVersions(drainTestOptions([]runtime.Object{obj}, durPtr(-1)))
	opts.WatchAnnotations = DefaultWatchAnnotations()
	opts.ResyncInterval = 2 * time.Second

	ext := &redundantVendor{}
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

	redundantEventually(t, "the first create reached the handler", func() bool { return ext.creates.Load() >= 1 })
	time.Sleep(5 * time.Second) // past two resyncs: observation only
	t.Logf("First-create call count: %d", ext.creates.Load())
	require.EqualValues(t, 1, ext.creates.Load(), "handler create calls for an ordinary first create")
}
