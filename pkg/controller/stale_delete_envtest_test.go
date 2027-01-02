//go:build envtest

package controller

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/workqueue"
)

// deleteClient notes for which objects the external resource was deleted.
type deleteClient struct {
	work    time.Duration
	refuse  atomic.Bool
	mu      sync.Mutex
	deletes map[types.UID]int
	living  int // Delete calls for an object without a deletionTimestamp
}

func (d *deleteClient) Observe(context.Context, *unstructured.Unstructured) (ExternalObservation, error) {
	time.Sleep(d.work)
	return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
}
func (d *deleteClient) Create(context.Context, *unstructured.Unstructured) error { return nil }
func (d *deleteClient) Update(context.Context, *unstructured.Unstructured) error { return nil }
func (d *deleteClient) Delete(_ context.Context, mg *unstructured.Unstructured) error {
	d.mu.Lock()
	d.deletes[mg.GetUID()]++
	if mg.GetDeletionTimestamp() == nil {
		d.living++
	}
	d.mu.Unlock()
	time.Sleep(d.work)
	if d.refuse.Load() {
		return errors.New("refused")
	}
	return nil
}
func (d *deleteClient) of(u types.UID) int { d.mu.Lock(); defer d.mu.Unlock(); return d.deletes[u] }

// startDeletes runs a controller without a resync, so that what it misses stays missed. turned counts the
// Delete events that ran as an Observe.
func startDeletes(t *testing.T, dyn dynamic.Interface, kc kubernetes.Interface, ns string, workers int, pause time.Duration, d *deleteClient) (c *Controller, res dynamic.ResourceInterface, turned *atomic.Int64) {
	_, err := kc.CoreV1().Namespaces().Create(context.TODO(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	require.NoError(t, err)
	d.deletes, turned = map[types.UID]int{}, &atomic.Int64{}
	opts := createTestOptions()
	opts.Client, opts.Namespace, opts.ResyncInterval, opts.MaxRetries = dyn, ns, time.Hour, 5
	opts.GlobalRateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[any](pause, pause)
	opts.ActionsEvent = ctrlevent.NewDefaultActionsEvent()
	opts.Logger = logging.NewLogrLogger(funcr.NewJSON(func(s string) {
		if strings.Contains(s, "Dispatching the Delete as Observe") {
			turned.Add(1)
		}
	}, funcr.Options{}))
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	c, err = New(sid, opts)
	require.NoError(t, err)
	c.SetExternalClient(d)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = c.Run(ctx, workers); close(done) }()
	t.Cleanup(func() { stop(); <-done })
	return c, dyn.Resource(opts.GVR).Namespace(ns), turned
}

// again creates the object as soon as its name is free and returns it with the time that took.
func again(t *testing.T, res dynamic.ResourceInterface, name string, limit time.Duration) (*unstructured.Unstructured, time.Duration, bool) {
	o := createTestUnstructured(name, "")
	o.SetResourceVersion("")
	o.SetFinalizers(nil)
	since := time.Now()
	for time.Since(since) < limit {
		made, err := res.Create(context.TODO(), o.DeepCopy(), metav1.CreateOptions{})
		if err == nil {
			return made, time.Since(since), true
		}
		if !apierrors.IsAlreadyExists(err) {
			t.Errorf("create %s: %v", name, err)
			return nil, 0, false
		}
		time.Sleep(time.Millisecond)
	}
	return nil, limit, false
}

// forever is far less than the resync and far more than any machine needs: what takes longer was lost.
const forever = 5 * time.Minute

// held waits until the object has our finalizer, so until a pass has looked at it. It gives up when the queue has
// been empty for 10 s: nothing will look at the object then. While there is other work the object may wait.
func held(c *Controller, res dynamic.ResourceInterface, o *unstructured.Unstructured) bool {
	for busy := time.Now(); time.Since(busy) < 10*time.Second; time.Sleep(5 * time.Millisecond) {
		n, err := res.Get(context.TODO(), o.GetName(), metav1.GetOptions{})
		if err == nil && n.GetUID() == o.GetUID() && meta.FinalizerExists(n, finalizerName) {
			return true
		}
		if c.queue.Len() > 0 {
			busy = time.Now()
		}
	}
	return false
}

// 20 names, each deleted and created again at once, 12 times. A busy worker may leave an object waiting behind the
// deletions of the others, so that is not measured in time.
func TestEnvtest_DeletedAndCreatedAgain(t *testing.T) {
	dyn, kc := changeEnv(t)
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			d := &deleteClient{work: 5 * time.Millisecond}
			c, res, turned := startDeletes(t, dyn, kc, fmt.Sprintf("again-%d", workers), workers, time.Second, d)
			var mu sync.Mutex
			var wg sync.WaitGroup
			var asked []types.UID
			var slowest time.Duration
			lost, unheld := 0, 0
			for i := range 20 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					name := fmt.Sprintf("o%03d", i)
					o, _, ok := again(t, res, name, forever)
					for round := 0; ok && round < 12; round++ {
						if !held(c, res, o) {
							mu.Lock()
							unheld++
							mu.Unlock()
							return
						}
						time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond)
						if err := res.Delete(context.TODO(), name, metav1.DeleteOptions{}); err != nil {
							t.Errorf("delete %s: %v", name, err)
							return
						}
						uid := o.GetUID()
						var took time.Duration
						o, took, ok = again(t, res, name, forever)
						mu.Lock()
						asked = append(asked, uid)
						slowest = max(slowest, took)
						if !ok {
							lost++
						}
						mu.Unlock()
					}
				}()
			}
			wg.Wait()
			time.Sleep(2 * time.Second)
			without := 0
			for _, u := range asked {
				if d.of(u) == 0 {
					without++
				}
			}
			t.Logf("RESULT workers=%d: %d objects deleted and created again; Delete called without a deletionTimestamp %d times; %d Delete events ran as an Observe; gone without a Delete %d; never gone %d; never held %d; slowest deletion %v",
				workers, len(asked), d.living, turned.Load(), without, lost, unheld, slowest)
			require.Zero(t, d.living, "Delete was called without a deletionTimestamp")
			require.Zero(t, without, "objects went without a Delete")
			require.Zero(t, lost, "deletions were lost")
			require.Zero(t, unheld, "objects were never looked at")
			require.Len(t, asked, 20*12)
			require.Positive(t, turned.Load(), "premise: no Delete event met a new object")
		})
	}
}

// A refused Delete waits for a minute while its object goes and another one takes the name. The new one's own
// deletion doesn't wait for that minute.
func TestEnvtest_CreatedAgainWhileADeleteWaits(t *testing.T) {
	dyn, kc := changeEnv(t)
	d := &deleteClient{work: 5 * time.Millisecond}
	c, res, _ := startDeletes(t, dyn, kc, "waits", 1, time.Minute, d)
	for i := range 3 {
		name := fmt.Sprintf("w%d", i)
		d.refuse.Store(true)
		old, _, ok := again(t, res, name, time.Second)
		require.True(t, ok)
		require.True(t, held(c, res, old))
		require.NoError(t, res.Delete(context.TODO(), name, metav1.DeleteOptions{}))
		require.Eventually(t, func() bool { return d.of(old.GetUID()) > 0 }, 5*time.Second, 5*time.Millisecond)
		time.Sleep(500 * time.Millisecond)
		_, err := res.Patch(context.TODO(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		require.NoError(t, err)
		n, _, ok := again(t, res, name, 5*time.Second)
		require.True(t, ok)
		d.refuse.Store(false)
		require.True(t, held(c, res, n))
		time.Sleep(time.Second)
		require.Zero(t, d.of(n.GetUID()))
		require.NoError(t, res.Delete(context.TODO(), name, metav1.DeleteOptions{}))
		require.Eventually(t, func() bool {
			_, err := res.Get(context.TODO(), name, metav1.GetOptions{})
			return apierrors.IsNotFound(err)
		}, 5*time.Second, 5*time.Millisecond, "the new object's deletion waits")
		require.Equal(t, 1, d.of(n.GetUID()))
	}
}

// gapClient can cut the informer off: what happens meanwhile is seen only in the list that follows.
type gapClient struct {
	dynamic.Interface
	mu      sync.Mutex
	watches []watch.Interface
	open    chan struct{}
	expired bool
}

type gapResource struct {
	dynamic.NamespaceableResourceInterface
	g *gapClient
}

type gapNamespace struct {
	dynamic.ResourceInterface
	g *gapClient
}

func (g *gapClient) Resource(r schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return gapResource{g.Interface.Resource(r), g}
}

func (r gapResource) Namespace(ns string) dynamic.ResourceInterface {
	return gapNamespace{r.NamespaceableResourceInterface.Namespace(ns), r.g}
}

func (n gapNamespace) List(ctx context.Context, o metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	n.g.wait()
	n.g.mu.Lock()
	n.g.expired = false
	n.g.mu.Unlock()
	return n.ResourceInterface.List(ctx, o)
}

func (n gapNamespace) Watch(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
	n.g.wait()
	n.g.mu.Lock()
	defer n.g.mu.Unlock()
	if n.g.expired && o.SendInitialEvents == nil {
		return nil, apierrors.NewResourceExpired("too old resource version")
	}
	n.g.expired = false // one list after the gap, and no second one that would hide what the first one missed
	w, err := n.ResourceInterface.Watch(ctx, o)
	if err == nil {
		n.g.watches = append(n.g.watches, w)
	}
	return w, err
}

func (g *gapClient) wait() {
	g.mu.Lock()
	open := g.open
	g.mu.Unlock()
	if open != nil {
		<-open
	}
}

func (g *gapClient) cut() (end func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	open := make(chan struct{})
	g.open, g.expired = open, true
	for _, w := range g.watches {
		w.Stop()
	}
	g.watches = nil
	return sync.OnceFunc(func() {
		g.mu.Lock()
		g.open = nil
		g.mu.Unlock()
		close(open)
	})
}

// An object is replaced by another one of its name while the watch is cut: the informer reports that as one update.
func TestEnvtest_ReplacedWhileTheWatchWasCut(t *testing.T) {
	const hold = "test.example.org/hold"
	dyn, kc := changeEnv(t)
	create := func(t *testing.T, res dynamic.ResourceInterface, name, field string) *unstructured.Unstructured {
		o := createTestUnstructured(name, "")
		o.SetResourceVersion("")
		o.SetFinalizers([]string{hold})
		o.Object["spec"] = map[string]any{"field": field}
		made, err := res.Create(context.TODO(), o, metav1.CreateOptions{})
		require.NoError(t, err)
		return made
	}
	for _, tc := range []struct {
		name, field        string
		oldGoing, newGoing bool
	}{
		{name: "same-spec", field: "a"},
		{name: "other-spec", field: "b"},
		{name: "old-going", field: "a", oldGoing: true},
		{name: "new-going", field: "a", newGoing: true},
		{name: "both-going", field: "a", oldGoing: true, newGoing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &deleteClient{}
			g := &gapClient{Interface: dyn}
			c, res, _ := startDeletes(t, g, kc, "cut-"+tc.name, 1, time.Second, d)
			remove := func() { require.NoError(t, res.Delete(context.TODO(), "o", metav1.DeleteOptions{})) }
			old := create(t, res, "o", "a")
			require.True(t, held(c, res, old), "premise")
			c.ownMarkers.Store(markerKey(old, "a"), "b")
			if tc.oldGoing {
				remove()
				require.Eventually(t, func() bool { return d.of(old.GetUID()) > 0 }, forever, 10*time.Millisecond, "premise")
			}
			time.Sleep(time.Second) // the informer has all of it
			end := g.cut()
			defer end()
			if !tc.oldGoing {
				remove()
			}
			_, err := res.Patch(context.TODO(), "o", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
			require.NoError(t, err)
			n := create(t, res, "o", tc.field)
			if tc.newGoing {
				remove()
			}
			last := create(t, res, "last", "a")
			end()
			require.Eventually(t, func() bool {
				o, err := res.Get(context.TODO(), "last", metav1.GetOptions{})
				return err == nil && o.GetUID() == last.GetUID() && meta.FinalizerExists(o, finalizerName)
			}, forever, 10*time.Millisecond, "premise: the informer is back")
			require.Eventually(t, func() bool {
				_, kept := c.ownMarkers.Load(markerKey(old, "a"))
				return !kept
			}, 10*time.Second, 10*time.Millisecond, "the old one's records are kept")
			if tc.newGoing {
				require.Eventually(t, func() bool { return d.of(n.GetUID()) > 0 }, 10*time.Second, 10*time.Millisecond, "the new one's deletion is not seen")
				return
			}
			require.True(t, held(c, res, n), "the new one is never looked at")
			require.Zero(t, d.of(n.GetUID()))
		})
	}
}
