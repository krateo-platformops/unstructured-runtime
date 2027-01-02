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
	"k8s.io/apimachinery/pkg/types"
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
func startDeletes(t *testing.T, dyn dynamic.Interface, kc kubernetes.Interface, ns string, workers int, pause time.Duration, d *deleteClient) (res dynamic.ResourceInterface, turned *atomic.Int64) {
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
	c, err := New(sid, opts)
	require.NoError(t, err)
	c.SetExternalClient(d)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = c.Run(ctx, workers); close(done) }()
	t.Cleanup(func() { stop(); <-done })
	return dyn.Resource(opts.GVR).Namespace(ns), turned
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

func held(res dynamic.ResourceInterface, o *unstructured.Unstructured) bool {
	for range 2000 {
		n, err := res.Get(context.TODO(), o.GetName(), metav1.GetOptions{})
		if err == nil && n.GetUID() == o.GetUID() && meta.FinalizerExists(n, finalizerName) {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// 20 names, each deleted and created again at once, over and over.
func TestEnvtest_DeletedAndCreatedAgain(t *testing.T) {
	dyn, kc := changeEnv(t)
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			d := &deleteClient{work: 5 * time.Millisecond}
			res, turned := startDeletes(t, dyn, kc, fmt.Sprintf("again-%d", workers), workers, time.Second, d)
			var mu sync.Mutex
			var wg sync.WaitGroup
			var asked []types.UID
			var slowest time.Duration
			lost, unheld := 0, 0
			end := time.Now().Add(40 * time.Second)
			for i := range 20 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					name := fmt.Sprintf("o%03d", i)
					o, _, ok := again(t, res, name, 30*time.Second)
					for ok && time.Now().Before(end) {
						if !held(res, o) {
							mu.Lock()
							unheld++
							mu.Unlock()
						}
						time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond)
						if err := res.Delete(context.TODO(), name, metav1.DeleteOptions{}); err != nil {
							t.Errorf("delete %s: %v", name, err)
							return
						}
						uid := o.GetUID()
						var took time.Duration
						o, took, ok = again(t, res, name, 30*time.Second)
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
			require.Greater(t, len(asked), 200, "premise")
			require.Zero(t, d.living, "Delete was called without a deletionTimestamp")
			require.Zero(t, without, "objects went without a Delete")
			require.Zero(t, lost, "deletions were lost")
			require.Zero(t, unheld, "objects without our finalizer")
			require.Less(t, slowest, 10*time.Second)
			require.Positive(t, turned.Load(), "premise: no Delete event met a new object")
		})
	}
}

// A refused Delete waits for a minute while its object goes and another one takes the name. The new one's own
// deletion doesn't wait for that minute.
func TestEnvtest_CreatedAgainWhileADeleteWaits(t *testing.T) {
	dyn, kc := changeEnv(t)
	d := &deleteClient{work: 5 * time.Millisecond}
	res, _ := startDeletes(t, dyn, kc, "waits", 1, time.Minute, d)
	for i := range 3 {
		name := fmt.Sprintf("w%d", i)
		d.refuse.Store(true)
		old, _, ok := again(t, res, name, time.Second)
		require.True(t, ok)
		require.True(t, held(res, old))
		require.NoError(t, res.Delete(context.TODO(), name, metav1.DeleteOptions{}))
		require.Eventually(t, func() bool { return d.of(old.GetUID()) > 0 }, 5*time.Second, 5*time.Millisecond)
		time.Sleep(500 * time.Millisecond)
		_, err := res.Patch(context.TODO(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		require.NoError(t, err)
		n, _, ok := again(t, res, name, 5*time.Second)
		require.True(t, ok)
		d.refuse.Store(false)
		require.True(t, held(res, n))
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
