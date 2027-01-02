//go:build envtest

package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// seenClient notes when a handler first got each spec value, as the cdc reads the spec of the object it is given.
type seenClient struct {
	mu    sync.Mutex
	seen  map[string]time.Time
	began map[string]chan struct{}
	work  time.Duration
	bad   string
}

func (s *seenClient) look(mg *unstructured.Unstructured) error {
	v, _, _ := unstructured.NestedString(mg.Object, "spec", "field1")
	k := mg.GetName() + "=" + v
	s.mu.Lock()
	if _, ok := s.seen[k]; !ok {
		s.seen[k] = time.Now()
	}
	if c, ok := s.began[k]; ok {
		close(c)
		delete(s.began, k)
	}
	s.mu.Unlock()
	time.Sleep(s.work)
	if s.bad != "" && v == s.bad {
		return errors.New("refused value")
	}
	return nil
}
func (s *seenClient) at(k string) time.Time { s.mu.Lock(); defer s.mu.Unlock(); return s.seen[k] }
func (s *seenClient) Observe(_ context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, s.look(mg)
}
func (s *seenClient) Create(context.Context, *unstructured.Unstructured) error { return nil }
func (s *seenClient) Update(_ context.Context, mg *unstructured.Unstructured) error {
	return s.look(mg)
}
func (s *seenClient) Delete(context.Context, *unstructured.Unstructured) error { return nil }

func changeEnv(t *testing.T) (dynamic.Interface, kubernetes.Interface) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("no API server")
	}
	preserve := true
	env := &envtest.Environment{CRDs: []*apiextensionsv1.CustomResourceDefinition{{
		ObjectMeta: metav1.ObjectMeta{Name: "tests.test.example.org"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "test.example.org", Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: "tests", Singular: "test", Kind: "Test", ListKind: "TestList"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: "v1", Served: true, Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{Status: &apiextensionsv1.CustomResourceSubresourceStatus{}},
				Schema:       &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: &preserve}},
			}},
		},
	}}}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	cfg.QPS, cfg.Burst = 1000, 1000
	dyn, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)
	kc, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	return dyn, kc
}

type changeRun struct {
	t   *testing.T
	h   *seenClient
	res dynamic.ResourceInterface
}

// start runs a controller with one worker on n objects; likeCDC maps a spec change to Observe, as the cdc does.
func start(t *testing.T, dyn dynamic.Interface, kc kubernetes.Interface, ns string, n int, work, resync time.Duration, likeCDC bool, h *seenClient) changeRun {
	_, err := kc.CoreV1().Namespaces().Create(context.TODO(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	require.NoError(t, err)
	opts := createTestOptions()
	opts.Client, opts.Namespace, opts.ResyncInterval, opts.MaxRetries = dyn, ns, resync, 5
	opts.GlobalRateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[any](6*time.Second, time.Minute)
	opts.ActionsEvent = ctrlevent.NewDefaultActionsEvent()
	if likeCDC {
		opts.ActionsEvent.MutateEvent(ctrlevent.CRUpdated, ctrlevent.Observe)
	}
	h.seen, h.began, h.work = map[string]time.Time{}, map[string]chan struct{}{}, work
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	c, err := New(sid, opts)
	require.NoError(t, err)
	c.SetExternalClient(h)
	res := dyn.Resource(opts.GVR).Namespace(ns)
	for i := range n {
		o := createTestUnstructured(fmt.Sprintf("o%03d", i), ns)
		o.SetResourceVersion("")
		_, err := res.Create(context.TODO(), o, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = c.Run(ctx, 1); close(done) }()
	t.Cleanup(func() { stop(); <-done })
	return changeRun{t, h, res}
}

func (r changeRun) change(name, v string) time.Time {
	r.t.Helper()
	_, err := r.res.Patch(context.TODO(), name, types.MergePatchType, []byte(`{"spec":{"field1":"`+v+`"}}`), metav1.PatchOptions{})
	require.NoError(r.t, err)
	return time.Now()
}

func (r changeRun) waited(k string, since time.Time, limit time.Duration) (time.Duration, bool) {
	for time.Since(since) < limit {
		if a := r.h.at(k); !a.IsZero() {
			return max(a.Sub(since), 0), true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return limit, false
}

// 100 objects, 50 ms a pass, a resync every 10 s: a row of about 6 s after every tick. One change every 250 ms, so
// that many of them meet a waiting look.
func TestEnvtest_AChangePassesTheWaitingLooks(t *testing.T) {
	dyn, kc := changeEnv(t)
	for i, cdc := range []bool{true, false} {
		r := start(t, dyn, kc, fmt.Sprintf("row-%d", i), 100, 50*time.Millisecond, 10*time.Second, cdc, &seenClient{})
		time.Sleep(12 * time.Second)
		at := map[string]time.Time{}
		for j := range 48 {
			n := fmt.Sprintf("o%03d", j)
			at[n+"=new"] = r.change(n, "new")
			time.Sleep(250 * time.Millisecond)
		}
		var w []float64
		slow := 0
		for k, since := range at {
			d, _ := r.waited(k, since, 30*time.Second)
			if d > time.Second {
				slow++
			}
			w = append(w, float64(int(d.Seconds()*100))/100)
		}
		sort.Float64s(w)
		require.Zero(t, slow, "likeCDC=%v: changes that waited over 1 s; waits %v", cdc, w)
	}
}

// A second change while the pass for the first one runs (1 s).
func TestEnvtest_ChangeDuringAPass(t *testing.T) {
	dyn, kc := changeEnv(t)
	for i, cdc := range []bool{true, false} {
		r := start(t, dyn, kc, fmt.Sprintf("run-%d", i), 1, time.Second, time.Hour, cdc, &seenClient{})
		time.Sleep(4 * time.Second)
		begun := make(chan struct{})
		r.h.mu.Lock()
		r.h.began["o000=one"] = begun
		r.h.mu.Unlock()
		first := r.change("o000", "one")
		<-begun
		d1, _ := r.waited("o000=one", first, time.Minute)
		second := r.change("o000", "two")
		d2, ok := r.waited("o000=two", second, 15*time.Second)
		require.True(t, ok, "likeCDC=%v: no pass saw the second change", cdc)
		require.Less(t, d1, time.Second)
		require.Less(t, d2, 2*time.Second, "likeCDC=%v", cdc)
	}
}

// The value is refused and its retry waits 6 s; the mended value comes meanwhile.
func TestEnvtest_ChangeDuringThePauseAfterAFailure(t *testing.T) {
	dyn, kc := changeEnv(t)
	for i, cdc := range []bool{true, false} {
		r := start(t, dyn, kc, fmt.Sprintf("ret-%d", i), 1, 50*time.Millisecond, time.Hour, cdc, &seenClient{bad: "bad"})
		time.Sleep(3 * time.Second)
		f := r.change("o000", "bad")
		r.waited("o000=bad", f, 10*time.Second)
		time.Sleep(500 * time.Millisecond)
		m := r.change("o000", "good")
		d, ok := r.waited("o000=good", m, 20*time.Second)
		require.True(t, ok, "likeCDC=%v: no pass saw the mended value", cdc)
		require.Less(t, d, time.Second, "likeCDC=%v", cdc)
	}
}
