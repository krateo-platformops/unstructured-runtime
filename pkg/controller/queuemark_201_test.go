package controller

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func at(ev ctrlevent.Event, t time.Time) ctrlevent.Event {
	ev.QueuedAt = t
	return ev
}

// queuePeriodic is what the informer's resync does: a look is queued unless one waits.
func queuePeriodic(c *Controller, ev ctrlevent.Event) bool {
	if !c.claimMark(ctrlevent.DigestForEvent(ev), ev) {
		return false
	}
	c.queue.AddWithOpts(priorityqueue.AddOpts{Priority: LowPriority}, ev)
	return true
}

// #201: a look without a mark ends while a periodic look waits. The next resync must not queue a second one.
// Control: once the waiting look has run, the next resync queues again.
func TestQueueMark_APassLeavesTheMarkOfAWaitingLook(t *testing.T) {
	ctrl, ev, _ := gateController(t, nil, &countingClient{})
	t.Cleanup(ctrl.queue.ShutDown)
	now := time.Now()

	require.True(t, queuePeriodic(ctrl, at(ev, now)))
	ctrl.queue.AddWithOpts(priorityqueue.AddOpts{Priority: HighPriority}, at(ev, now.Add(time.Second))) // no mark
	require.True(t, ctrl.processNext(context.Background(), "test"))
	require.Equal(t, 1, ctrl.queue.Len(), "premise: the periodic look still waits")

	require.False(t, queuePeriodic(ctrl, at(ev, now.Add(time.Minute))), "the object now waits twice")

	require.True(t, ctrl.processNext(context.Background(), "test"))
	require.True(t, queuePeriodic(ctrl, at(ev, now.Add(2*time.Minute))), "control: the object is no longer looked at")
}

// A pass without a mark that fails keeps its quick retry, although a periodic look waits.
func TestQueueMark_ARetryIsQueuedBesideAWaitingLook(t *testing.T) {
	ctrl, ev, _ := gateController(t, nil, &countingClient{err: errors.New("no answer")})
	t.Cleanup(ctrl.queue.ShutDown)
	now := time.Now()
	require.True(t, queuePeriodic(ctrl, at(ev, now)))
	ctrl.queue.AddWithOpts(priorityqueue.AddOpts{Priority: HighPriority}, at(ev, now.Add(time.Second)))
	rq := recording(ctrl)
	require.True(t, ctrl.processNext(context.Background(), "test"))
	require.Equal(t, 1, rq.added(ctrlevent.Observe), "the failed pass has no retry")
	require.False(t, queuePeriodic(ctrl, at(ev, now.Add(time.Minute))), "the waiting look lost its mark")
}

// A parked look that another one replaces never runs. Its mark goes to the one that does, or the object's
// periodic looks would stay out of the queue for good.
func TestQueueMark_AReplacedLookHandsItsMarkOver(t *testing.T) {
	ctrl, ev, _ := gateController(t, nil, &countingClient{})
	t.Cleanup(ctrl.queue.ShutDown)
	now := time.Now()
	running := at(ev, now)
	require.True(t, ctrl.objects.begin(running, NormalPriority))

	require.True(t, queuePeriodic(ctrl, at(ev, now.Add(time.Second))))
	require.True(t, ctrl.processNext(context.Background(), "test")) // parked
	ctrl.queue.AddWithOpts(priorityqueue.AddOpts{}, at(ev, now.Add(2*time.Second)))
	require.True(t, ctrl.processNext(context.Background(), "test")) // parked in its place
	require.False(t, queuePeriodic(ctrl, at(ev, now.Add(3*time.Second))), "premise: a look is parked")

	parked := ctrl.objects.end(running)
	require.Len(t, parked, 1)
	ctrl.queue.AddWithOpts(priorityqueue.AddOpts{}, parked[0].event)
	require.True(t, ctrl.processNext(context.Background(), "test"))
	require.True(t, queuePeriodic(ctrl, at(ev, now.Add(4*time.Second))), "the object is never looked at again")
}

// moodyClient answers with every kind of result a pass can end with.
type moodyClient struct {
	countingClient
	mu  sync.Mutex
	rnd *rand.Rand
}

func (m *moodyClient) Observe(context.Context, *unstructured.Unstructured) (ExternalObservation, error) {
	m.mu.Lock()
	n, wait := m.rnd.Intn(8), time.Duration(m.rnd.Intn(3))*time.Millisecond
	m.mu.Unlock()
	m.calls.Add(1)
	time.Sleep(wait)
	switch n {
	case 0:
		return ExternalObservation{}, errors.New("no answer")
	case 1:
		return ExternalObservation{}, RequeueAfter(errors.New("not yet"), time.Second)
	case 2:
		return ExternalObservation{ResourceExists: true}, nil // drifted: an Update follows
	case 3:
		return ExternalObservation{ResourceExists: true, ResourceUpToDate: true, RecheckAfter: time.Second}, nil
	default:
		return ExternalObservation{ResourceExists: true, ResourceUpToDate: true}, nil
	}
}

// Whatever happens to an object, no mark is left once nothing waits: marked and unmarked looks, retries,
// planned requeues, parked and replaced events, on several workers, with objects deleted in between.
func TestQueueMark_NoMarkOutlivesItsEvent(t *testing.T) {
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	rnd := rand.New(rand.NewSource(seed))
	client := &moodyClient{rnd: rand.New(rand.NewSource(seed + 1))}
	ctrl, ev, opts := gateController(t, nil, client)
	ctrl.maxRetries = 2
	res := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace)
	var looks []ctrlevent.Event
	for _, name := range []string{"a", "b", "c"} {
		_, err := res.Create(context.Background(), createTestUnstructured(name, opts.Namespace), metav1.CreateOptions{})
		require.NoError(t, err)
		e := ev
		e.ObjectRef.Name = name
		looks = append(looks, e)
	}
	var replaced int
	ctrl.objects.onReplace = func(from, to ctrlevent.Event) { replaced++; ctrl.moveMark(from, to) } // under the gate's lock

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); ctrl.runWorker(ctx) }()
	}
	t.Cleanup(func() { cancel(); ctrl.queue.ShutDown(); wg.Wait() })

	for i := range 3000 {
		e := at(looks[rnd.Intn(len(looks))], time.Now())
		if rnd.Intn(2) == 0 {
			queuePeriodic(ctrl, e)
		} else {
			ctrl.queue.AddWithOpts(priorityqueue.AddOpts{Priority: rnd.Intn(3)}, e)
		}
		if i == 2000 {
			require.NoError(t, res.Delete(context.Background(), "c", metav1.DeleteOptions{}))
		}
		if i%10 == 0 {
			time.Sleep(time.Millisecond)
		}
	}

	left := func() (n int) {
		ctrl.items.Range(func(any, any) bool { n++; return true })
		return n
	}
	require.Eventually(t, func() bool { return ctrl.queue.Len() == 0 && left() == 0 }, 60*time.Second, 50*time.Millisecond,
		"marks without an event: these objects are never looked at again")
	require.Positive(t, replaced, "premise: no parked look was replaced")
	require.Greater(t, int(client.calls.Load()), 100, "premise: too few passes ran")
}
