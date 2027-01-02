package controller

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/priorityqueue"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/ratelimit"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
)

// hookClient runs a function per call, so a test decides what a pass does while it runs.
type hookClient struct {
	observe func(*unstructured.Unstructured) (ExternalObservation, error)
	create  func(*unstructured.Unstructured) error
	del     func(*unstructured.Unstructured) error
}

var upToDate = ExternalObservation{ResourceExists: true, ResourceUpToDate: true}

func (h *hookClient) Observe(_ context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	if h.observe == nil {
		return upToDate, nil
	}
	return h.observe(mg)
}
func (h *hookClient) Create(_ context.Context, mg *unstructured.Unstructured) error {
	if h.create == nil {
		return nil
	}
	return h.create(mg)
}
func (h *hookClient) Update(_ context.Context, mg *unstructured.Unstructured) error {
	_, err := h.Observe(context.Background(), mg)
	return err
}
func (h *hookClient) Delete(_ context.Context, mg *unstructured.Unstructured) error {
	if h.del == nil {
		return nil
	}
	return h.del(mg)
}

// trackedQueue knows which events it holds, delayed ones included, which Len does not tell.
type trackedQueue struct {
	priorityqueue.PriorityQueue[any]
	mu   sync.Mutex
	held map[any]bool
}

func track(c *Controller) *trackedQueue {
	q := &trackedQueue{PriorityQueue: c.queue, held: map[any]bool{}}
	c.queue = q
	return q
}
func (q *trackedQueue) AddWithOpts(o priorityqueue.AddOpts, items ...any) {
	q.mu.Lock()
	for _, i := range items {
		q.held[i] = true
	}
	q.mu.Unlock()
	q.PriorityQueue.AddWithOpts(o, items...)
}
func (q *trackedQueue) TakeDelayed(i any) bool {
	ok := q.PriorityQueue.TakeDelayed(i)
	if ok {
		q.mu.Lock()
		delete(q.held, i)
		q.mu.Unlock()
	}
	return ok
}
func (q *trackedQueue) GetWithPriority() (any, int, bool) {
	i, p, down := q.PriorityQueue.GetWithPriority()
	q.mu.Lock()
	delete(q.held, i)
	q.mu.Unlock()
	return i, p, down
}
func (q *trackedQueue) count() int { q.mu.Lock(); defer q.mu.Unlock(); return len(q.held) }

// changeFixture is a controller whose failed passes pause for pause; its workers are the test itself.
func changeFixture(t *testing.T, pause time.Duration, h *hookClient) (*Controller, ctrlevent.Event, *trackedQueue, Options) {
	ctrl, ev, opts := gateControllerWith(t, nil, h, func(o *Options) {
		o.GlobalRateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[any](pause, pause)
	})
	t.Cleanup(ctrl.queue.ShutDown)
	return ctrl, ev, track(ctrl), opts
}

func pass(t *testing.T, c *Controller) {
	t.Helper()
	require.Eventually(t, func() bool { return c.queue.Len() > 0 }, 5*time.Second, time.Millisecond, "nothing is queued")
	require.True(t, c.processNext(context.Background(), "test"))
}

func addObjects(t *testing.T, o Options, ev ctrlevent.Event, names ...string) []ctrlevent.Event {
	t.Helper()
	var out []ctrlevent.Event
	for _, n := range names {
		_, err := o.Client.Resource(o.GVR).Namespace(o.Namespace).Create(context.Background(), createTestUnstructured(n, o.Namespace), metav1.CreateOptions{})
		require.NoError(t, err)
		e := ev
		e.ObjectRef.Name = n
		out = append(out, e)
	}
	return out
}

// A change passes the periodic looks of the other objects, although its own object's look is the last of
// them, and that look makes no second pass.
func TestQueueChange_TheWaitingLookMovesToTheFront(t *testing.T) {
	var order []string
	h := &hookClient{}
	h.observe = func(mg *unstructured.Unstructured) (ExternalObservation, error) {
		order = append(order, mg.GetName())
		return upToDate, nil
	}
	ctrl, ev, q, opts := changeFixture(t, time.Hour, h)
	now := time.Now()
	evs := append(addObjects(t, opts, ev, "a", "b", "c"), ev)
	for _, e := range evs {
		require.True(t, queuePeriodic(ctrl, at(e, now)))
	}
	for i := range 3 { // any number of changes
		ctrl.queueChange(ctrl.queue, at(ev, now.Add(time.Duration(i+1)*time.Second)))
	}
	require.Equal(t, 4, q.count(), "the change was queued beside the look")
	for range 4 {
		pass(t, ctrl)
	}
	require.Equal(t, []string{"gate-obj", "a", "b", "c"}, order)
	require.Zero(t, q.count(), "a second pass follows")
}

// A change during a pass is acted on right after it, before every look, once however many there were.
func TestQueueChange_DuringAPassOneMoreFollows(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("the running pass fails=%v", fail), func(t *testing.T) {
			var order []string
			var ctrl *Controller
			var ev ctrlevent.Event
			h := &hookClient{}
			h.observe = func(mg *unstructured.Unstructured) (ExternalObservation, error) {
				order = append(order, mg.GetName())
				if len(order) == 1 {
					for range 3 {
						ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
					}
					if fail {
						return ExternalObservation{}, errors.New("no answer")
					}
				}
				return upToDate, nil
			}
			ctrl, e, q, opts := changeFixture(t, time.Hour, h)
			ev = e
			other := addObjects(t, opts, ev, "a")[0]
			require.True(t, queuePeriodic(ctrl, at(ev, time.Now())))
			require.True(t, queuePeriodic(ctrl, at(other, time.Now())))
			for range 3 {
				pass(t, ctrl)
			}
			require.Equal(t, []string{"gate-obj", "gate-obj", "a"}, order)
			require.Zero(t, q.count(), "another pass follows")
		})
	}
}

// The pass that runs can be one without a mark (the look after a write). The change then waits parked, and
// makes the retry of that pass needless.
func TestQueueChange_DuringAPassWithoutAMark(t *testing.T) {
	passes := 0
	var ctrl *Controller
	var ev ctrlevent.Event
	h := &hookClient{observe: func(*unstructured.Unstructured) (ExternalObservation, error) {
		if passes++; passes == 1 {
			ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
			return ExternalObservation{}, errors.New("no answer")
		}
		return upToDate, nil
	}}
	ctrl, ev, q, _ := changeFixture(t, time.Hour, h)
	ctrl.queue.AddWithOpts(priorityqueue.AddOpts{}, at(ev, time.Now()))
	pass(t, ctrl)
	pass(t, ctrl)
	require.Equal(t, 2, passes)
	require.Zero(t, q.count(), "the failed pass keeps a retry that nobody needs")
}

// A parked look that an object's change turned urgent comes back in front of the other looks.
func TestQueueChange_AParkedLookComesBackInFront(t *testing.T) {
	var order []string
	h := &hookClient{}
	h.observe = func(mg *unstructured.Unstructured) (ExternalObservation, error) {
		order = append(order, mg.GetName())
		return upToDate, nil
	}
	ctrl, ev, _, opts := changeFixture(t, time.Hour, h)
	running := at(ev, time.Now())
	require.True(t, ctrl.objects.begin(running, NormalPriority))
	require.True(t, queuePeriodic(ctrl, at(ev, time.Now())))
	pass(t, ctrl) // parked
	ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
	require.True(t, queuePeriodic(ctrl, at(addObjects(t, opts, ev, "a")[0], time.Now())))
	for _, p := range ctrl.objects.end(running) {
		ctrl.requeueParked(p)
	}
	pass(t, ctrl)
	pass(t, ctrl)
	require.Equal(t, []string{"gate-obj", "a"}, order)
}

// A mended value is tried at once. Something that changes the object without end gets pausesEnded such tries
// and then waits out the pause like everybody, but still before the looks.
func TestQueueChange_EndsThePauseAfterAFailureButNotForEver(t *testing.T) {
	for _, duringThePass := range []bool{false, true} {
		t.Run(fmt.Sprintf("during the pass=%v", duringThePass), func(t *testing.T) {
			passes := 0
			var ctrl *Controller
			var ev ctrlevent.Event
			h := &hookClient{observe: func(*unstructured.Unstructured) (ExternalObservation, error) {
				passes++
				if duringThePass {
					ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
				}
				return ExternalObservation{}, errors.New("refused value")
			}}
			ctrl, ev, q, _ := changeFixture(t, time.Hour, h)
			require.True(t, queuePeriodic(ctrl, at(ev, time.Now())))
			pass(t, ctrl)
			for range 50 {
				if !duringThePass {
					ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
				}
				if ctrl.queue.Len() > 0 {
					pass(t, ctrl)
				}
			}
			require.Equal(t, 1+pausesEnded, passes)
			require.Equal(t, 1, q.count(), "the retry is lost")
			require.Equal(t, 1, marks(ctrl), "the retry has no mark")
		})
	}
}

// The value that ends a pause gets all its retries.
func TestQueueChange_AMendedValueHasAllItsRetries(t *testing.T) {
	passes := 0
	h := &hookClient{observe: func(*unstructured.Unstructured) (ExternalObservation, error) {
		passes++
		return ExternalObservation{}, errors.New("no answer")
	}}
	ctrl, ev, q, _ := changeFixture(t, 30*time.Millisecond, h)
	require.True(t, queuePeriodic(ctrl, at(ev, time.Now())))
	for range ctrl.maxRetries {
		pass(t, ctrl)
	}
	ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
	for q.count() > 0 {
		pass(t, ctrl)
	}
	require.Equal(t, 2*ctrl.maxRetries+1, passes)
	require.Zero(t, marks(ctrl), "used-up retries leave a mark: the object is never looked at again")
}

// The look after a write never starts an update. When it failed and waits, a change turns it into a full look.
func TestQueueChange_OnAWaitingLookAfterAWrite(t *testing.T) {
	first := true
	h := &hookClient{observe: func(*unstructured.Unstructured) (ExternalObservation, error) {
		if first {
			first = false
			return ExternalObservation{}, errors.New("no answer")
		}
		return ExternalObservation{ResourceExists: true}, nil // drifted
	}}
	ctrl, ev, q, _ := changeFixture(t, time.Hour, h)
	look := at(ev, time.Now())
	look.PostWrite = true
	ctrl.queue.AddWithOpts(priorityqueue.AddOpts{}, look)
	pass(t, ctrl)
	require.Equal(t, 1, q.count(), "premise: it waits")
	ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
	pass(t, ctrl)
	next, _, _ := ctrl.queue.GetWithPriority()
	require.Equal(t, ctrlevent.Update, next.(ctrlevent.Event).EventType)
}

// A wait that the rate limits ask for stays. Only its place in the row changes.
func TestQueueChange_DoesNotEndARateLimit(t *testing.T) {
	ctrl, ev, q, _ := changeFixture(t, time.Hour, &hookClient{})
	ctrl.finishPass(&ratelimit.DeferredError{Deferral: &ratelimit.Deferral{Key: "k"}, After: 300 * time.Millisecond}, at(ev, time.Now()), LowPriority)
	ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
	require.Zero(t, ctrl.queue.Len())
	require.Equal(t, 1, q.count())
	_, priority, _ := ctrl.queue.GetWithPriority()
	require.Equal(t, HighPriority, priority)
}

// A planned requeue and a lost status race are waits about the old object, so a change ends them, and what
// they requeue later keeps the change's place.
func TestQueueChange_EndsPlannedWaits(t *testing.T) {
	for name, err := range map[string]error{
		"planned":     RequeueAfter(errors.New("kind not served"), time.Hour),
		"status race": fmt.Errorf("write: %w", tools.ErrStatusConflict),
	} {
		t.Run(name, func(t *testing.T) {
			ctrl, ev, q, _ := changeFixture(t, time.Hour, &hookClient{})
			ctrl.finishPass(err, at(ev, time.Now()), LowPriority)
			require.Zero(t, ctrl.queue.Len(), "premise: it waits")
			ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
			require.Equal(t, 1, ctrl.queue.Len())
			require.Equal(t, 1, q.count())
		})
	}
	t.Run("a change's own planned requeue stays in front", func(t *testing.T) {
		first := true
		h := &hookClient{observe: func(*unstructured.Unstructured) (ExternalObservation, error) {
			if first {
				first = false
				return ExternalObservation{}, RequeueAfter(errors.New("not yet"), time.Second)
			}
			return upToDate, nil
		}}
		ctrl, ev, _, _ := changeFixture(t, time.Hour, h)
		ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
		pass(t, ctrl)
		_, priority, _ := ctrl.queue.GetWithPriority()
		require.Equal(t, HighPriority, priority)
	})
}

// A create that failed waits out its pause. A periodic look leaves it there, a change brings it forward: the
// look at the changed object decides on the create, and that one must not wait for the old one's time.
func TestQueueChange_BringsTheFailedCreateForward(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed=%v", changed), func(t *testing.T) {
			h := &hookClient{
				observe: func(*unstructured.Unstructured) (ExternalObservation, error) { return ExternalObservation{}, nil },
				create:  func(*unstructured.Unstructured) error { return CreateNotCommitted(errors.New("refused")) },
			}
			ctrl, ev, q, _ := changeFixture(t, time.Hour, h)
			ctrl.runCtx = context.Background()
			create := at(ev, time.Now())
			create.EventType = ctrlevent.Create
			require.True(t, ctrl.queueOnce(ctrl.queue, create, HighPriority))
			pass(t, ctrl)
			require.Equal(t, 1, q.count(), "premise: the create waits")
			require.Zero(t, ctrl.queue.Len(), "premise: the create waits")
			want := 0
			if changed {
				want = 1
				ctrl.queueChange(ctrl.queue, at(ev, time.Now()))
			} else {
				require.True(t, queuePeriodic(ctrl, at(ev, time.Now())))
			}
			pass(t, ctrl)
			require.Equal(t, want, ctrl.queue.Len(), "creates that are due")
			require.Equal(t, 1, q.count(), "one create for the object")
		})
	}
}

// A create that a change asked for during a create's pass keeps the time of the change. So the success of the
// running one, which came later, makes it a look and not a second create.
func TestQueueChange_DuringACreateMakesNoSecondCreate(t *testing.T) {
	creates, exists := 0, false
	var ctrl *Controller
	var ev ctrlevent.Event
	h := &hookClient{}
	h.observe = func(*unstructured.Unstructured) (ExternalObservation, error) {
		return ExternalObservation{ResourceExists: exists, ResourceUpToDate: exists}, nil
	}
	h.create = func(*unstructured.Unstructured) error {
		creates++
		c := at(ev, time.Now())
		c.EventType = ctrlevent.Create
		ctrl.queueChange(ctrl.queue, c)
		time.Sleep(1100 * time.Millisecond) // the success marker has whole seconds
		exists = true
		return nil
	}
	ctrl, ev, _, _ = changeFixture(t, time.Hour, h)
	ctrl.runCtx = context.Background()
	c := at(ev, time.Now())
	c.EventType = ctrlevent.Create
	require.True(t, ctrl.queueOnce(ctrl.queue, c, HighPriority))
	pass(t, ctrl)
	time.Sleep(1100 * time.Millisecond)
	pass(t, ctrl)
	require.Equal(t, 1, creates)
}

func marks(c *Controller) (n int) {
	c.items.Range(func(any, any) bool { n++; return true })
	return n
}

// EVERY MARK HAS ITS EVENT AND EVERY EVENT ITS MARK, after each step of a random sequence. A mark without an
// event ends the object's looks for good; an event without a mark lets them pile up. One goroutine does all,
// so the two can be compared exactly.
func TestQueueChange_MarksAndEventsStayInStep(t *testing.T) {
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	rnd := rand.New(rand.NewSource(seed))
	var ctrl *Controller
	var evs []ctrlevent.Event
	counts := map[string]int{}
	change := func() {
		counts[ctrl.queueChange(ctrl.queue, at(evs[rnd.Intn(len(evs))], time.Now()))]++
	}
	h := &hookClient{observe: func(*unstructured.Unstructured) (ExternalObservation, error) {
		for range rnd.Intn(3) {
			change()
		}
		switch n := rnd.Intn(200); {
		case n == 0:
			return ExternalObservation{}, RequeueAfter(errors.New("not yet"), 0)
		case n < 60:
			return ExternalObservation{}, errors.New("no answer")
		case n < 90:
			return ExternalObservation{ResourceExists: true}, nil // drifted: an Update follows
		case n < 120:
			return ExternalObservation{}, nil // absent: a Create follows
		case n < 125:
			return ExternalObservation{}, &ratelimit.DeferredError{Deferral: &ratelimit.Deferral{Key: "k"}, After: time.Millisecond}
		}
		return upToDate, nil
	}}
	ctrl, ev, q, opts := changeFixture(t, 2*time.Millisecond, h)
	ctrl.runCtx = context.Background()
	ctrl.maxRetries = 3
	evs = addObjects(t, opts, ev, "a", "b", "c")
	for _, e := range evs[:] {
		u := e
		u.EventType = ctrlevent.Update
		evs = append(evs, u)
	}

	check := func(step int) {
		t.Helper()
		q.mu.Lock()
		defer q.mu.Unlock()
		marked := map[any]bool{}
		ctrl.items.Range(func(_, v any) bool {
			m := v.(queueMark)
			require.False(t, m.running, "step %d: nothing runs", step)
			require.True(t, q.held[m.event], "step %d: the mark of %v has no event, the object is never looked at again", step, m.event)
			marked[m.event] = true
			return true
		})
		for e := range q.held {
			if !e.(ctrlevent.Event).PostWrite {
				require.True(t, marked[e], "step %d: %v waits without a mark", step, e)
			}
		}
	}
	for i := range 4000 {
		switch n := rnd.Intn(10); {
		case n < 2:
			change()
		case n < 5:
			ctrl.queueOnce(ctrl.queue, at(evs[rnd.Intn(len(evs))], time.Now()), LowPriority)
		default:
			if ctrl.queue.Len() > 0 {
				pass(t, ctrl)
			} else {
				time.Sleep(time.Millisecond)
			}
		}
		if i%500 == 0 {
			ctrl.pauseEnds.Clear() // or nearly every later change finds none left
		}
		check(i)
	}
	t.Log(counts)
	for _, c := range []string{"queued", "one more pass follows the running one", "the waiting event moves to the front", "the pause ends", "waits out the pause"} {
		require.Positive(t, counts[c], "premise: %q never happened", c)
	}
}

// specWatch notes per object the newest spec value a pass began with, and passes that overlap.
type specWatch struct {
	mu       sync.Mutex
	rnd      *rand.Rand
	seen     map[string]int
	active   map[string]bool
	overlaps int
	calls    atomic.Int64
	failing  atomic.Bool
}

func (s *specWatch) observe(mg *unstructured.Unstructured) (ExternalObservation, error) {
	v, _, _ := unstructured.NestedString(mg.Object, "spec", "field1")
	n, _ := strconv.Atoi(v)
	s.mu.Lock()
	if s.active[mg.GetName()] {
		s.overlaps++
	}
	s.active[mg.GetName()] = true
	s.seen[mg.GetName()] = max(n, s.seen[mg.GetName()])
	d, fail := time.Duration(s.rnd.Intn(4))*time.Millisecond, s.rnd.Intn(4) == 0
	s.mu.Unlock()
	time.Sleep(d)
	s.mu.Lock()
	s.active[mg.GetName()] = false
	s.mu.Unlock()
	s.calls.Add(1)
	if fail && s.failing.Load() {
		return ExternalObservation{}, errors.New("no answer")
	}
	return upToDate, nil
}

// The last spec is always seen within a bound, and never by two passes at once: many writers, several
// workers, the real informer, both mappings of a spec change, failures, status writes, looks in between. No
// resync comes to the rescue.
func TestQueueChange_TheLastSpecIsAlwaysSeen(t *testing.T) {
	for _, likeCDC := range []bool{true, false} {
		t.Run(fmt.Sprintf("a changed spec is an Observe=%v", likeCDC), func(t *testing.T) {
			seed := time.Now().UnixNano()
			t.Logf("seed %d", seed)
			rnd := rand.New(rand.NewSource(seed))
			s := &specWatch{rnd: rand.New(rand.NewSource(seed + 1)), seen: map[string]int{}, active: map[string]bool{}}
			s.failing.Store(true)
			opts := withRealResourceVersions(createTestOptions())
			opts.ResyncInterval, opts.MaxRetries = time.Hour, 5
			opts.GlobalRateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[any](50*time.Millisecond, 50*time.Millisecond)
			opts.ActionsEvent = ctrlevent.NewDefaultActionsEvent()
			if likeCDC {
				opts.ActionsEvent.MutateEvent(ctrlevent.CRUpdated, ctrlevent.Observe)
			}
			opts.WatchAnnotations = ctrlevent.NewAnnotationEvents(ctrlevent.AnnotationEvent{EventType: ctrlevent.Observe, Annotation: "look", OnAction: ctrlevent.OnAny})
			sid, err := shortid.New(1, shortid.DefaultABC, 2342)
			require.NoError(t, err)
			ctrl, err := New(sid, opts)
			require.NoError(t, err)
			ctrl.SetExternalClient(&hookClient{observe: s.observe})
			ev := ctrlevent.Event{EventType: ctrlevent.Observe}
			ev.ObjectRef.APIVersion, ev.ObjectRef.Kind, ev.ObjectRef.Namespace = "test.example.org/v1", "Test", opts.Namespace
			names := []string{"a", "b", "c", "d"}
			evs := addObjects(t, opts, ev, names...)
			ctx, stop := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); _ = ctrl.Run(ctx, 3) }()
			t.Cleanup(func() { stop(); <-done })

			res := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace)
			patch := func(name, body string, sub ...string) {
				_, err := res.Patch(ctx, name, types.MergePatchType, []byte(body), metav1.PatchOptions{}, sub...)
				require.NoError(t, err)
			}
			n := 0
			last := map[string]int{}
			for round := range 40 {
				for range 60 {
					i := rnd.Intn(len(names))
					switch rnd.Intn(6) {
					case 0:
						patch(names[i], fmt.Sprintf(`{"status":{"x":"%d"}}`, rnd.Int()), "status")
					case 1:
						patch(names[i], fmt.Sprintf(`{"metadata":{"annotations":{"look":"%d"}}}`, rnd.Int()))
					case 2:
						ctrl.queueOnce(ctrl.queue, at(evs[i], time.Now()), LowPriority)
					default:
						n++
						last[names[i]] = n
						patch(names[i], fmt.Sprintf(`{"spec":{"field1":"%d"}}`, n))
					}
					time.Sleep(time.Duration(rnd.Intn(800)) * time.Microsecond)
				}
				require.Eventually(t, func() bool {
					s.mu.Lock()
					defer s.mu.Unlock()
					for k, v := range last {
						if s.seen[k] < v {
							return false
						}
					}
					return true
				}, time.Second, 5*time.Millisecond, "round %d: a spec was written and no pass saw it", round)
			}
			s.failing.Store(false)
			require.Eventually(t, func() bool { return ctrl.queue.Len() == 0 && marks(ctrl) == 0 }, 20*time.Second, 10*time.Millisecond, "a mark is left")
			require.Zero(t, s.overlaps, "two passes of one object at once")
			t.Logf("%d spec writes, %d passes", n, s.calls.Load())

			// A status write starts nothing.
			before := s.calls.Load()
			for range 20 {
				patch("a", fmt.Sprintf(`{"status":{"x":"%d"}}`, rnd.Int()), "status")
			}
			time.Sleep(200 * time.Millisecond)
			require.Equal(t, before, s.calls.Load())
		})
	}
}

// What a person changes on an object whose deletion is being retried is acted on at once.
func TestQueueChange_OnAnObjectBeingDeleted(t *testing.T) {
	var deletes atomic.Int64
	h := &hookClient{del: func(*unstructured.Unstructured) error { deletes.Add(1); return errors.New("refused") }}
	opts := withRealResourceVersions(createTestOptions())
	opts.ResyncInterval, opts.MaxRetries = time.Hour, 5
	opts.GlobalRateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[any](time.Hour, time.Hour)
	opts.ActionsEvent = ctrlevent.NewDefaultActionsEvent()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	ctrl, err := New(sid, opts)
	require.NoError(t, err)
	ctrl.SetExternalClient(h)
	o := createTestUnstructured("gone", opts.Namespace)
	o.SetDeletionTimestamp(&metav1.Time{Time: time.Now()})
	meta.AddFinalizer(o, finalizerName)
	res := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace)
	_, err = res.Create(context.Background(), o, metav1.CreateOptions{})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = ctrl.Run(ctx, 1) }()
	t.Cleanup(func() { stop(); <-done })
	patch := func(body string) {
		_, err := res.Patch(ctx, "gone", types.MergePatchType, []byte(body), metav1.PatchOptions{})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return ctrl.informer.HasSynced() }, 5*time.Second, time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	patch(`{"metadata":{"labels":{"x":"1"}}}`)
	require.Eventually(t, func() bool { return deletes.Load() == 1 }, 5*time.Second, 5*time.Millisecond, "premise: the deletion was tried")
	time.Sleep(200 * time.Millisecond)
	patch(`{"metadata":{"labels":{"x":"2"}}}`)
	time.Sleep(200 * time.Millisecond)
	require.EqualValues(t, 1, deletes.Load(), "control: an irrelevant write ended the pause")
	patch(`{"spec":{"field1":"mended"}}`)
	require.Eventually(t, func() bool { return deletes.Load() == 2 }, 5*time.Second, 5*time.Millisecond, "the change waits out the pause")
}
