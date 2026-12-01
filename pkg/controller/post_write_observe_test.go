package controller

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/workqueue"
)

// #155: after a SUCCESSFUL Create or Update the runtime queues one Observe, so Ready stops saying
// Creating/Updating once the vendor has converged instead of at the next resync (measured: 132 s).
//
// These tests drive the real loop (informer, queue, workers) with a 30 s resync, and
// PostWriteObserveAfter = MinRecheckAfter (the floor, so the test is short). The assertion is on the
// TIME of the second Observe: with the follow-up dropped it is a resync away and the wait times out.
// The queue and the scheduler take no injected clock, so this uses real time, as recheck_after_test.go.

// postWriteClient scripts one handler and records when each hook returned.
type postWriteClient struct {
	mockExternalClient
	mu       sync.Mutex
	observes []time.Time
	// confirmations[i] is IsPostWriteObserve for observes[i].
	confirmations []bool
	creates       []time.Time
	updates       []time.Time

	observe func(n int) ExternalObservation
	update  func(n int) error
	create  func(n int) (CreateResult, error)
}

func (c *postWriteClient) Observe(ctx context.Context, _ *unstructured.Unstructured) (ExternalObservation, error) {
	c.mu.Lock()
	c.observes = append(c.observes, time.Now())
	c.confirmations = append(c.confirmations, IsPostWriteObserve(ctx))
	n := len(c.observes)
	c.mu.Unlock()
	return c.observe(n), nil
}

func (c *postWriteClient) Update(context.Context, *unstructured.Unstructured) error {
	c.mu.Lock()
	c.updates = append(c.updates, time.Now())
	n := len(c.updates)
	c.mu.Unlock()
	err := c.update(n)
	c.mu.Lock()
	c.updates[n-1] = time.Now() // the instant the pass has its verdict: the delay is measured from here
	c.mu.Unlock()
	return err
}

func (c *postWriteClient) CreateWithResult(context.Context, *unstructured.Unstructured) (CreateResult, error) {
	c.mu.Lock()
	c.creates = append(c.creates, time.Now())
	n := len(c.creates)
	c.mu.Unlock()
	res, err := c.create(n)
	c.mu.Lock()
	c.creates[n-1] = time.Now()
	c.mu.Unlock()
	return res, err
}

func (c *postWriteClient) times(s *[]time.Time) []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), (*s)...)
}

func (c *postWriteClient) waitObserves(n int, within time.Duration) []time.Time {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if ts := c.times(&c.observes); len(ts) >= n {
			return ts
		}
		time.Sleep(20 * time.Millisecond)
	}
	return c.times(&c.observes)
}

// runPostWrite starts the controller on one object (annotated when policy is not empty).
func runPostWrite(t *testing.T, ext *postWriteClient, policy string, limiter workqueue.TypedRateLimiter[any]) func() {
	t.Helper()
	obj := createTestUnstructured("postwrite", "test-namespace")
	if policy != "" {
		obj.SetAnnotations(map[string]string{meta.AnnotationKeyManagementPolicy: policy})
	}
	opts := withRealResourceVersions(drainTestOptions([]runtime.Object{obj}, durPtr(-1)))
	opts.MaxRetries = 5
	opts.PostWriteObserveAfter = MinRecheckAfter
	if limiter != nil {
		opts.GlobalRateLimiter = limiter
	}
	c := newDrainController(t, opts, ext)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, 2) }()
	return func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return")
		}
	}
}

var (
	postWriteDrift  = ExternalObservation{ResourceExists: true, ResourceUpToDate: false}
	postWriteAbsent = ExternalObservation{ResourceExists: false}
	// window is how long the controls wait for a follow-up that must NOT come: the delay plus slack.
	window = MinRecheckAfter + slack + time.Second
)

func TestPostWriteObserve_AfterSuccessfulCreate(t *testing.T) {
	ext := &postWriteClient{
		observe: func(n int) ExternalObservation {
			if n == 1 {
				return postWriteAbsent
			}
			return settled
		},
		create: func(int) (CreateResult, error) { return CreateResult{Requested: true}, nil },
	}
	stop := runPostWrite(t, ext, "", nil)
	defer stop()

	obs := ext.waitObserves(2, window)
	cr := ext.times(&ext.creates)
	require.Len(t, cr, 1, "precondition: the create pass ran")
	require.GreaterOrEqual(t, len(obs), 2, "no Observe within %s of a successful Create (resync is 30s)", window)
	gap := obs[1].Sub(cr[0])
	require.GreaterOrEqual(t, gap, MinRecheckAfter-50*time.Millisecond, "the follow-up came before the settle delay")
	require.Less(t, gap, MinRecheckAfter+slack, "the follow-up Observe came %s after the Create", gap)
}

func TestPostWriteObserve_AfterSuccessfulUpdate(t *testing.T) {
	ext := &postWriteClient{
		observe: func(n int) ExternalObservation {
			if n == 1 {
				return postWriteDrift
			}
			return settled
		},
		update: func(int) error { return nil },
	}
	stop := runPostWrite(t, ext, "", nil)
	defer stop()

	obs := ext.waitObserves(2, window)
	up := ext.times(&ext.updates)
	require.Len(t, up, 1, "precondition: the update pass ran")
	require.GreaterOrEqual(t, len(obs), 2, "no Observe within %s of a successful Update (resync is 30s)", window)
	gap := obs[1].Sub(up[0])
	require.GreaterOrEqual(t, gap, MinRecheckAfter-50*time.Millisecond, "the follow-up came before the settle delay")
	require.Less(t, gap, MinRecheckAfter+slack, "the follow-up Observe came %s after the Update", gap)
}

// CONTROL: a failed Update keeps today's behaviour: its own backoff retry (an Update, 20 s away here),
// and no Observe.
func TestPostWriteObserve_FailedUpdateGetsNoFollowUp(t *testing.T) {
	ext := &postWriteClient{
		observe: func(int) ExternalObservation { return postWriteDrift },
		update:  func(int) error { return errors.New("vendor said no") },
	}
	stop := runPostWrite(t, ext, "", fixedDelayLimiter{d: 20 * time.Second})
	defer stop()

	// Anchor on the failure having happened, so a zero here is not "nothing ran".
	deadline := time.Now().Add(5 * time.Second)
	for len(ext.times(&ext.updates)) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.Len(t, ext.times(&ext.updates), 1, "precondition: the failing update ran")
	time.Sleep(window)
	require.Len(t, ext.times(&ext.observes), 1, "a failed Update queued an Observe follow-up")
	require.Len(t, ext.times(&ext.updates), 1, "the failed Update's retry came before its 20s backoff")
}

// CONTROL: an Update the policy withholds is dispatched as Observe and is not a write.
func TestPostWriteObserve_WithheldUpdateGetsNoFollowUp(t *testing.T) {
	ext := &postWriteClient{
		observe: func(int) ExternalObservation { return postWriteDrift },
		update:  func(int) error { return nil },
	}
	stop := runPostWrite(t, ext, "observe", nil)
	defer stop()

	obs := ext.waitObserves(1, 5*time.Second)
	require.Len(t, obs, 1, "precondition: the observe ran")
	time.Sleep(window)
	require.Empty(t, ext.times(&ext.updates), "the policy withholds update, yet the handler's Update ran")
	require.Len(t, ext.times(&ext.observes), 1, "a withheld Update queued an Observe follow-up")
}

// CONTROL: a create the client reports it did not request is not a write.
func TestPostWriteObserve_CreateNotRequestedGetsNoFollowUp(t *testing.T) {
	ext := &postWriteClient{
		observe: func(int) ExternalObservation { return postWriteAbsent },
		create: func(int) (CreateResult, error) {
			return CreateResult{Requested: false, Reason: "NoCreateVerbDeclared"}, nil
		},
	}
	stop := runPostWrite(t, ext, "", nil)
	defer stop()

	deadline := time.Now().Add(5 * time.Second)
	for len(ext.times(&ext.creates)) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.Len(t, ext.times(&ext.creates), 1, "precondition: the not-requested create pass ran")
	time.Sleep(window)
	require.Len(t, ext.times(&ext.observes), 1, "a create that requested nothing queued an Observe follow-up")
}

// Dedup: the queue's own key is the whole Event (QueuedAt included), so it does NOT collapse two
// follow-ups; scheduleRecheck's recheckPending does. Two successful writes in a row queue ONE Observe.
func TestPostWriteObserve_TwoSuccessesQueueOneObserve(t *testing.T) {
	ctrl, evt, _ := gateControllerWith(t, nil, &postWriteClient{update: func(int) error { return nil }}, func(o *Options) {
		o.PostWriteObserveAfter = MinRecheckAfter
	})
	t.Cleanup(ctrl.queue.ShutDown)

	require.NoError(t, ctrl.handleUpdate(context.Background(), evt.ObjectRef))
	require.NoError(t, ctrl.handleUpdate(context.Background(), evt.ObjectRef))
	require.Zero(t, ctrl.queue.Len(), "the follow-up must wait out its delay")

	time.Sleep(MinRecheckAfter + 300*time.Millisecond)
	require.Equal(t, 1, ctrl.queue.Len(), "two successful writes must queue exactly one Observe")
}

func TestPostWriteObserve_OptionBounds(t *testing.T) {
	for name, tc := range map[string]struct {
		d       time.Duration
		wantErr bool
		want    time.Duration
	}{
		"zero resolves to the default": {0, false, defaultPostWriteObserveAfter},
		"explicit":                     {30 * time.Second, false, 30 * time.Second},
		"negative is refused":          {-time.Second, true, 0},
		"above the cap is refused":     {maxPostWriteObserveAfter + time.Second, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			opts := createTestOptions()
			opts.PostWriteObserveAfter = tc.d
			sid, err := shortid.New(1, shortid.DefaultABC, 2342)
			require.NoError(t, err)
			ctrl, err := New(sid, opts)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, ctrl.postWriteObserveAfter)
		})
	}
}

// (d) A laggy vendor: after a successful Create the follow-up sees the resource still absent. The
// confirmation must not dispatch a second Create, nor chain another follow-up.
func TestPostWriteObserve_LaggyCreateIsNotCreatedAgain(t *testing.T) {
	ext := &postWriteClient{
		observe: func(int) ExternalObservation { return postWriteAbsent },
		create:  func(int) (CreateResult, error) { return CreateResult{Requested: true}, nil },
	}
	stop := runPostWrite(t, ext, "", nil)
	defer stop()

	// Anchor: the follow-up Observe really ran (observe #2), so zero Creates after it is not "nothing ran".
	obs := ext.waitObserves(2, window)
	require.Len(t, obs, 2, "precondition: the post-write Observe ran")
	time.Sleep(window)
	require.Len(t, ext.times(&ext.creates), 1, "the post-write Observe dispatched another Create")
	require.Len(t, ext.times(&ext.observes), 2, "the post-write Observe chained another follow-up")
}

// (e) A laggy vendor: after a successful Update the follow-up still sees drift. No second Update, and
// no chain: at most one post-write Observe.
func TestPostWriteObserve_LaggyUpdateIsNotUpdatedAgain(t *testing.T) {
	ext := &postWriteClient{
		observe: func(int) ExternalObservation { return postWriteDrift },
		update:  func(int) error { return nil },
	}
	stop := runPostWrite(t, ext, "", nil)
	defer stop()

	obs := ext.waitObserves(2, window)
	require.Len(t, obs, 2, "precondition: the post-write Observe ran")
	time.Sleep(window)
	require.Len(t, ext.times(&ext.updates), 1, "the post-write Observe dispatched another Update")
	require.Len(t, ext.times(&ext.observes), 2, "the post-write Observe chained another follow-up")
}

// A pass that is NOT a post-write confirmation (a watch event, the resync) that finds the resource
// absent or drifted queues the Create or Update exactly as before; the PostWrite one queues nothing.
func TestPostWriteObserve_OnlyTheConfirmationIsSuppressed(t *testing.T) {
	for _, tc := range []struct {
		name string
		obs  ExternalObservation
		want ctrlevent.EventType
	}{
		{"absent", postWriteAbsent, ctrlevent.Create},
		{"drifted", postWriteDrift, ctrlevent.Update},
	} {
		for _, postWrite := range []bool{false, true} {
			t.Run(tc.name+"/postWrite="+map[bool]string{false: "false", true: "true"}[postWrite], func(t *testing.T) {
				ctrl, evt, _ := gateController(t, nil, &observingClient{obs: tc.obs})
				t.Cleanup(ctrl.queue.ShutDown)
				evt.PostWrite = postWrite
				require.NoError(t, ctrl.processItem(context.Background(), evt))
				if postWrite {
					require.Zero(t, ctrl.queue.Len(), "a post-write confirmation queued a %s", tc.want)
					return
				}
				require.Equal(t, 1, ctrl.queue.Len(), "a plain Observe must still queue the %s", tc.want)
				got, _, _ := ctrl.queue.GetWithPriority()
				require.Equal(t, tc.want, got.(ctrlevent.Event).EventType)
			})
		}
	}
}

func (c *postWriteClient) flags() []bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]bool(nil), c.confirmations...)
}

// The handler can tell the confirmation from the Observe that led to the write: through the real
// worker, only the Observe queued after a successful write sees IsPostWriteObserve true, once.
func TestPostWriteObserve_HandlerSeesTheConfirmationOnce(t *testing.T) {
	for name, ext := range map[string]*postWriteClient{
		"update": {
			observe: func(n int) ExternalObservation {
				if n == 1 {
					return postWriteDrift
				}
				return settled
			},
			update: func(int) error { return nil },
		},
		"create": {
			observe: func(n int) ExternalObservation {
				if n == 1 {
					return postWriteAbsent
				}
				return settled
			},
			create: func(int) (CreateResult, error) { return CreateResult{Requested: true}, nil },
		},
	} {
		t.Run(name, func(t *testing.T) {
			stop := runPostWrite(t, ext, "", nil)
			defer stop()

			require.Len(t, ext.waitObserves(2, window), 2, "precondition: the confirmation Observe ran")
			time.Sleep(window)
			require.Equal(t, []bool{false, true}, ext.flags(), "scheduled Observe false, confirmation true, nothing else")
		})
	}
}

// A failed Update never yields a true: its retry is an Update, not a confirmation.
func TestPostWriteObserve_FailedUpdateNeverFlagged(t *testing.T) {
	ext := &postWriteClient{
		observe: func(int) ExternalObservation { return postWriteDrift },
		update:  func(int) error { return errors.New("vendor said no") },
	}
	stop := runPostWrite(t, ext, "", fixedDelayLimiter{d: 20 * time.Second})
	defer stop()

	deadline := time.Now().Add(5 * time.Second)
	for len(ext.times(&ext.updates)) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.Len(t, ext.times(&ext.updates), 1, "precondition: the failing update ran")
	time.Sleep(window)
	require.Equal(t, []bool{false}, ext.flags())
}

// A withheld Update is no write: no confirmation, so never a true.
func TestPostWriteObserve_WithheldUpdateNeverFlagged(t *testing.T) {
	ext := &postWriteClient{
		observe: func(int) ExternalObservation { return postWriteDrift },
		update:  func(int) error { return nil },
	}
	stop := runPostWrite(t, ext, "observe", nil)
	defer stop()

	require.Len(t, ext.waitObserves(1, 5*time.Second), 1, "precondition: the observe ran")
	time.Sleep(window)
	require.Equal(t, []bool{false}, ext.flags())
}

// Per pass: the value follows the event's PostWrite flag exactly (a resync or watch Observe is
// PostWrite=false), and the helpers round-trip.
func TestPostWriteObserve_ContextFollowsTheEventFlag(t *testing.T) {
	require.False(t, IsPostWriteObserve(context.Background()))
	require.True(t, IsPostWriteObserve(WithPostWriteObserve(context.Background())))

	for _, postWrite := range []bool{false, true} {
		ext := &postWriteClient{observe: func(int) ExternalObservation { return settled }}
		ctrl, evt, _ := gateController(t, nil, ext)
		t.Cleanup(ctrl.queue.ShutDown)
		evt.PostWrite = postWrite
		require.NoError(t, ctrl.processItem(context.Background(), evt))
		require.Equal(t, []bool{postWrite}, ext.flags())
	}
}
