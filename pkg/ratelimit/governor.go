package ratelimit

import (
	"context"
	cryptorand "crypto/rand"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Governor decides how much concurrency a key currently gets.
type Governor interface {
	// TryAcquire NEVER BLOCKS. It either grants capacity — returning a release func — or returns a
	// Deferral saying why and, when a deadline exists, when to come back.
	//
	// NON-BLOCKING IS NOT AN OPTIMISATION, it is what keeps this design from contradicting itself.
	// Keys exist so one throttled endpoint cannot slow reconciles against every other endpoint. A
	// blocking acquire with a fixed worker pool lets every worker park on the one throttled key,
	// and then nothing processes the healthy keys either — reproducing exactly the global stall
	// keying exists to prevent. The first draft of the design blocked here and argued against
	// itself two sections later; the provider-runtime session caught it.
	TryAcquire(key string) (release func(), d *Deferral)

	// Observe folds a handler's signal into the state for its key.
	Observe(Signal)

	// Capacity reports the current effective concurrency for a key, for metrics and tests. It is
	// the number an operator used to set by hand.
	Capacity(key string) int

	// RequeueAfter is how long a deferred item should wait before it is retried. On the interface
	// rather than only on the concrete type because the WORKER is what requeues, and it holds a
	// Governor. The first version had it as a method on *aimd alone, so nothing that held the
	// interface could reach it — found while wiring the worker, before any caller existed.
	RequeueAfter(d *Deferral) time.Duration
}

// LocalGate is implemented by a governor that bounds the whole process by its own CPU saturation. A
// worker takes a slot BEFORE it pops the queue, so low capacity behaves like fewer workers and the
// queue's order is the order work runs in.
//
// AFTER THE POP IS WHERE THIS USED TO BE, AND IT INVERTED PRIORITY. A popped item that found no slot
// slept through its requeue delay, about 30s, so it missed the moment a slot freed, and the next
// undelayed resync took it. A spec change waited without bound behind objects with nothing to do
// (#72). Keys stay after the pop because a key needs the object; local capacity needs nothing from it.
//
// ONE GOVERNOR, ONE QUEUE. A worker holds its slot while idle in the queue's Get, which is what makes
// this "fewer workers", and it is only safe because nothing else competes for that slot. Sharing a
// governor between controllers would let an idle worker on one hold the only slot while another has
// a backlog, silently. The cdc and rest-dynamic-controller each run one controller per process.
type LocalGate interface {
	// AcquireLocal blocks until a slot is free and returns its release, safe to call more than once.
	// It returns false when ctx ends first. Without saturation it returns at once.
	AcquireLocal(ctx context.Context) (release func(), ok bool)
}

// RateLimitKeyer lets a handler name its rate-limit scope BEFORE a call is made. Optional: a
// handler that does not implement it is never gated.
//
// THIS CLOSES A CIRCULAR DEPENDENCY in the first draft of the design, found by the
// provider-runtime session. TryAcquire needs the key before the call; a Signal carries the key only
// once the handler has made the call. Both halves were written and neither could be satisfied. It
// was then written into the design document and not into this package, so it stayed open until the
// worker was wired and needed it.
//
// It must do NO I/O: it runs before every gated call, and a keyer that made a request to decide
// whether a request is allowed would be a rate-limit problem of its own.
//
// AN ERROR FAILS OPEN: the pass runs ungated. That is safe ONLY because the gate is a throttle and
// not a security control. A handler must not use RateLimitKey to refuse a call — a host it may not
// talk to, a credential it may not send — because the refusal is then silently dropped. Enforce
// those on the request path itself, where they hold whether or not a keyer ran (rest-dynamic-
// controller checks its host policy at request time and on every redirect hop, and fails closed
// with no policy — which is why its fail-open here is safe; the oasgen-provider review).
type RateLimitKeyer interface {
	RateLimitKey(mg *unstructured.Unstructured) (string, error)
}

// Options configures an AIMD governor.
type Options struct {
	// Ceiling is the maximum concurrent handler calls per key. Normally the controller's worker
	// count: the governor only ever holds us BELOW the pool size, never above it.
	Ceiling int

	// RecoveryInterval is how long a key must go without a signal before capacity rises by one.
	// Additive so recovery cannot itself produce the burst that caused the limit.
	RecoveryInterval time.Duration

	// Now and Jitter are injectable for tests. Nil means time.Now and a real jitter.
	Now    func() time.Time
	Jitter func(time.Duration) time.Duration

	// Shared declares that SEVERAL controllers in one process share this governor (a
	// composition-dynamic-controller pool, core-provider#561). A governor owned by one controller
	// leaves it false, and nothing about it changes. Shared changes three things:
	//
	//   - The local capacity is ENFORCED even with saturation off: Ceiling is the process total, the
	//     concurrency every sharing controller's workers draw from. Saturation, when on, lowers it.
	//   - A worker takes its local slot AFTER it pops, and waits for it with the item in hand (see
	//     SharedLocalGate). Before the pop, an idle worker of one controller would hold a slot that
	//     another controller with a backlog needs, which is why an unshared governor must not be
	//     shared ("ONE GOVERNOR, ONE QUEUE" on LocalGate).
	//   - Start is reference-counted: the sampler runs once, while at least one controller runs.
	Shared bool
}

const (
	defaultRecoveryInterval = 30 * time.Second
	// capacityFloor is 1, not 0. A key is never reduced to "no calls ever": progress at one call
	// at a time is how the governor learns the limit has lifted, and a floor of 0 would need a
	// separate mechanism to ever probe again.
	capacityFloor = 1
)

type keyState struct {
	capacity  int
	inFlight  int
	holdUntil time.Time
	lastCut   time.Time
	lastRaise time.Time
}

type aimd struct {
	mu   sync.Mutex
	keys map[string]*keyState
	opts Options

	// The local input (#66). sat is nil when saturation is off, and then nothing below is used.
	sat *saturation
	log logging.Logger
	// local is written under mu by the sampler and read without it.
	local         atomic.Pointer[localState]
	localInFlight int
	// localChanged is closed, under mu, whenever a slot frees or capacity changes, and replaced.
	localChanged chan struct{}

	// Shared only: the controllers that have called Start and not yet stopped, and the sampler's stop.
	startMu     sync.Mutex
	starters    int
	stopSampler context.CancelFunc
	// samplers counts sampler loops that are running or about to run: it is raised by the caller
	// BEFORE the loop starts and lowered after it returns, so there is no window in which a started
	// governor reads as not started. LocalCause reads it.
	samplers atomic.Int32
	// samplerDone is closed when the Shared sampler's loop has returned. Start waits on it after the
	// last starter leaves, so "the last starter returned" implies "the sampler is not running".
	samplerDone chan struct{}
	// notStartedLogged limits the "sampler is not running" warning to once per episode.
	notStartedLogged atomic.Bool
}

// SharedLocalGate is implemented by a governor that may be shared by several controllers
// (Options.Shared). When SharedLocal reports true, a worker takes its local slot AFTER it pops and
// waits for it with the item in hand, so a worker with nothing to do never holds capacity another
// controller needs.
//
// THE COST, STATED: an item a worker holds while waiting is out of the queue, so a higher-priority
// item that arrives meanwhile cannot overtake it. It waits for that worker, which is bounded by the
// controller's own worker count and one pass, never by a requeue delay. Taking the slot after the pop
// inverted priority WITHOUT bound in #72 only because a slot-less item was requeued with a delay and
// lost the free slot to undelayed work; here it is never requeued. So the bound is the sharing
// controller's own worker count, in passes. In a composition-dynamic-controller pool that is the
// member's spec.controller.workers, else the fleet default (10 on core-provider's chart).
type SharedLocalGate interface {
	LocalGate
	SharedLocal() bool
}

// Starter is implemented by a governor that has a background loop to run: with saturation on, the
// CPU sampler. The controller starts it from Run, so it runs for exactly the controller's lifetime.
type Starter interface {
	Start(ctx context.Context) error
}

// LocalCauser is implemented by a governor whose local capacity can be untrustworthy: a saturation
// governor (NewWithSaturation) whose sampler is not running. LocalCause returns the cause, or "" when
// there is none. A consumer surfaces a non-empty cause where operators look (a status condition, a
// metric attribute), as the governor's own Warn logs do in the logs; the gate itself keeps enforcing
// the last capacity. A governor without saturation implements it and always returns "". Both
// constructors return a Governor that satisfies it, so assert on the interface:
//
//	if lc, ok := g.(ratelimit.LocalCauser); ok { cause := lc.LocalCause() }
type LocalCauser interface {
	LocalCause() string
}

// causeSamplerNotStarted is the LocalCause of a saturation governor whose sampler is not running:
// never started, or every Start's ctx has ended. Local capacity is then frozen at whatever the last
// sample published (1 before the first), which no longer follows CPU pressure. It is a wiring
// defect, and it must be visible.
//
// THE GATE KEEPS ENFORCING THAT CAPACITY. AcquireLocal blocks rather than deferring, so there is no
// Deferral to carry the cause; it is reported by LocalCause and logged at Warn (when the sampler
// stops, and once per episode by an AcquireLocal that has to wait). Admitting everything instead
// would silently raise throughput from the frozen capacity to the Ceiling, which is a larger
// change than the defect and in the unsafe direction. Start is restartable: a new Start runs a
// fresh sampler and the cause clears.
const causeSamplerNotStarted = "saturation sampler is not running: start the governor (the controller does this in Run)"

// NewWithSaturation returns a governor that, besides the rate-limit signals, bounds every gated pass
// by the controller's own CPU saturation (#66). It returns an error for an out-of-range saturation
// setting, rather than silently capping every pass at 1, which would be a slow-down nobody
// configured. With s.Enabled false it is New.
//
// Local capacity starts at 1 and ramps up; the ceiling is o.Ceiling. The returned governor
// implements Starter, and the sampler runs only once Start is called.
func NewWithSaturation(o Options, s SaturationOptions, log logging.Logger) (Governor, error) {
	g := New(o).(*aimd)
	if !s.Enabled {
		return g, nil
	}
	sat, err := newSaturation(s, log)
	if err != nil {
		return nil, err
	}
	g.sat, g.log = sat, sat.log
	g.local.Store(&localState{capacity: capacityFloor, ramping: capacityFloor < g.opts.Ceiling})
	g.localChanged = make(chan struct{})
	return g, nil
}

// Start runs the saturation sampler until ctx is done. Without saturation it returns at once.
//
// A Shared governor is started by every controller that shares it (each one's Run calls Start). The
// sampler then runs ONCE, from the first Start until the last of them ends, so one controller leaving
// a pool neither stops sampling for the others nor, by starting again, doubles it.
func (g *aimd) Start(ctx context.Context) error {
	if g.sat == nil {
		return nil
	}
	if !g.opts.Shared {
		g.samplers.Add(1)
		defer g.samplerStopped()
		return g.runSampler(ctx)
	}
	g.startMu.Lock()
	g.starters++
	if g.starters == 1 {
		sctx, cancel := context.WithCancel(context.Background())
		g.stopSampler = cancel
		done := make(chan struct{})
		g.samplerDone = done
		g.samplers.Add(1)
		go func() {
			defer close(done)
			defer g.samplerStopped()
			_ = g.runSampler(sctx)
		}()
	}
	g.startMu.Unlock()
	<-ctx.Done()
	g.startMu.Lock()
	g.starters--
	if g.starters == 0 {
		g.stopSampler()
		<-g.samplerDone // the loop only waits for a tick or its ctx, and takes g.mu, never startMu
	}
	g.startMu.Unlock()
	return nil
}

// samplerStopped lowers the running count and, when it was the last sampler, says that local capacity
// is now frozen.
func (g *aimd) samplerStopped() {
	if g.samplers.Add(-1) == 0 {
		g.log.Warn("Saturation sampler stopped: local capacity is frozen at its last value until the governor is started again",
			"capacity", g.local.Load().capacity, "cause", causeSamplerNotStarted)
	}
}

// LocalCause is why the local capacity cannot be trusted: causeSamplerNotStarted while a saturation
// governor's sampler is not running, else "". A governor without saturation has no sampler and never
// reports it.
func (g *aimd) LocalCause() string {
	if g.sat != nil && g.samplers.Load() == 0 {
		return causeSamplerNotStarted
	}
	return ""
}

func (g *aimd) runSampler(ctx context.Context) error {
	g.notStartedLogged.Store(false)
	g.log.Info("Saturation sampler started", "cgroup", g.sat.dir, "samplePeriod", g.sat.opts.SamplePeriod.String())
	g.sample()
	t := time.NewTicker(g.sat.opts.SamplePeriod)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			g.sample()
		}
	}
}

// sample takes one reading and publishes the next local capacity. The file is read BEFORE g.mu is
// taken, so TryAcquire never waits on I/O.
func (g *aimd) sample() {
	now := g.opts.Now()
	r := g.sat.read(now)
	g.mu.Lock()
	cur := g.local.Load()
	next := g.sat.step(now, r, *cur, g.opts.Ceiling)
	if next != *cur {
		g.local.Store(&next)
		if next.capacity != cur.capacity {
			g.wakeLocalWaitersLocked()
		}
	}
	g.mu.Unlock()
	if next.capacity < cur.capacity {
		g.log.Info("Controller saturated: lowering local capacity", "from", cur.capacity, "to", next.capacity, "cause", next.cause)
	}
}

// LocalCapacity is the process-wide local capacity, or 0 when saturation is off.
func (g *aimd) LocalCapacity() int {
	if g.sat == nil {
		return 0
	}
	return g.local.Load().capacity
}

// LocalInput is the saturation input's last reading.
func (g *aimd) LocalInput() InputSnapshot { return g.sat.snapshot() }

// SharedLocal implements SharedLocalGate.
func (g *aimd) SharedLocal() bool { return g.opts.Shared }

// localCapacityNow is the capacity AcquireLocal enforces: the saturation capacity when saturation is
// on, else the Ceiling for a Shared governor (the process total), else none (ok false).
func (g *aimd) localCapacityNow() (int, bool) {
	switch {
	case g.sat != nil:
		return g.local.Load().capacity, true
	case g.opts.Shared:
		return g.opts.Ceiling, true
	}
	return 0, false
}

// AcquireLocal implements LocalGate.
func (g *aimd) AcquireLocal(ctx context.Context) (func(), bool) {
	if _, enforced := g.localCapacityNow(); !enforced {
		return func() {}, true
	}
	for {
		g.mu.Lock()
		if capacity, _ := g.localCapacityNow(); g.localInFlight < capacity {
			g.localInFlight++
			g.mu.Unlock()
			var once sync.Once
			return func() { once.Do(g.releaseLocal) }, true
		}
		wake := g.localChanged
		g.mu.Unlock()

		// About to wait on a capacity that nothing is updating: say so, once per episode.
		if cause := g.LocalCause(); cause != "" && g.notStartedLogged.CompareAndSwap(false, true) {
			g.log.Warn("Waiting for a local slot while the saturation sampler is not running", "cause", cause)
		}

		select {
		case <-wake:
		case <-ctx.Done():
			return func() {}, false
		}
	}
}

func (g *aimd) releaseLocal() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.localInFlight > 0 {
		g.localInFlight--
	}
	g.wakeLocalWaitersLocked()
}

func (g *aimd) wakeLocalWaitersLocked() {
	close(g.localChanged)
	g.localChanged = make(chan struct{})
}

// New returns an AIMD governor. A Ceiling below 1 is raised to 1 rather than rejected: a governor
// that could grant nothing would wedge every reconcile, and silently doing nothing would be worse.
func New(o Options) Governor {
	if o.Ceiling < 1 {
		o.Ceiling = 1
	}
	if o.RecoveryInterval <= 0 {
		o.RecoveryInterval = defaultRecoveryInterval
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Jitter == nil {
		o.Jitter = jitter
	}
	g := &aimd{keys: map[string]*keyState{}, opts: o}
	if o.Shared {
		g.localChanged = make(chan struct{}) // AcquireLocal waits on it even with saturation off
	}
	return g
}

// state returns the key's state, creating it at full capacity. A key is unthrottled until something
// says otherwise — the governor never slows a key it has heard nothing about.
func (g *aimd) state(key string) *keyState {
	st, ok := g.keys[key]
	if !ok {
		st = &keyState{capacity: g.opts.Ceiling}
		g.keys[key] = st
	}
	return st
}

func (g *aimd) TryAcquire(key string) (func(), *Deferral) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var st *keyState
	if key != "" {
		now := g.opts.Now()
		st = g.state(key)
		g.maybeRaiseLocked(st, now)
		if now.Before(st.holdUntil) {
			return nil, &Deferral{Key: key, Reason: DeferThrottled, Until: st.holdUntil}
		}
		if st.inFlight >= st.capacity {
			return nil, &Deferral{Key: key, Reason: DeferAtCapacity}
		}
	}
	if st != nil {
		st.inFlight++
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			if s, ok := g.keys[key]; key != "" && ok && s.inFlight > 0 {
				s.inFlight--
			}
		})
	}, nil
}

func (g *aimd) Observe(s Signal) {
	if s.Key == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.opts.Now()
	st := g.state(s.Key)

	// ONLY A CUT RESTARTS THE RECOVERY CLOCK. A server that publishes counters sends them on EVERY
	// response — GitHub does — so stamping every signal here meant a busy key never went one
	// RecoveryInterval without one, and capacity cut once never came back.
	switch {
	case s.Throttled:
		// THE SERVER'S OWN DEADLINE, NOT A HALVING. It has told us a specific instant; guessing a
		// shorter delay than the one we were given is how a client gets banned rather than
		// throttled. Capacity also drops to the floor so that when the hold lifts we resume at one
		// call rather than at the ceiling.
		st.capacity = capacityFloor
		st.lastCut = now
		if d := s.deadline(now); d.After(st.holdUntil) {
			st.holdUntil = d
		}

	case s.HasQuota && s.Limit > 0 && s.Remaining*4 <= s.Limit:
		// ADVISORY: under a quarter of the quota left and not yet refused. Halve and keep flowing.
		// This is the state that distinguishes this design from a retry loop — a retry loop can
		// only discover a limit by hitting it.
		st.capacity = max(capacityFloor, st.capacity/2)
		st.lastCut = now

	case s.RetryAfter > 0:
		// AN EXPLICIT DELAY IS ALWAYS A CUT, whatever the counters say: the server is ASKING us to
		// wait. The time fields are told apart by WHICH ONE carries the time, not by whether
		// counters are present — RetryAfter is a request, ResetAt is only a window boundary. This
		// order matches provider-runtime's Classify, so the shared vocabulary gets one answer in
		// both runtimes (raised in the #57 review). Advisory rather than throttled: the call
		// SUCCEEDED, so closing the gate would stop work the server was still willing to do.
		st.capacity = max(capacityFloor, st.capacity/2)
		st.lastCut = now

	case s.HasQuota:
		// HEALTHY QUOTA: counters above a quarter and no delay asked for. Nothing to do — and it
		// must come BEFORE the reset arm below. GitHub sends X-RateLimit-Reset, always in the
		// future, on every response including Remaining=4900/5000; reading that boundary as a delay
		// halved capacity on every successful call and pinned a GitHub key at the floor (#57).

	case s.deadline(now).After(now):
		// A FUTURE RESET WITH NOTHING ELSE TO GO ON — no counters, no delay. The boundary is all the
		// server said, so it is the only evidence there is; treated as advisory.
		st.capacity = max(capacityFloor, st.capacity/2)
		st.lastCut = now
	}
}

// maybeRaiseLocked implements the additive half. Caller holds the lock.
func (g *aimd) maybeRaiseLocked(st *keyState, now time.Time) {
	if st.capacity >= g.opts.Ceiling {
		return
	}
	if now.Before(st.holdUntil) {
		return // still held; raising now would just be undone
	}
	// RECOVERY COUNTS FROM THE LATER OF THE LAST CUT AND THE END OF THE HOLD. Counting from the cut
	// alone meant a hold longer than RecoveryInterval raised capacity the instant it lifted — the
	// first acquire after a 30s Retry-After went straight to 2 with no clean interval at the floor
	// to show the server had actually recovered.
	since := st.lastCut
	if st.holdUntil.After(since) {
		since = st.holdUntil
	}
	if !since.IsZero() && now.Sub(since) < g.opts.RecoveryInterval {
		return
	}
	// The cooldown is separate from lastCut so capacity rises at most once per interval even
	// when signals stopped long ago — otherwise a key idle for an hour would jump straight to the
	// ceiling on its next acquire, which is the burst recovery is meant to avoid.
	if !st.lastRaise.IsZero() && now.Sub(st.lastRaise) < g.opts.RecoveryInterval {
		return
	}
	st.capacity++
	st.lastRaise = now
}

func (g *aimd) Capacity(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.state(key).capacity
}

// jitter returns a delay uniformly in [d/2, 3d/2).
//
// crypto/rand RATHER THAN math/rand, and not because jitter is security-sensitive — it is not. gosec
// flags math/rand and math/rand/v2 alike (G404), and the two ways to make the check pass are a
// `#nosec` suppression or a source that genuinely satisfies it. A suppression is an exception every
// later reviewer has to re-justify, and it silences the scanner for the whole line rather than for
// the reason given. crypto/rand costs eight bytes per deferral, which is nothing next to the
// round-trip it is delaying.
//
// cryptorand.Int RATHER THAN READING BYTES AND REDUCING MODULO d, and the first version of this
// function did the latter. It drew 8 bytes, took them mod uint64(d) and converted back with
// time.Duration(...), which gosec then flagged as G115 (integer overflow conversion uint64 ->
// int64). The conversion could not actually overflow — the result is in [0, d) and d fits in int64
// — but the reduction had a real flaw the scanner did not name: `x % d` is not uniform unless d
// divides 2^64, so it carried a slight bias toward small values. cryptorand.Int returns a uniform
// value in [0, d) by rejection sampling, which removes the bias AND the conversion, so the scanner
// is satisfied on the merits rather than by a suppression.
//
// On a read failure it returns d — the full delay, never a shorter one. Failing short is the
// dangerous direction for a backoff: it is how a client comes back early, and early is how it gets
// banned rather than throttled.
func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	n, err := cryptorand.Int(cryptorand.Reader, big.NewInt(int64(d)))
	if err != nil {
		return d
	}
	return d/2 + time.Duration(n.Int64())
}

// RequeueAfter is how long a caller should wait before retrying a deferred item.
//
// For DeferThrottled it is the server's deadline. For DeferAtCapacity it is a short JITTERED delay:
// short because capacity may free up at any moment, and jittered because a fixed delay would make
// every deferred item for a key come back in the same instant and re-defer together.
func (g *aimd) RequeueAfter(d *Deferral) time.Duration {
	if d == nil {
		return 0
	}
	if d.Reason == DeferThrottled && !d.Until.IsZero() {
		if wait := d.Until.Sub(g.opts.Now()); wait > 0 {
			return wait
		}
		return 0
	}
	return g.opts.Jitter(2 * time.Second)
}
