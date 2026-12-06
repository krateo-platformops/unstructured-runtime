package ratelimit

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
)

// #179: a saturation governor whose sampler is not running freezes its local capacity, and the gate
// keeps enforcing it. LocalCause is the signal.

func newSamplerGovernor(t *testing.T, shared bool, log logging.Logger) *aimd {
	t.Helper()
	g, err := NewWithSaturation(Options{Ceiling: 4, Shared: shared},
		SaturationOptions{Enabled: true, CgroupDir: fixture("healthy"), SamplePeriod: time.Hour}, log)
	if err != nil {
		t.Fatal(err)
	}
	return g.(*aimd)
}

// startAsync runs Start and returns its cancel and a channel closed when Start has returned.
func startAsync(g *aimd) (cancel context.CancelFunc, returned <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = g.Start(ctx); close(done) }()
	return cancel, done
}

func waitCause(t *testing.T, g *aimd, want string, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for g.LocalCause() != want {
		if time.Now().After(deadline) {
			t.Fatalf("%s: LocalCause = %q, want %q", what, g.LocalCause(), want)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitStarters(t *testing.T, g *aimd, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		g.startMu.Lock()
		n := g.starters
		g.startMu.Unlock()
		if n == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d registered starters, have %d", want, n)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitReturned(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s: Start did not return", what)
	}
}

func TestSamplerNotStartedLifecycleUnshared(t *testing.T) {
	g := newSamplerGovernor(t, false, nil)
	if got := g.LocalCause(); got != causeSamplerNotStarted {
		t.Fatalf("before Start: LocalCause = %q, want the sampler-not-started cause", got)
	}
	cancel, returned := startAsync(g)
	waitCause(t, g, "", "while Start runs")
	cancel()
	waitReturned(t, returned, "first run")
	if got := g.LocalCause(); got != causeSamplerNotStarted {
		t.Fatalf("after Start's ctx was cancelled: LocalCause = %q, want the sampler-not-started cause", got)
	}
	// Restart after cancel: a fresh sampler, and the cause clears.
	cancel2, returned2 := startAsync(g)
	waitCause(t, g, "", "after restart")
	if n := g.samplers.Load(); n != 1 {
		t.Errorf("%d samplers after restart, want 1", n)
	}
	cancel2()
	waitReturned(t, returned2, "second run")
	if got := g.LocalCause(); got != causeSamplerNotStarted {
		t.Fatalf("after the restarted Start ended: LocalCause = %q, want the cause again", got)
	}
}

func TestSamplerNotStartedSharedReportsAfterTheLastStarter(t *testing.T) {
	g := newSamplerGovernor(t, true, nil)
	if got := g.LocalCause(); got != causeSamplerNotStarted {
		t.Fatalf("before Start: LocalCause = %q, want the cause", got)
	}
	cancelA, retA := startAsync(g)
	cancelB, retB := startAsync(g)
	// Both Starts must have REGISTERED before the first is cancelled. A cause of "" only proves the first
	// has: cancelling A before B reached starters++ takes starters 1 -> 0 -> 1, and the sampler then
	// legitimately stops and restarts (found in CI, 4 failures in 900 runs).
	waitStarters(t, g, 2)
	waitCause(t, g, "", "two starters running")
	cancelA()
	waitReturned(t, retA, "first starter")
	if got := g.LocalCause(); got != "" {
		t.Fatalf("one starter left, one remains: LocalCause = %q, want none", got)
	}
	cancelB()
	waitReturned(t, retB, "last starter")
	if got := g.LocalCause(); got != causeSamplerNotStarted {
		t.Fatalf("last starter left: LocalCause = %q, want the cause", got)
	}
	cancelC, retC := startAsync(g)
	waitCause(t, g, "", "shared restart after the last starter left")
	cancelC()
	waitReturned(t, retC, "restarted starter")
	if got := g.LocalCause(); got != causeSamplerNotStarted {
		t.Fatalf("restarted starter left: LocalCause = %q, want the cause", got)
	}
}

// Control: a governor without saturation has no sampler, so there is nothing to report, started or not.
func TestSamplerNotStartedNeverOnANonSaturationGovernor(t *testing.T) {
	for _, shared := range []bool{false, true} {
		g := New(Options{Ceiling: 4, Shared: shared}).(*aimd)
		if got := g.LocalCause(); got != "" {
			t.Errorf("shared=%v, never started: LocalCause = %q, want none", shared, got)
		}
		cancel, returned := startAsync(g)
		waitReturnedOrRunning(returned)
		cancel()
		waitReturned(t, returned, "non-saturation Start")
		if got := g.LocalCause(); got != "" {
			t.Errorf("shared=%v, after Start: LocalCause = %q, want none", shared, got)
		}
	}
}

func waitReturnedOrRunning(ch <-chan struct{}) {
	select {
	case <-ch:
	case <-time.After(20 * time.Millisecond):
	}
}

type warnLog struct {
	logging.Logger
	mu    sync.Mutex
	warns []string
}

func (w *warnLog) Warn(msg string, _ ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.warns = append(w.warns, msg)
}

func (w *warnLog) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.warns)
}

// The gate keeps enforcing the frozen capacity (throughput is unchanged) and warns once per episode
// when a worker has to wait on it.
func TestSamplerNotStartedGateStillEnforcesAndWarnsOnce(t *testing.T) {
	log := &warnLog{Logger: logging.NewNopLogger()}
	g := newSamplerGovernor(t, false, log)
	release, ok := acquireWithin(t, g, time.Second) // capacity starts at 1
	if !ok {
		t.Fatal("the one local slot was not granted")
	}
	defer release()
	for i := 0; i < 3; i++ {
		if _, ok := acquireWithin(t, g, 30*time.Millisecond); ok {
			t.Fatal("a second slot was granted over the frozen capacity of 1: the gate must keep enforcing")
		}
	}
	if n := log.count(); n != 1 {
		t.Errorf("%d warnings for one not-running episode, want 1", n)
	}
}

// The cause is reachable from outside the package through the exported interface, on the Governor
// that both constructors return. Without saturation it is always empty.
func TestLocalCauserIsImplementedByBothConstructors(t *testing.T) {
	sat, err := NewWithSaturation(Options{Ceiling: 4}, SaturationOptions{Enabled: true, CgroupDir: fixture("healthy"), SamplePeriod: time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	lc, ok := sat.(LocalCauser)
	if !ok {
		t.Fatal("the Governor from NewWithSaturation does not implement LocalCauser")
	}
	if got := lc.LocalCause(); got != causeSamplerNotStarted {
		t.Errorf("saturation governor before Start: LocalCause = %q, want the cause", got)
	}
	plain, ok := New(Options{Ceiling: 4}).(LocalCauser)
	if !ok {
		t.Fatal("the Governor from New does not implement LocalCauser")
	}
	if got := plain.LocalCause(); got != "" {
		t.Errorf("New: LocalCause = %q, want none", got)
	}
}
