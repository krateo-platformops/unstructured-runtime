package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"github.com/krateo-platformops/plumbing/kubeutil/eventrecorder"
	contextutils "github.com/krateo-platformops/unstructured-runtime/pkg/context"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/logging"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// #140: an unresolved create outcome escalates to CreateOutcomeUnresolved after a bound, and a delete
// waiting on it says so at once (DeletionWaitsOnCreateOutcome). Every test below drives the real
// processItem; none of them edits the object except to do what an operator does.

// escLogger records Info and Warn calls (the pass logger is c.logger with WithValues applied).
type escLogger struct {
	logging.Logger
	mu    sync.Mutex
	infos []warnRecord
	warns []warnRecord
}

func newEscLogger() *escLogger { return &escLogger{Logger: logging.NewNopLogger()} }
func (l *escLogger) Info(msg string, kv ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.infos = append(l.infos, warnRecord{msg: msg, kv: kv})
}
func (l *escLogger) Warn(msg string, kv ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, warnRecord{msg: msg, kv: kv})
}
func (l *escLogger) WithName(string) logging.Logger   { return l }
func (l *escLogger) WithValues(...any) logging.Logger { return l }
func (l *escLogger) infoNamed(msg string) []warnRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []warnRecord
	for _, r := range l.infos {
		if r.msg == msg {
			out = append(out, r)
		}
	}
	return out
}

// availableIf is a handler's Observe: it owns the Ready condition, as rest-dynamic-controller's does,
// so a resumed pass overwrites whatever Ready the runtime left while the outcome was unresolved.
func availableIf(ok bool) ExternalObservation {
	if !ok {
		return ExternalObservation{}
	}
	return ExternalObservation{ResourceExists: true, ResourceUpToDate: true, Conditions: []metav1.Condition{condition.Available()}}
}

type escCounts struct {
	observed, created, deleted int
}

// escExistsClient answers the existence question per object NAME through fn, and implements
// ExistenceChecker, so the runtime asks Exists and not Observe.
type escExistsClient struct {
	escCounts
	fn func(name string) (bool, error)
}

func (c *escExistsClient) Exists(_ context.Context, o *unstructured.Unstructured) (bool, error) {
	return c.fn(o.GetName())
}
func (c *escExistsClient) Observe(_ context.Context, o *unstructured.Unstructured) (ExternalObservation, error) {
	c.observed++
	ok, err := c.fn(o.GetName())
	return availableIf(ok), err
}
func (c *escExistsClient) Create(context.Context, *unstructured.Unstructured) error {
	c.created++
	return nil
}
func (c *escExistsClient) Update(context.Context, *unstructured.Unstructured) error { return nil }
func (c *escExistsClient) Delete(context.Context, *unstructured.Unstructured) error {
	c.deleted++
	return nil
}

// escObserveClient has NO Exists method: the runtime falls back to Observe, the shape every
// rest-dynamic-controller Observe result takes.
type escObserveClient struct {
	escCounts
	fn func(name string) (ExternalObservation, error)
}

func (c *escObserveClient) Observe(_ context.Context, o *unstructured.Unstructured) (ExternalObservation, error) {
	c.observed++
	return c.fn(o.GetName())
}
func (c *escObserveClient) Create(context.Context, *unstructured.Unstructured) error {
	c.created++
	return nil
}
func (c *escObserveClient) Update(context.Context, *unstructured.Unstructured) error { return nil }
func (c *escObserveClient) Delete(context.Context, *unstructured.Unstructured) error {
	c.deleted++
	return nil
}

type escH struct {
	t    *testing.T
	ctrl *Controller
	opts Options
	rec  *mockEventRecorder
	lg   *escLogger
}

// newEscH builds one controller. thr, when non-nil, replaces the throttled recorder.
func newEscH(t *testing.T, ec ExternalClient, bound time.Duration, thr event.Recorder) *escH {
	t.Helper()
	h := &escH{t: t, rec: &mockEventRecorder{}, lg: newEscLogger()}
	ctrl, _, opts := gateControllerWith(t, nil, ec, func(o *Options) {
		o.Logger = h.lg
		o.Recorder, o.ThrottledRecorder = h.rec, h.rec
		if thr != nil {
			o.ThrottledRecorder = thr
		}
		o.CreateOutcomeUnresolvedAfter = bound
	})
	t.Cleanup(ctrl.queue.ShutDown)
	h.ctrl, h.opts = ctrl, opts
	return h
}

// seed creates an object holding our finalizer and a pending marker pendingAge old.
func (h *escH) seed(name string, pendingAge time.Duration) ctrlevent.Event {
	h.t.Helper()
	obj := createTestUnstructured(name, h.opts.Namespace)
	obj.SetFinalizers([]string{finalizerName})
	meta.SetExternalCreatePending(obj, time.Now().Add(-pendingAge))
	c := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace)
	created, err := c.Create(context.Background(), obj, metav1.CreateOptions{})
	require.NoError(h.t, err)
	require.True(h.t, meta.ExternalCreateIncomplete(created), "premise: the create must be incomplete")
	return ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: objectref.ObjectRef{
		APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: name, Namespace: h.opts.Namespace}}
}

func (h *escH) mutate(name string, f func(*unstructured.Unstructured)) {
	h.t.Helper()
	c := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace)
	u, err := c.Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(h.t, err)
	f(u)
	_, err = c.Update(context.Background(), u, metav1.UpdateOptions{})
	require.NoError(h.t, err)
}

func (h *escH) startDelete(name string, evt *ctrlevent.Event) {
	h.t.Helper()
	h.mutate(name, func(u *unstructured.Unstructured) {
		now := metav1.Now()
		u.SetDeletionTimestamp(&now)
	})
	evt.EventType = ctrlevent.Delete
}

func (h *escH) pass(evt ctrlevent.Event) error {
	h.t.Helper()
	ctx := contextutils.BuildContext(context.Background(), contextutils.WithLogger(h.lg))
	return h.ctrl.processItem(ctx, evt)
}

func (h *escH) get(name string) *unstructured.Unstructured {
	h.t.Helper()
	c := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace)
	u, err := c.Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(h.t, err)
	return u
}

func (h *escH) readyReason(name string) string {
	h.t.Helper()
	for _, c := range unstructuredtools.GetConditions(h.get(name)) {
		if c.Type == condition.TypeReady {
			return c.Reason
		}
	}
	return ""
}

func (h *escH) ready(name, reason string) *metav1.Condition {
	return unstructuredtools.GetCondition(h.get(name), condition.TypeReady, reason)
}

func (h *escH) hasFinalizer(name string) bool {
	return slices.Contains(h.get(name).GetFinalizers(), finalizerName)
}

// events returns the recorded events with reason, for one object.
func (h *escH) events(reason event.Reason) []event.Event {
	h.rec.mu.Lock()
	defer h.rec.mu.Unlock()
	var out []event.Event
	for _, e := range h.rec.events {
		if e.Reason == reason {
			out = append(out, e)
		}
	}
	return out
}

func alwaysErr(err error) func(string) (bool, error) {
	return func(string) (bool, error) { return false, err }
}

const (
	pastBound   = 17*time.Minute + 30*time.Second // > the 15m default, age reads "17m"
	beforeBound = 5 * time.Minute
)

// forbiddenPromise is what the escalated messages must never say: the old text promised the state
// "clears by itself", which is false for a check that answers no-match every pass.
var forbiddenPromise = []string{"clears by itself", "clearing by itself", "by itself"}

func requireWaysOut(t *testing.T, msg string) {
	t.Helper()
	require.Contains(t, msg, "not proof of absence")
	require.Contains(t, msg, "case or normalisation", "the API may compare identifiers differently")
	require.Contains(t, msg, "(a) if the resource exists under another form, correct this object's identifier")
	require.Contains(t, msg, "(b) if you have verified that it does not exist, remove the "+meta.AnnotationKeyExternalCreatePending+" annotation")
	for _, p := range forbiddenPromise {
		require.NotContains(t, msg, p)
	}
}

// Before the bound the report is unchanged; after it, CreateOutcomeUnresolved with the age and both
// ways out. Unmarked errors and ExistenceUndetermined both escalate; the marked one's pre-bound report
// (Creating) is untouched.
func TestEscalation_BoundSplitsUnknownFromUnresolved(t *testing.T) {
	cause := "findby listed successfully but no item matched"
	for _, tc := range []struct {
		name       string
		err        error
		age        time.Duration
		wantBefore string
		wantReason string
	}{
		{"unmarked, before the bound", errors.New(cause), beforeBound, condition.ReasonCreateOutcomeUnknown, ""},
		{"unmarked, after the bound", errors.New(cause), pastBound, "", condition.ReasonCreateOutcomeUnresolved},
		{"undetermined, before the bound", ExistenceUndetermined(errors.New(cause)), beforeBound, condition.ReasonCreating, ""},
		{"undetermined, after the bound", ExistenceUndetermined(errors.New(cause)), pastBound, "", condition.ReasonCreateOutcomeUnresolved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ec := &escExistsClient{fn: alwaysErr(tc.err)}
			h := newEscH(t, ec, 0, nil)
			evt := h.seed("o", tc.age)
			_ = h.pass(evt)

			if tc.wantReason == "" {
				require.Equal(t, tc.wantBefore, h.readyReason("o"))
				require.Empty(t, h.events(reasonCreateOutcomeUnresolved), "escalated before the bound")
				require.Empty(t, h.infoNamedAll(logCreateOutcomeEscalated))
				if tc.wantBefore == condition.ReasonCreateOutcomeUnknown {
					require.Contains(t, h.ready("o", tc.wantBefore).Message, "clearing by itself", "the pre-bound text is unchanged")
				}
				return
			}
			got := h.get("o")
			c := h.ready("o", condition.ReasonCreateOutcomeUnresolved)
			require.NotNil(t, c, "Ready must be False/CreateOutcomeUnresolved, got %q", h.readyReason("o"))
			require.Equal(t, metav1.ConditionFalse, c.Status)
			require.Contains(t, c.Message, "17m ago", "the marker's age")
			require.Contains(t, c.Message, got.GetAnnotations()[meta.AnnotationKeyExternalCreatePending], "the marker's own timestamp")
			require.Contains(t, c.Message, "no existence check since has determined")
			requireWaysOut(t, c.Message)
			require.Contains(t, c.Message, cause, "the handler's error text rides along")
			require.True(t, meta.ExternalCreateIncomplete(got), "reporting must not touch the marker")
			require.True(t, h.hasFinalizer("o"))

			// Exactly one event and one log line per transition, however many passes repeat it.
			for i := 0; i < 3; i++ {
				_ = h.pass(evt)
			}
			require.Len(t, h.events(reasonCreateOutcomeUnresolved), 1)
			require.Equal(t, event.TypeWarning, h.events(reasonCreateOutcomeUnresolved)[0].Type)
			logs := h.lg.infoNamed(logCreateOutcomeEscalated)
			require.Len(t, logs, 1)
			for _, k := range []string{"object", "reason", "pendingSince", "pendingAge", "bound"} {
				require.NotNil(t, logs[0].value(k), "log key %s", k)
			}
			require.Equal(t, condition.ReasonCreateOutcomeUnresolved, logs[0].value("reason"))
			require.Equal(t, "15m0s", logs[0].value("bound"))
			require.Equal(t, h.opts.Namespace+"/o", logs[0].value("object"))
		})
	}
}

func (h *escH) infoNamedAll(msg string) []warnRecord { return h.lg.infoNamed(msg) }

// The deleting arm has NO bound: the first pass that sees deletionTimestamp with the marker
// unanswered reports DeletionWaitsOnCreateOutcome, at a marker age far below the bound, and never
// releases the finalizer. Removing the annotation then lets the deletion complete.
func TestEscalation_DeletingReportsAtOnceAndNeverReleases(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unmarked", errors.New("findby listed successfully but no item matched")},
		{"undetermined", ExistenceUndetermined(errors.New("findby listed successfully but no item matched"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ec := &escExistsClient{fn: alwaysErr(tc.err)}
			h := newEscH(t, ec, 0, nil)
			evt := h.seed("o", time.Minute) // 1m old: nowhere near the 15m bound
			h.startDelete("o", &evt)

			for i := 0; i < 3; i++ {
				_ = h.pass(evt)
			}
			c := h.ready("o", condition.ReasonDeletionWaitsOnCreateOutcome)
			require.NotNil(t, c, "Ready must be False/DeletionWaitsOnCreateOutcome on the first pass of a delete, got %q", h.readyReason("o"))
			require.Equal(t, metav1.ConditionFalse, c.Status)
			require.Contains(t, c.Message, "deletion is blocked")
			require.Contains(t, c.Message, "1m ago")
			requireWaysOut(t, c.Message)
			require.Contains(t, c.Message, "after which deletion proceeds")
			require.True(t, h.hasFinalizer("o"), "NEVER release a finalizer because of this report")
			require.Zero(t, ec.deleted, "the handler's Delete must not run on an unanswered outcome")
			require.True(t, meta.ExternalCreateIncomplete(h.get("o")), "the marker is not changed by the report")
			require.Len(t, h.events(reasonDeletionWaitsOnCreateOutcome), 1, "one Warning per transition")
			require.Len(t, h.lg.infoNamed(logDeletionWaitingOnCreateOutcome), 1)
			require.Empty(t, h.events(reasonCreateOutcomeUnresolved), "a young marker must not also escalate")

			// The operator removes the annotation (the measured release): deletion completes, with
			// no create.
			ec.fn = func(string) (bool, error) { return false, nil }
			h.mutate("o", func(u *unstructured.Unstructured) {
				meta.RemoveAnnotations(u, meta.AnnotationKeyExternalCreatePending)
			})
			_ = h.pass(evt)
			require.False(t, h.hasFinalizer("o"), "removing the annotation must let the deletion complete")
			require.Zero(t, ec.created, "no create on the way out")
		})
	}
}

// A non-deleting escalation followed by a delete reports each transition once, in order.
func TestEscalation_UnresolvedThenDeleteIsTwoTransitions(t *testing.T) {
	ec := &escExistsClient{fn: alwaysErr(errors.New("no match"))}
	h := newEscH(t, ec, 0, nil)
	evt := h.seed("o", pastBound)
	_ = h.pass(evt)
	require.NotNil(t, h.ready("o", condition.ReasonCreateOutcomeUnresolved))
	h.startDelete("o", &evt)
	_ = h.pass(evt)
	_ = h.pass(evt)
	require.NotNil(t, h.ready("o", condition.ReasonDeletionWaitsOnCreateOutcome))
	require.Len(t, h.events(reasonCreateOutcomeUnresolved), 1)
	require.Len(t, h.events(reasonDeletionWaitsOnCreateOutcome), 1)
	require.True(t, h.hasFinalizer("o"))
}

// Once the check answers after an escalation, the escalated reason clears and the normal path resumes.
func TestEscalation_AnswerAfterEscalationClears(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deleting bool
		exists   bool
	}{
		{"not deleting, answers exists", false, true},
		{"not deleting, answers absent", false, false},
		{"deleting, answers exists", true, true},
		{"deleting, answers absent", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			answered := false
			ec := &escExistsClient{}
			ec.fn = func(string) (bool, error) {
				if !answered {
					return false, errors.New("no match")
				}
				return tc.exists, nil
			}
			h := newEscH(t, ec, 0, nil)
			evt := h.seed("o", pastBound)
			escalated := condition.ReasonCreateOutcomeUnresolved
			if tc.deleting {
				h.startDelete("o", &evt)
				escalated = condition.ReasonDeletionWaitsOnCreateOutcome
			}
			_ = h.pass(evt)
			require.NotNil(t, h.ready("o", escalated), "premise: escalated, got %q", h.readyReason("o"))

			answered = true
			_ = h.pass(evt)
			if !tc.deleting && !tc.exists {
				// An absent answer clears the marker and enqueues the Create; the next pass is it.
				require.NotContains(t, h.get("o").GetAnnotations(), meta.AnnotationKeyExternalCreatePending)
				evt.EventType = ctrlevent.Create
				_ = h.pass(evt)
				require.Equal(t, 1, ec.created, "the create resumed")
			}
			// Ready on a resumed pass is the HANDLER's (its Observe returns Available here, as
			// rest-dynamic-controller's does); the runtime writes only Synced. After an absent answer
			// the marker is cleared and the Create runs, which is what ends the escalated state.
			if tc.exists || tc.deleting {
				require.Nil(t, h.ready("o", escalated), "the escalated reason must clear once the check answers")
			}
			got := h.get("o")
			switch {
			case tc.exists && !tc.deleting:
				require.False(t, meta.GetExternalCreateSucceeded(got).IsZero(), "an exists answer records the create")
			case tc.deleting && !tc.exists:
				require.NotContains(t, got.GetAnnotations(), meta.AnnotationKeyExternalCreatePending, "an absent answer past the grace clears the marker")
			}
			if tc.deleting {
				require.False(t, h.hasFinalizer("o"), "the normal delete path resumed")
			}
		})
	}
}

// #119 is unchanged: a permanently-unanswerable check keeps its own message at any age, and a deleting
// one still releases without a Delete. Neither emits the new events.
func TestEscalation_PermanentlyUnanswerableIsUnchanged(t *testing.T) {
	cause := errors.New("the read needs status.id and the kind declares no findby")
	t.Run("not deleting, past the bound", func(t *testing.T) {
		ec := &escExistsClient{fn: alwaysErr(ExistenceUnanswerable(cause))}
		h := newEscH(t, ec, 0, nil)
		evt := h.seed("o", 3*time.Hour)
		_ = h.pass(evt)
		c := h.ready("o", condition.ReasonCreateOutcomeUnanswerable)
		require.NotNil(t, c, "stays CreateOutcomeUnanswerable, got %q", h.readyReason("o"))
		require.Contains(t, c.Message, "and never will")
		require.Empty(t, h.events(reasonCreateOutcomeUnresolved))
		require.Empty(t, h.lg.infoNamed(logCreateOutcomeEscalated))
	})
	t.Run("deleting", func(t *testing.T) {
		ec := &escExistsClient{fn: alwaysErr(ExistenceUnanswerable(cause))}
		h := newEscH(t, ec, 0, nil)
		evt := h.seed("o", 3*time.Hour)
		h.startDelete("o", &evt)
		_ = h.pass(evt)
		require.False(t, h.hasFinalizer("o"), "released without a Delete, as before")
		require.Zero(t, ec.deleted)
		require.Len(t, h.events(reasonKeptExistenceUnanswerable), 1)
		require.Empty(t, h.events(reasonDeletionWaitsOnCreateOutcome))
	})
	t.Run("both marks keep v1.36.0's precedence: transient, so it escalates", func(t *testing.T) {
		ec := &escExistsClient{fn: alwaysErr(ExistenceUndetermined(ExistenceUnanswerable(cause)))}
		h := newEscH(t, ec, 0, nil)
		evt := h.seed("o", pastBound)
		_ = h.pass(evt)
		require.NotNil(t, h.ready("o", condition.ReasonCreateOutcomeUnresolved))
	})
}

// PER OBJECT, one controller: the handler's answers differ by object, as for a delegated observe that
// applies to some objects and not others. Only the unanswered, old one escalates.
func TestEscalation_PerObject(t *testing.T) {
	ec := &escExistsClient{fn: func(name string) (bool, error) {
		switch name {
		case "stuck-old", "stuck-young":
			return false, ExistenceUndetermined(errors.New("no match"))
		default: // "answers"
			return true, nil
		}
	}}
	h := newEscH(t, ec, 0, nil)
	stuckOld := h.seed("stuck-old", pastBound)
	stuckYoung := h.seed("stuck-young", beforeBound)
	answers := h.seed("answers", pastBound)
	for _, e := range []ctrlevent.Event{stuckOld, stuckYoung, answers} {
		_ = h.pass(e)
	}
	require.Equal(t, condition.ReasonCreateOutcomeUnresolved, h.readyReason("stuck-old"))
	require.Equal(t, condition.ReasonCreating, h.readyReason("stuck-young"), "same answer, younger marker: not escalated")
	require.NotEqual(t, condition.ReasonCreateOutcomeUnresolved, h.readyReason("answers"))
	require.False(t, meta.ExternalCreateIncomplete(h.get("answers")), "the answering object resumed")
	require.Len(t, h.events(reasonCreateOutcomeUnresolved), 1, "exactly one object escalated")
	require.Equal(t, 1, len(h.lg.infoNamed(logCreateOutcomeEscalated)))
}

// STRUCTURAL SHAPES: the union of every existence/observe result the two rest-dynamic-controller
// Observe implementations (oasgen-provider@4540723, internal/controllers: Observe in restResources.go
// and observeViaRestAction in observe_restaction.go) and its Exists (exists.go) can hand the runtime.
// The runtime reads only (exists bool, err) from an ExistenceChecker, else Observe's
// ExternalObservation.ResourceExists and err, so each row is one distinct input to that decision.
func TestEscalation_StructuralShapes(t *testing.T) {
	plain := errors.New("plain error")
	type outcome int
	const (
		escalates outcome = iota
		answeredExists
		answeredAbsent
		unanswerable
	)
	rows := []struct {
		shape   string
		viaExec func(string) (bool, error)
		viaObs  func(string) (ExternalObservation, error)
		want    outcome
	}{
		// Exists (the ExistenceChecker path RDC takes).
		{shape: "Exists: (true, nil) - get or findby hit", viaExec: func(string) (bool, error) { return true, nil }, want: answeredExists},
		{shape: "Exists: (false, nil) - vendor 404 / absenceIsAuthoritative no-match", viaExec: func(string) (bool, error) { return false, nil }, want: answeredAbsent},
		{shape: "Exists: Undetermined - delegated observeApiRef, async in flight, Pending, 401, 5xx", viaExec: alwaysErr(ExistenceUndetermined(plain)), want: escalates},
		{shape: "Exists: Unanswerable - no get/findby verb", viaExec: alwaysErr(ExistenceUnanswerable(plain)), want: unanswerable},
		{shape: "Exists: unmarked error - 403, synthesised no-match, build/client failures", viaExec: alwaysErr(plain), want: escalates},
		{shape: "Exists: both marks (Undetermined over Unanswerable)", viaExec: alwaysErr(ExistenceUndetermined(ExistenceUnanswerable(plain))), want: escalates},
		// Observe fallback, restResources.go Observe.
		{shape: "Observe: zero value, nil - no findby and create not attempted / create failed most recently",
			viaObs: func(string) (ExternalObservation, error) { return ExternalObservation{}, nil }, want: answeredAbsent},
		{shape: "Observe: populated exists+upToDate+RecheckAfter - get/findby hit, or Pending 404",
			viaObs: func(string) (ExternalObservation, error) {
				return ExternalObservation{ResourceExists: true, ResourceUpToDate: true, RecheckAfter: time.Second}, nil
			}, want: answeredExists},
		{shape: "Observe: populated exists=false - get/findby 404",
			viaObs: func(string) (ExternalObservation, error) {
				return ExternalObservation{ResourceExists: false, ResourceUpToDate: false}, nil
			}, want: answeredAbsent},
		{shape: "Observe: zero value + plain error - build, transport, 403/401",
			viaObs: func(string) (ExternalObservation, error) { return ExternalObservation{}, plain }, want: escalates},
		{shape: "Observe: zero value + ReadyAssessed(error) - no identifier recorded",
			viaObs: func(string) (ExternalObservation, error) { return ExternalObservation{}, ReadyAssessed(plain) }, want: escalates},
		// observeViaRestAction.
		{shape: "RESTAction: exists=false + RecheckAfter, nil - notFoundExpr true",
			viaObs: func(string) (ExternalObservation, error) {
				return ExternalObservation{ResourceExists: false, ResourceUpToDate: false, RecheckAfter: time.Second}, nil
			}, want: answeredAbsent},
		{shape: "RESTAction: exists=true upToDate=false, nil - drift reported",
			viaObs: func(string) (ExternalObservation, error) {
				return ExternalObservation{ResourceExists: true, ResourceUpToDate: false}, nil
			}, want: answeredExists},
		{shape: "RESTAction: zero value + plain error - no snowplow client, resolve or predicate failure",
			viaObs: func(string) (ExternalObservation, error) {
				return ExternalObservation{}, fmt.Errorf("resolving observe RESTAction ns/n: %w", plain)
			}, want: escalates},
	}
	for _, deleting := range []bool{false, true} {
		for _, r := range rows {
			name := r.shape
			if deleting {
				name = "deleting / " + name
			}
			t.Run(name, func(t *testing.T) {
				var ec ExternalClient
				var counts *escCounts
				if r.viaExec != nil {
					c := &escExistsClient{fn: r.viaExec}
					ec, counts = c, &c.escCounts
				} else {
					c := &escObserveClient{fn: r.viaObs}
					ec, counts = c, &c.escCounts
				}
				h := newEscH(t, ec, 0, nil)
				evt := h.seed("o", pastBound)
				if deleting {
					h.startDelete("o", &evt)
				}
				_ = h.pass(evt)
				got := h.get("o")
				unresolved := condition.ReasonCreateOutcomeUnresolved
				if deleting {
					unresolved = condition.ReasonDeletionWaitsOnCreateOutcome
				}
				switch r.want {
				case escalates:
					require.NotNil(t, h.ready("o", unresolved), "got Ready %q", h.readyReason("o"))
					require.True(t, meta.ExternalCreateIncomplete(got))
					require.True(t, h.hasFinalizer("o") || !deleting)
					require.Zero(t, counts.deleted)
				case unanswerable:
					require.Nil(t, h.ready("o", unresolved))
					if !deleting {
						require.NotNil(t, h.ready("o", condition.ReasonCreateOutcomeUnanswerable))
					} else {
						require.False(t, h.hasFinalizer("o"))
					}
				case answeredExists, answeredAbsent:
					require.Nil(t, h.ready("o", unresolved), "an answer must not be reported as unresolved")
					require.Empty(t, h.events(reasonCreateOutcomeUnresolved))
					require.Empty(t, h.events(reasonDeletionWaitsOnCreateOutcome))
					if r.want == answeredExists {
						require.False(t, meta.ExternalCreateIncomplete(got) && !deleting, "exists must record the create")
					}
				}
			})
		}
	}
}

// THE CASE-MISMATCH SHAPE from #140, as a named fixture. The vendor holds "kog-e2e-case"; the CR says
// "KOG-E2E-CASE"; findby compares exactly and misses (so the handler returns ExistenceUndetermined, as
// the kind must), the create is refused as a duplicate (its names are unique regardless of case), and
// every later check misses again. No injected fault.
type caseMismatchVendor struct {
	escCounts
	stored string
}

func (v *caseMismatchVendor) nameOf(o *unstructured.Unstructured) string {
	s, _, _ := unstructured.NestedString(o.Object, "spec", "name")
	return s
}
func (v *caseMismatchVendor) Exists(_ context.Context, o *unstructured.Unstructured) (bool, error) {
	if v.nameOf(o) == v.stored { // exact match, as findby does
		return true, nil
	}
	return false, ExistenceUndetermined(errors.New("findby listed successfully but no item matched"))
}
func (v *caseMismatchVendor) Observe(ctx context.Context, o *unstructured.Unstructured) (ExternalObservation, error) {
	v.observed++
	ok, err := v.Exists(ctx, o)
	return availableIf(ok), err
}
func (v *caseMismatchVendor) Create(_ context.Context, o *unstructured.Unstructured) error {
	v.created++
	if strings.EqualFold(v.nameOf(o), v.stored) {
		return errors.New("409 GitRepositoryNameAlreadyExistsException")
	}
	return nil
}
func (v *caseMismatchVendor) Update(context.Context, *unstructured.Unstructured) error { return nil }
func (v *caseMismatchVendor) Delete(context.Context, *unstructured.Unstructured) error {
	v.deleted++
	return nil
}

func caseMismatchSetup(t *testing.T) (*escH, *caseMismatchVendor, ctrlevent.Event) {
	t.Helper()
	v := &caseMismatchVendor{stored: "kog-e2e-case"}
	h := newEscH(t, v, 0, nil)
	obj := createTestUnstructured("repo", h.opts.Namespace)
	obj.SetFinalizers([]string{finalizerName})
	obj.Object["spec"] = map[string]interface{}{"name": "KOG-E2E-CASE"}
	created, err := h.opts.Client.Resource(h.opts.GVR).Namespace(h.opts.Namespace).Create(context.Background(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
	evt := ctrlevent.Event{EventType: ctrlevent.Create, ObjectRef: objectref.ObjectRef{
		APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: "repo", Namespace: h.opts.Namespace}}
	require.Error(t, h.pass(evt), "the create is refused as a duplicate")
	require.Equal(t, 1, v.created)
	evt.EventType = ctrlevent.Observe
	require.True(t, meta.ExternalCreateIncomplete(h.get("repo")), "premise: the outcome is unknown, create-pending is newest")
	// Age the marker: the object has now been stuck for pastBound.
	h.mutate("repo", func(u *unstructured.Unstructured) {
		meta.SetExternalCreatePending(u, time.Now().Add(-pastBound))
	})
	return h, v, evt
}

func TestEscalation_CaseMismatchFixture(t *testing.T) {
	t.Run("escalates, and correcting the identifier is the way out", func(t *testing.T) {
		h, v, evt := caseMismatchSetup(t)
		_ = h.pass(evt)
		c := h.ready("repo", condition.ReasonCreateOutcomeUnresolved)
		require.NotNil(t, c, "got %q", h.readyReason("repo"))
		requireWaysOut(t, c.Message)
		require.Equal(t, 1, v.created, "no second create while unresolved")

		h.mutate("repo", func(u *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(u.Object, "kog-e2e-case", "spec", "name"))
		})
		_ = h.pass(evt)
		require.Nil(t, h.ready("repo", condition.ReasonCreateOutcomeUnresolved))
		require.False(t, meta.ExternalCreateIncomplete(h.get("repo")), "the corrected identifier is found: the create is recorded")
		require.Equal(t, 1, v.created, "and nothing is created twice")
	})
	t.Run("deleting waits, and removing the annotation releases it", func(t *testing.T) {
		h, v, evt := caseMismatchSetup(t)
		h.startDelete("repo", &evt)
		for i := 0; i < 2; i++ {
			_ = h.pass(evt)
		}
		require.NotNil(t, h.ready("repo", condition.ReasonDeletionWaitsOnCreateOutcome))
		require.True(t, h.hasFinalizer("repo"))
		h.mutate("repo", func(u *unstructured.Unstructured) {
			meta.RemoveAnnotations(u, meta.AnnotationKeyExternalCreatePending)
		})
		_ = h.pass(evt)
		require.False(t, h.hasFinalizer("repo"))
		require.Equal(t, 1, v.created, "the release made no create")
	})
}

// The event message is BUILT to fit the apiserver's 1024 bytes, at the longest realistic inputs: a
// marker over a year old and a handler error of several KB of multi-byte text. recordEvent's clamp
// must never be what saved it.
func TestEscalation_EventsFitByDesign(t *testing.T) {
	huge := strings.Repeat("é no match for identifier KOG-E2E-CASE; ", 200) // ~8 KB, multi-byte
	ancient := 800 * 24 * time.Hour
	for _, tc := range []struct {
		name     string
		deleting bool
		reason   event.Reason
	}{
		{"unresolved", false, reasonCreateOutcomeUnresolved},
		{"deleting", true, reasonDeletionWaitsOnCreateOutcome},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ec := &escExistsClient{fn: alwaysErr(errors.New(huge))}
			h := newEscH(t, ec, 0, nil)
			evt := h.seed("o", ancient)
			if tc.deleting {
				h.startDelete("o", &evt)
			}
			_ = h.pass(evt)
			evs := h.events(tc.reason)
			require.Len(t, evs, 1)
			require.LessOrEqual(t, len(evs[0].Message), maxEventMessageBytes)
			require.NotContains(t, evs[0].Message, "[truncated", "recordEvent's clamp must not be what made it fit")
			require.True(t, strings.Contains(evs[0].Message, "…"), "the handler's text, not the instructions, was what got cut")
			requireWaysOut(t, evs[0].Message)
			require.Contains(t, evs[0].Message, "800d", "the age survives truncation")
			for _, w := range h.lg.warns {
				require.NotContains(t, w.msg, "exceeds the apiserver's limit", "the clamp fired")
			}
		})
	}
	// The fixed text alone, at the longest age, leaves room for the cause.
	for _, format := range []string{msgCreateOutcomeUnresolved, msgDeletionWaitsOnCreateOutcome} {
		_, ev := createOutcomeMessages(format, time.Now().Add(-ancient), ancient, huge)
		require.LessOrEqual(t, len(ev), maxEventMessageBytes)
		fixed := fmt.Sprintf(format, "2026-11-29T21:15:06Z", "99999d23h")
		require.Less(t, len(fixed), 900, "the instructions alone must leave room for the error text")
	}
	// No cause at all, and a one-byte cause, still build.
	_, ev := createOutcomeMessages(msgCreateOutcomeUnresolved, time.Now(), time.Minute, "")
	require.NotContains(t, ev, "Last check")
}

// The FIRST event of each transition reaches the real throttled recorder's inner recorder. A distinct
// reason is a distinct stream, so an earlier CannotInitializeManagedResource stream cannot suppress it.
type innerRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *innerRecorder) Eventf(_ runtime.Object, _ runtime.Object, _, reason, _, _ string, _ ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, reason)
}

func TestEscalation_FirstEventIsPublishedByTheRealThrottledRecorder(t *testing.T) {
	inner := &innerRecorder{}
	thr := event.NewAPIRecorder(eventrecorder.NewStateAwareRecorder(inner))
	ec := &escExistsClient{fn: alwaysErr(errors.New("no match"))}
	h := newEscH(t, ec, 0, thr)
	evt := h.seed("o", beforeBound)
	_ = h.pass(evt) // CreateOutcomeUnknown: the pre-existing CannotInitializeManagedResource stream
	_ = h.pass(evt)
	h.mutate("o", func(u *unstructured.Unstructured) { meta.SetExternalCreatePending(u, time.Now().Add(-pastBound)) })
	_ = h.pass(evt)
	_ = h.pass(evt)
	h.startDelete("o", &evt)
	_ = h.pass(evt)
	_ = h.pass(evt)

	count := func(reason event.Reason) int {
		n := 0
		for _, c := range inner.calls {
			if c == string(reason) {
				n++
			}
		}
		return n
	}
	require.Equal(t, 1, count(reasonCreateOutcomeUnresolved), "calls: %v", inner.calls)
	require.Equal(t, 1, count(reasonDeletionWaitsOnCreateOutcome), "calls: %v", inner.calls)
	require.GreaterOrEqual(t, count(reasonCannotInitialize), 1, "CONTROL: the older stream published too")
}

// Option validation and resolution, in the style of ExternalCreateRecoveryGracePeriod's.
func TestCreateOutcomeUnresolvedAfterValidation(t *testing.T) {
	for _, tc := range []struct {
		d       time.Duration
		wantErr bool
		want    time.Duration
	}{
		{d: 0, want: createOutcomeUnresolvedAfter},
		{d: time.Second, want: time.Second},
		{d: time.Hour, want: time.Hour},
		{d: maxCreateOutcomeUnresolvedAfter, want: maxCreateOutcomeUnresolvedAfter},
		{d: -time.Second, wantErr: true},
		{d: maxCreateOutcomeUnresolvedAfter + time.Second, wantErr: true},
	} {
		t.Run(tc.d.String(), func(t *testing.T) {
			opts := createTestOptions()
			opts.CreateOutcomeUnresolvedAfter = tc.d
			err := opts.validate()
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			ctrl, _, _ := gateControllerWith(t, nil, &escExistsClient{fn: alwaysErr(nil)}, func(o *Options) { o.CreateOutcomeUnresolvedAfter = tc.d })
			require.Equal(t, tc.want, ctrl.createOutcomeUnresolvedAfter)
		})
	}
	require.Equal(t, 15*time.Minute, createOutcomeUnresolvedAfter)
}

// The bound is the controller's, not the default: a 1h bound keeps a 17m marker at CreateOutcomeUnknown.
func TestEscalation_UsesTheControllersBound(t *testing.T) {
	ec := &escExistsClient{fn: alwaysErr(errors.New("no match"))}
	h := newEscH(t, ec, time.Hour, nil)
	evt := h.seed("o", pastBound)
	_ = h.pass(evt)
	require.Equal(t, condition.ReasonCreateOutcomeUnknown, h.readyReason("o"))
	h.mutate("o", func(u *unstructured.Unstructured) { meta.SetExternalCreatePending(u, time.Now().Add(-61*time.Minute)) })
	_ = h.pass(evt)
	require.Equal(t, condition.ReasonCreateOutcomeUnresolved, h.readyReason("o"))
}

func TestFormatMarkerAge(t *testing.T) {
	for in, want := range map[time.Duration]string{
		-time.Hour:                      "0m",
		30 * time.Second:                "0m",
		17*time.Minute + 40*time.Second: "17m",
		time.Hour + 5*time.Minute:       "1h5m",
		26 * time.Hour:                  "1d2h",
	} {
		require.Equal(t, want, formatMarkerAge(in))
	}
}
