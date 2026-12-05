package controller

// core-provider#831: status.observedGeneration means "the generation the stored conditions describe,
// refusals included", and a reader that trusts Ready once observedGeneration == generation reads a
// false green if a stamp lands without its Ready. These tests drive processItem and handleCreate
// against a fake dynamic client with a WRITE RECORDER, so they assert on every status write and not
// only on the object read back: the read-back alone cannot tell "one write" from "two writes in the
// right order".

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

// statusPatch is one recorded merge patch: its subresource and the decoded `status` stanza.
type statusPatch struct {
	subresource string
	status      map[string]any
}

func (p statusPatch) hasStamp() bool { _, ok := p.status["observedGeneration"]; return ok }

// hasReady reports whether the patch's conditions carry a Ready.
func (p statusPatch) hasReady() bool {
	conds, _ := p.status["conditions"].([]any)
	for _, c := range conds {
		if m, ok := c.(map[string]any); ok && m["type"] == condition.TypeReady {
			return true
		}
	}
	return false
}

type patchRecorder struct {
	mu      sync.Mutex
	patches []statusPatch
}

func (r *patchRecorder) all() []statusPatch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]statusPatch(nil), r.patches...)
}

func (r *patchRecorder) stamps() []statusPatch {
	var out []statusPatch
	for _, p := range r.all() {
		if p.hasStamp() {
			out = append(out, p)
		}
	}
	return out
}

// requireNoStampWithoutReady is the invariant of the whole change: no write carries an
// observedGeneration unless it carries the Ready it describes.
func (r *patchRecorder) requireNoStampWithoutReady(t *testing.T) {
	t.Helper()
	for i, p := range r.all() {
		if p.hasStamp() {
			require.True(t, p.hasReady(), "write %d carries observedGeneration=%v without a Ready: a reader trusting Ready at observedGeneration == generation reads a false green", i, p.status["observedGeneration"])
		}
	}
}

type genFixture struct {
	t    *testing.T
	ctrl *Controller
	opts Options
	rec  *patchRecorder
	ref  objectref.ObjectRef
}

// newGenFixture seeds an object of the given metadata.generation, optionally with a stored
// status.observedGeneration, status.conditions and annotations, and records every patch.
func newGenFixture(t *testing.T, name string, generation int64, observed int64, conds []metav1.Condition, annotations map[string]string, cli ExternalClient) *genFixture {
	t.Helper()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := createTestOptions()
	rec := &patchRecorder{}
	fc := opts.Client.(*dynamicfake.FakeDynamicClient)
	fc.PrependReactor("patch", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		pa := a.(k8stesting.PatchAction)
		var body struct {
			Status map[string]any `json:"status"`
		}
		require.NoError(t, json.Unmarshal(pa.GetPatch(), &body))
		rec.mu.Lock()
		rec.patches = append(rec.patches, statusPatch{subresource: pa.GetSubresource(), status: body.Status})
		rec.mu.Unlock()
		return false, nil, nil // let the tracker apply it
	})
	ctrl, err := New(sid, opts)
	require.NoError(t, err)
	ctrl.externalClient = cli

	obj := createTestUnstructured(name, opts.Namespace)
	obj.SetGeneration(generation)
	obj.SetFinalizers([]string{finalizerName})
	if annotations != nil {
		obj.SetAnnotations(annotations)
	}
	if observed > 0 {
		require.NoError(t, unstructured.SetNestedField(obj.Object, observed, "status", "observedGeneration"))
	}
	if len(conds) > 0 {
		require.NoError(t, setConditions(obj, conds...))
	}
	created, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
	return &genFixture{t: t, ctrl: ctrl, opts: opts, rec: rec,
		ref: objectref.ObjectRef{APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: created.GetName(), Namespace: created.GetNamespace()}}
}

func (f *genFixture) get() *unstructured.Unstructured {
	f.t.Helper()
	u, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Get(context.TODO(), f.ref.Name, metav1.GetOptions{})
	require.NoError(f.t, err)
	return u
}

func (f *genFixture) observe() error {
	return f.ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: f.ref})
}

func (f *genFixture) observed() int64 { return tools.StatusObservedGeneration(f.get()) }

// verdictClient answers Observe with a fixed observation and declares every verb (so a
// VerbDeclarer-less default applies when declared is nil).
type verdictClient struct {
	fakeExternalClient
	obs ExternalObservation
}

func (c *verdictClient) Observe(context.Context, *unstructured.Unstructured) (ExternalObservation, error) {
	return c.obs, nil
}

func readyAt(status metav1.ConditionStatus, reason string, gen int64) metav1.Condition {
	return metav1.Condition{Type: condition.TypeReady, Status: status, Reason: reason, ObservedGeneration: gen, LastTransitionTime: metav1.Now()}
}

// HOOK: a handler that sets ObservedGeneration has it stored, with its Ready, in ONE write.
func TestObservedGeneration_HandlerStampRidesTheConditions(t *testing.T) {
	f := newGenFixture(t, "hook", 3, 1, nil, nil, &verdictClient{obs: ExternalObservation{
		ResourceExists: true, ResourceUpToDate: true,
		ObservedGeneration: 3,
		Conditions:         []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 3)},
	}})
	require.NoError(t, f.observe())

	require.EqualValues(t, 3, f.observed(), "the stored object carries the handler's stamp")
	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.NotNil(t, ready)
	require.EqualValues(t, 3, ready.ObservedGeneration, "the condition's own observedGeneration persists")

	stamps := f.rec.stamps()
	require.Len(t, stamps, 1, "the stamp is written once")
	require.True(t, stamps[0].hasReady(), "in the same write as its Ready")
	require.Equal(t, "status", stamps[0].subresource)
	f.rec.requireNoStampWithoutReady(t)
}

// The same, when the observation routes to Create: persistHandlerConditions is the writer.
func TestObservedGeneration_HandlerStampSurvivesTheCreateRoute(t *testing.T) {
	f := newGenFixture(t, "hook-create", 2, 0, nil, nil, &verdictClient{obs: ExternalObservation{
		ResourceExists:     false,
		ObservedGeneration: 2,
		Conditions:         []metav1.Condition{readyAt(metav1.ConditionFalse, "Creating", 2)},
	}})
	require.NoError(t, f.observe())
	require.EqualValues(t, 2, f.observed())
	require.Len(t, f.rec.stamps(), 1)
	f.rec.requireNoStampWithoutReady(t)
}

// UNSET: today's behaviour, observedGeneration untouched and never written.
func TestObservedGeneration_UnsetLeavesItUntouched(t *testing.T) {
	f := newGenFixture(t, "unset", 5, 4, nil, nil, &verdictClient{obs: ExternalObservation{
		ResourceExists: true, ResourceUpToDate: true,
		Conditions: []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 0)},
	}})
	require.NoError(t, f.observe())
	require.EqualValues(t, 4, f.observed(), "an unset hook leaves the stored value")
	require.Empty(t, f.rec.stamps(), "and no write carries one")
	require.NotEmpty(t, f.rec.all(), "control: the pass did write status")
}

// NEVER LOWERED.
func TestObservedGeneration_NeverLowered(t *testing.T) {
	f := newGenFixture(t, "never-lowered", 7, 5, nil, nil, &verdictClient{obs: ExternalObservation{
		ResourceExists: true, ResourceUpToDate: true,
		ObservedGeneration: 3,
		Conditions:         []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 3)},
	}})
	require.NoError(t, f.observe())
	require.EqualValues(t, 5, f.observed(), "a stamp below the stored value is not written")
	require.Empty(t, f.rec.stamps())
}

// A stamp with no Ready beside it is dropped.
func TestObservedGeneration_StampWithoutReadyIsDropped(t *testing.T) {
	f := newGenFixture(t, "no-ready", 3, 1, nil, nil, &verdictClient{obs: ExternalObservation{
		ResourceExists: true, ResourceUpToDate: true,
		ObservedGeneration: 3,
		Conditions:         []metav1.Condition{{Type: "Other", Status: metav1.ConditionTrue, Reason: "X", LastTransitionTime: metav1.Now()}},
	}})
	require.NoError(t, f.observe())
	require.EqualValues(t, 1, f.observed())
	require.Empty(t, f.rec.stamps())
}

// CREATE RESULT: the same hook on the create result, success and not-requested paths.
func TestObservedGeneration_CreateResultStamp(t *testing.T) {
	for _, requested := range []bool{true, false} {
		name := "create-requested"
		if !requested {
			name = "create-not-requested"
		}
		t.Run(name, func(t *testing.T) {
			f := newGenFixture(t, name, 4, 2, nil, nil, nil)
			f.ctrl.externalClient = &resultCreator{t: t, dyn: f.opts.Client, gvr: f.opts.GVR, result: CreateResult{
				Requested:          requested,
				ObservedGeneration: 4,
				Conditions:         []metav1.Condition{readyAt(metav1.ConditionFalse, "Refused", 4)},
			}}
			require.NoError(t, f.ctrl.handleCreate(context.TODO(), f.ref))
			require.EqualValues(t, 4, f.observed())
			require.Len(t, f.rec.stamps(), 1)
			f.rec.requireNoStampWithoutReady(t)
		})
	}
}

// AUTO-STAMP: the runtime's own CreateNotDeclared / UpdateNotDeclared verdicts.
func TestObservedGeneration_NotDeclaredVerdictsStampTheirGeneration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		obs    ExternalObservation
		verbs  []managementpolicy.Verb
		reason string
	}{
		{"create not declared", obsAbsent, []managementpolicy.Verb{vObserve}, "CreateNotDeclared"},
		{"update not declared", obsDrifted, []managementpolicy.Verb{vObserve, vCreate}, "UpdateNotDeclared"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &declaringClient{obs: tc.obs, declared: tc.verbs}
			f := newGenFixture(t, "nd-"+tc.reason, 6, 2, nil, nil, cli)
			require.NoError(t, f.observe())
			ready := conditionOf(t, f.get(), condition.TypeReady)
			require.NotNil(t, ready)
			require.Equal(t, tc.reason, ready.Reason)
			require.EqualValues(t, 6, ready.ObservedGeneration, "Ready's own observedGeneration")
			require.EqualValues(t, 6, f.observed())
			require.Len(t, f.rec.stamps(), 1)
			f.rec.requireNoStampWithoutReady(t)
		})
	}
}

// NOT STAMPED: Creating, ObserveFailed and the withheld-by-policy verdict.
func TestObservedGeneration_OtherRuntimeVerdictsAreNotStamped(t *testing.T) {
	t.Run("ObserveFailed", func(t *testing.T) {
		f := newGenFixture(t, "observe-failed", 3, 1, nil, nil, &fakeExternalClient{ObserveErr: context.DeadlineExceeded})
		require.Error(t, f.observe())
		require.EqualValues(t, 1, f.observed())
		require.Empty(t, f.rec.stamps())
		require.NotEmpty(t, f.rec.all(), "control: the failed pass did write status")
	})
	t.Run("Creating", func(t *testing.T) {
		f := newGenFixture(t, "creating-failed", 3, 1, nil, nil, &fakeExternalClient{CreateErr: context.DeadlineExceeded})
		require.Error(t, f.ctrl.handleCreate(context.TODO(), f.ref))
		require.EqualValues(t, 1, f.observed())
		require.Empty(t, f.rec.stamps())
		require.NotEmpty(t, f.rec.all(), "control: the failed pass did write status")
	})
}

func paused() map[string]string {
	return map[string]string{meta.AnnotationKeyReconciliationPaused: "true"}
}

// PAUSE, spec change pending: Unknown/ReconcilePaused plus the stamp, in ONE write.
func TestObservedGeneration_PauseWithAChangePendingIsUnknownAndStamped(t *testing.T) {
	f := newGenFixture(t, "pause-pending", 3, 2, []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 2)}, paused(), &fakeExternalClient{})
	require.NoError(t, f.observe())

	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.NotNil(t, ready)
	require.Equal(t, metav1.ConditionUnknown, ready.Status)
	require.Equal(t, condition.ReasonReconcilePausedReady, ready.Reason)
	require.Contains(t, ready.Message, "paused")
	require.Contains(t, ready.Message, "resumed")
	require.EqualValues(t, 3, ready.ObservedGeneration)
	require.EqualValues(t, 3, f.observed())
	stamps := f.rec.stamps()
	require.Len(t, stamps, 1)
	require.True(t, stamps[0].hasReady(), "one write carries both")
	f.rec.requireNoStampWithoutReady(t)
	synced := conditionOf(t, f.get(), condition.TypeSynced)
	require.NotNil(t, synced)
	require.Equal(t, condition.ReasonReconcilePaused, synced.Reason)
}

// PAUSE, nothing pending: True/ReconcilePaused, no stamp.
func TestObservedGeneration_PauseWithNothingPendingIsTrueAndUnstamped(t *testing.T) {
	f := newGenFixture(t, "pause-idle", 2, 2, []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 2)}, paused(), &fakeExternalClient{})
	require.NoError(t, f.observe())

	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.NotNil(t, ready)
	require.Equal(t, metav1.ConditionTrue, ready.Status)
	require.Equal(t, condition.ReasonReconcilePausedReady, ready.Reason)
	require.Empty(t, f.rec.stamps(), "no change pending, so no stamp")
	require.EqualValues(t, 2, f.observed())
}

// PAUSE, stored Unknown with equal generations: the stored value keeps it pending.
func TestObservedGeneration_PauseStoredUnknownStaysUnknown(t *testing.T) {
	stored := condition.ReadyPausedPending(3)
	f := newGenFixture(t, "pause-stored", 3, 3, []metav1.Condition{stored}, paused(), &fakeExternalClient{})
	require.NoError(t, f.observe())
	require.NoError(t, f.observe())

	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.NotNil(t, ready)
	require.Equal(t, metav1.ConditionUnknown, ready.Status, "equal generations must not flip it back to True")
	require.EqualValues(t, 3, f.observed())
}

// The whole sequence: pending, stamped, still Unknown on the next pass, then the annotation removed
// and the handler judges the spec.
func TestObservedGeneration_RemovingThePauseResumes(t *testing.T) {
	cli := &verdictClient{obs: ExternalObservation{
		ResourceExists: true, ResourceUpToDate: true,
		ObservedGeneration: 3,
		Conditions:         []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 3)},
	}}
	f := newGenFixture(t, "pause-resume", 3, 2, []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 2)}, paused(), cli)
	require.NoError(t, f.observe())
	require.NoError(t, f.observe())
	require.Equal(t, metav1.ConditionUnknown, conditionOf(t, f.get(), condition.TypeReady).Status, "premise: still pending after the stamp")

	u := f.get()
	u.SetAnnotations(map[string]string{})
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.observe())

	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.NotNil(t, ready)
	require.Equal(t, metav1.ConditionTrue, ready.Status)
	require.Equal(t, "Available", ready.Reason, "the handler's verdict replaced the pause's")
	f.rec.requireNoStampWithoutReady(t)
}
