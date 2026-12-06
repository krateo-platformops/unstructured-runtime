package controller

// unstructured-runtime#172: a Ready the runtime wrote itself (the pause, CreateWithheldByPolicy,
// CreateNotDeclared, UpdateNotDeclared) is retracted by the first pass that is not short-circuited by
// the pause and that does not re-derive it. These tests drive processItem against a fake dynamic
// client with a WRITE RECORDER and read the STORED object back.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/plumbing/conditions"
	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// noReadyClient is a handler whose Observe returns NO Ready: the case the old comment ("the resumed
// pass writes its own Ready") did not cover.
func noReadyClient() *verdictClient {
	return &verdictClient{obs: ExternalObservation{ResourceExists: true, ResourceUpToDate: true}}
}

// unpause removes the pause annotation and optionally raises metadata.generation (the fake client
// does not bump it).
func (f *genFixture) unpause(gen int64) {
	f.t.Helper()
	u := f.get()
	u.SetAnnotations(map[string]string{})
	if gen > 0 {
		u.SetGeneration(gen)
	}
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(f.t, err)
}

func (f *genFixture) setDigest(d string) {
	f.t.Helper()
	u := f.get()
	require.NoError(f.t, unstructured.SetNestedField(u.Object, d, "status", "observedAnnotationsDigest"))
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(f.t, err)
}

func (f *genFixture) digest() string { return unstructuredDigest(f.get()) }

func unstructuredDigest(u *unstructured.Unstructured) string {
	s, _, _ := unstructured.NestedString(u.Object, "status", "observedAnnotationsDigest")
	return s
}

// requireNoPausedAnywhere is invariants 1 and 7 together: neither Ready nor Synced still says
// ReconcilePaused.
func requireNoPausedAnywhere(t *testing.T, u *unstructured.Unstructured) {
	t.Helper()
	for _, typ := range []string{condition.TypeReady, condition.TypeSynced} {
		c := conditionOf(t, u, typ)
		require.NotNil(t, c, "%s is missing", typ)
		require.NotEqual(t, condition.ReasonReconcilePaused, c.Reason, "%s still says ReconcilePaused (%s)", typ, c.Status)
	}
}

func requireNotObservedReady(t *testing.T, u *unstructured.Unstructured) {
	t.Helper()
	ready := conditionOf(t, u, condition.TypeReady)
	require.NotNil(t, ready)
	require.Equal(t, metav1.ConditionUnknown, ready.Status)
	require.Equal(t, conditions.ReasonNotObserved, ready.Reason)
	require.Contains(t, ready.Message, "no current verdict")
}

// INVARIANTS 1, 4, 5: both pause branches, then the annotation is removed and the handler returns no
// Ready.
func TestRetract_PauseThenResumeWithAHandlerThatReturnsNoReady(t *testing.T) {
	for _, tc := range []struct {
		name       string
		gen, og    int64
		wantStored metav1.ConditionStatus
	}{
		{"pending spec change (Unknown/ReconcilePaused, og stamped)", 3, 2, metav1.ConditionUnknown},
		{"nothing pending (True/ReconcilePaused)", 2, 2, metav1.ConditionTrue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGenFixture(t, "retract-pause", tc.gen, tc.og,
				[]metav1.Condition{readyAt(metav1.ConditionTrue, "Available", tc.og)}, paused(), noReadyClient())
			require.NoError(t, f.observe())
			stored := conditionOf(t, f.get(), condition.TypeReady)
			require.Equal(t, condition.ReasonReconcilePausedReady, stored.Reason, "premise")
			require.Equal(t, tc.wantStored, stored.Status, "premise")
			ogBefore := f.observed()
			f.setDigest("stale-digest")
			f.unpause(0)
			before := len(f.rec.all())

			require.NoError(t, f.observe())

			got := f.get()
			requireNotObservedReady(t, got)
			requireNoPausedAnywhere(t, got)
			// Invariant 4: the reset is not a verdict, so it stamps nothing and leaves og as stored.
			require.Equal(t, ogBefore, f.observed())
			for _, p := range f.rec.all()[before:] {
				require.False(t, p.hasStamp(), "the reset stamped observedGeneration")
			}
			// Invariant 5: a write that sets Ready with no digest removes the stored one.
			require.Empty(t, f.digest(), "status.observedAnnotationsDigest survived a Ready write without one")
			f.rec.requireNoStampWithoutReady(t)
		})
	}
}

// INVARIANT 4, with generation ahead of the stored stamp: the reset leaves observedGeneration as
// stored, never raises it.
func TestRetract_DoesNotStampObservedGeneration(t *testing.T) {
	f := newGenFixture(t, "retract-nostamp", 3, 2, nil, paused(), noReadyClient())
	require.NoError(t, f.observe())
	require.EqualValues(t, 3, f.observed(), "premise: the pause stamped")
	f.unpause(5)
	require.NoError(t, f.observe())
	requireNotObservedReady(t, f.get())
	require.EqualValues(t, 3, f.observed(), "the reset raised or lowered observedGeneration")
}

// INVARIANT 2.
func TestRetract_CreateWithheldIsRetractedWhenCreateIsAllowed(t *testing.T) {
	f := newGenFixture(t, "retract-withheld", 1, 0, []metav1.Condition{condition.CreateWithheld("withheld")}, nil, noReadyClient())
	require.NoError(t, f.observe())
	got := f.get()
	requireNotObservedReady(t, got)
	require.NotEqual(t, managementpolicy.ReasonCreateWithheld, conditionOf(t, got, condition.TypeReady).Reason)
}

// INVARIANT 3, second half: a pass that would write no status at all still persists the reset. Here
// the resource is absent, create is allowed, the handler returned nothing: the pass only enqueues a
// Create follow-up.
func TestRetract_PassWithNoStatusWriteStillPersistsTheReset(t *testing.T) {
	f := newGenFixture(t, "retract-nowrite", 1, 0, []metav1.Condition{condition.CreateWithheld("withheld")}, nil,
		&verdictClient{obs: ExternalObservation{ResourceExists: false}})
	require.NoError(t, f.observe())
	requireNotObservedReady(t, f.get())
	require.Len(t, f.rec.all(), 1, "exactly the one reset write")
}

// INVARIANT 3, first half: a pass that re-derives the same runtime reason writes it once, never an
// intermediate NotObserved, and keeps lastTransitionTime.
func TestRetract_RederivedReasonDoesNotFlap(t *testing.T) {
	ann := map[string]string{meta.AnnotationKeyManagementPolicy: "observe-delete"}
	f := newGenFixture(t, "retract-noflap", 1, 0, nil, ann, &verdictClient{obs: ExternalObservation{ResourceExists: false}})
	require.NoError(t, f.observe())
	first := conditionOf(t, f.get(), condition.TypeReady)
	require.Equal(t, managementpolicy.ReasonCreateWithheld, first.Reason, "premise: withheld")
	before := len(f.rec.all())

	require.NoError(t, f.observe())

	second := conditionOf(t, f.get(), condition.TypeReady)
	require.Equal(t, managementpolicy.ReasonCreateWithheld, second.Reason)
	require.True(t, first.LastTransitionTime.Equal(&second.LastTransitionTime), "lastTransitionTime moved")
	patches := f.rec.all()[before:]
	require.Len(t, patches, 1, "one status write for the pass")
	for _, c := range patches[0].status["conditions"].([]any) {
		m := c.(map[string]any)
		if m["type"] == condition.TypeReady {
			require.Equal(t, managementpolicy.ReasonCreateWithheld, m["reason"], "an intermediate NotObserved was written")
		}
	}
}

// INVARIANT 6: handler-owned reasons are never reset.
func TestRetract_HandlerOwnedReasonsAreUntouched(t *testing.T) {
	for _, c := range []metav1.Condition{
		readyAt(metav1.ConditionTrue, "Available", 0),
		readyAt(metav1.ConditionFalse, "Creating", 0),
		readyAt(metav1.ConditionUnknown, "ZeroEvidence", 0),
		readyAt(metav1.ConditionTrue, "SomethingTheHandlerInvented", 0),
		readyAt(metav1.ConditionUnknown, "ReconcilePausedByTheHandler", 0),
	} {
		t.Run(c.Reason, func(t *testing.T) {
			f := newGenFixture(t, "retract-handler", 1, 0, []metav1.Condition{c}, nil, noReadyClient())
			require.NoError(t, f.observe())
			got := conditionOf(t, f.get(), condition.TypeReady)
			require.Equal(t, c.Reason, got.Reason)
			require.Equal(t, c.Status, got.Status)
			require.NotEmpty(t, f.rec.all(), "control: the pass wrote status")
		})
	}
}

// INVARIANT 7: the write that resets Ready never leaves Synced=False/ReconcilePaused beside it. The
// pass has no Synced outcome of its own here (the handler returned only an unrelated condition and a
// Create follow-up is queued), so the reset writes Synced=Unknown with plumbing's NotObserved.
func TestRetract_SyncedIsNeverLeftPaused(t *testing.T) {
	for _, gen := range []int64{3, 2} { // Unknown and True variants of the paused Ready
		f := newGenFixture(t, "retract-synced", gen, 2, nil, paused(),
			&verdictClient{obs: ExternalObservation{
				ResourceExists: false,
				Conditions:     []metav1.Condition{{Type: "Other", Status: metav1.ConditionTrue, Reason: "X", LastTransitionTime: metav1.Now()}},
			}})
		require.NoError(t, f.observe())
		require.Equal(t, condition.ReasonReconcilePaused, conditionOf(t, f.get(), condition.TypeSynced).Reason, "premise")
		f.unpause(0)
		require.NoError(t, f.observe())

		got := f.get()
		requireNotObservedReady(t, got)
		requireNoPausedAnywhere(t, got)
		synced := conditionOf(t, got, condition.TypeSynced)
		require.Equal(t, metav1.ConditionUnknown, synced.Status)
		require.Equal(t, conditions.ReasonNotObserved, synced.Reason)
	}
}

// INVARIANT 7, pre-Observe returns: unpaused, then the pass returns before Observe (a rate-limit
// deferral, a declared-verbs error). Neither Ready nor Synced shows ReconcilePaused afterwards, for
// both variants of the paused Ready.
func TestRetract_PreObserveReturnsLeaveNoPausedCondition(t *testing.T) {
	for _, gen := range []int64{3, 2} {
		t.Run("deferral", func(t *testing.T) {
			ec := &keyedClient{key: "k.example.com"}
			f := newGenFixture(t, "retract-defer", gen, 2, nil, paused(), ec)
			require.NoError(t, f.observe())
			f.unpause(0)
			f.ctrl.governor = throttled("k.example.com")
			err := f.observe()
			require.Error(t, err)
			require.Zero(t, ec.observes.Load(), "premise: the pass returned before Observe")
			got := f.get()
			requireNoPausedAnywhere(t, got)
			requireNotObservedReady(t, got)
			require.Equal(t, condition.ReasonReconcileDeferred, conditionOf(t, got, condition.TypeSynced).Reason)
		})
		t.Run("declared verbs error", func(t *testing.T) {
			cli := &declaringClient{declaredErr: context.DeadlineExceeded}
			f := newGenFixture(t, "retract-verbs", gen, 2, nil, paused(), cli)
			require.NoError(t, f.observe())
			f.unpause(0)
			require.Error(t, f.observe())
			got := f.get()
			requireNoPausedAnywhere(t, got)
			requireNotObservedReady(t, got)
		})
	}
}

// A deferral already recorded writes nothing; the stored paused Ready must still go.
func TestRetract_RecordedDeferralStillRetracts(t *testing.T) {
	ec := &keyedClient{key: "k.example.com"}
	f := newGenFixture(t, "retract-defer2", 2, 2, nil, nil, ec)
	f.ctrl.governor = throttled("k.example.com")
	require.Error(t, f.observe()) // records the deferral
	u := f.get()
	require.NoError(t, setConditions(u, condition.ReadyPaused()))
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).UpdateStatus(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Error(t, f.observe())
	requireNotObservedReady(t, f.get())
}

// deferringDeclarer declares verbs and opts in to the rate-limit gate, so a throttled key makes the
// pass return AFTER the declared verbs were asked and BEFORE Observe.
type deferringDeclarer struct{ *declaringClient }

func (deferringDeclarer) RateLimitKey(*unstructured.Unstructured) (string, error) {
	return "k.example.com", nil
}

type causeCase struct {
	name        string
	stored      metav1.Condition
	annotations map[string]string
	holds       []managementpolicy.Verb // declared verbs while the cause still holds (nil: no verb information)
	gone        []managementpolicy.Verb // declared verbs once the cause is gone
	goneAnn     map[string]string       // annotations once the cause is gone
}

func causeCases() []causeCase {
	all := []managementpolicy.Verb{vObserve, vCreate, vUpdate, vDelete}
	withheld := map[string]string{meta.AnnotationKeyManagementPolicy: "observe-delete"}
	return []causeCase{
		{name: "CreateNotDeclared", stored: condition.CreateNotDeclared("m"), holds: []managementpolicy.Verb{vObserve}, gone: all},
		{name: "UpdateNotDeclared", stored: condition.UpdateNotDeclared("m"), holds: []managementpolicy.Verb{vObserve, vCreate}, gone: all},
		{name: "CreateWithheldByPolicy", stored: condition.CreateWithheld("m"), annotations: withheld, goneAnn: map[string]string{}},
	}
}

func (f *genFixture) setAnnotations(a map[string]string) {
	f.t.Helper()
	u := f.get()
	u.SetAnnotations(a)
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(f.t, err)
}

// A runtime-owned reason is retracted ONLY when this pass shows its cause is gone. Stored
// CreateNotDeclared / UpdateNotDeclared / CreateWithheldByPolicy, then a pre-Observe deferral with the
// cause still present: Ready and the annotations digest are unchanged. The same with the cause
// removed: NotObserved, digest cleared.
func TestRetract_CauseKeyed_PreObserveDeferral(t *testing.T) {
	for _, tc := range causeCases() {
		t.Run(tc.name+"/cause still holds", func(t *testing.T) {
			cli := deferringDeclarer{&declaringClient{declared: tc.holds}}
			f := newGenFixture(t, "cause-holds", 1, 0, []metav1.Condition{tc.stored}, tc.annotations, cli)
			f.setDigest("d1")
			f.ctrl.governor = throttled("k.example.com")
			before := conditionOf(t, f.get(), condition.TypeReady)

			require.Error(t, f.observe())

			require.Equal(t, int32(0), int32(cli.observed), "premise: the pass returned before Observe")
			after := conditionOf(t, f.get(), condition.TypeReady)
			require.Equal(t, tc.stored.Reason, after.Reason, "retracted while its cause still holds")
			require.Equal(t, before.Status, after.Status)
			require.Equal(t, "d1", f.digest(), "the digest was cleared")
			require.Equal(t, condition.ReasonReconcileDeferred, conditionOf(t, f.get(), condition.TypeSynced).Reason, "control: the pass did write status")
		})
		t.Run(tc.name+"/cause removed", func(t *testing.T) {
			cli := deferringDeclarer{&declaringClient{declared: tc.gone}}
			f := newGenFixture(t, "cause-gone", 1, 0, []metav1.Condition{tc.stored}, tc.annotations, cli)
			f.setDigest("d1")
			if tc.goneAnn != nil {
				f.setAnnotations(tc.goneAnn)
			}
			f.ctrl.governor = throttled("k.example.com")

			require.Error(t, f.observe())

			requireNotObservedReady(t, f.get())
			require.Empty(t, f.digest(), "the digest survived the retraction")
		})
	}
}

// The declared-verbs ask fails: the cause is unknown, so nothing is retracted.
func TestRetract_CauseKeyed_DeclaredVerbsErrorLeavesTheReady(t *testing.T) {
	for _, tc := range causeCases() {
		t.Run(tc.name, func(t *testing.T) {
			cli := &declaringClient{declaredErr: context.DeadlineExceeded}
			f := newGenFixture(t, "cause-unknown", 1, 0, []metav1.Condition{tc.stored}, tc.annotations, cli)
			f.setDigest("d1")

			require.Error(t, f.observe())

			after := conditionOf(t, f.get(), condition.TypeReady)
			require.Equal(t, tc.stored.Reason, after.Reason)
			require.Equal(t, "d1", f.digest())
			require.Equal(t, condition.ReasonReconcileError, conditionOf(t, f.get(), condition.TypeSynced).Reason, "control: the pass did write status")
		})
	}
}

// A handler that wrote CreateWithheldByPolicy itself, with the withholding still in force, keeps it
// through the absent-under-policy write (which now goes through patchStatus).
func TestRetract_CauseKeyed_HandlerWrittenWithheldSurvivesTheAbsentWrite(t *testing.T) {
	ann := map[string]string{meta.AnnotationKeyManagementPolicy: "observe"}
	f := newGenFixture(t, "cause-handler", 1, 0, nil, ann, &verdictClient{obs: ExternalObservation{
		ResourceExists: false,
		Conditions:     []metav1.Condition{condition.CreateWithheld("the handler's own message")},
	}})
	require.Error(t, f.observe())
	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.Equal(t, managementpolicy.ReasonCreateWithheld, ready.Reason)
	require.Equal(t, "the handler's own message", ready.Message)
}
