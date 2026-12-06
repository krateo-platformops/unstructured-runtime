package controller

// The judged-annotations stamp (status.observedAnnotationsDigest). A Ready verdict can be refuted by an
// annotation edit, which bumps no generation, so the writer stamps the digest of the judged annotations
// in the SAME status write as the Ready, and a reader treats stamp != live as "not yet re-judged".
//
// The invariant these tests defend is the fail-safe direction (rule 2): the stamp is the digest of the
// object the verdict was COMPUTED FROM, never of an object re-fetched for the status write. A concurrent
// human edit must read stamp != live, never stamp == live. Every test calls the real controller code
// against a fake client with a write recorder (genFixture); none rebuilds the decision it asserts.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/plumbing/conditions"
	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const nameKey = meta.AnnotationKeyExternalName

func (p statusPatch) digest() (string, bool) {
	v, ok := p.status[conditions.StatusFieldObservedAnnotationsDigest].(string)
	return v, ok
}

func (r *patchRecorder) digestWrites() []statusPatch {
	var out []statusPatch
	for _, p := range r.all() {
		if _, ok := p.digest(); ok {
			out = append(out, p)
		}
	}
	return out
}

// requireNoDigestWithoutReady: no write carries the digest unless it carries the Ready it describes.
func (r *patchRecorder) requireNoDigestWithoutReady(t *testing.T) {
	t.Helper()
	for i, p := range r.all() {
		if _, ok := p.digest(); ok {
			require.True(t, p.hasReady(), "write %d carries observedAnnotationsDigest without a Ready", i)
		}
	}
}

func liveDigest(u *unstructured.Unstructured) string {
	return conditions.JudgedAnnotationsDigest(u.GetAnnotations())
}

// judgedAnns is an object with listed keys, an unlisted one (which must not count), and distinct values.
func judgedAnns() map[string]string {
	return map[string]string{
		meta.AnnotationKeyManagementPolicy: "observe,create,update,delete",
		nameKey:                            "external-1",
		"example.org/unlisted":             "ignored",
	}
}

// digestingClient is a handler that stamps: its Observe returns a Ready and the digest of the object it
// was handed (the object it judged). after, when set, runs once the verdict is computed and before
// Observe returns, i.e. between the judgement and the status write.
type digestingClient struct {
	fakeExternalClient
	after func()
}

func (d *digestingClient) Observe(_ context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	obs := ExternalObservation{
		ResourceExists: true, ResourceUpToDate: true,
		ObservedAnnotationsDigest: conditions.JudgedAnnotationsDigest(mg.GetAnnotations()),
		Conditions:                []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 0)},
	}
	if d.after != nil {
		d.after()
	}
	return obs, nil
}

// editingDeclarer is a handler whose verdict is the RUNTIME's (UpdateNotDeclared: the API declares no
// update verb) and which, after judging, lets a person edit an annotation before the runtime writes.
type editingDeclarer struct {
	*declaringClient
	after func()
}

func (e *editingDeclarer) Observe(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	obs, err := e.declaringClient.Observe(ctx, mg)
	e.after()
	return obs, err
}

// editLive is a person editing one annotation of the live object.
func (f *genFixture) editLive(key, value string) {
	f.t.Helper()
	res := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace)
	u := f.get()
	a := u.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	a[key] = value
	u.SetAnnotations(a)
	_, err := res.Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(f.t, err)
}

// RULE 2, a Ready-writing pass stamps the digest of the judged object: the handler's own Ready (the
// hook) and each of the runtime's own refusals. One write carries both.
func TestAnnotationsStamp_ReadyWritingPassStampsTheJudgedObject(t *testing.T) {
	t.Run("handler hook", func(t *testing.T) {
		f := newGenFixture(t, "stamp-hook", 1, 0, nil, judgedAnns(), &digestingClient{})
		require.NoError(t, f.observe())

		stored := f.get()
		require.Equal(t, liveDigest(stored), tools.StatusObservedAnnotationsDigest(stored))
		require.NotEqual(t, conditions.JudgedAnnotationsDigest(nil), tools.StatusObservedAnnotationsDigest(stored), "control: the stamp reflects the listed keys, not an empty set")
		require.NotEqual(t, conditions.JudgedAnnotationsDigest(map[string]string{nameKey: "external-1"}), tools.StatusObservedAnnotationsDigest(stored), "control: every listed key counts")
		ws := f.rec.digestWrites()
		require.Len(t, ws, 1, "written once")
		require.True(t, ws[0].hasReady(), "in the same write as the Ready")
		f.rec.requireNoDigestWithoutReady(t)
	})

	for _, tc := range []struct {
		name   string
		obs    ExternalObservation
		verbs  []managementpolicy.Verb
		reason string
	}{
		{"CreateNotDeclared", obsAbsent, []managementpolicy.Verb{vObserve}, "CreateNotDeclared"},
		{"UpdateNotDeclared", obsDrifted, []managementpolicy.Verb{vObserve, vCreate}, "UpdateNotDeclared"},
	} {
		t.Run("runtime verdict "+tc.name, func(t *testing.T) {
			f := newGenFixture(t, "stamp-"+tc.reason, 2, 0, nil, judgedAnns(), &declaringClient{obs: tc.obs, declared: tc.verbs})
			require.NoError(t, f.observe())
			require.Equal(t, tc.reason, conditionOf(t, f.get(), condition.TypeReady).Reason)
			require.Equal(t, liveDigest(f.get()), tools.StatusObservedAnnotationsDigest(f.get()))
			require.Len(t, f.rec.digestWrites(), 1)
			f.rec.requireNoDigestWithoutReady(t)
		})
	}

	// CreateWithheldByPolicy is the runtime's refusal about the management-policy ANNOTATION: stamped,
	// on the final-else path (observe,update: create withheld, not observe-only) and on the
	// absent-under-policy path (observe).
	for _, policy := range []string{"observe,update", "observe"} {
		t.Run("runtime verdict CreateWithheldByPolicy "+policy, func(t *testing.T) {
			f := newGenFixture(t, "stamp-withheld-"+shortName(policy), 2, 0, nil, map[string]string{meta.AnnotationKeyManagementPolicy: policy, nameKey: "e"},
				&verdictClient{obs: ExternalObservation{ResourceExists: false}})
			_ = f.observe() // observe-only returns the absence as an error; the stamp is what is asserted
			require.Equal(t, managementpolicy.ReasonCreateWithheld, conditionOf(t, f.get(), condition.TypeReady).Reason)
			require.Equal(t, liveDigest(f.get()), tools.StatusObservedAnnotationsDigest(f.get()))
			f.rec.requireNoDigestWithoutReady(t)
		})
	}
}

// RULE 2b, a pass that writes no Ready never stamps, whatever digest the handler offered.
func TestAnnotationsStamp_NonReadyWritesDoNotStamp(t *testing.T) {
	t.Run("handler digest without a Ready among its conditions", func(t *testing.T) {
		f := newGenFixture(t, "no-ready-cond", 1, 0, nil, judgedAnns(), &verdictClient{obs: ExternalObservation{
			ResourceExists: true, ResourceUpToDate: true,
			ObservedAnnotationsDigest: "sha256:offered",
			Conditions:                []metav1.Condition{{Type: "Other", Status: metav1.ConditionTrue, Reason: "X", LastTransitionTime: metav1.Now()}},
		}})
		require.NoError(t, f.observe())
		require.Empty(t, f.rec.digestWrites())
		require.NotEmpty(t, f.rec.all(), "control: the pass did write status")
	})
	t.Run("handler digest with no conditions: Synced only", func(t *testing.T) {
		f := newGenFixture(t, "synced-only", 1, 0, nil, judgedAnns(), &verdictClient{obs: ExternalObservation{
			ResourceExists: true, ResourceUpToDate: true, ObservedAnnotationsDigest: "sha256:offered",
		}})
		require.NoError(t, f.observe())
		require.Empty(t, f.rec.digestWrites())
		require.NotNil(t, conditionOf(t, f.get(), condition.TypeSynced), "control: Synced was written")
		require.Empty(t, tools.StatusObservedAnnotationsDigest(f.get()))
	})
	t.Run("a successful update pass writes Synced only", func(t *testing.T) {
		f := newGenFixture(t, "update-pass", 1, 0, nil, judgedAnns(), &fakeExternalClient{})
		require.NoError(t, f.ctrl.handleUpdate(context.TODO(), f.ref))
		require.NotEmpty(t, f.rec.all(), "control: the pass wrote status")
		require.Empty(t, f.rec.digestWrites())
	})
	t.Run("the status write refuses it beside a Synced-only body", func(t *testing.T) {
		f := newGenFixture(t, "tools-guard", 1, 0, []metav1.Condition{{Type: condition.TypeSynced, Status: metav1.ConditionTrue, Reason: "ReconcileSuccess", LastTransitionTime: metav1.Now()}}, judgedAnns(), &fakeExternalClient{})
		_, err := tools.PatchStatusConditions(context.TODO(), f.get(), tools.UpdateOptions{
			Pluralizer: f.ctrl.pluralizer, DynamicClient: f.ctrl.dynamicClient, ObservedAnnotationsDigest: "sha256:offered",
		})
		require.NoError(t, err)
		require.NotEmpty(t, f.rec.all(), "control: a patch was sent")
		require.Empty(t, f.rec.digestWrites())

		// CONTROL: the same call with a Ready among the conditions does write it.
		u := f.get()
		require.NoError(t, setConditions(u, readyAt(metav1.ConditionTrue, "Available", 0)))
		_, err = tools.PatchStatusConditions(context.TODO(), u, tools.UpdateOptions{
			Pluralizer: f.ctrl.pluralizer, DynamicClient: f.ctrl.dynamicClient, ObservedAnnotationsDigest: "sha256:offered",
		})
		require.NoError(t, err)
		require.Equal(t, "sha256:offered", tools.StatusObservedAnnotationsDigest(f.get()))
	})
}

// RULE 2b, error passes never stamp, even when a Ready is written beside the error.
func TestAnnotationsStamp_ErrorPassesDoNotStamp(t *testing.T) {
	t.Run("Observe fails", func(t *testing.T) {
		f := newGenFixture(t, "observe-err", 1, 0, nil, judgedAnns(), &fakeExternalClient{ObserveErr: context.DeadlineExceeded})
		require.Error(t, f.observe())
		require.Equal(t, "ObserveFailed", conditionOf(t, f.get(), condition.TypeReady).Reason, "control: a Ready was written")
		require.Empty(t, f.rec.digestWrites())
	})
	t.Run("Create fails, with a Ready of the handler's own", func(t *testing.T) {
		f := newGenFixture(t, "create-err", 1, 0, nil, judgedAnns(), nil)
		f.ctrl.externalClient = &resultCreator{t: t, dyn: f.opts.Client, gvr: f.opts.GVR, err: context.DeadlineExceeded, result: CreateResult{
			Requested:                 true,
			ObservedAnnotationsDigest: "sha256:offered",
			Conditions:                []metav1.Condition{readyAt(metav1.ConditionFalse, "Refused", 0)},
		}}
		require.Error(t, f.ctrl.handleCreate(context.TODO(), f.ref))
		require.Equal(t, "Refused", conditionOf(t, f.get(), condition.TypeReady).Reason, "control: the handler's Ready was written")
		require.Empty(t, f.rec.digestWrites())
	})
}

// RULE 2, the re-fetch. handleObserve re-fetches the object after Observe to have a fresh write target.
// A person edits a listed annotation between the judgement and the status write: the stamp must be the
// judged object's, so it differs from the live digest (a reader waits and the watched edit re-judges),
// and never the re-fetched object's, which would read stamp == live and fast-fail on the old verdict.
func TestAnnotationsStamp_RefetchDoesNotTakeTheFreshObjectsDigest(t *testing.T) {
	t.Run("runtime verdict", func(t *testing.T) {
		d := &declaringClient{obs: obsDrifted, declared: []managementpolicy.Verb{vObserve, vCreate}}
		f := newGenFixture(t, "refetch-runtime", 2, 0, nil, judgedAnns(), nil)
		judged := f.get()
		f.ctrl.externalClient = &editingDeclarer{declaringClient: d, after: func() { f.editLive(nameKey, "edited-concurrently") }}
		require.NoError(t, f.observe())

		stored := f.get()
		require.Equal(t, "UpdateNotDeclared", conditionOf(t, stored, condition.TypeReady).Reason, "premise: the runtime wrote the verdict")
		require.Equal(t, "edited-concurrently", stored.GetAnnotations()[nameKey], "premise: the edit landed before the write")
		require.Equal(t, liveDigest(judged), tools.StatusObservedAnnotationsDigest(stored), "the stamp is the digest of the judged object")
		require.NotEqual(t, liveDigest(stored), tools.StatusObservedAnnotationsDigest(stored), "stamp != live: the concurrent edit reads as not yet judged")
	})
	t.Run("handler hook", func(t *testing.T) {
		f := newGenFixture(t, "refetch-handler", 1, 0, nil, judgedAnns(), nil)
		judged := f.get()
		f.ctrl.externalClient = &digestingClient{after: func() { f.editLive(nameKey, "edited-concurrently") }}
		require.NoError(t, f.observe())

		stored := f.get()
		require.Equal(t, liveDigest(judged), tools.StatusObservedAnnotationsDigest(stored), "the handler's digest is carried as given")
		require.NotEqual(t, liveDigest(stored), tools.StatusObservedAnnotationsDigest(stored))
	})
}

// RULE 2c, two passes on an unchanged object leave stamp == JudgedAnnotationsDigest(live annotations),
// and the runtime does not rewrite a listed key it owns with a new value on a later pass.
func TestAnnotationsStamp_TwoPassesOnAnUnchangedObjectAgree(t *testing.T) {
	t.Run("handler stamp, after a create wrote the external-create markers", func(t *testing.T) {
		f := newGenFixture(t, "two-pass-create", 1, 0, nil, judgedAnns(), nil)
		f.ctrl.externalClient = &resultCreator{t: t, dyn: f.opts.Client, gvr: f.opts.GVR, result: CreateResult{
			Requested: true, ObservedAnnotationsDigest: conditions.JudgedAnnotationsDigest(judgedAnns()),
			Conditions: []metav1.Condition{readyAt(metav1.ConditionFalse, "Creating", 0)},
		}}
		require.NoError(t, f.ctrl.handleCreate(context.TODO(), f.ref))
		after := f.get().GetAnnotations()
		require.NotEmpty(t, after[meta.AnnotationKeyExternalCreatePending], "premise: the runtime wrote the marker")
		require.NotEmpty(t, after[meta.AnnotationKeyExternalCreateSucceeded], "premise: and the outcome")
		// The handler judged the object BEFORE the runtime's marker writes, so this stamp is stale on
		// purpose: the markers are watched, the confirmation Observe re-stamps (fail-safe direction).
		require.NotEqual(t, liveDigest(f.get()), tools.StatusObservedAnnotationsDigest(f.get()))

		f.ctrl.externalClient = &digestingClient{}
		require.NoError(t, f.observe())
		first := f.get()
		require.Equal(t, liveDigest(first), tools.StatusObservedAnnotationsDigest(first), "pass 1: stamp == live")

		require.NoError(t, f.observe())
		second := f.get()
		require.Equal(t, liveDigest(second), tools.StatusObservedAnnotationsDigest(second), "pass 2: stamp == live")
		for _, k := range []string{meta.AnnotationKeyExternalCreatePending, meta.AnnotationKeyExternalCreateSucceeded, meta.AnnotationKeyExternalCreateFailed} {
			require.Equal(t, first.GetAnnotations()[k], second.GetAnnotations()[k], "%s is not rewritten on a later pass", k)
		}
		require.Equal(t, liveDigest(first), liveDigest(second), "the live digest did not move between the passes")
	})

	t.Run("runtime refusal", func(t *testing.T) {
		f := newGenFixture(t, "two-pass-withheld", 1, 0, nil, map[string]string{meta.AnnotationKeyManagementPolicy: "observe,update", nameKey: "e"},
			&verdictClient{obs: ExternalObservation{ResourceExists: false}})
		for pass := 1; pass <= 2; pass++ {
			require.NoError(t, f.observe())
			u := f.get()
			require.Equal(t, managementpolicy.ReasonCreateWithheld, conditionOf(t, u, condition.TypeReady).Reason)
			require.Equal(t, liveDigest(u), tools.StatusObservedAnnotationsDigest(u), "pass %d: stamp == live", pass)
		}
	})
}

// RULE 2b, the pause keeps (or sets Unknown on) Ready on every pass, so it stamps under the #836 rule, on
// both of its branches, in the write that carries the Ready.
func TestAnnotationsStamp_PauseStampsUnderItsRule(t *testing.T) {
	for _, tc := range []struct {
		name       string
		generation int64
		observed   int64
		wantStatus metav1.ConditionStatus
	}{
		{"nothing pending: Ready kept True", 2, 2, metav1.ConditionTrue},
		{"a spec change pending: Ready Unknown", 3, 2, metav1.ConditionUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			anns := paused()
			anns[nameKey] = "external-1"
			anns["example.org/unlisted"] = "ignored"
			f := newGenFixture(t, "pause-stamp", tc.generation, tc.observed, []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", tc.observed)}, anns, &fakeExternalClient{})
			require.NoError(t, f.observe())
			require.Equal(t, tc.wantStatus, conditionOf(t, f.get(), condition.TypeReady).Status)

			stored := f.get()
			require.Equal(t, liveDigest(stored), tools.StatusObservedAnnotationsDigest(stored))
			require.NotEqual(t, conditions.JudgedAnnotationsDigest(map[string]string{nameKey: "external-1"}), tools.StatusObservedAnnotationsDigest(stored), "control: the pause annotation is in the digest")
			ws := f.rec.digestWrites()
			require.Len(t, ws, 1)
			require.True(t, ws[0].hasReady())

			require.NoError(t, f.observe())
			require.Equal(t, liveDigest(f.get()), tools.StatusObservedAnnotationsDigest(f.get()), "second paused pass: still stamp == live")
			f.rec.requireNoDigestWithoutReady(t)
		})
	}
}

// THE STAMP ALWAYS DESCRIBES THE LATEST READY WRITE. The runtime stamps its own pause and refusals for
// every consumer, including handlers that never adopt the hook, so a later Ready written WITHOUT a digest
// must remove the old one in the same request (a merge-patch null); otherwise a reader would wait until
// timeout, on a healthy object, against a stamp that describes an older Ready.

// nullDigest reports whether the patch carries an explicit null for the digest (key present, value nil).
func (p statusPatch) nullDigest() bool {
	v, ok := p.status[conditions.StatusFieldObservedAnnotationsDigest]
	return ok && v == nil
}

func (p statusPatch) mentionsDigest() bool {
	_, ok := p.status[conditions.StatusFieldObservedAnnotationsDigest]
	return ok
}

// (a) stamped pause, pause removed, handler Ready with no digest: the field is absent afterwards.
func TestAnnotationsStamp_UnstampedReadyRemovesTheStaleStamp(t *testing.T) {
	anns := paused()
	anns[nameKey] = "external-1"
	f := newGenFixture(t, "stale-stamp", 2, 2, []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 2)}, anns, &verdictClient{obs: ExternalObservation{
		ResourceExists: true, ResourceUpToDate: true,
		Conditions: []metav1.Condition{readyAt(metav1.ConditionTrue, "Available", 0)}, // a handler that never adopted the hook
	}})
	require.NoError(t, f.observe())
	require.NotEmpty(t, tools.StatusObservedAnnotationsDigest(f.get()), "premise: the pause stamped")

	u := f.get()
	a := u.GetAnnotations()
	delete(a, meta.AnnotationKeyReconciliationPaused)
	u.SetAnnotations(a)
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(t, err)
	before := len(f.rec.all())

	require.NoError(t, f.observe())
	require.Equal(t, "Available", conditionOf(t, f.get(), condition.TypeReady).Reason, "premise: the handler's Ready was written")
	_, present, _ := unstructured.NestedString(f.get().Object, "status", conditions.StatusFieldObservedAnnotationsDigest)
	require.False(t, present, "the stale stamp is gone")
	last := f.rec.all()[before:]
	require.NotEmpty(t, last)
	require.True(t, last[len(last)-1].nullDigest(), "removed by an explicit null in the same patch as the Ready")
}

// (b) a Synced-only write after a stamped Ready leaves the stamp unchanged.
func TestAnnotationsStamp_SyncedOnlyWriteLeavesTheStamp(t *testing.T) {
	f := newGenFixture(t, "synced-keeps", 1, 0, nil, judgedAnns(), &digestingClient{})
	require.NoError(t, f.observe())
	stamped := tools.StatusObservedAnnotationsDigest(f.get())
	require.NotEmpty(t, stamped, "premise")
	before := len(f.rec.all())

	f.ctrl.externalClient = &verdictClient{obs: ExternalObservation{ResourceExists: true, ResourceUpToDate: true}} // Synced only
	require.NoError(t, f.observe())
	require.NoError(t, f.ctrl.handleUpdate(context.TODO(), f.ref))
	writes := f.rec.all()[before:]
	require.NotEmpty(t, writes, "control: Synced-only passes did write status")
	for _, w := range writes {
		require.False(t, w.mentionsDigest(), "a write with no Ready decision does not touch the digest, not even with a null")
	}
	require.Equal(t, stamped, tools.StatusObservedAnnotationsDigest(f.get()))
}

// (c) the patch carries an explicit null only for a Ready written without a digest.
func TestAnnotationsStamp_PatchBodyNullOnlyForUnstampedReady(t *testing.T) {
	ready := []metav1.Condition{{Type: condition.TypeSynced, Status: metav1.ConditionTrue, Reason: "ReconcileSuccess", LastTransitionTime: metav1.Now()}, readyAt(metav1.ConditionTrue, "Available", 0)}
	syncedOnly := ready[:1]
	for _, tc := range []struct {
		name      string
		conds     []metav1.Condition
		opts      tools.UpdateOptions
		wantNull  bool
		wantValue string
	}{
		{"Ready written, no digest: null", ready, tools.UpdateOptions{WritesReady: true}, true, ""},
		{"Ready written with a digest: the digest", ready, tools.UpdateOptions{WritesReady: true, ObservedAnnotationsDigest: "sha256:d"}, false, "sha256:d"},
		{"Ready stored but not written by this pass: untouched", ready, tools.UpdateOptions{}, false, ""},
		{"no Ready in the conditions, digest offered: untouched", syncedOnly, tools.UpdateOptions{ObservedAnnotationsDigest: "sha256:d"}, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGenFixture(t, "body-"+shortName(tc.name), 1, 0, tc.conds, judgedAnns(), &fakeExternalClient{})
			tc.opts.Pluralizer, tc.opts.DynamicClient = f.ctrl.pluralizer, f.ctrl.dynamicClient
			_, err := tools.PatchStatusConditions(context.TODO(), f.get(), tc.opts)
			require.NoError(t, err)
			ps := f.rec.all()
			require.Len(t, ps, 1, "control: one patch was sent")
			require.Equal(t, tc.wantNull, ps[0].nullDigest())
			v, isStr := ps[0].digest()
			require.Equal(t, tc.wantValue != "", isStr)
			require.Equal(t, tc.wantValue, v)
			if !tc.wantNull && tc.wantValue == "" {
				require.False(t, ps[0].mentionsDigest())
			}
		})
	}
}

// (d) a stamped object, then an error / Synced-only pass whose patch body STILL CONTAINS the stored Ready
// (PatchStatusConditions sends the full conditions array): the stamp is unchanged. Keying the removal on
// "the body contains a Ready" would null a valid stamp on every such pass.
func TestAnnotationsStamp_ErrorPassKeepsTheStampWhileTheBodyCarriesReady(t *testing.T) {
	f := newGenFixture(t, "error-keeps", 1, 0, nil, judgedAnns(), &digestingClient{})
	require.NoError(t, f.observe())
	stamped := tools.StatusObservedAnnotationsDigest(f.get())
	require.NotEmpty(t, stamped, "premise")
	before := len(f.rec.all())

	f.ctrl.externalClient = &fakeExternalClient{UpdateErr: context.DeadlineExceeded}
	require.Error(t, f.ctrl.handleUpdate(context.TODO(), f.ref))
	require.Equal(t, "ReconcileError", conditionOf(t, f.get(), condition.TypeSynced).Reason, "premise: an error pass ran")
	writes := f.rec.all()[before:]
	require.NotEmpty(t, writes)
	for _, w := range writes {
		require.True(t, w.hasReady(), "premise: the body re-sends the stored Ready")
		require.False(t, w.mentionsDigest())
	}
	require.Equal(t, stamped, tools.StatusObservedAnnotationsDigest(f.get()))
}
