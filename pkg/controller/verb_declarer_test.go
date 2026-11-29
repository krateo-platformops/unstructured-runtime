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

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	unstructuredtools "github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// #110 D8, the runtime half: an OPTIONAL VerbDeclarer lets a handler declare its API's verbs, and a
// verb it does not declare reads CreateNotDeclared / UpdateNotDeclared / DeleteNotDeclared.
//
// Every test drives processItem, the controller loop's per-pass entry (the way the existing
// management-policy tests do), so the declared set reaches the decision through the same context the
// real pass uses. Expectations are written out as plain booleans per declared set and never
// recomputed from managementpolicy.For, so the table cannot agree with the code by sharing it.

// declaringClient is a handler that observes as configured per object and declares its verbs, also
// per object. Every verb call is counted, and so is every ask of DeclaredVerbs.
type declaringClient struct {
	recordingExternalClient
	mu sync.Mutex

	// obs and obsErr answer Observe for every object unless obsFor is set.
	obs    ExternalObservation
	obsErr error
	obsFor func(name string) (ExternalObservation, error)

	// declared and declaredErr answer DeclaredVerbs for every object unless declaredFor is set.
	declared    []managementpolicy.Verb
	declaredErr error
	declaredFor func(name string) ([]managementpolicy.Verb, error)

	asked []string
}

func (d *declaringClient) Observe(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	d.mu.Lock()
	d.observed++
	d.mu.Unlock()
	if d.obsFor != nil {
		return d.obsFor(mg.GetName())
	}
	return d.obs, d.obsErr
}

func (d *declaringClient) DeclaredVerbs(ctx context.Context, mg *unstructured.Unstructured) ([]managementpolicy.Verb, error) {
	d.mu.Lock()
	d.asked = append(d.asked, mg.GetName())
	d.mu.Unlock()
	if d.declaredFor != nil {
		return d.declaredFor(mg.GetName())
	}
	return d.declared, d.declaredErr
}

type verbPass struct {
	ctrl *Controller
	opts Options
	rec  *mockEventRecorder
	thr  *mockEventRecorder
}

func newVerbPass(t *testing.T, cli ExternalClient) *verbPass {
	t.Helper()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := createTestOptions()
	rec, thr := &mockEventRecorder{}, &mockEventRecorder{}
	opts.Recorder, opts.ThrottledRecorder = rec, thr
	ctrl, err := New(sid, opts)
	require.NoError(t, err)
	ctrl.externalClient = cli
	return &verbPass{ctrl: ctrl, opts: opts, rec: rec, thr: thr}
}

// seed creates an object carrying our finalizer and the given annotations; with deleting set it is
// mid-deletion and still present, the state the worker sees when a pending delete is dequeued.
func (p *verbPass) seed(t *testing.T, name string, annotations map[string]string, deleting bool) objectref.ObjectRef {
	t.Helper()
	obj := createTestUnstructured(name, p.opts.Namespace)
	obj.SetAnnotations(annotations)
	obj.SetFinalizers([]string{finalizerName})
	created, err := p.opts.Client.Resource(p.opts.GVR).Namespace(p.opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)
	if deleting {
		now := metav1.Now()
		created.SetDeletionTimestamp(&now)
		created, err = p.opts.Client.Resource(p.opts.GVR).Namespace(p.opts.Namespace).Update(context.TODO(), created, metav1.UpdateOptions{})
		require.NoError(t, err)
		require.True(t, meta.WasDeleted(created), "premise: the object carries a deletionTimestamp")
	}
	return objectref.ObjectRef{APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: created.GetName(), Namespace: created.GetNamespace()}
}

func (p *verbPass) get(t *testing.T, ref objectref.ObjectRef) *unstructured.Unstructured {
	t.Helper()
	cur, err := p.opts.Client.Resource(p.opts.GVR).Namespace(p.opts.Namespace).Get(context.TODO(), ref.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return cur
}

func (p *verbPass) run(ref objectref.ObjectRef, et ctrlevent.EventType) error {
	return p.ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: et, ObjectRef: ref})
}

func (p *verbPass) queued(et ctrlevent.EventType, ref objectref.ObjectRef) bool {
	_, ok := p.ctrl.items.Load(ctrlevent.DigestForEvent(ctrlevent.Event{EventType: et, ObjectRef: ref}))
	return ok
}

// events returns every recorded event from both recorders.
func (p *verbPass) events() []string {
	var out []string
	for _, r := range []*mockEventRecorder{p.rec, p.thr} {
		r.mu.Lock()
		for _, e := range r.events {
			out = append(out, fmt.Sprintf("%s/%s: %s", e.Type, e.Reason, e.Message))
		}
		r.mu.Unlock()
	}
	return out
}

func (p *verbPass) hasEvent(reason string) bool {
	for _, e := range p.events() {
		if strings.Contains(e, "/"+reason+":") {
			return true
		}
	}
	return false
}

func readyCondOf(el *unstructured.Unstructured) *metav1.Condition {
	for _, c := range unstructuredtools.GetConditions(el) {
		if c.Type == condition.TypeReady {
			return &c
		}
	}
	return nil
}

func syncedCondOf(el *unstructured.Unstructured) *metav1.Condition {
	for _, c := range unstructuredtools.GetConditions(el) {
		if c.Type == condition.TypeSynced {
			return &c
		}
	}
	return nil
}

var (
	obsAbsent  = ExternalObservation{ResourceExists: false}
	obsDrifted = ExternalObservation{ResourceExists: true, ResourceUpToDate: false}
	obsCurrent = ExternalObservation{ResourceExists: true, ResourceUpToDate: true}

	vObserve = managementpolicy.Observe
	vCreate  = managementpolicy.Create
	vUpdate  = managementpolicy.Update
	vDelete  = managementpolicy.Delete
)

func TestVerbDeclarer_PremiseTypeAssertion(t *testing.T) {
	_, ok := ExternalClient(&declaringClient{}).(VerbDeclarer)
	require.True(t, ok)
	_, ok = ExternalClient(&observingClient{}).(VerbDeclarer)
	require.False(t, ok, "premise: observingClient is a handler that predates the interface")
}

// A handler that does not implement VerbDeclarer behaves exactly as before: nil, all four verbs. The
// Create/Update follow-ups are queued, and neither new reason is written. (The existing management
// policy tests, which use handlers without the interface, are the wider control.)
func TestVerbDeclarer_NonImplementerIsUnchanged(t *testing.T) {
	for _, tc := range []struct {
		name      string
		obs       ExternalObservation
		followUp  ctrlevent.EventType
		wantQueue bool
	}{
		{"absent", obsAbsent, ctrlevent.Create, true},
		{"drifted", obsDrifted, ctrlevent.Update, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &observingClient{obs: tc.obs}
			p := newVerbPass(t, cli)
			ref := p.seed(t, "plain-"+tc.name, nil, false)
			require.NoError(t, p.run(ref, ctrlevent.Observe))
			require.Equal(t, tc.wantQueue, p.queued(tc.followUp, ref))
			if r := readyCondOf(p.get(t, ref)); r != nil {
				require.NotContains(t, []string{managementpolicy.ReasonCreateNotDeclared, managementpolicy.ReasonUpdateNotDeclared}, r.Reason)
			}
		})
	}
}

func TestVerbDeclarer_AbsentAndCreateNotDeclared(t *testing.T) {
	cli := &declaringClient{obs: obsAbsent, declared: []managementpolicy.Verb{vObserve}}
	p := newVerbPass(t, cli)
	ref := p.seed(t, "absent-nocreate", nil, false)
	require.NoError(t, p.run(ref, ctrlevent.Observe))

	got := p.get(t, ref)
	ready := readyCondOf(got)
	require.NotNil(t, ready)
	require.Equal(t, managementpolicy.ReasonCreateNotDeclared, ready.Reason)
	require.Equal(t, "CreateNotDeclared", ready.Reason, "the literal the cdc registry and installer's gates will read")
	require.Equal(t, metav1.ConditionFalse, ready.Status, "verdict failed: only the API's author changes it")
	require.Contains(t, ready.Message, "declares no create verb")
	require.Contains(t, ready.Message, "API's author")
	require.Contains(t, ready.Message, "management-policy cannot", "it says the annotation is not the lever")
	require.NotEqual(t, managementpolicy.ReasonCreateWithheld, ready.Reason)
	synced := syncedCondOf(got)
	require.NotNil(t, synced)
	require.Equal(t, metav1.ConditionTrue, synced.Status)

	require.False(t, p.queued(ctrlevent.Create, ref), "no Create follow-up is queued")
	require.Zero(t, cli.created, "no create called")

	// The same absent object, with create declared: the CONTROL that the zero above is the
	// declaration and not a harness that never queues.
	ctl := &declaringClient{obs: obsAbsent, declared: []managementpolicy.Verb{vObserve, vCreate}}
	pc := newVerbPass(t, ctl)
	refc := pc.seed(t, "absent-create-declared", nil, false)
	require.NoError(t, pc.run(refc, ctrlevent.Observe))
	require.True(t, pc.queued(ctrlevent.Create, refc), "control: a declared create is queued")
}

func TestVerbDeclarer_DriftAndUpdateNotDeclared(t *testing.T) {
	cli := &declaringClient{obs: obsDrifted, declared: []managementpolicy.Verb{vObserve, vCreate}}
	p := newVerbPass(t, cli)
	ref := p.seed(t, "drift-noupdate", nil, false)
	require.NoError(t, p.run(ref, ctrlevent.Observe))

	got := p.get(t, ref)
	ready := readyCondOf(got)
	require.NotNil(t, ready)
	require.Equal(t, managementpolicy.ReasonUpdateNotDeclared, ready.Reason)
	require.Equal(t, "UpdateNotDeclared", ready.Reason)
	require.Equal(t, metav1.ConditionTrue, ready.Status, "the resource exists and works")
	require.Contains(t, ready.Message, "declares no update verb")
	require.Contains(t, ready.Message, "API's author")
	require.Equal(t, metav1.ConditionTrue, syncedCondOf(got).Status)
	require.False(t, p.queued(ctrlevent.Update, ref))
	require.Zero(t, cli.updated, "no update called")

	// A directly dispatched Update (informer, CRUpdated) is gated too: it is dispatched as Observe.
	require.NoError(t, p.run(ref, ctrlevent.Update))
	require.Zero(t, cli.updated, "an Update event does not reach the handler when update is not declared")

	ctl := &declaringClient{obs: obsDrifted, declared: []managementpolicy.Verb{vObserve, vCreate, vUpdate}}
	pc := newVerbPass(t, ctl)
	refc := pc.seed(t, "drift-update-declared", nil, false)
	require.NoError(t, pc.run(refc, ctrlevent.Observe))
	require.True(t, pc.queued(ctrlevent.Update, refc), "control: a declared update is queued")
	require.NoError(t, pc.run(refc, ctrlevent.Update))
	require.Equal(t, 1, ctl.updated, "control: a declared update is called")
}

func TestVerbDeclarer_DirectCreateEventIsGated(t *testing.T) {
	cli := &declaringClient{obs: obsAbsent, declared: []managementpolicy.Verb{vObserve}}
	p := newVerbPass(t, cli)
	ref := p.seed(t, "direct-create", nil, false)
	require.NoError(t, p.run(ref, ctrlevent.Create))
	require.Zero(t, cli.created)
	require.Equal(t, managementpolicy.ReasonCreateNotDeclared, readyCondOf(p.get(t, ref)).Reason)
}

func TestVerbDeclarer_DeleteNotDeclaredKeepsTheExternalResource(t *testing.T) {
	events := func(t *testing.T, declared []managementpolicy.Verb, ann map[string]string) (*declaringClient, *verbPass, objectref.ObjectRef) {
		cli := &declaringClient{obs: obsCurrent, declared: declared}
		p := newVerbPass(t, cli)
		ref := p.seed(t, "deleting", ann, true)
		require.NoError(t, p.run(ref, ctrlevent.Delete))
		return cli, p, ref
	}

	cli, p, ref := events(t, []managementpolicy.Verb{vObserve, vCreate, vUpdate}, nil)
	require.Zero(t, cli.deleted, "Delete is not called: the external resource is kept")
	require.NotContains(t, p.get(t, ref).GetFinalizers(), finalizerName, "the finalizer is released as for orphan")
	require.True(t, p.hasEvent(managementpolicy.EventDeleteNotDeclared), "events: %v", p.events())
	require.True(t, p.hasEvent("DeleteNotDeclared"))
	var found bool
	for _, e := range p.events() {
		if strings.HasPrefix(e, "Warning/DeleteNotDeclared:") {
			found = true
			require.Contains(t, e, "declares no delete verb")
			require.Contains(t, e, "kept")
		}
	}
	require.True(t, found, "a Warning event, with the message")

	// NotDeclared wins over the deletion policy: still the event that names the API as the owner.
	cli, p, _ = events(t, []managementpolicy.Verb{vObserve}, map[string]string{meta.AnnotationKeyDeletionPolicy: "orphan"})
	require.Zero(t, cli.deleted)
	require.True(t, p.hasEvent("DeleteNotDeclared"), "orphan AND not declared: not-declared wins")

	// CONTROLS. Delete declared: the handler's Delete runs, and no DeleteNotDeclared is emitted.
	cli, p, ref = events(t, []managementpolicy.Verb{vObserve, vDelete}, nil)
	require.Equal(t, 1, cli.deleted, "control: a declared delete is called")
	require.False(t, p.hasEvent("DeleteNotDeclared"))
	require.NotContains(t, p.get(t, ref).GetFinalizers(), finalizerName)

	// Declared, but the object says orphan: kept, and NOT reported as not-declared (the annotation
	// is the owner there).
	cli, p, _ = events(t, []managementpolicy.Verb{vObserve, vDelete}, map[string]string{meta.AnnotationKeyDeletionPolicy: "orphan"})
	require.Zero(t, cli.deleted)
	require.False(t, p.hasEvent("DeleteNotDeclared"), "control: an orphan policy over a declared delete is not a NotDeclared")

	// Released once: a second pass over the already released object emits nothing more.
	cli, p, ref = events(t, []managementpolicy.Verb{vObserve}, nil)
	n := len(p.events())
	_ = p.run(ref, ctrlevent.Delete)
	require.Equal(t, n, len(p.events()), "no repeat event once the finalizer is gone")
}

func TestVerbDeclarer_AnnotationAndNotDeclaredTogether(t *testing.T) {
	// The annotation forbids create (observe-delete) AND create is not declared: NotDeclared wins.
	cli := &declaringClient{obs: obsAbsent, declared: []managementpolicy.Verb{vObserve, vDelete}}
	p := newVerbPass(t, cli)
	ref := p.seed(t, "both", map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserveDelete}, false)
	require.NoError(t, p.run(ref, ctrlevent.Observe))
	require.Equal(t, managementpolicy.ReasonCreateNotDeclared, readyCondOf(p.get(t, ref)).Reason)

	// `observe` + absent used to be ExternalResourceAbsentUnderPolicy / ReconcileError. With create
	// not declared the cause is the API's, so the pass reports that instead and does not error.
	cli = &declaringClient{obs: obsAbsent, declared: []managementpolicy.Verb{vObserve}}
	p = newVerbPass(t, cli)
	ref = p.seed(t, "both-observe", map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserve}, false)
	require.NoError(t, p.run(ref, ctrlevent.Observe))
	require.Equal(t, managementpolicy.ReasonCreateNotDeclared, readyCondOf(p.get(t, ref)).Reason)
	require.False(t, p.hasEvent(managementpolicy.EventAbsentUnderPolicy))

	// CONTROL: the annotation alone (create declared) is the by-policy path, never NotDeclared.
	cli = &declaringClient{obs: obsAbsent, declared: []managementpolicy.Verb{vObserve, vCreate, vUpdate, vDelete}}
	p = newVerbPass(t, cli)
	ref = p.seed(t, "policy-only", map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserveDelete}, false)
	require.NoError(t, p.run(ref, ctrlevent.Observe))
	if r := readyCondOf(p.get(t, ref)); r != nil {
		require.NotEqual(t, managementpolicy.ReasonCreateNotDeclared, r.Reason, "control: withheld by policy is not NotDeclared")
	}
	require.False(t, p.queued(ctrlevent.Create, ref), "control: the annotation still withholds create")

	// Drift: the annotation forbids update AND update is not declared.
	cli = &declaringClient{obs: obsDrifted, declared: []managementpolicy.Verb{vObserve}}
	p = newVerbPass(t, cli)
	ref = p.seed(t, "both-update", map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserve}, false)
	require.NoError(t, p.run(ref, ctrlevent.Observe))
	require.Equal(t, managementpolicy.ReasonUpdateNotDeclared, readyCondOf(p.get(t, ref)).Reason)
}

func TestVerbDeclarer_ErrorActsOnNothing(t *testing.T) {
	boom := errors.New("definition not loaded yet")

	for _, tc := range []struct {
		name     string
		obs      ExternalObservation
		deleting bool
		et       ctrlevent.EventType
	}{
		{"absent", obsAbsent, false, ctrlevent.Observe},
		{"drifted", obsDrifted, false, ctrlevent.Observe},
		{"create-event", obsAbsent, false, ctrlevent.Create},
		{"update-event", obsDrifted, false, ctrlevent.Update},
		{"deleting", obsCurrent, true, ctrlevent.Delete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &declaringClient{obs: tc.obs, declaredErr: boom}
			p := newVerbPass(t, cli)
			ref := p.seed(t, "err-"+tc.name, nil, tc.deleting)
			err := p.run(ref, tc.et)
			require.ErrorIs(t, err, boom, "the pass returns the handler's error")
			require.Zero(t, cli.observed, "not even an observe")
			require.Zero(t, cli.created+cli.updated+cli.deleted, "nothing acts")
			cur := p.get(t, ref)
			require.Contains(t, cur.GetFinalizers(), finalizerName, "the finalizer is not released on an undetermined pass")
			s := syncedCondOf(cur)
			require.NotNil(t, s)
			require.Equal(t, condition.ReasonReconcileError, s.Reason)
			require.Contains(t, s.Message, boom.Error())
			require.True(t, p.hasEvent(string(reasonCannotDetermineVerbs)))
			for _, q := range []ctrlevent.EventType{ctrlevent.Create, ctrlevent.Update, ctrlevent.Delete} {
				require.False(t, p.queued(q, ref), "no %s follow-up", q)
			}
		})
	}

	// CONTROL: the same objects, no error, a handler declaring every verb: the passes do act, so the
	// zeros above come from the error and not from a harness that never acts.
	cli := &declaringClient{obs: obsCurrent, declared: []managementpolicy.Verb{vObserve, vCreate, vUpdate, vDelete}}
	p := newVerbPass(t, cli)
	ref := p.seed(t, "err-control", nil, true)
	require.NoError(t, p.run(ref, ctrlevent.Delete))
	require.Equal(t, 1, cli.deleted)
}

// A paused object acts on nothing, so the handler is not asked at all (and an error from it cannot
// matter): the pause short-circuit comes first.
func TestVerbDeclarer_PausedPassDoesNotAsk(t *testing.T) {
	cli := &declaringClient{declaredErr: errors.New("must not be asked")}
	p := newVerbPass(t, cli)
	ref := p.seed(t, "paused", map[string]string{meta.AnnotationKeyReconciliationPaused: "true"}, false)
	require.NoError(t, p.run(ref, ctrlevent.Observe))
	require.Empty(t, cli.asked)
}

// nil is "no verb information" (all four verbs); a non-nil empty set is "declares none".
func TestVerbDeclarer_NilVersusEmpty(t *testing.T) {
	for _, tc := range []struct {
		name       string
		declared   []managementpolicy.Verb
		wantCreate bool // absent: Create follow-up queued, no CreateNotDeclared
		wantUpdate bool
		wantDelete bool
	}{
		{"nil: no verb information, all verbs", nil, true, true, true},
		{"empty non-nil: declares none, every write NotDeclared", []managementpolicy.Verb{}, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// premise: the two inputs really differ along the axis under test
			require.Equal(t, tc.declared == nil, tc.wantCreate)

			cli := &declaringClient{obs: obsAbsent, declared: tc.declared}
			p := newVerbPass(t, cli)
			ref := p.seed(t, "nilempty-create", nil, false)
			require.NoError(t, p.run(ref, ctrlevent.Observe))
			require.Equal(t, tc.wantCreate, p.queued(ctrlevent.Create, ref))
			r := readyCondOf(p.get(t, ref))
			require.Equal(t, !tc.wantCreate, r != nil && r.Reason == managementpolicy.ReasonCreateNotDeclared)

			cli = &declaringClient{obs: obsDrifted, declared: tc.declared}
			p = newVerbPass(t, cli)
			ref = p.seed(t, "nilempty-update", nil, false)
			require.NoError(t, p.run(ref, ctrlevent.Observe))
			require.Equal(t, tc.wantUpdate, p.queued(ctrlevent.Update, ref))
			r = readyCondOf(p.get(t, ref))
			require.Equal(t, !tc.wantUpdate, r != nil && r.Reason == managementpolicy.ReasonUpdateNotDeclared)

			cli = &declaringClient{obs: obsCurrent, declared: tc.declared}
			p = newVerbPass(t, cli)
			ref = p.seed(t, "nilempty-delete", nil, true)
			require.NoError(t, p.run(ref, ctrlevent.Delete))
			require.Equal(t, tc.wantDelete, cli.deleted == 1, "deleted=%d", cli.deleted)
			require.Equal(t, !tc.wantDelete, p.hasEvent("DeleteNotDeclared"))
		})
	}
}

// PER OBJECT: one controller, one handler, four objects whose observation AND declared set both
// differ. Each is decided by its own, and DeclaredVerbs is asked once per object per pass. This
// stands in for the delegated-observe case no fleet exercises (unstructured-runtime#110).
func TestVerbDeclarer_PerObject(t *testing.T) {
	type spec struct {
		obs      ExternalObservation
		declared []managementpolicy.Verb
	}
	specs := map[string]spec{
		"po-absent-nocreate":    {obsAbsent, []managementpolicy.Verb{vObserve}},
		"po-absent-create":      {obsAbsent, []managementpolicy.Verb{vObserve, vCreate}},
		"po-drift-noupdate":     {obsDrifted, []managementpolicy.Verb{vObserve, vCreate}},
		"po-drift-update":       {obsDrifted, []managementpolicy.Verb{vObserve, vUpdate}},
		"po-absent-nil":         {obsAbsent, nil},
		"po-absent-empty":       {obsAbsent, []managementpolicy.Verb{}},
		"po-current-whatever":   {obsCurrent, []managementpolicy.Verb{}},
		"po-drift-create-only":  {obsDrifted, []managementpolicy.Verb{vCreate}},
		"po-absent-create-only": {obsAbsent, []managementpolicy.Verb{vCreate}},
	}
	cli := &declaringClient{
		obsFor: func(name string) (ExternalObservation, error) { return specs[name].obs, nil },
		declaredFor: func(name string) ([]managementpolicy.Verb, error) {
			return specs[name].declared, nil
		},
	}
	p := newVerbPass(t, cli)
	refs := map[string]objectref.ObjectRef{}
	for name := range specs {
		refs[name] = p.seed(t, name, nil, false)
	}
	for name := range specs {
		require.NoError(t, p.run(refs[name], ctrlevent.Observe), name)
	}

	reason := func(name string) string {
		if r := readyCondOf(p.get(t, refs[name])); r != nil {
			return r.Reason
		}
		return ""
	}
	wantReason := map[string]string{
		"po-absent-nocreate":    managementpolicy.ReasonCreateNotDeclared,
		"po-absent-create":      "",
		"po-drift-noupdate":     managementpolicy.ReasonUpdateNotDeclared,
		"po-drift-update":       "",
		"po-absent-nil":         "",
		"po-absent-empty":       managementpolicy.ReasonCreateNotDeclared,
		"po-current-whatever":   "",
		"po-drift-create-only":  managementpolicy.ReasonUpdateNotDeclared,
		"po-absent-create-only": "",
	}
	wantQueued := map[string]ctrlevent.EventType{
		"po-absent-create":      ctrlevent.Create,
		"po-drift-update":       ctrlevent.Update,
		"po-absent-nil":         ctrlevent.Create,
		"po-absent-create-only": ctrlevent.Create,
	}
	for name := range specs {
		require.Equal(t, wantReason[name], reason(name), name)
		for _, et := range []ctrlevent.EventType{ctrlevent.Create, ctrlevent.Update} {
			require.Equal(t, wantQueued[name] == et, p.queued(et, refs[name]), "%s: %s queued", name, et)
		}
	}
	require.Zero(t, cli.created+cli.updated+cli.deleted, "an Observe pass calls no write itself")

	slices.Sort(cli.asked)
	want := make([]string, 0, len(specs))
	for name := range specs {
		want = append(want, name)
	}
	slices.Sort(want)
	require.Equal(t, want, cli.asked, "DeclaredVerbs is asked once per object per pass")
}

// STRUCTURAL. rest-dynamic-controller has two Observe implementations (oasgen-provider at 4540723,
// go/rest-dynamic-controller/internal/controllers): the main Observe (restResources.go) and
// observeViaRestAction (observe_restaction.go, a complete second implementation for objects that set
// observeApiRef). Between them they return these shapes, each reproduced below:
//
//	zero {} + nil                 no get/findby verb reachable, or a createFailedMostRecently object
//	                              (restResources.go ~451, ~478): reads as ABSENT
//	absent, with RecheckAfter     observeViaRestAction's notFound arm (observe_restaction.go:79)
//	exists + current              get/findby matched and compared equal (restResources.go ~396, ~711)
//	exists + current, RecheckAfter  an async create still pending (restResources.go:396, :584)
//	exists + drifted              the comparison disagreed (restResources.go ~976, ~1073)
//	exists + current WITH an error   restResources.go:557: a populated observation beside a non-nil
//	                              error; the runtime must take the error arm and ignore the booleans
//	zero + ReadyAssessed error    restResources.go:520: the handler already wrote Ready
//	zero + plain error            most error returns
//
// RDC does not return ExistenceUndetermined or ExistenceUnanswerable (grep: 0 hits in both files),
// so those markers are outside this table. The declared sets are oasgen's mapping (Diego, #110 D8):
// Observe from any of get/findby/list, Create from create or dispatch, Update from update, Delete from
// delete; nil is a RestDefinition read as "no verb information", empty is one declaring nothing, and
// a kind with only a create or dispatch verb declares Create without any observe verb.
func TestVerbDeclarer_ShapesByDeclaredSets(t *testing.T) {
	readyAssessedErr := ReadyAssessed(errors.New("the handler already wrote Ready"))
	type shape struct {
		name   string
		obs    ExternalObservation
		err    error
		absent bool // reads as absent (and no error)
		drift  bool // reads as exists + drifted (and no error)
	}
	shapes := []shape{
		{"zero+nil", ExternalObservation{}, nil, true, false},
		{"absent+RecheckAfter", ExternalObservation{RecheckAfter: time.Minute}, nil, true, false},
		{"exists+current", obsCurrent, nil, false, false},
		{"exists+current+RecheckAfter", ExternalObservation{ResourceExists: true, ResourceUpToDate: true, RecheckAfter: time.Minute}, nil, false, false},
		{"exists+drifted", obsDrifted, nil, false, true},
		{"exists+current+error", obsCurrent, errors.New("a populated observation beside an error"), false, false},
		{"zero+ReadyAssessed", ExternalObservation{}, readyAssessedErr, false, false},
		{"zero+error", ExternalObservation{}, errors.New("a plain observe failure"), false, false},
	}
	type declaredSet struct {
		name       string
		declared   []managementpolicy.Verb
		hasCreate  bool
		hasUpdate  bool
		wantNilSet bool
	}
	sets := []declaredSet{
		{"nil", nil, true, true, true},
		{"empty", []managementpolicy.Verb{}, false, false, false},
		{"get-only", []managementpolicy.Verb{vObserve}, false, false, false},
		{"get+create", []managementpolicy.Verb{vObserve, vCreate}, true, false, false},
		{"get+update", []managementpolicy.Verb{vObserve, vUpdate}, false, true, false},
		{"get+create+update (no delete)", []managementpolicy.Verb{vObserve, vCreate, vUpdate}, true, true, false},
		{"create-only (dispatch, no observe verb)", []managementpolicy.Verb{vCreate}, true, false, false},
		{"full", []managementpolicy.Verb{vObserve, vCreate, vUpdate, vDelete}, true, true, false},
	}

	for _, ds := range sets {
		for _, sh := range shapes {
			t.Run(ds.name+"/"+sh.name, func(t *testing.T) {
				require.Equal(t, ds.wantNilSet, ds.declared == nil, "premise: only the nil row is nil")
				cli := &declaringClient{obs: sh.obs, obsErr: sh.err, declared: ds.declared}
				p := newVerbPass(t, cli)
				ref := p.seed(t, "shape", nil, false)
				err := p.run(ref, ctrlevent.Observe)

				got := p.get(t, ref)
				r := readyCondOf(got)
				reason := ""
				if r != nil {
					reason = r.Reason
				}
				notDeclared := []string{managementpolicy.ReasonCreateNotDeclared, managementpolicy.ReasonUpdateNotDeclared}

				switch {
				case sh.err != nil:
					require.Error(t, err)
					require.NotContains(t, notDeclared, reason, "an error pass reports no not-declared verdict")
					require.False(t, p.queued(ctrlevent.Create, ref) || p.queued(ctrlevent.Update, ref), "an error pass queues nothing")
				case sh.absent:
					require.NoError(t, err)
					require.Equal(t, ds.hasCreate, p.queued(ctrlevent.Create, ref), "create queued iff declared")
					if ds.hasCreate {
						require.NotContains(t, notDeclared, reason)
					} else {
						require.Equal(t, managementpolicy.ReasonCreateNotDeclared, reason)
					}
					require.False(t, p.queued(ctrlevent.Update, ref))
				case sh.drift:
					require.NoError(t, err)
					require.Equal(t, ds.hasUpdate, p.queued(ctrlevent.Update, ref), "update queued iff declared")
					if ds.hasUpdate {
						require.NotContains(t, notDeclared, reason)
					} else {
						require.Equal(t, managementpolicy.ReasonUpdateNotDeclared, reason)
					}
					require.False(t, p.queued(ctrlevent.Create, ref))
				default: // exists + current: nothing to create or update, so nothing is not-declared
					require.NoError(t, err)
					require.NotContains(t, notDeclared, reason, "nothing to do, nothing to withhold")
					require.False(t, p.queued(ctrlevent.Create, ref) || p.queued(ctrlevent.Update, ref))
				}
				require.Zero(t, cli.created+cli.updated+cli.deleted, "an Observe pass calls no write itself")
				require.Equal(t, []string{"shape"}, cli.asked, "asked exactly once")
			})
		}
	}
}
