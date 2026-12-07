package controller

// unstructured-runtime#174. A handler's own status.conditions write during a pass must survive the
// runtime's later status write of the same pass. Each case below drives processItem through ONE of the
// issue's sites with a handler that, mid-pass (after the pass read the object and before the runtime
// writes), stores a condition of its own type and changes Ready. The runtime then writes the
// conditions it set; what it did not set must be what the handler left.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	handlerOwnedType   = "HandlerOwned"
	handlerOwnedReason = "WrittenByTheHandler"
	handlerReadyReason = "HandlerReady"
)

// clobberClient is a handler with a hook at every point of a pass where the issue's sites have an `el`
// that predates it.
type clobberClient struct {
	fakeExternalClient
	declaredErr error
	key         string

	onDeclared, onKey, onObserve, onDelete func()
}

func (c *clobberClient) Observe(ctx context.Context, mg *unstructured.Unstructured) (ExternalObservation, error) {
	if c.onObserve != nil {
		c.onObserve()
	}
	return c.fakeExternalClient.Observe(ctx, mg)
}

func (c *clobberClient) Delete(ctx context.Context, mg *unstructured.Unstructured) error {
	if c.onDelete != nil {
		c.onDelete()
	}
	return c.fakeExternalClient.Delete(ctx, mg)
}

func (c *clobberClient) DeclaredVerbs(context.Context, *unstructured.Unstructured) ([]managementpolicy.Verb, error) {
	if c.onDeclared != nil {
		c.onDeclared()
	}
	return nil, c.declaredErr
}

func (c *clobberClient) RateLimitKey(*unstructured.Unstructured) (string, error) {
	if c.onKey != nil {
		c.onKey()
	}
	return c.key, nil
}

// handlerWrites is the handler's own status write: its own condition type, and a Ready of its own.
func handlerWrites(f *genFixture) {
	f.t.Helper()
	u := f.get()
	now := metav1.Now()
	require.NoError(f.t, setConditions(u,
		metav1.Condition{Type: condition.TypeReady, Status: metav1.ConditionTrue, Reason: handlerReadyReason, LastTransitionTime: now},
		metav1.Condition{Type: handlerOwnedType, Status: metav1.ConditionTrue, Reason: handlerOwnedReason, LastTransitionTime: now},
	))
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).UpdateStatus(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(f.t, err)
}

// clobberFixture seeds an object whose stored Ready is stale (what the pass reads), with the handler
// hooks wired to handlerWrites through the hook chosen by wire.
func clobberFixture(t *testing.T, name string, cli *clobberClient, wire func(*clobberClient, func())) *genFixture {
	t.Helper()
	var f *genFixture
	wire(cli, func() { handlerWrites(f) })
	f = newGenFixture(t, name, 1, 0, []metav1.Condition{
		{Type: condition.TypeReady, Status: metav1.ConditionFalse, Reason: "StaleReady", LastTransitionTime: metav1.Now()},
	}, nil, cli)
	return f
}

func markPending(f *genFixture, age time.Duration) {
	f.t.Helper()
	u := f.get()
	meta.SetExternalCreatePending(u, time.Now().Add(-age))
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(f.t, err)
}

func requireHandlerOwnedSurvives(t *testing.T, f *genFixture) {
	t.Helper()
	got := conditionOf(t, f.get(), handlerOwnedType)
	require.NotNil(t, got, "the handler's own condition was wiped by the runtime's status write (#174)")
	require.Equal(t, handlerOwnedReason, got.Reason)
}

func requireHandlerReadySurvives(t *testing.T, f *genFixture) {
	t.Helper()
	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.NotNil(t, ready, "Ready was wiped")
	require.Equal(t, handlerReadyReason, ready.Reason,
		"a Ready this pass did not set must be the handler's, not the stale copy the pass read (#174)")
}

// SITE: the declared-verbs error write (processItem). The pass sets Synced only.
func TestClobber174_DeclaredVerbsError(t *testing.T) {
	cli := &clobberClient{declaredErr: errors.New("verbs unavailable")}
	f := clobberFixture(t, "clobber-declared", cli, func(c *clobberClient, w func()) { c.onDeclared = w })

	require.Error(t, f.observe())

	require.Equal(t, condition.ReasonReconcileError, conditionOf(t, f.get(), condition.TypeSynced).Reason, "calibration: the write under test ran")
	requireHandlerOwnedSurvives(t, f)
	requireHandlerReadySurvives(t, f)
}

// SITE: the create-recovery writes (processItem), one per existence-check outcome.
func TestClobber174_CreateRecovery(t *testing.T) {
	for _, tc := range []struct {
		name      string
		obsErr    error
		readyWant string
	}{
		{"undetermined (transient)", ExistenceUndetermined(errors.New("transport blip")), condition.ReasonCreating},
		{"unanswerable", ExistenceUnanswerable(errors.New("never answerable")), condition.ReasonCreateOutcomeUnanswerable},
		{"unmarked refusal", errors.New("could not tell"), condition.ReasonCreateOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &clobberClient{fakeExternalClient: fakeExternalClient{ObserveErr: tc.obsErr}}
			f := clobberFixture(t, "clobber-recovery", cli, func(c *clobberClient, w func()) { c.onObserve = w })
			markPending(f, 5*time.Minute) // past the grace period, inside the escalation bound

			_ = f.observe()

			require.Equal(t, tc.readyWant, conditionOf(t, f.get(), condition.TypeReady).Reason, "calibration: the write under test ran")
			requireHandlerOwnedSurvives(t, f)
		})
	}
}

// SITE: the escalation write (createoutcome_escalation.go): the same block, past the bound.
func TestClobber174_Escalation(t *testing.T) {
	cli := &clobberClient{fakeExternalClient: fakeExternalClient{ObserveErr: errors.New("could not tell")}}
	f := clobberFixture(t, "clobber-escalation", cli, func(c *clobberClient, w func()) { c.onObserve = w })
	markPending(f, time.Hour)

	_ = f.observe()

	require.Equal(t, condition.ReasonCreateOutcomeUnresolved, conditionOf(t, f.get(), condition.TypeReady).Reason, "calibration: the escalation write ran")
	requireHandlerOwnedSurvives(t, f)
}

// SITE: deferPass. The pass sets Synced only; the handler's RateLimitKey ran before the write.
func TestClobber174_DeferPass(t *testing.T) {
	cli := &clobberClient{key: "k.example.com"}
	f := clobberFixture(t, "clobber-defer", cli, func(c *clobberClient, w func()) { c.onKey = w })
	f.ctrl.governor = throttled("k.example.com")

	require.Error(t, f.observe())

	require.Equal(t, condition.ReasonReconcileDeferred, conditionOf(t, f.get(), condition.TypeSynced).Reason, "calibration: the deferral was written")
	requireHandlerOwnedSurvives(t, f)
	requireHandlerReadySurvives(t, f)
}

// SITE: the failed-delete write (handleDelete): `el` was fetched before externalClient.Delete.
func TestClobber174_FailedDelete(t *testing.T) {
	cli := &clobberClient{fakeExternalClient: fakeExternalClient{ObserveExists: true, ObserveUpToDate: true, DeleteErr: errors.New("vendor said no")}}
	f := clobberFixture(t, "clobber-delete", cli, func(c *clobberClient, w func()) { c.onDelete = w })
	u := f.get()
	u.SetFinalizers([]string{finalizerName, "test.krateo.io/hold"})
	now := metav1.Now()
	u.SetDeletionTimestamp(&now)
	_, err := f.opts.Client.Resource(f.opts.GVR).Namespace(f.opts.Namespace).Update(context.TODO(), u, metav1.UpdateOptions{})
	require.NoError(t, err)

	require.Error(t, f.ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: ctrlevent.Delete, ObjectRef: f.ref}))

	require.Equal(t, condition.ReasonDeleting, conditionOf(t, f.get(), condition.TypeReady).Reason, "calibration: the failed-delete write ran")
	requireHandlerOwnedSurvives(t, f)
}
