package controller

import (
	"context"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/plumbing/shortid"
	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/controller/objectref"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// #110 D4: an object whose create is withheld by krateo.io/management-policy reports
// Ready=False/CreateWithheldByPolicy, read from the STORED object (not the in-memory one), because
// a Ready on a copy that is never written is the defect this fixes.
func runWithheldPass(t *testing.T, name, policy string, obs ExternalObservation) (stored *unstructured.Unstructured, cli *observingClient, passErr error) {
	t.Helper()
	sid, err := shortid.New(1, shortid.DefaultABC, 2342)
	require.NoError(t, err)
	opts := createTestOptions()
	cli = &observingClient{obs: obs}
	ctrl, err := New(sid, opts)
	require.NoError(t, err)
	ctrl.externalClient = cli

	obj := createTestUnstructured(name, opts.Namespace)
	ann := obj.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[meta.AnnotationKeyManagementPolicy] = policy
	obj.SetAnnotations(ann)
	obj.SetFinalizers([]string{finalizerName})
	created, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
	require.NoError(t, err)

	ref := objectref.ObjectRef{APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: created.GetName(), Namespace: created.GetNamespace()}
	passErr = ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: ref})
	stored, err = opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Get(context.TODO(), name, metav1.GetOptions{})
	require.NoError(t, err)
	return stored, cli, passErr
}

func withheldReadyOf(el *unstructured.Unstructured) *metav1.Condition {
	conds := withheldConditionsOf(el)
	for i := range conds {
		if conds[i].Type == condition.TypeReady {
			return &conds[i]
		}
	}
	return nil
}

func withheldConditionsOf(el *unstructured.Unstructured) []metav1.Condition {
	raw, _, _ := unstructured.NestedSlice(el.Object, "status", "conditions")
	var out []metav1.Condition
	for _, r := range raw {
		m, _ := r.(map[string]any)
		c := metav1.Condition{}
		c.Type, _ = m["type"].(string)
		s, _ := m["status"].(string)
		c.Status = metav1.ConditionStatus(s)
		c.Reason, _ = m["reason"].(string)
		c.Message, _ = m["message"].(string)
		out = append(out, c)
	}
	return out
}

func TestCreateWithheld_ReportsReadyFalse(t *testing.T) {
	absent := ExternalObservation{ResourceExists: false}
	for _, tc := range []struct {
		name, policy string
		wantErr      bool
	}{
		// branch (a): observe-only on an absent resource (the pass errors, Synced=False)
		{"a-observe", meta.ManagementPolicyObserve, true},
		// branch (b): create withheld, the pass succeeds (Synced=True)
		{"b-observe-delete", meta.ManagementPolicyObserveDelete, false},
		{"b-observe-update", "observe,update", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored, cli, err := runWithheldPass(t, tc.name, tc.policy, absent)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Zero(t, cli.created, "nothing is created")
			r := withheldReadyOf(stored)
			require.NotNil(t, r, "the stored object has no Ready condition; conditions=%v", withheldConditionsOf(stored))
			require.Equal(t, metav1.ConditionFalse, r.Status)
			require.Equal(t, managementpolicy.ReasonCreateWithheld, r.Reason)
			require.Contains(t, r.Message, tc.policy, "names the policy value")
			require.True(t, strings.Contains(r.Message, "To allow create"), "says how to allow create: %s", r.Message)
		})
	}
}

// An INVALID policy whose text contains "create" is observe-only because it is invalid, not because it
// disallows create: the Ready message must say so. The reason stays CreateWithheldByPolicy.
func TestCreateWithheld_InvalidPolicyMessage(t *testing.T) {
	stored, _, err := runWithheldPass(t, "invalid-create", "obsrve,create", ExternalObservation{ResourceExists: false})
	require.Error(t, err)
	r := withheldReadyOf(stored)
	require.NotNil(t, r)
	require.Equal(t, metav1.ConditionFalse, r.Status)
	require.Equal(t, managementpolicy.ReasonCreateWithheld, r.Reason)
	require.Contains(t, r.Message, "invalid")
	require.Contains(t, r.Message, "obsrve")
	require.Contains(t, r.Message, "observe-only")
	require.NotContains(t, r.Message, "does not allow create")
}

// CONTROLS: an allowed create still creates, and an existing resource under observe-only (or with a
// withheld update) is not reported as create-withheld.
func TestCreateWithheld_Controls(t *testing.T) {
	t.Run("default/absent: create is queued, no CreateWithheld", func(t *testing.T) {
		stored, _, err := runWithheldPass(t, "c-default", meta.ManagementPolicyDefault, ExternalObservation{ResourceExists: false})
		require.NoError(t, err)
		if r := withheldReadyOf(stored); r != nil {
			require.NotEqual(t, managementpolicy.ReasonCreateWithheld, r.Reason)
		}
	})
	t.Run("observe/exists: unaffected", func(t *testing.T) {
		stored, _, err := runWithheldPass(t, "c-observe-exists", meta.ManagementPolicyObserve, ExternalObservation{ResourceExists: true, ResourceUpToDate: true})
		require.NoError(t, err)
		if r := withheldReadyOf(stored); r != nil {
			require.NotEqual(t, managementpolicy.ReasonCreateWithheld, r.Reason)
		}
	})
	t.Run("observe/drifted: unaffected", func(t *testing.T) {
		stored, _, err := runWithheldPass(t, "c-observe-drifted", meta.ManagementPolicyObserve, ExternalObservation{ResourceExists: true})
		require.NoError(t, err)
		if r := withheldReadyOf(stored); r != nil {
			require.NotEqual(t, managementpolicy.ReasonCreateWithheld, r.Reason)
		}
	})
	t.Run("observe-delete/absent does not stamp observedGeneration", func(t *testing.T) {
		stored, _, err := runWithheldPass(t, "c-og", meta.ManagementPolicyObserveDelete, ExternalObservation{ResourceExists: false})
		require.NoError(t, err)
		_, found, _ := unstructured.NestedFieldNoCopy(stored.Object, "status", "observedGeneration")
		require.False(t, found, "documented: the runtime writes no status.observedGeneration on this pass")
	})
}

// PRECEDENCE: a handler that already wrote Ready=False/CreateWithheldByPolicy keeps its message; a
// handler Ready that contradicts it is replaced.
func TestCreateWithheld_HandlerPrecedence(t *testing.T) {
	run := func(t *testing.T, name string, handler metav1.Condition) *metav1.Condition {
		t.Helper()
		sid, err := shortid.New(1, shortid.DefaultABC, 2342)
		require.NoError(t, err)
		opts := createTestOptions()
		cli := &observingClient{obs: ExternalObservation{ResourceExists: false, Conditions: []metav1.Condition{handler}}}
		ctrl, err := New(sid, opts)
		require.NoError(t, err)
		ctrl.externalClient = cli
		obj := createTestUnstructured(name, opts.Namespace)
		obj.SetAnnotations(map[string]string{meta.AnnotationKeyManagementPolicy: meta.ManagementPolicyObserveDelete})
		obj.SetFinalizers([]string{finalizerName})
		created, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Create(context.TODO(), obj, metav1.CreateOptions{})
		require.NoError(t, err)
		ref := objectref.ObjectRef{APIVersion: created.GetAPIVersion(), Kind: created.GetKind(), Name: name, Namespace: created.GetNamespace()}
		require.NoError(t, ctrl.processItem(context.TODO(), ctrlevent.Event{EventType: ctrlevent.Observe, ObjectRef: ref}))
		stored, err := opts.Client.Resource(opts.GVR).Namespace(opts.Namespace).Get(context.TODO(), name, metav1.GetOptions{})
		require.NoError(t, err)
		return withheldReadyOf(stored)
	}
	t.Run("same reason: the handler's message stays", func(t *testing.T) {
		h := condition.CreateWithheld("handler's own message")
		r := run(t, "p-same", h)
		require.NotNil(t, r)
		require.Equal(t, "handler's own message", r.Message)
		require.Equal(t, managementpolicy.ReasonCreateWithheld, r.Reason)
		require.Equal(t, metav1.ConditionFalse, r.Status)
	})
	t.Run("contradicting Ready: replaced", func(t *testing.T) {
		h := metav1.Condition{Type: condition.TypeReady, Status: metav1.ConditionTrue, Reason: "Available"}
		r := run(t, "p-contra", h)
		require.NotNil(t, r)
		require.Equal(t, metav1.ConditionFalse, r.Status)
		require.Equal(t, managementpolicy.ReasonCreateWithheld, r.Reason)
	})
}
