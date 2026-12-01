package controller

import (
	"errors"
	"testing"

	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// A kind whose management decision does not allow Delete never makes a deletion wait: the verb gate
// releases the finalizer before the create outcome is looked at and keeps the external resource. So the
// create-pending messages must not say deletion waits for it. Messages only; behaviour is untouched.

const (
	releasesAndKeeps = "deleting this object releases it immediately and keeps the external resource"
	deletionWaits    = "deletion both wait"
)

func noDelete(u *unstructured.Unstructured) {
	ann := u.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[meta.AnnotationKeyManagementPolicy] = meta.ManagementPolicyObserveCreateUpdate
	u.SetAnnotations(ann)
}

func readyMessage(t *testing.T, ec *escExistsClient, noDel bool, reason string) string {
	t.Helper()
	h := newEscH(t, ec, 0, nil)
	evt := h.seed("o", beforeBound)
	if noDel {
		h.mutate("o", noDelete)
	}
	_ = h.pass(evt)
	c := h.ready("o", reason)
	require.NotNil(t, c, "Ready reason %q expected, got %q", reason, h.readyReason("o"))
	return c.Message
}

func TestCreateIncompleteMessage_NoDeleteDoesNotSayDeletionWaits(t *testing.T) {
	ec := func() *escExistsClient { return &escExistsClient{fn: alwaysErr(errors.New(noMatchCause))} }

	nd := readyMessage(t, ec(), true, condition.ReasonCreateOutcomeUnknown)
	require.Contains(t, nd, errCreateIncompleteNoDelete)
	require.NotContains(t, nd, deletionWaits)
	require.NotContains(t, nd, "and deletion")
	require.Contains(t, nd, releasesAndKeeps)
	require.Contains(t, nd, "checked again on every resync")

	// Delete allowed: the unchanged text, byte for byte.
	d := readyMessage(t, ec(), false, condition.ReasonCreateOutcomeUnknown)
	require.Contains(t, d, errCreateIncomplete)
	require.Contains(t, d, deletionWaits)
	require.NotContains(t, d, releasesAndKeeps)
}

func TestCreateOutcomeUnresolvedMessage_NoDelete(t *testing.T) {
	ec := func() *escExistsClient {
		return &escExistsClient{fn: alwaysErr(ExistenceAbsenceUnconfirmable(errors.New(noMatchCause)))}
	}
	nd := readyMessage(t, ec(), true, condition.ReasonCreateOutcomeUnresolved)
	require.NotContains(t, nd, "reconciliation and deletion wait")
	require.Contains(t, nd, releasesAndKeeps)
	require.Contains(t, nd, "Checks continue on every resync")
	requireWaysOut(t, nd)

	d := readyMessage(t, ec(), false, condition.ReasonCreateOutcomeUnresolved)
	require.Contains(t, d, "reconciliation and deletion wait")
	require.NotContains(t, d, releasesAndKeeps)
	requireWaysOut(t, d)
}

func TestCreatePendingUndeterminedMessage_NoDelete(t *testing.T) {
	ec := func() *escExistsClient {
		return &escExistsClient{fn: alwaysErr(ExistenceUndetermined(errors.New(noMatchCause)))}
	}
	for _, noDel := range []bool{true, false} {
		h := newEscH(t, ec(), 0, nil)
		evt := h.seed("o", beforeBound)
		if noDel {
			h.mutate("o", noDelete)
		}
		err := h.pass(evt)
		require.Error(t, err)
		want, other := errCreatePendingUndetermined, errCreatePendingUndeterminedNoDelete
		if noDel {
			want, other = other, want
		}
		require.Contains(t, err.Error(), want)
		require.NotContains(t, err.Error(), other)
	}
	require.Contains(t, errCreatePendingUndeterminedNoDelete, releasesAndKeeps)
	require.NotContains(t, errCreatePendingUndeterminedNoDelete, "and deletion")
}
