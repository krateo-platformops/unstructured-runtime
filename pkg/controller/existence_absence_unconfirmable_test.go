package controller

import (
	"errors"
	"fmt"
	"testing"
	"time"

	ctrlevent "github.com/krateo-platformops/unstructured-runtime/pkg/controller/event"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// #153: an existence check that declares its no-match unconfirmable reports CreateOutcomeUnresolved
// on the FIRST pass, not after Options.CreateOutcomeUnresolvedAfter. Every other class is a control.

const noMatchCause = "findby listed successfully but no item matched"

func TestAbsenceUnconfirmable_Wrapper(t *testing.T) {
	base := errors.New(noMatchCause)
	w := ExistenceAbsenceUnconfirmable(base)
	require.True(t, IsExistenceAbsenceUnconfirmable(w))
	require.ErrorIs(t, w, base)
	require.Equal(t, noMatchCause, w.Error())
	require.True(t, IsExistenceAbsenceUnconfirmable(fmt.Errorf("wrapped: %w", w)))
	require.False(t, IsExistenceAbsenceUnconfirmable(base))
	require.False(t, IsExistenceAbsenceUnconfirmable(ExistenceUndetermined(base)))
	require.False(t, IsExistenceAbsenceUnconfirmable(ExistenceUnanswerable(base)))
	require.Nil(t, ExistenceAbsenceUnconfirmable(nil))
	// Recognition is by sentinel, never by message text.
	require.False(t, IsExistenceAbsenceUnconfirmable(errors.New(ErrExistenceAbsenceUnconfirmable.Error())))
}

func TestAbsenceUnconfirmable_FirstPassIsUnresolved(t *testing.T) {
	ec := &escExistsClient{fn: alwaysErr(ExistenceAbsenceUnconfirmable(errors.New(noMatchCause)))}
	h := newEscH(t, ec, 0, nil)
	evt := h.seed("o", beforeBound) // 5m old: well under the 15m bound
	_ = h.pass(evt)

	c := h.ready("o", condition.ReasonCreateOutcomeUnresolved)
	require.NotNil(t, c, "Ready must be False/CreateOutcomeUnresolved on the first pass, got %q", h.readyReason("o"))
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Contains(t, c.Message, "5m ago", "the marker's age")
	require.Contains(t, c.Message, h.get("o").GetAnnotations()[meta.AnnotationKeyExternalCreatePending])
	require.Contains(t, c.Message, "no existence check since has determined")
	requireWaysOut(t, c.Message)
	require.Contains(t, c.Message, noMatchCause)

	// The message is the one the bound produces, byte for byte (same builder, same age).
	want, _ := createOutcomeMessages(msgCreateOutcomeUnresolved, meta.GetExternalCreatePending(h.get("o")), time.Since(meta.GetExternalCreatePending(h.get("o"))), noMatchCause)
	require.Equal(t, want, c.Message)

	require.True(t, meta.ExternalCreateIncomplete(h.get("o")), "the marker is untouched")
	require.True(t, h.hasFinalizer("o"))
	for i := 0; i < 3; i++ {
		_ = h.pass(evt)
	}
	require.Len(t, h.events(reasonCreateOutcomeUnresolved), 1, "one Warning per transition")
	require.Len(t, h.lg.infoNamed(logCreateOutcomeEscalated), 1)
	require.Zero(t, ec.created, "no create is dispatched")
}

func TestAbsenceUnconfirmable_ControlsAreUnchanged(t *testing.T) {
	// Unmarked, young: CreateOutcomeUnknown with the errCreateIncomplete needle.
	t.Run("unmarked young stays CreateOutcomeUnknown", func(t *testing.T) {
		ec := &escExistsClient{fn: alwaysErr(errors.New(noMatchCause))}
		h := newEscH(t, ec, 0, nil)
		evt := h.seed("o", beforeBound)
		_ = h.pass(evt)
		c := h.ready("o", condition.ReasonCreateOutcomeUnknown)
		require.NotNil(t, c, "got %q", h.readyReason("o"))
		require.Contains(t, c.Message, "clearing by itself")
		require.Contains(t, c.Message, errCreateIncomplete)
		require.Empty(t, h.events(reasonCreateOutcomeUnresolved))
		require.Zero(t, ec.created)
	})
	t.Run("undetermined young stays transient", func(t *testing.T) {
		ec := &escExistsClient{fn: alwaysErr(ExistenceUndetermined(errors.New(noMatchCause)))}
		h := newEscH(t, ec, 0, nil)
		evt := h.seed("o", beforeBound)
		_ = h.pass(evt)
		require.NotNil(t, h.ready("o", condition.ReasonCreating), "got %q", h.readyReason("o"))
		require.Empty(t, h.events(reasonCreateOutcomeUnresolved))
		require.Zero(t, ec.created)
	})
	t.Run("unanswerable stays CreateOutcomeUnanswerable", func(t *testing.T) {
		ec := &escExistsClient{fn: alwaysErr(ExistenceUnanswerable(errors.New(noMatchCause)))}
		h := newEscH(t, ec, 0, nil)
		evt := h.seed("o", beforeBound)
		_ = h.pass(evt)
		require.NotNil(t, h.ready("o", condition.ReasonCreateOutcomeUnanswerable), "got %q", h.readyReason("o"))
		require.Empty(t, h.events(reasonCreateOutcomeUnresolved))
		require.Zero(t, ec.created)
	})
	t.Run("unmarked past the bound still escalates", func(t *testing.T) {
		ec := &escExistsClient{fn: alwaysErr(errors.New(noMatchCause))}
		h := newEscH(t, ec, 0, nil)
		evt := h.seed("o", pastBound)
		_ = h.pass(evt)
		require.NotNil(t, h.ready("o", condition.ReasonCreateOutcomeUnresolved), "got %q", h.readyReason("o"))
		require.Zero(t, ec.created)
	})
}

func TestAbsenceUnconfirmable_DeletingKeepsDeletionWaits(t *testing.T) {
	ec := &escExistsClient{fn: alwaysErr(ExistenceAbsenceUnconfirmable(errors.New(noMatchCause)))}
	h := newEscH(t, ec, 0, nil)
	evt := h.seed("o", time.Minute)
	h.startDelete("o", &evt)
	for i := 0; i < 2; i++ {
		_ = h.pass(evt)
	}
	require.NotNil(t, h.ready("o", condition.ReasonDeletionWaitsOnCreateOutcome), "got %q", h.readyReason("o"))
	require.Nil(t, h.ready("o", condition.ReasonCreateOutcomeUnresolved))
	require.True(t, h.hasFinalizer("o"), "never release")
	require.Zero(t, ec.deleted)
	require.Zero(t, ec.created)
	require.Len(t, h.events(reasonDeletionWaitsOnCreateOutcome), 1)
	require.Empty(t, h.events(reasonCreateOutcomeUnresolved))
}

func TestAbsenceUnconfirmable_LaterYesClears(t *testing.T) {
	answered := false
	ec := &escExistsClient{}
	ec.fn = func(string) (bool, error) {
		if !answered {
			return false, ExistenceAbsenceUnconfirmable(errors.New(noMatchCause))
		}
		return true, nil
	}
	h := newEscH(t, ec, 0, nil)
	evt := h.seed("o", beforeBound)
	_ = h.pass(evt)
	require.NotNil(t, h.ready("o", condition.ReasonCreateOutcomeUnresolved), "premise, got %q", h.readyReason("o"))

	answered = true
	evt.EventType = ctrlevent.Observe
	_ = h.pass(evt)
	require.Nil(t, h.ready("o", condition.ReasonCreateOutcomeUnresolved), "a YES answer clears the state")
	require.False(t, meta.GetExternalCreateSucceeded(h.get("o")).IsZero(), "an exists answer records the create")
	require.Zero(t, ec.created, "no create on any of these passes")
}
