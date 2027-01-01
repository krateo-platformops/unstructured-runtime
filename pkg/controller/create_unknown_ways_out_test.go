package controller

import (
	"errors"
	"strings"
	"testing"

	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Removing the pending annotation creates at once (money, duplicates), so the texts must also name the
// way out that creates nothing, and the verify step must come before either.
func TestCreateUnknownTextsNameBothWaysAfterVerifying(t *testing.T) {
	orphan := meta.AnnotationKeyDeletionPolicy + ": " + meta.DeletionPolicyOrphan
	remove := "remove the " + meta.AnnotationKeyExternalCreatePending
	for _, tc := range []struct {
		name, text, verify string
		ways               []string
	}{
		{"incomplete", errCreateIncomplete, "first verify at the external system", []string{orphan, remove}},
		{"incomplete, no delete", errCreateIncompleteNoDelete, "first verify at the external system", []string{"not wanted any more, delete it", remove}},
		// In the escalated texts "(b)" carries the verification that both ways after it rest on.
		{"unresolved", msgCreateOutcomeUnresolved, "if you have verified", []string{remove, orphan}},
		{"deleting", msgDeletionWaitsOnCreateOutcome, "if you have verified", []string{remove, orphan}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verified := strings.Index(tc.text, tc.verify)
			require.GreaterOrEqual(t, verified, 0, "no verify step")
			for _, way := range tc.ways {
				require.Greater(t, strings.Index(tc.text, way), verified, "%q is missing or precedes the verify step", way)
			}
		})
	}
}

// The way out the texts name: a deleting object with an unanswered create goes away once it is set to
// orphan, with no Delete call.
func TestDeletingWithUnansweredCreateIsReleasedByOrphan(t *testing.T) {
	ec := &escExistsClient{fn: alwaysErr(errors.New(noMatchCause))}
	h := newEscH(t, ec, 0, nil)
	evt := h.seed("o", pastBound)
	h.startDelete("o", &evt)
	_ = h.pass(evt)
	require.True(t, h.hasFinalizer("o"), "premise: held while the outcome is unanswered")

	h.mutate("o", func(u *unstructured.Unstructured) {
		meta.AddAnnotations(u, map[string]string{meta.AnnotationKeyDeletionPolicy: meta.DeletionPolicyOrphan})
	})
	require.NoError(t, h.pass(evt))
	require.False(t, h.hasFinalizer("o"), "orphan must release it")
	require.Zero(t, ec.deleted, "the handler's Delete must not run")
	require.Zero(t, ec.created)
}
