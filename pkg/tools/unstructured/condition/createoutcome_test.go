package condition

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// #140: the two escalation reasons are Ready=False, carry the message, and are distinct from each
// other and from CreateOutcomeUnknown (a consumer rolls each up on its own).
func TestCreateOutcomeEscalationConditions(t *testing.T) {
	u := CreateOutcomeUnresolved("m1")
	d := DeletionWaitsOnCreateOutcome("m2")
	require.Equal(t, "CreateOutcomeUnresolved", u.Reason)
	require.Equal(t, "DeletionWaitsOnCreateOutcome", d.Reason)
	for _, c := range []metav1.Condition{u, d} {
		require.Equal(t, TypeReady, c.Type)
		require.Equal(t, metav1.ConditionFalse, c.Status)
		require.False(t, c.LastTransitionTime.IsZero())
	}
	require.Equal(t, "m1", u.Message)
	require.Equal(t, "m2", d.Message)
	require.NotEqual(t, ReasonCreateOutcomeUnknown, ReasonCreateOutcomeUnresolved)
	require.NotEqual(t, ReasonCreateOutcomeUnknown, ReasonCreateOutcomeUnanswerable)
	require.NotEqual(t, ReasonCreateOutcomeUnresolved, ReasonCreateOutcomeUnanswerable)
	u2 := CreateOutcomeUnanswerable("m3")
	require.Equal(t, "CreateOutcomeUnanswerable", u2.Reason)
	require.Equal(t, TypeReady, u2.Type)
	require.Equal(t, metav1.ConditionFalse, u2.Status)
	require.NotEqual(t, ReasonCreateOutcomeUnresolved, ReasonDeletionWaitsOnCreateOutcome)
}
