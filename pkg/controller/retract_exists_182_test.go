package controller

// unstructured-runtime#182: under an observe-only management policy the runtime writes
// Ready=False/CreateWithheldByPolicy while the resource is absent. Once the resource exists (it was
// created outside Krateo and is observed), the cause "absent AND create withheld" is gone, so the
// stored refusal retracts to Unknown/NotObserved even though the annotation did not change.

import (
	"testing"

	"github.com/krateo-platformops/plumbing/managementpolicy"
	"github.com/krateo-platformops/unstructured-runtime/pkg/meta"
	"github.com/krateo-platformops/unstructured-runtime/pkg/tools/unstructured/condition"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func observeOnly() map[string]string {
	return map[string]string{meta.AnnotationKeyManagementPolicy: "observe-delete"}
}

// Pass 1 (absent) writes the refusal; pass 2 (exists, handler writes no Ready) retracts it.
func TestRetract_CreateWithheldRetractsOnceTheResourceIsObserved(t *testing.T) {
	cli := &verdictClient{obs: ExternalObservation{ResourceExists: false}}
	f := newGenFixture(t, "withheld-exists", 1, 0, nil, observeOnly(), cli)

	require.NoError(t, f.observe())
	// Calibration: pass 1 really wrote the refusal, so the pass-2 assertion is not vacuous.
	first := conditionOf(t, f.get(), condition.TypeReady)
	require.NotNil(t, first)
	require.Equal(t, managementpolicy.ReasonCreateWithheld, first.Reason, "premise: pass 1 wrote CreateWithheldByPolicy")
	require.Equal(t, metav1.ConditionFalse, first.Status)

	cli.obs = ExternalObservation{ResourceExists: true, ResourceUpToDate: true}
	require.NoError(t, f.observe())

	got := f.get()
	ready := conditionOf(t, got, condition.TypeReady)
	require.NotNil(t, ready)
	require.NotEqual(t, managementpolicy.ReasonCreateWithheld, ready.Reason, "the refusal outlived the resource appearing")
	requireNotObservedReady(t, got)
}

// Observe-only and STILL absent: the refusal holds (no retraction while its cause holds).
func TestRetract_CreateWithheldKeptWhileStillAbsentUnderObserveOnly(t *testing.T) {
	cli := &verdictClient{obs: ExternalObservation{ResourceExists: false}}
	f := newGenFixture(t, "withheld-absent", 1, 0, nil, observeOnly(), cli)
	require.NoError(t, f.observe())
	require.Equal(t, managementpolicy.ReasonCreateWithheld, conditionOf(t, f.get(), condition.TypeReady).Reason, "premise")

	require.NoError(t, f.observe())

	ready := conditionOf(t, f.get(), condition.TypeReady)
	require.Equal(t, managementpolicy.ReasonCreateWithheld, ready.Reason)
	require.Equal(t, metav1.ConditionFalse, ready.Status)
}

// The annotation change still retracts, with the resource still absent (create now allowed).
func TestRetract_CreateWithheldStillRetractsOnAnAnnotationChange(t *testing.T) {
	cli := &verdictClient{obs: ExternalObservation{ResourceExists: false}}
	f := newGenFixture(t, "withheld-annotation", 1, 0, nil, observeOnly(), cli)
	require.NoError(t, f.observe())
	require.Equal(t, managementpolicy.ReasonCreateWithheld, conditionOf(t, f.get(), condition.TypeReady).Reason, "premise")

	f.setAnnotations(map[string]string{})
	require.NoError(t, f.observe())

	requireNotObservedReady(t, f.get())
}
