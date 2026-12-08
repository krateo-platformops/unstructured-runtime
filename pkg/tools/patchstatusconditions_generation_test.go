package tools

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
)

// unstructured-runtime#184: a status write is retried only onto the generation it judged.

func atGeneration(o *unstructured.Unstructured, gen int64, observed int64) *unstructured.Unstructured {
	o.SetGeneration(gen)
	if observed > 0 {
		_ = unstructured.SetNestedField(o.Object, observed, "status", "observedGeneration")
	}
	return o
}

// conflictOnceThen injects `concurrent` into the tracker on the first patch and rejects it with a
// 409. It returns the number of patch attempts seen.
func conflictOnceThen(client *fake.FakeDynamicClient, t *testing.T, concurrent *unstructured.Unstructured) *int {
	patches := 0
	client.PrependReactor("patch", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		if patches == 1 {
			if err := client.Tracker().Update(cmGVR, concurrent, "default"); err != nil {
				t.Errorf("injecting the concurrent write: %v", err)
			}
			return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), "test-cm", errors.New("rv"))
		}
		return false, nil, nil
	})
	return &patches
}

func readyEl(gen int64, reason string) *unstructured.Unstructured {
	return atGeneration(cmWithStatus("1", map[string]any{"conditions": []any{cond("Ready", "True", reason)}}), gen, 0)
}

// (a) the re-read shows the same generation: the retry writes.
func TestPatchStatusConditions_RetryWritesOnSameGeneration(t *testing.T) {
	live := atGeneration(cmWithStatus("5", map[string]any{"conditions": []any{cond("Ready", "True", "Old")}}), 3, 2)
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	concurrent := atGeneration(cmWithStatus("6", map[string]any{"conditions": []any{
		cond("Ready", "True", "Old"), cond("HandlerOwned", "True", "Written")}}), 3, 2)
	patches := conflictOnceThen(client, t, concurrent)

	opts := opts174(client, "Ready")
	opts.ObservedGeneration = 3
	if _, err := PatchStatusConditions(context.Background(), readyEl(3, "Judged3"), opts); err != nil {
		t.Fatalf("a conflict at an unchanged generation must be retried: %v", err)
	}
	if *patches != 2 {
		t.Fatalf("calibration: want 2 patch attempts, got %d", *patches)
	}
	if got := condsOf(t, client); got["Ready"] != "Judged3" || got["HandlerOwned"] != "Written" {
		t.Errorf("the retry must write Ready and keep the concurrent write, got %v", got)
	}
}

// (b) the re-read shows generation N+1 with a newer Ready and observedGeneration N+1: no write.
func TestPatchStatusConditions_RetryRefusedWhenGenerationMoved(t *testing.T) {
	live := atGeneration(cmWithStatus("5", map[string]any{"conditions": []any{cond("Ready", "True", "Old")}}), 3, 2)
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	newer := atGeneration(cmWithStatus("6", map[string]any{"conditions": []any{cond("Ready", "True", "Judged4")}}), 4, 4)
	patches := conflictOnceThen(client, t, newer)

	opts := opts174(client, "Ready")
	opts.ObservedGeneration = 3
	_, err := PatchStatusConditions(context.Background(), readyEl(3, "Judged3"), opts)
	if !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("want ErrStatusConflict, got %v", err)
	}
	if *patches != 1 {
		t.Errorf("the retry must not write: want 1 patch attempt, got %d", *patches)
	}
	if got := condsOf(t, client); got["Ready"] != "Judged4" {
		t.Errorf("the newer pass's Ready must survive, got %v", got)
	}
}

// (c) the FIRST attempt already sees N+1: refused without a single patch.
func TestPatchStatusConditions_FirstAttemptRefusedWhenGenerationMoved(t *testing.T) {
	live := atGeneration(cmWithStatus("5", map[string]any{"conditions": []any{cond("Ready", "True", "Judged4")}}), 4, 4)
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	patches := 0
	client.PrependReactor("patch", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		return false, nil, nil
	})
	opts := opts174(client, "Ready")
	opts.ObservedGeneration = 3
	_, err := PatchStatusConditions(context.Background(), readyEl(3, "Judged3"), opts)
	if !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("want ErrStatusConflict, got %v", err)
	}
	if patches != 0 {
		t.Errorf("no patch may be sent, got %d", patches)
	}
	if got := condsOf(t, client); got["Ready"] != "Judged4" {
		t.Errorf("stored Ready must be untouched, got %v", got)
	}
}

// The generation moved but no newer pass has stamped yet (observedGeneration is still behind): the
// generation test alone must refuse, on the retry and on the first attempt. Without it the stamp
// bound masks the generation test in the cases above.
func TestPatchStatusConditions_RefusedWhenGenerationMovedBeforeAnyStamp(t *testing.T) {
	t.Run("retry", func(t *testing.T) {
		live := atGeneration(cmWithStatus("5", map[string]any{"conditions": []any{cond("Ready", "True", "Old")}}), 3, 2)
		client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
		moved := atGeneration(cmWithStatus("6", map[string]any{"conditions": []any{cond("Ready", "True", "Old")}}), 4, 2)
		patches := conflictOnceThen(client, t, moved)
		opts := opts174(client, "Ready")
		opts.ObservedGeneration = 3
		_, err := PatchStatusConditions(context.Background(), readyEl(3, "Judged3"), opts)
		if !errors.Is(err, ErrStatusConflict) || *patches != 1 {
			t.Fatalf("want ErrStatusConflict after 1 patch, got err=%v patches=%d", err, *patches)
		}
		if got := condsOf(t, client); got["Ready"] != "Old" {
			t.Errorf("nothing may be written, got %v", got)
		}
	})
	t.Run("first attempt", func(t *testing.T) {
		live := atGeneration(cmWithStatus("5", map[string]any{"conditions": []any{cond("Ready", "True", "Old")}}), 4, 2)
		client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
		patches := 0
		client.PrependReactor("patch", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			patches++
			return false, nil, nil
		})
		opts := opts174(client, "Ready")
		opts.ObservedGeneration = 3
		_, err := PatchStatusConditions(context.Background(), readyEl(3, "Judged3"), opts)
		if !errors.Is(err, ErrStatusConflict) || patches != 0 {
			t.Fatalf("want ErrStatusConflict with no patch, got err=%v patches=%d", err, patches)
		}
	})
}

// Same generation but a stored stamp beyond it (an invariant an apiserver never produces, so a
// newer judgement must have landed): refused.
func TestPatchStatusConditions_RefusedWhenStoredStampIsAhead(t *testing.T) {
	live := atGeneration(cmWithStatus("5", map[string]any{"conditions": []any{cond("Ready", "True", "Newer")}}), 4, 5)
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	opts := opts174(client, "Ready")
	opts.ObservedGeneration = 4
	_, err := PatchStatusConditions(context.Background(), readyEl(4, "Older"), opts)
	if !errors.Is(err, ErrStatusConflict) {
		t.Fatalf("want ErrStatusConflict, got %v", err)
	}
}
