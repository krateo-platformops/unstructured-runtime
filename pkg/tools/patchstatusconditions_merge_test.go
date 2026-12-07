package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
)

// unstructured-runtime#174: PatchStatusConditions merges ONLY the condition types the caller names
// onto the status.conditions stored NOW, with the resourceVersion of that read as a precondition.

func cond(typ, status, reason string) map[string]any {
	return map[string]any{
		"type": typ, "status": status, "reason": reason, "message": "",
		"lastTransitionTime": "2026-11-01T10:00:00Z",
	}
}

func condsOf(t *testing.T, client *fake.FakeDynamicClient) map[string]string {
	t.Helper()
	live, err := client.Resource(cmGVR).Namespace("default").Get(context.Background(), "test-cm", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the object back: %v", err)
	}
	raw, _, _ := unstructured.NestedSlice(live.Object, "status", "conditions")
	out := map[string]string{}
	for _, c := range raw {
		m := c.(map[string]any)
		out[m["type"].(string)] = m["reason"].(string)
	}
	return out
}

func opts174(client *fake.FakeDynamicClient, types ...string) UpdateOptions {
	return UpdateOptions{Pluralizer: &mockPluralizer{gvr: cmGVR}, DynamicClient: client, ConditionTypes: types}
}

// The caller's object is stale for Ready (read before a handler wrote it) and does not know the
// handler's own type at all. Only Synced is the caller's.
func TestPatchStatusConditions_NamedTypesMergeOntoLive(t *testing.T) {
	live := cmWithStatus("5", map[string]any{"conditions": []any{
		cond("Ready", "True", "HandlerReady"),
		cond("Synced", "True", "OldSynced"),
		cond("HandlerOwned", "True", "Written"),
	}})
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	el := cmWithStatus("1", map[string]any{"conditions": []any{
		cond("Ready", "False", "StaleReady"),
		cond("Synced", "False", "ReconcileError"),
	}})

	if _, err := PatchStatusConditions(context.Background(), el, opts174(client, "Synced")); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := condsOf(t, client)
	if got["Synced"] != "ReconcileError" {
		t.Errorf("the named type must be written, Synced reason = %q", got["Synced"])
	}
	if got["Ready"] != "HandlerReady" {
		t.Errorf("a type the caller did not name must keep the live value (handler's), Ready reason = %q", got["Ready"])
	}
	if got["HandlerOwned"] != "Written" {
		t.Errorf("a type unknown to the caller must survive, got %v", got)
	}
}

// A named type that `el` does not carry is not written, and nothing is sent when none is.
func TestPatchStatusConditions_NamedTypeAbsentFromElIsNotWritten(t *testing.T) {
	live := cmWithStatus("5", map[string]any{"conditions": []any{cond("Ready", "True", "HandlerReady")}})
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	patches := 0
	client.PrependReactor("patch", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		return false, nil, nil
	})
	el := cmWithStatus("1", map[string]any{"conditions": []any{cond("Ready", "False", "StaleReady")}})

	if _, err := PatchStatusConditions(context.Background(), el, opts174(client, "Synced")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if patches != 0 {
		t.Errorf("no named type is in el, so nothing may be sent; got %d patches", patches)
	}
	if got := condsOf(t, client); got["Ready"] != "HandlerReady" {
		t.Errorf("live Ready must be untouched, got %v", got)
	}
}

// The patch carries the resourceVersion of the read it merged onto.
func TestPatchStatusConditions_PatchCarriesTheFreshResourceVersion(t *testing.T) {
	live := cmWithStatus("7", map[string]any{"conditions": []any{cond("Synced", "True", "Old")}})
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	var rvs []string
	client.PrependReactor("patch", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		var body struct {
			Metadata struct {
				ResourceVersion string `json:"resourceVersion"`
			} `json:"metadata"`
		}
		_ = json.Unmarshal(a.(k8stesting.PatchAction).GetPatch(), &body)
		rvs = append(rvs, body.Metadata.ResourceVersion)
		return false, nil, nil
	})
	el := cmWithStatus("1", map[string]any{"conditions": []any{cond("Synced", "False", "New")}})
	if _, err := PatchStatusConditions(context.Background(), el, opts174(client, "Synced")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if len(rvs) != 1 || rvs[0] != "7" {
		t.Errorf("the patch must carry the live resourceVersion 7 (not el's 1), got %v", rvs)
	}
}

// A Conflict re-reads the stored array and re-merges the caller's types onto it: a write that landed
// between the first read and the conflict survives the retry.
func TestPatchStatusConditions_ConflictRereadsAndRemerges(t *testing.T) {
	live := cmWithStatus("5", map[string]any{"conditions": []any{cond("Synced", "True", "Old")}})
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	patches, gets := 0, 0
	client.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		return false, nil, nil
	})
	client.PrependReactor("patch", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		if patches == 1 {
			// Another writer lands now, and this write is rejected for it. The tracker is used
			// directly: a client call from inside a reactor would deadlock on the fake's lock.
			concurrent := cmWithStatus("6", map[string]any{"conditions": []any{
				cond("Synced", "True", "Old"), cond("HandlerOwned", "True", "Written"),
			}})
			if err := client.Tracker().Update(cmGVR, concurrent, "default"); err != nil {
				t.Errorf("injecting the concurrent write: %v", err)
			}
			return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), "test-cm", errors.New("rv"))
		}
		return false, nil, nil
	})
	el := cmWithStatus("1", map[string]any{"conditions": []any{cond("Synced", "False", "New")}})

	if _, err := PatchStatusConditions(context.Background(), el, opts174(client, "Synced")); err != nil {
		t.Fatalf("a single conflict must be retried, not returned: %v", err)
	}
	if patches != 2 || gets < 2 {
		t.Errorf("calibration: want 2 patches and a re-read per attempt, got patches=%d gets=%d", patches, gets)
	}
	got := condsOf(t, client)
	if got["HandlerOwned"] != "Written" {
		t.Errorf("the write that raced ours must survive the retry, got %v", got)
	}
	if got["Synced"] != "New" {
		t.Errorf("the caller's type must land after the retry, got %v", got)
	}
}

// Conflicts that never clear are bounded, returned as ErrStatusConflict, and never turned into a
// write without the precondition.
func TestPatchStatusConditions_ConflictRetriesAreBoundedAndNeverBlind(t *testing.T) {
	live := cmWithStatus("5", map[string]any{"conditions": []any{cond("Synced", "True", "Old")}})
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	var withRV, withoutRV int
	client.PrependReactor("patch", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		var body struct {
			Metadata struct {
				ResourceVersion string `json:"resourceVersion"`
			} `json:"metadata"`
		}
		_ = json.Unmarshal(a.(k8stesting.PatchAction).GetPatch(), &body)
		if body.Metadata.ResourceVersion != "" {
			withRV++
		} else {
			withoutRV++
		}
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), "test-cm", errors.New("rv"))
	})
	el := cmWithStatus("1", map[string]any{"conditions": []any{cond("Synced", "False", "New")}})

	_, err := PatchStatusConditions(context.Background(), el, opts174(client, "Synced"))
	if !errors.Is(err, ErrStatusConflict) || !apierrors.IsConflict(err) {
		t.Fatalf("want ErrStatusConflict wrapping the Conflict, got %v", err)
	}
	if withRV != maxStatusConflictRetries+1 || withoutRV != 0 {
		t.Errorf("want %d attempts all carrying the resourceVersion, got with=%d without=%d", maxStatusConflictRetries+1, withRV, withoutRV)
	}
	if got := condsOf(t, client); got["Synced"] != "Old" {
		t.Errorf("a refused write must leave the stored conditions alone, got %v", got)
	}
}
