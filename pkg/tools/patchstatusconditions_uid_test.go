package tools

import (
	"context"
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/scheme"
)

// A verdict about one object is not written to another one that has taken its name, neither at once nor after
// a conflict. An unknown UID refuses nothing.
func TestPatchStatusConditions_OnlyOntoTheSameObject(t *testing.T) {
	for _, tc := range []struct {
		name, el, live, later string
		refused               bool
	}{
		{"the same object", "a", "a", "a", false},
		{"another object", "a", "b", "b", true},
		{"another object after a conflict", "a", "a", "b", true},
		{"the caller's UID is unknown", "", "b", "b", false},
		{"the stored UID is unknown", "a", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := readyEl(3, "Old")
			live.SetUID(types.UID(tc.live))
			later := readyEl(3, "Old")
			later.SetUID(types.UID(tc.later))
			client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
			conflictOnceThen(client, t, later)
			el := readyEl(3, "Judged")
			el.SetUID(types.UID(tc.el))
			_, err := PatchStatusConditions(context.Background(), el, opts174(client, "Ready"))
			if refused := errors.Is(err, ErrStatusConflict); refused != tc.refused || (err != nil) != tc.refused {
				t.Fatalf("refused=%v, want %v: %v", refused, tc.refused, err)
			}
			want := "Judged"
			if tc.refused {
				want = "Old"
			}
			if got := condsOf(t, client)["Ready"]; got != want {
				t.Errorf("stored Ready %s, want %s", got, want)
			}
		})
	}
}
