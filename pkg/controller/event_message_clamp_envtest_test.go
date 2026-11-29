//go:build envtest

package controller

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/kubeutil/event"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	clientevents "k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// #136 against a REAL apiserver, through the recorder consumers use (plumbing's APIRecorder over
// client-go's events.k8s.io/v1 broadcaster). CONTROL, and the measured BEFORE: a 1044-byte Warning
// handed straight to that recorder (what recordEvent did before the clamp) is refused by the apiserver
// and never stored. AFTER: the same message through recordEvent is stored, at most 1024 bytes.
func TestEnvtest_OverLongEventMessageIsStoredAfterTheClamp(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is not set: this test exists to run against a real apiserver, and a skip would read as a pass")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	kc, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	bc := clientevents.NewBroadcaster(&clientevents.EventSinkImpl{Interface: kc.EventsV1()})
	require.NoError(t, bc.StartRecordingToSinkWithContext(ctx))
	t.Cleanup(bc.Shutdown)
	api := event.NewAPIRecorder(bc.NewRecorder(scheme.Scheme, "clamp-test"))

	// A real object to hang the events on.
	for _, n := range []string{"before", "after"} {
		_, err := kc.CoreV1().ConfigMaps("default").Create(ctx,
			&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: n, Namespace: "default"}}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	get := func(name string) *corev1.ConfigMap {
		cm, err := kc.CoreV1().ConfigMaps("default").Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		cm.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMap"))
		return cm
	}
	stored := func(name string) []eventsv1.Event {
		var out []eventsv1.Event
		require.Eventually(t, func() bool {
			l, err := kc.EventsV1().Events("default").List(ctx, metav1.ListOptions{FieldSelector: "regarding.name=" + name})
			require.NoError(t, err)
			out = l.Items
			return len(out) > 0
		}, 3*time.Second, 100*time.Millisecond)
		return out
	}

	msg := strings.Repeat("m", 1044)

	// BEFORE: unclamped, straight to the recorder.
	api.Event(get("before"), event.Warning(reasonCannotInitialize, actionProcessEvent, errString(msg)))
	// A clean control event on the same sink proves the sink was working while the long one vanished.
	api.Event(get("before"), event.Warning("Control", actionProcessEvent, errString("short")))
	items := stored("before")
	for _, it := range items {
		require.NotEqual(t, msg, it.Note, "premise: the apiserver must refuse a 1044-byte note")
	}
	require.Eventually(t, func() bool {
		l, _ := kc.EventsV1().Events("default").List(ctx, metav1.ListOptions{FieldSelector: "regarding.name=before"})
		return len(l.Items) == 1 && l.Items[0].Reason == "Control"
	}, 5*time.Second, 100*time.Millisecond, "BEFORE: only the control event is stored; the 1044-byte one was refused")

	// AFTER: through recordEvent.
	c := &Controller{recorder: api, throttledRecorder: api, logger: newCaptureLogger()}
	c.recordEvent(get("after"), event.Warning(reasonCannotInitialize, actionProcessEvent, errString(msg)))
	items = stored("after")
	require.Len(t, items, 1)
	require.Equal(t, string(reasonCannotInitialize), items[0].Reason)
	require.LessOrEqual(t, len(items[0].Note), maxEventMessageBytes)
	require.True(t, strings.HasPrefix(items[0].Note, "mmmm"))
	require.Contains(t, items[0].Note, "[truncated")
}

type errString string

func (e errString) Error() string { return string(e) }
